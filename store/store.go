// Package store implements a sharded concurrent in-memory key-value store with
// support for multiple data types, TTL-based expiration, and persistence.
//
// Concurrency model:
//   - The store is partitioned into NumShards shards; each shard protects its
//     map with an independent sync.RWMutex. This design reduces lock contention
//     under high concurrency compared to a single global lock.
//   - Keys are assigned to shards using the FNV-1a 32-bit hash of the key
//     modulo NumShards.
//
// Expiration model:
//   - Visibility is defined by one predicate, entryIsLive: an entry is visible
//     iff it has no expiry or its expiry instant has not yet passed. Every
//     entry point (GET, INCR, KEYS, Count, hash/list commands, RDB/AOF) uses
//     this same predicate, so TCP, HTTP and restart recovery cannot disagree.
//   - Expired entries are removed lazily on access and actively by a
//     background goroutine. Each shard maintains a min-heap of expiry
//     instants, so active expiry only ever touches due keys, in small batches
//     that release the shard lock between batches. The heap never grows with
//     the number of expired keys: due items are popped every GC tick.
//
// Persistence:
//   - RDB snapshots are written to a temporary file, fsynced and atomically
//     renamed, so a crash can never leave a half-written snapshot in place.
//   - AOF journaling logs every mutating command in RESP format. Expiry is
//     journaled as an absolute instant (PXAT/PEXPIREAT in milliseconds), which
//     makes replay independent of wall-clock drift between stop and start.
//   - AOF rewrites are serialized against command logging with a command
//     buffer, so no mutation is lost while the compacted file is swapped in.
package store

import (
	"container/heap"
	"fmt"
	"hash/fnv"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"time"
)

// Exported error values returned by Store operations.
var (
	ErrKeyNotFound = fmt.Errorf("key not found")
	ErrKeyExpired  = fmt.Errorf("key expired")
	ErrWrongType   = fmt.Errorf("wrong type")
	ErrWrongNode   = fmt.Errorf("wrong node")
)

// NumShards is the number of shards in the store.
const NumShards = 16

// expiryBatch limits how many due keys a single expiry lock hold may
// remove. The lock is released between batches so ordinary GETs are never
// blocked for long, even when a large wave of keys expires at once.
const expiryBatch = 256

// Entry represents a value stored in the database with an optional expiration time.
type Entry struct {
	Value     interface{}
	ExpiresAt *time.Time
}

// ttlItem is one entry in a shard's expiry min-heap. A key may appear more
// than once (e.g. after a SET that replaces its TTL); stale items are
// detected on pop by comparing the recorded expiry instant against the entry
// currently stored under the key.
type ttlItem struct {
	expiresAt int64 // UnixNano
	key       string
}

type ttlHeap []ttlItem

func (h ttlHeap) Len() int { return len(h) }

func (h ttlHeap) Less(i, j int) bool { return h[i].expiresAt < h[j].expiresAt }

func (h ttlHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *ttlHeap) Push(x any) { *h = append(*h, x.(ttlItem)) }

func (h *ttlHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// Shard holds a portion of the data store protected by its own RWMutex.
// ttl is a min-heap of expiry instants and is guarded by mu.
type Shard struct {
	data map[string]*Entry
	ttl  ttlHeap
	mu   sync.RWMutex
}

// Store represents a sharded concurrent in-memory key-value store.
// It supports strings, hashes, lists, TTL-based expiration, atomic
// increment, and optional AOF/RDB persistence.
type Store struct {
	shards [NumShards]*Shard
	aof    *AOFWriter
	config *StoreConfig
	done   chan struct{}
	rdbMu  sync.Mutex
	aofMu  sync.Mutex
	wg     sync.WaitGroup

	// rewriteBuf collects commands logged while an AOF rewrite is in
	// progress. rewriting gates buffering; rewriteInProgress makes concurrent
	// (including background) rewrites a no-op. All guarded by aofMu.
	rewriting         bool
	rewriteInProgress bool
	rewriteBuf        [][]string

	stopOnce sync.Once
}

// StoreConfig holds configuration for the store, including persistence paths
// and the interval between active expiry garbage-collection passes.
type StoreConfig struct {
	AOFPath    string
	RDBPath    string
	GCInterval time.Duration
}

// New creates and initializes a new Store with the given configuration.
// It allocates NumShards shards and starts a background active expiry
// goroutine when config is nil or GCInterval is non-negative.
func New(config *StoreConfig) *Store {
	s := &Store{
		config: config,
		done:   make(chan struct{}),
	}

	for i := 0; i < NumShards; i++ {
		s.shards[i] = &Shard{
			data: make(map[string]*Entry),
			ttl:  make(ttlHeap, 0),
		}
	}

	if config == nil || config.GCInterval >= 0 {
		s.startGC()
	}

	return s
}

// getShard returns the shard for a given key using FNV-1a hashing.
// The hash is computed over the raw key bytes and reduced modulo NumShards
// to select the target shard. This keeps related keys colocated and
// distributes load evenly across shards.
func (s *Store) getShard(key string) *Shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	hashValue := h.Sum32()
	return s.shards[hashValue%NumShards]
}

// entryIsLive reports whether entry is visible at the current wall-clock
// instant. It is the single visibility predicate used by every code path.
// The caller must hold the entry's shard lock (read or write).
func entryIsLive(entry *Entry) bool {
	if entry == nil || entry.ExpiresAt == nil {
		return true
	}
	return !time.Now().After(*entry.ExpiresAt)
}

// put stores an entry and registers its expiry instant in the shard's TTL
// heap. The caller must hold shard.mu for writing.
func (sh *Shard) put(key string, entry *Entry) {
	sh.data[key] = entry
	if entry.ExpiresAt != nil {
		heap.Push(&sh.ttl, ttlItem{key: key, expiresAt: entry.ExpiresAt.UnixNano()})
	}
}

// scheduleExpiry registers an expiry instant for an existing entry.
// The caller must hold shard.mu for writing.
func (sh *Shard) scheduleExpiry(key string, expiresAt time.Time) {
	heap.Push(&sh.ttl, ttlItem{key: key, expiresAt: expiresAt.UnixNano()})
}

// purgeExpiredLocked deletes key if its current entry is expired. The caller
// must hold shard.mu for writing. It returns true when an expired entry was
// removed.
func (sh *Shard) purgeExpiredLocked(key string) bool {
	entry, ok := sh.data[key]
	if ok && !entryIsLive(entry) {
		delete(sh.data, key)
		return true
	}
	return false
}

// purgeExpiredRLocked upgrades a read lock to a write lock to lazily remove
// an expired entry. It is safe to call after discovering an expired entry
// while holding only shard.mu.RLock; the re-check under the write lock makes
// the upgrade race-free. On return the caller holds no lock and must not
// touch the entry or unlock again.
func (sh *Shard) purgeExpiredRLocked(key string) {
	sh.mu.RUnlock()
	sh.mu.Lock()
	sh.purgeExpiredLocked(key)
	sh.mu.Unlock()
}

func (s *Store) logAOF(cmd []string) {
	s.aofMu.Lock()
	defer s.aofMu.Unlock()

	if s.aof == nil {
		return
	}

	// While a rewrite is swapping the AOF file, mirror every command into
	// the rewrite buffer so the compacted file ends up containing the full
	// mutation stream up to the swap.
	if s.rewriting {
		cp := make([]string, len(cmd))
		copy(cp, cmd)
		s.rewriteBuf = append(s.rewriteBuf, cp)
	}

	if err := s.aof.LogOperation(cmd); err != nil {
		slog.Error("failed to log aof operation", "command", cmd, "error", err)
	}
}

// setCmdAOF builds the RESP journal command for a SET, expressing expiry as
// an absolute millisecond instant so replay is independent of restart time.
func setCmdAOF(key string, value interface{}, expiry *time.Time) []string {
	cmd := []string{"SET", key, fmt.Sprintf("%v", value)}
	if expiry != nil {
		cmd = append(cmd, "PXAT", strconv.FormatInt(expiry.UnixMilli(), 10))
	}
	return cmd
}

// Set stores a key with the given value and optional expiry time.
// It is safe for concurrent use by multiple goroutines.
func (s *Store) Set(key string, value interface{}, expiry *time.Time) error {
	shard := s.getShard(key)
	shard.mu.Lock()
	shard.put(key, &Entry{
		Value:     value,
		ExpiresAt: expiry,
	})
	shard.mu.Unlock()

	s.logAOF(setCmdAOF(key, value, expiry))
	return nil
}

// Get retrieves the value associated with key. Expired entries are lazily
// removed and reported as ErrKeyExpired; missing keys report ErrKeyNotFound.
// It is safe for concurrent use by multiple goroutines.
func (s *Store) Get(key string) (interface{}, error) {
	shard := s.getShard(key)
	shard.mu.RLock()

	entry, ok := shard.data[key]
	if !ok {
		shard.mu.RUnlock()
		return nil, ErrKeyNotFound
	}

	if !entryIsLive(entry) {
		// Upgrade and remove the expired entry so it stops being counted.
		shard.purgeExpiredRLocked(key)
		return nil, ErrKeyExpired
	}

	value := entry.Value
	shard.mu.RUnlock()
	return value, nil
}

// Incr atomically increments the numeric value stored at key by one.
// If the key does not exist, or it exists but has expired, it is
// (re)initialized to 1 — an expired value is never carried over. The
// operation is performed under the shard's write lock so it is safe for
// concurrent use.
func (s *Store) Incr(key string) (int64, error) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]
	if !ok || !entryIsLive(entry) {
		// Missing or expired: start fresh at 1 with no inherited value or TTL.
		shard.put(key, &Entry{
			Value:     int64(1),
			ExpiresAt: nil,
		})

		s.logAOF([]string{"INCR", key})
		return 1, nil
	}

	switch v := entry.Value.(type) {
	case int64:
		newVal := v + 1
		entry.Value = newVal

		s.logAOF([]string{"INCR", key})
		return newVal, nil
	case int:
		newVal := int64(v) + 1
		entry.Value = newVal

		s.logAOF([]string{"INCR", key})
		return newVal, nil
	case string:
		var intVal int64
		if _, err := fmt.Sscanf(v, "%d", &intVal); err != nil {
			return 0, ErrWrongType
		}
		newVal := intVal + 1
		entry.Value = newVal

		s.logAOF([]string{"INCR", key})
		return newVal, nil
	default:
		return 0, ErrWrongType
	}
}

// Del deletes one or more keys and returns the number of live keys removed.
// Expired keys are removed but not counted, mirroring Redis semantics where
// DEL on an expired key returns 0. Each key is locked individually.
func (s *Store) Del(keys ...string) (int, error) {
	count := 0
	for _, key := range keys {
		shard := s.getShard(key)
		shard.mu.Lock()
		entry, ok := shard.data[key]
		if ok {
			live := entryIsLive(entry)
			delete(shard.data, key)
			if live {
				count++
				shard.mu.Unlock()
				s.logAOF([]string{"DEL", key})
				continue
			}
		}
		shard.mu.Unlock()
	}
	return count, nil
}

// Expire sets a TTL on an existing, live key. It returns true if the timeout
// was set, or false if the key does not exist or has already expired. The
// absolute expiry instant is journaled so it survives restart unchanged.
func (s *Store) Expire(key string, duration time.Duration) bool {
	shard := s.getShard(key)
	shard.mu.Lock()

	entry, ok := shard.data[key]
	if !ok || !entryIsLive(entry) {
		shard.mu.Unlock()
		return false
	}

	expiresAt := time.Now().Add(duration)
	entry.ExpiresAt = &expiresAt
	shard.scheduleExpiry(key, expiresAt)
	shard.mu.Unlock()

	s.logAOF([]string{"PEXPIREAT", key, strconv.FormatInt(expiresAt.UnixMilli(), 10)})
	return true
}

// TTL returns the remaining time to live of a key.
// It returns -2s if the key does not exist (including an expired key that is
// lazily removed), -1s if the key exists but has no expiry, and a positive
// duration otherwise.
func (s *Store) TTL(key string) time.Duration {
	shard := s.getShard(key)
	shard.mu.RLock()

	entry, ok := shard.data[key]
	if !ok {
		shard.mu.RUnlock()
		return -2 * time.Second
	}

	if entry.ExpiresAt == nil {
		shard.mu.RUnlock()
		return -1 * time.Second
	}

	if !entryIsLive(entry) {
		shard.purgeExpiredRLocked(key)
		return -2 * time.Second
	}

	remaining := time.Until(*entry.ExpiresAt)
	shard.mu.RUnlock()
	return remaining
}

// Keys returns all currently visible (non-expired) keys in the store.
// The pattern argument is currently reserved; all visible keys are returned.
// Each shard is read locked individually while iterating.
func (s *Store) Keys(pattern string) []string {
	keys := make([]string, 0)
	now := time.Now()

	for _, shard := range s.shards {
		shard.mu.RLock()
		for k, entry := range shard.data {
			if entry.ExpiresAt != nil && now.After(*entry.ExpiresAt) {
				continue
			}
			keys = append(keys, k)
		}
		shard.mu.RUnlock()
	}

	return keys
}

// Count returns the exact number of currently visible keys in the store. It
// shares the same visibility predicate as Keys, so the returned value always
// equals len(Keys()) at the same instant (apart from concurrently expiring
// keys, which can change the true set by at most one between the two calls).
func (s *Store) Count() int {
	total := 0
	now := time.Now()

	for _, shard := range s.shards {
		shard.mu.RLock()
		for _, entry := range shard.data {
			if entry.ExpiresAt == nil || !now.After(*entry.ExpiresAt) {
				total++
			}
		}
		shard.mu.RUnlock()
	}

	return total
}

// GC removes every entry whose expiry instant has passed and returns the
// number deleted. It is driven by each shard's TTL min-heap, so its cost is
// proportional to the number of expired entries rather than the size of the
// dataset, and it never iterates the whole map. Each shard is processed in
// bounded batches that release the write lock between batches, so concurrent
// readers are not blocked for long.
func (s *Store) GC() int {
	removed := 0
	for _, shard := range s.shards {
		removed += s.reapShard(shard)
	}
	return removed
}

// reapShard pops and deletes all due entries of one shard, returning the
// number removed. Stale heap items (overwritten or already-deleted keys) are
// skipped by matching the entry's current expiry instant.
func (s *Store) reapShard(shard *Shard) int {
	removed := 0
	for {
		shard.mu.Lock()
		now := time.Now()
		nowNano := now.UnixNano()
		batch := 0

		for shard.ttl.Len() > 0 && batch < expiryBatch {
			top := shard.ttl[0]
			if top.expiresAt > nowNano {
				break
			}
			item := heap.Pop(&shard.ttl).(ttlItem)

			entry, ok := shard.data[item.key]
			if ok && entry.ExpiresAt != nil && entry.ExpiresAt.UnixNano() == item.expiresAt {
				if !entryIsLive(entry) {
					delete(shard.data, item.key)
					removed++
				}
			}
			batch++
		}

		more := shard.ttl.Len() > 0 && shard.ttl[0].expiresAt <= nowNano
		shard.mu.Unlock()

		if !more {
			return removed
		}
		runtime.Gosched()
	}
}

func (s *Store) startGC() {
	interval := 100 * time.Millisecond
	if s.config != nil && s.config.GCInterval > 0 {
		interval = s.config.GCInterval
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-s.done:
				return
			case <-ticker.C:
				s.activeExpiry()
			}
		}
	}()
}

// activeExpiry pops due keys from every shard's TTL heap. Shards are
// processed concurrently because their locks are independent.
func (s *Store) activeExpiry() {
	var wg sync.WaitGroup
	wg.Add(NumShards)

	for i := 0; i < NumShards; i++ {
		go func(shard *Shard) {
			defer wg.Done()
			s.reapShard(shard)
		}(s.shards[i])
	}

	wg.Wait()
}

// WaitForBackgroundTasks stops the active-expiry loop and blocks until any
// in-flight background RDB save or AOF rewrite has finished. It does not
// close the AOF, so callers can still take a final snapshot or flush logs.
func (s *Store) WaitForBackgroundTasks() {
	s.stopOnce.Do(func() {
		close(s.done)
	})
	s.wg.Wait()
}

// Shutdown stops background goroutines, waits for any in-progress background
// snapshot or AOF rewrite to finish, flushes and closes the AOF. It is safe
// to call multiple times.
func (s *Store) Shutdown() {
	s.WaitForBackgroundTasks()

	s.aofMu.Lock()
	if s.aof != nil {
		if err := s.aof.Close(); err != nil {
			slog.Error("failed to close aof", "error", err)
		}
		s.aof = nil
	}
	s.aofMu.Unlock()
}

// Stop is retained for API compatibility and is equivalent to Shutdown.
func (s *Store) Stop() {
	s.Shutdown()
}

// SaveRDBBackground launches SaveRDB in a background goroutine.
// If a save is already in progress, the call is ignored. WaitForBackgroundTasks
// and Shutdown wait for the launched save to complete before returning.
func (s *Store) SaveRDBBackground() {
	// Add before launching so Wait cannot run before the goroutine is counted.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if !s.rdbMu.TryLock() {
			return
		}
		defer s.rdbMu.Unlock()
		if s.config != nil && s.config.RDBPath != "" {
			if err := s.SaveRDB(s.config.RDBPath); err != nil {
				slog.Error("background rdb save failed", "error", err)
			}
		}
	}()
}

// RewriteAOFBackground launches RewriteAOF in a background goroutine.
// RewriteAOF itself no-ops when another rewrite is running.
// WaitForBackgroundTasks and Shutdown wait for the launched rewrite to
// complete before returning.
func (s *Store) RewriteAOFBackground() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.RewriteAOF(); err != nil {
			slog.Error("background aof rewrite failed", "error", err)
		}
	}()
}

// LockAll acquires a write lock on every shard in ascending order.
// It is used internally to provide atomicity for MULTI/EXEC transactions.
func (s *Store) LockAll() {
	for i := 0; i < NumShards; i++ {
		s.shards[i].mu.Lock()
	}
}

// UnlockAll releases the write lock on every shard in descending order.
// It must be paired with a prior LockAll call.
func (s *Store) UnlockAll() {
	for i := NumShards - 1; i >= 0; i-- {
		s.shards[i].mu.Unlock()
	}
}
