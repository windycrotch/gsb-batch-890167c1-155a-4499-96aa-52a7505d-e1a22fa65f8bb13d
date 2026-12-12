package store

import (
	"bufio"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/hoangNguyenDev3/kache/resp"
)

// newTestStore returns a store whose active-expiry loop is disabled so tests
// can reason deterministically about lazy/active expiry boundaries.
func newTestStore(t *testing.T) *Store {
	t.Helper()
	return New(&StoreConfig{GCInterval: -1})
}

// TestVisibility_LazyExpiryAllEntryPoints ensures that once an entry passes
// its expiry instant, every read entry point treats it as absent and never
// returns stale data.
func TestVisibility_LazyExpiryAllEntryPoints(t *testing.T) {
	s := newTestStore(t)
	defer s.Shutdown()

	exp := time.Now().Add(40 * time.Millisecond)

	if err := s.Set("str", "v", &exp); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HSet("h", "f", "v"); err != nil {
		t.Fatal(err)
	}
	if !s.Expire("h", 40*time.Millisecond) {
		t.Fatal("expire on hash failed")
	}
	if _, err := s.RPush("l", "a", "b"); err != nil {
		t.Fatal(err)
	}
	if !s.Expire("l", 40*time.Millisecond) {
		t.Fatal("expire on list failed")
	}

	// Before expiry everything is visible.
	if s.Count() != 3 {
		t.Fatalf("pre-expiry count = %d, want 3", s.Count())
	}

	time.Sleep(90 * time.Millisecond)

	// String path.
	if _, err := s.Get("str"); err != ErrKeyExpired {
		t.Fatalf("expired GET err = %v, want ErrKeyExpired", err)
	}
	// After lazy removal it must be reported as not found, and stay gone.
	if _, err := s.Get("str"); err != ErrKeyNotFound {
		t.Fatalf("post-purge GET err = %v, want ErrKeyNotFound", err)
	}

	// Hash paths.
	if _, err := s.HGet("h", "f"); err != ErrKeyNotFound {
		t.Fatalf("expired HGet err = %v, want ErrKeyNotFound", err)
	}
	if _, err := s.HGetAll("h"); err != ErrKeyNotFound {
		t.Fatalf("expired HGetAll err = %v, want ErrKeyNotFound", err)
	}
	if _, err := s.HLen("h"); err != ErrKeyNotFound {
		t.Fatalf("expired HLen err = %v, want ErrKeyNotFound", err)
	}

	// List paths.
	if _, err := s.LPop("l"); err != ErrKeyNotFound {
		t.Fatalf("expired LPop err = %v, want ErrKeyNotFound", err)
	}

	if n := s.Count(); n != 0 {
		t.Fatalf("count after all expired = %d, want 0", n)
	}
	if keys := s.Keys("*"); len(keys) != 0 {
		t.Fatalf("keys after all expired = %v, want empty", keys)
	}
}

// TestVisibility_IncrRestartsAfterExpiry verifies INCR on an expired key
// starts at 1 and never carries the old value or TTL forward.
func TestVisibility_IncrRestartsAfterExpiry(t *testing.T) {
	s := newTestStore(t)
	defer s.Shutdown()

	exp := time.Now().Add(30 * time.Millisecond)
	if err := s.Set("counter", int64(42), &exp); err != nil {
		t.Fatal(err)
	}

	time.Sleep(70 * time.Millisecond)

	v, err := s.Incr("counter")
	if err != nil {
		t.Fatal(err)
	}
	if v != 1 {
		t.Fatalf("INCR after expiry = %d, want 1", v)
	}

	// The recreated key has no inherited TTL and must remain visible.
	time.Sleep(60 * time.Millisecond)
	got, err := s.Get("counter")
	if err != nil {
		t.Fatalf("recreated key vanished: %v", err)
	}
	if got.(int64) != 1 {
		t.Fatalf("recreated value = %v, want 1", got)
	}
	if ttl := s.TTL("counter"); ttl != -1*time.Second {
		t.Fatalf("recreated key TTL = %v, want -1s (no expiry)", ttl)
	}
}

// TestVisibility_CountMatchesKeys checks the strict count/set invariant:
// Count() always equals len(Keys()) even with a mix of live and expired
// entries being lazily removed.
func TestVisibility_CountMatchesKeys(t *testing.T) {
	s := newTestStore(t)
	defer s.Shutdown()

	// Build a clean, deterministic mixed keyspace: even keys have short TTLs.
	for i := 0; i < 200; i++ {
		key := "key-" + strconv.Itoa(i)
		if i%2 == 0 {
			e := time.Now().Add(30 * time.Millisecond)
			if err := s.Set(key, "v", &e); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := s.Set(key, "v", nil); err != nil {
				t.Fatal(err)
			}
		}
	}

	if s.Count() != len(s.Keys("*")) {
		t.Fatalf("pre-expiry mismatch: count=%d keys=%d", s.Count(), len(s.Keys("*")))
	}

	time.Sleep(80 * time.Millisecond)

	count := s.Count()
	keys := s.Keys("*")
	if count != len(keys) {
		t.Fatalf("post-expiry mismatch: count=%d keys=%d", count, len(keys))
	}
	if count != 100 {
		t.Fatalf("live count = %d, want 100", count)
	}

	// Trigger lazy deletes on some keys; the invariant must still hold.
	for i := 1; i < 50; i += 2 {
		_, _ = s.Get("key-" + strconv.Itoa(i))
	}
	if s.Count() != len(s.Keys("*")) {
		t.Fatalf("after lazy gets mismatch: count=%d keys=%d", s.Count(), len(s.Keys("*")))
	}
}

// TestActiveExpiry_RemovesDueKeysAndShrinksMemory drives the TTL heap and
// verifies that due keys are actively reclaimed without touching live ones.
func TestActiveExpiry_RemovesDueKeysAndShrinksMemory(t *testing.T) {
	s := New(&StoreConfig{GCInterval: 20 * time.Millisecond})
	defer s.Shutdown()

	const total = 2000
	for i := 0; i < total; i++ {
		key := "exp-" + strconv.Itoa(i)
		if i%2 == 0 {
			e := time.Now().Add(30 * time.Millisecond)
			if err := s.Set(key, "v", &e); err != nil {
				t.Fatal(err)
			}
		} else if err := s.Set(key, "v", nil); err != nil {
			t.Fatal(err)
		}
	}

	if s.Count() != total {
		t.Fatalf("initial count = %d, want %d", s.Count(), total)
	}

	// Allow several active-expiry ticks after the short-TTL wave expires.
	time.Sleep(300 * time.Millisecond)

	got := s.Count()
	if got != total/2 {
		t.Fatalf("count after active expiry = %d, want %d", got, total/2)
	}

	// Live keys must be untouched by the reaper.
	live := s.Keys("*")
	for _, k := range live {
		if _, err := s.Get(k); err != nil {
			t.Fatalf("live key %q reported error: %v", k, err)
		}
	}

	// The heap must not retain due items indefinitely.
	dead := 0
	for _, shard := range s.shards {
		shard.mu.RLock()
		now := time.Now().UnixNano()
		for _, item := range shard.ttl {
			if item.expiresAt <= now {
				dead++
			}
		}
		shard.mu.RUnlock()
	}
	if dead != 0 {
		t.Fatalf("TTL heap retains %d due items", dead)
	}
}

// TestRDB_RestoreVisibility saves a mixed dataset, then loads it into a fresh
// store and confirms expired entries are gone and live entries (with TTLs)
// are fully restored.
func TestRDB_RestoreVisibility(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.rdb")

	s := newTestStore(t)

	if err := s.Set("live", "1", nil); err != nil {
		t.Fatal(err)
	}
	shortExp := time.Now().Add(40 * time.Millisecond)
	if err := s.Set("short", "2", &shortExp); err != nil {
		t.Fatal(err)
	}
	longExp := time.Now().Add(time.Hour)
	if err := s.Set("long", "3", &longExp); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HSet("hlive", "f", "v"); err != nil {
		t.Fatal(err)
	}

	// Snapshot while all four are still visible.
	if err := s.SaveRDB(path); err != nil {
		t.Fatal(err)
	}

	// Wait until "short" expires, then take no further snapshot: the file on
	// disk still contains "short", and load must filter it out.
	time.Sleep(90 * time.Millisecond)

	s2 := newTestStore(t)
	defer s2.Shutdown()
	if err := s2.LoadRDB(path); err != nil {
		t.Fatal(err)
	}

	if n := s2.Count(); n != 3 {
		t.Fatalf("restored count = %d, want 3", n)
	}
	if _, err := s2.Get("short"); err != ErrKeyNotFound {
		t.Fatalf("expired key restored: err=%v", err)
	}
	if v, err := s2.Get("live"); err != nil || v != "1" {
		t.Fatalf("persistent key restore failed: v=%v err=%v", v, err)
	}
	if v, err := s2.Get("long"); err != nil || v != "3" {
		t.Fatalf("ttl key restore failed: v=%v err=%v", v, err)
	}
	if ttl := s2.TTL("long"); ttl <= 0 || ttl > time.Hour {
		t.Fatalf("restored TTL out of range: %v", ttl)
	}
	if _, err := s2.HGet("hlive", "f"); err != nil {
		t.Fatalf("hash restore failed: %v", err)
	}
}

// TestAOF_AbsoluteTTLSurvivesRestart confirms TTLs are journaled as absolute
// instants, so replaying after a delay neither resurrects expired keys nor
// shortens unexpired ones.
func TestAOF_AbsoluteTTLSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aof")

	s := newTestStore(t)
	if err := s.EnableAOF(path, FsyncAlways); err != nil {
		t.Fatal(err)
	}

	shortExp := time.Now().Add(50 * time.Millisecond)
	if err := s.Set("short", "x", &shortExp); err != nil {
		t.Fatal(err)
	}
	longExp := time.Now().Add(time.Hour)
	if err := s.Set("long", "y", &longExp); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("forever", "z", nil); err != nil {
		t.Fatal(err)
	}
	if !s.Expire("forever", 30*time.Minute) {
		t.Fatal("expire failed")
	}
	if _, err := s.Incr("counter"); err != nil {
		t.Fatal(err)
	}
	s.Shutdown()

	// Delay replay past the short key's expiry.
	time.Sleep(90 * time.Millisecond)

	s2 := newTestStore(t)
	defer s2.Shutdown()
	if err := s2.LoadAOF(path); err != nil {
		t.Fatal(err)
	}

	if _, err := s2.Get("short"); err != ErrKeyNotFound {
		t.Fatalf("expired key resurrected after replay: err=%v", err)
	}
	if v, err := s2.Get("long"); err != nil || v != "y" {
		t.Fatalf("unexpired key lost after replay: v=%v err=%v", v, err)
	}
	ttl := s2.TTL("forever")
	if ttl <= 25*time.Minute || ttl > 30*time.Minute {
		t.Fatalf("absolute EXPIRE replay TTL drifted: %v", ttl)
	}
	if v, err := s2.Get("counter"); err != nil || v.(int64) != 1 {
		t.Fatalf("incr replay failed: v=%v err=%v", v, err)
	}
}

// TestAOF_RewritePreservesVisibleSetAndTTL runs a rewrite under concurrent
// writes and then replays the compacted file into a fresh store, requiring
// the exact visible key set (including TTLs) to be reconstructed.
func TestAOF_RewritePreservesVisibleSetAndTTL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aof")

	s := newTestStore(t)
	if err := s.EnableAOF(path, FsyncNo); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 300; i++ {
		if err := s.Set("base-"+strconv.Itoa(i), "v", nil); err != nil {
			t.Fatal(err)
		}
	}
	ttlExp := time.Now().Add(time.Hour)
	if err := s.Set("ttl-key", "v", &ttlExp); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HSet("hash-key", "f1", "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HSet("hash-key", "f2", "v2"); err != nil {
		t.Fatal(err)
	}
	if !s.Expire("hash-key", time.Hour) {
		t.Fatal("hash expire failed")
	}

	// Concurrent writes during the rewrite must not be lost. The writer is
	// bounded and yields each batch so it cannot starve the rewrite's shard
	// read locks (Go's RWMutex prioritizes pending writers).
	var wg sync.WaitGroup
	wg.Add(2)
	stop := make(chan struct{})
	go func() {
		defer wg.Done()
		for batch := 0; ; batch++ {
			select {
			case <-stop:
				return
			default:
			}
			for j := 0; j < 100; j++ {
				_ = s.Set("concurrent-"+strconv.Itoa(batch*100+j), "v", nil)
			}
			runtime.Gosched()
		}
	}()
	go func() {
		defer wg.Done()
		if err := s.RewriteAOF(); err != nil {
			t.Errorf("rewrite failed: %v", err)
		}
		close(stop)
	}()
	wg.Wait()

	beforeKeys := make(map[string]struct{})
	for _, k := range s.Keys("*") {
		beforeKeys[k] = struct{}{}
	}
	beforeCount := s.Count()

	s.Shutdown()

	s2 := newTestStore(t)
	defer s2.Shutdown()
	if err := s2.LoadAOF(path); err != nil {
		t.Fatal(err)
	}

	afterCount := s2.Count()
	if afterCount != beforeCount {
		t.Fatalf("replayed count = %d, want %d (mutations lost during rewrite?)", afterCount, beforeCount)
	}
	for k := range beforeKeys {
		if _, err := s2.Get(k); err != nil {
			if _, err := s2.HGetAll(k); err != nil {
				t.Fatalf("visible key %q missing after rewrite replay: %v", k, err)
			}
		}
	}
	// TTL preservation.
	if ttl := s2.TTL("ttl-key"); ttl <= 50*time.Minute || ttl > time.Hour {
		t.Fatalf("string TTL lost in rewrite: %v", ttl)
	}
	if ttl := s2.TTL("hash-key"); ttl <= 50*time.Minute || ttl > time.Hour {
		t.Fatalf("hash TTL lost in rewrite: %v", ttl)
	}
	fields, err := s2.HGetAll("hash-key")
	if err != nil || len(fields) != 2 {
		t.Fatalf("hash fields after rewrite = %v err=%v", fields, err)
	}
}

// TestAOF_TruncatedTailIsTolerated cuts the AOF mid-command and expects the
// complete prefix to replay without an error.
func TestAOF_TruncatedTailIsTolerated(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aof")

	s := newTestStore(t)
	if err := s.EnableAOF(path, FsyncAlways); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("good-1", "v", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("good-2", "v", nil); err != nil {
		t.Fatal(err)
	}
	s.Shutdown()

	// Append a partial command (a crash between writes).
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("*3\r\n$3\r\nSET\r\n$3\r\nba")); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s2 := newTestStore(t)
	defer s2.Shutdown()
	if err := s2.LoadAOF(path); err != nil {
		t.Fatalf("truncated AOF should not be fatal: %v", err)
	}
	if n := s2.Count(); n != 2 {
		t.Fatalf("replayed count = %d, want 2", n)
	}
}

// TestConcurrent_NoExpiredReadNoLiveExpiry hammers a small set of short-TTL
// keys with concurrent readers/writers and asserts no read ever returns a
// value past its expiry and no live key is misjudged as expired.
func TestConcurrent_NoExpiredReadNoLiveExpiry(t *testing.T) {
	s := New(&StoreConfig{GCInterval: 25 * time.Millisecond})
	defer s.Shutdown()

	const workers = 8
	var wg sync.WaitGroup
	wg.Add(workers)
	deadline := time.Now().Add(2 * time.Second)

	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			i := 0
			for time.Now().Before(deadline) {
				key := "k" + strconv.Itoa(i%50)
				if i%3 == 0 {
					exp := time.Now().Add(time.Duration(20+i%40) * time.Millisecond)
					_ = s.Set(key, "v", &exp)
				} else {
					if v, err := s.Get(key); err == nil && v != "v" {
						t.Errorf("unexpected value %v", v)
					}
				}
				i++
			}
		}(w)
	}
	wg.Wait()

	// Invariant 1: Count and the visible key set agree. They are sampled at
	// separate instants and short-TTL keys can expire between them, so the
	// spec's tolerance of one concurrently expiring key applies.
	count := s.Count()
	keys := s.Keys("*")
	if d := count - len(keys); d < 0 || d > 1 {
		t.Fatalf("Count=%d vs len(Keys)=%d, gap %d exceeds the 1-key tolerance",
			count, len(keys), d)
	}

	// Invariant 2: a successful read always returns the correct, live value.
	// A key that returns ErrKeyExpired/ErrKeyNotFound here expired between the
	// Keys() snapshot above and the Get() — which is correct, never a stale read.
	for _, k := range keys {
		v, err := s.Get(k)
		if err == nil && v != "v" {
			t.Fatalf("key %q returned stale/incorrect value %v", k, v)
		}
	}
}

// TestShutdown_WaitsForBackgroundSave starts a background save, shuts down
// immediately, and verifies the snapshot file exists and is loadable (no
// half-written state).
func TestShutdown_WaitsForBackgroundSave(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dump.rdb")

	s := New(&StoreConfig{RDBPath: path, GCInterval: -1})
	for i := 0; i < 500; i++ {
		if err := s.Set("k-"+strconv.Itoa(i), "v", nil); err != nil {
			t.Fatal(err)
		}
	}
	s.SaveRDBBackground()
	s.Shutdown()

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("snapshot missing after shutdown: %v", err)
	}
	s2 := newTestStore(t)
	defer s2.Shutdown()
	if err := s2.LoadRDB(path); err != nil {
		t.Fatalf("snapshot unreadable after shutdown: %v", err)
	}
	if s2.Count() != 500 {
		t.Fatalf("snapshot key count = %d, want 500", s2.Count())
	}
}

// TestAOFWriter_DoubleCloseSafe ensures closing twice (shutdown + rewrite
// teardown paths) does not panic.
func TestAOFWriter_DoubleCloseSafe(t *testing.T) {
	dir := t.TempDir()
	w, err := NewAOFWriter(filepath.Join(dir, "aof"), FsyncNo)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second close returned error: %v", err)
	}
}

// TestParseSetExpiry covers legacy relative and new absolute expiry forms.
func TestParseSetExpiry(t *testing.T) {
	now := time.Now()

	if e, ok := parseSetExpiry(nil); !ok || e != nil {
		t.Fatalf("empty opts: expiry=%v ok=%v", e, ok)
	}
	if e, ok := parseSetExpiry([]string{"PXAT", "1700000000000"}); !ok || e == nil {
		t.Fatal("PXAT not parsed")
	} else if e.UnixMilli() != 1700000000000 {
		t.Fatalf("PXAT instant = %d", e.UnixMilli())
	}
	if e, ok := parseSetExpiry([]string{"EX", "10"}); !ok || e == nil || e.Sub(now) < 9*time.Second {
		t.Fatalf("EX relative parse wrong: %v", e)
	}
	if _, ok := parseSetExpiry([]string{"BOGUS", "1"}); ok {
		t.Fatal("bogus option should fail")
	}
}

// TestAOFJournalFormat sanity-checks the on-disk command uses absolute PXAT.
func TestAOFJournalFormat(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "aof")
	s := newTestStore(t)
	if err := s.EnableAOF(path, FsyncAlways); err != nil {
		t.Fatal(err)
	}
	exp := time.Now().Add(time.Minute)
	if err := s.Set("k", "v", &exp); err != nil {
		t.Fatal(err)
	}
	s.Shutdown()

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	v, err := resp.Parse(bufio.NewReader(f))
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Array) != 5 || v.Array[3].Str != "PXAT" {
		t.Fatalf("journal SET = %#v, want PXAT absolute form", v.Array)
	}
	if v.Array[4].Str != strconv.FormatInt(exp.UnixMilli(), 10) {
		t.Fatalf("journal instant = %s, want %d", v.Array[4].Str, exp.UnixMilli())
	}
}
