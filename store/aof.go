// Package store implements a sharded concurrent in-memory key-value store.
//
// AOF format:
// The Append-Only File is a sequence of RESP arrays, one per mutating command.
// Each array contains the command name and its arguments as bulk strings.
// On startup the AOF is replayed by parsing each RESP array and invoking the
// corresponding store method, reconstructing the dataset.
package store

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hoangNguyenDev3/kache/resp"
)

// FsyncPolicy controls the durability/performance trade-off for AOF writes.
type FsyncPolicy int

const (
	// FsyncAlways fsyncs after every write. Highest durability, lowest throughput.
	FsyncAlways FsyncPolicy = iota
	// FsyncEverySec fsyncs once per second via a background goroutine.
	FsyncEverySec
	// FsyncNo lets the operating system handle flushing. Highest throughput.
	FsyncNo
)

func (p FsyncPolicy) String() string {
	switch p {
	case FsyncAlways:
		return "always"
	case FsyncEverySec:
		return "everysec"
	case FsyncNo:
		return "no"
	default:
		return "unknown"
	}
}

// AOFWriter handles append-only file operations. It is safe for concurrent use.
type AOFWriter struct {
	file        *os.File
	writer      *bufio.Writer
	done        chan struct{}
	filename    string
	mu          sync.Mutex
	fsyncPolicy FsyncPolicy
	closed      bool
}

// NewAOFWriter creates a new AOF writer for the given file with the specified
// fsync policy. If policy is FsyncEverySec, a background goroutine is started
// to flush the file once per second.
func NewAOFWriter(filename string, policy FsyncPolicy) (*AOFWriter, error) {
	file, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open AOF file: %w", err)
	}

	w := &AOFWriter{
		file:        file,
		writer:      bufio.NewWriter(file),
		filename:    filename,
		fsyncPolicy: policy,
		done:        make(chan struct{}),
	}

	if policy == FsyncEverySec {
		go w.backgroundFsync()
	}

	return w, nil
}

func (w *AOFWriter) backgroundFsync() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-w.done:
			return
		case <-ticker.C:
			w.mu.Lock()
			if w.closed {
				w.mu.Unlock()
				return
			}
			if err := w.writer.Flush(); err != nil {
				slog.Warn("aof background fsync: failed to flush", "error", err)
			}
			if err := w.file.Sync(); err != nil {
				slog.Warn("aof background fsync: failed to sync", "error", err)
			}
			w.mu.Unlock()
		}
	}
}

// LogOperation appends a RESP-encoded command to the AOF. The behavior depends
// on the configured fsync policy: FsyncAlways performs an immediate fsync,
// FsyncEverySec relies on the background goroutine, and FsyncNo leaves flushing
// to the OS. LogOperation is safe for concurrent use.
func (w *AOFWriter) LogOperation(cmd []string) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return fmt.Errorf("aof writer is closed")
	}

	data := resp.FormatCommand(cmd)
	if _, err := w.writer.Write(data); err != nil {
		return fmt.Errorf("failed to write operation: %w", err)
	}

	if err := w.writer.Flush(); err != nil {
		return fmt.Errorf("failed to flush operation: %w", err)
	}

	if w.fsyncPolicy == FsyncAlways {
		return w.file.Sync()
	}

	return nil
}

// Close flushes any buffered data, stops the background fsync goroutine,
// and closes the underlying file. It is safe to call more than once;
// subsequent calls return nil.
func (w *AOFWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true

	if w.done != nil {
		close(w.done)
		w.done = nil
	}

	if err := w.writer.Flush(); err != nil {
		_ = w.file.Close()
		return err
	}
	return w.file.Close()
}

// Filename returns the path to the AOF file.
func (w *AOFWriter) Filename() string {
	return w.filename
}

// FsyncPolicy returns the current durability policy of the writer.
func (w *AOFWriter) FsyncPolicy() FsyncPolicy {
	return w.fsyncPolicy
}

// LoadAOF replays operations from the AOF file to reconstruct the store state.
// It parses RESP arrays from the file and invokes the corresponding store
// methods (SET, DEL, HSET, LPUSH, etc.). If the file does not exist, LoadAOF
// returns nil without error.
func (s *Store) LoadAOF(filename string) error {
	file, err := os.Open(filename)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to open AOF file: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	count := 0
	for {
		value, err := resp.Parse(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			// A crash can leave a partial command at the tail of the AOF.
			// Everything before it replayed correctly, so stop here rather
			// than discarding the whole dataset.
			slog.Warn("aof replay: ignoring truncated or corrupt tail", "error", err, "path", filename)
			break
		}

		if value.Type != resp.Array {
			continue
		}

		args := make([]string, len(value.Array))
		for i, v := range value.Array {
			args[i] = v.Str
		}

		if len(args) == 0 {
			continue
		}

		count++

		replay := func(cmd string, fn func() error) {
			if err := fn(); err != nil {
				slog.Warn("aof replay: failed to execute command", "command", cmd, "error", err)
			}
		}

		switch args[0] {
		case "SET":
			if len(args) < 3 {
				continue
			}
			expiry, ok := parseSetExpiry(args[3:])
			if !ok {
				slog.Warn("aof replay: ignoring SET with invalid expiry options", "args", args)
				continue
			}
			replay("SET", func() error { return s.Set(args[1], args[2], expiry) })
		case "DEL":
			if len(args) >= 2 {
				replay("DEL", func() error { _, err := s.Del(args[1:]...); return err })
			}
		case "HSET":
			if len(args) >= 4 {
				replay("HSET", func() error { _, err := s.HSet(args[1], args[2], args[3]); return err })
			}
		case "HDEL":
			if len(args) >= 3 {
				replay("HDEL", func() error { _, err := s.HDel(args[1], args[2:]...); return err })
			}
		case "INCR":
			if len(args) >= 2 {
				replay("INCR", func() error { _, err := s.Incr(args[1]); return err })
			}
		case "LPUSH":
			if len(args) >= 3 {
				replay("LPUSH", func() error { _, err := s.LPush(args[1], args[2:]...); return err })
			}
		case "RPUSH":
			if len(args) >= 3 {
				replay("RPUSH", func() error { _, err := s.RPush(args[1], args[2:]...); return err })
			}
		case "LPOP":
			if len(args) >= 2 {
				replay("LPOP", func() error { _, err := s.LPop(args[1]); return err })
			}
		case "RPOP":
			if len(args) >= 2 {
				replay("RPOP", func() error { _, err := s.RPop(args[1]); return err })
			}
		case "LTRIM":
			if len(args) >= 4 {
				start, _ := strconv.Atoi(args[2])
				stop, _ := strconv.Atoi(args[3])
				replay("LTRIM", func() error { return s.LTrim(args[1], start, stop) })
			}
		case "EXPIREAT":
			// Absolute expiry in whole seconds (Unix timestamp).
			if len(args) >= 3 {
				sec, err := strconv.ParseInt(args[2], 10, 64)
				if err == nil {
					t := time.Unix(sec, 0)
					replay("EXPIREAT", func() error { s.setAbsoluteExpiry(args[1], t); return nil })
				}
			}
		case "PEXPIREAT":
			// Absolute expiry in milliseconds (Unix timestamp). This is what
			// current writes produce, so replay preserves the exact instant.
			if len(args) >= 3 {
				ms, err := strconv.ParseInt(args[2], 10, 64)
				if err == nil {
					t := time.UnixMilli(ms)
					replay("PEXPIREAT", func() error { s.setAbsoluteExpiry(args[1], t); return nil })
				}
			}
		}
	}

	// Entries already past their expiry instant at startup must not linger:
	// drop them now so the first query after restart sees a clean keyspace.
	if removed := s.GC(); removed > 0 {
		slog.Info("aof replay: removed entries already expired at startup", "removed", removed)
	}

	slog.Info("aof file loaded", "commands", count, "path", filename, "component", "aof")
	return nil
}

// parseSetExpiry parses the expiry options trailing a SET command and returns
// the absolute expiry instant. It accepts both legacy relative forms
// (EX seconds, PX milliseconds) and absolute forms (EXAT seconds,
// PXAT milliseconds). An empty option list means the key never expires.
func parseSetExpiry(opts []string) (*time.Time, bool) {
	now := time.Now()
	for i := 0; i+1 < len(opts); i += 2 {
		option := strings.ToUpper(opts[i])
		value, err := strconv.ParseInt(opts[i+1], 10, 64)
		if err != nil {
			return nil, false
		}
		var t time.Time
		switch option {
		case "EX":
			t = now.Add(time.Duration(value) * time.Second)
		case "PX":
			t = now.Add(time.Duration(value) * time.Millisecond)
		case "EXAT":
			t = time.Unix(value, 0)
		case "PXAT":
			t = time.UnixMilli(value)
		default:
			return nil, false
		}
		return &t, true
	}
	if len(opts) == 0 {
		return nil, true
	}
	return nil, false
}

// setAbsoluteExpiry applies an absolute expiry instant to a live key without
// journaling (used while replaying the AOF). Missing or already-expired keys
// are ignored.
func (s *Store) setAbsoluteExpiry(key string, expiresAt time.Time) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]
	if !ok {
		return
	}
	entry.ExpiresAt = &expiresAt
	shard.scheduleExpiry(key, expiresAt)
}

// EnableAOF creates a new AOFWriter and attaches it to the store.
// Subsequent mutating operations will be logged to the AOF.
func (s *Store) EnableAOF(filename string, policy FsyncPolicy) error {
	writer, err := NewAOFWriter(filename, policy)
	if err != nil {
		return err
	}
	s.aof = writer
	slog.Info("aof persistence enabled", "path", filename, "fsync_policy", policy.String(), "component", "aof")
	return nil
}

// DisableAOF closes the current AOF writer and detaches it from the store.
func (s *Store) DisableAOF() error {
	if s.aof != nil {
		if err := s.aof.Close(); err != nil {
			return err
		}
		s.aof = nil
	}
	return nil
}

// appendExpiry appends an absolute millisecond expiry option to a journal
// command. The caller must ensure entry.ExpiresAt is non-nil.
func appendExpiry(cmd []string, expiresAt *time.Time) []string {
	return append(cmd, "PXAT", strconv.FormatInt(expiresAt.UnixMilli(), 10))
}

// RewriteAOF compacts the AOF so that replaying it reconstructs exactly the
// set of keys visible at the swap instant, including their TTLs.
//
// Lock ordering matters: ordinary writers take a shard lock and then aofMu
// (via logAOF), so the rewrite must never hold aofMu while taking a shard
// lock, or the two would deadlock. aofMu is therefore held only in two short
// critical sections — to enable buffering up front and to swap the writer at
// the end. The shard snapshot runs without aofMu.
//
// Correctness under concurrent writes:
//   - While the compacted file is built and swapped in, logAOF mirrors every
//     mutating command into a buffer. After the swap the buffered commands are
//     appended to the new file, so no mutation during the rewrite is lost.
//   - All aof pointer/buffer transitions happen under aofMu, which also
//     serializes logAOF, so writers never observe a nil or closed writer.
func (s *Store) RewriteAOF() error {
	// Phase 1: claim the rewrite and turn on command buffering.
	s.aofMu.Lock()
	if s.rewriteInProgress || s.aof == nil {
		s.aofMu.Unlock()
		return nil
	}
	filename := s.aof.Filename()
	policy := s.aof.FsyncPolicy()
	s.rewriteInProgress = true
	s.rewriting = true
	s.rewriteBuf = s.rewriteBuf[:0]
	s.aofMu.Unlock()

	abort := func() {
		s.aofMu.Lock()
		s.rewriting = false
		s.rewriteInProgress = false
		s.rewriteBuf = nil
		s.aofMu.Unlock()
	}

	tmpFile := filename + ".tmp"
	f, err := os.Create(tmpFile)
	if err != nil {
		abort()
		return fmt.Errorf("failed to create temp AOF file: %w", err)
	}

	bw := bufio.NewWriter(f)
	now := time.Now()

	// Snapshot every visible entry. One shard is read-locked at a time so
	// writers on other shards are unaffected. No aofMu is held here.
	for _, shard := range s.shards {
		shard.mu.RLock()
		var writeErr error
		for key, entry := range shard.data {
			if entry.ExpiresAt != nil && now.After(*entry.ExpiresAt) {
				continue
			}
			entryRewriteCommands(key, entry, func(cmd []string) bool {
				if _, werr := bw.Write(resp.FormatCommand(cmd)); werr != nil {
					writeErr = werr
					return false
				}
				return true
			})
			if writeErr != nil {
				break
			}
		}
		shard.mu.RUnlock()
		if writeErr != nil {
			f.Close()
			os.Remove(tmpFile)
			abort()
			return fmt.Errorf("failed to write AOF entry: %w", writeErr)
		}
	}

	if err := bw.Flush(); err != nil {
		f.Close()
		os.Remove(tmpFile)
		abort()
		return fmt.Errorf("failed to flush temp AOF file: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpFile)
		abort()
		return fmt.Errorf("failed to sync temp AOF file: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpFile)
		abort()
		return fmt.Errorf("failed to close temp AOF file: %w", err)
	}

	// Phase 2: swap the writer under aofMu. The buffering flag stays on until
	// the new writer is installed, so every concurrent logAOF keeps mirroring.
	s.aofMu.Lock()

	// AOF may have been disabled while the temp file was being built.
	if s.aof == nil {
		s.rewriting = false
		s.rewriteInProgress = false
		s.rewriteBuf = nil
		s.aofMu.Unlock()
		os.Remove(tmpFile)
		return nil
	}

	if err := s.aof.Close(); err != nil {
		s.rewriting = false
		s.rewriteInProgress = false
		s.rewriteBuf = nil
		s.aofMu.Unlock()
		os.Remove(tmpFile)
		return fmt.Errorf("failed to close current AOF: %w", err)
	}

	if err := os.Rename(tmpFile, filename); err != nil {
		s.rewriting = false
		s.rewriteInProgress = false
		s.rewriteBuf = nil
		s.aofMu.Unlock()
		os.Remove(tmpFile)
		return fmt.Errorf("failed to rename temp AOF file: %w", err)
	}

	newAof, err := NewAOFWriter(filename, policy)
	if err != nil {
		s.rewriting = false
		s.rewriteInProgress = false
		s.rewriteBuf = nil
		s.aofMu.Unlock()
		return fmt.Errorf("failed to reopen AOF file: %w", err)
	}

	// Replay every command logged during the rewrite onto the new writer.
	buffered := s.rewriteBuf
	for _, cmd := range buffered {
		if err := newAof.LogOperation(cmd); err != nil {
			slog.Error("aof rewrite: failed to append buffered command", "error", err)
		}
	}

	s.aof = newAof
	s.rewriting = false
	s.rewriteInProgress = false
	s.rewriteBuf = nil
	s.aofMu.Unlock()

	slog.Info("aof rewrite complete", "path", filename, "buffered_commands", len(buffered), "component", "aof")
	return nil
}

// entryRewriteCommands emits the journal command(s) needed to reconstruct one
// entry. TTLs are preserved for every type using an absolute PXAT/PEXPIREAT
// instant. The emit callback is invoked once per command; rewriting stops
// early if it returns false.
func entryRewriteCommands(key string, entry *Entry, emit func([]string) bool) {
	switch v := entry.Value.(type) {
	case string:
		cmd := []string{"SET", key, v}
		if entry.ExpiresAt != nil {
			cmd = appendExpiry(cmd, entry.ExpiresAt)
		}
		emit(cmd)
	case int64:
		cmd := []string{"SET", key, strconv.FormatInt(v, 10)}
		if entry.ExpiresAt != nil {
			cmd = appendExpiry(cmd, entry.ExpiresAt)
		}
		emit(cmd)
	case float64:
		cmd := []string{"SET", key, strconv.FormatFloat(v, 'f', -1, 64)}
		if entry.ExpiresAt != nil {
			cmd = appendExpiry(cmd, entry.ExpiresAt)
		}
		emit(cmd)
	case *Hash:
		// A hash is reconstructed with one HSET per field; its key-level TTL
		// is emitted as a separate absolute expiry command.
		fields := v.GetFields()
		for field, val := range fields {
			if !emit([]string{"HSET", key, field, val}) {
				return
			}
		}
		if entry.ExpiresAt != nil {
			emit([]string{"PEXPIREAT", key, strconv.FormatInt(entry.ExpiresAt.UnixMilli(), 10)})
		}
	case *List:
		elements := v.GetElements()
		if len(elements) > 0 {
			cmd := append([]string{"RPUSH", key}, elements...)
			if entry.ExpiresAt != nil {
				cmd = appendExpiry(cmd, entry.ExpiresAt)
			}
			emit(cmd)
		}
	}
}
