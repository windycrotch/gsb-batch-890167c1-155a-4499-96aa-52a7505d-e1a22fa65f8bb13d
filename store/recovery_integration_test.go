package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// tempDirRetry is t.TempDir equivalent with cleanup that retries on Windows,
// where a file handle can remain briefly "in use" after Close (OS/antivirus
// lag), making the immediate RemoveAll fail spuriously.
func tempDirRetry(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "kache-recovery-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for attempt := 0; attempt < 10; attempt++ {
			if err := os.RemoveAll(dir); err == nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		_ = os.RemoveAll(dir) // best effort after retries
	})
	return dir
}

// TestRecovery_RDBThenAOFSequence mirrors the production startup order in
// cmd/server.go: load the RDB snapshot first, then replay the AOF on top.
// Across a restart the live keys must all return and expired keys must all
// be invisible, with the final count matching a pre-shutdown Count().
func TestRecovery_RDBThenAOFSequence(t *testing.T) {
	dir := tempDirRetry(t)
	rdbPath := filepath.Join(dir, "dump.rdb")
	aofPath := filepath.Join(dir, "appendonly.aof")

	s := newTestStore(t)
	if err := s.EnableAOF(aofPath, FsyncAlways); err != nil {
		t.Fatal(err)
	}

	// Persistent key, long-TTL key, and short-TTL key.
	if err := s.Set("persist", "p", nil); err != nil {
		t.Fatal(err)
	}
	long := time.Now().Add(time.Hour)
	if err := s.Set("long", "l", &long); err != nil {
		t.Fatal(err)
	}
	short := time.Now().Add(300 * time.Millisecond)
	if err := s.Set("short", "s", &short); err != nil {
		t.Fatal(err)
	}
	// A key deleted after the snapshot point must stay deleted after restart.
	if err := s.Set("gone", "g", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Del("gone"); err != nil {
		t.Fatal(err)
	}

	preShutdownCount := s.Count()
	if preShutdownCount != 3 {
		t.Fatalf("pre-shutdown count = %d, want 3", preShutdownCount)
	}

	if err := s.SaveRDB(rdbPath); err != nil {
		t.Fatal(err)
	}
	s.Shutdown()
	// Give the background fsync goroutine time to release the file handle
	// (Windows holds handles briefly after close), and pass the short TTL.
	time.Sleep(450 * time.Millisecond)

	s2 := newTestStore(t)
	defer s2.Shutdown()

	// Exact production order: RDB first, then AOF.
	if err := s2.LoadRDB(rdbPath); err != nil {
		t.Fatal(err)
	}
	if err := s2.LoadAOF(aofPath); err != nil {
		t.Fatal(err)
	}

	// Expired key invisible everywhere.
	if _, err := s2.Get("short"); err != ErrKeyNotFound {
		t.Fatalf("expired key visible after restart: %v", err)
	}
	// Deleted key stays deleted.
	if _, err := s2.Get("gone"); err != ErrKeyNotFound {
		t.Fatalf("deleted key resurrected after restart: %v", err)
	}
	// Live keys fully restored.
	if v, err := s2.Get("persist"); err != nil || v != "p" {
		t.Fatalf("persistent key: v=%v err=%v", v, err)
	}
	if v, err := s2.Get("long"); err != nil || v != "l" {
		t.Fatalf("long-ttl key: v=%v err=%v", v, err)
	}
	ttl := s2.TTL("long")
	if ttl <= 50*time.Minute || ttl > time.Hour {
		t.Fatalf("restored long TTL drifted: %v", ttl)
	}

	if got := s2.Count(); got != 2 {
		t.Fatalf("post-restart count = %d, want 2", got)
	}
	if keys := s2.Keys("*"); len(keys) != 2 {
		t.Fatalf("post-restart KEYS = %d, want 2", len(keys))
	}
}
