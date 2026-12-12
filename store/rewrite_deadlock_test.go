package store

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestRewrite_ConcurrentWithTransactions stress-tests lock ordering. A
// transaction takes every shard write lock and then journals (shard ->
// aofMu), while an AOF rewrite must never hold aofMu across a shard lock.
// A lock-order inversion deadlocks here; the watchdog fails the test.
func TestRewrite_ConcurrentWithTransactions(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/aof"

	s := New(&StoreConfig{GCInterval: -1})
	if err := s.EnableAOF(path, FsyncNo); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()

	done := make(chan struct{})
	go func() {
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			panic("deadlock: transactions and AOF rewrite did not finish")
		}
	}()

	const txWorkers = 6
	var wg sync.WaitGroup
	wg.Add(txWorkers + 1)

	// Transactions: LockAll -> mutate+journal under all shard locks -> UnlockAll.
	for w := 0; w < txWorkers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				s.LockAll()
				if err := s.SetUnlocked("tx-"+strconv.Itoa(id)+"-"+strconv.Itoa(i), "v", nil); err != nil {
					t.Errorf("SetUnlocked: %v", err)
				}
				s.UnlockAll()
			}
		}(w)
	}

	// Repeated rewrites racing the transactions.
	go func() {
		defer wg.Done()
		for i := 0; i < 25; i++ {
			if err := s.RewriteAOF(); err != nil {
				t.Errorf("rewrite %d: %v", i, err)
			}
		}
	}()

	wg.Wait()
	close(done)

	// The final compacted AOF must replay to the same visible key count.
	expected := s.Count()
	s.Shutdown()
	s2 := New(&StoreConfig{GCInterval: -1})
	defer s2.Shutdown()
	if err := s2.LoadAOF(path); err != nil {
		t.Fatal(err)
	}
	if s2.Count() != expected {
		t.Fatalf("replayed count = %d, want %d", s2.Count(), expected)
	}
}

// TestRewrite_BackgroundNoopWhenRunning ensures a second concurrent rewrite
// does not corrupt state and both complete cleanly.
func TestRewrite_BackgroundNoopWhenRunning(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/aof"

	s := New(&StoreConfig{GCInterval: -1})
	if err := s.EnableAOF(path, FsyncNo); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()

	for i := 0; i < 500; i++ {
		if err := s.Set("k-"+strconv.Itoa(i), "v", nil); err != nil {
			t.Fatal(err)
		}
	}

	s.RewriteAOFBackground()
	s.RewriteAOFBackground()
	s.WaitForBackgroundTasks()

	if s.Count() != 500 {
		t.Fatalf("count = %d, want 500", s.Count())
	}
}
