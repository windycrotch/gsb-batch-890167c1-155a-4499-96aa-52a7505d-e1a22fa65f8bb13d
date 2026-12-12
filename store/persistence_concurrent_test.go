package store

import (
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestPersistence_ConcurrentSnapshotAndRewrite runs an RDB snapshot and an
// AOF rewrite at the same time under a steady write load, then loads both
// artifacts and verifies each reconstructs a consistent visible keyspace
// with no half-written/corrupt files.
func TestPersistence_ConcurrentSnapshotAndRewrite(t *testing.T) {
	dir := tempDirRetry(t)
	rdbPath := filepath.Join(dir, "dump.rdb")
	aofPath := filepath.Join(dir, "appendonly.aof")

	s := New(&StoreConfig{RDBPath: rdbPath, GCInterval: 20 * time.Millisecond})
	if err := s.EnableAOF(aofPath, FsyncNo); err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()

	for i := 0; i < 1000; i++ {
		if err := s.Set("base-"+strconv.Itoa(i), "v", nil); err != nil {
			t.Fatal(err)
		}
	}

	// Steady writes while both persistence operations run.
	stop := make(chan struct{})
	var writerWg sync.WaitGroup
	writerWg.Add(1)
	go func() {
		defer writerWg.Done()
		for batch := 0; ; batch++ {
			select {
			case <-stop:
				return
			default:
			}
			for j := 0; j < 50; j++ {
				_ = s.Set("live-"+strconv.Itoa(batch*50+j), "v", nil)
			}
			time.Sleep(time.Millisecond)
		}
	}()

	var opWg sync.WaitGroup
	opWg.Add(2)
	go func() {
		defer opWg.Done()
		for i := 0; i < 3; i++ {
			if err := s.SaveRDB(rdbPath); err != nil {
				t.Errorf("concurrent SaveRDB: %v", err)
			}
		}
	}()
	go func() {
		defer opWg.Done()
		for i := 0; i < 3; i++ {
			if err := s.RewriteAOF(); err != nil {
				t.Errorf("concurrent RewriteAOF: %v", err)
			}
		}
	}()
	opWg.Wait()
	close(stop)
	writerWg.Wait()

	liveCount := s.Count()

	// The RDB must be loadable and contain only visible keys.
	rdbStore := New(&StoreConfig{GCInterval: -1})
	if err := rdbStore.LoadRDB(rdbPath); err != nil {
		t.Fatalf("RDB produced concurrently is corrupt: %v", err)
	}
	if rdbStore.Count() > liveCount {
		t.Fatalf("RDB count %d exceeds current live count %d", rdbStore.Count(), liveCount)
	}
	rdbStore.Shutdown()

	// The rewritten AOF must replay to the full current visible keyspace.
	s.Shutdown()
	time.Sleep(100 * time.Millisecond) // Windows handle-release lag
	aofStore := New(&StoreConfig{GCInterval: -1})
	defer aofStore.Shutdown()
	if err := aofStore.LoadAOF(aofPath); err != nil {
		t.Fatalf("rewritten AOF is corrupt: %v", err)
	}
	if aofStore.Count() != liveCount {
		t.Fatalf("AOF replay count = %d, want %d", aofStore.Count(), liveCount)
	}
}
