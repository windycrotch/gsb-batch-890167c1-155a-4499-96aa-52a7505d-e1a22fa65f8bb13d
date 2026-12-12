package store

import (
	"strconv"
	"testing"
	"time"
)

// TestGC_LargeLiveKeyspaceNoInfiniteLoop guards against a regression where a
// chunked full-map GC could restart its scan forever when the first chunk of
// a shard held only live keys. With many more live keys than the batch size,
// GC must still terminate quickly and remove the few expired entries.
func TestGC_LargeLiveKeyspaceNoInfiniteLoop(t *testing.T) {
	s := New(&StoreConfig{GCInterval: -1})
	defer s.Shutdown()

	// Many persistent keys spread across all shards.
	const live = 20000
	for i := 0; i < live; i++ {
		if err := s.Set("live-"+strconv.Itoa(i), "v", nil); err != nil {
			t.Fatal(err)
		}
	}

	// A handful of already-expired keys, interspersed across shards.
	exp := time.Now().Add(-time.Minute)
	for i := 0; i < 20; i++ {
		if err := s.Set("dead-"+strconv.Itoa(i), "v", &exp); err != nil {
			t.Fatal(err)
		}
	}

	if s.Count() != live {
		t.Fatalf("logical count before GC = %d, want %d", s.Count(), live)
	}

	done := make(chan int, 1)
	go func() { done <- s.GC() }()
	select {
	case removed := <-done:
		if removed != 20 {
			t.Fatalf("GC removed %d, want 20", removed)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("GC did not terminate on a large live keyspace (infinite loop)")
	}

	if s.Count() != live {
		t.Fatalf("count after GC = %d, want %d", s.Count(), live)
	}
	if n := physicalCount(s); n != live {
		t.Fatalf("physical entries after GC = %d, want %d", n, live)
	}
}

func physicalCount(s *Store) int {
	n := 0
	for _, shard := range s.shards {
		shard.mu.RLock()
		n += len(shard.data)
		shard.mu.RUnlock()
	}
	return n
}
