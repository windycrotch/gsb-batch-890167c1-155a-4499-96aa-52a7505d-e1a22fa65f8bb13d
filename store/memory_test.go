package store

import (
	"runtime"
	"testing"
	"time"
)

// TestMemory_DoesNotGrowWithExpiredKeys performs repeated waves of short-TTL
// writes far larger than the live keyspace and verifies that reclaimed
// entries do not accumulate: steady-state heap must stay bounded instead of
// growing linearly with the total number of keys ever created.
func TestMemory_DoesNotGrowWithExpiredKeys(t *testing.T) {
	const live = 20000
	const waves = 12

	s := New(&StoreConfig{GCInterval: 20 * time.Millisecond})
	defer s.Shutdown()

	// Baseline live keyspace.
	for i := 0; i < live; i++ {
		if err := s.Set("live-"+itoaBench(i), "v", nil); err != nil {
			t.Fatal(err)
		}
	}

	measure := func() uint64 {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc
	}

	baseline := measure()

	// physicalEntryCount sums the actual map slots (live + not-yet-reaped
	// dead entries), unlike Count which logically skips expired entries.
	physicalEntryCount := func() int {
		n := 0
		for _, shard := range s.shards {
			shard.mu.RLock()
			n += len(shard.data)
			shard.mu.RUnlock()
		}
		return n
	}

	// Each wave creates as many expiring keys as the entire live keyspace;
	// across the run the number of ever-created keys dwarfs live+expired set.
	for w := 0; w < waves; w++ {
		for i := 0; i < live; i++ {
			exp := time.Now().Add(30 * time.Millisecond)
			if err := s.Set("ephemeral-"+itoaBench(i), "v", &exp); err != nil {
				t.Fatal(err)
			}
		}
		// Wait until the active reaper has physically removed the whole wave,
		// rather than merely until Count (a logical view) stops counting it.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if physicalEntryCount() == live {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if got := physicalEntryCount(); got != live {
			t.Fatalf("wave %d: retained map entries = %d, want %d (reaper not keeping up)", w, got, live)
		}
		if got := s.Count(); got != live {
			t.Fatalf("wave %d: logical count = %d, want %d", w, got, live)
		}
	}

	final := measure()

	// 2.5x baseline is a deliberately generous bound for runtime/GC noise.
	// A leak that retained every ephemeral entry would grow heap roughly
	// in proportion to waves (12x) and blow straight past it.
	if final > baseline*5/2 {
		t.Fatalf("heap grew with expired-key churn: baseline=%d final=%d (%.1fx)",
			baseline, final, float64(final)/float64(baseline))
	}

	// And the maps themselves must not retain ephemeral entries.
	if totalEntries := physicalEntryCount(); totalEntries != live {
		t.Fatalf("retained map entries = %d, want %d", totalEntries, live)
	}
}
