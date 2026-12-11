package connector

import (
	"runtime"
	"testing"
)

// TestMemoryStableUnderChurn asserts that with a stable resident population,
// sustained bind/kick/reconnect churn does not grow heap monotonically: after
// GC, heap at the end of a long churn run must stay within 20% of the heap
// measured after an identical earlier run, because every displaced agent and
// map entry is removed rather than retained.
func TestMemoryStableUnderChurn(t *testing.T) {
	sm := NewSessionMap()
	const residents = 200

	measure := func() uint64 {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc
	}

	churn := func(rounds int) {
		var seq int64 = 500000
		for r := 0; r < rounds; r++ {
			for i := 0; i < residents; i++ {
				uid := int64(100 + i)
				// Keep one stable owner per uid.
				if _, err := sm.GetAgentByUserId(uid); err != nil {
					a := newBenchAgent(seq, 0)
					seq++
					if err := sm.AddSession(a); err != nil {
						continue
					}
					a.MarkActive()
					sm.Bind(a, uid)
				}
			}
			// Reconnect every resident: new agent supersedes and displaces the
			// old one, which is then closed and removed.
			for i := 0; i < residents; i++ {
				uid := int64(100 + i)
				a := newBenchAgent(seq, 0)
				seq++
				if err := sm.AddSession(a); err != nil {
					continue
				}
				a.MarkActive()
				if old := sm.Bind(a, uid); old != nil {
					old.KickMessage("replaced")
					old.Close()
					sm.DelSession(old.(*benchAgent))
				}
			}
		}
	}

	// Warm up so one-time allocations (map growth, pools) settle.
	churn(20)
	baseline := measure()

	// A much longer run of the same churn pattern.
	churn(100)
	after := measure()

	if sm.GetSessionCount() != residents {
		t.Fatalf("resident count drifted: %d, want %d", sm.GetSessionCount(), residents)
	}

	growth := float64(0)
	if after > baseline {
		growth = float64(after-baseline) / float64(baseline)
	}
	t.Logf("heap baseline=%d after=%d growth=%.2f%%", baseline, after, growth*100)
	if growth > 0.20 {
		t.Fatalf("heap grew %.2f%% under stable residency, want <= 20%%", growth*100)
	}
}
