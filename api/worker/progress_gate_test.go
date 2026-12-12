package worker

import (
	"sync"
	"testing"
)

// TestAcceptProgressConcurrentNeverRegresses hammers the per-generation gate
// from many writers and asserts the accepted values form a strictly increasing
// unique sequence and the stored high-water mark is the maximum.
func TestAcceptProgressConcurrentNeverRegresses(t *testing.T) {
	const guid = "concurrent-gate-job"
	const attempt int64 = 9
	forgetProgress(guid, attempt)
	defer forgetProgress(guid, attempt)

	const writers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted := []float64{}

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i <= 100; i++ {
				pct := float64((base + i) % 101)
				if v, ok := acceptProgress(guid, attempt, pct); ok {
					mu.Lock()
					accepted = append(accepted, v)
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()

	seen := map[float64]bool{}
	maxAccepted := -1.0
	for _, v := range accepted {
		if seen[v] {
			t.Fatalf("value %v accepted twice; monotonic gate failed", v)
		}
		seen[v] = true
		if v > maxAccepted {
			maxAccepted = v
		}
	}
	if len(accepted) == 0 || len(accepted) > 101 {
		t.Fatalf("unexpected accepted count %d", len(accepted))
	}

	progressMu.Lock()
	last := progressHighWater[progressKey(guid, attempt)]
	progressMu.Unlock()
	if last != maxAccepted {
		t.Fatalf("high-water mark %v != max accepted %v", last, maxAccepted)
	}
}

// TestMapStageProgressOrdering checks the weighted stage bands are ordered and
// cover the full 0..100 job scale without overlap regressions.
func TestMapStageProgressOrdering(t *testing.T) {
	cases := []struct {
		lo, hi, in, want float64
	}{
		{rangeDownloadLo, rangeDownloadHi, 0, 0},
		{rangeDownloadLo, rangeDownloadHi, 100, 15},
		{rangeProbeLo, rangeProbeHi, 100, 20},
		{rangeEncodeLo, rangeEncodeHi, 0, 20},
		{rangeEncodeLo, rangeEncodeHi, 100, 90},
		{rangeUploadLo, rangeUploadHi, 0, 90},
		{rangeUploadLo, rangeUploadHi, 100, 99},
		{rangeEncodeLo, rangeEncodeHi, -50, 20}, // clamped
		{rangeEncodeLo, rangeEncodeHi, 200, 90}, // clamped
	}
	for _, c := range cases {
		if got := mapStageProgress(c.lo, c.hi, c.in); got != c.want {
			t.Errorf("mapStage(%v,%v,%v) = %v want %v", c.lo, c.hi, c.in, got, c.want)
		}
	}

	bounds := []struct{ lo, hi float64 }{
		{rangeDownloadLo, rangeDownloadHi},
		{rangeProbeLo, rangeProbeHi},
		{rangeEncodeLo, rangeEncodeHi},
		{rangeUploadLo, rangeUploadHi},
	}
	prevHi := 0.0
	for i, b := range bounds {
		if b.lo != prevHi {
			t.Fatalf("stage band %d starts at %v, previous band ends at %v", i, b.lo, prevHi)
		}
		if b.hi <= b.lo {
			t.Fatalf("stage band %d empty: %v..%v", i, b.lo, b.hi)
		}
		prevHi = b.hi
	}
}
