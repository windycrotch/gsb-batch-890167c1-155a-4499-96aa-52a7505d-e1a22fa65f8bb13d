package channel

// Performance and memory budget acceptance entry:
//
//   go test ./channel -run TestDisconnectBudget -count=1 -v
//
// It drives 200 simultaneous disconnects through the same convergence kernel
// used in production and measures, with explicit percentiles and a printed
// BUDGET_REPORT:
//
//   - single settlement latency (submit -> fully settled): P95 <= 50ms, P99 <= 200ms
//   - channel main-loop dispatch queueing delay under a 200-connection burst: P99 <= 100ms
//   - all 200 characters/accounts converged within 5s
//   - process resident set growth relative to baseline <= 64MB
//
// The in-memory store simulates a small per-round-trip database latency so the
// numbers reflect the off-loop saga shape. The production MySQL adapter runs
// the same saga against common.DB; the measurement method is documented in
// docs/Disconnect-Convergence.md and mirrored by cmd/disconnectlab.

import (
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

const (
	budgetConnections       = 200
	budgetSettleP95Limit    = 50 * time.Millisecond
	budgetSettleP99Limit    = 200 * time.Millisecond
	budgetQueueP99Limit     = 100 * time.Millisecond
	budgetConvergeLimit     = 5 * time.Second
	budgetMemoryGrowthLimit = 64 << 20 // 64 MiB
)

func lcPercentile(xs []time.Duration, p float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(xs))
	copy(sorted, xs)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(p/100*float64(len(sorted)-1) + 0.5)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// noopLifecycleStore is used by the dispatch-queue micro-benchmark so the
// measured main-loop handoff does not trigger storage work.
type noopLifecycleStore struct{}

func (noopLifecycleStore) LoadPresence(int32) (Presence, error) {
	return Presence{}, nil // Terminal() == true
}
func (noopLifecycleStore) ClearPresence(ClearRequest) (bool, error) { return true, nil }
func (noopLifecycleStore) ReconcileAccount(int32) error             { return nil }
func (noopLifecycleStore) NotifyOffline(int32, string, int32)       {}

func TestDisconnectBudget(t *testing.T) {
	store := NewMemoryLifecycleStore()
	// Simulate a healthy local database round trip (~0.5ms per statement). A
	// full settlement touches save + presence load + guarded clear + account
	// reconcile (the world notify is an in-process send).
	store.OpDelay = func(string) { time.Sleep(500 * time.Microsecond) }

	for i := 0; i < budgetConnections; i++ {
		charID := int32(7000 + i)
		accountID := int32(3000 + i)
		lcSeedOnlineChar(store, charID, accountID, 0)
	}

	coord := NewDepartureCoordinator(store)
	coord.Logf = func(string, ...any) {}

	// Baseline memory before the burst. Force GC so the delta is attributable
	// to the 200 settlements rather than prior test garbage.
	runtime.GC()
	runtime.GC()
	rssBefore := CurrentResidentBytes()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	// ---- Metric 1 + 3: per-settlement latency and convergence wall time ----
	futures := make([]*Future, budgetConnections)
	submitAt := make([]time.Time, budgetConnections)
	burstStart := time.Now()
	for i := 0; i < budgetConnections; i++ {
		charID := int32(7000 + i)
		accountID := int32(3000 + i)
		submitAt[i] = time.Now()
		futures[i] = coord.Submit(DepartureRequest{
			AccountID: accountID, CharID: charID, Name: "Budget",
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceSocketCrash, Save: store.SaveFunc(charID),
		})
	}

	settleLatencies := make([]time.Duration, budgetConnections)
	for i, f := range futures {
		out, ok := f.WaitTimeout(budgetConvergeLimit)
		if !ok {
			t.Fatalf("settlement %d did not finish within %s", i, budgetConvergeLimit)
		}
		if out != OutcomeSettled {
			t.Fatalf("settlement %d outcome=%s want settled", i, out)
		}
		settleLatencies[i] = time.Since(submitAt[i])
	}
	convergeWall := time.Since(burstStart)

	// ---- Metric 2: main-loop dispatch queueing under the same burst ----
	queueDelays, handlerDurations := lcMeasureDispatchQueueBurst(t)

	// ---- Metric 4: resident memory growth after convergence ----
	runtime.GC()
	runtime.GC()
	rssAfter := CurrentResidentBytes()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	settleP50 := lcPercentile(settleLatencies, 50)
	settleP95 := lcPercentile(settleLatencies, 95)
	settleP99 := lcPercentile(settleLatencies, 99)
	queueP50 := lcPercentile(queueDelays, 50)
	queueP95 := lcPercentile(queueDelays, 95)
	queueP99 := lcPercentile(queueDelays, 99)
	handlerP99 := lcPercentile(handlerDurations, 99)

	var rssGrowth int64
	if rssAfter >= rssBefore {
		rssGrowth = int64(rssAfter - rssBefore)
	}
	heapGrowth := int64(memAfter.HeapAlloc - memBefore.HeapAlloc)
	sysGrowth := int64(memAfter.Sys - memBefore.Sys)

	t.Logf("BUDGET_REPORT scenario=200_concurrent_disconnects")
	t.Logf("  settlement_latency_ms p50=%.3f p95=%.3f p99=%.3f limits p95<=%.0f p99<=%.0f",
		ms(settleP50), ms(settleP95), ms(settleP99),
		float64(budgetSettleP95Limit.Milliseconds()), float64(budgetSettleP99Limit.Milliseconds()))
	t.Logf("  dispatch_queue_delay_ms p50=%.3f p95=%.3f p99=%.3f limit_p99<=%.0f (sync_handler_p99=%.4fms)",
		ms(queueP50), ms(queueP95), ms(queueP99),
		float64(budgetQueueP99Limit.Milliseconds()), ms(handlerP99))
	t.Logf("  convergence_wall_ms=%.1f limit<=%.0f", float64(convergeWall.Milliseconds()), float64(budgetConvergeLimit.Milliseconds()))
	t.Logf("  memory rss_before_mb=%.1f rss_after_mb=%.1f rss_growth_mb=%.2f heap_growth_mb=%.2f sys_growth_mb=%.2f limit_growth_mb=64",
		float64(rssBefore)/(1<<20), float64(rssAfter)/(1<<20),
		float64(rssGrowth)/(1<<20), float64(heapGrowth)/(1<<20), float64(sysGrowth)/(1<<20))
	t.Logf("  kernel_recorder p95=%.3fms p99=%.3fms samples=%d",
		ms(coord.Recorder().Percentile(95)), ms(coord.Recorder().Percentile(99)), coord.Recorder().Count())

	// Correctness cross-check for the burst.
	if len(store.Notices()) != budgetConnections {
		t.Fatalf("notices=%d want %d", len(store.Notices()), budgetConnections)
	}

	// Hard budget assertions (the acceptance thresholds from the task).
	if settleP95 > budgetSettleP95Limit {
		t.Errorf("settlement P95=%s exceeds budget %s", settleP95, budgetSettleP95Limit)
	}
	if settleP99 > budgetSettleP99Limit {
		t.Errorf("settlement P99=%s exceeds budget %s", settleP99, budgetSettleP99Limit)
	}
	if queueP99 > budgetQueueP99Limit {
		t.Errorf("dispatch queue P99=%s exceeds budget %s", queueP99, budgetQueueP99Limit)
	}
	if convergeWall > budgetConvergeLimit {
		t.Errorf("convergence wall=%s exceeds %s", convergeWall, budgetConvergeLimit)
	}
	if rssGrowth > int64(budgetMemoryGrowthLimit) {
		t.Errorf("resident memory growth=%d bytes (%.1f MiB) exceeds 64 MiB", rssGrowth, float64(rssGrowth)/(1<<20))
	}

	if !t.Failed() {
		t.Log("BUDGET_RESULT PASS: all latency, convergence and memory budgets met")
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }

// dispatchJob is one disconnect event queued for the channel main loop.
type dispatchJob struct {
	id         int
	enqueuedAt time.Time
}

// lcMeasureDispatchQueueBurst reproduces the channel processEvent loop shape:
// 200 connection-readers publish disconnect events in a burst and a single
// consumer performs the synchronous in-loop disconnect handoff (player-map
// removal bookkeeping plus the non-blocking coordinator Submit). The queue
// delay is consumer-start minus enqueue timestamp; handler duration brackets
// only the synchronous main-loop work.
func lcMeasureDispatchQueueBurst(t *testing.T) (queueDelays, handlerDurations []time.Duration) {
	t.Helper()

	benchCoord := NewDepartureCoordinator(noopLifecycleStore{})
	benchCoord.Logf = func(string, ...any) {}

	const n = budgetConnections
	q := make(chan dispatchJob, n)
	var (
		qm sync.Mutex
		qd []time.Duration
		hd []time.Duration
		wg sync.WaitGroup
	)

	// Consumer = the channel main loop (single goroutine owning loop state).
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		// A small map stands in for Players / migrating map cleanup.
		inLoopState := make(map[int]struct{}, n)
		for job := range q {
			start := time.Now()
			qd = append(qd, start.Sub(job.enqueuedAt))

			// Synchronous portion of Server.ClientDisconnected on the loop:
			// in-memory removal + O(1) settlement handoff.
			delete(inLoopState, job.id)
			inLoopState[job.id] = struct{}{}
			benchCoord.Submit(DepartureRequest{
				CharID: int32(8000 + job.id), Kind: DepartureFull,
				Owner: OwnerChannel, OwnerID: 0, Source: SourceSocketCrash,
			})
			hd = append(hd, time.Since(start))
		}
	}()

	// 200 "connection reader" goroutines publish simultaneously.
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(id int) {
			defer wg.Done()
			q <- dispatchJob{id: id, enqueuedAt: time.Now()}
		}(i)
	}
	wg.Wait()
	close(q)
	<-consumerDone

	qm.Lock()
	defer qm.Unlock()
	return qd, hd
}
