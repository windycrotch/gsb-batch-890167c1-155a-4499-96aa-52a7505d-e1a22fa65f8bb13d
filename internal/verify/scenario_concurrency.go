package verify

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

// runConcurrency proves the headline guarantee:
//
//	20 triggers for one input started inside a 200ms window -> exactly one
//	real packaging command process; all 20 HTTP calls succeed and return within
//	300ms; the origin record written by the winning run is observable while
//	the command runs and is removed immediately afterwards; the lock is freed;
//	a later trigger starts a second run (re-arming).
func runConcurrency(ctx context.Context, opts Options) ScenarioReport {
	start := time.Now()
	sr := ScenarioReport{Name: "concurrency", Title: "20x trigger in 200ms -> 1 execution", Stats: map[string]string{}}

	h, err := NewHarness(ctx, opts)
	if err != nil {
		sr.Checks = append(sr.Checks, check("harness", false, err.Error()))
		sr.Duration = time.Since(start)
		sr.OK = false
		return sr
	}
	defer h.Close()

	// The helper keeps the single packaging process alive long enough to
	// observe the in-flight origin record and to make the dedup window real.
	h.Helper.SetSleep(opts.JobSleep)

	n := opts.BurstN
	results := make([]callResult, n)
	startOffsets := make([]time.Duration, n)

	barrier := make(chan struct{})
	var wg sync.WaitGroup

	t0 := time.Now()

	for i := 0; i < n; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			<-barrier

			begin := time.Now()
			startOffsets[i] = begin.Sub(t0)
			results[i] = h.Trigger(ctx, h.InputID)
		}(i)
	}

	close(barrier)

	// Continuously sample the origin store through the same interface the
	// routing read path uses, recording the best live observation while the
	// winning packaging process runs.
	probe := newOriginProbe(h)
	probe.start(ctx)

	wg.Wait()
	burstWall := time.Since(t0)

	// ---- Assertions over the burst calls ----
	var failures []string
	maxLatency := time.Duration(0)
	maxOffset := time.Duration(0)
	acceptedRunID := ""
	acceptedCount := 0
	coalescedCount := 0
	statuses := map[int]int{}

	latencies := make([]time.Duration, 0, n)

	for i, r := range results {
		latencies = append(latencies, r.latency)

		if r.err != nil {
			failures = append(failures, fmt.Sprintf("call %d: %v", i, r.err))
		} else {
			statuses[r.status]++
			if r.status < 200 || r.status >= 300 {
				failures = append(failures, fmt.Sprintf("call %d: unexpected status %d body=%s", i, r.status, r.rawBody))
			}
		}

		if r.latency > maxLatency {
			maxLatency = r.latency
		}

		if startOffsets[i] > maxOffset {
			maxOffset = startOffsets[i]
		}

		if r.resp.Data.Accepted {
			acceptedCount++
			acceptedRunID = r.resp.Data.RunID
		} else if r.resp.Data.Status == "coalesced" {
			coalescedCount++
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	medianLatency := latencies[len(latencies)/2]

	sr.Checks = append(sr.Checks, check(
		"all_20_calls_succeed",
		len(failures) == 0,
		fmt.Sprintf("statuses=%v failures=%v", statuses, failures),
	))

	sr.Checks = append(sr.Checks, check(
		"all_triggers_arrive_within_200ms",
		maxOffset <= opts.BurstWindow,
		fmt.Sprintf("max start offset=%s (limit %s)", maxOffset, opts.BurstWindow),
	))

	sr.Checks = append(sr.Checks, check(
		"all_calls_return_within_300ms",
		maxLatency <= opts.CallMaxLatency,
		fmt.Sprintf("max response latency=%s median=%s (limit %s)", maxLatency, medianLatency, opts.CallMaxLatency),
	))

	sr.Checks = append(sr.Checks, check(
		"exactly_one_call_accepted",
		acceptedCount == 1 && acceptedRunID != "",
		fmt.Sprintf("accepted=%d run_id=%s coalesced=%d", acceptedCount, acceptedRunID, coalescedCount),
	))

	sr.Checks = append(sr.Checks, check(
		"nineteen_calls_coalesced",
		coalescedCount == n-1,
		fmt.Sprintf("coalesced=%d expected=%d", coalescedCount, n-1),
	))

	// Wait for the single run to fully finish (cleanup + lock release).
	if !h.WaitProcessed(ctx, 1, 10*time.Second) {
		sr.Checks = append(sr.Checks, check("single_run_completes", false, "timed out waiting for Processed=1"))
	} else {
		sr.Checks = append(sr.Checks, check("single_run_completes", true, "the accepted run reached the end of the lifecycle"))
	}

	probe.stop()
	obs, saw := probe.best()

	callCount, err := h.HelperCalls()
	if err != nil {
		sr.Checks = append(sr.Checks, check("helper_invocation_count", false, err.Error()))
	} else {
		sr.Checks = append(sr.Checks, check(
			"exactly_one_packaging_command_execution",
			callCount == 1,
			fmt.Sprintf("pack-helper process invocations=%d (counter log: %s)", callCount, h.CounterPath()),
		))
	}

	snap := h.Metrics.Snapshot()
	sr.Checks = append(sr.Checks, check(
		"metrics_dedup_counts",
		snap.TriggersTotal == int64(n) && snap.AcceptedTotal == 1 && snap.CoalescedTotal == int64(n-1) &&
			snap.ExecutorInvocations == 1,
		fmt.Sprintf("triggers=%d accepted=%d coalesced=%d executor_calls=%d",
			snap.TriggersTotal, snap.AcceptedTotal, snap.CoalescedTotal, snap.ExecutorInvocations),
	))

	// Origin was observable while the run was active and carries this run token.
	originOK := saw && obs.exists && obs.address == h.Cfg.OriginBaseURL && obs.token == acceptedRunID && obs.remaining > 0
	sr.Checks = append(sr.Checks, check(
		"origin_resolvable_during_run_with_this_run_token",
		originOK,
		fmt.Sprintf("observed=%+v expected address=%s token=%s", obs, h.Cfg.OriginBaseURL, acceptedRunID),
	))

	// After completion the record must be gone immediately (not waiting for TTL).
	if addr, token, remaining, exists := h.Origins.Inspect(h.InputID); exists {
		sr.Checks = append(sr.Checks, check("origin_cleaned_immediately", false,
			fmt.Sprintf("record still present after run: addr=%s token=%s ttl=%s", addr, token, remaining)))
	} else {
		sr.Checks = append(sr.Checks, check("origin_cleaned_immediately", true, "origin record deleted by token-scoped cleanup before TTL expiry"))
	}

	sr.Checks = append(sr.Checks, check(
		"lock_released_after_run",
		!h.Locks.Held(h.InputID),
		"MemoryRunLock reports no live owner for the input",
	))

	sr.Checks = append(sr.Checks, check(
		"origin_cleanup_was_token_owned",
		snap.OriginCleanupsOwned == 1 && snap.OriginCleanupsForeign == 0,
		fmt.Sprintf("owned_deletes=%d foreign_skips=%d", snap.OriginCleanupsOwned, snap.OriginCleanupsForeign),
	))

	// ---- Re-arm: a trigger after the run must start a brand-new round ----
	rearm := h.Trigger(ctx, h.InputID)
	if rearm.err != nil || rearm.status < 200 || rearm.status >= 300 {
		sr.Checks = append(sr.Checks, check("rearm_trigger_succeeds", false,
			fmt.Sprintf("status=%d err=%v body=%s", rearm.status, rearm.err, rearm.rawBody)))
	} else {
		sr.Checks = append(sr.Checks, check("rearm_trigger_succeeds", true,
			fmt.Sprintf("status=%d accepted=%v run=%s", rearm.status, rearm.resp.Data.Accepted, rearm.resp.Data.RunID)))
	}

	if !h.WaitProcessed(ctx, 2, 10*time.Second) {
		sr.Checks = append(sr.Checks, check("second_run_completes", false, "timed out waiting for Processed=2"))
	} else {
		callCount2, _ := h.HelperCalls()
		snap2 := h.Metrics.Snapshot()

		rearmOK := callCount2 == 2 && snap2.AcceptedTotal == 2 && snap2.CoalescedTotal == int64(n-1) &&
			snap2.ExecutorInvocations == 2 && snap2.ProcessSucceededTotal == 2

		sr.Checks = append(sr.Checks, check(
			"new_round_executes_after_completion",
			rearmOK,
			fmt.Sprintf("helper_calls=%d accepted=%d coalesced=%d executor_calls=%d succeeded=%d",
				callCount2, snap2.AcceptedTotal, snap2.CoalescedTotal, snap2.ExecutorInvocations, snap2.ProcessSucceededTotal),
		))

		if _, _, _, exists := h.Origins.Inspect(h.InputID); exists {
			sr.Checks = append(sr.Checks, check("second_origin_cleaned", false, "origin record残留 after second run"))
		} else {
			sr.Checks = append(sr.Checks, check("second_origin_cleaned", true, "second run origin record cleaned up"))
		}

		sr.Checks = append(sr.Checks, check("second_lock_released", !h.Locks.Held(h.InputID), "lock free after second run"))
	}

	sr.Stats["burst_wall"] = burstWall.String()
	sr.Stats["max_request_start_offset"] = maxOffset.String()
	sr.Stats["max_response_latency"] = maxLatency.String()
	sr.Stats["median_response_latency"] = medianLatency.String()
	sr.Stats["status_counts"] = fmt.Sprintf("%v", statuses)
	sr.Stats["helper_invocations_final"] = fmt.Sprintf("%d", mustCount(h))

	sr.Duration = time.Since(start)
	sr.OK = allChecksPass(sr.Checks)

	return sr
}

type originObservation struct {
	address   string
	token     string
	remaining time.Duration
	exists    bool
	samples   int
}

// originProbe samples MemoryOriginRecords on a tight ticker and keeps the
// best live observation (longest remaining TTL) plus the number of live
// samples. It never participates in the chain, so it cannot influence it.
type originProbe struct {
	h       *Harness
	mu      sync.Mutex
	bestObs originObservation
	stopCh  chan struct{}
	done    chan struct{}
}

func newOriginProbe(h *Harness) *originProbe {
	return &originProbe{h: h, stopCh: make(chan struct{}), done: make(chan struct{})}
}

func (p *originProbe) start(ctx context.Context) {
	go func() {
		defer close(p.done)

		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-p.stopCh:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				addr, token, remaining, exists := p.h.Origins.Inspect(p.h.InputID)
				if !exists {
					continue
				}

				p.mu.Lock()
				p.bestObs.samples++

				if remaining > p.bestObs.remaining || p.bestObs.address == "" {
					p.bestObs = originObservation{
						address:   addr,
						token:     token,
						remaining: remaining,
						exists:    true,
						samples:   p.bestObs.samples,
					}
				}
				p.mu.Unlock()
			}
		}
	}()
}

func (p *originProbe) stop() {
	close(p.stopCh)
	<-p.done
}

func (p *originProbe) best() (originObservation, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.bestObs, p.bestObs.exists && p.bestObs.samples > 0
}

func mustCount(h *Harness) int {
	n, _ := h.HelperCalls()
	return n
}

func allChecksPass(checks []Check) bool {
	for _, c := range checks {
		if !c.OK {
			return false
		}
	}

	return true
}
