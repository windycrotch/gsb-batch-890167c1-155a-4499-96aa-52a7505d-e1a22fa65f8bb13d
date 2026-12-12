package verify

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/google/uuid"
)

// latencyStats is the measured result of one benchmark phase.
type latencyStats struct {
	total     int
	measured  int
	errors    int64
	non2xx    int64
	accepted  int64
	coalesced int64
	wall      time.Duration
	min       time.Duration
	p50       time.Duration
	p95       time.Duration
	p99       time.Duration
	max       time.Duration
	latencies []time.Duration
}

// runLatency measures the trigger endpoint under 50 concurrent clients in two
// complementary phases:
//
//   - same-input: all calls target one input, so the contended single-flight
//     gate and the coalesced fast path dominate (the exact incident shape:
//     many triggers, one run);
//   - distinct-inputs: calls are spread over 50 seeded inputs, so most calls
//     take the full accepted path (input lookup -> lock acquire -> queue
//     enqueue) under 50-way contention.
//
// Percentiles are computed from client-side end-to-end HTTP latency, which is
// the interface response time the requirement names. Both phases must meet
// P95 <= 200ms and P99 <= 500ms.
func runLatency(ctx context.Context, opts Options) ScenarioReport {
	start := time.Now()
	sr := ScenarioReport{Name: "latency", Title: fmt.Sprintf("%d-concurrency trigger latency (same-input + distinct-inputs)", opts.Concurrency), Stats: map[string]string{}}

	h, err := NewHarness(ctx, opts)
	if err != nil {
		sr.Checks = append(sr.Checks, check("harness", false, err.Error()))
		sr.Duration = time.Since(start)
		sr.OK = false
		return sr
	}
	defer h.Close()

	// Fast packaging command: process spawn + immediate exit. The trigger
	// endpoint never waits for the command.
	h.Helper.SetSleep(0)

	// Warm up connections and caches on the same input (not measured).
	warm := benchmarkTriggers(ctx, h, []uuid.UUID{h.InputID}, opts.Concurrency, opts.Concurrency)
	_ = warm
	h.WaitDrained(ctx, 15*time.Second)

	// Phase A: 300 calls at 50 concurrency against the single contended input.
	same := benchmarkTriggers(ctx, h, []uuid.UUID{h.InputID}, opts.LatencyRequests, opts.Concurrency)
	h.WaitDrained(ctx, 20*time.Second)

	sr.Checks = append(sr.Checks, latencyChecks("same_input", same, opts)...)

	// Phase B: spread calls over `concurrency` distinct seeded inputs.
	distinctIDs := make([]uuid.UUID, opts.Concurrency)
	seedInputs := make([]model.Input, 0, opts.Concurrency)

	for i := range opts.Concurrency {
		id := uuid.New()
		distinctIDs[i] = id
		seedInputs = append(seedInputs, model.Input{ID: id, Name: fmt.Sprintf("latency-input-%d", i), Format: "rtmp"})
	}

	h.Inputs.Seed(seedInputs...)

	distinct := benchmarkTriggers(ctx, h, distinctIDs, opts.LatencyRequests, opts.Concurrency)
	h.WaitDrained(ctx, 30*time.Second)

	sr.Checks = append(sr.Checks, latencyChecks("distinct_inputs", distinct, opts)...)

	sr.Stats["same_requests"] = fmt.Sprintf("%d", same.total)
	sr.Stats["same_accepted"] = fmt.Sprintf("%d", same.accepted)
	sr.Stats["same_coalesced"] = fmt.Sprintf("%d", same.coalesced)
	sr.Stats["same_wall"] = same.wall.String()
	sr.Stats["same_p50"] = same.p50.String()
	sr.Stats["same_p95"] = same.p95.String()
	sr.Stats["same_p99"] = same.p99.String()
	sr.Stats["same_max"] = same.max.String()
	sr.Stats["same_rps_approx"] = fmt.Sprintf("%.0f", float64(same.measured)/same.wall.Seconds())

	sr.Stats["distinct_requests"] = fmt.Sprintf("%d", distinct.total)
	sr.Stats["distinct_accepted"] = fmt.Sprintf("%d", distinct.accepted)
	sr.Stats["distinct_coalesced"] = fmt.Sprintf("%d", distinct.coalesced)
	sr.Stats["distinct_wall"] = distinct.wall.String()
	sr.Stats["distinct_p50"] = distinct.p50.String()
	sr.Stats["distinct_p95"] = distinct.p95.String()
	sr.Stats["distinct_p99"] = distinct.p99.String()
	sr.Stats["distinct_max"] = distinct.max.String()
	sr.Stats["distinct_rps_approx"] = fmt.Sprintf("%.0f", float64(distinct.measured)/distinct.wall.Seconds())
	sr.Stats["concurrency"] = fmt.Sprintf("%d", opts.Concurrency)

	sr.Duration = time.Since(start)
	sr.OK = allChecksPass(sr.Checks)

	return sr
}

// benchmarkTriggers fires total trigger calls with concurrency worker goroutines
// choosing target IDs round-robin (when ids has more than one entry).
func benchmarkTriggers(ctx context.Context, h *Harness, ids []uuid.UUID, total, concurrency int) latencyStats {
	stats := latencyStats{total: total}

	jobs := make(chan struct{}, total)
	for i := 0; i < total; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	var nextID atomic.Int64
	var latencyMu sync.Mutex

	benchStart := time.Now()

	var wg sync.WaitGroup

	for w := 0; w < concurrency; w++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for range jobs {
				var target uuid.UUID

				if len(ids) == 1 {
					target = ids[0]
				} else {
					idx := nextID.Add(1) - 1
					target = ids[int(idx)%len(ids)]
				}

				result := h.Trigger(ctx, target)

				if result.err != nil {
					atomic.AddInt64(&stats.errors, 1)
					continue
				}

				if result.status < 200 || result.status >= 300 {
					atomic.AddInt64(&stats.non2xx, 1)
				}

				if result.resp.Data.Accepted {
					atomic.AddInt64(&stats.accepted, 1)
				} else if result.resp.Data.Status == "coalesced" {
					atomic.AddInt64(&stats.coalesced, 1)
				}

				latencyMu.Lock()
				stats.latencies = append(stats.latencies, result.latency)
				latencyMu.Unlock()
			}
		}()
	}

	wg.Wait()
	stats.wall = time.Since(benchStart)

	sort.Slice(stats.latencies, func(i, j int) bool { return stats.latencies[i] < stats.latencies[j] })

	stats.measured = len(stats.latencies)
	if stats.measured > 0 {
		stats.min = stats.latencies[0]
		stats.max = stats.latencies[stats.measured-1]
		stats.p50 = percentile(stats.latencies, 0.50)
		stats.p95 = percentile(stats.latencies, 0.95)
		stats.p99 = percentile(stats.latencies, 0.99)
	}

	return stats
}

// latencyChecks builds the threshold/error checks for one benchmark phase.
func latencyChecks(phase string, s latencyStats, opts Options) []Check {
	return []Check{
		check(phase+"_no_transport_errors", s.errors == 0,
			fmt.Sprintf("transport errors=%d", s.errors)),
		check(phase+"_all_responses_2xx", s.non2xx == 0,
			fmt.Sprintf("non-2xx responses=%d", s.non2xx)),
		check(phase+"_p95_within_200ms", s.p95 <= opts.P95Limit,
			fmt.Sprintf("P95=%s limit=%s (n=%d)", s.p95, opts.P95Limit, s.measured)),
		check(phase+"_p99_within_500ms", s.p99 <= opts.P99Limit,
			fmt.Sprintf("P99=%s limit=%s", s.p99, opts.P99Limit)),
	}
}

// percentile returns the nearest-rank percentile of a sorted duration slice.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	rank := int(float64(len(sorted))*p + 0.999999) // ceil(n*p), rank 1-based
	if rank < 1 {
		rank = 1
	}

	if rank > len(sorted) {
		rank = len(sorted)
	}

	return sorted[rank-1]
}
