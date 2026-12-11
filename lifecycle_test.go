package orderedconcurrently

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Test doubles for the lifecycle / budget coverage.
//
// All blockers below are context-aware: a parked Run returns as soon as the
// caller cancels, so the pipeline's shutdown latency is measured against the
// implementation rather than against a worker that ignores cancellation.
// ---------------------------------------------------------------------------

// lcDelayWorker performs a bounded amount of work that is interruptible by
// ctx. It returns its id as an int, which lets the tests assert exact order.
type lcDelayWorker struct {
	id   int
	wait time.Duration
}

func (w lcDelayWorker) Run(ctx context.Context) interface{} {
	if w.wait > 0 {
		timer := time.NewTimer(w.wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
	}
	return w.id
}

// lcGateWorker parks until the shared gate is closed or ctx is cancelled.
type lcGateWorker struct {
	id   int
	gate <-chan struct{}
}

func (w lcGateWorker) Run(ctx context.Context) interface{} {
	select {
	case <-w.gate:
	case <-ctx.Done():
	}
	return w.id
}

// lcBlockerWorker parks on either the shared release channel or ctx. Every
// instance shares one release channel so a single close unblocks the pool.
type lcBlockerWorker struct {
	id      int
	release <-chan struct{}
}

func (w lcBlockerWorker) Run(ctx context.Context) interface{} {
	select {
	case <-w.release:
	case <-ctx.Done():
	}
	return w.id
}

// lcStopWorker records how many Runs have started and how many are active.
// Every Run parks until cancellation; only the pool window can ever dispatch
// the first poolSize jobs, so the started gauge is a precise witness of the
// "undelivered backlog must not start" guarantee.
type lcStopWorker struct {
	id      int
	started *int64
	active  *int64
}

func (w lcStopWorker) Run(ctx context.Context) interface{} {
	atomic.AddInt64(w.started, 1)
	atomic.AddInt64(w.active, 1)
	defer atomic.AddInt64(w.active, -1)
	<-ctx.Done()
	return w.id
}

// lcInstantWorker is a zero-load worker returning its integer id.
type lcInstantWorker struct{ id int }

func (w lcInstantWorker) Run(ctx context.Context) interface{} { return w.id }

// lcDrain consumes output until the channel is closed or timeout elapses. It
// returns the received values (in delivery order) and the instant the close
// was observed. The hard timeout fails the test instead of hanging the suite.
func lcDrain(t *testing.T, out <-chan OrderedOutput, timeout time.Duration) ([]int, time.Time) {
	t.Helper()
	var values []int
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case ordered, ok := <-out:
			if !ok {
				return values, time.Now()
			}
			value, ok := ordered.Value.(int)
			if !ok {
				t.Fatalf("unexpected output value type %T", ordered.Value)
			}
			values = append(values, value)
		case <-timer.C:
			t.Fatalf("output channel was not closed within %v after receiving %d values", timeout, len(values))
		}
	}
}

// lcAssertOrderedPrefix verifies that delivered values are exactly the
// contiguous submission prefix 0,1,...,len-1: ordered and free of duplicates.
func lcAssertOrderedPrefix(t *testing.T, values []int, label string) {
	t.Helper()
	seen := make(map[int]struct{}, len(values))
	for i, value := range values {
		if _, duplicate := seen[value]; duplicate {
			t.Fatalf("%s: duplicate delivered value %d at position %d (sequence=%v)", label, value, i, values)
		}
		seen[value] = struct{}{}
		if value != i {
			t.Fatalf("%s: delivered sequence is not an ordered prefix: position %d expected %d got %d (sequence=%v)",
				label, i, i, value, values)
		}
	}
}

// lcWaitForGauge polls an atomic gauge until it reaches want or the deadline.
func lcWaitForGauge(t *testing.T, gauge *int64, want int64, timeout time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for atomic.LoadInt64(gauge) != want {
		if time.Now().After(deadline) {
			t.Fatalf("%s: gauge=%d, want %d after %v", what, atomic.LoadInt64(gauge), want, timeout)
		}
		time.Sleep(time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// A3: cancellation and input close interleaved. Across many iterations the
// cancel is fired at phases ranging from before the first dispatch to after
// the whole batch has drained. Every run must close the output exactly once
// (a double close or a send-on-closed would panic the test binary), never
// hang, and deliver only an ordered, duplicate-free prefix.
// ---------------------------------------------------------------------------

func TestCancelCloseRace(t *testing.T) {
	const iterations = 80
	const itemCount = 120
	cancelDelays := []time.Duration{
		0, time.Millisecond, 2 * time.Millisecond, 5 * time.Millisecond,
		12 * time.Millisecond, 25 * time.Millisecond,
	}

	for iter := 0; iter < iterations; iter++ {
		ctx, cancel := context.WithCancel(context.Background())
		input := make(chan WorkFunction)
		output := Process(ctx, input, &Options{PoolSize: 8, OutChannelBuffer: 8})

		producerDone := make(chan struct{})
		go func(iter int) {
			defer close(producerDone)
			step := time.Duration(iter%5) * time.Millisecond
			for i := 0; i < itemCount; i++ {
				work := lcDelayWorker{id: i, wait: step}
				select {
				case input <- work:
				case <-ctx.Done():
					return
				}
			}
			close(input)
		}(iter)

		if delay := cancelDelays[iter%len(cancelDelays)]; delay > 0 {
			time.Sleep(delay)
		}
		cancelAt := time.Now()
		cancel()

		values, closedAt := lcDrain(t, output, 2*time.Second)
		if latency := closedAt.Sub(cancelAt); latency > 200*time.Millisecond {
			t.Fatalf("iteration %d: output closed %v after cancel, budget is 200ms (delivered=%d)",
				iter, latency, len(values))
		}
		lcAssertOrderedPrefix(t, values, fmt.Sprintf("cancel/close race iteration %d", iter))

		// Repeated cancellation must stay safe (context.CancelFunc is idempotent
		// and the pipeline owns the only output closer).
		cancel()

		select {
		case <-producerDone:
		case <-time.After(time.Second):
			t.Fatalf("iteration %d: producer did not exit after cancellation", iter)
		}
	}
	t.Logf("completed %d cancel/input-close interleaving iterations without a close defect", iterations)
}

// ---------------------------------------------------------------------------
// A5: performance budget — pool 10, 1000 zero-load items; the P95 end-to-end
// batch latency must not exceed 50ms. Measured repeatedly so the percentile is
// meaningful and the test is repeatable rather than a single lucky run.
// ---------------------------------------------------------------------------

func TestBatchLatencyBudget(t *testing.T) {
	const (
		poolSize = 10
		total    = 1000
		samples  = 101
		budget   = 50 * time.Millisecond
	)

	measure := func(outBuffer int) time.Duration {
		input := make(chan WorkFunction)
		start := time.Now()
		output := Process(context.Background(), input, &Options{
			PoolSize:         poolSize,
			OutChannelBuffer: outBuffer,
		})
		go func() {
			for i := 0; i < total; i++ {
				input <- zeroLoadWorker(i)
			}
			close(input)
		}()
		received := 0
		for range output {
			received++
		}
		elapsed := time.Since(start)
		if received != total {
			t.Fatalf("outBuffer=%d: expected %d outputs, got %d", outBuffer, total, received)
		}
		return elapsed
	}

	for _, outBuffer := range []int{10, 0} {
		t.Run(fmt.Sprintf("OutChannelBuffer%d", outBuffer), func(t *testing.T) {
			measure(outBuffer) // warmup, excluded from the percentile

			latencies := make([]time.Duration, samples)
			for i := range latencies {
				latencies[i] = measure(outBuffer)
			}
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			// P95 by nearest-rank over 101 samples: floor(0.95*101) = 95 is
			// the zero-based index of the 96th smallest latency.
			p95 := latencies[(samples*95)/100]
			t.Logf("pool=%d items=%d outBuffer=%d samples=%d p50=%v p95=%v max=%v budget=%v",
				poolSize, total, outBuffer, samples,
				latencies[samples/2], p95, latencies[samples-1], budget)
			if p95 > budget {
				t.Fatalf("P95 batch latency %v exceeds the %v budget", p95, budget)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// A6: after cancellation the undelivered backlog must not start and already
// running work must observe cancellation promptly. With poolSize workers and a
// window of the same size, exactly poolSize jobs can ever enter Run while every
// Run parks; the started gauge therefore witnesses that the other 60 submitted
// jobs never run.
// ---------------------------------------------------------------------------

func TestCancelStopsWork(t *testing.T) {
	const (
		poolSize  = 4
		submitted = 64
	)

	ctx, cancel := context.WithCancel(context.Background())
	input := make(chan WorkFunction)
	output := Process(ctx, input, &Options{PoolSize: poolSize})

	var started, active int64
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 0; i < submitted; i++ {
			work := lcStopWorker{id: i, started: &started, active: &active}
			select {
			case input <- work:
			case <-ctx.Done():
				return
			}
		}
		close(input)
	}()

	// Synchronize on the deterministic parked state: the full pool window is
	// occupied by jobs waiting on ctx.
	lcWaitForGauge(t, &started, poolSize, 2*time.Second, "started jobs before cancel")
	lcWaitForGauge(t, &active, poolSize, 2*time.Second, "active jobs before cancel")

	cancelAt := time.Now()
	cancel()

	values, closedAt := lcDrain(t, output, 2*time.Second)
	if latency := closedAt.Sub(cancelAt); latency > 200*time.Millisecond {
		t.Fatalf("output closed %v after cancel; budget is 200ms", latency)
	}
	lcAssertOrderedPrefix(t, values, "cancel-stops-work")

	// Every Run that had started must return promptly once ctx is cancelled.
	lcWaitForGauge(t, &active, 0, 2*time.Second, "active jobs after cancel")

	// And no queued/undispatched job may have been started afterwards.
	if got := atomic.LoadInt64(&started); got != poolSize {
		t.Fatalf("total Run starts=%d after cancellation, want exactly %d; undelivered backlog kept running",
			got, poolSize)
	}

	select {
	case <-producerDone:
	case <-time.After(time.Second):
		t.Fatal("producer did not exit after cancellation")
	}
}

// ---------------------------------------------------------------------------
// A7: repeated cancellations must not leak the per-Process in-flight window in
// a way that collapses a subsequent batch. Each cancelled run is followed by a
// fresh full 1000-item batch that must complete in order within the latency
// budget.
// ---------------------------------------------------------------------------

func TestCancelReleasesSlots(t *testing.T) {
	const cycles = 8

	for cycle := 0; cycle < cycles; cycle++ {
		ctx, cancel := context.WithCancel(context.Background())
		input := make(chan WorkFunction)
		output := Process(ctx, input, &Options{PoolSize: 10, OutChannelBuffer: 10})

		release := make(chan struct{})
		producerDone := make(chan struct{})
		go func() {
			defer close(producerDone)
			for i := 0; i < 60; i++ {
				work := lcBlockerWorker{id: i, release: release}
				select {
				case input <- work:
				case <-ctx.Done():
					return
				}
			}
		}()

		// Let the dispatcher fill the pool/window and park the workers.
		time.Sleep(15 * time.Millisecond)

		cancelAt := time.Now()
		cancel()
		values, closedAt := lcDrain(t, output, 2*time.Second)
		if latency := closedAt.Sub(cancelAt); latency > 200*time.Millisecond {
			t.Fatalf("cycle %d: output closed %v after cancel; budget is 200ms", cycle, latency)
		}
		lcAssertOrderedPrefix(t, values, fmt.Sprintf("release-slots cycle %d", cycle))

		// Cleanup the shared release channel; workers already leave via ctx.
		close(release)
		cancel()
		select {
		case <-producerDone:
		case <-time.After(time.Second):
			t.Fatalf("cycle %d: producer did not exit", cycle)
		}
	}

	// Fresh batch after all the cancelled cycles: must be complete, ordered
	// and inside the same latency budget as the performance test.
	const total = 1000
	input := make(chan WorkFunction)
	start := time.Now()
	output := Process(context.Background(), input, &Options{PoolSize: 10, OutChannelBuffer: 10})
	go func() {
		for i := 0; i < total; i++ {
			input <- zeroLoadWorker(i)
		}
		close(input)
	}()

	received := 0
	for ordered := range output {
		value, ok := ordered.Value.(zeroLoadWorker)
		if !ok {
			t.Fatalf("fresh batch: unexpected type %T", ordered.Value)
		}
		if int(value) != received*2 {
			t.Fatalf("fresh batch order mismatch at position %d: value=%d", received, value)
		}
		received++
	}
	elapsed := time.Since(start)
	if received != total {
		t.Fatalf("fresh batch: expected %d outputs, got %d", total, received)
	}
	t.Logf("fresh 1000-item batch after %d cancel cycles took %v", cycles, elapsed)
	if elapsed > 50*time.Millisecond {
		t.Fatalf("fresh batch took %v, exceeding the 50ms budget; in-flight slots may have leaked", elapsed)
	}
}

// ---------------------------------------------------------------------------
// A8: cancellation after the first ordered result has been delivered. Order 0
// is instant while every later job parks behind a gate that stays open until
// after cancellation, so the only value that can possibly precede cancellation
// is 0. The output must close within 200ms and no further value may arrive.
// ---------------------------------------------------------------------------

func TestCancelNoNewOutput(t *testing.T) {
	const poolSize = 4

	ctx, cancel := context.WithCancel(context.Background())
	input := make(chan WorkFunction)
	output := Process(ctx, input, &Options{PoolSize: poolSize}) // unbuffered output

	gate := make(chan struct{}) // closed only after the cancellation assertions
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		for i := 0; i < 64; i++ {
			var work WorkFunction
			if i == 0 {
				work = lcInstantWorker{id: 0}
			} else {
				work = lcGateWorker{id: i, gate: gate}
			}
			select {
			case input <- work:
			case <-ctx.Done():
				return
			}
		}
		close(input)
	}()

	select {
	case ordered, ok := <-output:
		if !ok {
			t.Fatal("output closed before the first result was delivered")
		}
		if value, ok := ordered.Value.(int); !ok || value != 0 {
			t.Fatalf("first delivered value=%v (type %T), want integer 0", ordered.Value, ordered.Value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the first ordered result")
	}

	cancelAt := time.Now()
	cancel()

	rest, closedAt := lcDrain(t, output, 2*time.Second)
	if latency := closedAt.Sub(cancelAt); latency > 200*time.Millisecond {
		t.Fatalf("output closed %v after cancel; budget is 200ms", latency)
	}
	if len(rest) != 0 {
		t.Fatalf("received %d values after the cancellation point: %v; cancellation must stop new delivery",
			len(rest), rest)
	}

	close(gate) // release any worker still parked on the gate (ctx already unblocked it)
	cancel()
	select {
	case <-producerDone:
	case <-time.After(time.Second):
		t.Fatal("producer did not exit after cancellation")
	}
}

// ---------------------------------------------------------------------------
// Ordering coverage for the normal close path under heterogeneous completion
// delays, pool sizes and output buffer sizes. This guards the existing
// submission-order contract while the lifecycle tests exercise shutdown.
// ---------------------------------------------------------------------------

func TestOrderPreservedWithDelays(t *testing.T) {
	rng := rand.New(rand.NewSource(8244120261212))
	for round := 0; round < 12; round++ {
		poolSize := 1 + rng.Intn(12) // 1..12 workers
		outBuffer := rng.Intn(16)    // 0..15
		const itemCount = 120

		input := make(chan WorkFunction)
		output := Process(context.Background(), input, &Options{
			PoolSize:         poolSize,
			OutChannelBuffer: outBuffer,
		})
		go func() {
			for i := 0; i < itemCount; i++ {
				input <- lcDelayWorker{id: i, wait: time.Duration(rng.Intn(5)) * time.Millisecond}
			}
			close(input)
		}()

		expected := 0
		for ordered := range output {
			value, ok := ordered.Value.(int)
			if !ok {
				t.Fatalf("round %d: unexpected value type %T", round, ordered.Value)
			}
			if value != expected {
				t.Fatalf("round %d (pool=%d buffer=%d): position %d expected %d got %d",
					round, poolSize, outBuffer, expected, expected, value)
			}
			expected++
		}
		if expected != itemCount {
			t.Fatalf("round %d: expected %d outputs, got %d", round, itemCount, expected)
		}
	}
}

// ---------------------------------------------------------------------------
// Edge: cancelling before any item is submitted must still close the output
// promptly and exactly once.
// ---------------------------------------------------------------------------

func TestCancelWithNoInput(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	input := make(chan WorkFunction) // never sends and is never closed
	output := Process(ctx, input, &Options{PoolSize: 4})

	cancelAt := time.Now()
	cancel()
	values, closedAt := lcDrain(t, output, time.Second)
	if latency := closedAt.Sub(cancelAt); latency > 200*time.Millisecond {
		t.Fatalf("empty-batch output closed %v after cancel; budget is 200ms", latency)
	}
	if len(values) != 0 {
		t.Fatalf("expected no values, got %v", values)
	}
}
