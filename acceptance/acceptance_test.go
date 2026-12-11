// Package acceptance_test contains end-to-end regression tests for the
// consistency and shutdown guarantees of the pippin pipeline:
//
//   - normal completion: exact results and prompt Done status convergence;
//   - explicit interrupt: sync aggregation returns an error, async future
//     carries an error, status converges to Interrupted, workers exit fast;
//   - timeout: status converges to TimedOut and the result side ends in error;
//   - interrupt/timeout races and pre-start interrupts: exactly one terminal
//     status, always consistent with the result side;
//   - repeated/concurrent Interrupt and Close: no panic, no block;
//   - the 10k x ~1ms baseline: P95 normal completion <= 3s and goroutines
//     return to the pre-start level within 500ms after interrupt.
package acceptance_test

import (
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/n0rdy/pippin/configs"
	"github.com/n0rdy/pippin/pipeline"
	"github.com/n0rdy/pippin/stages/aggregate"
	"github.com/n0rdy/pippin/stages/asyncaggregate"
	"github.com/n0rdy/pippin/stages/transform"
	"github.com/n0rdy/pippin/types"
	"github.com/n0rdy/pippin/types/statuses"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func makeInts(n int) []int {
	s := make([]int, n)
	for i := range s {
		s[i] = i + 1
	}
	return s
}

func isTerminal(s statuses.Status) bool {
	return s == statuses.Done || s == statuses.Interrupted || s == statuses.TimedOut
}

// waitStatusValue polls the thread-safe status accessor until want is observed
// or the deadline elapses.
func waitStatusValue(p *pipeline.Pipeline[int], want statuses.Status, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if p.StatusValue() == want {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return p.StatusValue() == want
}

func waitTerminal(p *pipeline.Pipeline[int], timeout time.Duration) statuses.Status {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if s := p.StatusValue(); isTerminal(s) {
			return s
		}
		time.Sleep(time.Millisecond)
	}
	return p.StatusValue()
}

func waitCounter(c *atomic.Int64, want int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.Load() >= want {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return c.Load() >= want
}

// measureGoroutineSettle polls runtime.NumGoroutine until it returns to
// baseline+margin or the deadline. It returns the elapsed time until the
// threshold was reached (or the full deadline if not).
func measureGoroutineSettle(baseline, margin int, deadline time.Duration) (time.Duration, bool) {
	start := time.Now()
	for time.Since(start) < deadline {
		if runtime.NumGoroutine() <= baseline+margin {
			return time.Since(start), true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return time.Since(start), runtime.NumGoroutine() <= baseline+margin
}

func goroutineBaseline() int {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	return runtime.NumGoroutine()
}

type syncResult struct {
	value *int
	err   error
}

// ---------------------------------------------------------------------------
// Normal completion
// ---------------------------------------------------------------------------

func TestAcceptance_NormalCompletion_SyncAndAsync_Exact(t *testing.T) {
	const n = 10000
	wantSum := int64(n) * int64(n+1) / 2 // 1+...+n

	// Synchronous aggregation with a mapping.
	p := pipeline.FromSlice(makeInts(n))
	mapped := transform.Map(p.InitStage, func(i int) int { return i * 2 })
	sum, err := aggregate.Sum(mapped)
	if err != nil {
		t.Fatalf("sync sum: unexpected error %v", err)
	}
	if int64(*sum) != 2*wantSum {
		t.Fatalf("sync sum = %d, want %d", *sum, 2*wantSum)
	}
	// The terminal Done transition is applied synchronously before the sync
	// aggregate returns, so the exported field must already be Done.
	if p.Status != statuses.Done {
		t.Fatalf("sync status after result = %s, want Done", p.Status)
	}
	_ = p.Close()

	// Asynchronous aggregation over the same input.
	p2 := pipeline.FromSlice(makeInts(n))
	f := asyncaggregate.Sum(p2.InitStage)
	v, err := f.GetWithTimeout(5 * time.Second)
	if err != nil {
		t.Fatalf("async sum: unexpected error %v", err)
	}
	if int64(*v) != wantSum {
		t.Fatalf("async sum = %d, want %d", *v, wantSum)
	}
	if !waitStatusValue(p2, statuses.Done, time.Second) {
		t.Fatalf("async status = %s, want Done", p2.StatusValue())
	}
	if p2.Status != statuses.Done {
		t.Fatalf("exported status = %s, want Done", p2.Status)
	}
	if !f.IsDone() {
		t.Fatal("future must report done")
	}
	_ = p2.Close()

	// Async AsSlice must contain every input exactly once.
	p3 := pipeline.FromSlice(makeInts(n))
	sliceFuture := asyncaggregate.AsSlice(p3.InitStage)
	got, err := sliceFuture.GetWithTimeout(5 * time.Second)
	if err != nil {
		t.Fatalf("async AsSlice: %v", err)
	}
	if len(*got) != n {
		t.Fatalf("AsSlice len = %d, want %d", len(*got), n)
	}
	counts := make(map[int]int, n)
	for _, x := range *got {
		counts[x]++
	}
	for i := 1; i <= n; i++ {
		if counts[i] != 1 {
			t.Fatalf("element %d appeared %d times", i, counts[i])
		}
	}
	if !waitStatusValue(p3, statuses.Done, time.Second) {
		t.Fatalf("AsSlice pipeline status = %s, want Done", p3.StatusValue())
	}
	_ = p3.Close()
}

func TestAcceptance_StatusConvergesPromptlyAfterResult(t *testing.T) {
	// Async: status must converge to Done shortly after the result is readable.
	p := pipeline.FromSlice(makeInts(5000))
	f := asyncaggregate.Count(p.InitStage)

	start := time.Now()
	v, err := f.GetWithTimeout(5 * time.Second)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if *v != 5000 {
		t.Fatalf("count = %d, want 5000", *v)
	}
	if !waitStatusValue(p, statuses.Done, 500*time.Millisecond) {
		t.Fatalf("status did not converge to Done within 500ms: %s", p.StatusValue())
	}
	t.Logf("result readable at %v; status converged", time.Since(start))
	_ = p.Close()
}

// ---------------------------------------------------------------------------
// Performance baseline: 10k inputs, ~1ms per item, P95 total <= 3s.
// ---------------------------------------------------------------------------

func TestAcceptance_PerformanceBaseline_10k_P95Under3Seconds(t *testing.T) {
	const n = 10000
	const runs = 11
	wantSum := int64(n) * int64(n+1) / 2

	latencies := make([]time.Duration, 0, runs)
	for r := 0; r < runs; r++ {
		p := pipeline.FromSlice(makeInts(n))
		stage := transform.Map(p.InitStage, func(i int) int {
			time.Sleep(time.Millisecond) // ~1ms per item baseline
			return i
		})

		start := time.Now()
		sum, err := aggregate.Sum(stage)
		elapsed := time.Since(start)
		latencies = append(latencies, elapsed)

		if err != nil {
			t.Fatalf("run %d: unexpected error %v", r, err)
		}
		if int64(*sum) != wantSum {
			t.Fatalf("run %d: sum = %d, want %d", r, *sum, wantSum)
		}
		if !waitStatusValue(p, statuses.Done, 2*time.Second) {
			t.Fatalf("run %d: status = %s, want Done", r, p.StatusValue())
		}
		_ = p.Close()
	}

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p95 := sorted[int(float64(len(sorted)-1)*0.95)]
	t.Logf("10k x 1ms latencies min=%v p50=%v p95=%v max=%v",
		sorted[0], sorted[len(sorted)/2], p95, sorted[len(sorted)-1])
	if p95 > 3*time.Second {
		t.Fatalf("P95 normal completion %v exceeds the 3s budget", p95)
	}
}

// ---------------------------------------------------------------------------
// Explicit interrupt
// ---------------------------------------------------------------------------

func TestAcceptance_Interrupt_Sync_Error_Status_AndGoroutineSettle(t *testing.T) {
	baseline := goroutineBaseline()

	const n = 10000
	var started atomic.Int64
	p := pipeline.FromSlice(makeInts(n))
	stage := transform.Map(p.InitStage, func(i int) int {
		started.Add(1)
		time.Sleep(time.Millisecond)
		return i
	})

	resultCh := make(chan syncResult, 1)
	go func() {
		v, err := aggregate.Sum(stage)
		resultCh <- syncResult{value: v, err: err}
	}()

	if !waitCounter(&started, 2000, 2*time.Second) {
		t.Fatalf("only %d workers started before interrupt", started.Load())
	}

	interruptAt := time.Now()
	p.Interrupt()

	settleLatency, settled := measureGoroutineSettle(baseline, 4, 500*time.Millisecond)

	select {
	case r := <-resultCh:
		if r.err == nil {
			t.Fatalf("sync aggregation returned success (%d) after interrupt", *r.value)
		}
		if r.err.Error() != "context canceled" {
			t.Fatalf("sync interrupt error = %q, want %q", r.err.Error(), "context canceled")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sync aggregation did not return after interrupt")
	}

	if !settled {
		t.Fatalf("goroutines did not return to baseline %d within 500ms (now %d)",
			baseline, runtime.NumGoroutine())
	}
	if settleLatency > 500*time.Millisecond {
		t.Fatalf("goroutine settle latency %v exceeds 500ms", settleLatency)
	}
	if !waitStatusValue(p, statuses.Interrupted, time.Second) {
		t.Fatalf("status = %s, want Interrupted", p.StatusValue())
	}
	if p.Status != statuses.Interrupted {
		t.Fatalf("exported status = %s, want Interrupted", p.Status)
	}

	// Repeated interrupt + close must be safe.
	p.Interrupt()
	p.Interrupt()
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	t.Logf("sync interrupt shutdown settle=%v (interruptAt=%v), goroutines baseline=%d now=%d",
		settleLatency, time.Since(interruptAt), baseline, runtime.NumGoroutine())
}

func TestAcceptance_Interrupt_Async_FutureError_Status_AndGoroutineSettle(t *testing.T) {
	baseline := goroutineBaseline()

	const n = 10000
	var started atomic.Int64
	p := pipeline.FromSlice(makeInts(n))
	stage := transform.Map(p.InitStage, func(i int) int {
		started.Add(1)
		time.Sleep(time.Millisecond)
		return i
	})
	f := asyncaggregate.Sum(stage)

	if !waitCounter(&started, 2000, 2*time.Second) {
		t.Fatalf("only %d workers started before interrupt", started.Load())
	}

	p.Interrupt()
	settleLatency, settled := measureGoroutineSettle(baseline, 4, 500*time.Millisecond)

	v, err := f.GetWithTimeout(2 * time.Second)
	if err == nil {
		t.Fatalf("async future returned success value %d after interrupt", *v)
	}
	if err.Error() != "context canceled" {
		t.Fatalf("async interrupt error = %q, want %q", err.Error(), "context canceled")
	}
	if v != nil {
		t.Fatalf("future value must be nil on error, got %v", *v)
	}

	if !settled {
		t.Fatalf("goroutines did not return to baseline %d within 500ms (now %d)",
			baseline, runtime.NumGoroutine())
	}
	if settleLatency > 500*time.Millisecond {
		t.Fatalf("goroutine settle latency %v exceeds 500ms", settleLatency)
	}
	if !waitStatusValue(p, statuses.Interrupted, time.Second) {
		t.Fatalf("status = %s, want Interrupted", p.StatusValue())
	}
	p.Interrupt()
	_ = p.Close()
	t.Logf("async interrupt shutdown settle=%v, goroutines baseline=%d now=%d",
		settleLatency, baseline, runtime.NumGoroutine())
}

// ---------------------------------------------------------------------------
// Timeout
// ---------------------------------------------------------------------------

func TestAcceptance_Timeout_SyncAndAsync_ErrorAndTimedOutStatus(t *testing.T) {
	// Synchronous pipeline timeout with work that outlives the timeout.
	p := pipeline.FromSlice(makeInts(2000), configs.PipelineConfig{
		Timeout: 15 * time.Millisecond,
	})
	stage := transform.Map(p.InitStage, func(i int) int {
		time.Sleep(40 * time.Millisecond)
		return i
	})
	resultCh := make(chan syncResult, 1)
	go func() {
		v, err := aggregate.Sum(stage)
		resultCh <- syncResult{value: v, err: err}
	}()

	var r syncResult
	select {
	case r = <-resultCh:
	case <-time.After(3 * time.Second):
		t.Fatal("sync aggregation did not return after timeout")
	}
	if r.err == nil {
		t.Fatalf("sync timeout: expected error, got result %d", *r.value)
	}
	if r.err.Error() != "context canceled" {
		t.Fatalf("sync timeout error = %q, want context canceled", r.err.Error())
	}
	if s := waitTerminal(p, 2*time.Second); s != statuses.TimedOut {
		t.Fatalf("sync timeout status = %s, want TimedOut", s)
	}
	if p.Status != statuses.TimedOut {
		t.Fatalf("exported status = %s, want TimedOut", p.Status)
	}
	p.Interrupt() // late interrupt must not overwrite TimedOut or panic
	_ = p.Close()

	// Asynchronous pipeline timeout.
	p2 := pipeline.FromSlice(makeInts(2000), configs.PipelineConfig{
		Timeout: 15 * time.Millisecond,
	})
	stage2 := transform.Map(p2.InitStage, func(i int) int {
		time.Sleep(40 * time.Millisecond)
		return i
	})
	f := asyncaggregate.Sum(stage2)

	v, err := f.GetWithTimeout(3 * time.Second)
	if err == nil {
		t.Fatalf("async timeout: expected error, got result %d", *v)
	}
	if v != nil {
		t.Fatalf("async timeout value must be nil, got %v", *v)
	}
	if s := waitTerminal(p2, 2*time.Second); s != statuses.TimedOut {
		t.Fatalf("async timeout status = %s, want TimedOut", s)
	}
	p2.Interrupt()
	_ = p2.Close()
}

// TestAcceptance_TimeoutNeverPairsWithSuccess checks the forbidden
// combinations across many timeout/early-completion races.
func TestAcceptance_TimeoutRace_NoContradictoryOutcome(t *testing.T) {
	for iter := 0; iter < 120; iter++ {
		timeout := time.Duration(8+iter%40) * time.Millisecond
		p := pipeline.FromSlice(makeInts(3000), configs.PipelineConfig{Timeout: timeout})
		stage := transform.Map(p.InitStage, func(i int) int {
			if i%13 == 0 {
				time.Sleep(time.Millisecond)
			}
			return i
		})
		f := asyncaggregate.Sum(stage)

		if iter%4 == 0 {
			time.Sleep(time.Duration(iter%10) * time.Millisecond)
			p.Interrupt()
		}

		v, err := f.GetWithTimeout(5 * time.Second)
		st := waitTerminal(p, 2*time.Second)

		if err == nil && st != statuses.Done {
			t.Fatalf("iter %d: SUCCESS result (%d) but status=%s (timeout=%v)", iter, *v, st, timeout)
		}
		if err != nil && st == statuses.Done {
			t.Fatalf("iter %d: ERROR result (%v) but status=Done", iter, err)
		}
		if st != statuses.Done && st != statuses.Interrupted && st != statuses.TimedOut {
			t.Fatalf("iter %d: unexpected terminal status %s", iter, st)
		}
		p.Interrupt()
		_ = p.Close()
	}
}

// ---------------------------------------------------------------------------
// Interrupt / timeout coincidence and repeated operations
// ---------------------------------------------------------------------------

func TestAcceptance_InterruptTimeoutRace_Matrix(t *testing.T) {
	for iter := 0; iter < 80; iter++ {
		syncMode := iter%2 == 0
		timeout := time.Duration(10+iter%30) * time.Millisecond
		cfg := configs.PipelineConfig{}
		if iter%3 != 0 {
			cfg.Timeout = timeout
		}
		p := pipeline.FromSlice(makeInts(1000+iter%500), cfg)
		stage := transform.Map(p.InitStage, func(i int) int {
			if i%9 == 0 {
				time.Sleep(time.Millisecond)
			}
			return i
		})

		resultCh := make(chan syncResult, 1)
		var f *types.Future[int]
		if syncMode {
			go func() {
				v, err := aggregate.Sum(stage)
				resultCh <- syncResult{value: v, err: err}
			}()
		} else {
			f = asyncaggregate.Sum(stage)
		}

		time.Sleep(time.Duration(iter%12) * time.Millisecond)

		// Several goroutines interrupt concurrently and repeatedly.
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := 0; k < 10; k++ {
					p.Interrupt()
				}
			}()
		}
		wg.Wait()

		var succeeded bool
		if syncMode {
			select {
			case r := <-resultCh:
				succeeded = r.err == nil
			case <-time.After(5 * time.Second):
				t.Fatalf("iter %d: sync aggregate hung", iter)
			}
		} else {
			v, err := f.GetWithTimeout(5 * time.Second)
			succeeded = err == nil
			if succeeded && (v == nil || *v == 0) {
				t.Fatalf("iter %d: suspicious zero successful result", iter)
			}
		}

		st := waitTerminal(p, 2*time.Second)
		if !isTerminal(st) {
			t.Fatalf("iter %d: no terminal status, got %s", iter, st)
		}
		if succeeded && st != statuses.Done {
			t.Fatalf("iter %d: result SUCCESS but status=%s", iter, st)
		}
		if !succeeded && st == statuses.Done {
			t.Fatalf("iter %d: result ERROR but status=Done", iter)
		}
		// Further calls after settlement must stay panic/block free.
		p.Interrupt()
		p.Interrupt()
		if err := p.Close(); err != nil {
			t.Fatalf("iter %d: close error %v", iter, err)
		}
	}
}

func TestAcceptance_RepeatedConcurrentInterruptAndClose_NoPanic(t *testing.T) {
	for iter := 0; iter < 20; iter++ {
		cfg := configs.PipelineConfig{}
		if iter%2 == 0 {
			// Exercise the non-nil pipeline-wide rate limiter close path too.
			cfg.MaxGoroutinesTotal = 8
			cfg.MaxGoroutinesPerStage = 8
		}
		p := pipeline.FromSlice(makeInts(10000), cfg)
		stage := transform.Map(p.InitStage, func(i int) int {
			time.Sleep(time.Millisecond)
			return i
		})
		f := asyncaggregate.Sum(stage)

		var wg sync.WaitGroup
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := 0; k < 25; k++ {
					p.Interrupt()
				}
			}()
		}
		// Close concurrently with the interrupt storm and call it repeatedly.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 10; k++ {
				_ = p.Close()
				time.Sleep(time.Millisecond)
			}
		}()
		wg.Wait()

		_, _ = f.GetWithTimeout(3 * time.Second)
		st := waitTerminal(p, 2*time.Second)
		if !isTerminal(st) {
			t.Fatalf("iter %d: status not terminal: %s", iter, st)
		}
		_ = p.Close() // idempotent after the storm
	}
}

// ---------------------------------------------------------------------------
// Manual delayed start
// ---------------------------------------------------------------------------

func TestAcceptance_ManualStart_InterruptBeforeRelease(t *testing.T) {
	baseline := goroutineBaseline()

	p := pipeline.FromSlice(makeInts(2000), configs.PipelineConfig{ManualStart: true})
	stage := transform.Map(p.InitStage, func(i int) int { return i * 2 })
	f := asyncaggregate.Sum(stage)

	if p.StatusValue() != statuses.Pending {
		t.Fatalf("initial status = %s, want Pending", p.StatusValue())
	}

	// Interrupt strictly before the start signal is released.
	p.Interrupt()
	if !waitStatusValue(p, statuses.Interrupted, time.Second) {
		t.Fatalf("status = %s, want Interrupted", p.StatusValue())
	}

	// Start after the terminal transition must be a safe no-op returning false.
	if p.Start() {
		t.Fatal("Start after interrupt returned true")
	}
	// Repeated Start is safe.
	if p.Start() {
		t.Fatal("second Start returned true")
	}

	v, err := f.GetWithTimeout(2 * time.Second)
	if err == nil {
		t.Fatalf("future succeeded with %v after pre-start interrupt", *v)
	}
	if err.Error() != "context canceled" {
		t.Fatalf("pre-start interrupt error = %q, want context canceled", err.Error())
	}

	settleLatency, settled := measureGoroutineSettle(baseline, 4, 500*time.Millisecond)
	if !settled || settleLatency > 500*time.Millisecond {
		t.Fatalf("pre-start shutdown settle: settled=%v latency=%v now=%d baseline=%d",
			settled, settleLatency, runtime.NumGoroutine(), baseline)
	}

	p.Interrupt()
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("double Close: %v", err)
	}
}

func TestAcceptance_ManualStart_StartInterruptRace(t *testing.T) {
	for iter := 0; iter < 100; iter++ {
		p := pipeline.FromSlice(makeInts(2000), configs.PipelineConfig{ManualStart: true})
		stage := transform.Map(p.InitStage, func(i int) int {
			time.Sleep(2 * time.Millisecond)
			return i
		})
		f := asyncaggregate.Sum(stage)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			p.Start()
		}()
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(iter%4) * time.Millisecond)
			p.Interrupt()
		}()
		wg.Wait()

		v, err := f.GetWithTimeout(3 * time.Second)
		st := waitTerminal(p, 2*time.Second)
		if !isTerminal(st) {
			t.Fatalf("iter %d: non-terminal status %s", iter, st)
		}
		if err == nil && st != statuses.Done {
			t.Fatalf("iter %d: success %d but status=%s", iter, *v, st)
		}
		if err != nil && st == statuses.Done {
			t.Fatalf("iter %d: error %v but status=Done", iter, err)
		}
		p.Interrupt()
		_ = p.Close()
	}
}

// TestAcceptance_ManualStart_StartSuccess verifies the normal manual path.
func TestAcceptance_ManualStart_StartSuccess(t *testing.T) {
	p := pipeline.FromSlice(makeInts(100), configs.PipelineConfig{ManualStart: true})
	f := asyncaggregate.Sum(p.InitStage)

	if p.Status != statuses.Pending {
		t.Fatalf("status = %s, want Pending", p.Status)
	}
	if !p.Start() {
		t.Fatal("first Start returned false")
	}
	if got := p.StatusValue(); got != statuses.Running {
		t.Fatalf("status after Start = %s, want Running", got)
	}
	if p.Start() {
		t.Fatal("second Start must return false")
	}

	v, err := f.GetWithTimeout(3 * time.Second)
	if err != nil {
		t.Fatalf("manual start success: %v", err)
	}
	if *v != 5050 {
		t.Fatalf("sum = %d, want 5050", *v)
	}
	if !waitStatusValue(p, statuses.Done, time.Second) {
		t.Fatalf("status = %s, want Done", p.StatusValue())
	}
	_ = p.Close()
}
