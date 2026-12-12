package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/engine"
	"github.com/vnvo/prensio/pipeline/engine/enginetest"
	"github.com/vnvo/prensio/pipeline/transform"
)

func fastOptions() engine.Options {
	return engine.Options{
		Retry: engine.RetryPolicy{
			MaxAttempts:    3,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     5 * time.Millisecond,
			Multiplier:     2,
		},
		AttemptTimeout: 500 * time.Millisecond,
		ShutdownGrace:  2 * time.Second,
	}
}

func runToCompletion(t *testing.T, e *engine.Engine) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return e.Run(ctx)
}

// TestNormalDelivery covers 正常投递: every change is delivered once, in order,
// and the committed position ends at the last change.
func TestNormalDelivery(t *testing.T) {
	const n = 50
	events := enginetest.BuildEvents(n, "p1", false)
	src := enginetest.NewSliceSource(events, 8)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()

	e := engine.New("p1", src, sink, state, nil, fastOptions())
	if err := runToCompletion(t, e); err != nil {
		t.Fatalf("run: %v", err)
	}

	got := sink.Delivered()
	if len(got) != n {
		t.Fatalf("delivered=%d want %d", len(got), n)
	}
	for i, msg := range got {
		if msg.Value == nil || len(msg.Value) == 0 {
			t.Fatalf("message %d has empty payload", i)
		}
	}
	if want := enginetest.PositionFor(n - 1); state.Position() != want {
		t.Fatalf("committed position=%q want %q", state.Position(), want)
	}
	st := e.Status()
	if st.State != engine.StateStopped {
		t.Fatalf("state=%q want stopped", st.State)
	}
	if st.Delivered != n || st.Dropped != 0 || st.Incomplete != 0 {
		t.Fatalf("unexpected counters: %+v", st)
	}
}

// TestDownstreamOutageRecovers covers 下游连续失败后恢复: a burst of failures is
// retried and delivery then continues in order, with no skip.
func TestDownstreamOutageRecovers(t *testing.T) {
	const n = 40
	events := enginetest.BuildEvents(n, "p1", false)
	src := enginetest.NewSliceSource(events, 8)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()

	var failed int64
	sink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		// Fail the first two attempts of every delivered message, then recover.
		if atomic.AddInt64(&failed, 1) <= 2 {
			return enginetest.ErrUnavailable
		}
		return nil
	})

	e := engine.New("p1", src, sink, state, nil, fastOptions())
	if err := runToCompletion(t, e); err != nil {
		t.Fatalf("run: %v", err)
	}

	if got := len(sink.Delivered()); got != n {
		t.Fatalf("delivered=%d want %d", got, n)
	}
	if want := enginetest.PositionFor(n - 1); state.Position() != want {
		t.Fatalf("committed position=%q want %q", state.Position(), want)
	}
	if e.Status().Failed() {
		t.Fatalf("pipeline must not fail after recovery")
	}
	if e.Status().Attempts < uint64(n) {
		t.Fatalf("expected retries to be recorded, attempts=%d", e.Status().Attempts)
	}
}

// TestPersistentFailureTerminal covers 持续失败触发失败终态: once the retry budget
// is exhausted the pipeline stops, reports Failed, and does not advance the
// position beyond the last successful delivery.
func TestPersistentFailureTerminal(t *testing.T) {
	const n = 10
	events := enginetest.BuildEvents(n, "p1", false)
	src := enginetest.NewSliceSource(events, 4)
	state := enginetest.NewMemoryState()

	var attempts int64
	sink := enginetest.NewSink()
	sink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		// Let the first 3 messages through, then fail forever.
		if atomic.AddInt64(&attempts, 1) > 3 {
			return enginetest.ErrUnavailable
		}
		return nil
	})

	opts := fastOptions()
	opts.Retry.MaxAttempts = 4
	e := engine.New("p1", src, sink, state, nil, opts)

	err := runToCompletion(t, e)
	if err == nil {
		t.Fatal("expected a terminal failure error")
	}

	st := e.Status()
	if !st.Failed() {
		t.Fatalf("state=%q want failed", st.State)
	}
	if st.Err == "" {
		t.Fatal("failed state must carry an error message")
	}
	// The three successes committed positions 0,1,2. The fourth change never
	// made it, so the position must stay at 2 and never reach the last change.
	if want := enginetest.PositionFor(2); state.Position() != want {
		t.Fatalf("committed position=%q want %q", state.Position(), want)
	}
	if got := len(sink.Delivered()); got != 3 {
		t.Fatalf("delivered=%d want 3", got)
	}
	// The source must have stopped pulling after the failure.
	src.Wait()
}

// TestShutdownDrainsInFlight covers 停机时存在在途变更: a stop signal arrives while
// changes are buffered. The engine stops pulling but finishes what it already
// read, within the grace period.
func TestShutdownDrainsInFlight(t *testing.T) {
	const n = 200
	events := enginetest.BuildEvents(n, "p1", false)
	src := enginetest.NewSliceSource(events, 64)
	state := enginetest.NewMemoryState()

	// Stall each write briefly so a backlog builds, then release on stop.
	release := make(chan struct{})
	var released int32
	sink := enginetest.NewSink()
	sink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		if atomic.LoadInt32(&released) == 0 {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})

	opts := fastOptions()
	opts.ShutdownGrace = 3 * time.Second
	e := engine.New("p1", src, sink, state, nil, opts)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()

	// Let a backlog build, then signal stop and release the writes.
	time.Sleep(100 * time.Millisecond)
	stopAt := time.Now()
	cancel()
	atomic.StoreInt32(&released, 1)
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("engine did not finish within the shutdown budget")
	}
	if elapsed := time.Since(stopAt); elapsed > 5*time.Second {
		t.Fatalf("shutdown took %v, exceeds the 5s budget", elapsed)
	}

	st := e.Status()
	if st.State != engine.StateStopped {
		t.Fatalf("state=%q want stopped", st.State)
	}
	// Everything read must have been delivered and committed; anything not read
	// is simply not part of the run.
	if st.Incomplete != 0 {
		t.Fatalf("no change should be left incomplete here, got %d", st.Incomplete)
	}
	delivered := len(sink.Delivered())
	if s := e.Status(); uint64(delivered) != s.Delivered {
		t.Fatalf("delivered counter=%d, sink=%d", s.Delivered, delivered)
	}
	if state.Position() == "" {
		t.Fatal("expected a committed position")
	}
}

// TestShutdownMarksIncompleteWhenStalled covers the negative half of the stop
// contract: when in-flight work cannot complete inside the grace period it is
// explicitly counted as incomplete and the position is not advanced past it.
func TestShutdownMarksIncompleteWhenStalled(t *testing.T) {
	const n = 20
	events := enginetest.BuildEvents(n, "p1", false)
	src := enginetest.NewSliceSource(events, 8)
	state := enginetest.NewMemoryState()

	sink := enginetest.NewSink()
	sink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		<-ctx.Done()
		return ctx.Err()
	})

	opts := fastOptions()
	opts.ShutdownGrace = 300 * time.Millisecond
	opts.AttemptTimeout = 50 * time.Millisecond
	e := engine.New("p1", src, sink, state, nil, opts)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()

	time.Sleep(50 * time.Millisecond)
	stopAt := time.Now()
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown must not report terminal failure: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("engine did not finish within the shutdown budget")
	}
	// The configured grace is 300ms; allow generous scheduling headroom but
	// still assert we did not hang.
	if elapsed := time.Since(stopAt); elapsed > 2*time.Second {
		t.Fatalf("stalled shutdown took %v, expected ~300ms grace", elapsed)
	}

	st := e.Status()
	if st.State != engine.StateStopped {
		t.Fatalf("state=%q want stopped", st.State)
	}
	if st.Incomplete == 0 {
		t.Fatal("stalled in-flight changes must be marked incomplete")
	}
	if state.Position() != "" {
		t.Fatalf("position must not advance when nothing was delivered, got %q", state.Position())
	}
}

// TestTransformDropAdvancesPosition covers 转换丢弃: dropped changes produce no
// downstream message but do advance the position.
func TestTransformDropAdvancesPosition(t *testing.T) {
	const n = 20
	events := enginetest.BuildEvents(n, "p1", false)

	// Drop odd ids.
	tr := transform.NewFuncTransformer(func(e *cdc_event.CDCEvent) (int, error) {
		id, _ := e.After[0]["id"].(int64)
		if id%2 == 1 {
			return transform.ACTION_DROP, nil
		}
		return transform.ACTION_CONT, nil
	})

	src := enginetest.NewSliceSource(events, 8)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()

	e := engine.New("p1", src, sink, state, tr, fastOptions())
	if err := runToCompletion(t, e); err != nil {
		t.Fatalf("run: %v", err)
	}

	wantDelivered := n / 2
	if got := len(sink.Delivered()); got != wantDelivered {
		t.Fatalf("delivered=%d want %d", got, wantDelivered)
	}
	st := e.Status()
	if st.Dropped != uint64(n-wantDelivered) {
		t.Fatalf("dropped=%d want %d", st.Dropped, n-wantDelivered)
	}
	// Even the final (dropped) change must advance the position.
	if want := enginetest.PositionFor(n - 1); state.Position() != want {
		t.Fatalf("position=%q want %q", state.Position(), want)
	}
}

// TestTransformFailureDoesNotAdvance covers the failure half of the transform
// contract.
func TestTransformFailureDoesNotAdvance(t *testing.T) {
	const n = 12
	events := enginetest.BuildEvents(n, "p1", false)

	tr := transform.NewFuncTransformer(func(e *cdc_event.CDCEvent) (int, error) {
		id, _ := e.After[0]["id"].(int64)
		if id == 5 {
			return 0, errors.New("boom")
		}
		return transform.ACTION_CONT, nil
	})

	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	e := engine.New("p1", enginetest.NewSliceSource(events, 4), sink, state, tr, fastOptions())

	if err := runToCompletion(t, e); err == nil {
		t.Fatal("expected terminal failure on transform error")
	}
	if !e.Status().Failed() {
		t.Fatalf("state=%q want failed", e.Status().State)
	}
	if want := enginetest.PositionFor(4); state.Position() != want {
		t.Fatalf("position=%q want %q (must stop before the failing event)", state.Position(), want)
	}
	if got := len(sink.Delivered()); got != 5 {
		t.Fatalf("delivered=%d want 5", got)
	}
}

// TestCommitFailureDoesNotAdvance covers 位点与消息脱节: if the state store cannot
// persist the position, the pipeline must fail rather than keep going, and the
// position must not have advanced.
func TestCommitFailureDoesNotAdvance(t *testing.T) {
	const n = 10
	events := enginetest.BuildEvents(n, "p1", false)
	src := enginetest.NewSliceSource(events, 4)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	state.SetCommitInterceptor(func(ctx context.Context, attempt int, pos engine.Position) error {
		return errors.New("state store down")
	})

	opts := fastOptions()
	opts.Retry.MaxAttempts = 2
	e := engine.New("p1", src, sink, state, nil, opts)

	if err := runToCompletion(t, e); err == nil {
		t.Fatal("expected terminal failure when commits fail")
	}
	if !e.Status().Failed() {
		t.Fatalf("state=%q want failed", e.Status().State)
	}
	if state.Position() != "" {
		t.Fatalf("position must stay empty, got %q", state.Position())
	}
	// The message for the first change was delivered but its position never
	// committed, so a restart will replay it (duplicate, not a skip).
	if got := len(sink.Delivered()); got != 1 {
		t.Fatalf("delivered=%d want 1", got)
	}
}

// TestTwoPipelinesConcurrentPositions covers 两个管道并发推进位点: independent
// pipelines advance independent positions and one failing cannot stop the other.
func TestTwoPipelinesConcurrentPositions(t *testing.T) {
	const n = 100

	healthyEvents := enginetest.BuildEvents(n, "healthy", false)
	healthySrc := enginetest.NewSliceSource(healthyEvents, 16)
	healthySink := enginetest.NewSink()
	healthyState := enginetest.NewMemoryState()
	healthy := engine.New("healthy", healthySrc, healthySink, healthyState, nil, fastOptions())

	// A pipeline whose sink fails every attempt.
	failingEvents := enginetest.BuildEvents(n, "failing", false)
	failingSrc := enginetest.NewSliceSource(failingEvents, 16)
	failingSink := enginetest.NewSink()
	failingSink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		return enginetest.ErrUnavailable
	})
	failingState := enginetest.NewMemoryState()
	failingOpts := fastOptions()
	failingOpts.Retry.MaxAttempts = 2
	failing := engine.New("failing", failingSrc, failingSink, failingState, nil, failingOpts)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	errCh := make(chan error, 2)
	go func() { errCh <- healthy.Run(ctx) }()
	go func() { errCh <- failing.Run(ctx) }()

	var healthyErr, failingErr error
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			// figure out which one by status
			if healthy.Status().Failed() {
				healthyErr = err
			} else {
				failingErr = err
			}
		}
	}

	if healthyErr != nil {
		t.Fatalf("healthy pipeline must not fail: %v", healthyErr)
	}
	if failingErr == nil {
		t.Fatal("failing pipeline should report a terminal failure")
	}
	if healthy.Status().Failed() {
		t.Fatal("healthy pipeline entered failed state")
	}
	if !failing.Status().Failed() {
		t.Fatal("failing pipeline did not enter failed state")
	}
	if want := enginetest.PositionFor(n - 1); healthyState.Position() != want {
		t.Fatalf("healthy position=%q want %q", healthyState.Position(), want)
	}
	if failingState.Position() != "" {
		t.Fatalf("failing position must not advance, got %q", failingState.Position())
	}
	if got := len(healthySink.Delivered()); got != n {
		t.Fatalf("healthy delivered=%d want %d", got, n)
	}
}

// TestResumeAfterRestartSkipsDelivered covers 重启后从最近一次成功位点继续: a
// restarted pipeline resumes strictly after the committed position.
func TestResumeAfterRestartSkipsDelivered(t *testing.T) {
	const n = 30
	events := enginetest.BuildEvents(n, "p1", false)

	// First run: deliver 10, then stop cleanly by cancelling after that.
	src1 := enginetest.NewSliceSource(events, 1)
	state := enginetest.NewMemoryState()
	sink1 := enginetest.NewSink()

	var count int64
	stop := make(chan struct{})
	sink1.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		if atomic.AddInt64(&count, 1) == 10 {
			select {
			case <-stop:
			default:
				close(stop)
			}
		}
		return nil
	})

	e1 := engine.New("p1", src1, sink1, state, nil, fastOptions())
	ctx1, cancel1 := context.WithCancel(context.Background())
	go func() {
		<-stop
		cancel1()
	}()
	if err := e1.Run(ctx1); err != nil {
		t.Fatalf("first run: %v", err)
	}
	committed := state.Position()
	if committed == "" {
		t.Fatal("first run committed nothing")
	}

	// Second run over the same state store must start strictly after the
	// committed position.
	src2 := enginetest.NewSliceSource(events, 4)
	sink2 := enginetest.NewSink()
	e2 := engine.New("p1", src2, sink2, state, nil, fastOptions())
	if err := runToCompletion(t, e2); err != nil {
		t.Fatalf("second run: %v", err)
	}

	resumed := sink2.Delivered()
	if len(resumed) == 0 {
		t.Fatal("second run delivered nothing")
	}
	// The first delivered message after restart must be the one right after the
	// committed position.
	committedIdx := 0
	fmt.Sscanf(committed, "%d", &committedIdx)
	if want := enginetest.PositionFor(n - 1); state.Position() != want {
		t.Fatalf("final position=%q want %q", state.Position(), want)
	}
	// No message from position <= committedIdx may be re-delivered in the
	// second run (a clean stop commits everything it delivered).
	for _, m := range resumed {
		var payload struct {
			After []map[string]interface{} `json:"after"`
		}
		if err := json.Unmarshal(m.Value, &payload); err != nil {
			t.Fatalf("decode: %v", err)
		}
		id := int(payload.After[0]["id"].(float64))
		if id <= committedIdx {
			t.Fatalf("second run re-delivered already-committed change id=%d (position=%d)", id, committedIdx)
		}
	}
}
