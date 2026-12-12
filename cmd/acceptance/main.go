// Command acceptance runs the pipeline's acceptance scenarios end to end using
// only in-process doubles: no MySQL, no Kafka, no credentials. It prints a
// pass/fail line per scenario and exits non-zero on any failure, so it can be
// used as a local gate independent of `go test`.
//
//	go run ./cmd/acceptance
//	go run ./cmd/acceptance -perf        # include the performance/memory budget
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync/atomic"
	"time"

	"github.com/vnvo/prensio/config"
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

type scenario struct {
	name string
	run  func() error
}

func main() {
	perf := flag.Bool("perf", false, "also run the performance and memory budget checks")
	flag.Parse()

	scenarios := []scenario{
		{"normal-delivery", normalDelivery},
		{"downstream-outage-recovers", downstreamRecovers},
		{"persistent-failure-terminal", persistentFailure},
		{"shutdown-drains-in-flight", shutdownDrains},
		{"shutdown-marks-incomplete", shutdownIncomplete},
		{"transform-drop", transformDrop},
		{"transform-failure-no-advance", transformFailure},
		{"commit-failure-no-advance", commitFailure},
		{"two-pipelines-concurrent", twoPipelines},
		{"resume-after-restart", resumeAfterRestart},
	}
	if *perf {
		scenarios = append(scenarios, scenario{"performance-budget", performanceBudget})
		scenarios = append(scenarios, scenario{"memory-budget", memoryBudget})
	}

	failed := 0
	for _, s := range scenarios {
		start := time.Now()
		if err := s.run(); err != nil {
			failed++
			fmt.Printf("FAIL  %-32s %8s  %v\n", s.name, time.Since(start).Round(time.Millisecond), err)
			continue
		}
		fmt.Printf("PASS  %-32s %8s\n", s.name, time.Since(start).Round(time.Millisecond))
	}

	fmt.Printf("\n%d/%d scenarios passed\n", len(scenarios)-failed, len(scenarios))
	if failed > 0 {
		os.Exit(1)
	}
}

func runEngine(e *engine.Engine) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return e.Run(ctx)
}

func normalDelivery() error {
	const n = 50
	src := enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 8)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	e := engine.New("p1", src, sink, state, nil, fastOptions())
	if err := runEngine(e); err != nil {
		return err
	}
	if got := len(sink.Delivered()); got != n {
		return fmt.Errorf("delivered %d, want %d", got, n)
	}
	if want := enginetest.PositionFor(n - 1); state.Position() != want {
		return fmt.Errorf("position %q, want %q", state.Position(), want)
	}
	return nil
}

func downstreamRecovers() error {
	const n = 40
	src := enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 8)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	var failed int64
	sink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		if atomic.AddInt64(&failed, 1) <= 2 {
			return enginetest.ErrUnavailable
		}
		return nil
	})
	e := engine.New("p1", src, sink, state, nil, fastOptions())
	if err := runEngine(e); err != nil {
		return err
	}
	if got := len(sink.Delivered()); got != n {
		return fmt.Errorf("delivered %d, want %d", got, n)
	}
	if e.Status().Failed() {
		return errors.New("pipeline failed after recovery")
	}
	return nil
}

func persistentFailure() error {
	const n = 10
	src := enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 4)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	var attempts int64
	sink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		if atomic.AddInt64(&attempts, 1) > 3 {
			return enginetest.ErrUnavailable
		}
		return nil
	})
	opts := fastOptions()
	opts.Retry.MaxAttempts = 4
	e := engine.New("p1", src, sink, state, nil, opts)
	if err := runEngine(e); err == nil {
		return errors.New("expected terminal failure")
	}
	if !e.Status().Failed() {
		return errors.New("state is not failed")
	}
	if want := enginetest.PositionFor(2); state.Position() != want {
		return fmt.Errorf("position %q, want %q", state.Position(), want)
	}
	return nil
}

func shutdownDrains() error {
	const n = 200
	src := enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 64)
	state := enginetest.NewMemoryState()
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

	time.Sleep(100 * time.Millisecond)
	stopAt := time.Now()
	cancel()
	atomic.StoreInt32(&released, 1)
	close(release)

	select {
	case err := <-done:
		if err != nil {
			return err
		}
	case <-time.After(5 * time.Second):
		return errors.New("shutdown exceeded 5s")
	}
	if d := time.Since(stopAt); d > 5*time.Second {
		return fmt.Errorf("shutdown took %v", d)
	}
	if e.Status().State != engine.StateStopped {
		return fmt.Errorf("state %q", e.Status().State)
	}
	return nil
}

func shutdownIncomplete() error {
	const n = 20
	src := enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 8)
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
	cancel()
	select {
	case err := <-done:
		if err != nil {
			return err
		}
	case <-time.After(3 * time.Second):
		return errors.New("shutdown did not finish")
	}
	if e.Status().Incomplete == 0 {
		return errors.New("incomplete counter is zero")
	}
	if state.Position() != "" {
		return fmt.Errorf("position advanced to %q", state.Position())
	}
	return nil
}

func transformDrop() error {
	const n = 20
	tr := transform.NewFuncTransformer(func(e *cdc_event.CDCEvent) (int, error) {
		if id, _ := e.After[0]["id"].(int64); id%2 == 1 {
			return transform.ACTION_DROP, nil
		}
		return transform.ACTION_CONT, nil
	})
	src := enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 8)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	e := engine.New("p1", src, sink, state, tr, fastOptions())
	if err := runEngine(e); err != nil {
		return err
	}
	if got := len(sink.Delivered()); got != n/2 {
		return fmt.Errorf("delivered %d, want %d", got, n/2)
	}
	if want := enginetest.PositionFor(n - 1); state.Position() != want {
		return fmt.Errorf("position %q, want %q", state.Position(), want)
	}
	return nil
}

func transformFailure() error {
	const n = 12
	tr := transform.NewFuncTransformer(func(e *cdc_event.CDCEvent) (int, error) {
		if id, _ := e.After[0]["id"].(int64); id == 5 {
			return 0, errors.New("boom")
		}
		return transform.ACTION_CONT, nil
	})
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	e := engine.New("p1", enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 4), sink, state, tr, fastOptions())
	if err := runEngine(e); err == nil {
		return errors.New("expected terminal failure")
	}
	if want := enginetest.PositionFor(4); state.Position() != want {
		return fmt.Errorf("position %q, want %q", state.Position(), want)
	}
	return nil
}

func commitFailure() error {
	const n = 10
	src := enginetest.NewSliceSource(enginetest.BuildEvents(n, "p1", false), 4)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	state.SetCommitInterceptor(func(ctx context.Context, attempt int, pos engine.Position) error {
		return errors.New("state store down")
	})
	opts := fastOptions()
	opts.Retry.MaxAttempts = 2
	e := engine.New("p1", src, sink, state, nil, opts)
	if err := runEngine(e); err == nil {
		return errors.New("expected terminal failure")
	}
	if state.Position() != "" {
		return fmt.Errorf("position advanced to %q", state.Position())
	}
	return nil
}

func twoPipelines() error {
	const n = 100
	healthy := engine.New("healthy",
		enginetest.NewSliceSource(enginetest.BuildEvents(n, "healthy", false), 16),
		enginetest.NewSink(), enginetest.NewMemoryState(), nil, fastOptions())

	failingSink := enginetest.NewSink()
	failingSink.SetInterceptor(func(ctx context.Context, attempt int64, msg engine.Outbound) error {
		return enginetest.ErrUnavailable
	})
	failingOpts := fastOptions()
	failingOpts.Retry.MaxAttempts = 2
	failingState := enginetest.NewMemoryState()
	failing := engine.New("failing",
		enginetest.NewSliceSource(enginetest.BuildEvents(n, "failing", false), 16),
		failingSink, failingState, nil, failingOpts)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	errc := make(chan error, 2)
	go func() { errc <- healthy.Run(ctx) }()
	go func() { errc <- failing.Run(ctx) }()
	for i := 0; i < 2; i++ {
		<-errc
	}
	if healthy.Status().Failed() {
		return errors.New("healthy pipeline failed")
	}
	if !failing.Status().Failed() {
		return errors.New("failing pipeline did not fail")
	}
	if want := enginetest.PositionFor(n - 1); healthyStatePos(healthy) != want {
		return fmt.Errorf("healthy position %q, want %q", healthyStatePos(healthy), want)
	}
	if failingState.Position() != "" {
		return fmt.Errorf("failing position advanced to %q", failingState.Position())
	}
	return nil
}

func healthyStatePos(e *engine.Engine) engine.Position { return e.Status().Position }

func resumeAfterRestart() error {
	const n = 30
	events := enginetest.BuildEvents(n, "p1", false)
	state := enginetest.NewMemoryState()

	src1 := enginetest.NewSliceSource(events, 1)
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
	go func() { <-stop; cancel1() }()
	if err := e1.Run(ctx1); err != nil {
		return err
	}
	committed := state.Position()
	if committed == "" {
		return errors.New("first run committed nothing")
	}

	sink2 := enginetest.NewSink()
	e2 := engine.New("p1", enginetest.NewSliceSource(events, 4), sink2, state, nil, fastOptions())
	if err := runEngine(e2); err != nil {
		return err
	}
	if len(sink2.Delivered()) == 0 {
		return errors.New("second run delivered nothing")
	}
	if want := enginetest.PositionFor(n - 1); state.Position() != want {
		return fmt.Errorf("final position %q, want %q", state.Position(), want)
	}
	return nil
}

func performanceBudget() error {
	const n = 2000
	var p95s [3]time.Duration
	for r := 0; r < 3; r++ {
		p95, p99, err := perfRound(n)
		if err != nil {
			return err
		}
		if p95 > 50*time.Millisecond || p99 > 120*time.Millisecond {
			return fmt.Errorf("round %d P95=%v P99=%v exceed budget", r, p95, p99)
		}
		p95s[r] = p95
	}
	fmt.Printf("      P95 rounds=%v\n", p95s)
	return nil
}

func perfRound(n int) (time.Duration, time.Duration, error) {
	events := enginetest.BuildEvents(n, "perf", false)
	src := enginetest.NewSliceSource(events, 2)
	sink := enginetest.NewSink()
	state := enginetest.NewMemoryState()
	obs := &latencyObserver{}
	opts := fastOptions()
	opts.Observer = obs

	tr, err := transform.NewTransform(&config.CDCConfig{
		TransformRules: []config.TransformRule{{
			Name: "perf", MatchSchema: "test_.*", MatchTable: "test_.*",
			TransformFunc: `
function transform(cdc_event) {
    cdc_event.after.forEach((e) => {
        var s = 0;
        for (var i = 0; i < 3000; i++) { s = (s * 31 + e.text_col.length) % 1000003; }
    });
    return ACTION_CONT
}`,
		}},
	})
	if err != nil {
		return 0, 0, err
	}
	e := engine.New("perf", src, sink, state, tr, opts)
	if err := runEngine(e); err != nil {
		return 0, 0, err
	}
	sorted := append([]time.Duration(nil), obs.samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return pct(sorted, 0.95), pct(sorted, 0.99), nil
}

type latencyObserver struct{ samples []time.Duration }

func (o *latencyObserver) OnDelivered(_ *cdc_event.CDCEvent, d time.Duration) { o.samples = append(o.samples, d) }
func (o *latencyObserver) OnDropped(_ *cdc_event.CDCEvent)                    {}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p)
	return sorted[i]
}

func memoryBudget() error {
	const n = 2000
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, _, err := perfRound(n); err != nil {
		return err
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	var delta int64
	if after.HeapAlloc > before.HeapAlloc {
		delta = int64(after.HeapAlloc - before.HeapAlloc)
	}
	if delta > 64*1024*1024 {
		return fmt.Errorf("heap grew %d bytes (>64MB)", delta)
	}
	fmt.Printf("      heap delta %d bytes\n", delta)
	return nil
}
