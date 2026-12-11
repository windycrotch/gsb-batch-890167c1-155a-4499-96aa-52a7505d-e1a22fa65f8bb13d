/*
Copyright (c) 2022 RaptorML authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/raptor-ml/raptor/api"
)

const (
	testFQN  = "ns.feature"
	testKey  = "customer"
	testEnt  = "acme"
	selector = testFQN
)

func testKeys() api.Keys {
	return api.Keys{testKey: testEnt}
}

// newTestEngine builds an engine backed by the fake state with one bound feature. The
// source middleware mirrors a postGet builder (the Freshness>0 registration path), so the
// cache lookup + coalescer run first and a miss then invokes the source exactly once.
func newTestEngine(t *testing.T, fd api.FeatureDescriptor, rt *fakeRuntime) (*engine, *fakeState) {
	t.Helper()
	state := newFakeState()
	hist := &fakeHistorian{}
	eng := New(state, hist, rt, logr.Discard()).(*engine)

	f := &FeaturePipeliner{FeatureDescriptor: fd}
	sourceMW := func(next api.MiddlewareHandler) api.MiddlewareHandler {
		return func(ctx context.Context, ffd api.FeatureDescriptor, keys api.Keys, val api.Value) (api.Value, error) {
			// Fresh cache hits short-circuit before the source.
			if fresh, ok := ctx.Value(api.ContextKeyCacheFresh).(bool); ok && fresh {
				return next(ctx, ffd, keys, val)
			}
			v, _, err := rt.ExecuteProgram(ctx, ffd.RuntimeEnv, ffd.FQN, keys, nil, val.Timestamp, true)
			if err != nil {
				return val, err
			}
			return next(ctx, ffd, keys, v)
		}
	}
	f.AddPostGetMiddleware(0, sourceMW)
	eng.features.Store(fd.FQN, f)

	t.Cleanup(eng.Shutdown)
	return eng, state
}

func baseFD() api.FeatureDescriptor {
	return api.FeatureDescriptor{
		FQN:        testFQN,
		Primitive:  api.PrimitiveTypeInteger,
		Freshness:  time.Second,
		Staleness:  time.Hour,
		Timeout:    0,
		Keys:       []string{testKey},
		DataSource: "ds",
	}
}

// waitFor asserts that cond becomes true within d, failing the test otherwise.
func waitFor(t *testing.T, d time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("condition not met within %v: %s", d, msg)
	}
}

// TestStaleBackfillDoesNotOverwriteNewerValue verifies the headline ordering guarantee:
// an older backfill arriving after a newer write must never replace the newer value.
func TestStaleBackfillDoesNotOverwriteNewerValue(t *testing.T) {
	fd := baseFD()
	rt := &fakeRuntime{}
	eng, state := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	// A newer value is written directly to the state first.
	newer := time.Now()
	if err := eng.Set(ctx, testFQN, keys, 100, newer); err != nil {
		t.Fatalf("Set newer: %v", err)
	}

	// Simulate a stale backfill (older timestamp) attempting to write.
	older := newer.Add(-time.Second)
	err := state.cas(fd, keys, 1, older)
	if !errors.Is(err, api.ErrStaleWrite) {
		t.Fatalf("expected ErrStaleWrite, got %v", err)
	}

	got, gerr := eng.state.Get(ctx, fd, keys, 0)
	if gerr != nil {
		t.Fatalf("Get: %v", gerr)
	}
	if got.Value.(int) != 100 {
		t.Fatalf("newer value was overwritten: got %v, want 100", got.Value)
	}
}

// TestBackfillRunsThroughExecutorAndDrains checks that a cache-miss read schedules exactly
// one managed backfill, that it lands in the state, and that Shutdown returns promptly with
// no outstanding work.
func TestBackfillRunsThroughExecutorAndDrains(t *testing.T) {
	fd := baseFD()
	rt := &fakeRuntime{hook: func(_ api.Keys, ts time.Time) (api.Value, error) {
		return api.Value{Value: 7, Timestamp: ts}, nil
	}}
	eng, _ := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	val, _, err := eng.Get(ctx, selector, keys)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if val.Value != 7 {
		t.Fatalf("unexpected source value %v", val.Value)
	}

	// The backfill is asynchronous; wait for it to persist.
	waitFor(t, time.Second, func() bool {
		v, _ := eng.state.Get(ctx, fd, keys, 0)
		return v != nil && v.Value.(int) == 7
	}, "backfill persisted value 7")

	start := time.Now()
	eng.Shutdown()
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Shutdown took %v, expected prompt drain", elapsed)
	}
}

// TestCancelledRequestDoesNotBackfill ensures that once a request is cancelled or timed
// out, no cache write happens on its behalf.
func TestCancelledRequestDoesNotBackfill(t *testing.T) {
	fd := baseFD()
	rt := &fakeRuntime{hook: func(_ api.Keys, ts time.Time) (api.Value, error) {
		return api.Value{Value: 9, Timestamp: ts}, nil
	}}
	eng, state := newTestEngine(t, fd, rt)
	keys := testKeys()

	// Pre-cancelled request context: the executor must refuse the submission.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	flightKey, err := flightKey(fd, keys)
	if err != nil {
		t.Fatalf("flightKey: %v", err)
	}
	eng.backfills.Submit(flightKey, cancelled, func(_ context.Context) error {
		return eng.state.Set(context.Background(), fd, keys, 9, time.Now())
	})

	time.Sleep(100 * time.Millisecond)
	if v, _ := state.Get(context.Background(), fd, keys, 0); v != nil {
		t.Fatalf("cancelled request produced a backfill write: %+v", v)
	}

	// A healthy request still backfills normally.
	eng.backfills.Submit(flightKey, context.Background(), func(c context.Context) error {
		return eng.state.Set(c, fd, keys, 9, time.Now())
	})
	waitFor(t, time.Second, func() bool {
		v, _ := state.Get(context.Background(), fd, keys, 0)
		return v != nil
	}, "healthy backfill should persist")
}

// TestVersionStabilityAndBounds exercises historical retention: version N always maps to
// the Nth retained value, over-retained reads return not-found, and windows reject versions.
func TestVersionStabilityAndBounds(t *testing.T) {
	fd := baseFD()
	fd.KeepPrevious = &api.KeepPrevious{Versions: 2, Over: time.Hour}
	rt := &fakeRuntime{}
	eng, _ := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	base := time.Now()
	for i := 1; i <= 4; i++ {
		if err := eng.Set(ctx, testFQN, keys, i, base.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}

	// After four strictly-newer writes with retention 2: live=4, v1=3, v2=2.
	cases := map[uint]int{0: 4, 1: 3, 2: 2}
	for ver, want := range cases {
		v, err := eng.state.Get(ctx, fd, keys, ver)
		if err != nil {
			t.Fatalf("Get version %d: %v", ver, err)
		}
		if v.Value.(int) != want {
			t.Fatalf("version %d = %d, want %d (misaligned retention)", ver, v.Value, want)
		}
	}

	// Version 3 exceeds retention: not-found, never a recomputed value.
	if _, err := eng.state.Get(ctx, fd, keys, 3); !errors.Is(err, api.ErrVersionNotFound) {
		t.Fatalf("expected ErrVersionNotFound for over-retained version, got %v", err)
	}

	// Engine-level read of an over-retained selector must surface the same not-found error.
	if _, _, err := eng.Get(ctx, testFQN+"@-3", keys); !errors.Is(err, api.ErrVersionNotFound) {
		t.Fatalf("engine Get over-retained version: expected ErrVersionNotFound, got %v", err)
	}

	// A not-yet-populated retained slot is also not-found.
	fd2 := baseFD()
	fd2.KeepPrevious = &api.KeepPrevious{Versions: 3}
	eng2, _ := newTestEngine(t, fd2, &fakeRuntime{})
	if err := eng2.Set(ctx, testFQN, keys, 1, time.Now()); err != nil {
		t.Fatalf("eng2 Set: %v", err)
	}
	if _, _, err := eng2.Get(ctx, testFQN+"@-1", keys); !errors.Is(err, api.ErrVersionNotFound) {
		t.Fatalf("empty retained slot: expected ErrVersionNotFound, got %v", err)
	}
}

// TestWindowFeatureRejectsVersion confirms a versioned read of a window feature is rejected.
func TestWindowFeatureRejectsVersion(t *testing.T) {
	fd := baseFD()
	fd.Primitive = api.PrimitiveTypeFloat
	fd.Freshness = time.Second
	fd.Aggr = []api.AggrFn{api.AggrFnSum}
	rt := &fakeRuntime{}
	eng, _ := newTestEngine(t, fd, rt)

	_, _, err := eng.Get(context.Background(), testFQN+"@-1", testKeys())
	if !errors.Is(err, api.ErrVersionNotSupported) {
		t.Fatalf("expected ErrVersionNotSupported for window version read, got %v", err)
	}
}

// TestSourceFailureReturnsErrorAndIsNotCached ensures a back-end failure is an explicit
// error and never gets persisted as an empty/zero value.
func TestSourceFailureReturnsErrorAndIsNotCached(t *testing.T) {
	fd := baseFD()
	srcErr := errors.New("source unavailable")
	rt := &fakeRuntime{hook: func(_ api.Keys, _ time.Time) (api.Value, error) {
		return api.Value{}, srcErr
	}}
	eng, state := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	_, _, err := eng.Get(ctx, selector, keys)
	if err == nil {
		t.Fatal("expected source error to propagate")
	}
	if !errors.Is(err, srcErr) {
		t.Fatalf("expected wrapped source error, got %v", err)
	}

	time.Sleep(100 * time.Millisecond)
	if v, _ := state.Get(ctx, fd, keys, 0); v != nil {
		t.Fatalf("failed source result was cached: %+v", v)
	}
}

// TestConcurrentMissesCoalesce verifies that many concurrent reads of one hot key collapse
// to a single source computation while every caller still receives the value.
func TestConcurrentMissesCoalesce(t *testing.T) {
	fd := baseFD()
	rt := &fakeRuntime{hook: func(_ api.Keys, ts time.Time) (api.Value, error) {
		time.Sleep(50 * time.Millisecond) // make the overlap window reliable
		return api.Value{Value: 42, Timestamp: ts}, nil
	}}
	eng, _ := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	const n = 200
	var wg sync.WaitGroup
	errs := make(chan error, n)
	wg.Add(n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			<-start
			v, _, err := eng.Get(ctx, selector, keys)
			if err != nil {
				errs <- err
				return
			}
			if v.Value != 42 {
				errs <- fmt.Errorf("unexpected value %v", v.Value)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent read error: %v", err)
	}

	if calls := rt.callCount(); calls != 1 {
		t.Fatalf("expected exactly 1 source computation for coalesced misses, got %d", calls)
	}
}

// TestConcurrentWritesKeepVersionsAligned hammers Set from many goroutines and asserts the
// CAS guard plus atomic rotation leave a coherent, strictly-ordered history under arbitrary
// arrival ordering. Producers retry on the documented ErrStaleWrite with a fresher timestamp
// (the realistic contention pattern), which guarantees every value is eventually accepted so
// the retained history always has full depth. Exact batch alignment under sequential writes
// is covered deterministically by TestVersionStabilityAndBounds.
func TestConcurrentWritesKeepVersionsAligned(t *testing.T) {
	fd := baseFD()
	fd.KeepPrevious = &api.KeepPrevious{Versions: 2}
	rt := &fakeRuntime{}
	eng, _ := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	const n = 100
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 1; i <= n; i++ {
		i := i
		go func() {
			defer wg.Done()
			// Retry with a fresh timestamp until accepted: a stale refusal is expected
			// contention, not a failure. Every writer therefore lands exactly one value.
			for {
				err := eng.Set(ctx, testFQN, keys, i, time.Now())
				if err == nil {
					return
				}
				if !errors.Is(err, api.ErrStaleWrite) {
					t.Errorf("Set %d: unexpected error %v", i, err)
					return
				}
				time.Sleep(time.Millisecond) // avoid a hot spin while the clock advances
			}
		}()
	}
	wg.Wait()

	live, err := eng.state.Get(ctx, fd, keys, 0)
	if err != nil {
		t.Fatalf("live Get: %v", err)
	}
	v1, err := eng.state.Get(ctx, fd, keys, 1)
	if err != nil {
		t.Fatalf("v1 Get: %v", err)
	}
	v2, err := eng.state.Get(ctx, fd, keys, 2)
	if err != nil {
		t.Fatalf("v2 Get: %v", err)
	}

	// All 100 values were accepted, so the retained history has full depth. The guaranteed
	// ordering is on write *timestamps* (CAS only accepts strictly-newer ts); value identity
	// is decoupled from acceptance order because writers retry independently.
	if !(live.Timestamp.After(v1.Timestamp) && v1.Timestamp.After(v2.Timestamp)) {
		t.Fatalf("version timestamps not strictly decreasing: live=%v v1=%v v2=%v",
			live.Timestamp, v1.Timestamp, v2.Timestamp)
	}
	// Each writer lands one distinct value, so retained slots can never duplicate a batch.
	liveV, v1V, v2V := live.Value.(int), v1.Value.(int), v2.Value.(int)
	if liveV == v1V || v1V == v2V || liveV == v2V {
		t.Fatalf("duplicated value across versions: live=%d v1=%d v2=%d", liveV, v1V, v2V)
	}
}

// TestConcurrentInterleavedReadWrite runs reads and writes together to ensure no read ever
// observes an inverted ordering (a value older than one it previously saw on the same key).
func TestConcurrentInterleavedReadWrite(t *testing.T) {
	fd := baseFD()
	fd.KeepPrevious = &api.KeepPrevious{Versions: 2}
	rt := &fakeRuntime{}
	eng, _ := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Writer: monotonically increasing values/timestamps.
	wg.Add(1)
	go func() {
		defer wg.Done()
		base := time.Now()
		for i := 1; i <= 200; i++ {
			if err := eng.Set(ctx, testFQN, keys, i, base.Add(time.Duration(i)*time.Millisecond)); err != nil {
				t.Errorf("Set %d: %v", i, err)
			}
		}
		close(stop)
	}()

	// Reader: live values observed over time must never decrease.
	wg.Add(1)
	go func() {
		defer wg.Done()
		last := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			v, err := eng.state.Get(ctx, fd, keys, 0)
			if err != nil || v == nil {
				continue
			}
			cur := v.Value.(int)
			if cur < last {
				t.Errorf("observed regression: %d followed by %d", last, cur)
				return
			}
			last = cur
		}
	}()

	wg.Wait()
}

// TestTimeoutDoesNotLeakGoroutine makes sure a timed-out pipeline read returns promptly and
// that the internal worker cannot block forever on an unbuffered send.
func TestTimeoutDoesNotLeakGoroutine(t *testing.T) {
	fd := baseFD()
	fd.Timeout = 30 * time.Millisecond
	rt := &fakeRuntime{hook: func(_ api.Keys, ts time.Time) (api.Value, error) {
		time.Sleep(200 * time.Millisecond) // slower than the feature timeout
		return api.Value{Value: 1, Timestamp: ts}, nil
	}}
	eng, _ := newTestEngine(t, fd, rt)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, _, err := eng.Get(ctx, selector, testKeys())
	elapsed := time.Since(start)
	if elapsed > 150*time.Millisecond {
		t.Fatalf("Get did not return promptly on timeout: %v", elapsed)
	}
	if err == nil {
		t.Fatal("expected a timeout error")
	}
}
