package tests

// Shutdown-drain regression suite for the actor mailbox boundary.
//
// These tests reproduce the timing scenarios from the task:
//   - normal ReenterCall result backfill;
//   - unreachable / timed-out reenter targets settle with an error in time;
//   - exit while a reenter is in flight gives the caller a definitive result
//     (success inside the window or ErrReenterDrainAborted at the boundary);
//   - concurrent exit vs delivery: accepted messages are all processed and
//     rejected deliveries return a recognizable sentinel error;
//   - post-exit delivery errors instead of being silently swallowed;
//   - repeated exit never panics or double-closes channels;
//   - timer callbacks stop after exit and no actor goroutines remain;
//   - 200 actors with one periodic timer each exit within the P95/P99 budget.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/pojol/braid/core"
	"github.com/pojol/braid/core/actor"
	"github.com/pojol/braid/core/node"
	"github.com/pojol/braid/router/msg"
	"github.com/pojol/braid/tests/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------- test actors ----------

type sdBlockActor struct {
	*actor.Runtime
	started     chan struct{}
	release     chan struct{}
	startOnce   sync.Once
	releaseOnce sync.Once
}

func newSDBlock(p core.IActorBuilder) core.IActor {
	return &sdBlockActor{
		Runtime: &actor.Runtime{Id: p.GetID(), Ty: p.GetType(), Sys: p.GetSystem()},
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (a *sdBlockActor) Init(ctx context.Context) {
	a.Runtime.Init(ctx)

	a.OnEvent("block", func(core.ActorContext) core.IChain {
		return &actor.DefaultChain{Handler: func(w *msg.Wrapper) error {
			a.startOnce.Do(func() { close(a.started) })
			<-a.release
			return nil
		}}
	})

	a.OnEvent("calc", func(core.ActorContext) core.IChain {
		return &actor.DefaultChain{Handler: func(w *msg.Wrapper) error {
			val := msg.GetReqCustomField[int](w, "calculateVal")
			w.ToBuilder().WithResCustomFields(msg.Attr{Key: "calculateVal", Value: val + 2})
			return nil
		}}
	})
}

func (a *sdBlockActor) Release() {
	a.releaseOnce.Do(func() { close(a.release) })
}

type sdOutcome struct {
	Value int
	Err   error
}

type sdDriverActor struct {
	*actor.Runtime
	outcome chan sdOutcome
}

func newSDDriver(p core.IActorBuilder) core.IActor {
	return &sdDriverActor{
		Runtime: &actor.Runtime{
			Id:          p.GetID(),
			Ty:          p.GetType(),
			Sys:         p.GetSystem(),
			DrainWindow: 400 * time.Millisecond,
		},
		outcome: make(chan sdOutcome, 16),
	}
}

func (d *sdDriverActor) Init(ctx context.Context) {
	d.Runtime.Init(ctx)

	d.OnEvent("go_calc", func(c core.ActorContext) core.IChain {
		return &actor.DefaultChain{Handler: func(w *msg.Wrapper) error {
			w.ToBuilder().WithReqCustomFields(msg.Attr{Key: "calculateVal", Value: 2})
			future := c.ReenterCall("sdblock", "sdblock", "calc", w)
			future.Then(func(mw *msg.Wrapper) {
				d.outcome <- sdOutcome{
					Value: msg.GetResCustomField[int](mw, "calculateVal"),
					Err:   mw.Err,
				}
			})
			return nil
		}}
	})

	d.OnEvent("go_block", func(c core.ActorContext) core.IChain {
		return &actor.DefaultChain{Handler: func(w *msg.Wrapper) error {
			future := c.ReenterCall("sdblock", "sdblock", "block", w)
			future.Then(func(mw *msg.Wrapper) {
				d.outcome <- sdOutcome{Err: mw.Err}
			})
			return nil
		}}
	})

	d.OnEvent("go_missing", func(c core.ActorContext) core.IChain {
		return &actor.DefaultChain{Handler: func(w *msg.Wrapper) error {
			future := c.ReenterCall("sd-missing-target", "sdblock", "calc", w)
			future.Then(func(mw *msg.Wrapper) {
				d.outcome <- sdOutcome{Err: mw.Err}
			})
			return nil
		}}
	})
}

type sdPerfActor struct {
	*actor.Runtime
}

func newSdPerfActor(p core.IActorBuilder) core.IActor {
	return &sdPerfActor{
		Runtime: &actor.Runtime{
			Id:          p.GetID(),
			Ty:          p.GetType(),
			Sys:         p.GetSystem(),
			DrainWindow: time.Second,
		},
	}
}

func (a *sdPerfActor) Init(ctx context.Context) {
	a.Runtime.Init(ctx)
	a.OnTimer(0, 1000, func(interface{}) error { return nil }, nil)
}

// ---------- helpers ----------

type sdFixture struct {
	node   core.INode
	driver *sdDriverActor
	block  *sdBlockActor
}

func setupSDNode(t *testing.T, id string) *sdFixture {
	t.Helper()

	f := mock.BuildActorFactory()
	f.Constructors["sdblock"] = &core.ActorConstructor{
		ID: "sdblock", Name: "sdblock", Weight: 100, Constructor: newSDBlock, Dynamic: true,
	}
	f.Constructors["sddriver"] = &core.ActorConstructor{
		ID: "sddriver", Name: "sddriver", Weight: 100, Constructor: newSDDriver, Dynamic: true,
	}
	l := mock.BuildDefaultActorLoader(f)

	nod := node.BuildProcessWithOption(
		core.NodeWithID(id),
		core.NodeWithLoader(l),
		core.NodeWithFactory(f),
	)
	nod.Init()

	dri, err := nod.System().Loader("sddriver").WithID("sddriver").Register(context.Background())
	require.NoError(t, err)
	blk, err := nod.System().Loader("sdblock").WithID("sdblock").Register(context.Background())
	require.NoError(t, err)

	fx := &sdFixture{
		node:   nod,
		driver: dri.(*sdDriverActor),
		block:  blk.(*sdBlockActor),
	}

	t.Cleanup(func() {
		fx.block.Release()
		wg := &sync.WaitGroup{}
		nod.System().Exit(wg)
		if !waitWGTimeout(wg, 5*time.Second) {
			t.Errorf("node %s shutdown did not finish within 5s", id)
		}
	})

	return fx
}

func waitWGTimeout(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

// assertRuntimeGoroutinesGone polls all goroutine stacks and fails if any of
// the given actor runtimes still has its message-loop (update) or timer
// producer (runTimer) goroutine alive. The check is scoped to the runtimes
// created by the current test so leaked actors from other tests in the same
// package binary cannot produce false positives.
func assertRuntimeGoroutinesGone(t *testing.T, timeout time.Duration, rts ...*actor.Runtime) {
	t.Helper()

	receivers := make(map[string]struct{}, len(rts))
	for _, rt := range rts {
		receivers[fmt.Sprintf("%x", unsafePointer(rt))] = struct{}{}
	}
	if len(receivers) == 0 {
		return
	}

	deadline := time.Now().Add(timeout)
	var stacks string
	for time.Now().Before(deadline) {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		stacks = string(buf[:n])
		if !residualRuntimeFrame(stacks, receivers) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("residual actor goroutines for %d runtime(s) after exit:\n%s", len(rts), stacks)
}

// unsafePointer returns the address of rt as a uintptr for stack-frame matching.
func unsafePointer(rt *actor.Runtime) uintptr {
	return uintptr(unsafe.Pointer(rt))
}

// residualRuntimeFrame reports whether any stack frame belongs to one of the
// tracked Runtime receivers.
func residualRuntimeFrame(stacks string, receivers map[string]struct{}) bool {
	for _, line := range strings.Split(stacks, "\n") {
		if !strings.Contains(line, "core/actor.(*Runtime).update(") &&
			!strings.Contains(line, "core/actor.(*Runtime).runTimer(") {
			continue
		}
		open := strings.IndexByte(line, '(')
		if open < 0 || open+1 >= len(line) {
			continue
		}
		rest := line[open+1:]
		arg := rest
		if comma := strings.IndexByte(rest, ','); comma >= 0 {
			arg = rest[:comma]
		} else if close := strings.IndexByte(rest, ')'); close >= 0 {
			arg = rest[:close]
		}
		ptr := strings.TrimPrefix(strings.TrimSpace(arg), "0x")
		if _, ok := receivers[ptr]; ok {
			return true
		}
	}
	return false
}

func newTaggedMessage(event string) *msg.Wrapper {
	mw := msg.NewBuilder(context.Background()).Build()
	mw.Req.Header.Event = event
	return mw
}

// ---------- behavioral tests ----------

func TestShutdownDrainNormalReenter(t *testing.T) {
	fx := setupSDNode(t, "sd-drain-normal")

	err := fx.node.System().Call("sddriver", "sddriver", "go_calc",
		msg.NewBuilder(context.Background()).Build())
	require.NoError(t, err)

	select {
	case out := <-fx.driver.outcome:
		require.NoError(t, out.Err)
		assert.Equal(t, 4, out.Value) // request value 2 -> target adds 2
	case <-time.After(3 * time.Second):
		t.Fatal("normal reenter result was never backfilled")
	}
}

func TestShutdownDrainReenterUnreachable(t *testing.T) {
	fx := setupSDNode(t, "sd-drain-missing")

	err := fx.node.System().Call("sddriver", "sddriver", "go_missing",
		msg.NewBuilder(context.Background()).Build())
	require.NoError(t, err)

	start := time.Now()
	select {
	case out := <-fx.driver.outcome:
		require.Error(t, out.Err, "unreachable target must produce an error")
		t.Logf("unreachable reenter settled in %v: %v", time.Since(start), out.Err)
	case <-time.After(5 * time.Second):
		t.Fatal("unreachable reenter caller waited forever")
	}
}

func TestShutdownDrainReenterTimeout(t *testing.T) {
	fx := setupSDNode(t, "sd-drain-timeout")

	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	m := msg.NewBuilder(ctx).Build()

	err := fx.node.System().Call("sddriver", "sddriver", "go_block", m)
	require.NoError(t, err)

	start := time.Now()
	select {
	case out := <-fx.driver.outcome:
		require.Error(t, out.Err, "blocked target with deadline must return an error")
		assert.Less(t, time.Since(start), 3*time.Second, "error must arrive within the agreed time")
		t.Logf("timeout reenter settled in %v: %v", time.Since(start), out.Err)
	case <-time.After(4 * time.Second):
		t.Fatal("timed-out reenter caller waited forever")
	}
}

// The core regression: exit while a ReenterCall is in flight. The actor exit
// must be bounded by the drain window (not the old 10s force close), the
// waiting caller must receive the recognizable abort error, post-exit delivery
// must fail with the sentinel, and repeated exit must not panic.
func TestShutdownDrainInFlightSettlesOnExit(t *testing.T) {
	fx := setupSDNode(t, "sd-drain-exit")

	err := fx.node.System().Call("sddriver", "sddriver", "go_block",
		msg.NewBuilder(context.Background()).Build())
	require.NoError(t, err)

	select {
	case <-fx.block.started:
	case <-time.After(3 * time.Second):
		t.Fatal("block target handler never started")
	}

	start := time.Now()
	fx.driver.Exit()
	exitDur := time.Since(start)
	t.Logf("driver.Exit with one in-flight reenter took %v", exitDur)
	assert.Less(t, exitDur, 3*time.Second,
		"exit must be bounded by the drain window (~400ms), not the 10s force-close path")

	select {
	case out := <-fx.driver.outcome:
		require.Error(t, out.Err)
		assert.ErrorIs(t, out.Err, actor.ErrReenterDrainAborted)
		t.Logf("in-flight reenter settled after exit with: %v", out.Err)
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight reenter future never settled after actor Exit")
	}

	post := msg.NewBuilder(context.Background()).Build()
	perr := fx.driver.Received(post)
	require.Error(t, perr, "delivery after exit must return an error")
	assert.ErrorIs(t, perr, actor.ErrActorMailboxClosed)

	assert.NotPanics(t, func() {
		fx.driver.Exit()
		fx.driver.Exit()
	})

	// Unblock the target so the node cleanup exits promptly.
	fx.block.Release()
}

// Concurrent exit and delivery interleaving: every message accepted before the
// boundary is processed; every rejected delivery carries the sentinel error.
func TestShutdownDrainConcurrentDelivery(t *testing.T) {
	const producers = 8
	const floodWait = 64

	var processed int64
	var accepted int64
	var rejected int64
	var unexpectedReject atomic.Bool

	releaseBlock := make(chan struct{})
	blockStarted := make(chan struct{})
	var blockStartOnce sync.Once

	rt := &actor.Runtime{Id: "sd-concurrent", Ty: "sdcounter", Sys: nil}
	rt.Init(context.Background())

	require.NoError(t, rt.OnEvent("block", func(core.ActorContext) core.IChain {
		return &actor.DefaultChain{Handler: func(w *msg.Wrapper) error {
			blockStartOnce.Do(func() { close(blockStarted) })
			<-releaseBlock
			return nil
		}}
	}))
	require.NoError(t, rt.OnEvent("count", func(core.ActorContext) core.IChain {
		return &actor.DefaultChain{Handler: func(w *msg.Wrapper) error {
			atomic.AddInt64(&processed, 1)
			return nil
		}}
	}))

	// Park the single message loop on the blocking message so the mailbox
	// accumulates accepted deliveries while the shutdown transition races.
	blockMsg := newTaggedMessage("block")
	require.NoError(t, rt.Received(blockMsg))

	select {
	case <-blockStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("block handler never started")
	}

	start := make(chan struct{})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for {
				select {
				case <-stop:
					return
				default:
				}

				mw := newTaggedMessage("count")
				err := rt.Received(mw)
				if err == nil {
					atomic.AddInt64(&accepted, 1)
				} else {
					atomic.AddInt64(&rejected, 1)
					if !errors.Is(err, actor.ErrActorMailboxClosed) {
						unexpectedReject.Store(true)
						t.Errorf("unexpected rejection error: %v", err)
					}
				}
			}
		}()
	}
	close(start)

	// Wait until the flood has produced accepted messages, then exit while
	// producers are still delivering.
	require.Eventually(t, func() bool { return atomic.LoadInt64(&accepted) >= floodWait },
		2*time.Second, 5*time.Millisecond, "flood did not enqueue enough messages")

	var exitWg sync.WaitGroup
	exitWg.Add(1)
	go func() {
		defer exitWg.Done()
		rt.Exit()
	}()

	require.Eventually(t, func() bool { return atomic.LoadInt64(&rejected) > 0 },
		2*time.Second, 5*time.Millisecond, "no delivery was rejected after the exit boundary")

	close(stop)
	wg.Wait()

	// Release the parked handler so the drain can process the queued flood.
	close(releaseBlock)
	exitWg.Wait()

	assert.False(t, unexpectedReject.Load())
	t.Logf("concurrent delivery: accepted=%d rejected=%d processed=%d",
		atomic.LoadInt64(&accepted), atomic.LoadInt64(&rejected), atomic.LoadInt64(&processed))

	assert.Greater(t, atomic.LoadInt64(&accepted), int64(0))
	assert.Greater(t, atomic.LoadInt64(&rejected), int64(0))
	assert.Equal(t,
		atomic.LoadInt64(&accepted),
		atomic.LoadInt64(&processed),
		"every accepted message must be processed before Exit returns")

	postErr := rt.Received(newTaggedMessage("count"))
	require.Error(t, postErr)
	assert.ErrorIs(t, postErr, actor.ErrActorMailboxClosed)

	assert.NotPanics(t, func() {
		rt.Exit()
		rt.Exit()
	})
	assertRuntimeGoroutinesGone(t, 2*time.Second, rt)
}

func TestShutdownDrainRepeatedExit(t *testing.T) {
	rt := &actor.Runtime{Id: "sd-repeat-exit", Ty: "sdt", Sys: nil}
	rt.Init(context.Background())

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NotPanics(t, func() { rt.Exit() })
		}()
	}
	wg.Wait()

	err := rt.Received(newTaggedMessage("anything"))
	require.Error(t, err)
	assert.ErrorIs(t, err, actor.ErrActorMailboxClosed)
	assertRuntimeGoroutinesGone(t, 2*time.Second, rt)
}

func TestShutdownTimerStopsAfterExit(t *testing.T) {
	var ticks atomic.Int64

	rt := &actor.Runtime{Id: "sd-timer-stop", Ty: "sdt", Sys: nil}
	rt.Init(context.Background())

	rt.OnTimer(0, 20, func(interface{}) error {
		ticks.Add(1)
		return nil
	}, nil)

	time.Sleep(300 * time.Millisecond)
	beforeExit := ticks.Load()
	assert.Greater(t, beforeExit, int64(0), "periodic timer should have fired before exit")

	rt.Exit()
	atExit := ticks.Load()

	time.Sleep(300 * time.Millisecond)
	after := ticks.Load()
	assert.Equal(t, atExit, after, "timer callback must not run after actor exit")
	t.Logf("timer ticks before/at/after exit: %d/%d/%d", beforeExit, atExit, after)

	assertRuntimeGoroutinesGone(t, 2*time.Second, rt)
}

// Performance contract: 200 actors, each with one periodic timer, one full exit
// per round. P95 <= 1500ms and P99 <= 3000ms (task budget), every round under
// the 5s node-shutdown limit.
func TestShutdownPerf200ActorsP95P99(t *testing.T) {
	const actorCount = 200
	const rounds = 21

	durations := make([]time.Duration, 0, rounds)
	allRts := make([]*actor.Runtime, 0, rounds*actorCount)

	for r := 0; r < rounds; r++ {
		rts := make([]*actor.Runtime, actorCount)
		for i := 0; i < actorCount; i++ {
			rt := &actor.Runtime{
				Id:  fmt.Sprintf("sd-perf-%d-%03d", r, i),
				Ty:  "sdperf",
				Sys: nil,
			}
			rt.Init(context.Background())
			rt.OnTimer(0, 1000, func(interface{}) error { return nil }, nil)
			rts[i] = rt
			allRts = append(allRts, rt)
		}

		var wg sync.WaitGroup
		start := time.Now()
		for _, rt := range rts {
			wg.Add(1)
			go func(a *actor.Runtime) {
				defer wg.Done()
				a.Exit()
			}(rt)
		}
		wg.Wait()
		d := time.Since(start)
		durations = append(durations, d)
		assert.Less(t, d, 5*time.Second, "round %d exit exceeded 5s", r)
	}

	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	p95 := sorted[int(math.Ceil(0.95*float64(len(sorted))))-1]
	p99 := sorted[int(math.Ceil(0.99*float64(len(sorted))))-1]

	t.Logf("200-actor exit durations: min=%v p50=%v p95=%v p99=%v max=%v",
		sorted[0], sorted[len(sorted)/2], p95, p99, sorted[len(sorted)-1])

	assert.Less(t, p95, 1500*time.Millisecond, "P95 exit time budget")
	assert.Less(t, p99, 3000*time.Millisecond, "P99 exit time budget")

	assertRuntimeGoroutinesGone(t, 3*time.Second, allRts...)
}

// Node-level integration: 200 registered actors (each with a timer) exit
// through System.Exit within the 5s limit, repeated system exit is safe, and no
// actor goroutines remain.
func TestShutdownNode200ActorsExit(t *testing.T) {
	f := mock.BuildActorFactory()
	f.Constructors["sdperf"] = &core.ActorConstructor{
		ID: "sdperf", Name: "sdperf", Weight: 100, Constructor: newSdPerfActor, Dynamic: true,
	}
	l := mock.BuildDefaultActorLoader(f)

	nod := node.BuildProcessWithOption(
		core.NodeWithID("sd-perf-node"),
		core.NodeWithLoader(l),
		core.NodeWithFactory(f),
	)
	nod.Init()

	const actorCount = 200
	perfRts := make([]*actor.Runtime, 0, actorCount)
	for i := 0; i < actorCount; i++ {
		reg, err := nod.System().Loader("sdperf").WithID(fmt.Sprintf("sdperf-%03d", i)).
			Register(context.Background())
		require.NoError(t, err)
		perfRts = append(perfRts, reg.(*sdPerfActor).Runtime)
	}

	var wg sync.WaitGroup
	start := time.Now()
	nod.System().Exit(&wg)
	require.True(t, waitWGTimeout(&wg, 5*time.Second), "node-level 200-actor exit timed out")
	d := time.Since(start)
	t.Logf("node-level exit of %d actors took %v", actorCount, d)
	assert.Less(t, d, 5*time.Second)

	assert.NotPanics(t, func() {
		var wg2 sync.WaitGroup
		nod.System().Exit(&wg2)
		waitWGTimeout(&wg2, 5*time.Second)
	})

	assertRuntimeGoroutinesGone(t, 3*time.Second, perfRts...)
}
