package poweractions_test

import (
	"context"
	"sync"
	"time"

	"github.com/openchami/magellan/internal/poweractions"
)

// fakeExecutor is a deterministic BMC stand-in. Each invocation blocks until
// released (or its context ends), letting tests interleave queued, running,
// cancelled, and timed-out actions precisely.
type fakeExecutor struct {
	mu sync.Mutex

	// dispatchDelay is slept before dispatch to simulate a BMC round trip.
	dispatchDelay time.Duration
	// confirmDelay is slept after onDispatched to simulate confirmation.
	confirmDelay time.Duration
	// failBeforeDispatch, when non-nil, is returned before onDispatched fires.
	failBeforeDispatch error
	// failAfterDispatch, when non-nil, is returned after onDispatched fires.
	failAfterDispatch error
	// confirm toggles whether a successful dispatch reports Confirmed.
	confirm bool

	active    int
	maxActive int
	// calls records the request IDs in dispatch order.
	calls []string
	// dispatched records IDs for which onDispatched fired.
	dispatched []string
	// gate, when non-nil, blocks each dispatch until it is closed, giving a
	// test full control over when a simulated BMC call returns.
	gate chan struct{}
	// blockBeforeHook, when non-nil, blocks before onDispatched fires (the
	// ambiguous "request in flight, response not yet seen" window).
	blockBeforeHook chan struct{}
}

func (f *fakeExecutor) Dispatch(ctx context.Context, req poweractions.Request, onDispatched func()) (poweractions.Outcome, error) {
	f.mu.Lock()
	f.active++
	if f.active > f.maxActive {
		f.maxActive = f.active
	}
	f.calls = append(f.calls, req.BMC+"|"+req.System)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.active--
		f.mu.Unlock()
	}()

	if f.dispatchDelay > 0 {
		select {
		case <-time.After(f.dispatchDelay):
		case <-ctx.Done():
			return poweractions.Outcome{}, ctx.Err()
		}
	}
	if f.failBeforeDispatch != nil {
		return poweractions.Outcome{}, f.failBeforeDispatch
	}

	if f.blockBeforeHook != nil {
		select {
		case <-f.blockBeforeHook:
		case <-ctx.Done():
			return poweractions.Outcome{}, ctx.Err()
		}
	}

	onDispatched()
	f.mu.Lock()
	f.dispatched = append(f.dispatched, req.BMC+"|"+req.System)
	f.mu.Unlock()

	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			// Context ended after dispatch: an issued, unconfirmed outcome.
			return poweractions.Outcome{Confirmed: false}, ctx.Err()
		}
	}
	if f.confirmDelay > 0 {
		select {
		case <-time.After(f.confirmDelay):
		case <-ctx.Done():
			return poweractions.Outcome{Confirmed: false}, ctx.Err()
		}
	}
	if f.failAfterDispatch != nil {
		return poweractions.Outcome{Confirmed: false}, f.failAfterDispatch
	}
	return poweractions.Outcome{Confirmed: f.confirm, FinalState: "On"}, nil
}

func (f *fakeExecutor) stats() (active, maxActive int, dispatched int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active, f.maxActive, len(f.dispatched)
}

func newTestManager(tb interface{ Helper() }, exec poweractions.Executor, opts ...func(*poweractions.Config)) (*poweractions.Manager, poweractions.Store) {
	tb.Helper()
	store := poweractions.NewMemoryStore()
	cfg := poweractions.Config{
		Store:          store,
		Executor:       exec,
		ConfirmTimeout: time.Second,
		ShutdownGrace:  2 * time.Second,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	mgr, err := poweractions.NewManager(cfg)
	if err != nil {
		panic(err)
	}
	return mgr, store
}
