package passlet

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrApproverStopping is returned to every request that is queued or waiting
// on a human confirmation while the Approver is shutting down. It always maps
// to an explainable terminal state, never to a dangling connection.
var ErrApproverStopping = errors.New("approver_stopping")

// gateWaiter is one request's place in the FIFO confirmation queue. The head
// waiter has its ready channel closed; every other waiter blocks until the
// head is released or removed.
type gateWaiter struct {
	ready chan struct{}
}

// approvalGate serializes human confirmations. At most one confirmation runs
// at a time; every other request waits in arrival order. Waiting requests do
// not write terminal audit records, are removed when their client disconnects,
// end with a timeout after QueueTimeout, and are terminated on shutdown.
type approvalGate struct {
	mu      sync.Mutex
	stop    chan struct{}
	stopped bool
	waiters []*gateWaiter
}

// queueTimeoutOverride lets deterministic tests shorten the queue wait. It is
// only ever set from tests in this package; production code passes the real
// timeout to Acquire.
var queueTimeoutOverride time.Duration

func newApprovalGate() *approvalGate {
	return &approvalGate{stop: make(chan struct{})}
}

// Acquire waits for the single confirmation slot in FIFO order. The returned
// context is cancelled when the client disconnects or the service stops.
// A queue timeout, disconnect, or shutdown removes the request from the queue
// and returns an error. Release must be called once for every successful
// acquisition.
func (g *approvalGate) Acquire(parent context.Context, queueTimeout time.Duration) (context.Context, context.CancelFunc, error) {
	if queueTimeoutOverride > 0 {
		queueTimeout = queueTimeoutOverride
	}
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		return nil, nil, ErrApproverStopping
	}
	w := &gateWaiter{ready: make(chan struct{})}
	g.waiters = append(g.waiters, w)
	if len(g.waiters) == 1 {
		// The first waiter owns the single confirmation slot immediately.
		close(w.ready)
	}
	g.mu.Unlock()

	queued := time.NewTimer(queueTimeout)
	defer queued.Stop()
	// An immediately available slot is taken deterministically even when the
	// parent context is already finished: downstream processing owns the
	// canceled-context outcome, so acquisition must not race on it.
	select {
	case <-w.ready:
	default:
		select {
		case <-w.ready:
		case <-parent.Done():
			g.remove(w)
			return nil, nil, parent.Err()
		case <-queued.C:
			g.remove(w)
			return nil, nil, context.DeadlineExceeded
		case <-g.stop:
			g.remove(w)
			return nil, nil, ErrApproverStopping
		}
	}
	// The confirmation slot is ours; Release hands it to the next waiter.
	// While holding the slot, shutdown cancels the confirmation context. A
	// client disconnect still cancels it through the parent context.
	ctx, cancel := context.WithCancelCause(parent)
	go func() {
		select {
		case <-g.stop:
			cancel(ErrApproverStopping)
		case <-ctx.Done():
		}
	}()
	return ctx, context.CancelFunc(func() { cancel(nil) }), nil
}

// remove drops a waiter that gave up before reaching the front of the queue.
// Removing the head promotes the next waiter so it can acquire immediately.
func (g *approvalGate) remove(w *gateWaiter) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for i, candidate := range g.waiters {
		if candidate != w {
			continue
		}
		g.waiters = append(g.waiters[:i], g.waiters[i+1:]...)
		if i == 0 && len(g.waiters) > 0 {
			close(g.waiters[0].ready)
		}
		return
	}
}

// Release returns the confirmation slot so the next queued request can proceed.
func (g *approvalGate) Release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.waiters) == 0 {
		return
	}
	g.waiters = g.waiters[1:]
	if len(g.waiters) > 0 {
		close(g.waiters[0].ready)
	}
}

// Shutdown rejects new acquisitions and cancels the contexts handed to every
// request currently queued or holding the confirmation slot.
func (g *approvalGate) Shutdown() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.stopped {
		g.stopped = true
		close(g.stop)
	}
}

// terminalError normalizes gate and request-context failures into the error
// codes the API and audit layer understand.
func terminalError(err error) string {
	switch {
	case errors.Is(err, ErrApproverStopping):
		return "approver_stopping"
	case errors.Is(err, context.DeadlineExceeded):
		return "approval_timeout"
	default:
		return "request_cancelled"
	}
}
