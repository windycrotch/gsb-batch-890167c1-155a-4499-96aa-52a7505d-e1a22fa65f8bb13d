//go:build !agentonly

package passlet

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGateSerializesAndReleasesInOrder(t *testing.T) {
	gate := newApprovalGate()
	_, cancelFirst, err := gate.Acquire(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelFirst()
	type acquireResult struct {
		ctx    context.Context
		cancel context.CancelFunc
		err    error
	}
	got := make(chan acquireResult, 1)
	go func() {
		ctx, cancel, err := gate.Acquire(context.Background(), time.Minute)
		got <- acquireResult{ctx, cancel, err}
	}()
	select {
	case <-got:
		t.Fatal("second acquisition overtook the first")
	case <-time.After(20 * time.Millisecond):
	}
	gate.Release()
	second := <-got
	if second.err != nil || second.ctx == nil {
		t.Fatalf("queued acquisition did not get the slot: %v", second.err)
	}
	defer second.cancel()
	if !gateAcquired(gate) {
		t.Fatal("released slot not handed to the next waiter")
	}
	gate.Release()
	if !gateIdle(gate) {
		t.Fatal("gate retained a released slot")
	}
}

func TestGateDisconnectRemovesWaiter(t *testing.T) {
	gate := newApprovalGate()
	_, cancelFirst, err := gate.Acquire(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancelFirst()
		gate.Release()
	}()
	ctx, cancel := context.WithCancel(context.Background())
	waiting := make(chan error, 1)
	go func() {
		_, _, err := gate.Acquire(ctx, time.Minute)
		waiting <- err
	}()
	cancel()
	if err := <-waiting; !errors.Is(err, context.Canceled) {
		t.Fatalf("disconnect error = %v", err)
	}
	if !gateQueueEmpty(gate) {
		t.Fatal("disconnected waiter stayed in the queue")
	}
}

func TestGateQueueTimeoutRemovesWaiter(t *testing.T) {
	gate := newApprovalGate()
	_, cancelFirst, err := gate.Acquire(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancelFirst()
		gate.Release()
	}()
	_, _, err = gate.Acquire(context.Background(), time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queue timeout error = %v", err)
	}
	if !gateQueueEmpty(gate) {
		t.Fatal("timed-out waiter stayed in the queue")
	}
}

func TestGateShutdownTerminatesWaitersAndHolder(t *testing.T) {
	gate := newApprovalGate()
	ctx, cancel, err := gate.Acquire(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	waiting := make(chan error, 1)
	go func() {
		_, _, err := gate.Acquire(context.Background(), time.Minute)
		waiting <- err
	}()
	gate.Shutdown()
	if err := <-waiting; !errors.Is(err, ErrApproverStopping) {
		t.Fatalf("queued waiter error = %v", err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown did not cancel the active confirmation context")
	}
	if !errors.Is(context.Cause(ctx), ErrApproverStopping) {
		t.Fatalf("active context cause = %v", context.Cause(ctx))
	}
	if _, _, err := gate.Acquire(context.Background(), time.Minute); !errors.Is(err, ErrApproverStopping) {
		t.Fatalf("new acquisition after shutdown: %v", err)
	}
}

func TestTerminalErrorMapping(t *testing.T) {
	cases := map[error]string{
		ErrApproverStopping:      "approver_stopping",
		context.DeadlineExceeded: "approval_timeout",
		context.Canceled:         "request_cancelled",
	}
	for err, want := range cases {
		if got := terminalError(err); got != want {
			t.Fatalf("terminalError(%v) = %q, want %q", err, got, want)
		}
	}
}

func gateAcquired(g *approvalGate) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiters) > 0
}

func gateQueueEmpty(g *approvalGate) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiters) == 1
}

// occupyGate holds the single confirmation slot until the returned function is
// called, so tests can exercise requests that have to queue behind it.
func occupyGate(t *testing.T, g *approvalGate) func() {
	t.Helper()
	_, cancel, err := g.Acquire(context.Background(), time.Minute)
	if err != nil {
		t.Fatalf("could not occupy gate: %v", err)
	}
	return func() {
		cancel()
		g.Release()
	}
}

// gateIdle reports that no request is holding the slot or waiting in the queue.
func gateIdle(g *approvalGate) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiters) == 0
}
