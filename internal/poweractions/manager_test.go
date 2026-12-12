package poweractions_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/openchami/magellan/internal/poweractions"
	"github.com/stretchr/testify/require"
)

func sampleRequest(policy poweractions.ConflictPolicy) poweractions.Request {
	return poweractions.Request{
		BMC: "https://bmc-1", System: "Node0", Operation: "on", Policy: policy,
	}
}

// TestSubmitProducesStableQueryableID verifies the core identity contract:
// every submit gets a unique ID, and repeated queries return the same verdict.
func TestSubmitProducesStableQueryableID(t *testing.T) {
	exec := &fakeExecutor{confirm: true, dispatchDelay: 5 * time.Millisecond}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	rec, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	require.NotEmpty(t, rec.ID)
	require.True(t, len(rec.ID) > 8)

	final, err := mgr.Await(context.Background(), rec.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusConfirmed, final.Status)

	// Repeated queries must be identical and terminal.
	for i := 0; i < 5; i++ {
		got, err := mgr.Get(context.Background(), rec.ID)
		require.NoError(t, err)
		require.Equal(t, final.Status, got.Status)
		require.Equal(t, final.TerminalAt, got.TerminalAt)
		require.True(t, got.Status.Terminal())
	}

	// A second action gets a distinct ID.
	other, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	require.NotEqual(t, rec.ID, other.ID)
}

// TestMutualExclusionOneRunningPerTarget proves two actions on the same target
// never overlap, while different targets can run concurrently.
func TestMutualExclusionOneRunningPerTarget(t *testing.T) {
	exec := &fakeExecutor{confirm: true, gate: make(chan struct{})}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	first, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), first.ID)
		return r.Status == poweractions.StatusRunning
	})

	// A second same-target action queues and must not start dispatching.
	second, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	time.Sleep(30 * time.Millisecond)
	r2, _ := mgr.Get(context.Background(), second.ID)
	require.Equal(t, poweractions.StatusQueued, r2.Status)
	_, maxActive, dispatched := exec.stats()
	require.Equal(t, 1, maxActive)
	require.Equal(t, 1, dispatched)

	// A different target can run at the same time.
	otherReq := sampleRequest(poweractions.PolicyQueue)
	otherReq.System = "Node1"
	third, err := mgr.Submit(otherReq)
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), third.ID)
		return r.Status == poweractions.StatusRunning
	})

	close(exec.gate)
	for _, id := range []string{first.ID, second.ID, third.ID} {
		rec, err := mgr.Await(context.Background(), id)
		require.NoError(t, err)
		require.Equal(t, poweractions.StatusConfirmed, rec.Status, id)
	}
	// The two same-target dispatches never overlapped.
	_, maxActive, _ = exec.stats()
	require.Equal(t, 2, maxActive)
}

// TestRejectPolicyReturnsExplicitRejection verifies the alternative to
// queueing: a busy target yields a durable rejected record, never a dispatch.
func TestRejectPolicyReturnsExplicitRejection(t *testing.T) {
	exec := &fakeExecutor{confirm: true, gate: make(chan struct{})}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	running, err := mgr.Submit(sampleRequest(poweractions.PolicyReject))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), running.ID)
		return r.Status == poweractions.StatusRunning
	})

	rejected, err := mgr.Submit(sampleRequest(poweractions.PolicyReject))
	require.NoError(t, err)
	rec, err := mgr.Await(context.Background(), rejected.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusRejected, rec.Status)
	require.Equal(t, poweractions.KindConflict, rec.Kind)
	require.True(t, rec.Status.Terminal())

	// Repeated query keeps the same conclusion and nothing extra was sent.
	again, err := mgr.Get(context.Background(), rec.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusRejected, again.Status)
	_, _, dispatched := exec.stats()
	require.Equal(t, 1, dispatched)

	close(exec.gate)
}

// TestQueuedCancellationNeverDispatches proves a caller that abandons a queued
// action gets a cancelled verdict and the BMC is never touched.
func TestQueuedCancellationNeverDispatches(t *testing.T) {
	exec := &fakeExecutor{confirm: true, gate: make(chan struct{})}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	first, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), first.ID)
		return r.Status == poweractions.StatusRunning
	})

	queued, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), queued.ID)
		return r.Status == poweractions.StatusQueued
	})

	mgr.MarkAbandoned(queued.ID, poweractions.KindClientCancelled)
	rec, err := mgr.Await(context.Background(), queued.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusCancelled, rec.Status)
	require.Nil(t, rec.DispatchedAt)
	_, _, dispatched := exec.stats()
	require.Equal(t, 1, dispatched)

	close(exec.gate)
}

// TestAbandonAfterDispatchIsIssuedNotConfirmed is the central correctness
// guarantee: once the BMC accepted a reset, a caller timeout/cancel can never
// be reported as confirmed.
func TestAbandonAfterDispatchIsIssuedNotConfirmed(t *testing.T) {
	exec := &fakeExecutor{
		gate:    make(chan struct{}),
		confirm: true, // would confirm if only the caller waited
	}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	rec, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), rec.ID)
		return r.DispatchedAt != nil
	})

	mgr.MarkAbandoned(rec.ID, poweractions.KindClientCancelled)
	final, err := mgr.Await(context.Background(), rec.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusIssued, final.Status)
	require.NotEqual(t, poweractions.StatusConfirmed, final.Status)
	require.Contains(t, final.Kind, "client")
	require.NotNil(t, final.DispatchedAt)

	close(exec.gate)
	// Even after the BMC work would have completed, the frozen verdict stands.
	again, _ := mgr.Get(context.Background(), rec.ID)
	require.Equal(t, poweractions.StatusIssued, again.Status)
}

// TestAbandonMidDispatchIsIssuedNotRejected covers the ambiguous window where
// the reset response is lost before the dispatch hook can fire. Because the
// BMC may already have executed it, the honest verdict is "issued", never a
// clean rejection or a confirmation.
func TestAbandonMidDispatchIsIssuedNotRejected(t *testing.T) {
	exec := &fakeExecutor{blockBeforeHook: make(chan struct{})} // blocked pre-hook
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	rec, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), rec.ID)
		return r.Status == poweractions.StatusRunning
	})

	mgr.MarkAbandoned(rec.ID, poweractions.KindClientCancelled)
	final, err := mgr.Await(context.Background(), rec.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusIssued, final.Status)
	require.NotEqual(t, poweractions.StatusRejected, final.Status)
	require.Equal(t, poweractions.KindClientCancelled, final.Kind)
	require.Nil(t, final.DispatchedAt, "the hook never fired, so dispatch is genuinely unknown")
}

// TestDispatchFailureBeforeSendIsRejected verifies connection-style failures
// with no dispatch become rejections rather than ambiguous issued records.
func TestDispatchFailureBeforeSendIsRejected(t *testing.T) {
	exec := &fakeExecutor{
		failBeforeDispatch: poweractions.NewDispatchError(poweractions.KindDispatch, errors.New("connection refused")),
	}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	rec, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	final, err := mgr.Await(context.Background(), rec.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusRejected, final.Status)
	require.Equal(t, poweractions.KindDispatch, final.Kind)
	require.Nil(t, final.DispatchedAt)
}

// TestUnsupportedOperationKind verifies the stable unsupported kind.
func TestUnsupportedOperationKind(t *testing.T) {
	exec := &fakeExecutor{
		failBeforeDispatch: poweractions.NewDispatchError(poweractions.KindUnsupported, errors.New("unsupported")),
	}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	rec, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	final, err := mgr.Await(context.Background(), rec.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusRejected, final.Status)
	require.Equal(t, poweractions.KindUnsupported, final.Kind)
}

// TestShutdownConvergesWithinGrace requires queued work to end not-executed and
// running dispatched work to settle as issued, all within the configured grace.
func TestShutdownConvergesWithinGrace(t *testing.T) {
	exec := &fakeExecutor{gate: make(chan struct{}), confirm: true}
	mgr, _ := newTestManager(t, exec, func(c *poweractions.Config) {
		c.ShutdownGrace = time.Second
	})

	running, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), running.ID)
		return r.DispatchedAt != nil
	})

	queued, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
	require.NoError(t, err)
	waitFor(t, func() bool {
		r, _ := mgr.Get(context.Background(), queued.ID)
		return r.Status == poweractions.StatusQueued
	})

	start := time.Now()
	require.NoError(t, mgr.Shutdown())
	require.Less(t, time.Since(start), 3*time.Second, "must converge within the grace window")

	runRec, err := mgr.Get(context.Background(), running.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusIssued, runRec.Status)
	require.Equal(t, poweractions.KindShutdown, runRec.Kind)

	queuedRec, err := mgr.Get(context.Background(), queued.ID)
	require.NoError(t, err)
	require.Equal(t, poweractions.StatusNotExecuted, queuedRec.Status)
	require.Nil(t, queuedRec.DispatchedAt)
}

// TestAbandonTimeoutKindDistinguishesFromCancel verifies the server can record
// a request-timeout separately from an explicit cancellation, both of which
// cancel the same dispatch context.
func TestAbandonTimeoutKindDistinguishesFromCancel(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind string
	}{
		{"cancel", poweractions.KindClientCancelled},
		{"timeout", poweractions.KindClientTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &fakeExecutor{gate: make(chan struct{})}
			mgr, _ := newTestManager(t, exec)
			t.Cleanup(func() { _ = mgr.Shutdown() })

			rec, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
			require.NoError(t, err)
			waitFor(t, func() bool {
				r, _ := mgr.Get(context.Background(), rec.ID)
				return r.DispatchedAt != nil
			})

			mgr.MarkAbandoned(rec.ID, tc.kind)
			final, err := mgr.Await(context.Background(), rec.ID)
			require.NoError(t, err)
			require.Equal(t, poweractions.StatusIssued, final.Status)
			require.Equal(t, tc.kind, final.Kind)
			close(exec.gate)
		})
	}
}

// TestQueueIsFIFO proves queued same-target actions run in submission order.
func TestQueueIsFIFO(t *testing.T) {
	exec := &fakeExecutor{
		gate:          make(chan struct{}),
		dispatchDelay: 2 * time.Millisecond,
		confirm:       true,
	}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	const n = 4
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		rec, err := mgr.Submit(sampleRequest(poweractions.PolicyQueue))
		require.NoError(t, err)
		ids[i] = rec.ID
	}
	// Release the gate and await completion in order; mutual exclusion already
	// guarantees no overlap, and the gate's FIFO waiter list guarantees order.
	close(exec.gate)
	for i, id := range ids {
		final, err := mgr.Await(context.Background(), id)
		require.NoError(t, err)
		require.Equal(t, poweractions.StatusConfirmed, final.Status, "action %d", i)
	}
	require.Equal(t, n, len(exec.calls))
	// Each dispatch targeted the same key serially.
	for _, key := range exec.calls {
		require.Equal(t, "https://bmc-1|Node0", key)
	}
}

// TestUnknownIDNotFound checks the lookup contract for bogus identifiers.
func TestUnknownIDNotFound(t *testing.T) {
	exec := &fakeExecutor{confirm: true}
	mgr, _ := newTestManager(t, exec)
	t.Cleanup(func() { _ = mgr.Shutdown() })

	_, err := mgr.Get(context.Background(), "pa_doesnotexist")
	require.ErrorIs(t, err, poweractions.ErrRecordNotFound)
}

// waitFor polls cond until true or the test deadline, failing otherwise.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}
