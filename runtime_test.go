package gobatch

import (
	"context"
	"testing"

	"github.com/chararch/gobatch/status"
)

func TestJobRunRegistrySingleAdvancer(t *testing.T) {
	resetJobRuns()
	defer resetJobRuns()

	run1, ok := jobRuns.acquire(1001, 1, context.Background())
	if !ok || run1 == nil {
		t.Fatal("first acquire should succeed")
	}
	run1.bindExecution(1)

	// A second acquirer for the same instance must lose the lease while the
	// first run is active.
	active, ok := jobRuns.acquire(1001, 2, context.Background())
	if ok || active != run1 {
		t.Fatalf("concurrent acquire should return the active run and ok=false, got ok=%v active=%v", ok, active)
	}

	// Stop signaling reaches the active run.
	signaled := jobRuns.signalStop(1001)
	if signaled != run1 || !run1.stopRequested() {
		t.Fatal("signalStop should mark the active run stop-requested")
	}
	if ctxErr := run1.ctx.Err(); ctxErr == nil {
		t.Fatal("run context should be cancelled after stop signal")
	}

	// After release the slot is free again.
	jobRuns.release(run1)
	select {
	case <-run1.done:
	default:
		t.Fatal("run done channel should be closed after release")
	}
	run2, ok := jobRuns.acquire(1001, 3, context.Background())
	if !ok || run2 == nil || run2 == run1 {
		t.Fatal("acquire after release should succeed with a fresh run")
	}
	jobRuns.release(run2)
}

func TestStopObservedContextCancellation(t *testing.T) {
	resetJobRuns()
	defer resetJobRuns()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if !stopObserved(ctx, &JobExecution{JobExecutionId: 0}, nil) {
		t.Fatal("cancelled context should be observed as stop")
	}
	if stopObserved(context.Background(), &JobExecution{JobExecutionId: 0}, nil) {
		// JobExecutionId 0 skips the database fallback.
		t.Fatal("uncancelled context without a run or execution id should not be a stop")
	}
}

func TestStableStopErrorCodes(t *testing.T) {
	if !IsBatchErrorCode(ErrJobAlreadyRunning, ErrCodeJobRunning) {
		t.Fatal("sentinel ErrJobAlreadyRunning should carry ErrCodeJobRunning")
	}
	if !IsBatchErrorCode(ErrJobNotRunning, ErrCodeJobNotRunning) {
		t.Fatal("sentinel ErrJobNotRunning should carry ErrCodeJobNotRunning")
	}
	if !IsBatchErrorCode(ErrStopAlreadyRequested, ErrCodeStopInProgress) {
		t.Fatal("sentinel ErrStopAlreadyRequested should carry ErrCodeStopInProgress")
	}
	wrapped := NewBatchError(ErrCodeJobRunning, "wrapped conflict")
	if !IsBatchErrorCode(wrapped, ErrCodeJobRunning) {
		t.Fatal("NewBatchError should be recognized by code")
	}
	if IsBatchErrorCode(nil, ErrCodeJobRunning) {
		t.Fatal("nil error must not match")
	}
}

func TestStatusTerminalClassification(t *testing.T) {
	if !status.IsTerminal(status.STOPPED) || !status.IsTerminal(status.COMPLETED) || !status.IsTerminal(status.FAILED) {
		t.Fatal("STOPPED/COMPLETED/FAILED must be terminal")
	}
	if status.IsTerminal(status.STARTING) || status.IsTerminal(status.STARTED) || status.IsTerminal(status.STOPPING) || status.IsTerminal(status.UNKNOWN) {
		t.Fatal("STARTING/STARTED/STOPPING/UNKNOWN must not be terminal")
	}
	if !status.IsActive(status.STARTING) || !status.IsActive(status.STARTED) || !status.IsActive(status.STOPPING) {
		t.Fatal("STARTING/STARTED/STOPPING must be active")
	}
}
