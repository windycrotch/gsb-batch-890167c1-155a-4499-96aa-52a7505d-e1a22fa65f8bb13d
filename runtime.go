package gobatch

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chararch/gobatch/status"
)

// jobRun is the in-process advancement lease of one job instance execution.
//
// A job instance may have at most one active jobRun at any moment. The run
// carries a cancellable context that Stop triggers in addition to persisting
// the STOPPING status, so cooperative chunk loops observe the request without
// waiting for the next database poll.
type jobRun struct {
	jobInstanceId  int64
	jobExecutionId int64

	parentCtx context.Context
	ctx       context.Context
	cancel    context.CancelFunc

	// stopFlag is set as soon as a stop request is accepted.
	stopFlag int32

	// done is closed when the runner goroutine has fully returned, after the
	// terminal job/step records have been persisted and resources closed.
	done chan struct{}

	releaseOnce sync.Once
}

func newJobRun(jobInstanceId, jobExecutionId int64, parent context.Context) *jobRun {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	return &jobRun{
		jobInstanceId:  jobInstanceId,
		jobExecutionId: jobExecutionId,
		parentCtx:      parent,
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
	}
}

// bindExecution records the database execution id assigned after insert.
func (r *jobRun) bindExecution(jobExecutionId int64) {
	r.jobExecutionId = jobExecutionId
}

// requestStop marks the run as stopping and cancels its context. It is safe
// to call multiple times.
func (r *jobRun) requestStop() {
	atomic.StoreInt32(&r.stopFlag, 1)
	if r.cancel != nil {
		r.cancel()
	}
}

func (r *jobRun) stopRequested() bool {
	return atomic.LoadInt32(&r.stopFlag) != 0
}

func (r *jobRun) finish() {
	r.releaseOnce.Do(func() {
		close(r.done)
	})
}

// jobRunRegistry keeps the single-advancer lease per job instance inside this
// process. Database status checks remain the cross-process / crash-recovery
// gate; this registry is the deterministic gate for concurrent Start/Stop/
// Restart callers in the same process.
type jobRunRegistry struct {
	mu   sync.Mutex
	runs map[int64]*jobRun
}

func newJobRunRegistry() *jobRunRegistry {
	return &jobRunRegistry{runs: make(map[int64]*jobRun)}
}

// acquire registers a new run for jobInstanceId. It returns the run and true
// when the caller owns the advancement lease. If an active (not finished)
// run already exists, the active run is returned together with false.
func (reg *jobRunRegistry) acquire(jobInstanceId, jobExecutionId int64, parent context.Context) (*jobRun, bool) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if active, ok := reg.runs[jobInstanceId]; ok {
		select {
		case <-active.done:
			// The previous runner has finished but its entry has not been
			// removed yet; treat the slot as free and replace it.
			delete(reg.runs, jobInstanceId)
		default:
			return active, false
		}
	}
	run := newJobRun(jobInstanceId, jobExecutionId, parent)
	reg.runs[jobInstanceId] = run
	return run, true
}

func (reg *jobRunRegistry) getByInstance(jobInstanceId int64) *jobRun {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	return reg.runs[jobInstanceId]
}

// release removes the lease and marks the run finished. It is called by the
// runner goroutine when job.Start returns.
func (reg *jobRunRegistry) release(run *jobRun) {
	if run == nil {
		return
	}
	reg.mu.Lock()
	if current, ok := reg.runs[run.jobInstanceId]; ok && current == run {
		delete(reg.runs, run.jobInstanceId)
	}
	reg.mu.Unlock()
	run.finish()
}

// signalStop delivers a stop request to the active run of an instance. It
// returns the active run (nil when no in-process run exists).
func (reg *jobRunRegistry) signalStop(jobInstanceId int64) *jobRun {
	run := reg.getByInstance(jobInstanceId)
	if run != nil {
		run.requestStop()
	}
	return run
}

// waitDone blocks until the run finishes or the timeout elapses.
func (reg *jobRunRegistry) waitDone(jobInstanceId int64, timeout time.Duration) bool {
	run := reg.getByInstance(jobInstanceId)
	if run == nil {
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-run.done:
		return true
	case <-timer.C:
		return false
	}
}

// activeRunForExecution resolves the run owning a job execution id by scanning
// the registry. Job execution ids are unique per run.
func (reg *jobRunRegistry) activeRunForExecution(jobExecutionId int64) *jobRun {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	for _, run := range reg.runs {
		if run.jobExecutionId == jobExecutionId {
			return run
		}
	}
	return nil
}

// acquireForStart acquires the advancement lease for a start/restart. If an
// active run exists but its execution row is already terminal (the runner is
// in its final release window), it waits briefly for the lease to be released
// and retries once. A genuinely active runner causes an immediate conflict so
// concurrent Stop/Restart callers get the explicit "already advancing" result.
func (reg *jobRunRegistry) acquireForStart(jobInstanceId int64, parent context.Context) (*jobRun, bool) {
	run, ok := reg.acquire(jobInstanceId, 0, parent)
	if ok {
		return run, true
	}
	if run != nil && run.jobExecutionId != 0 {
		if execution, err := findJobExecution(run.jobExecutionId); err == nil && execution != nil && status.IsTerminal(execution.JobStatus) {
			if reg.waitDone(jobInstanceId, 500*time.Millisecond) {
				if retry, ok2 := reg.acquire(jobInstanceId, 0, parent); ok2 {
					return retry, true
				}
			}
		}
	}
	return run, false
}

// jobRuns is the process-wide lease registry used by the operator and steps.
var jobRuns = newJobRunRegistry()

// resetJobRuns is intended for tests that need a clean coordination registry.
func resetJobRuns() {
	jobRuns.mu.Lock()
	jobRuns.runs = make(map[int64]*jobRun)
	jobRuns.mu.Unlock()
}

// stopObserved reports whether a chunk loop should stop at a chunk boundary.
// It combines the in-process cancellation signal (fast path) with the durable
// STOPPING status in the database (fallback for runners started in another
// process or whose handle is not registered).
func stopObserved(ctx context.Context, execution *JobExecution, run *jobRun) bool {
	if run != nil && run.stopRequested() {
		return true
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return true
		default:
		}
	}
	if execution != nil && execution.JobExecutionId != 0 {
		if stopping, err := jobStopRequested(execution.JobExecutionId); err == nil && stopping {
			return true
		}
	}
	return false
}

// waitForJobExecutionStatus polls the latest persisted status of a job
// execution until it matches one of targets or the timeout elapses. It is a
// public, test/caller-friendly convergence helper.
func WaitForJobExecutionStatus(ctx context.Context, jobExecutionId int64, timeout time.Duration, targets ...status.BatchStatus) (*JobExecution, error) {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		execution, err := findJobExecution(jobExecutionId)
		if err != nil {
			return nil, err
		}
		if execution != nil {
			for _, target := range targets {
				if execution.JobStatus == target {
					return execution, nil
				}
			}
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			if execution != nil {
				return execution, NewBatchError(ErrCodeGeneral, "timed out waiting for job execution:%v status in %v, last status:%v", jobExecutionId, timeout, execution.JobStatus)
			}
			return nil, NewBatchError(ErrCodeGeneral, "timed out waiting for job execution:%v", jobExecutionId)
		}
		select {
		case <-ctx.Done():
			return execution, NewBatchError(ErrCodeGeneral, "context cancelled while waiting for job execution:%v: %v", jobExecutionId, ctx.Err())
		case <-ticker.C:
		}
	}
}
