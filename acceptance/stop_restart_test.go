package acceptance

import (
	"context"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chararch/gobatch"
	"github.com/chararch/gobatch/status"
)

// TestStopRestart exercises the primary acceptance path (A1/A5/A7): a running
// 20-chunk x 100-record job is stopped after a deterministic chunk boundary,
// reaches the STOPPED restartable terminal state with committed progress
// retained, releases reader/writer/transactions, and a repeated stop of the
// ended job returns a recognizable error without changing the terminal state.
func TestStopRestart(t *testing.T) {
	env := newEnv(t)
	name := uniqueName("stop-restart")
	reader := &sampleReader{total: sampleTotal}
	writer := &sampleWriter{db: env.db}
	gate := newTestGate(5)
	job := buildSampleJob(name, reader, writer, gate)
	registerJob(t, job)

	ctx := context.Background()
	execID, err := gobatch.StartAsync(ctx, name, "")
	if err != nil {
		t.Fatalf("StartAsync: %v", err)
	}
	gate.WaitReached(t)

	if err := gobatch.Stop(ctx, name); err != nil {
		t.Fatalf("first Stop should be accepted, got: %v", err)
	}
	waitJobStatus(t, env.db, execID, status.STOPPED)

	// Exactly the five committed chunks before the stop boundary are retained.
	total, distinct := countOutput(t, env.db)
	if total != 5*chunkSize || distinct != total {
		t.Fatalf("retained downstream rows total=%d distinct=%d, want %d/%d", total, distinct, 5*chunkSize, 5*chunkSize)
	}
	if s, commits := latestStep(t, env.db, jobInstanceID(t, env.db, execID), "sample-chunk"); s != status.STOPPED || commits != 5 {
		t.Fatalf("latest step status=%s commits=%d, want STOPPED/5", s, commits)
	}
	if got := atomic.LoadInt32(&reader.closeN); got != 1 {
		t.Fatalf("reader Close count=%d, want 1", got)
	}
	if got := atomic.LoadInt32(&writer.closeN); got != 1 {
		t.Fatalf("writer Close count=%d, want 1", got)
	}
	assertTxBalanced(t, env.tm)

	// A repeated stop after the terminal state is recognizable and must not
	// alter the terminal status.
	err = gobatch.Stop(ctx, name)
	if err == nil || !gobatch.IsBatchErrorCode(err, gobatch.ErrCodeJobNotRunning) {
		t.Fatalf("Stop on STOPPED job should return ErrCodeJobNotRunning, got: %v", err)
	}
	if got := jobStatus(t, env.db, execID); got != status.STOPPED {
		t.Fatalf("terminal job status changed to %s after duplicate stop", got)
	}
	if err := gobatch.Stop(ctx, execID); err == nil || !gobatch.IsBatchErrorCode(err, gobatch.ErrCodeJobNotRunning) {
		t.Fatalf("Stop by execution id on STOPPED job should return ErrCodeJobNotRunning, got: %v", err)
	}

	// Restart from the committed checkpoint and run to completion.
	start := time.Now()
	restartID, err := gobatch.Start(ctx, name, "")
	restartCost := time.Since(start)
	if err != nil {
		t.Fatalf("restart Start failed: %v", err)
	}
	t.Logf("stop->restart completion cost: %v (restart execution %d)", restartCost, restartID)
	if restartID <= execID {
		t.Fatalf("restart execution id %d should be newer than stopped %d", restartID, execID)
	}
	if got := jobStatus(t, env.db, restartID); got != status.COMPLETED {
		t.Fatalf("restarted job status=%s, want COMPLETED", got)
	}

	total, distinct = countOutput(t, env.db)
	if total != sampleTotal || distinct != sampleTotal {
		t.Fatalf("final downstream rows total=%d distinct=%d, want %d/%d (duplicate writes=%d)",
			total, distinct, sampleTotal, sampleTotal, total-distinct)
	}
	attempts := writer.attempts()
	if len(attempts) != sampleTotal {
		t.Fatalf("writer received %d items across stop+restart, want %d (a chunk was re-run)", len(attempts), sampleTotal)
	}
	if uniq := uniqueIDs(attempts); uniq != sampleTotal {
		t.Fatalf("writer attempt ids unique=%d, want %d; duplicate writes=%d", uniq, sampleTotal, len(attempts)-uniq)
	}
	if got := atomic.LoadInt32(&reader.openN); got != 2 || atomic.LoadInt32(&reader.closeN) != 2 {
		t.Fatalf("reader lifecycle open=%d close=%d, want 2/2", reader.openN, reader.closeN)
	}
	if got := atomic.LoadInt32(&writer.openN); got != 2 || atomic.LoadInt32(&writer.closeN) != 2 {
		t.Fatalf("writer lifecycle open=%d close=%d, want 2/2", writer.openN, writer.closeN)
	}
	assertTxBalanced(t, env.tm)
}

// TestRestartResume is the baseline/performance acceptance (A2/A6): repeated
// stop-after-N-chunks then restart cycles on the 20x100 sample. Every restart
// must skip/resume at the committed point with zero duplicate writes, and the
// P95 restart end-to-end cost must be <= 2s.
func TestRestartResume(t *testing.T) {
	const cycles = 7
	costs := make([]time.Duration, 0, cycles)
	for i := 0; i < cycles; i++ {
		env := newEnv(t)
		name := uniqueName("restart-resume")
		reader := &sampleReader{total: sampleTotal}
		writer := &sampleWriter{db: env.db}
		stopAfter := 1 + (i % 19) // vary the stop boundary across chunks 1..19
		gate := newTestGate(stopAfter)
		job := buildSampleJob(name, reader, writer, gate)
		registerJob(t, job)

		ctx := context.Background()
		execID, err := gobatch.StartAsync(ctx, name, "")
		if err != nil {
			t.Fatalf("cycle %d StartAsync: %v", i, err)
		}
		gate.WaitReached(t)
		if err := gobatch.Stop(ctx, name); err != nil {
			t.Fatalf("cycle %d Stop: %v", i, err)
		}
		waitJobStatus(t, env.db, execID, status.STOPPED)

		before, _ := countOutput(t, env.db)
		if before != int64(stopAfter*chunkSize) {
			t.Fatalf("cycle %d stop after chunk %d: retained rows=%d want %d", i, stopAfter, before, stopAfter*chunkSize)
		}

		start := time.Now()
		restartID, err := gobatch.Start(ctx, name, "")
		cost := time.Since(start)
		if err != nil {
			t.Fatalf("cycle %d restart: %v", i, err)
		}
		costs = append(costs, cost)
		if got := jobStatus(t, env.db, restartID); got != status.COMPLETED {
			t.Fatalf("cycle %d restart status=%s want COMPLETED", i, got)
		}
		total, distinct := countOutput(t, env.db)
		if total != sampleTotal || distinct != sampleTotal {
			t.Fatalf("cycle %d duplicate/missing rows total=%d distinct=%d", i, total, distinct)
		}
		attempts := writer.attempts()
		if len(attempts) != sampleTotal || uniqueIDs(attempts) != sampleTotal {
			t.Fatalf("cycle %d writer attempts=%d unique=%d, want %d unique", i, len(attempts), uniqueIDs(attempts), sampleTotal)
		}
		assertTxBalanced(t, env.tm)
	}
	p95 := percentileDuration(costs, 0.95)
	t.Logf("restart costs=%v P95=%v (limit 2s)", costs, p95)
	if p95 > 2*time.Second {
		t.Fatalf("restart P95 %v exceeds 2s budget", p95)
	}
	for i, c := range costs {
		if c > 2*time.Second {
			t.Fatalf("cycle %d restart cost %v exceeds 2s", i, c)
		}
	}
}

// TestConcurrentStopRestart is the concurrency acceptance (A3), run under
// -count=5 -race by the probe. A running job is parked in its first chunk;
// Stop and RestartAsync are released simultaneously. Exactly one execution
// holds the advancement lease: the Restart caller must receive the explicit
// "already advancing" result and must not create an execution row. After the
// stopped run converges, a final restart completes the sample with zero
// duplicate writes.
func TestConcurrentStopRestart(t *testing.T) {
	env := newEnv(t)
	name := uniqueName("concurrent-stop-restart")
	reader := &sampleReader{total: sampleTotal}
	writer := &sampleWriter{db: env.db}
	gate := newTestGate(1)
	job := buildSampleJob(name, reader, writer, gate)
	registerJob(t, job)

	ctx := context.Background()
	execID, err := gobatch.StartAsync(ctx, name, "")
	if err != nil {
		t.Fatalf("StartAsync: %v", err)
	}
	gate.WaitReached(t)
	instanceID := jobInstanceID(t, env.db, execID)

	barrier := make(chan struct{})
	var wg sync.WaitGroup
	var stopErr, restartErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-barrier
		stopErr = gobatch.Stop(ctx, name)
	}()
	go func() {
		defer wg.Done()
		<-barrier
		_, restartErr = gobatch.RestartAsync(ctx, name)
	}()
	close(barrier)

	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(waitTimeout):
		t.Fatal("concurrent Stop/Restart calls did not return in time")
	}

	if stopErr != nil {
		t.Fatalf("concurrent Stop should be accepted, got: %v", stopErr)
	}
	if restartErr == nil {
		t.Fatal("concurrent Restart should be rejected while the first execution is advancing, got nil error")
	}
	if !gobatch.IsBatchErrorCode(restartErr, gobatch.ErrCodeJobRunning) &&
		!gobatch.IsBatchErrorCode(restartErr, gobatch.ErrCodeConcurrency) {
		t.Fatalf("concurrent Restart error should be recognizable as already-running/concurrency, got: %v", restartErr)
	}
	t.Logf("concurrent restart rejection: %v", restartErr)

	// The losing restart must not have persisted a new job execution.
	if n := countJobExecutions(t, env.db, instanceID); n != 1 {
		t.Fatalf("job execution rows=%d after losing restart, want exactly 1", n)
	}

	// The stop signal cancels the gated chunk context; the parked chunk runs
	// to its commit boundary and the job converges to STOPPED.
	waitJobStatus(t, env.db, execID, status.STOPPED)
	if got := atomic.LoadInt32(&reader.closeN); got != 1 {
		t.Fatalf("reader close count=%d want 1", got)
	}
	if got := atomic.LoadInt32(&writer.closeN); got != 1 {
		t.Fatalf("writer close count=%d want 1", got)
	}
	assertTxBalanced(t, env.tm)

	// Only now may a restart acquire the lease and advance the instance.
	restartID, err := gobatch.Start(ctx, name, "")
	if err != nil {
		t.Fatalf("post-race restart failed: %v", err)
	}
	if got := jobStatus(t, env.db, restartID); got != status.COMPLETED {
		t.Fatalf("post-race restart status=%s want COMPLETED", got)
	}
	if n := countJobExecutions(t, env.db, instanceID); n != 2 {
		t.Fatalf("job execution rows=%d after final restart, want 2 (stopped + completed)", n)
	}
	total, distinct := countOutput(t, env.db)
	if total != sampleTotal || distinct != sampleTotal {
		t.Fatalf("concurrent scenario final rows total=%d distinct=%d, duplicates=%d", total, distinct, total-distinct)
	}
	attempts := writer.attempts()
	if len(attempts) != sampleTotal || uniqueIDs(attempts) != sampleTotal {
		t.Fatalf("concurrent scenario attempts=%d unique=%d", len(attempts), uniqueIDs(attempts))
	}
	assertTxBalanced(t, env.tm)
}

// TestStopDuplicateWhileStopping covers A5's duplicate-stop-during-convergence
// path with a gate that ignores cancellation, so the second Stop observes the
// persisted STOPPING state and receives ErrCodeStopInProgress without changing
// the state. A later stop of the STOPPED job returns ErrCodeJobNotRunning.
func TestStopDuplicateWhileStopping(t *testing.T) {
	env := newEnv(t)
	name := uniqueName("stop-duplicate")
	reader := &sampleReader{total: sampleTotal}
	writer := &sampleWriter{db: env.db}
	gate := newTestGate(1)
	gate.holdOnly = true
	job := buildSampleJob(name, reader, writer, gate)
	registerJob(t, job)

	ctx := context.Background()
	execID, err := gobatch.StartAsync(ctx, name, "")
	if err != nil {
		t.Fatalf("StartAsync: %v", err)
	}
	gate.WaitReached(t)

	if err := gobatch.Stop(ctx, name); err != nil {
		t.Fatalf("first Stop: %v", err)
	}
	if got := jobStatus(t, env.db, execID); got != status.STOPPING {
		t.Fatalf("status after first Stop=%s want STOPPING", got)
	}
	err = gobatch.Stop(ctx, name)
	if err == nil || !gobatch.IsBatchErrorCode(err, gobatch.ErrCodeStopInProgress) {
		t.Fatalf("duplicate Stop while STOPPING should return ErrCodeStopInProgress, got: %v", err)
	}
	if got := jobStatus(t, env.db, execID); got != status.STOPPING {
		t.Fatalf("duplicate Stop changed status to %s", got)
	}

	gate.Release()
	waitJobStatus(t, env.db, execID, status.STOPPED)
	err = gobatch.Stop(ctx, name)
	if err == nil || !gobatch.IsBatchErrorCode(err, gobatch.ErrCodeJobNotRunning) {
		t.Fatalf("Stop after STOPPED should return ErrCodeJobNotRunning, got: %v", err)
	}
}

// TestStepSaveFailureKeepsStepUncompleted covers A4: a database trigger makes
// the third chunk's execution-record UPDATE fail. The chunk rolls back, the
// step is persisted FAILED (never COMPLETED), only the first two chunks' data
// survive, and a later restart resumes from the last durable checkpoint and
// finishes with zero duplicate rows.
func TestStepSaveFailureKeepsStepUncompleted(t *testing.T) {
	env := newEnv(t)
	name := uniqueName("save-failure")
	reader := &sampleReader{total: sampleTotal}
	writer := &sampleWriter{db: env.db}
	job := buildSampleJob(name, reader, writer, nil)
	registerJob(t, job)

	if _, err := env.db.Exec(`CREATE TRIGGER fail_step_checkpoint_3
		BEFORE UPDATE ON BATCH_STEP_EXECUTION
		WHEN NEW.COMMIT_COUNT = 3
		BEGIN
			SELECT RAISE(ABORT, 'injected execution-record persistence failure at chunk 3');
		END`); err != nil {
		t.Fatalf("create fault trigger: %v", err)
	}

	ctx := context.Background()
	execID, err := gobatch.StartAsync(ctx, name, "")
	if err != nil {
		t.Fatalf("StartAsync: %v", err)
	}
	waitJobStatus(t, env.db, execID, status.FAILED)

	instanceID := jobInstanceID(t, env.db, execID)
	stepStatus, commits := latestStep(t, env.db, instanceID, "sample-chunk")
	if stepStatus == status.COMPLETED {
		t.Fatal("step was marked COMPLETED despite execution-record save failure")
	}
	if stepStatus != status.FAILED {
		t.Fatalf("step status after save failure=%s want FAILED", stepStatus)
	}
	if commits != 2 {
		t.Fatalf("durable commit count=%d want 2 (failed chunk rolled back and checkpoint restored)", commits)
	}
	total, _ := countOutput(t, env.db)
	if total != 2*chunkSize {
		t.Fatalf("output rows after failed checkpoint=%d want %d", total, 2*chunkSize)
	}
	assertTxBalanced(t, env.tm)

	if _, err := env.db.Exec(`DROP TRIGGER fail_step_checkpoint_3`); err != nil {
		t.Fatalf("drop fault trigger: %v", err)
	}

	restartID, err := gobatch.Start(ctx, name, "")
	if err != nil {
		t.Fatalf("restart after save failure: %v", err)
	}
	if got := jobStatus(t, env.db, restartID); got != status.COMPLETED {
		t.Fatalf("restart status=%s want COMPLETED", got)
	}
	total, distinct := countOutput(t, env.db)
	if total != sampleTotal || distinct != sampleTotal {
		t.Fatalf("after recovery rows total=%d distinct=%d duplicates=%d", total, distinct, total-distinct)
	}
	attempts := writer.attempts()
	if uniqueIDs(attempts) != sampleTotal {
		t.Fatalf("writer unique attempt ids=%d want %d", uniqueIDs(attempts), sampleTotal)
	}
}

// TestStopCommitInterleaveNoDuplicates covers A8 across several stop boundaries
// (including a late stop with one chunk left): stop and chunk commit race at
// every boundary, and restart must always converge to exactly the sample data.
func TestStopCommitInterleaveNoDuplicates(t *testing.T) {
	boundaries := []int{1, 2, 3, 7, 13, 19}
	for _, stopAfter := range boundaries {
		t.Run("boundary", func(t *testing.T) {
			env := newEnv(t)
			name := uniqueName("interleave")
			reader := &sampleReader{total: sampleTotal}
			writer := &sampleWriter{db: env.db}
			gate := newTestGate(stopAfter)
			job := buildSampleJob(name, reader, writer, gate)
			registerJob(t, job)

			ctx := context.Background()
			execID, err := gobatch.StartAsync(ctx, name, "")
			if err != nil {
				t.Fatalf("StartAsync: %v", err)
			}
			gate.WaitReached(t)
			if err := gobatch.Stop(ctx, name); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			waitJobStatus(t, env.db, execID, status.STOPPED)

			restartID, err := gobatch.Start(ctx, name, "")
			if err != nil {
				t.Fatalf("restart at boundary %d: %v", stopAfter, err)
			}
			if got := jobStatus(t, env.db, restartID); got != status.COMPLETED {
				t.Fatalf("restart at boundary %d status=%s", stopAfter, got)
			}
			total, distinct := countOutput(t, env.db)
			if total != sampleTotal || distinct != sampleTotal {
				t.Fatalf("boundary %d: rows total=%d distinct=%d duplicates=%d", stopAfter, total, distinct, total-distinct)
			}
			attempts := writer.attempts()
			if len(attempts) != sampleTotal || uniqueIDs(attempts) != sampleTotal {
				t.Fatalf("boundary %d: attempts=%d unique=%d", stopAfter, len(attempts), uniqueIDs(attempts))
			}
			assertTxBalanced(t, env.tm)
		})
	}
}

func percentileDuration(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
