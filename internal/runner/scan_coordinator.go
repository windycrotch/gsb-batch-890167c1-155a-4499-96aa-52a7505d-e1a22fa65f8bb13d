package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// maxConcurrentScanners bounds how many scanner subprocesses one run owns at
// once. The cancellation budget is sized for this fan-out: every slot must be
// able to unwind without waiting on an unbounded queue.
const maxConcurrentScanners = 8

// scanCoordinator owns the shared Artifact while scanners run concurrently.
// Every mutation of the artifact or of its on-disk checkpoint goes through the
// coordinator lock, so a finishing scanner and an arriving cancellation can
// never interleave a half-written state. The terminal artifact is therefore
// always one coherent snapshot: completed stages keep their exact evidence,
// interrupted stages converge to "canceled", and stages that never claimed a
// slot stay "not_started".
type scanCoordinator struct {
	mu             sync.Mutex
	artifact       *Artifact
	checkpointOpts Options
	ctx            context.Context
	progress       *runProgress
	now            func() time.Time

	slots      chan struct{}
	completion sync.WaitGroup

	// cancelOnce makes repeated cancellation idempotent: the first observation
	// flips terminal states; later calls change nothing.
	cancelOnce sync.Once
	canceled   bool

	// stageError holds the first non-cancellation operational error observed
	// by a scanner goroutine, so Run can return it verbatim after joining.
	stageError error

	// consumesTarget reports which scanners inspect the target directly. A
	// scanner fed an imported result file never consumes the target, so the
	// output-alias safety rules must keep protecting that submitted source.
	consumesTarget map[string]bool
}

func newScanCoordinator(artifact *Artifact, checkpointOpts Options, ctx context.Context, progress *runProgress, now func() time.Time) *scanCoordinator {
	return &scanCoordinator{
		artifact:       artifact,
		checkpointOpts: checkpointOpts,
		ctx:            ctx,
		progress:       progress,
		now:            now,
		slots:          make(chan struct{}, maxConcurrentScanners),
		consumesTarget: map[string]bool{},
	}
}

// claim moves one scanner from not_started to running under the lock and
// persists the checkpoint atomically. It returns false when the run is already
// canceled or the checkpoint cannot be written; either way the scanner must not
// start any work.
func (coordinator *scanCoordinator) claim(scanner, startedAt string) bool {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	if coordinator.canceled || coordinator.ctx.Err() != nil {
		coordinator.markCanceledLocked()
		return false
	}
	coordinator.artifact.Scanners[scanner] = ScannerResult{Status: "running", StartedAt: startedAt}
	if err := checkpointArtifact(coordinator.checkpointOpts, coordinator.artifact, coordinator.ctx); err != nil {
		// A checkpoint that cannot be written is an operational error, not a
		// cancellation: restore the unstarted state so no stage lies about work.
		coordinator.artifact.Scanners[scanner] = ScannerResult{Status: "not_started"}
		coordinator.recordFailureLocked(err)
		return false
	}
	return true
}

// record stores a finished scanner. A scanner that completed before
// cancellation arrived keeps its exact result even when the caller context is
// already done; that race is decided by claim/finish ordering under the lock.
func (coordinator *scanCoordinator) record(scanner string, result ScannerResult) {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	coordinator.artifact.Scanners[scanner] = result
	if result.Status == "completed" && coordinator.consumesTarget[scanner] {
		coordinator.artifact.targetConsumed = true
	}
}

// recordFailure stores an operational error (for example a checkpoint write
// failure) on the artifact without mutating any stage state.
func (coordinator *scanCoordinator) recordFailure(err error) {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	coordinator.recordFailureLocked(err)
}

func (coordinator *scanCoordinator) recordFailureLocked(err error) {
	if coordinator.stageError == nil {
		coordinator.stageError = err
	}
	if coordinator.artifact.Error != "" {
		coordinator.artifact.Error = coordinator.artifact.Error + "\n" + err.Error()
	} else {
		coordinator.artifact.Error = err.Error()
	}
}

// observeCancel converges every unfinished stage to an explicit terminal state
// exactly once, regardless of how many goroutines observe the cancellation.
// Stages still running become "canceled"; stages that never started stay
// "not_started"; completed evidence is never touched.
func (coordinator *scanCoordinator) observeCancel() {
	coordinator.cancelOnce.Do(func() {
		coordinator.mu.Lock()
		defer coordinator.mu.Unlock()
		coordinator.markCanceledLocked()
	})
}

func (coordinator *scanCoordinator) markCanceledLocked() {
	coordinator.canceled = true
	interrupted := "canceled"
	if errors.Is(coordinator.ctx.Err(), context.DeadlineExceeded) {
		interrupted = "deadline_exceeded"
	}
	for scanner, result := range coordinator.artifact.Scanners {
		if result.Status == "running" {
			result.Status = interrupted
			result.CompletedAt = coordinator.now().UTC().Format(time.RFC3339Nano)
			if result.Error == "" {
				result.Error = "scanner interrupted before completion"
			}
			coordinator.artifact.Scanners[scanner] = result
		}
	}
	if coordinator.artifact.Judge != nil && coordinator.artifact.Judge.Status == "running" {
		coordinator.artifact.Judge.Status = interrupted
		if coordinator.artifact.Judge.Error == "" {
			coordinator.artifact.Judge.Error = "judge interrupted before completion"
		}
	}
	if coordinator.artifact.Overview != nil && coordinator.artifact.Overview.Status == "running" {
		coordinator.artifact.Overview.Status = interrupted
		if coordinator.artifact.Overview.Error == "" {
			coordinator.artifact.Overview.Error = "overview interrupted before completion"
		}
	}
}

// wait blocks until every launched scanner goroutine has finished its cleanup.
// It is the synchronization point that guarantees no subprocess is still
// owned when the terminal artifact is written.
func (coordinator *scanCoordinator) wait() {
	coordinator.completion.Wait()
}

// launch schedules one scanner with the shared concurrency budget. A scanner
// that never reaches a claim because cancellation arrived stays not_started and
// starts no subprocess at all.
func (coordinator *scanCoordinator) launch(
	scanner string,
	run func(ctx context.Context) (ScannerResult, error),
	scannerTimerStarted time.Time,
) {
	coordinator.completion.Add(1)
	go func() {
		defer coordinator.completion.Done()
		startedAt := coordinator.now().UTC().Format(time.RFC3339Nano)
		// A panicking scanner must not strand the WaitGroup and deadlock the
		// run: convert it into an ordinary failed stage so finalization still
		// writes a terminal artifact.
		defer func() {
			if recovered := recover(); recovered != nil {
				err := fmt.Errorf("scanner %s panicked: %v", scanner, recovered)
				coordinator.recordFailure(err)
				coordinator.record(scanner, ScannerResult{
					Status:      "failed",
					StartedAt:   startedAt,
					CompletedAt: coordinator.now().UTC().Format(time.RFC3339Nano),
					Error:       err.Error(),
				})
			}
		}()
		select {
		case coordinator.slots <- struct{}{}:
			defer func() { <-coordinator.slots }()
		case <-coordinator.ctx.Done():
			coordinator.observeCancel()
			return
		}
		// The claim is the single start gate: under the lock it re-checks the
		// context and writes the running checkpoint atomically. If cancellation
		// landed while this goroutine waited for a slot, the stage never starts
		// and stays not_started rather than failing on half-attempted work.
		if !coordinator.claim(scanner, startedAt) {
			return
		}
		coordinator.progress.startPhase(scannerProgressPhase(scanner))
		result, err := run(coordinator.ctx)
		// A context that ended while the scanner was touching its inputs is an
		// interruption even when the underlying call surfaced an I/O error
		// first: the stage was claimed and running, so it converges to the
		// interrupted state rather than a misleading operational failure.
		if err != nil && coordinator.ctx.Err() != nil {
			err = coordinator.ctx.Err()
		}
		coordinator.progress.endPhase(err != nil || result.Status == "failed")
		result.StartedAt = startedAt
		result.DurationMs = time.Since(scannerTimerStarted).Milliseconds()
		// Classify under the lock with a fresh context observation. A scanner
		// whose own input failed microseconds before the deadline fired must
		// still converge to the interrupted state: the run as a whole is
		// canceled and the stage never produced usable evidence.
		interrupted := coordinator.classifyInterruption(err)
		if err != nil {
			if interrupted {
				coordinator.observeCancel()
				if errors.Is(coordinator.ctx.Err(), context.DeadlineExceeded) {
					result.Status = "deadline_exceeded"
				} else {
					result.Status = "canceled"
				}
				result.CompletedAt = coordinator.now().UTC().Format(time.RFC3339Nano)
				if result.Error == "" {
					result.Error = err.Error()
				}
			} else {
				result.Status = "failed"
				result.CompletedAt = coordinator.now().UTC().Format(time.RFC3339Nano)
				if result.Error == "" {
					result.Error = err.Error()
				}
				coordinator.recordFailure(err)
			}
		}
		coordinator.record(scanner, result)
	}()
}

// classifyInterruption reports whether an in-flight scanner error belongs to a
// run that is ending. It re-reads the context while holding the coordinator
// lock so the observation cannot race the cancellation itself.
func (coordinator *scanCoordinator) classifyInterruption(err error) bool {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return coordinator.canceled || coordinator.ctx.Err() != nil
}

// firstStageError returns the first non-cancellation operational error seen by
// a scanner, or nil when all scanners returned cleanly.
func (coordinator *scanCoordinator) firstStageError() error {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	return coordinator.stageError
}
