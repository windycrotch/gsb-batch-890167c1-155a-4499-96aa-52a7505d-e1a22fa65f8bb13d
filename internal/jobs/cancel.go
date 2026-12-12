package jobs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// CancelIdempotencyWindow is how long repeated cancel requests for a job that
// has just been cancelled are answered with the same successful result instead
// of a "not cancellable" error. Each cancel accepted within the window is a
// duplicate: it changes nothing and does not publish another cancel command
// to the sprout.
const CancelIdempotencyWindow = 5 * time.Minute

// ErrCancelDispatch wraps failures to deliver a cancel command to the sprout.
var ErrCancelDispatch = errors.New("failed to dispatch cancel command")

// cancelDispatcher delivers a cancel request for jid to the named sprout.
// It is installed by the API layer (natsapi) to avoid an import cycle; when
// unset, cancel requests fail with ErrCancelDispatch.
var (
	dispatcherMu     sync.RWMutex
	cancelDispatcher func(sproutID, jid string) error
)

// RegisterCancelDispatcher installs the function used to send cancel commands
// to sprouts. Passing nil restores the default (dispatch always fails). It is
// safe to call concurrently with CancelJob.
func RegisterCancelDispatcher(fn func(sproutID, jid string) error) {
	dispatcherMu.Lock()
	cancelDispatcher = fn
	dispatcherMu.Unlock()
}

func currentDispatcher() func(sproutID, jid string) error {
	dispatcherMu.RLock()
	defer dispatcherMu.RUnlock()
	return cancelDispatcher
}

// cancelState builds a frozen state snapshot for a job from its current
// summary. Counters are captured here and never recomputed afterwards.
func cancelState(status JobStatus, summary *JobSummary) *jobState {
	st := &jobState{
		Status:    status,
		Succeeded: summary.Succeeded,
		Failed:    summary.Failed,
		Skipped:   summary.Skipped,
		Cancelled: summary.Cancelled,
		Total:     summary.Total,
		Duration:  summary.Duration,
	}
	if st.Total < st.Succeeded+st.Failed+st.Skipped+st.Cancelled {
		st.Total = st.Succeeded + st.Failed + st.Skipped + st.Cancelled
	}
	return st
}

// CancelJob accepts a cancel request for jid and freezes the job in a terminal
// cancellation state.
//
// The first accepted request publishes a cancel command to the job's sprout.
// Repeated requests for a job that was cancelled within
// CancelIdempotencyWindow return the same successful summary and publish
// nothing. Jobs that already reached a non-retryable terminal state return
// ErrJobNotCancellable and are left untouched. A dispatch failure is recorded
// as JobCancelFailed (retryable) rather than leaving the job running, and is
// also returned to the caller.
//
// The returned summary always reflects the post-cancel state, even when a
// dispatch error is returned alongside it.
func (s *Store) CancelJob(jid string) (*JobSummary, error) {
	if !validStoreID(jid) {
		return nil, ErrInvalidJobID
	}

	// Phase 1: decide and freeze under the store lock. The job is durably in
	// JobCancelled before the (potentially slow) network dispatch below, so a
	// fast sprout that reports steps or a cancel marker cannot re-open it.
	frozen, alreadyCancelled, err := s.acceptCancel(jid)
	if err != nil {
		return nil, err
	}
	if alreadyCancelled {
		return frozen, nil
	}

	// Phase 2: dispatch outside the store lock so a slow publish (up to the
	// 2s flush budget) does not block reads and writes for other jobs.
	dispatchErr := ErrCancelDispatch
	if dispatch := currentDispatcher(); dispatch != nil {
		dispatchErr = dispatch(frozen.SproutID, jid)
	}
	if dispatchErr == nil {
		return frozen, nil
	}

	// Dispatch failed: fall back to a retryable terminal state.
	failed, markErr := s.markCancelFailed(jid, dispatchErr, true)
	if markErr != nil {
		return frozen, fmt.Errorf("%w: %v", ErrCancelDispatch, dispatchErr)
	}
	return failed, fmt.Errorf("%w: %v", ErrCancelDispatch, dispatchErr)
}

// acceptCancel performs the atomically-guarded accept decision and freezes the
// job. It returns alreadyCancelled=true when the request is an idempotent
// repeat within CancelIdempotencyWindow.
func (s *Store) acceptCancel(jid string) (summary *JobSummary, alreadyCancelled bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sproutID, err := s.findSproutLocked(jid)
	if err != nil {
		return nil, false, err
	}
	sproutDir := filepath.Join(s.logDir, sproutID)
	jobFile := filepath.Join(sproutDir, fmt.Sprintf("%s.jsonl", jid))

	// Serialize the accept decision and state write against step-record and
	// creation-record ingestion for the same job.
	lock := jobFileLock(jobFile)
	lock.Lock()
	defer lock.Unlock()

	// Summarize after taking the lock so the frozen counters include every
	// record that arrived before the cancel was accepted.
	summary, err = s.summarizeJob(sproutDir, sproutID, jid)
	if err != nil {
		return nil, false, ErrJobNotFound
	}

	st, _ := readJobState(sproutDir, jid)
	now := time.Now().UTC()

	// A cancel accepted moments ago is still converging: answer repeats with
	// the same success rather than an error, and do not dispatch again.
	if summary.Status == JobCancelled && st != nil &&
		!st.CancelRequestedAt.IsZero() && now.Sub(st.CancelRequestedAt) <= CancelIdempotencyWindow {
		applyJobState(summary, st)
		summary.CanCancel = false
		return summary, true, nil
	}

	switch summary.Status {
	case JobPending, JobRunning, JobCancelFailed:
		// Cancellable (cancel_failed is retryable).
	default:
		return nil, false, fmt.Errorf("%w: status is %s", ErrJobNotCancellable, summary.Status)
	}

	frozen := cancelState(JobCancelled, summary)
	frozen.CancelRequestedAt = now
	if werr := writeJobState(sproutDir, jid, frozen); werr != nil {
		return nil, false, fmt.Errorf("recording cancel state: %w", werr)
	}

	summary.Status = frozen.Status
	summary.Succeeded = frozen.Succeeded
	summary.Failed = frozen.Failed
	summary.Skipped = frozen.Skipped
	summary.Cancelled = frozen.Cancelled
	summary.Total = frozen.Total
	summary.Duration = frozen.Duration
	summary.CancelError = ""
	summary.CanCancel = false
	return summary, false, nil
}

// findSproutLocked locates the sprout that owns jid. The caller must hold
// s.mu.
func (s *Store) findSproutLocked(jid string) (string, error) {
	sprouts, err := s.listSproutDirs()
	if err != nil {
		return "", err
	}
	for _, sproutID := range sprouts {
		jobFile := filepath.Join(s.logDir, sproutID, fmt.Sprintf("%s.jsonl", jid))
		if _, statErr := os.Stat(jobFile); statErr == nil {
			return sproutID, nil
		}
	}
	return "", ErrJobNotFound
}

// findJobLocked locates the sprout that owns jid and summarizes the job.
// The caller must hold s.mu.
func (s *Store) findJobLocked(jid string) (string, *JobSummary, error) {
	sprouts, err := s.listSproutDirs()
	if err != nil {
		return "", nil, err
	}
	for _, sproutID := range sprouts {
		sproutDir := filepath.Join(s.logDir, sproutID)
		summary, readErr := s.summarizeJob(sproutDir, sproutID, jid)
		if readErr != nil {
			continue
		}
		return sproutID, summary, nil
	}
	return "", nil, ErrJobNotFound
}

// markCancelFailed transitions an accepted-but-undeliverable cancel to the
// retryable JobCancelFailed state. When overrideCancelled is true (the
// synchronous CancelJob path, where acceptCancel just wrote JobCancelled), the
// frozen cancellation is replaced by the failure state. Otherwise a durable
// JobCancelled state wins and is left untouched (async callers).
func (s *Store) markCancelFailed(jid string, cause error, overrideCancelled bool) (*JobSummary, error) {
	if !validStoreID(jid) {
		return nil, ErrInvalidJobID
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	sproutID, err := s.findSproutLocked(jid)
	if err != nil {
		return nil, err
	}
	sproutDir := filepath.Join(s.logDir, sproutID)
	jobFile := filepath.Join(sproutDir, fmt.Sprintf("%s.jsonl", jid))
	lock := jobFileLock(jobFile)
	lock.Lock()
	defer lock.Unlock()

	summary, err := s.summarizeJob(sproutDir, sproutID, jid)
	if err != nil {
		return nil, ErrJobNotFound
	}
	st, _ := readJobState(sproutDir, jid)
	// A job that already reached a durable hard cancellation (a real
	// cancellation that beat this failure report) must not be reopened. The
	// synchronous path opts out because it owns the just-written freeze.
	if !overrideCancelled && st != nil && st.Status == JobCancelled {
		applyJobState(summary, st)
		summary.CanCancel = false
		return summary, nil
	}

	frozen := cancelState(JobCancelFailed, summary)
	if st != nil {
		frozen.Succeeded, frozen.Failed, frozen.Skipped = st.Succeeded, st.Failed, st.Skipped
		frozen.Cancelled = st.Cancelled
		frozen.Total, frozen.Duration = st.Total, st.Duration
	}
	if cause != nil {
		frozen.Error = cause.Error()
	}
	frozen.CancelRequestedAt = time.Now().UTC()
	if werr := writeJobState(sproutDir, jid, frozen); werr != nil {
		return nil, fmt.Errorf("recording cancel failure: %w", werr)
	}

	summary.Status = frozen.Status
	summary.Succeeded = frozen.Succeeded
	summary.Failed = frozen.Failed
	summary.Skipped = frozen.Skipped
	summary.Cancelled = frozen.Cancelled
	summary.Total = frozen.Total
	summary.Duration = frozen.Duration
	summary.CancelError = frozen.Error
	summary.CanCancel = true
	return summary, nil
}

// MarkCancelFailed records a retryable cancel dispatch failure for a job. It
// is used by callers that dispatch asynchronously after acceptance.
func (s *Store) MarkCancelFailed(jid string, cause error) error {
	_, err := s.markCancelFailed(jid, cause, false)
	return err
}
