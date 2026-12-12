package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
)

// jobState is the durable per-job cancellation state. It is stored next to the
// job's .jsonl log as <jid>.state.json. Writing a terminal cancellation state
// freezes the job's status and progress counters so that step records or job
// creation records that arrive later can never move the job back to a running
// state.
type jobState struct {
	JID       string        `json:"jid"`
	SproutID  string        `json:"sprout_id"`
	Status    JobStatus     `json:"status"`
	UpdatedAt time.Time     `json:"updated_at"`
	Succeeded int           `json:"succeeded"`
	Failed    int           `json:"failed"`
	Skipped   int           `json:"skipped"`
	Cancelled int           `json:"cancelled"`
	Total     int           `json:"total"`
	Duration  time.Duration `json:"duration"`
	Error     string        `json:"error,omitempty"`
	// CancelRequestedAt is when the accepted cancel request was recorded. It
	// bounds the idempotent-repeat window for subsequent cancel requests.
	CancelRequestedAt time.Time `json:"cancel_requested_at,omitempty"`
}

func stateFilePath(dir, jid string) string {
	return filepath.Join(dir, fmt.Sprintf("%s.state.json", jid))
}

// readJobState loads the cancellation state for a job. A missing or corrupt
// state file yields (nil, nil): the job is treated as not-cancelled, which is
// the safe default for pre-existing job logs.
func readJobState(dir, jid string) (*jobState, error) {
	data, err := os.ReadFile(stateFilePath(dir, jid))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var st jobState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, nil
	}
	if !isTerminalCancelStatus(st.Status) {
		return nil, nil
	}
	return &st, nil
}

// writeJobState persists the job state atomically. The temporary file is
// created in the same directory as the target so the rename is atomic, and it
// is removed if any step fails so the job directory never accumulates
// temporary files.
func writeJobState(dir, jid string, st *jobState) error {
	st.JID = jid
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now().UTC()
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("creating job state dir: %w", err)
	}
	b, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("marshaling job state: %w", err)
	}
	base := fmt.Sprintf("%s.state.json", jid)
	f, err := os.CreateTemp(dir, "."+base+".tmp-*")
	if err != nil {
		return fmt.Errorf("creating job state temp file: %w", err)
	}
	tmpName := f.Name()
	cleanup := func() {
		f.Close()
		os.Remove(tmpName)
	}
	if _, err := f.Write(b); err != nil {
		cleanup()
		return fmt.Errorf("writing job state: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("closing job state: %w", err)
	}
	if err := os.Rename(tmpName, filepath.Join(dir, base)); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("committing job state: %w", err)
	}
	return nil
}

// removeJobState deletes the state file for a job, ignoring "not found".
func removeJobState(dir, jid string) {
	os.Remove(stateFilePath(dir, jid))
}

func isTerminalCancelStatus(s JobStatus) bool {
	return s == JobCancelled || s == JobCancelFailed
}

// isSyntheticStepID reports whether a step ID is a synthetic execution marker
// emitted by the sprout (start/completed/timeout/cancelled bookends) rather
// than a real recipe step. Synthetic markers are excluded from step totals and
// progress counters.
func isSyntheticStepID(id cook.StepID) bool {
	s := string(id)
	for _, prefix := range []string{"start-", "completed-", "timeout-", "cancelled-"} {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

// hasCancelMarker reports whether the raw step log contains the sprout's
// cancellation marker for this job. This lets a cancelled job keep its
// terminal status even if the farmer-side state file was lost.
func hasCancelMarker(jid string, steps []cook.StepCompletion) bool {
	want := "cancelled-" + jid
	for _, step := range steps {
		if string(step.ID) == want {
			return true
		}
	}
	return false
}

// stepProgressRank orders completion statuses by how far a record has moved a
// step through its lifecycle. When duplicate records exist for one step, the
// most advanced record wins so an out-of-order (late) creation placeholder can
// never regress an already-finished step.
func stepProgressRank(status cook.CompletionStatus) int {
	switch status {
	case cook.StepCompleted, cook.StepFailed, cook.StepSkipped, cook.StepCancelled:
		return 3
	case cook.StepInProgress:
		return 2
	default:
		return 1
	}
}

// dedupeSteps collapses repeated records for the same recipe step, keeping the
// most advanced record (ties broken by the most recent occurrence), and drops
// synthetic markers. The output order follows first appearance.
func dedupeSteps(steps []cook.StepCompletion) []cook.StepCompletion {
	if len(steps) == 0 {
		return nil
	}
	index := make(map[cook.StepID]int, len(steps))
	out := make([]cook.StepCompletion, 0, len(steps))
	for _, step := range steps {
		if isSyntheticStepID(step.ID) {
			continue
		}
		if i, ok := index[step.ID]; ok {
			if stepProgressRank(step.CompletionStatus) >= stepProgressRank(out[i].CompletionStatus) {
				out[i] = step
			}
			continue
		}
		index[step.ID] = len(out)
		out = append(out, step)
	}
	return out
}

// applyJobState overlays a frozen cancellation state onto a computed summary.
func applyJobState(summary *JobSummary, st *jobState) {
	if st == nil {
		return
	}
	summary.Status = st.Status
	summary.Succeeded = st.Succeeded
	summary.Failed = st.Failed
	summary.Skipped = st.Skipped
	summary.Cancelled = st.Cancelled
	summary.Total = st.Total
	summary.Duration = st.Duration
	summary.CancelError = st.Error
	summary.CanCancel = st.Status == JobCancelFailed
}
