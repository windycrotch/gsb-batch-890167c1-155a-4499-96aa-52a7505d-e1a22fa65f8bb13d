package data

import (
	"errors"

	"github.com/alfg/openencoder/api/types"
	"github.com/jmoiron/sqlx"
)

// Lifecycle errors surfaced to the HTTP layer.
var (
	// ErrNotFound is returned when a job id does not exist.
	ErrNotFound = errors.New("job not found")

	// ErrNotRestartable is returned when restart is requested for a job whose
	// status is neither cancelled nor error.
	ErrNotRestartable = errors.New("job is not in a restartable state (cancelled or error required)")
)

// CancelOutcome describes the result of an atomic cancel operation.
type CancelOutcome struct {
	ID         int64  `json:"id"`
	GUID       string `json:"guid"`
	Attempt    int64  `json:"attempt"`
	FromStatus string `json:"from_status"`
	Status     string `json:"status"`
	Changed    bool   `json:"changed"`
}

// JobStatusHistory is one recorded state transition of a job.
type JobStatusHistory struct {
	ID         int64            `db:"id" json:"id"`
	JobID      int64            `db:"job_id" json:"job_id"`
	GUID       string           `db:"guid" json:"guid"`
	Attempt    int64            `db:"attempt" json:"attempt"`
	FromStatus types.NullString `db:"from_status" json:"from_status"`
	ToStatus   string           `db:"to_status" json:"to_status"`
	Reason     types.NullString `db:"reason" json:"reason"`
	CreatedAt  string           `db:"created_at" json:"created_at"`
}

// ReapedJob describes a job moved out of an abandoned intermediate state.
type ReapedJob struct {
	JobID      int64  `db:"id" json:"job_id"`
	GUID       string `db:"guid" json:"guid"`
	Attempt    int64  `db:"attempt" json:"attempt"`
	FromStatus string `db:"from_status" json:"from_status"`
}

// recordHistory appends a state-transition row. Both *sqlx.DB and *sqlx.Tx
// satisfy sqlx.Execer, so the helper works inside and outside a transaction.
// A history failure is returned so callers can roll the transition back; the
// row insert is part of the same transaction.
func recordHistory(exec sqlx.Execer, jobID int64, guid string, attempt int64, from, to, reason string) error {
	var fromVal interface{}
	if from != "" {
		fromVal = from
	}
	var reasonVal interface{}
	if reason != "" {
		reasonVal = reason
	}
	_, err := exec.Exec(`
		INSERT INTO job_status_history (job_id, guid, attempt, from_status, to_status, reason)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		jobID, guid, attempt, fromVal, to, reasonVal)
	if err != nil {
		log.Error("failed to record job status history: ", err)
	}
	return err
}

// logTransition emits a single structured, greppable line containing the job
// identifier, generation and both statuses. Every lifecycle transition goes
// through this helper (or the service-level equivalent for in-memory stores).
func logTransition(guid string, attempt int64, from, to, reason string) {
	log.Infof("job lifecycle: guid=%s attempt=%d from=%s to=%s reason=%q",
		guid, attempt, from, to, reason)
}

// validTransition reports whether a move from one of fromStatuses to toStatus
// is allowed by the state machine. The database enforces the same rule
// atomically; this helper is used by tests and non-SQL stores.
func validTransition(current string, fromStatuses []string, to string) bool {
	for _, s := range fromStatuses {
		if s == current {
			// Terminal targets are mutually exclusive sinks unless the caller
			// is the restart path (handled separately, cancelled/error -> queued).
			return true
		}
	}
	return false
}
