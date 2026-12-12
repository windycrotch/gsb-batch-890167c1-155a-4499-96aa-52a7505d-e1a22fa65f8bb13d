package types

import (
	"database/sql"
	"encoding/json"
	"errors"
)

// Job status types.
const (
	JobQueued      = "queued"
	JobDownloading = "downloading"
	JobProbing     = "probing"
	JobEncoding    = "encoding"
	JobUploading   = "uploading"
	JobCompleted   = "completed"
	JobError       = "error"
	JobCancelled   = "cancelled"
	JobRestarting  = "restarting"
)

// ErrJobCancelled is the sentinel error returned by a pipeline stage when the
// job generation was cancelled by the operator or superseded by a restart.
var ErrJobCancelled = errors.New("job cancelled")

// JobStatuses All job status types.
var JobStatuses = []string{
	JobQueued,
	JobDownloading,
	JobProbing,
	JobEncoding,
	JobUploading,
	JobCompleted,
	JobError,
	JobCancelled,
	JobRestarting,
}

// TerminalJobStatuses are the mutually exclusive final states of a job. Once a
// job reaches one of them no execution stream may move it to another status.
var TerminalJobStatuses = []string{
	JobCompleted,
	JobCancelled,
	JobError,
}

// ActiveJobStatuses are the non-terminal statuses in which an execution stream
// may own a job. Only one stream (one job generation) may be active at a time.
var ActiveJobStatuses = []string{
	JobQueued,
	JobRestarting,
	JobDownloading,
	JobProbing,
	JobEncoding,
	JobUploading,
}

// IntermediateJobStatuses are the long-running pipeline stages. A job found in
// one of these after its owning process disappeared is never assumed complete:
// the recovery sweep moves it to the restartable error state.
var IntermediateJobStatuses = []string{
	JobDownloading,
	JobProbing,
	JobEncoding,
	JobUploading,
}

// RestartableJobStatuses are the only statuses an operator may restart from.
// Restart reuses the same job row/GUID and opens a new execution generation.
var RestartableJobStatuses = []string{
	JobCancelled,
	JobError,
}

// CancellableJobStatuses are the active statuses the cancel endpoint accepts.
var CancellableJobStatuses = ActiveJobStatuses

// IsTerminal reports whether status is one of the mutually exclusive terminal
// states: completed, cancelled or error.
func IsTerminal(status string) bool {
	for _, s := range TerminalJobStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// IsActive reports whether status is a non-terminal status.
func IsActive(status string) bool {
	for _, s := range ActiveJobStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// IsIntermediate reports whether status is one of the long-running pipeline
// stages (downloading, probing, encoding, uploading).
func IsIntermediate(status string) bool {
	for _, s := range IntermediateJobStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// CanRestart reports whether a job in the given status may be restarted. Only
// cancelled and failed jobs are restartable.
func CanRestart(status string) bool {
	for _, s := range RestartableJobStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// CanCancel reports whether a job in the given status may be cancelled.
func CanCancel(status string) bool {
	for _, s := range CancellableJobStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// Job describes the job info.
type Job struct {
	ID          int64  `db:"id" json:"id"`
	GUID        string `db:"guid" json:"guid"`
	Preset      string `db:"preset" json:"preset"`
	CreatedDate string `db:"created_date" json:"created_date"`
	Status      string `db:"status" json:"status"`
	Source      string `db:"source" json:"source"`
	Destination string `db:"destination" json:"destination"`

	// Attempt is the execution generation. It starts at 0 for a newly created
	// job and is incremented every time the job is restarted. All status
	// transitions and progress writes are fenced on (guid, attempt), so a
	// stale stream from an older generation can never mutate the current one.
	Attempt int64 `db:"attempt" json:"attempt"`

	// LastError records the failure reason of the most recent failed run.
	LastError string `db:"last_error" json:"last_error,omitempty"`

	// UpdatedDate is the last lifecycle write timestamp (refreshed on every
	// guarded transition and heartbeat). It backs stale-job recovery.
	UpdatedDate string `db:"updated_date" json:"updated_date,omitempty"`

	// EncodeData.
	Encode `db:"encode"`

	LocalSource      string `json:"local_source,omitempty"`
	LocalDestination string `json:"local_destination,omitempty"`
	Streaming        bool   `json:"streaming"`
}

// Encode describes the encode data.
type Encode struct {
	EncodeID int64       `db:"id" json:"-"`
	JobID    int64       `db:"job_id" json:"-"`
	Probe    NullString  `db:"probe" json:"probe,omitempty"`
	Options  NullString  `db:"options" json:"options,omitempty"`
	Progress NullFloat64 `db:"progress" json:"progress,omitempty"`
	Speed    NullString  `db:"speed" json:"speed"`
	FPS      NullFloat64 `db:"fps" json:"fps"`
}

// NullString is an alias for sql.NullString data type
type NullString struct {
	sql.NullString
}

// MarshalJSON for NullString
func (ns *NullString) MarshalJSON() ([]byte, error) {
	if !ns.Valid {
		return []byte("null"), nil
	}
	return json.Marshal(ns.String)
}

// NullInt64 is an alias for sql.NullInt64 data type
type NullInt64 struct {
	sql.NullInt64
}

// MarshalJSON for NullInt64
func (ni *NullInt64) MarshalJSON() ([]byte, error) {
	if !ni.Valid {
		return []byte("null"), nil
	}
	return json.Marshal(ni.Int64)
}

// NullFloat64 is an alias for sql.NullFloat64 data type
type NullFloat64 struct {
	sql.NullFloat64
}

// MarshalJSON for NullFloat64
func (nf *NullFloat64) MarshalJSON() ([]byte, error) {
	if !nf.Valid {
		return []byte("null"), nil
	}
	return json.Marshal(nf.Float64)
}
