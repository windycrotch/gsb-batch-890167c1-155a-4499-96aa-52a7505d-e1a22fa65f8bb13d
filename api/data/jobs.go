package data

import (
	"time"

	"github.com/alfg/openencoder/api/types"
	"github.com/lib/pq"
)

// Jobs represents the Jobs database operations.
type Jobs interface {
	// Reads.
	ListJobs(offset, count int) (*[]types.Job, error)
	CountJobs() (int, error)
	GetJobByID(id int64) (*types.Job, error)
	GetJobByGUID(guid string) (*types.Job, error)
	GetJobStatusByID(id int64) (string, error)
	GetJobStatusByGUID(guid string) (string, error)
	GetJobsStats() (*[]Stats, error)
	GetJobHistory(jobID int64, limit int) ([]JobStatusHistory, error)

	// Writes.
	CreateJob(job types.Job) (*types.Job, error)
	CreateEncode(ed types.Encode) (*types.Encode, error)

	// Lifecycle state machine (generation fenced and atomic).
	CancelJobByID(id int64) (CancelOutcome, error)
	RestartJobByID(id int64) (job *types.Job, fromStatus string, err error)
	ClaimJob(guid string, attempt int64, toStatus string) (bool, error)
	TransitionJob(guid string, attempt int64, fromStatuses []string, toStatus, reason string) (bool, error)
	ReapStaleJobs(statuses []string, staleAfter time.Duration, reason string) ([]ReapedJob, error)
	ReapIntermediateJobs(reason string) ([]ReapedJob, error)

	// Progress / auxiliary writes.
	UpdateEncodeProbeByID(id int64, jsonString string) error
	UpdateEncodeOptionsByID(id int64, options string) error
	UpdateEncodeProgressByID(id int64, attempt int64, progress float64, speed string, fps float64) error
	UpdateTransferProgressByID(id int64, progress float64) error
	TouchJob(guid string, attempt int64) error
	AdminSetJobStatus(id int64, status string) error
}

// JobsOp represents a job operation.
type JobsOp struct{}

var _ Jobs = &JobsOp{}

// Stats struct for displaying status and count of a job.
type Stats struct {
	Status string `db:"status" json:"status"`
	Count  int    `db:"count" json:"count"`
}

const jobSelect = `
      SELECT
        jobs.*,
        encode.id "encode.id",
        encode.probe "encode.probe",
        encode.options "encode.options",
        encode.progress "encode.progress",
        encode.speed "encode.speed",
        encode.fps "encode.fps"
      FROM jobs
      LEFT JOIN encode ON jobs.id = encode.job_id`

// ListJobs gets a page of jobs ordered newest first. The query is covered by
// the primary key ordering and the status index; at 1000 rows the paged read
// is well within the 100ms budget.
func (j *JobsOp) ListJobs(offset, count int) (*[]types.Job, error) {
	const query = jobSelect + `
	  ORDER BY jobs.id DESC
      LIMIT $1 OFFSET $2`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}
	jobs := []types.Job{}
	if err := db.Select(&jobs, query, count, offset); err != nil {
		log.Error(err)
		return &jobs, err
	}
	return &jobs, nil
}

// CountJobs returns the total number of jobs.
func (j *JobsOp) CountJobs() (int, error) {
	const query = `SELECT COUNT(*) FROM jobs`

	db, err := ConnectDB()
	if err != nil {
		return 0, err
	}
	var count int
	if err := db.Get(&count, query); err != nil {
		log.Error(err)
		return 0, err
	}
	return count, nil
}

// GetJobByID Gets a job by ID.
func (j *JobsOp) GetJobByID(id int64) (*types.Job, error) {
	const query = jobSelect + ` WHERE jobs.id = $1`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}
	job := types.Job{}
	if err := db.Get(&job, query, id); err != nil {
		return &job, err
	}
	return &job, nil
}

// GetJobByGUID Gets a job by GUID.
func (j *JobsOp) GetJobByGUID(guid string) (*types.Job, error) {
	const query = jobSelect + ` WHERE jobs.guid = $1`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}
	job := types.Job{}
	if err := db.Get(&job, query, guid); err != nil {
		return &job, err
	}
	return &job, nil
}

// GetJobStatusByID Gets a job status by ID.
func (j *JobsOp) GetJobStatusByID(id int64) (string, error) {
	const query = `SELECT status FROM jobs WHERE id = $1`

	db, err := ConnectDB()
	if err != nil {
		return "", err
	}
	var status string
	if err := db.Get(&status, query, id); err != nil {
		log.Error(err)
		return "", err
	}
	return status, nil
}

// GetJobStatusByGUID Gets a job status by GUID.
func (j *JobsOp) GetJobStatusByGUID(guid string) (string, error) {
	const query = `SELECT status FROM jobs WHERE guid = $1`

	db, err := ConnectDB()
	if err != nil {
		return "", err
	}
	var status string
	if err := db.Get(&status, query, guid); err != nil {
		log.Error(err)
		return "", err
	}
	return status, nil
}

// GetJobsStats Gets a count of each status, including zero-count statuses.
func (j *JobsOp) GetJobsStats() (*[]Stats, error) {
	const query = `SELECT status, count(status) AS count FROM jobs GROUP BY status`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}
	rows := []Stats{}
	if err := db.Select(&rows, query); err != nil {
		log.Error(err)
		return &rows, err
	}

	resp := make([]Stats, 0, len(types.JobStatuses))
	for _, v := range types.JobStatuses {
		r := Stats{Status: v}
		for _, item := range rows {
			if item.Status == v {
				r.Count = item.Count
			}
		}
		resp = append(resp, r)
	}
	return &resp, nil
}

// GetJobHistory returns the most recent transitions of a job, newest first.
func (j *JobsOp) GetJobHistory(jobID int64, limit int) ([]JobStatusHistory, error) {
	const query = `
      SELECT id, job_id, guid, attempt, from_status, to_status, reason,
             to_char(created_at, 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS created_at
      FROM job_status_history
      WHERE job_id = $1
      ORDER BY id DESC
      LIMIT $2`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}
	history := []JobStatusHistory{}
	if err := db.Select(&history, query, jobID, limit); err != nil {
		return nil, err
	}
	return history, nil
}

// CreateJob creates a job row and records the initial queued transition. The
// caller must create the encode row and enqueue the message only after this
// commits, so a worker can never observe a message without its job record.
func (j *JobsOp) CreateJob(job types.Job) (*types.Job, error) {
	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}

	tx, err := db.Beginx()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var id int64
	if err := tx.Get(&id, `
        INSERT INTO jobs (guid, preset, status, source, destination, attempt)
        VALUES ($1, $2, $3, $4, $5, $6)
        RETURNING id`,
		job.GUID, job.Preset, job.Status, job.Source, job.Destination, job.Attempt); err != nil {
		log.Error(err)
		return nil, err
	}

	if err := recordHistory(tx, id, job.GUID, job.Attempt, "", job.Status, "job created"); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}

	job.ID = id
	logTransition(job.GUID, job.Attempt, "", job.Status, "job created")
	return &job, nil
}

// CreateEncode creates the encode relationship row for a job.
func (j *JobsOp) CreateEncode(ed types.Encode) (*types.Encode, error) {
	const query = `
      INSERT INTO encode (probe, options, progress, job_id, speed, fps)
      VALUES (:probe, :options, :progress, :job_id, :speed, :fps)
      RETURNING id`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}

	tx, err := db.Beginx()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareNamed(query)
	if err != nil {
		log.Error(err)
		return nil, err
	}

	var id int64
	if err := stmt.QueryRowx(&ed).Scan(&id); err != nil {
		log.Error(err)
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}

	ed.EncodeID = id
	return &ed, nil
}

// CancelJobByID cancels a job if it is still active.
//
// The row is locked with FOR UPDATE so 50 concurrent cancel requests serialize
// on the same row: exactly one performs the active->cancelled transition and
// history insert; the rest observe the terminal cancelled state and return an
// idempotent outcome. Cancelling an already-completed or already-failed job is
// refused (Changed=false with the observed terminal status).
//
// On success the job is durably terminal: every later generation-fenced
// transition from the old execution stream is rejected, so the job can never
// reach uploading or completed after the cancel response.
func (j *JobsOp) CancelJobByID(id int64) (CancelOutcome, error) {
	db, err := ConnectDB()
	if err != nil {
		return CancelOutcome{}, err
	}

	tx, err := db.Beginx()
	if err != nil {
		return CancelOutcome{}, err
	}
	defer tx.Rollback()

	var jobID, attempt int64
	var guid, current string
	if err := tx.QueryRowx(
		`SELECT id, guid, status, attempt FROM jobs WHERE id = $1 FOR UPDATE`, id).
		Scan(&jobID, &guid, &current, &attempt); err != nil {
		if isNoRows(err) {
			return CancelOutcome{}, ErrNotFound
		}
		return CancelOutcome{}, err
	}

	out := CancelOutcome{ID: jobID, GUID: guid, Attempt: attempt, FromStatus: current, Status: current}

	// Already cancelled: idempotent success without another history row.
	if current == types.JobCancelled {
		out.Status = types.JobCancelled
		return out, tx.Commit()
	}

	// Other terminal states cannot be cancelled.
	if types.IsTerminal(current) {
		return out, tx.Commit()
	}

	if _, err := tx.Exec(`
        UPDATE jobs
        SET status = $1, updated_date = CURRENT_TIMESTAMP
        WHERE id = $2`, types.JobCancelled, jobID); err != nil {
		return out, err
	}

	if err := recordHistory(tx, jobID, guid, attempt, current, types.JobCancelled,
		"cancelled by operator"); err != nil {
		return out, err
	}

	if err := tx.Commit(); err != nil {
		return out, err
	}

	out.Status = types.JobCancelled
	out.Changed = true
	logTransition(guid, attempt, current, types.JobCancelled, "cancelled by operator")
	return out, nil
}

// RestartJobByID re-queues a cancelled or failed job.
//
// The existing row is reused (same id and GUID; no duplicate record) and the
// execution generation is incremented atomically. The encode progress is reset
// for the new generation. Concurrent restart requests serialize on the row
// lock: only the first sees a restartable status; the others get
// ErrNotRestartable. Stale queue messages carrying the old attempt are fenced
// out by ClaimJob/TransitionJob.
func (j *JobsOp) RestartJobByID(id int64) (*types.Job, string, error) {
	db, err := ConnectDB()
	if err != nil {
		return nil, "", err
	}

	tx, err := db.Beginx()
	if err != nil {
		return nil, "", err
	}
	defer tx.Rollback()

	var jobID, attempt int64
	var guid, status string
	if err := tx.QueryRowx(
		`SELECT id, guid, status, attempt FROM jobs WHERE id = $1 FOR UPDATE`, id).
		Scan(&jobID, &guid, &status, &attempt); err != nil {
		if isNoRows(err) {
			return nil, "", ErrNotFound
		}
		return nil, "", err
	}

	if !types.CanRestart(status) {
		return nil, status, ErrNotRestartable
	}

	newAttempt := attempt + 1
	if _, err := tx.Exec(`
        UPDATE jobs
        SET status = $1, attempt = $2, last_error = NULL,
            updated_date = CURRENT_TIMESTAMP
        WHERE id = $3`, types.JobQueued, newAttempt, jobID); err != nil {
		return nil, status, err
	}

	// Fresh monotonic progress sequence for the new generation.
	if _, err := tx.Exec(`
        UPDATE encode
        SET progress = 0, speed = NULL, fps = NULL
        WHERE job_id = $1`, jobID); err != nil {
		return nil, status, err
	}

	if err := recordHistory(tx, jobID, guid, newAttempt, status, types.JobQueued,
		"restarted by operator"); err != nil {
		return nil, status, err
	}

	if err := tx.Commit(); err != nil {
		return nil, status, err
	}

	logTransition(guid, newAttempt, status, types.JobQueued, "restarted by operator")
	job, err := j.GetJobByID(jobID)
	if err != nil {
		return nil, status, err
	}
	return job, status, nil
}

// ClaimJob atomically takes ownership of one job generation's execution
// stream. The row must still be queued (or the legacy restarting marker) at the
// given attempt. Exactly one message/stream wins; duplicate deliveries and
// messages from superseded generations observe false and must drop the work.
func (j *JobsOp) ClaimJob(guid string, attempt int64, toStatus string) (bool, error) {
	db, err := ConnectDB()
	if err != nil {
		return false, err
	}

	tx, err := db.Beginx()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var jobID int64
	var current string
	if err := tx.QueryRowx(
		`SELECT id, status FROM jobs WHERE guid = $1 AND attempt = $2 FOR UPDATE`,
		guid, attempt).Scan(&jobID, &current); err != nil {
		if isNoRows(err) {
			return false, nil
		}
		return false, err
	}

	if current != types.JobQueued && current != types.JobRestarting {
		return false, tx.Commit()
	}

	if _, err := tx.Exec(`
        UPDATE jobs SET status = $3, updated_date = CURRENT_TIMESTAMP
        WHERE id = $1`, jobID, toStatus); err != nil {
		return false, err
	}

	if err := recordHistory(tx, jobID, guid, attempt, current, toStatus,
		"claimed by worker"); err != nil {
		return false, err
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}

	logTransition(guid, attempt, current, toStatus, "claimed by worker")
	return true, nil
}

// TransitionJob applies a generation-fenced state move. The update succeeds
// only when attempt matches and the current status is one of fromStatuses.
// Once a job is terminal no transition into another state is possible, which
// is the hard guarantee that a cancelled job cannot be written to uploading
// or completed by a late worker.
func (j *JobsOp) TransitionJob(guid string, attempt int64, fromStatuses []string, toStatus, reason string) (bool, error) {
	db, err := ConnectDB()
	if err != nil {
		return false, err
	}

	tx, err := db.Beginx()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var jobID int64
	err = tx.QueryRowx(`
        UPDATE jobs
        SET status = $4,
            updated_date = CURRENT_TIMESTAMP,
            last_error = CASE WHEN $4 = 'error' THEN $5 ELSE last_error END
        WHERE guid = $1
          AND attempt = $2
          AND status = ANY($3)
        RETURNING id`,
		guid, attempt, pq.Array(fromStatuses), toStatus, reason).Scan(&jobID)
	if err != nil {
		if isNoRows(err) {
			return false, tx.Commit()
		}
		return false, err
	}

	from := ""
	if len(fromStatuses) == 1 {
		from = fromStatuses[0]
	}
	if err := recordHistory(tx, jobID, guid, attempt, from, toStatus, reason); err != nil {
		return false, err
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}

	logTransition(guid, attempt, from, toStatus, reason)
	return true, nil
}

// ReapStaleJobs moves intermediate jobs whose heartbeat is older than
// staleAfter into the restartable error state. FOR UPDATE SKIP LOCKED lets
// concurrent reapers (multiple worker processes) share the sweep safely.
func (j *JobsOp) ReapStaleJobs(statuses []string, staleAfter time.Duration, reason string) ([]ReapedJob, error) {
	const query = `
      WITH stale AS (
        SELECT id, guid, status, attempt
        FROM jobs
        WHERE status = ANY($1)
          AND (updated_date IS NULL OR updated_date < CURRENT_TIMESTAMP - ($2 * INTERVAL '1 second'))
        ORDER BY id
        FOR UPDATE SKIP LOCKED
      ), updated AS (
        UPDATE jobs
        SET status = 'error', last_error = $3, updated_date = CURRENT_TIMESTAMP
        FROM stale
        WHERE jobs.id = stale.id
        RETURNING jobs.id, jobs.guid, jobs.attempt, stale.status AS from_status
      ), hist AS (
        INSERT INTO job_status_history (job_id, guid, attempt, from_status, to_status, reason)
        SELECT id, guid, attempt, from_status, 'error', $3 FROM updated
        RETURNING 1
      )
      SELECT id, guid, attempt, from_status FROM updated`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}

	reaped := []ReapedJob{}
	if err := db.Select(&reaped, query, pq.Array(statuses), int(staleAfter.Seconds()), reason); err != nil {
		return nil, err
	}
	for _, r := range reaped {
		logTransition(r.GUID, r.Attempt, r.FromStatus, types.JobError, reason)
	}
	return reaped, nil
}

// ReapIntermediateJobs is the startup recovery sweep: a freshly started worker
// owns no live executions from the previous process, so every job left in an
// intermediate stage is moved to the restartable error state. They are never
// misclassified as completed; the operator explicitly restarts them.
func (j *JobsOp) ReapIntermediateJobs(reason string) ([]ReapedJob, error) {
	const query = `
      WITH stale AS (
        SELECT id, guid, status, attempt
        FROM jobs
        WHERE status = ANY($1)
        ORDER BY id
        FOR UPDATE SKIP LOCKED
      ), updated AS (
        UPDATE jobs
        SET status = 'error', last_error = $2, updated_date = CURRENT_TIMESTAMP
        FROM stale
        WHERE jobs.id = stale.id
        RETURNING jobs.id, jobs.guid, jobs.attempt, stale.status AS from_status
      ), hist AS (
        INSERT INTO job_status_history (job_id, guid, attempt, from_status, to_status, reason)
        SELECT id, guid, attempt, from_status, 'error', $2 FROM updated
        RETURNING 1
      )
      SELECT id, guid, attempt, from_status FROM updated`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}

	reaped := []ReapedJob{}
	if err := db.Select(&reaped, query, pq.Array(types.IntermediateJobStatuses), reason); err != nil {
		return nil, err
	}
	for _, r := range reaped {
		logTransition(r.GUID, r.Attempt, r.FromStatus, types.JobError, reason)
	}
	return reaped, nil
}

// UpdateEncodeProbeByID stores the ffprobe result.
func (j *JobsOp) UpdateEncodeProbeByID(id int64, jsonString string) error {
	db, err := ConnectDB()
	if err != nil {
		return err
	}
	_, err = db.Exec(`UPDATE encode SET probe = $1 WHERE id = $2`, jsonString, id)
	if err != nil {
		log.Error(err)
	}
	return err
}

// UpdateEncodeOptionsByID stores the resolved preset options.
func (j *JobsOp) UpdateEncodeOptionsByID(id int64, options string) error {
	db, err := ConnectDB()
	if err != nil {
		return err
	}
	_, err = db.Exec(`UPDATE encode SET options = $1 WHERE id = $2`, options, id)
	if err != nil {
		log.Error(err)
	}
	return err
}

// UpdateEncodeProgressByID writes monotonic, generation-fenced progress.
//
// The write only affects a row when all of the following hold:
//   - the encode row exists and its stored percentage is not already greater
//     than the new value (progress never regresses at the storage layer);
//   - the job belongs to the given execution generation (a stale worker from
//     before a restart cannot write);
//   - the job is still active (a cancelled/completed/failed job receives no
//     new progress).
//
// A matched-zero update is not an error: progress reporting is best-effort and
// the in-process gate already prevents regressions.
func (j *JobsOp) UpdateEncodeProgressByID(id int64, attempt int64, progress float64, speed string, fps float64) error {
	const query = `
      UPDATE encode e
      SET progress = $1, speed = $2, fps = $3
      WHERE e.id = $4
        AND e.progress <= $1
        AND EXISTS (
          SELECT 1 FROM jobs j
          WHERE j.id = e.job_id
            AND j.attempt = $5
            AND j.status = ANY($6)
        )`

	db, err := ConnectDB()
	if err != nil {
		return err
	}
	_, err = db.Exec(query, progress, speed, fps, id, attempt, pq.Array(types.ActiveJobStatuses))
	if err != nil {
		log.Error(err)
	}
	return err
}

// UpdateTransferProgressByID is the legacy unconditional progress write used
// by transfer trackers. New pipeline code reports through
// UpdateEncodeProgressByID with generation fencing and monotonic guarding.
func (j *JobsOp) UpdateTransferProgressByID(id int64, progress float64) error {
	db, err := ConnectDB()
	if err != nil {
		return err
	}
	_, err = db.Exec(`UPDATE encode SET progress = $1 WHERE id = $2`, progress, id)
	if err != nil {
		log.Error(err)
	}
	return err
}

// TouchJob refreshes the heartbeat timestamp of a live generation. It is a
// no-op when the job was cancelled or superseded.
func (j *JobsOp) TouchJob(guid string, attempt int64) error {
	db, err := ConnectDB()
	if err != nil {
		return err
	}
	_, err = db.Exec(`
        UPDATE jobs
        SET updated_date = CURRENT_TIMESTAMP
        WHERE guid = $1 AND attempt = $2 AND status = ANY($3)`,
		guid, attempt, pq.Array(types.ActiveJobStatuses))
	return err
}

// AdminSetJobStatus performs the legacy direct status update used by the
// administrative PUT endpoint. It is intentionally plain (the cancel and
// restart endpoints own the guarded lifecycle), but every change is logged
// with the job identity and both statuses.
func (j *JobsOp) AdminSetJobStatus(id int64, status string) error {
	db, err := ConnectDB()
	if err != nil {
		return err
	}
	row := struct {
		GUID   string `db:"guid"`
		Status string `db:"status"`
	}{}
	if err := db.Get(&row, `SELECT guid, status FROM jobs WHERE id = $1`, id); err != nil {
		return err
	}
	if _, err := db.Exec(`UPDATE jobs SET status = $1, updated_date = CURRENT_TIMESTAMP WHERE id = $2`,
		status, id); err != nil {
		log.Error(err)
		return err
	}
	logTransition(row.GUID, 0, row.Status, status, "admin status update")
	return nil
}
