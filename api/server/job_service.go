package server

import (
	"database/sql"
	"errors"
	"net/http"

	"github.com/alfg/openencoder/api/config"
	"github.com/alfg/openencoder/api/data"
	"github.com/alfg/openencoder/api/types"
	"github.com/gocraft/work"
	"github.com/rs/xid"
)

// ErrQueueUnavailable is returned when a job row was committed but the queue
// message could not be published. The caller maps it to 503/500; the service
// compensates by moving the generation back to error so it stays restartable.
var ErrQueueUnavailable = errors.New("job queue is unavailable")

// JobStore is the persistence boundary used by the job HTTP handlers. The
// production implementation is *data.JobsOp (PostgreSQL with atomic,
// generation-fenced transitions); tests provide an in-memory implementation
// with the same conditional-update semantics.
type JobStore interface {
	CreateJob(job types.Job) (*types.Job, error)
	CreateEncode(ed types.Encode) (*types.Encode, error)
	GetJobByID(id int64) (*types.Job, error)
	ListJobs(offset, count int) (*[]types.Job, error)
	CountJobs() (int, error)
	CancelJobByID(id int64) (data.CancelOutcome, error)
	RestartJobByID(id int64) (job *types.Job, fromStatus string, err error)
	TransitionJob(guid string, attempt int64, fromStatuses []string, toStatus, reason string) (bool, error)
	GetJobHistory(jobID int64, limit int) ([]data.JobStatusHistory, error)
	AdminSetJobStatus(id int64, status string) error
}

// JobQueue publishes one execution message per job generation.
type JobQueue interface {
	EnqueueJob(job types.Job) error
}

// workQueue adapts *work.Enqueuer to the JobQueue interface.
type workQueue struct {
	enqueuer *work.Enqueuer
	jobName  string
}

func (q workQueue) EnqueueJob(job types.Job) error {
	_, err := q.enqueuer.Enqueue(q.jobName, work.Q{
		"guid":        job.GUID,
		"preset":      job.Preset,
		"source":      job.Source,
		"destination": job.Destination,
		"attempt":     job.Attempt,
	})
	return err
}

// JobService owns the HTTP-facing job lifecycle orchestration: create, list,
// cancel and restart. It never performs slow work (filesystem sweeps, encoding)
// in the request path so the cancel/restart SLOs hold under concurrency.
type JobService struct {
	Store JobStore
	Queue JobQueue
}

// NewProductionJobService wires the real PostgreSQL store and Redis queue.
func NewProductionJobService(enq *work.Enqueuer, jobName string) *JobService {
	return &JobService{
		Store: data.New().Jobs,
		Queue: workQueue{enqueuer: enq, jobName: jobName},
	}
}

// defaultJobService is used by handlers when NewServer has not wired one
// (notably in unit tests that call handlers directly without SetJobService).
var defaultJobService *JobService

// SetJobService replaces the process-wide job service (used by server startup
// and tests).
func SetJobService(svc *JobService) {
	defaultJobService = svc
}

func currentJobService() *JobService {
	if defaultJobService != nil {
		return defaultJobService
	}
	// Lazy production fallback for tests/tooling that invoke handlers without
	// going through NewServer. enqueuer is nil in that case; callers that need
	// queueing must wire a service explicitly.
	svc := NewProductionJobService(enqueuer, config.Get().WorkerJobName)
	return svc
}

// CreateJobRequest is the payload accepted by POST /api/jobs.
type CreateJobRequest struct {
	Preset      string `json:"preset" binding:"required"`
	Source      string `json:"source" binding:"required"`
	Destination string `json:"dest" binding:"required"`
}

// Create persists the job and its encode row FIRST and only then enqueues the
// generation-0 message. Persisting first guarantees the worker never sees a
// message for a missing row.
func (s *JobService) Create(req CreateJobRequest) (*types.Job, error) {
	job := types.Job{
		GUID:        xid.New().String(),
		Preset:      req.Preset,
		Source:      req.Source,
		Destination: req.Destination,
		Status:      types.JobQueued,
		Attempt:     0,
	}

	created, err := s.Store.CreateJob(job)
	if err != nil {
		return nil, err
	}

	ed := types.Encode{
		JobID: created.ID,
		Progress: types.NullFloat64{
			NullFloat64: sql.NullFloat64{Float64: 0, Valid: true},
		},
		Probe: types.NullString{
			NullString: sql.NullString{String: "{}", Valid: true},
		},
		Options: types.NullString{
			NullString: sql.NullString{String: "{}", Valid: true},
		},
	}
	edCreated, err := s.Store.CreateEncode(ed)
	if err != nil {
		return nil, err
	}
	created.EncodeID = edCreated.EncodeID

	if s.Queue != nil {
		if err := s.Queue.EnqueueJob(*created); err != nil {
			// No queue message will ever arrive for this row; move it to the
			// restartable error state so the operator can re-queue it with the
			// same identity instead of leaving a silent queued ghost.
			_, _ = s.Store.TransitionJob(created.GUID, created.Attempt,
				[]string{types.JobQueued}, types.JobError,
				"failed to enqueue initial job: "+err.Error())
			return nil, ErrQueueUnavailable
		}
	}

	return created, nil
}

// Cancel applies the atomic cancel transition. It is fast: one indexed row
// lock, one update and one history insert in a single short transaction.
func (s *JobService) Cancel(id int64) (data.CancelOutcome, error) {
	return s.Store.CancelJobByID(id)
}

// Restart validates the restartable state atomically, reuses the job row/GUID
// with a new attempt, and publishes exactly one message for that generation.
// It returns the requeued job and the status it transitioned from.
func (s *JobService) Restart(id int64) (*types.Job, string, error) {
	job, fromStatus, err := s.Store.RestartJobByID(id)
	if err != nil {
		return nil, fromStatus, err
	}

	if s.Queue != nil {
		if err := s.Queue.EnqueueJob(*job); err != nil {
			// Compensate: the row is now queued at the new attempt but has no
			// message. Return it to error (same generation) so a subsequent
			// operator restart can create the next generation cleanly.
			_, _ = s.Store.TransitionJob(job.GUID, job.Attempt,
				[]string{types.JobQueued}, types.JobError,
				"failed to enqueue restarted job: "+err.Error())
			return job, fromStatus, ErrQueueUnavailable
		}
	}
	return job, fromStatus, nil
}

// RestartHTTPStatus maps a Restart error to an HTTP status code.
func RestartHTTPStatus(err error) int {
	switch {
	case errors.Is(err, data.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, data.ErrNotRestartable):
		return http.StatusConflict
	case errors.Is(err, ErrQueueUnavailable):
		return http.StatusBadGateway
	default:
		return http.StatusInternalServerError
	}
}

// CancelHTTPStatus maps a Cancel outcome/error to an HTTP status code.
func CancelHTTPStatus(out data.CancelOutcome, err error) int {
	switch {
	case errors.Is(err, data.ErrNotFound):
		return http.StatusNotFound
	case err != nil:
		return http.StatusInternalServerError
	case !out.Changed && out.Status != types.JobCancelled:
		return http.StatusConflict
	default:
		return http.StatusOK
	}
}
