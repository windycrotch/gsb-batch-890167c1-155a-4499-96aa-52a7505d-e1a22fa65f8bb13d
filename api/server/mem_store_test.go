package server

import (
	"database/sql"
	"encoding/json"
	"sync"
	"time"

	"github.com/alfg/openencoder/api/data"
	"github.com/alfg/openencoder/api/types"
)

// memJobStore is an in-memory JobStore whose conditional transitions mirror
// the atomic PostgreSQL semantics in api/data: every state change is guarded
// by (guid, attempt) and the allowed from-statuses, and all operations are
// serialized like the row locks used by CancelJobByID/RestartJobByID.
//
// It is the test double behind the eight acceptance probes; it lets the HTTP
// concurrency/latency tests run without PostgreSQL or Redis.
type memJobStore struct {
	mu sync.Mutex

	jobs    map[int64]*types.Job
	byGUID  map[string]int64
	encodes map[int64]*types.Encode // encode id -> encode
	nextID  int64
	nextEnc int64

	history []data.JobStatusHistory

	// progress records writes per encode id so tests can assert monotonicity
	// and the active-generation fence.
	progress map[int64][]progressWrite

	// transitionCalls counts guarded transitions for assertions.
	transitionCalls int
}

type progressWrite struct {
	Attempt  int64
	Progress float64
	Status   string // job status at write time
	Applied  bool
}

type memQueue struct {
	mu       sync.Mutex
	enqueued []types.Job
	fail     bool
}

func newMemJobStore() *memJobStore {
	return &memJobStore{
		jobs:     map[int64]*types.Job{},
		byGUID:   map[string]int64{},
		encodes:  map[int64]*types.Encode{},
		progress: map[int64][]progressWrite{},
	}
}

func newMemQueue() *memQueue {
	return &memQueue{enqueued: []types.Job{}}
}

func (q *memQueue) EnqueueJob(job types.Job) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.fail {
		return errQueueBoom
	}
	q.enqueued = append(q.enqueued, job)
	return nil
}

var errQueueBoom = &queueBoomError{}

type queueBoomError struct{}

func (e *queueBoomError) Error() string { return "mem queue unavailable" }

// seed inserts a job in the given status/generation with an encode row.
func (s *memJobStore) seed(id int64, guid, status string, attempt int64) *types.Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == 0 {
		s.nextID++
		id = s.nextID
	} else if id > s.nextID {
		s.nextID = id
	}
	job := &types.Job{
		ID:          id,
		GUID:        guid,
		Preset:      "h264",
		Source:      "in.mp4",
		Destination: "out/",
		Status:      status,
		Attempt:     attempt,
	}
	s.jobs[id] = job
	s.byGUID[guid] = id

	s.nextEnc++
	enc := &types.Encode{
		EncodeID: s.nextEnc,
		JobID:    id,
		Progress: types.NullFloat64{NullFloat64: sql.NullFloat64{Float64: 0, Valid: true}},
	}
	s.encodes[enc.EncodeID] = enc
	job.Encode = *enc
	return job
}

func (s *memJobStore) CreateJob(job types.Job) (*types.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	job.ID = s.nextID
	cp := job
	s.jobs[job.ID] = &cp
	s.byGUID[job.GUID] = job.ID
	s.appendHistoryLocked(job.ID, job.GUID, job.Attempt, "", job.Status, "job created")
	return &cp, nil
}

func (s *memJobStore) CreateEncode(ed types.Encode) (*types.Encode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextEnc++
	ed.EncodeID = s.nextEnc
	s.encodes[ed.EncodeID] = &ed
	if job, ok := s.jobs[ed.JobID]; ok {
		job.Encode = ed
	}
	return &ed, nil
}

func (s *memJobStore) GetJobByID(id int64) (*types.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return nil, data.ErrNotFound
	}
	cp := *job
	return &cp, nil
}

func (s *memJobStore) GetJobByGUID(guid string) (*types.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.byGUID[guid]
	if !ok {
		return nil, data.ErrNotFound
	}
	cp := *s.jobs[id]
	return &cp, nil
}

func (s *memJobStore) ListJobs(offset, count int) (*[]types.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]int64, 0, len(s.jobs))
	for id := range s.jobs {
		ids = append(ids, id)
	}
	// newest first (simple insertion-independent ordering by id desc)
	for i := 0; i < len(ids); i++ {
		for j := i + 1; j < len(ids); j++ {
			if ids[j] > ids[i] {
				ids[i], ids[j] = ids[j], ids[i]
			}
		}
	}
	if offset > len(ids) {
		offset = len(ids)
	}
	end := offset + count
	if end > len(ids) {
		end = len(ids)
	}
	out := make([]types.Job, 0, end-offset)
	for _, id := range ids[offset:end] {
		out = append(out, *s.jobs[id])
	}
	return &out, nil
}

func (s *memJobStore) CountJobs() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.jobs), nil
}

func (s *memJobStore) CancelJobByID(id int64) (data.CancelOutcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, ok := s.jobs[id]
	if !ok {
		return data.CancelOutcome{}, data.ErrNotFound
	}
	out := data.CancelOutcome{
		ID: job.ID, GUID: job.GUID, Attempt: job.Attempt,
		FromStatus: job.Status, Status: job.Status,
	}

	if job.Status == types.JobCancelled {
		out.Status = types.JobCancelled
		return out, nil
	}
	if types.IsTerminal(job.Status) {
		return out, nil
	}

	from := job.Status
	job.Status = types.JobCancelled
	out.Status = types.JobCancelled
	out.Changed = true
	s.appendHistoryLocked(job.ID, job.GUID, job.Attempt, from, types.JobCancelled, "cancelled by operator")
	return out, nil
}

func (s *memJobStore) RestartJobByID(id int64) (*types.Job, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	job, ok := s.jobs[id]
	if !ok {
		return nil, "", data.ErrNotFound
	}
	if !types.CanRestart(job.Status) {
		return nil, job.Status, data.ErrNotRestartable
	}

	from := job.Status
	job.Attempt++
	job.Status = types.JobQueued
	job.LastError = ""
	if enc := s.encodes[job.EncodeID]; enc != nil {
		enc.Progress = types.NullFloat64{NullFloat64: sql.NullFloat64{Float64: 0, Valid: true}}
		enc.Speed = types.NullString{}
		enc.FPS = types.NullFloat64{}
	}
	s.appendHistoryLocked(job.ID, job.GUID, job.Attempt, from, types.JobQueued, "restarted by operator")
	cp := *job
	return &cp, from, nil
}

func (s *memJobStore) TransitionJob(guid string, attempt int64, fromStatuses []string, toStatus, reason string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transitionCalls++

	id, ok := s.byGUID[guid]
	if !ok {
		return false, nil
	}
	job := s.jobs[id]
	if job.Attempt != attempt {
		return false, nil
	}
	allowed := false
	for _, st := range fromStatuses {
		if job.Status == st {
			allowed = true
			break
		}
	}
	if !allowed {
		return false, nil
	}
	from := job.Status
	job.Status = toStatus
	if toStatus == types.JobError {
		job.LastError = reason
	}
	s.appendHistoryLocked(job.ID, guid, attempt, from, toStatus, reason)
	return true, nil
}

func (s *memJobStore) GetJobHistory(jobID int64, limit int) ([]data.JobStatusHistory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]data.JobStatusHistory, 0)
	for i := len(s.history) - 1; i >= 0; i-- {
		if s.history[i].JobID == jobID {
			out = append(out, s.history[i])
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *memJobStore) AdminSetJobStatus(id int64, status string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return data.ErrNotFound
	}
	from := job.Status
	job.Status = status
	s.appendHistoryLocked(job.ID, job.GUID, job.Attempt, from, status, "admin status update")
	return nil
}

// UpdateEncodeProgressByID mirrors the production fenced monotonic SQL:
// the value is stored only when the generation matches, the job is active and
// the new value is not below the stored high-water mark.
func (s *memJobStore) UpdateEncodeProgressByID(encodeID int64, attempt int64, progress float64, speed string, fps float64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	enc, ok := s.encodes[encodeID]
	if !ok {
		return nil
	}
	job := s.jobs[enc.JobID]
	applied := false
	record := progressWrite{Attempt: attempt, Progress: progress, Status: job.Status}

	if job != nil && job.Attempt == attempt && types.IsActive(job.Status) && progress >= enc.Progress.Float64 {
		enc.Progress = types.NullFloat64{NullFloat64: sql.NullFloat64{Float64: progress, Valid: true}}
		if speed != "" {
			enc.Speed = types.NullString{NullString: sql.NullString{String: speed, Valid: true}}
		}
		if fps != 0 {
			enc.FPS = types.NullFloat64{NullFloat64: sql.NullFloat64{Float64: fps, Valid: true}}
		}
		applied = true
	}
	record.Applied = applied
	s.progress[encodeID] = append(s.progress[encodeID], record)
	return nil
}

func (s *memJobStore) appendHistoryLocked(jobID int64, guid string, attempt int64, from, to, reason string) {
	h := data.JobStatusHistory{
		JobID: jobID, GUID: guid, Attempt: attempt,
		ToStatus: to, CreatedAt: time.Now().Format(time.RFC3339),
	}
	if from != "" {
		h.FromStatus = types.NullString{NullString: sql.NullString{String: from, Valid: true}}
	}
	if reason != "" {
		h.Reason = types.NullString{NullString: sql.NullString{String: reason, Valid: true}}
	}
	s.history = append(s.history, h)
}

// statusSnapshot returns the current status for a guid (test helper).
func (s *memJobStore) statusSnapshot(guid string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.jobs[s.byGUID[guid]].Status
}

func (s *memJobStore) rowCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.jobs)
}

func (s *memJobStore) historyJSON(guid string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, _ := json.Marshal(s.history)
	return string(b)
}
