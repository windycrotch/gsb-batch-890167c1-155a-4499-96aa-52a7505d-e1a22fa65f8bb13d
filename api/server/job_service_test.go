package server

import (
	"errors"
	"net/http"
	"testing"

	"github.com/alfg/openencoder/api/types"
)

func TestCreateJobPersistsAndEnqueuesGenerationZero(t *testing.T) {
	store := newMemJobStore()
	q := newMemQueue()
	svc := &JobService{Store: store, Queue: q}

	job, err := svc.Create(CreateJobRequest{
		Preset:      "h264_baseline",
		Source:      "s3://bucket/in.mp4",
		Destination: "s3://bucket/out/",
	})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if job.GUID == "" || job.ID == 0 {
		t.Fatalf("created job missing identity: %+v", job)
	}
	if job.Status != types.JobQueued || job.Attempt != 0 {
		t.Fatalf("new job must be queued at attempt 0, got status=%q attempt=%d", job.Status, job.Attempt)
	}
	if job.EncodeID == 0 {
		t.Fatal("encode row must be created and linked")
	}
	if store.rowCount() != 1 {
		t.Fatalf("expected exactly one job row, got %d", store.rowCount())
	}
	if len(q.enqueued) != 1 {
		t.Fatalf("expected exactly one queue message, got %d", len(q.enqueued))
	}
	msg := q.enqueued[0]
	if msg.GUID != job.GUID || msg.Attempt != 0 || msg.Preset != job.Preset ||
		msg.Source != job.Source || msg.Destination != job.Destination {
		t.Fatalf("queue message does not match the persisted job: %+v vs %+v", msg, job)
	}

	// The HTTP handler returns 201 with the job.
	useMemService(t, store, q)
	w := callJobHandler(t, createJobHandler, "", RoleAdmin)
	// createJobHandler reads the JSON body; callJobHandler sends no body, so
	// binding fails with 400. The service-level assertions above cover the
	// success path; here we only assert the handler is wired and rejects an
	// empty payload as a bad request.
	if w.Code != http.StatusBadRequest {
		t.Fatalf("create with empty body status = %d, want 400", w.Code)
	}
}

func TestCreateQueueFailureCompensatesToError(t *testing.T) {
	store := newMemJobStore()
	q := &memQueue{fail: true}
	svc := &JobService{Store: store, Queue: q}

	_, err := svc.Create(CreateJobRequest{Preset: "p", Source: "s", Destination: "d"})
	if !errors.Is(err, ErrQueueUnavailable) {
		t.Fatalf("Create error = %v, want ErrQueueUnavailable", err)
	}
	// The persisted row is moved to the restartable error state instead of
	// lingering as a queued ghost with no message.
	jobs, _ := store.ListJobs(0, 10)
	if len(*jobs) != 1 {
		t.Fatalf("expected one job row, got %d", len(*jobs))
	}
	if (*jobs)[0].Status != types.JobError {
		t.Fatalf("compensated status = %q, want error", (*jobs)[0].Status)
	}
	if len(q.enqueued) != 0 {
		t.Fatal("failed enqueue must not record a message")
	}
}

func TestJobHandlersAuthorizationAndValidation(t *testing.T) {
	store := newMemJobStore()
	q := newMemQueue()
	useMemService(t, store, q)
	store.seed(1, "auth-job", types.JobEncoding, 0)

	// Guest role is rejected by cancel and restart.
	if w := callJobHandler(t, cancelJobByIDHandler, "1", RoleGuest); w.Code != http.StatusUnauthorized {
		t.Fatalf("guest cancel status = %d, want 401", w.Code)
	}
	if w := callJobHandler(t, restartJobByIDHandler, "1", RoleGuest); w.Code != http.StatusUnauthorized {
		t.Fatalf("guest restart status = %d, want 401", w.Code)
	}
	// Operator role is allowed through the role check.
	if w := callJobHandler(t, cancelJobByIDHandler, "1", RoleOperator); w.Code != http.StatusOK {
		t.Fatalf("operator cancel status = %d, want 200", w.Code)
	}

	// Malformed ids are 400 before any store access.
	if w := callJobHandler(t, cancelJobByIDHandler, "not-an-int", RoleAdmin); w.Code != http.StatusBadRequest {
		t.Fatalf("invalid id cancel status = %d, want 400", w.Code)
	}
	if w := callJobHandler(t, restartJobByIDHandler, "-3", RoleAdmin); w.Code != http.StatusBadRequest {
		t.Fatalf("negative id restart status = %d, want 400", w.Code)
	}

	// Missing job is 404.
	if w := callJobHandler(t, cancelJobByIDHandler, "404", RoleAdmin); w.Code != http.StatusNotFound {
		t.Fatalf("missing cancel status = %d, want 404", w.Code)
	}
	if w := callJobHandler(t, restartJobByIDHandler, "404", RoleAdmin); w.Code != http.StatusNotFound {
		t.Fatalf("missing restart status = %d, want 404", w.Code)
	}
}

func TestCancelOnTerminalCompletedReturnsConflict(t *testing.T) {
	store := newMemJobStore()
	q := newMemQueue()
	useMemService(t, store, q)
	store.seed(5, "completed-job", types.JobCompleted, 1)

	w := callJobHandler(t, cancelJobByIDHandler, "5", RoleAdmin)
	if w.Code != http.StatusConflict {
		t.Fatalf("cancel completed status = %d, want 409; body=%s", w.Code, w.Body.String())
	}
	body := decodeBody(t, w)
	if body["job_status"] != types.JobCompleted {
		t.Fatalf("conflict body job_status = %v", body["job_status"])
	}
}
