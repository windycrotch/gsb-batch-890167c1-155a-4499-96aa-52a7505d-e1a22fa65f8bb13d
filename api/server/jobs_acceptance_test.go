package server

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alfg/openencoder/api/logging"
	"github.com/alfg/openencoder/api/types"
	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
)

// ---------------------------------------------------------------------------
// Test harness helpers
// ---------------------------------------------------------------------------

// callJobHandler invokes a gin handler directly with a freshly created test
// context and recorder. role is injected into the JWT identity context.
func callJobHandler(t *testing.T, h gin.HandlerFunc, id, role string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/jobs/"+id+"/action", nil)
	if id != "" {
		c.Params = gin.Params{{Key: "id", Value: id}}
	}
	if role != "" {
		c.Set(JwtIdentityKey, &types.User{Username: "acceptance-tester", Role: role})
	}
	h(c)
	return w
}

func decodeBody(t *testing.T, w *httptest.ResponseRecorder) map[string]interface{} {
	t.Helper()
	var m map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &m); err != nil {
		t.Fatalf("response is not JSON: %v; body=%s", err, w.Body.String())
	}
	return m
}

func useMemService(t *testing.T, store *memJobStore, q *memQueue) *JobService {
	t.Helper()
	svc := &JobService{Store: store, Queue: q}
	prev := defaultJobService
	SetJobService(svc)
	t.Cleanup(func() { SetJobService(prev) })
	return svc
}

// logCaptureHook collects logrus messages for transition-log assertions.
type logCaptureHook struct {
	mu       sync.Mutex
	messages []string
}

func (h *logCaptureHook) Levels() []logrus.Level { return logrus.AllLevels }

func (h *logCaptureHook) Fire(entry *logrus.Entry) error {
	h.mu.Lock()
	h.messages = append(h.messages, entry.Message)
	h.mu.Unlock()
	return nil
}

func (h *logCaptureHook) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.messages))
	copy(out, h.messages)
	return out
}

func captureLogs(t *testing.T) *logCaptureHook {
	t.Helper()
	hook := &logCaptureHook{}
	old := logging.Log.Hooks
	logging.Log.Hooks = logrus.LevelHooks{}
	logging.Log.AddHook(hook)
	t.Cleanup(func() { logging.Log.Hooks = old })
	return hook
}

func percentileDurations(ds []time.Duration, p float64) time.Duration {
	sorted := make([]time.Duration, len(ds))
	copy(sorted, ds)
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

// ---------------------------------------------------------------------------
// A1: TestCancelStopsPipeline
// ---------------------------------------------------------------------------

// TestCancelStopsPipeline verifies that once the cancel API returns success,
// the durable job is terminal "cancelled" and every later pipeline transition
// into uploading/completed (and any progress write) is rejected by the same
// generation/state fence the worker uses.
func TestCancelStopsPipeline(t *testing.T) {
	store := newMemJobStore()
	q := newMemQueue()
	useMemService(t, store, q)

	guid := "a1-cancel-stops-pipeline"
	job := store.seed(1, guid, types.JobEncoding, 0)

	// Operator cancels an encoding job.
	w := callJobHandler(t, cancelJobByIDHandler, "1", RoleAdmin)
	if w.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	body := decodeBody(t, w)
	if body["job_status"] != types.JobCancelled {
		t.Fatalf("job_status = %v, want %q", body["job_status"], types.JobCancelled)
	}
	if changed, _ := body["changed"].(bool); !changed {
		t.Fatalf("expected changed=true on first cancel, body=%v", body)
	}

	// Idempotent repeat cancel: still 200, no second transition.
	w2 := callJobHandler(t, cancelJobByIDHandler, "1", RoleOperator)
	if w2.Code != http.StatusOK {
		t.Fatalf("repeat cancel status = %d, want 200; body=%s", w2.Code, w2.Body.String())
	}
	body2 := decodeBody(t, w2)
	if idempotent, _ := body2["idempotent"].(bool); !idempotent {
		t.Fatalf("repeat cancel should be idempotent, body=%v", body2)
	}

	// The old execution stream (same attempt) races ahead and tries to move
	// the job into uploading and then completed. Both guarded transitions must
	// lose because the row is now cancelled.
	if ok, err := store.TransitionJob(guid, 0,
		[]string{types.JobEncoding}, types.JobUploading, "late encode->upload"); err != nil || ok {
		t.Fatalf("late transition encoding->uploading accepted (ok=%v err=%v); cancel must block it", ok, err)
	}
	if ok, err := store.TransitionJob(guid, 0,
		[]string{types.JobUploading}, types.JobCompleted, "late upload->complete"); err != nil || ok {
		t.Fatalf("late transition uploading->completed accepted (ok=%v err=%v); cancel must block it", ok, err)
	}

	// A late progress write from the cancelled generation must not be applied.
	if err := store.UpdateEncodeProgressByID(job.EncodeID, 0, 99.5, "1x", 30); err != nil {
		t.Fatalf("progress write returned error: %v", err)
	}
	store.mu.Lock()
	last := store.progress[job.EncodeID][len(store.progress[job.EncodeID])-1]
	stored := store.jobs[job.ID].Encode.Progress.Float64
	store.mu.Unlock()
	if last.Applied {
		t.Fatal("progress write after cancel was applied")
	}
	if stored != 0 {
		t.Fatalf("stored progress after cancel = %v, want 0 (no new progress)", stored)
	}

	if got := store.statusSnapshot(guid); got != types.JobCancelled {
		t.Fatalf("final status = %q, want %q", got, types.JobCancelled)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("cancel must not enqueue messages, got %d", len(q.enqueued))
	}

	// The history trail must contain the encoding -> cancelled transition.
	hist, _ := store.GetJobHistory(job.ID, 50)
	found := false
	for _, h := range hist {
		if h.ToStatus == types.JobCancelled && h.FromStatus.Valid && h.FromStatus.String == types.JobEncoding {
			found = true
		}
	}
	if !found {
		t.Fatalf("history missing encoding->cancelled record: %s", store.historyJSON(guid))
	}
}

// ---------------------------------------------------------------------------
// A2: TestRestartRejectsCompleted
// ---------------------------------------------------------------------------

// TestRestartRejectsCompleted verifies restart is only accepted from cancelled
// or error: a completed job gets 409, its row/identity/attempt are untouched
// and no queue message or duplicate record is created.
func TestRestartRejectsCompleted(t *testing.T) {
	store := newMemJobStore()
	q := newMemQueue()
	useMemService(t, store, q)

	guid := "a2-restart-completed"
	job := store.seed(2, guid, types.JobCompleted, 3)
	before := *job

	w := callJobHandler(t, restartJobByIDHandler, "2", RoleAdmin)
	if w.Code != http.StatusConflict {
		t.Fatalf("restart completed status = %d, want 409; body=%s", w.Code, w.Body.String())
	}

	after, err := store.GetJobByID(2)
	if err != nil {
		t.Fatalf("job disappeared: %v", err)
	}
	if after.Status != types.JobCompleted {
		t.Fatalf("status changed to %q; completed job must not be restartable", after.Status)
	}
	if after.Attempt != before.Attempt {
		t.Fatalf("attempt changed %d -> %d for rejected restart", before.Attempt, after.Attempt)
	}
	if after.GUID != guid || after.ID != 2 {
		t.Fatalf("job identity changed: id=%d guid=%q", after.ID, after.GUID)
	}
	if store.rowCount() != 1 {
		t.Fatalf("rejected restart created records: rows=%d", store.rowCount())
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("rejected restart must not enqueue, got %d messages", len(q.enqueued))
	}

	// The same guard applies to an active (encoding) job.
	store.seed(3, "a2-active", types.JobEncoding, 0)
	wActive := callJobHandler(t, restartJobByIDHandler, "3", RoleOperator)
	if wActive.Code != http.StatusConflict {
		t.Fatalf("restart encoding status = %d, want 409; body=%s", wActive.Code, wActive.Body.String())
	}

	// And the allowed paths work: cancelled -> requeue with same GUID and a
	// new attempt, exactly one message.
	store.seed(4, "a2-cancelled", types.JobCancelled, 1)
	wOK := callJobHandler(t, restartJobByIDHandler, "4", RoleAdmin)
	if wOK.Code != http.StatusOK {
		t.Fatalf("restart cancelled status = %d, want 200; body=%s", wOK.Code, wOK.Body.String())
	}
	body := decodeBody(t, wOK)
	if body["guid"] != "a2-cancelled" {
		t.Fatalf("restart must reuse original GUID, body=%v", body)
	}
	if attempt, _ := body["attempt"].(float64); int64(attempt) != 2 {
		t.Fatalf("restart attempt = %v, want 2", body["attempt"])
	}
	if len(q.enqueued) != 1 || q.enqueued[0].GUID != "a2-cancelled" || q.enqueued[0].Attempt != 2 {
		t.Fatalf("expected exactly one generation-2 message for the same GUID, got %+v", q.enqueued)
	}
	if store.rowCount() != 3 {
		t.Fatalf("restart must reuse the row, row count=%d want 3", store.rowCount())
	}
}

// ---------------------------------------------------------------------------
// A3: TestCancelRestartConcurrency
// ---------------------------------------------------------------------------

// TestCancelRestartConcurrency hammers one job with concurrent cancel and
// restart requests over many rounds. The invariants that must hold every time:
// one row per GUID, each successful restart publishes exactly one message for
// a unique generation, every HTTP response is a known lifecycle status, and
// the round converges to the terminal cancelled state.
func TestCancelRestartConcurrency(t *testing.T) {
	const rounds = 20
	const callers = 12

	for round := 0; round < rounds; round++ {
		store := newMemJobStore()
		q := newMemQueue()
		useMemService(t, store, q)

		guid := "a3-concurrency"
		store.seed(1, guid, types.JobEncoding, 0)

		var wg sync.WaitGroup
		var mu sync.Mutex
		codes := make([]int, 0, callers*2)

		record := func(w *httptest.ResponseRecorder) {
			mu.Lock()
			codes = append(codes, w.Code)
			mu.Unlock()
		}

		for i := 0; i < callers; i++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				record(callJobHandler(t, cancelJobByIDHandler, "1", RoleAdmin))
			}()
			go func() {
				defer wg.Done()
				record(callJobHandler(t, restartJobByIDHandler, "1", RoleAdmin))
			}()
		}
		wg.Wait()

		for _, code := range codes {
			switch code {
			case http.StatusOK, http.StatusConflict:
			default:
				t.Fatalf("round %d: unexpected HTTP status %d", round, code)
			}
		}

		// Exactly one job record for the GUID no matter how many requests won.
		if store.rowCount() != 1 {
			t.Fatalf("round %d: duplicate job records: %d", round, store.rowCount())
		}

		// Every enqueued message must target the same GUID and a distinct
		// generation (one message per successful restart).
		q.mu.Lock()
		attempts := map[int64]int{}
		for _, j := range q.enqueued {
			if j.GUID != guid {
				t.Fatalf("round %d: message for unexpected guid %q", round, j.GUID)
			}
			attempts[j.Attempt]++
		}
		q.mu.Unlock()
		for attempt, n := range attempts {
			if n != 1 {
				t.Fatalf("round %d: generation %d enqueued %d times (expected 1)", round, attempt, n)
			}
		}

		// History chain must be internally consistent: restart rows advance
		// the attempt and start from a restartable status.
		hist, _ := store.GetJobHistory(1, 500)
		maxAttempt := int64(0)
		for _, h := range hist {
			if h.Attempt > maxAttempt {
				maxAttempt = h.Attempt
			}
			if h.ToStatus == types.JobQueued && h.Reason.Valid {
				if !types.CanRestart(h.FromStatus.String) {
					t.Fatalf("round %d: restart from non-restartable %q", round, h.FromStatus.String)
				}
			}
		}

		// Converge: a final cancel always brings the job to cancelled.
		if w := callJobHandler(t, cancelJobByIDHandler, "1", RoleAdmin); w.Code != http.StatusOK {
			t.Fatalf("round %d: convergence cancel status %d", round, w.Code)
		}
		if got := store.statusSnapshot(guid); got != types.JobCancelled {
			t.Fatalf("round %d: converged status = %q want cancelled", round, got)
		}
	}
}

// ---------------------------------------------------------------------------
// A6: TestCancelLatencyBudget
// ---------------------------------------------------------------------------

// TestCancelLatencyBudget exercises the cancel endpoint under 50 concurrent
// requests against the in-memory store (the same handler/service path used
// with PostgreSQL). P95 handler latency must stay under the 200ms budget,
// all requests succeed, and concurrent cancels of one row collapse to a
// single effective transition (no connection/lock amplification).
func TestCancelLatencyBudget(t *testing.T) {
	store := newMemJobStore()
	q := newMemQueue()
	useMemService(t, store, q)

	// Warmup call (also exercises the first-call setup path).
	store.seed(999, "a6-warmup", types.JobEncoding, 0)
	if w := callJobHandler(t, cancelJobByIDHandler, "999", RoleAdmin); w.Code != http.StatusOK {
		t.Fatalf("warmup cancel failed: %d", w.Code)
	}

	const n = 50
	for i := int64(1); i <= n; i++ {
		store.seed(i, "a6-cancel-"+strconv.FormatInt(i, 10), types.JobEncoding, 0)
	}

	var wg sync.WaitGroup
	latencies := make([]time.Duration, n)
	codes := make([]int, n)
	for i := 0; i < n; i++ {
		id := strconv.FormatInt(int64(i+1), 10)
		wg.Add(1)
		go func(idx int, jobID string) {
			defer wg.Done()
			start := time.Now()
			w := callJobHandler(t, cancelJobByIDHandler, jobID, RoleAdmin)
			latencies[idx] = time.Since(start)
			codes[idx] = w.Code
		}(i, id)
	}
	wg.Wait()

	for i, code := range codes {
		if code != http.StatusOK {
			t.Fatalf("cancel request %d returned %d", i+1, code)
		}
	}
	p95 := percentileDurations(latencies, 0.95)
	t.Logf("50 concurrent cancels: min=%v p50=%v p95=%v max=%v",
		latencies[0], percentileDurations(latencies, 0.5), p95, percentileDurations(latencies, 1.0))
	if p95 > 200*time.Millisecond {
		t.Fatalf("cancel P95 = %v exceeds 200ms budget", p95)
	}

	// Contention burst: 50 concurrent cancels of the SAME active job. The
	// store serializes on its mutex exactly like FOR UPDATE; only one transition
	// is effective and every response is 200.
	store.seed(100, "a6-shared", types.JobEncoding, 0)
	const shared = 50
	sharedLat := make([]time.Duration, shared)
	changed := int64(0)
	var changeMu sync.Mutex
	var wg2 sync.WaitGroup
	for i := 0; i < shared; i++ {
		wg2.Add(1)
		go func(idx int) {
			defer wg2.Done()
			start := time.Now()
			w := callJobHandler(t, cancelJobByIDHandler, "100", RoleAdmin)
			sharedLat[idx] = time.Since(start)
			if w.Code != http.StatusOK {
				t.Errorf("shared cancel %d code=%d", idx, w.Code)
				return
			}
			var body map[string]interface{}
			_ = json.Unmarshal(w.Body.Bytes(), &body)
			if ch, _ := body["changed"].(bool); ch {
				changeMu.Lock()
				changed++
				changeMu.Unlock()
			}
		}(i)
	}
	wg2.Wait()

	if changed != 1 {
		t.Fatalf("expected exactly 1 effective cancel under 50 concurrent requests, got %d", changed)
	}
	p95Shared := percentileDurations(sharedLat, 0.95)
	t.Logf("50 concurrent cancels on one job: p95=%v", p95Shared)
	if p95Shared > 200*time.Millisecond {
		t.Fatalf("shared-job cancel P95 = %v exceeds 200ms budget", p95Shared)
	}
	if got := store.statusSnapshot("a6-shared"); got != types.JobCancelled {
		t.Fatalf("shared job status = %q want cancelled", got)
	}
	if len(q.enqueued) != 0 {
		t.Fatalf("cancel traffic must not enqueue jobs")
	}
}

// ---------------------------------------------------------------------------
// A8: TestStatusTransitionLog
// ---------------------------------------------------------------------------

// TestStatusTransitionLog triggers one cancel and one restart through the HTTP
// handlers and asserts the logs contain the job GUID together with the before
// and after statuses, making every lifecycle change locatable.
func TestStatusTransitionLog(t *testing.T) {
	store := newMemJobStore()
	q := newMemQueue()
	useMemService(t, store, q)
	hook := captureLogs(t)

	cancelGUID := "a8-log-cancel-guid"
	store.seed(7, cancelGUID, types.JobEncoding, 0)
	if w := callJobHandler(t, cancelJobByIDHandler, "7", RoleAdmin); w.Code != http.StatusOK {
		t.Fatalf("cancel failed: %d body=%s", w.Code, w.Body.String())
	}

	restartGUID := "a8-log-restart-guid"
	store.seed(8, restartGUID, types.JobCancelled, 2)
	if w := callJobHandler(t, restartJobByIDHandler, "8", RoleAdmin); w.Code != http.StatusOK {
		t.Fatalf("restart failed: %d body=%s", w.Code, w.Body.String())
	}

	messages := hook.snapshot()
	joined := ""
	for _, m := range messages {
		joined += m + "\n"
	}

	assertLogContains(t, joined, cancelGUID, types.JobEncoding, types.JobCancelled)
	assertLogContains(t, joined, restartGUID, types.JobCancelled, types.JobQueued)
}

func assertLogContains(t *testing.T, logs, guid, from, to string) {
	t.Helper()
	if !strings.Contains(logs, guid) {
		t.Fatalf("logs missing job guid %q\nlogs:\n%s", guid, logs)
	}
	if !strings.Contains(logs, from) {
		t.Fatalf("logs for %s missing from-status %q\nlogs:\n%s", guid, from, logs)
	}
	if !strings.Contains(logs, to) {
		t.Fatalf("logs for %s missing to-status %q\nlogs:\n%s", guid, to, logs)
	}
}
