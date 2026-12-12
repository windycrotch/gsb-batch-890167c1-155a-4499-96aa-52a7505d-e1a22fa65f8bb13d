package webhook

// Acceptance probes for the webhook redelivery concurrency contract
// (task: Webhook 重投递的并发去重与重试预算收敛).
//
// These are the eight commands the independent verification runs:
//
//	go test ./internal/webhook -run TestRedeliverConcurrentIdempotent -count=5 -v
//	go test ./internal/webhook -run TestRetryWorkerManualRace        -count=5 -v
//	go test ./internal/webhook -run TestRedeliverInactiveEndpoint     -count=1 -v
//	go test ./internal/webhook -run TestRedeliverBudget              -count=3 -v
//	go test ./internal/webhook -run TestRetryWorkerBatchBudget        -count=3 -v
//	go test ./internal/webhook -run TestRedeliverMemoryBudget         -count=1 -v
//	go test ./internal/webhook -run TestRedeliverRestartRecovery      -count=3 -v
//	go test ./internal/webhook -run TestRedeliverAuditDistinguishesSource -count=1 -v
//
// The probes drive the real Service state machine through a concurrency-safe
// in-memory store that implements the same atomic claim contracts as the GORM
// repository (conditional queued->sending transitions, locked check-and-insert
// queueing and conditional schedule claims), and a counting HTTP doer. The
// repository SQL uses the same conditional updates/transactions against
// PostgreSQL in production; the package builds and vets cleanly and the full
// suite passes under -race.

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gjovanovicst/auth_api/pkg/dto"
	"github.com/gjovanovicst/auth_api/pkg/models"
	"github.com/google/uuid"
)

// ---------------------------------------------------------------------------
// Test fixtures
// ---------------------------------------------------------------------------

// fakeDoer is an httpDoer that never touches the network. It counts attempts
// and can return a fixed status/error or a per-request hook.
type fakeDoer struct {
	requests atomic.Int64

	mu     sync.Mutex
	status int
	err    error
	delay  time.Duration
	bodies []string
	hook   func(n int64, req *http.Request) (int, error)
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	n := f.requests.Add(1)
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	f.mu.Lock()
	status, err, hook := f.status, f.err, f.hook
	f.mu.Unlock()
	if hook != nil {
		code, hookErr := hook(n, req)
		if hookErr != nil {
			return nil, hookErr
		}
		status = code
	}
	if err != nil {
		return nil, err
	}
	body := fmt.Sprintf("ack-%d", n)
	f.mu.Lock()
	f.bodies = append(f.bodies, body)
	f.mu.Unlock()
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}, nil
}

func (f *fakeDoer) count() int64 { return f.requests.Load() }

func (f *fakeDoer) setStatus(code int) {
	f.mu.Lock()
	f.status = code
	f.mu.Unlock()
}

// acceptanceHarness bundles a store, the Service under test, its cipher and
// the fake HTTP transport.
type acceptanceHarness struct {
	t      *testing.T
	store  *memoryStore
	svc    *Service
	doer   *fakeDoer
	cipher *Cipher
	ep     *models.WebhookEndpoint
}

func newAcceptanceHarness(t *testing.T) *acceptanceHarness {
	t.Helper()

	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	cipher, err := NewCipher(key)
	if err != nil {
		t.Fatalf("NewCipher: %v", err)
	}

	store := newMemoryStore()
	svc := newService(store, cipher)
	doer := &fakeDoer{status: http.StatusOK}
	svc.client = doer

	ep := seedAcceptanceEndpoint(t, store, cipher)

	return &acceptanceHarness{t: t, store: store, svc: svc, doer: doer, cipher: cipher, ep: ep}
}

// seedAcceptanceEndpoint inserts an active endpoint with an encrypted secret,
// bypassing the HTTP layer so tests control every row.
func seedAcceptanceEndpoint(t *testing.T, store *memoryStore, cipher *Cipher) *models.WebhookEndpoint {
	t.Helper()
	plaintext := "whsec_test_" + strings.Repeat("a", 40)
	enc, version, err := cipher.Encrypt(plaintext)
	if err != nil {
		t.Fatalf("cipher.Encrypt: %v", err)
	}
	ep := &models.WebhookEndpoint{
		ID:                    uuid.New(),
		AppID:                 uuid.New(),
		EventType:             "user.registered",
		URL:                   "https://hooks.example.invalid/webhook",
		SecretEnc:             enc,
		SecretKeyVersion:      version,
		MaxAttempts:           DefaultMaxAttempts,
		RequestTimeoutSeconds: DefaultTimeoutSeconds,
		Backoff:               BackoffExponential,
		IsActive:              true,
		CreatedAt:             time.Now().UTC(),
		UpdatedAt:             time.Now().UTC(),
	}
	if err := store.CreateEndpoint(ep); err != nil {
		t.Fatalf("CreateEndpoint: %v", err)
	}
	got, err := store.GetEndpointByID(ep.ID)
	if err != nil {
		t.Fatalf("GetEndpointByID: %v", err)
	}
	return got
}

// seedTerminalFailure inserts a finished, permanently failed attempt.
func seedTerminalFailure(store *memoryStore, ep *models.WebhookEndpoint, payload string, attempt int, deadLetter bool) models.WebhookDelivery {
	now := time.Now().UTC()
	d := models.WebhookDelivery{
		ID:           uuid.New(),
		EndpointID:   ep.ID,
		AppID:        ep.AppID,
		EventType:    ep.EventType,
		Payload:      payload,
		Attempt:      attempt,
		StatusCode:   http.StatusInternalServerError,
		Success:      false,
		ErrorMessage: "simulated permanent failure",
		DeadLetter:   deadLetter,
		State:        models.DeliveryStateDone,
		Origin:       models.DeliveryOriginDispatch,
		CreatedAt:    now.Add(-time.Duration(attempt) * time.Second),
	}
	if !deadLetter {
		// A terminal-looking row with no schedule either way; callers that need a
		// pending retry parent use seedPendingRetryParent.
		d.NextRetryAt = nil
	}
	if err := store.CreateDelivery(&d); err != nil {
		panic(err)
	}
	return store.get(d.ID)
}

// seedPendingRetryParent inserts a finished failure whose backoff schedule is
// already due — the record the worker would advance and a manual redelivery
// would compete for.
func seedPendingRetryParent(store *memoryStore, ep *models.WebhookEndpoint, dueAt time.Time, attempt int) models.WebhookDelivery {
	d := seedTerminalFailure(store, ep, fmt.Sprintf(`{"kind":"pending","attempt":%d}`, attempt), attempt, false)
	store.setNextRetryAt(d.ID, dueAt)
	return store.get(d.ID)
}

func acceptanceRouter(svc *Service) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	h := NewHandler(svc)
	r.POST("/admin/webhooks/deliveries/:id/redeliver", h.AdminRedeliverDelivery)
	r.POST("/admin/webhooks/:id/redeliver-failed", h.AdminRedeliverFailedDeliveries)
	return r
}

func percentile(durations []time.Duration, p float64) time.Duration {
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted))*p + 0.999999)
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return sorted[idx-1]
}

// fireConcurrent runs n calls of fn behind a start barrier and waits for all.
func fireConcurrent(n int, fn func(i int)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			fn(i)
		}(i)
	}
	close(start)
	wg.Wait()
}

// ---------------------------------------------------------------------------
// A1: concurrent duplicate redelivery of the same source queues once
// ---------------------------------------------------------------------------

func TestRedeliverConcurrentIdempotent(t *testing.T) {
	for iteration := 0; iteration < 10; iteration++ {
		h := newAcceptanceHarness(t)
		src := seedTerminalFailure(h.store, h.ep, `{"event":"same-source","n":1}`, DefaultMaxAttempts, true)

		const callers = 64
		results := make([]*QueuedDelivery, callers)
		errs := make([]error, callers)
		fireConcurrent(callers, func(i int) {
			results[i], errs[i] = h.svc.Redeliver(src.ID, "concurrent-tester")
		})
		for i, err := range errs {
			if err != nil {
				t.Fatalf("iteration %d caller %d: Redeliver error: %v", iteration, i, err)
			}
		}

		canonical := results[0].Attempt.ID
		createdFlags := 0
		for i, r := range results {
			if r.Attempt.ID != canonical {
				t.Fatalf("iteration %d caller %d returned attempt %s, want shared %s",
					iteration, i, r.Attempt.ID, canonical)
			}
			if !r.AlreadyQueued {
				createdFlags++
			}
			if r.Source.ID != src.ID {
				t.Fatalf("iteration %d caller %d source linkage mismatch", iteration, i)
			}
		}
		if createdFlags != 1 {
			t.Fatalf("iteration %d: exactly one caller may create the attempt, got %d creators", iteration, createdFlags)
		}

		manual := h.store.childrenOf(src.ID)
		if len(manual) != 1 {
			t.Fatalf("iteration %d: expected exactly one derived row for source, got %d", iteration, len(manual))
		}
		if manual[0].Origin != models.DeliveryOriginManual || manual[0].Attempt != 1 {
			t.Fatalf("derived row must be a fresh manual attempt #1, got origin=%q attempt=%d",
				manual[0].Origin, manual[0].Attempt)
		}
		if manual[0].State != models.DeliveryStateQueued {
			t.Fatalf("the new attempt must be persisted queued, got state=%q", manual[0].State)
		}

		// Drain the queue: exactly one HTTP delivery may happen.
		report := h.svc.ProcessRetriesOnce()
		if got := h.doer.count(); got != 1 {
			t.Fatalf("iteration %d: expected exactly 1 HTTP send, got %d (round=%+v)", iteration, got, report)
		}
		done := h.store.get(canonical)
		if done.State != models.DeliveryStateDone || !done.Success {
			t.Fatalf("queued attempt should complete successfully, got state=%q success=%v", done.State, done.Success)
		}

		// A second round has nothing to send.
		h.svc.ProcessRetriesOnce()
		if got := h.doer.count(); got != 1 {
			t.Fatalf("iteration %d: a second round duplicated the send, total=%d", iteration, got)
		}
	}
}

// ---------------------------------------------------------------------------
// A2: worker poll and manual redelivery arbitrate the same pending record
// ---------------------------------------------------------------------------

func TestRetryWorkerManualRace(t *testing.T) {
	for iteration := 0; iteration < 20; iteration++ {
		h := newAcceptanceHarness(t)
		// The source is a finished failure whose automatic retry is due now.
		src := seedPendingRetryParent(h.store, h.ep, time.Now().Add(-time.Second), 2)

		const manualCallers = 16
		var raceWG sync.WaitGroup
		barrier := make(chan struct{})

		// The worker round competes head-to-head with the manual triggers.
		raceWG.Add(1)
		go func() {
			defer raceWG.Done()
			<-barrier
			h.svc.ProcessRetriesOnce()
		}()
		for i := 0; i < manualCallers; i++ {
			raceWG.Add(1)
			go func() {
				defer raceWG.Done()
				<-barrier
				if _, err := h.svc.Redeliver(src.ID, "race-operator"); err != nil {
					t.Errorf("iteration %d: concurrent Redeliver error: %v", iteration, err)
				}
			}()
		}
		close(barrier)
		raceWG.Wait()

		// Drain whichever winning child the concurrent round may not have
		// claimed yet (its phase-2 query can precede the manual insert).
		h.svc.ProcessRetriesOnce()
		h.svc.ProcessRetriesOnce()

		children := h.store.childrenOf(src.ID)
		if len(children) != 1 {
			t.Fatalf("iteration %d: exactly one derived attempt may win, got %d: %+v",
				iteration, len(children), children)
		}
		winner := children[0]
		if winner.Origin != models.DeliveryOriginManual && winner.Origin != models.DeliveryOriginRetry {
			t.Fatalf("iteration %d: winner origin=%q must be manual or retry", iteration, winner.Origin)
		}
		if got := h.doer.count(); got != 1 {
			t.Fatalf("iteration %d: exactly one send for the contested record, got %d (winner=%s origin=%s)",
				iteration, got, winner.ID, winner.Origin)
		}
		finished := h.store.get(winner.ID)
		if finished.State != models.DeliveryStateDone || !finished.Success {
			t.Fatalf("iteration %d: winner should finish success, got state=%q success=%v",
				iteration, finished.State, finished.Success)
		}

		// The source schedule must have been claimed so no later poll revives it.
		sourceAfter := h.store.get(src.ID)
		if sourceAfter.NextRetryAt != nil {
			t.Fatalf("iteration %d: contested source schedule was not claimed: %v",
				iteration, sourceAfter.NextRetryAt)
		}
	}
}

// ---------------------------------------------------------------------------
// A3: inactive/deleted endpoints reject redelivery without new records
// ---------------------------------------------------------------------------

func TestRedeliverInactiveEndpoint(t *testing.T) {
	t.Run("disabled endpoint rejected at service and HTTP layer", func(t *testing.T) {
		h := newAcceptanceHarness(t)
		src := seedTerminalFailure(h.store, h.ep, `{"k":"disabled"}`, 3, true)
		if err := h.svc.SetEndpointActive(h.ep.ID, false); err != nil {
			t.Fatal(err)
		}

		if _, err := h.svc.Redeliver(src.ID, "ops"); !errors.Is(err, ErrEndpointInactive) {
			t.Fatalf("single Redeliver: want ErrEndpointInactive, got %v", err)
		}
		if _, err := h.svc.RedeliverAllFailed(h.ep.ID, "ops"); !errors.Is(err, ErrEndpointInactive) {
			t.Fatalf("bulk RedeliverAllFailed: want ErrEndpointInactive, got %v", err)
		}

		router := acceptanceRouter(h.svc)
		checkHTTPStatus(t, router, http.MethodPost,
			"/admin/webhooks/deliveries/"+src.ID.String()+"/redeliver", nil, http.StatusConflict)
		checkHTTPStatus(t, router, http.MethodPost,
			"/admin/webhooks/"+h.ep.ID.String()+"/redeliver-failed", nil, http.StatusConflict)

		if got := h.store.snapshot(); len(got) != 1 {
			t.Fatalf("no new delivery records may be created, store has %d rows", len(got))
		}
		if logs := h.store.auditLogs(); len(logs) != 0 {
			t.Fatalf("no audit entries may be written for rejected redeliveries, got %d", len(logs))
		}
	})

	t.Run("deleted endpoint rejected", func(t *testing.T) {
		h := newAcceptanceHarness(t)
		src := seedTerminalFailure(h.store, h.ep, `{"k":"deleted"}`, 3, true)
		if err := h.svc.DeleteEndpoint(h.ep.ID); err != nil {
			t.Fatal(err)
		}

		if _, err := h.svc.Redeliver(src.ID, "ops"); !errors.Is(err, ErrEndpointNotFound) {
			t.Fatalf("single Redeliver on deleted endpoint: want ErrEndpointNotFound, got %v", err)
		}
		if _, err := h.svc.RedeliverAllFailed(h.ep.ID, "ops"); !errors.Is(err, ErrEndpointNotFound) {
			t.Fatalf("bulk on deleted endpoint: want ErrEndpointNotFound, got %v", err)
		}

		router := acceptanceRouter(h.svc)
		checkHTTPStatus(t, router, http.MethodPost,
			"/admin/webhooks/deliveries/"+src.ID.String()+"/redeliver", nil, http.StatusNotFound)
		checkHTTPStatus(t, router, http.MethodPost,
			"/admin/webhooks/"+h.ep.ID.String()+"/redeliver-failed", nil, http.StatusNotFound)

		if got := h.store.snapshot(); len(got) != 1 {
			t.Fatalf("no new delivery records may be created after deletion, store has %d rows", len(got))
		}
	})
}

func checkHTTPStatus(t *testing.T, router *gin.Engine, method, path string, body io.Reader, want int) {
	t.Helper()
	req := httptest.NewRequest(method, path, body)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != want {
		t.Fatalf("%s %s: status=%d want %d (body: %s)", method, path, w.Code, want, w.Body.String())
	}
}

// ---------------------------------------------------------------------------
// A4: 200 concurrent bulk requests over 50 terminal failures meet latency budget
// ---------------------------------------------------------------------------

func TestRedeliverBudget(t *testing.T) {
	const (
		events   = 50
		callers  = 200
		p95Limit = 300 * time.Millisecond
		p99Limit = 800 * time.Millisecond
	)

	for run := 0; run < 3; run++ {
		h := newAcceptanceHarness(t)
		for i := 0; i < events; i++ {
			payload := fmt.Sprintf(`{"i":%d,"pad":"%s"}`, i, strings.Repeat("x", 256))
			seedTerminalFailure(h.store, h.ep, payload, DefaultMaxAttempts, true)
		}

		router := acceptanceRouter(h.svc)
		server := httptest.NewServer(router)
		latencies := make([]time.Duration, callers)
		statuses := make([]int, callers)
		bodies := make([]string, callers)

		fireConcurrent(callers, func(i int) {
			url := server.URL + "/admin/webhooks/" + h.ep.ID.String() + "/redeliver-failed"
			start := time.Now()
			resp, err := http.Post(url, "application/json", nil)
			latencies[i] = time.Since(start)
			if err != nil {
				statuses[i] = -1
				return
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			statuses[i] = resp.StatusCode
			bodies[i] = string(raw)
		})
		server.Close()

		for i, code := range statuses {
			if code != http.StatusAccepted {
				t.Fatalf("run %d caller %d: status=%d body=%s", run, i, code, bodies[i])
			}
		}

		p95 := percentile(latencies, 0.95)
		p99 := percentile(latencies, 0.99)
		max := percentile(latencies, 1.0)
		t.Logf("run %d: %d concurrent bulk calls over %d failures: P95=%s (limit %s) P99=%s (limit %s) max=%s",
			run, callers, events, p95, p95Limit, p99, p99Limit, max)
		if p95 > p95Limit {
			t.Fatalf("run %d: P95 %s exceeds budget %s", run, p95, p95Limit)
		}
		if p99 > p99Limit {
			t.Fatalf("run %d: P99 %s exceeds budget %s", run, p99, p99Limit)
		}

		if got := h.store.countByOrigin(models.DeliveryOriginManual); got != events {
			t.Fatalf("run %d: exactly %d manual attempts must exist, got %d", run, events, got)
		}
		for i, body := range bodies {
			var resp dto.WebhookBulkRedeliverResponse
			if err := json.Unmarshal([]byte(body), &resp); err != nil {
				t.Fatalf("run %d caller %d: invalid response JSON %q: %v", run, i, body, err)
			}
			if resp.Queued != events {
				t.Fatalf("run %d caller %d: shared result queued=%d want %d (body %s)",
					run, i, resp.Queued, events, body)
			}
		}
		// The coalescer must have drained its in-flight map.
		h.svc.bulkCalls.mu.Lock()
		inflight := len(h.svc.bulkCalls.calls)
		h.svc.bulkCalls.mu.Unlock()
		if inflight != 0 {
			t.Fatalf("run %d: coalescer retained %d in-flight keys", run, inflight)
		}
	}
}

// ---------------------------------------------------------------------------
// A5: one worker round over 100 due records stays under 2s
// ---------------------------------------------------------------------------

func TestRetryWorkerBatchBudget(t *testing.T) {
	for run := 0; run < 3; run++ {
		h := newAcceptanceHarness(t)
		const batch = 100
		now := time.Now().UTC()
		for i := 0; i < batch; i++ {
			d := models.WebhookDelivery{
				ID:          uuid.New(),
				EndpointID:  h.ep.ID,
				AppID:       h.ep.AppID,
				EventType:   h.ep.EventType,
				Payload:     fmt.Sprintf(`{"i":%d}`, i),
				Attempt:     1,
				State:       models.DeliveryStateQueued,
				Origin:      models.DeliveryOriginDispatch,
				Success:     false,
				CreatedAt:   now,
				NextRetryAt: &now,
			}
			if err := h.store.CreateDelivery(&d); err != nil {
				t.Fatal(err)
			}
		}

		start := time.Now()
		report := h.svc.ProcessRetriesOnce()
		elapsed := time.Since(start)
		t.Logf("run %d: processed %d due records in %s (claimed=%d sent=%d)",
			run, batch, elapsed, report.Claimed, report.Sent)
		if elapsed > 2*time.Second {
			t.Fatalf("run %d: worker round took %s, budget 2s", run, elapsed)
		}
		if got := h.doer.count(); got != batch {
			t.Fatalf("run %d: expected %d HTTP sends, got %d", run, batch, got)
		}
		if done := h.store.countByState(models.DeliveryStateDone, true); done != batch {
			t.Fatalf("run %d: expected %d successful done rows, got %d", run, batch, done)
		}
	}
}

// ---------------------------------------------------------------------------
// A6: bounded dedup/coalescing memory under a bulk storm
// ---------------------------------------------------------------------------

func TestRedeliverMemoryBudget(t *testing.T) {
	h := newAcceptanceHarness(t)
	const events = 50
	payload := strings.Repeat("m", 2048)
	for i := 0; i < events; i++ {
		seedTerminalFailure(h.store, h.ep, fmt.Sprintf(`{"i":%d,"pad":"%s"}`, i, payload), 5, true)
	}

	// Warm any one-time structures, then measure live heap around the storm.
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	fireConcurrent(200, func(i int) {
		if _, err := h.svc.RedeliverAllFailed(h.ep.ID, "memory-test"); err != nil {
			t.Errorf("concurrent bulk call %d: %v", i, err)
		}
	})

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("heap growth around 200 concurrent bulk calls over 50 events: %d bytes (%.2f MB)",
		growth, float64(growth)/1024/1024)
	if growth > 32<<20 {
		t.Fatalf("resident/live heap growth %d bytes exceeds the 32MB budget", growth)
	}

	if got := h.store.countByOrigin(models.DeliveryOriginManual); got != events {
		t.Fatalf("expected exactly %d queued manual attempts after the storm, got %d", events, got)
	}
	h.svc.bulkCalls.mu.Lock()
	inflight := len(h.svc.bulkCalls.calls)
	h.svc.bulkCalls.mu.Unlock()
	if inflight != 0 {
		t.Fatalf("coalescer map must not retain per-request keys, got %d", inflight)
	}
}

// ---------------------------------------------------------------------------
// A7: restart recovery — queued work durable, no re-queue duplication,
// exhausted budgets stay dead letters
// ---------------------------------------------------------------------------

func TestRedeliverRestartRecovery(t *testing.T) {
	t.Run("queued redelivery survives restart and sends exactly once", func(t *testing.T) {
		h := newAcceptanceHarness(t)
		src := seedTerminalFailure(h.store, h.ep, `{"k":"durable"}`, 5, true)
		queued, err := h.svc.Redeliver(src.ID, "ops")
		if err != nil {
			t.Fatal(err)
		}
		attemptID := queued.Attempt.ID

		// Simulate a process restart: a brand-new Service over the SAME durable
		// store (in production this is the Postgres-backed Repository).
		restarted := newService(h.store, h.cipher)
		restartDoer := &fakeDoer{status: http.StatusOK}
		restarted.client = restartDoer

		if recovered := restarted.RecoverInterrupted(); recovered != 0 {
			t.Fatalf("a still-queued row must not be reset, recovered=%d", recovered)
		}
		restarted.ProcessRetriesOnce()

		if got := restartDoer.count(); got != 1 {
			t.Fatalf("after restart the queued attempt must send exactly once, got %d", got)
		}
		rows := h.store.snapshot()
		if len(rows) != 2 { // source + the one manual attempt
			t.Fatalf("restart must not duplicate queued work, rows=%d", len(rows))
		}
		finished := h.store.get(attemptID)
		if finished.State != models.DeliveryStateDone || !finished.Success {
			t.Fatalf("durable attempt should complete, got %+v", finished)
		}

		// Another restart with nothing in flight must not send anything again.
		again := newService(h.store, h.cipher)
		againDoer := &fakeDoer{status: http.StatusOK}
		again.client = againDoer
		again.RecoverInterrupted()
		again.ProcessRetriesOnce()
		if got := againDoer.count(); got != 0 {
			t.Fatalf("completed work must not be replayed after another restart, sends=%d", got)
		}
	})

	t.Run("interrupted sending is re-queued once", func(t *testing.T) {
		h := newAcceptanceHarness(t)
		src := seedTerminalFailure(h.store, h.ep, `{"k":"crash-mid-send"}`, 5, true)
		queued, err := h.svc.Redeliver(src.ID, "ops")
		if err != nil {
			t.Fatal(err)
		}
		// The process died after the atomic claim moved the row to sending.
		h.store.markSending(queued.Attempt.ID)

		restarted := newService(h.store, h.cipher)
		doer := &fakeDoer{status: http.StatusOK}
		restarted.client = doer

		if recovered := restarted.RecoverInterrupted(); recovered != 1 {
			t.Fatalf("expected 1 interrupted row recovered, got %d", recovered)
		}
		restarted.ProcessRetriesOnce()
		if got := doer.count(); got != 1 {
			t.Fatalf("recovered row must send exactly once, got %d", got)
		}
		if rows := h.store.snapshot(); len(rows) != 2 {
			t.Fatalf("recovery must not create rows, total=%d", len(rows))
		}
		if got := h.store.get(queued.Attempt.ID).State; got != models.DeliveryStateDone {
			t.Fatalf("recovered row should finish done, got %q", got)
		}
	})

	t.Run("exhausted budget stays dead letter and is not polled", func(t *testing.T) {
		h := newAcceptanceHarness(t)
		dead := seedTerminalFailure(h.store, h.ep, `{"k":"exhausted"}`, DefaultMaxAttempts, true)

		report := h.svc.ProcessRetriesOnce()
		if report.Spawned != 0 || report.Claimed != 0 {
			t.Fatalf("dead letter must not be picked up: %+v", report)
		}
		if got := h.doer.count(); got != 0 {
			t.Fatalf("dead letter must not be sent, sends=%d", got)
		}
		if rows := h.store.snapshot(); len(rows) != 1 {
			t.Fatalf("dead letter must not spawn rows, total=%d", len(rows))
		}
		after := h.store.get(dead.ID)
		if !after.DeadLetter || after.NextRetryAt != nil || after.State != models.DeliveryStateDone {
			t.Fatalf("dead letter state must be stable: %+v", after)
		}
	})
}

// ---------------------------------------------------------------------------
// A8: audit distinguishes manual vs automatic and links source/new attempts
// ---------------------------------------------------------------------------

func TestRedeliverAuditDistinguishesSource(t *testing.T) {
	h := newAcceptanceHarness(t)
	src := seedTerminalFailure(h.store, h.ep, `{"k":"audit-lineage"}`, DefaultMaxAttempts, true)

	// Manual replay: the first send fails with 500 and schedules the next
	// automatic attempt (exponential backoff).
	h.doer.setStatus(http.StatusInternalServerError)
	queued, err := h.svc.Redeliver(src.ID, "admin:alice")
	if err != nil {
		t.Fatal(err)
	}
	manualID := queued.Attempt.ID
	if !queued.AlreadyQueued && queued.Attempt.Origin != models.DeliveryOriginManual {
		t.Fatalf("manual attempt origin wrong: %q", queued.Attempt.Origin)
	}

	h.svc.ProcessRetriesOnce() // sends manual attempt #1 -> failure with schedule
	manualRow := h.store.get(manualID)
	if manualRow.State != models.DeliveryStateDone || manualRow.Success {
		t.Fatalf("manual attempt should be stored as a failed done row: %+v", manualRow)
	}
	if manualRow.NextRetryAt == nil {
		t.Fatal("a retryable failure must schedule the next attempt")
	}

	// Simulate the backoff elapsing, then run the worker round that spawns and
	// sends automatic attempt #2 (this time the receiver answers 200).
	h.store.setNextRetryAt(manualID, time.Now().Add(-time.Second))
	h.doer.setStatus(http.StatusOK)
	report := h.svc.ProcessRetriesOnce()
	if report.Spawned != 1 {
		t.Fatalf("worker should spawn exactly one retry child, report=%+v", report)
	}

	autoChildren := h.store.childrenOf(manualID)
	if len(autoChildren) != 1 {
		t.Fatalf("expected one automatic child linked to the manual attempt, got %d", len(autoChildren))
	}
	auto := autoChildren[0]
	if auto.Origin != models.DeliveryOriginRetry || auto.Attempt != 2 {
		t.Fatalf("automatic child must be origin=retry attempt=2, got %q #%d", auto.Origin, auto.Attempt)
	}
	if got := h.store.get(auto.ID); !got.Success {
		t.Fatal("automatic attempt should succeed on the second round")
	}

	logs := h.store.auditLogs()
	var manualLog, autoLog *models.ActivityLog
	for i := range logs {
		switch logs[i].EventType {
		case auditEventRedelivered:
			manualLog = &logs[i]
		case auditEventAutoRetry:
			autoLog = &logs[i]
		}
	}
	if manualLog == nil {
		t.Fatal("missing WEBHOOK_REDELIVERED audit entry")
	}
	if autoLog == nil {
		t.Fatal("missing WEBHOOK_AUTO_RETRY audit entry")
	}

	var manualDetails map[string]interface{}
	if err := json.Unmarshal(manualLog.Details, &manualDetails); err != nil {
		t.Fatalf("manual audit details invalid JSON: %v", err)
	}
	assertDetail := func(d map[string]interface{}, key, want string) {
		if got, _ := d[key].(string); got != want {
			t.Fatalf("audit detail %s=%q, want %q (full: %s)", key, got, want, string(mustJSON(d)))
		}
	}
	assertDetail(manualDetails, "origin", models.DeliveryOriginManual)
	assertDetail(manualDetails, "delivery_id", src.ID.String())
	assertDetail(manualDetails, "source_delivery_id", src.ID.String())
	assertDetail(manualDetails, "new_delivery_id", manualID.String())
	if actor, _ := manualDetails["actor"].(string); actor != "admin:alice" {
		t.Fatalf("manual audit actor=%q want admin:alice", actor)
	}
	if bulk, _ := manualDetails["bulk"].(bool); bulk {
		t.Fatal("single redelivery audit must record bulk=false")
	}

	var autoDetails map[string]interface{}
	if err := json.Unmarshal(autoLog.Details, &autoDetails); err != nil {
		t.Fatalf("auto audit details invalid JSON: %v", err)
	}
	assertDetail(autoDetails, "origin", models.DeliveryOriginRetry)
	assertDetail(autoDetails, "source_delivery_id", manualID.String())
	assertDetail(autoDetails, "delivery_id", manualID.String())
	assertDetail(autoDetails, "new_delivery_id", auto.ID.String())
	if srcAttempt, _ := autoDetails["source_attempt"].(float64); srcAttempt != 1 {
		t.Fatalf("auto audit source_attempt=%v want 1", autoDetails["source_attempt"])
	}
	if newAttempt, _ := autoDetails["new_attempt"].(float64); newAttempt != 2 {
		t.Fatalf("auto audit new_attempt=%v want 2", autoDetails["new_attempt"])
	}
}

func mustJSON(v interface{}) []byte {
	b, _ := json.Marshal(v)
	return b
}
