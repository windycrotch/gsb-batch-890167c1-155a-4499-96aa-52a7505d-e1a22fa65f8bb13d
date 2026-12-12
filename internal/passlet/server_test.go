//go:build !agentonly

package passlet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type testSession struct {
	c        Credentials
	closed   bool
	stores   int
	storeErr error
}

func (s *testSession) Credentials() Credentials { return s.c }
func (s *testSession) Store(c Credentials) error {
	if s.storeErr != nil {
		return s.storeErr
	}
	s.c = c
	s.stores++
	return nil
}
func (s *testSession) Close() { s.closed = true }

type testApprover struct {
	prompts []string
	session *testSession
	err     error
	entered chan struct{}
	wait    bool
}

func (a *testApprover) Approve(ctx context.Context, prompt string) (CredentialSession, error) {
	a.prompts = append(a.prompts, prompt)
	if a.entered != nil {
		select {
		case a.entered <- struct{}{}:
		default:
		}
	}
	if a.wait {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if a.err != nil {
		return nil, a.err
	}
	return a.session, nil
}

type testMinter struct {
	calls       int
	refresh     bool
	identityErr error
}

func (g *testMinter) Refresh(ctx context.Context, c Credentials) (Credentials, error) {
	if g.refresh {
		c.RefreshToken = "rotated-secret"
	}
	return c, nil
}
func (g *testMinter) Mint(ctx context.Context, c Credentials, r Request) (Grant, error) {
	g.calls++
	return Grant{Token: "secret-never-audited", ExpiresAt: time.Now().Add(8 * time.Hour), Repositories: r.Repositories, Permissions: r.Permissions, User: "zupo"}, nil
}

type memoryAudit struct {
	mu     sync.Mutex
	events []Event
	fail   bool
}

func (a *memoryAudit) Record(e Event) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.fail {
		return errors.New("disk full")
	}
	a.events = append(a.events, e)
	return nil
}
func testServer(a Approval, g *testMinter, audit Recorder) *Server {
	s := NewServer(a, g, audit)
	s.Identity = func(context.Context, string) (Caller, error) {
		return Caller{NodeID: "trusted-transport-node", Name: "hetzner"}, nil
	}
	return s
}

const validBody = `{"repositories":["zupo/test-a"],"permissions":{"contents":"read"}}`

func TestApprovalAndAudit(t *testing.T) {
	a, err := OpenAudit(filepath.Join(t.TempDir(), "audit.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	session := &testSession{c: Credentials{AccessToken: "parent-secret"}}
	g := &testMinter{refresh: true}
	s := testServer(&testApprover{session: session}, g, a)
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody))
	r.Header.Set("X-Passlet-Node", "attacker")
	s.ServeHTTP(w, r)
	if w.Code != 200 || !session.closed || session.stores != 1 {
		t.Fatalf("code=%d closed=%v stores=%d", w.Code, session.closed, session.stores)
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("missing no-store")
	}
	rows, err := a.db.Query("SELECT data FROM events ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var events []Event
	for rows.Next() {
		var data string
		rows.Scan(&data)
		if strings.Contains(data, "secret") || strings.Contains(data, "attacker") {
			t.Fatal("secret or spoofed identity in audit")
		}
		var e Event
		json.Unmarshal([]byte(data), &e)
		events = append(events, e)
	}
	if len(events) != 4 || events[3].Outcome != "delivery_written_unconfirmed" || events[3].Caller.NodeID != "trusted-transport-node" {
		t.Fatalf("unexpected audit: %+v", events)
	}
}
func TestDenialAndDisconnect(t *testing.T) {
	for _, mode := range []string{"deny", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			a := &testApprover{err: errors.New("approval_denied")}
			if mode != "deny" {
				a.err = nil
				a.wait = true
			}
			g := &testMinter{}
			audit := &memoryAudit{}
			s := testServer(a, g, audit)
			r := httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody))
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			r = r.WithContext(ctx)
			if mode == "disconnect" {
				cancel()
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			expected := map[string]int{"deny": 403, "disconnect": 499}[mode]
			if w.Code != expected || g.calls != 0 {
				t.Fatalf("code=%d mints=%d", w.Code, g.calls)
			}
		})
	}
}
func TestApprovalDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		approver := &testApprover{wait: true, entered: make(chan struct{}, 1)}
		minter := &testMinter{}
		audit := &memoryAudit{}
		server := testServer(approver, minter, audit)
		response := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			server.ServeHTTP(response, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
			close(done)
		}()
		<-approver.entered
		synctest.Wait()

		// Exercise the actual two-minute deadline without waiting in real time.
		time.Sleep(ServerDeadline - time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("approval expired before its deadline")
		default:
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("approval survived its deadline")
		}
		if response.Code != http.StatusGatewayTimeout || minter.calls != 0 {
			t.Fatalf("status=%d, tokens minted=%d", response.Code, minter.calls)
		}
		if len(audit.events) != 2 || audit.events[1].Outcome != "approval_timeout" || audit.events[1].Decision != "cancelled" {
			t.Fatalf("timeout was not audited: %+v", audit.events)
		}
		// The confirmation slot must be available again after the request ends.
		if !gateIdle(server.gate) {
			t.Fatal("expired approval retained the request slot")
		}
	})
}

type queuedApprover struct {
	entered chan string
	release chan struct{}
	order   []string
	mu      sync.Mutex
}

func (a *queuedApprover) Approve(ctx context.Context, prompt string) (CredentialSession, error) {
	a.mu.Lock()
	a.order = append(a.order, prompt)
	a.mu.Unlock()
	a.entered <- prompt
	select {
	case <-a.release:
		return &testSession{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestConcurrentRequestsQueueInArrivalOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		approver := &queuedApprover{entered: make(chan string, 2), release: make(chan struct{}, 2)}
		server := testServer(approver, &testMinter{}, &memoryAudit{})
		var wg sync.WaitGroup
		codes := make(chan int, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w := httptest.NewRecorder()
				server.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
				codes <- w.Code
			}()
		}
		<-approver.entered
		synctest.Wait()
		// Only the first request holds the confirmation slot; the second waits.
		select {
		case <-approver.entered:
			t.Fatal("second request did not queue behind the first")
		default:
		}
		approver.release <- struct{}{}
		<-approver.entered
		approver.release <- struct{}{}
		wg.Wait()
		close(codes)
		for code := range codes {
			if code != 200 {
				t.Fatalf("queued request was rejected with %d", code)
			}
		}
	})
}

func TestQueuedRequestTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		approver := &testApprover{wait: true, entered: make(chan struct{}, 1)}
		audit := &memoryAudit{}
		server := testServer(approver, &testMinter{}, audit)
		firstDone := make(chan struct{})
		go func() {
			server.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
			close(firstDone)
		}()
		<-approver.entered
		synctest.Wait()
		w := httptest.NewRecorder()
		queuedDone := make(chan struct{})
		go func() {
			server.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
			close(queuedDone)
		}()
		synctest.Wait()
		select {
		case <-queuedDone:
			t.Fatal("queued request ended before the queue timeout")
		default:
		}
		time.Sleep(QueueTimeout)
		synctest.Wait()
		select {
		case <-queuedDone:
		default:
			t.Fatal("queued request survived the queue timeout")
		}
		if w.Code != 504 || w.Body.String() != "{\"error\":\"approval_timeout\"}\n" {
			t.Fatalf("unexpected queue timeout response: %d %s", w.Code, w.Body.String())
		}
		// The queued request gets exactly one "requested" record and one
		// terminal timeout record, with no contradictory intermediate outcome.
		if len(audit.events) < 2 {
			t.Fatalf("missing audit records: %+v", audit.events)
		}
		last := audit.events[len(audit.events)-1]
		if last.Outcome != "approval_timeout" || last.Decision != "cancelled" {
			t.Fatalf("queued request terminal record: %+v", last)
		}
		var timeoutRecords int
		for _, e := range audit.events {
			if e.RequestID == last.RequestID {
				switch e.Outcome {
				case "requested":
				case "approval_timeout":
					timeoutRecords++
				default:
					t.Fatalf("contradictory outcome for queued request: %q", e.Outcome)
				}
			}
		}
		if timeoutRecords != 1 {
			t.Fatalf("queued request wrote %d terminal records", timeoutRecords)
		}
	})
}

func TestShutdownGivesEveryRequestATerminalState(t *testing.T) {
	approver := &queuedApprover{entered: make(chan string, 1), release: make(chan struct{}, 1)}
	audit := &memoryAudit{}
	server := testServer(approver, &testMinter{}, audit)
	firstDone := make(chan struct{})
	go func() {
		server.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
		close(firstDone)
	}()
	<-approver.entered
	queuedDone := make(chan struct{})
	go func() {
		server.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
		close(queuedDone)
	}()
	// One request holds the slot, the other waits. Shutdown must end both with
	// the explainable approver_stopping terminal state, leaving no dangling work.
	server.Shutdown()
	select {
	case <-queuedDone:
	case <-time.After(time.Second):
		t.Fatal("queued request did not terminate on shutdown")
	}
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("in-flight request did not terminate on shutdown")
	}
	if !gateIdle(server.gate) {
		t.Fatal("shutdown left a waiter in the queue")
	}
	var stopping int
	for _, e := range audit.events {
		if e.Outcome == "approver_stopping" {
			stopping++
			if e.Decision != "cancelled" {
				t.Fatalf("stopping record decision = %q", e.Decision)
			}
		}
	}
	if stopping != 2 {
		t.Fatalf("expected two stopping terminal records, got %d: %+v", stopping, audit.events)
	}
	// After shutdown every new request is rejected immediately with the same
	// terminal state rather than hanging.
	w := httptest.NewRecorder()
	server.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
	if w.Code != 503 || w.Body.String() != "{\"error\":\"approver_stopping\"}\n" {
		t.Fatalf("post-shutdown response: %d %s", w.Code, w.Body.String())
	}
}

func TestTwentyConcurrentRequestsAllComplete(t *testing.T) {
	// No human wait: this measures the non-confirmation machinery, which must
	// serialize only the trivial gate handoff and finish well within the
	// 1.5x serial budget for twenty requests.
	approver := &testApprover{session: &testSession{}}
	audit := &memoryAudit{}
	server := testServer(approver, &testMinter{}, audit)
	var wg sync.WaitGroup
	codes := make(chan int, 20)
	start := time.Now()
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			server.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
			codes <- w.Code
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(codes)
	for code := range codes {
		if code != 200 {
			t.Fatalf("concurrent request rejected with %d", code)
		}
	}
	// Each request does negligible non-confirmation work; twenty serialized
	// gate handoffs must complete in well under a second.
	if elapsed > time.Second {
		t.Fatalf("20 concurrent requests took %s", elapsed)
	}
	if !gateIdle(server.gate) {
		t.Fatal("gate retained waiters after all requests completed")
	}
}
func TestInvalidInputNeverPrompts(t *testing.T) {
	for _, body := range []string{
		`{"repositories":[],"permissions":{"contents":"read"}}`,
		`{"repositories":["x/a","y/b"],"permissions":{"contents":"read"}}`,
		`{"repositories":["x/a"],"permissions":{"not_a_permission":"write"}}`,
		`{"repositories":["x/a"],"permissions":{"contents":"read"},"ttl_seconds":60}`,
		validBody + ` garbage`, validBody + ` {}`, strings.Repeat("x", 9000),
	} {
		a := &testApprover{entered: make(chan struct{}, 1)}
		s := testServer(a, &testMinter{}, &memoryAudit{})
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(body)))
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
		if len(a.entered) != 0 {
			t.Fatal("invalid input prompted")
		}
	}
}
func TestAuditFailurePreventsApproval(t *testing.T) {
	a := &testApprover{entered: make(chan struct{}, 1)}
	s := testServer(a, &testMinter{}, &memoryAudit{fail: true})
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
	if w.Code != 503 || len(a.entered) != 0 {
		t.Fatal("failed open")
	}
}
func TestIdentityFailurePreventsApproval(t *testing.T) {
	s := testServer(&testApprover{}, &testMinter{}, &memoryAudit{})
	s.Identity = func(context.Context, string) (Caller, error) { return Caller{}, errors.New("whois failed") }
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
}
func TestRequestValidationIncludesMetadata(t *testing.T) {
	var r Request
	if strictJSON([]byte(validBody), &r) != nil {
		t.Fatal("decode")
	}
	if r.Validate() != nil {
		t.Fatal("validate")
	}
	if r.Permissions["metadata"] != "read" || strings.Contains(r.Prompt(Caller{Name: "node\nforged"}), "metadata: read") {
		t.Fatal("metadata must remain in the scope without appearing in the prompt")
	}
	if strings.Contains(r.Prompt(Caller{Name: "node\nforged"}), "node\nforged") {
		t.Fatal("caller control injection")
	}
}
func TestStrictJSONTrailingData(t *testing.T) {
	var r Request
	if strictJSON(append([]byte(validBody), []byte("garbage")...), &r) == nil {
		t.Fatal("trailing junk accepted")
	}
	if strictJSON(bytes.TrimSpace([]byte(validBody)), &r) != nil {
		t.Fatal("valid request rejected")
	}
}

var _ http.Handler = (*Server)(nil)

func TestRealDisconnectCancelsApproval(t *testing.T) {
	a := &testApprover{wait: true, entered: make(chan struct{}, 1)}
	audit := &memoryAudit{}
	s := testServer(a, &testMinter{}, audit)
	handlerDone := make(chan struct{})
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.ServeHTTP(w, r)
		close(handlerDone)
	}))
	defer h.Close()
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", h.URL+"/v1/grants", strings.NewReader(validBody))
	done := make(chan struct{})
	go func() {
		resp, _ := h.Client().Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		close(done)
	}()
	<-a.entered
	cancel()
	<-done
	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		t.Fatal("TCP disconnect did not stop the request handler")
	}
	if len(audit.events) < 2 || audit.events[len(audit.events)-1].Outcome != "request_cancelled" {
		t.Fatal("TCP disconnect did not cancel pending approval")
	}
}

func TestBodyDeadlineDoesNotCancelPendingApproval(t *testing.T) {
	a := &testApprover{wait: true, entered: make(chan struct{}, 1)}
	s := testServer(a, &testMinter{}, &memoryAudit{})
	s.Deadline = 100 * time.Millisecond
	h := httptest.NewUnstartedServer(s)
	h.Config.ReadTimeout = 10 * time.Millisecond
	h.Start()
	defer h.Close()
	start := time.Now()
	resp, err := h.Client().Post(h.URL+"/v1/grants", "application/json", strings.NewReader(validBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 504 || time.Since(start) < 80*time.Millisecond {
		t.Fatal("body deadline cancelled human approval early")
	}
}

type failingAudit struct{ n, calls int }

func (a *failingAudit) Record(Event) error {
	a.calls++
	if a.calls == a.n {
		return errors.New("disk failure")
	}
	return nil
}
func TestAuditFailsClosedAfterApprovalOrMint(t *testing.T) {
	for _, n := range []int{2, 3} {
		session := &testSession{}
		minter := &testMinter{}
		s := testServer(&testApprover{session: session}, minter, &failingAudit{n: n})
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
		if w.Code != 503 || strings.Contains(w.Body.String(), "secret-never-audited") || !session.closed {
			t.Fatal("audit failure delivered a token or leaked session")
		}
		if n == 2 && minter.calls != 0 {
			t.Fatal("minted after approval audit failure")
		}
	}
}
func TestRotationStorageFailurePreventsMint(t *testing.T) {
	session := &testSession{storeErr: errors.New("secret-provider-error")}
	minter := &testMinter{refresh: true}
	s := testServer(&testApprover{session: session}, minter, &memoryAudit{})
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
	if w.Code != 503 || minter.calls != 0 || strings.Contains(w.Body.String(), "secret") || !session.closed {
		t.Fatal("failed rotation did not fail closed")
	}
}

type brokenWriter struct{ header http.Header }

func (w *brokenWriter) Header() http.Header       { return w.header }
func (w *brokenWriter) WriteHeader(int)           {}
func (w *brokenWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }
func TestDeliveryFailureIsAudited(t *testing.T) {
	audit := &memoryAudit{}
	s := testServer(&testApprover{session: &testSession{}}, &testMinter{}, audit)
	s.ServeHTTP(&brokenWriter{header: make(http.Header)}, httptest.NewRequest("POST", "/v1/grants", strings.NewReader(validBody)))
	if len(audit.events) != 4 || audit.events[3].Outcome != "delivery_failed" || audit.events[3].Decision != "approved" {
		t.Fatal("delivery outcome missing")
	}
}

func (g *testMinter) VerifyIdentity(context.Context, Credentials, string) error { return g.identityErr }
