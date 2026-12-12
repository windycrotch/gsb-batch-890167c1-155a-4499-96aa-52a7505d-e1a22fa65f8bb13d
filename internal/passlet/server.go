//go:build !agentonly

package passlet

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"
)

type Recorder interface{ Record(Event) error }
type Minter interface {
	VerifyIdentity(context.Context, Credentials, string) error
	Refresh(context.Context, Credentials) (Credentials, error)
	Mint(context.Context, Credentials, Request) (Grant, error)
}
type Server struct {
	Approval Approval
	GitHub   Minter
	Audit    Recorder
	Identity func(context.Context, string) (Caller, error)
	gate     *approvalGate
	// Deadline bounds the confirmation and credential work once a request has
	// reached the front of the queue.
	Deadline time.Duration
	// QueueTimeout bounds waiting behind earlier confirmations.
	QueueTimeout time.Duration
}

type callerKey struct{}

func connectionIdentity(ctx context.Context, _ string) (Caller, error) {
	caller, ok := ctx.Value(callerKey{}).(Caller)
	if !ok {
		return Caller{}, errors.New("agent_authentication_required")
	}
	return caller, nil
}

func NewServer(approval Approval, g Minter, a Recorder) *Server {
	return &Server{
		Approval:     approval,
		GitHub:       g,
		Audit:        a,
		Identity:     connectionIdentity,
		gate:         newApprovalGate(),
		Deadline:     ServerDeadline,
		QueueTimeout: QueueTimeout,
	}
}

// Gate exposes the single human-confirmation gate so pairing enrollment shares
// the same one-at-a-time slot as grant and doctor requests.
func (s *Server) Gate() *approvalGate { return s.gate }

// Shutdown stops accepting queued confirmations and gives every request that is
// queued or waiting on a human confirmation an explainable terminal state.
func (s *Server) Shutdown() { s.gate.Shutdown() }

func apiError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code})
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Header.Get("Origin") != "" {
		apiError(w, 403, "browser_requests_not_supported")
		return
	}
	if r.URL.Path == "/v1/health" && r.Method == "GET" {
		if _, err := s.Identity(r.Context(), r.RemoteAddr); err != nil {
			apiError(w, 403, "identity_unavailable")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"ready"}`)
		return
	}
	doctor := r.URL.Path == "/v1/doctor"
	if r.URL.Path != "/v1/grants" && !doctor {
		apiError(w, 404, "not_found")
		return
	}
	if r.Method != "POST" {
		apiError(w, 405, "method_not_allowed")
		return
	}
	caller, err := s.Identity(r.Context(), r.RemoteAddr)
	if err != nil {
		apiError(w, 403, "identity_unavailable")
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
	if err != nil {
		apiError(w, 400, "invalid_request")
		return
	}
	// Body deadline must not become an approval deadline through net/http
	// background disconnect detection after the request body is consumed.
	_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
	var requested Request
	invalid := strictJSON(data, &requested) != nil || requested.Validate() != nil
	if doctor {
		invalid = strictJSON(data, &struct{}{}) != nil
	}
	if invalid {
		apiError(w, 400, "invalid_request")
		return
	}
	id := make([]byte, 16)
	if _, err = rand.Read(id); err != nil { // coverage-ignore: crypto/rand.Read never returns an error on the pinned Go version; entropy failure terminates the process.
		apiError(w, 500, "internal_error")
		return
	}
	event := Event{RequestID: hex.EncodeToString(id), Caller: caller, Request: requested, Approver: "human", Outcome: "requested"}
	if doctor {
		event.Operation = "doctor"
	}
	if s.Audit.Record(event) != nil {
		apiError(w, 503, "audit_unavailable")
		return
	}
	// Queue in arrival order behind any in-progress confirmation. No terminal
	// audit record is written while waiting; a disconnect or shutdown simply
	// removes the request from the queue.
	queueCtx, queueCancel, err := s.gate.Acquire(r.Context(), s.QueueTimeout)
	if err != nil {
		s.recordTerminal(&event, terminalError(err))
		apiError(w, terminalStatus(err), terminalError(err))
		return
	}
	defer s.gate.Release()
	defer queueCancel()
	// The confirmation and credential work get a fresh deadline that starts when
	// the request reaches the front of the queue, not when it was enqueued.
	ctx, cancel := context.WithTimeout(queueCtx, s.Deadline)
	defer cancel()
	fail := func(code string, status int) {
		switch {
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			code, status = "approval_timeout", 504
		case ctx.Err() != nil:
			if errors.Is(context.Cause(ctx), ErrApproverStopping) {
				code, status = "approver_stopping", 503
			} else {
				code, status = "request_cancelled", 499
			}
		}
		s.recordTerminal(&event, code)
		apiError(w, status, code)
	}
	prompt := requested.Prompt(caller)
	if doctor {
		prompt = "verify stored credentials for " + caller.displayName()
	}
	session, err := s.Approval.Approve(ctx, prompt)
	if err != nil {
		fail(err.Error(), 403)
		return
	}
	defer session.Close()
	if ctx.Err() != nil {
		fail("request_cancelled", 499)
		return
	}
	event.Decision = "approved"
	event.Outcome = "approved"
	if s.Audit.Record(event) != nil {
		fail("audit_unavailable", 503)
		return
	}
	c := session.Credentials()
	if doctor && c.Account.Validate() != nil {
		fail("invalid_protected_account_identity", 502)
		return
	}
	updated, err := s.GitHub.Refresh(ctx, c)
	if err != nil {
		fail(err.Error(), 502)
		return
	}
	if updated != c {
		if err = session.Store(updated); err != nil {
			fail("credential_rotation_not_saved", 503)
			return
		}
		c = updated
	}
	var response any
	if doctor {
		if err := s.GitHub.VerifyIdentity(ctx, c, c.Account.Login); err != nil {
			fail("github_identity_verification_failed", 502)
			return
		}
		response = DoctorResult{Login: c.Account.Login}
		event.GitHubUser = c.Account.Login
		event.Outcome = "verified"
	} else {
		grant, err := s.GitHub.Mint(ctx, c, requested)
		if err != nil {
			fail(err.Error(), 502)
			return
		}
		grant.ID = event.RequestID
		event.ExpiresAt = &grant.ExpiresAt
		event.GrantedOrganization = grant.Organization
		event.GrantedAccount = grant.Account
		event.GrantedPermissions = grant.Permissions
		event.GrantedRepositories = grant.Repositories
		event.GitHubUser = grant.User
		event.Outcome = "minted"
		response = grant
	}
	if s.Audit.Record(event) != nil {
		fail("audit_unavailable", 503)
		return
	}
	if ctx.Err() != nil {
		fail("request_cancelled", 499)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	err = json.NewEncoder(w).Encode(response)
	// A successful write is not proof that the remote application received it.
	if err != nil {
		event.Outcome = "delivery_failed"
	} else {
		event.Outcome = "delivery_written_unconfirmed"
	}
	if s.Audit.Record(event) != nil {
		log.Printf("audit_delivery_write_failed request_id=%s", event.RequestID)
	}
}

// recordTerminal writes the single terminal audit record for a request,
// deriving the approval decision from the outcome so the log never shows a
// request as both pending and decided.
func (s *Server) recordTerminal(event *Event, code string) {
	if event.Decision == "" {
		switch code {
		case "approval_denied":
			event.Decision = "denied"
		case "approval_cancelled", "approval_timeout", "request_cancelled", "approver_stopping":
			event.Decision = "cancelled"
		}
	}
	event.Outcome = code
	_ = s.Audit.Record(*event)
}

func terminalStatus(err error) int {
	switch {
	case errors.Is(err, ErrApproverStopping):
		return 503
	case errors.Is(err, context.DeadlineExceeded):
		return 504
	default:
		return 499
	}
}
