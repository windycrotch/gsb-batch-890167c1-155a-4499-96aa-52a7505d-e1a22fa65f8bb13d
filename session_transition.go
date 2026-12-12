package betterauth

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
)

// sessionTransitionKind identifies a session-cookie lifecycle transition.
type sessionTransitionKind int

const (
	transitionRefresh sessionTransitionKind = iota + 1
	transitionSignOut
)

// hookContextRequestKey carries the request-scoped HookContext so core
// transition handlers can keep the plugin snapshot aligned with the state
// they persist. It is set once per request and never retained past it.
type hookContextRequestKey struct{}

func withHookContext(ctx context.Context, hookContext *HookContext) context.Context {
	return context.WithValue(ctx, hookContextRequestKey{}, hookContext)
}

func hookContextFromContext(ctx context.Context) *HookContext {
	hookContext, _ := ctx.Value(hookContextRequestKey{}).(*HookContext)
	return hookContext
}

// isSessionTransitionPath reports whether a core route performs a session
// cookie transition whose before-hooks must observe the same state the
// endpoint durably commits. Only refresh and sign-out need that guarantee.
func isSessionTransitionPath(path string) bool {
	return path == "/refresh-session" || path == "/sign-out"
}

// errHookShortCircuit marks a request stopped by a before-hook response. The
// pipeline already wrote the hook response to the capture; the core router
// treats the sentinel as success so it does not overwrite that response.
var errHookShortCircuit = errors.New("betterauth: request stopped by a request hook")

// runSessionTransition serializes every transition touching the incoming
// session token, revalidates the session inside the lane, and makes the
// plugin hook snapshot (Session, User, Failure) converge to the request's
// final persisted state.
//
// Ordering guarantees:
//
//   - Two transitions for the same token cannot interleave their storage
//     writes, so refresh/refresh collapses to a single rotation and
//     refresh/sign-out converges to either one new session or none, never two
//     valid tokens.
//   - Before-hooks run after the lane revalidation, so the session and user
//     they read cannot be stale by the time the endpoint writes.
//   - On every exit path the hook snapshot and failure reason are reconciled
//     against the final response; a hook panic or timeout cannot leave the
//     session in a half-rotated state because the storage rotation itself is
//     an atomic transaction.
func (s *Server) runSessionTransition(
	kind sessionTransitionKind,
	hookContext *HookContext,
	inner func(http.ResponseWriter, *http.Request) error,
	w http.ResponseWriter,
	r *http.Request,
) error {
	release := s.lanes.lock(requestSessionHash(s.cfg.Cookie.Name, r))
	defer release()

	// The generic pipeline already ran middlewares; the matching before-hooks
	// are deferred to here so they observe the lane-protected snapshot.
	if hookContext != nil {
		snapshot, snapshotErr := s.resolveHookSession(r.Context(), r)
		s.applyHookSnapshot(hookContext, snapshot, snapshotErr)
		hookContext.Failure = snapshotErr
		if response, err := s.runRequestHooks(s.plugins.before, hookContext); err != nil {
			hookContext.Failure = err
			return err
		} else if response != nil {
			// Mirror executePluginPipeline: the hook response replaces the
			// endpoint output. Write it to the capture now and stop the core
			// handler from emitting a second body.
			s.writeHookResponse(w, response)
			hookContext.Response = response
			return errHookShortCircuit
		}
		// Apply header/query/body mutations the deferred hooks made onto the
		// request the core handler receives.
		resyncHookContextFromRequest(hookContext, r)
	}

	err := inner(w, r)
	if hookContext != nil {
		s.finalizeTransitionSnapshot(kind, hookContext, r, err)
	}
	return err
}

// writeHookResponse renders a short-circuiting request-hook response into the
// pipeline capture exactly as the plugin pipeline would.
func (s *Server) writeHookResponse(w http.ResponseWriter, response *PluginResponse) {
	capture, ok := w.(*responseCapture)
	if !ok {
		s.commitPluginResponse(w, response)
		return
	}
	for name, values := range response.Headers {
		capture.Header()[name] = slices.Clone(values)
	}
	capture.WriteHeader(response.Status)
	_, _ = capture.Write(response.Body)
}

// finalizeTransitionSnapshot reconciles the hook snapshot with the endpoint's
// outcome so after-hooks read exactly the session, user and failure reason
// that correspond to the final persisted state.
func (s *Server) finalizeTransitionSnapshot(
	kind sessionTransitionKind,
	hookContext *HookContext,
	r *http.Request,
	handlerErr error,
) {
	if handlerErr == nil {
		if published := hookContext.sessionTransition; published != nil {
			// A committed refresh: after-hooks read the replacement session.
			s.applyHookSnapshot(hookContext, SessionResult{
				Session: published.Session, User: published.User,
			}, nil)
		} else if kind == transitionRefresh {
			snapshot, err := s.resolveHookSession(r.Context(), r)
			s.applyHookSnapshot(hookContext, snapshot, err)
			hookContext.Failure = err
			return
		} else {
			// A committed sign-out leaves no usable session; after-hooks must
			// observe the cleared authentication state rather than the token
			// presented on the wire.
			s.applyHookSnapshot(hookContext, SessionResult{}, ErrNoSession)
		}
		hookContext.Failure = nil
		return
	}

	var authErr *Error
	if errors.As(handlerErr, &authErr) && authErr.Code == CodeUnauthorized {
		// The request converges to "no valid session". A resolution error is
		// set as the failure reason without changing an earlier snapshot.
		snapshot, resolveErr := s.resolveHookSession(r.Context(), r)
		s.applyHookSnapshot(hookContext, snapshot, resolveErr)
		hookContext.Failure = handlerErr
		return
	}
	// Other failures (for example a 500 storage outage) do not assert a new
	// authentication state: keep the pre-transition snapshot and record why.
	hookContext.Failure = handlerErr
}

// resolveHookSession performs the same checks as the request session resolver
// but leaves public failure mapping to the caller. ErrNoSession and
// ErrSessionExpired both describe an unusable presented session.
func (s *Server) resolveHookSession(ctx context.Context, r *http.Request) (SessionResult, error) {
	result, _, err := s.resolveSession(ctx, r)
	return result, err
}

func (s *Server) applyHookSnapshot(hookContext *HookContext, snapshot SessionResult, err error) {
	if err != nil {
		hookContext.Session = nil
		hookContext.User = nil
		return
	}
	session := snapshot.Session
	user := snapshot.User
	hookContext.Session = &session
	hookContext.User = &user
}

// requestSessionHash hashes the presented session cookie without resolving it.
// It returns "" for a missing or malformed cookie, matching the resolver's
// accepted bound.
func requestSessionHash(cookieName string, r *http.Request) string {
	cookie, err := r.Cookie(cookieName)
	if err != nil || cookie.Value == "" || len(cookie.Value) > 2048 {
		return ""
	}
	return HashToken(cookie.Value)
}

// resyncHookContextFromRequest applies header, query and body mutations made
// by earlier hooks to the request that the core handler actually receives,
// mirroring the pipeline's syncHookRequest step.
func resyncHookContextFromRequest(hookContext *HookContext, r *http.Request) {
	if hookContext == nil {
		return
	}
	r.Header = hookContext.Headers.Clone()
	if hookContext.Query != nil {
		r.URL.RawQuery = hookContext.Query.Encode()
	}
	if hookContext.RawBody != nil {
		r.Body = io.NopCloser(bytes.NewReader(hookContext.RawBody))
		r.ContentLength = int64(len(hookContext.RawBody))
	}
}
