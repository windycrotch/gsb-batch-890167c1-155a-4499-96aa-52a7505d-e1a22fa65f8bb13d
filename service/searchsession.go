package service

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
)

// SearchSessionRegistry cancels a client's previous search when that same
// client submits a new one. It addresses the "user switches keywords while the
// old request still holds its connection and keeps waiting for slow platforms"
// problem: the stale request is told to stop waiting and stops accumulating
// results immediately. Each request still owns its result buffer, so cancelling
// a stale request can never mix its items into the new one.
//
// Requests that do not send a client id are never grouped, so two unrelated
// users searching the same keyword can never cancel each other.
type SearchSessionRegistry struct {
	mu       sync.Mutex
	sessions map[string]*searchSessionEntry
}

type searchSessionEntry struct {
	session *SearchSession
	cancel  context.CancelFunc
}

// NewSearchSessionRegistry creates an empty registry.
func NewSearchSessionRegistry() *SearchSessionRegistry {
	return &SearchSessionRegistry{sessions: make(map[string]*searchSessionEntry)}
}

var (
	// DefaultSearchSessions is the process-wide registry used by the HTTP
	// handler.
	DefaultSearchSessions = NewSearchSessionRegistry()
	searchRequestID       atomic.Uint64
)

// SearchSession is the per-request handle returned by Begin.
type SearchSession struct {
	// RequestID is a monotonically increasing identifier for this request.
	// It is echoed in the response so a client can discard a stale response
	// that arrives after a newer one.
	RequestID string
	// Ctx is canceled when the client disconnects or when a newer request
	// from the same client id supersedes this one.
	Ctx context.Context
	// WasSuperseded reports whether this request was canceled because a
	// newer search from the same client replaced it (rather than because the
	// client disconnected).
	WasSuperseded func() bool

	registry   *SearchSessionRegistry
	key        string
	entry      *searchSessionEntry
	finished   atomic.Bool
	superseded atomic.Bool
}

// Begin registers a new search request and returns its session plus a finish
// function that must be called when the request is complete. An empty clientID
// disables superseding.
func (r *SearchSessionRegistry) Begin(parent context.Context, clientID string) (*SearchSession, func()) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	session := &SearchSession{
		RequestID: strconv.FormatUint(searchRequestID.Add(1), 10),
		Ctx:       ctx,
		registry:  r,
	}
	session.WasSuperseded = func() bool { return session.superseded.Load() }

	finish := func() {
		if !session.finished.CompareAndSwap(false, true) {
			return
		}
		cancel()
		if clientID == "" {
			return
		}
		r.mu.Lock()
		if current, ok := r.sessions[session.key]; ok && current == session.entry {
			delete(r.sessions, session.key)
		}
		r.mu.Unlock()
	}

	if clientID == "" {
		return session, finish
	}

	entry := &searchSessionEntry{session: session, cancel: cancel}
	session.key = clientID
	session.entry = entry

	r.mu.Lock()
	previous := r.sessions[clientID]
	r.sessions[clientID] = entry
	r.mu.Unlock()

	if previous != nil {
		previous.session.superseded.Store(true)
		previous.cancel()
	}
	return session, finish
}
