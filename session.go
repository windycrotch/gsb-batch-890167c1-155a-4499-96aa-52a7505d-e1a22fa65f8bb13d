package main

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrStreamLimitExceeded is returned when the configured number of concurrent
// streaming sessions is already in use. The request is rejected immediately
// rather than queued.
var ErrStreamLimitExceeded = errors.New("concurrent stream limit exceeded")

// ErrServerShuttingDown is returned once the server has begun shutting down
// and can no longer accept new streaming sessions.
var ErrServerShuttingDown = errors.New("server is shutting down")

// Session represents one accepted streaming session and the resources it
// owns. A Session must be released exactly once via Release; attaching the
// running stream and calling Close on it afterwards is idempotent.
type Session struct {
	manager *SessionManager
	key     uint64
	cancel  context.CancelFunc
	ctx     context.Context

	mu     sync.Mutex
	stream reaper
	closed bool
}

// reaper is anything whose Close deterministically tears down the session's
// external resources (transcoding processes, pipes, ...).
type reaper interface {
	Close() error
}

// Context returns the context bound to this session. It is cancelled when
// the request ends, the session is released, or the server shuts down.
func (s *Session) Context() context.Context { return s.ctx }

// Attach registers the running stream so that a server shutdown can terminate
// its processes even if the request handler has not yet returned.
func (s *Session) Attach(r reaper) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stream = r
}

// Release tears down any attached stream and frees the concurrency slot. It
// is safe to call concurrently or repeatedly; only the first call acts.
func (s *Session) Release() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	r := s.stream
	s.mu.Unlock()

	// Cancel the session context first so anything watching it (including the
	// stream's own supervisor) starts tearing down immediately.
	s.cancel()
	if r != nil {
		_ = r.Close()
	}
	s.manager.release(s.key)
}

// SessionManager enforces the configurable concurrent-session limit, tracks
// active sessions for graceful shutdown, and exposes the shutdown state to
// the health endpoint. A zero-limit manager allows unlimited sessions.
type SessionManager struct {
	slots chan struct{}

	mu      sync.RWMutex
	nextKey uint64
	active  map[uint64]*Session
	closed  bool
}

// NewSessionManager creates a manager allowing at most maxConcurrent active
// sessions. A value <= 0 means unlimited.
func NewSessionManager(maxConcurrent int) *SessionManager {
	var slots chan struct{}
	if maxConcurrent > 0 {
		slots = make(chan struct{}, maxConcurrent)
	}
	return &SessionManager{
		slots:  slots,
		active: make(map[uint64]*Session),
	}
}

// Acquire reserves a session slot without blocking. It returns
// ErrStreamLimitExceeded if all slots are occupied and ErrServerShuttingDown
// if the server is no longer accepting sessions. The caller must call
// Release on the returned session, even if the stream later fails to start.
func (m *SessionManager) Acquire(parent context.Context) (*Session, error) {
	if m.slots != nil {
		select {
		case m.slots <- struct{}{}:
		default:
			return nil, ErrStreamLimitExceeded
		}
	}

	ctx, cancel := context.WithCancel(parent)
	session := &Session{
		manager: m,
		cancel:  cancel,
		ctx:     ctx,
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		cancel()
		m.freeSlot()
		return nil, ErrServerShuttingDown
	}
	m.nextKey++
	session.key = m.nextKey
	m.active[session.key] = session
	m.mu.Unlock()

	return session, nil
}

func (m *SessionManager) release(key uint64) {
	m.mu.Lock()
	delete(m.active, key)
	m.mu.Unlock()
	m.freeSlot()
}

func (m *SessionManager) freeSlot() {
	if m.slots != nil {
		<-m.slots
	}
}

// ActiveSessions returns the number of currently acquired sessions.
func (m *SessionManager) ActiveSessions() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.active)
}

// IsShuttingDown reports whether new sessions are no longer accepted.
func (m *SessionManager) IsShuttingDown() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.closed
}

// BeginShutdown marks the manager as closed so Acquire fails immediately and
// /health can advertise that no new sessions will be accepted. Already
// active sessions are not affected; call ShutdownAll to terminate them.
// It is idempotent.
func (m *SessionManager) BeginShutdown() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
}

// ShutdownAll terminates every active session and waits for all of them to be
// released, or until timeout elapses. Each session's processes are reaped by
// its own cleanup path. It is safe to call more than once.
func (m *SessionManager) ShutdownAll(timeout time.Duration) error {
	m.BeginShutdown()

	m.mu.RLock()
	sessions := make([]*Session, 0, len(m.active))
	for _, s := range m.active {
		sessions = append(sessions, s)
	}
	m.mu.RUnlock()

	for _, s := range sessions {
		s.Release()
	}

	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if m.ActiveSessions() == 0 {
			return nil
		}
		if !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		<-ticker.C
	}
}
