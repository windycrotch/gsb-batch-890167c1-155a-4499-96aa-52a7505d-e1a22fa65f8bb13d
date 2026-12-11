package connector

import (
	"errors"
	"sync"
	"sync/atomic"
)

// ErrSessionNotFound is returned when no agent is registered for a key.
var ErrSessionNotFound = errors.New("No Sesssion found")

// ErrAgentClosed is returned when an operation targets an agent that has
// already been closed (kicked / disconnected / superseded).
var ErrAgentClosed = errors.New("agent already closed")

// SessionMap is the single source of truth for session ownership.
//
// It maintains two indexes behind one mutex:
//   - sessions: sessionId -> Agent (every live connection)
//   - userAgents: userId  -> Agent (only bound users, exactly one agent each)
//
// All ownership transitions (bind / kick / disconnect / reconnect) are
// serialized by the mutex so that the last transition always wins and an old
// connection can never resurrect. The counter is derived from real map
// mutations instead of independent increments, so GetSessionCount() equals the
// number of live connections at all times (error == 0).
//
// goroutine safe
type SessionMap struct {
	mu         sync.RWMutex
	sessions   map[int64]Agent
	userAgents map[int64]Agent
	counter    int32
	closed     int32 // 1 once Shutdown() has been called
}

// NewSessionMap creates an empty registry.
func NewSessionMap() *SessionMap {
	return &SessionMap{
		sessions:   make(map[int64]Agent),
		userAgents: make(map[int64]Agent),
	}
}

// Shutdown marks the registry as shutting down. Registrations afterwards are
// rejected so a service that is stopping never accepts new connections.
func (s *SessionMap) Shutdown() {
	atomic.StoreInt32(&s.closed, 1)
}

// IsShutdown reports whether the registry has been shut down.
func (s *SessionMap) IsShutdown() bool {
	return atomic.LoadInt32(&s.closed) == 1
}

// AddSession registers a freshly accepted connection keyed by its session id.
// It returns ErrAgentClosed when the service is shutting down. The counter is
// adjusted only when the map actually changes, so duplicate/replayed adds
// never corrupt it.
func (s *SessionMap) AddSession(a Agent) error {
	if s.IsShutdown() {
		return ErrAgentClosed
	}
	sid := a.GetSession().GetSessionId()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed == 1 {
		return ErrAgentClosed
	}
	if _, exists := s.sessions[sid]; exists {
		// Idempotent replay of the same agent: no state change.
		if s.sessions[sid] == a {
			return nil
		}
		// A stale registration for the same sid must never replace a live one.
		return errors.New("session id already registered")
	}
	s.sessions[sid] = a
	atomic.StoreInt32(&s.counter, int32(len(s.sessions)))
	return nil
}

// DelSession removes a connection. It is idempotent: only the agent that
// currently owns the session id is removed, so a superseded old connection
// tearing down late cannot delete the new connection's registration.
func (s *SessionMap) DelSession(a Agent) {
	sid := a.GetSession().GetSessionId()

	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.sessions[sid]
	if !ok || current != a {
		return
	}
	delete(s.sessions, sid)
	// Drop the user index only if it still points at this exact agent.
	uid := a.GetSession().GetUserId()
	if uid != 0 {
		if owner, exists := s.userAgents[uid]; exists && owner == a {
			delete(s.userAgents, uid)
		}
	}
	atomic.StoreInt32(&s.counter, int32(len(s.sessions)))
}

// Bind assigns a userId to the agent's session and makes it the unique owner
// of that user. If another connection is currently bound to the same user it
// is atomically superseded and closed; the returned displaced agent is the old
// connection (nil when there was none). All work happens under the registry
// lock, so a bind racing a kick is fully serialized: the last transition wins
// and the loser can never resurrect.
func (s *SessionMap) Bind(a Agent, userId int64) (displaced Agent) {
	if userId == 0 {
		return nil
	}
	sid := a.GetSession().GetSessionId()

	s.mu.Lock()
	defer s.mu.Unlock()
	// A closed/superseded agent must not take ownership: this blocks a late or
	// replayed bind RPC from resurrecting an old connection that has already
	// been kicked, even before its session entry is physically removed.
	if owner, ok := s.sessions[sid]; !ok || owner != a || a.IsClosed() {
		return nil
	}
	a.GetSession().SetUserId(userId)

	old := s.userAgents[userId]
	s.userAgents[userId] = a
	if old != nil && old != a {
		// The old connection loses every push route from this instant.
		old.GetSession().SetUserId(0)
		return old
	}
	return nil
}

// UnBind releases the user ownership held by this agent, but only while it is
// still the current owner.
func (s *SessionMap) UnBind(a Agent) {
	uid := a.GetSession().GetUserId()
	if uid == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner, ok := s.userAgents[uid]; ok && owner == a {
		delete(s.userAgents, uid)
		a.GetSession().SetUserId(0)
	}
}

// GetAgent returns the live agent for a session id.
func (s *SessionMap) GetAgent(sessionId int64) (Agent, error) {
	s.mu.RLock()
	a, ok := s.sessions[sessionId]
	s.mu.RUnlock()
	if !ok || a == nil {
		return nil, ErrSessionNotFound
	}
	return a, nil
}

// GetAgentByUserId returns the unique agent currently bound to a user.
func (s *SessionMap) GetAgentByUserId(userId int64) (Agent, error) {
	s.mu.RLock()
	a, ok := s.userAgents[userId]
	s.mu.RUnlock()
	if !ok || a == nil {
		return nil, ErrSessionNotFound
	}
	return a, nil
}

// Range iterates over the live sessionId -> agent pairs.
func (s *SessionMap) Range(f func(k, v interface{}) bool) {
	s.mu.RLock()
	snapshot := make(map[int64]Agent, len(s.sessions))
	for k, v := range s.sessions {
		snapshot[k] = v
	}
	s.mu.RUnlock()
	for k, v := range snapshot {
		if !f(k, v) {
			return
		}
	}
}

// SnapshotAgents returns a slice of every currently live agent. Used for
// bounded shutdown where every connection must be closed.
func (s *SessionMap) SnapshotAgents() []Agent {
	s.mu.RLock()
	agents := make([]Agent, 0, len(s.sessions))
	for _, a := range s.sessions {
		agents = append(agents, a)
	}
	s.mu.RUnlock()
	return agents
}

// GetSessionCount is the exact number of live connections.
func (s *SessionMap) GetSessionCount() int32 {
	return atomic.LoadInt32(&s.counter)
}
