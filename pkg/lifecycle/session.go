package lifecycle

import (
	"context"
	"sync"
	"time"
)

// sessionState is the single state machine every session moves through.
//
//	starting -> active  -> reaping -> reaped
//	       \-> reaping (rolled back before it ever became active)
type sessionState uint32

const (
	stateStarting sessionState = iota
	stateActive
	stateReaping
	stateReaped
)

func (s sessionState) String() string {
	switch s {
	case stateStarting:
		return "starting"
	case stateActive:
		return "active"
	case stateReaping:
		return "reaping"
	case stateReaped:
		return "reaped"
	default:
		return "unknown"
	}
}

// Session is the handle returned by a successful Start.
type Session struct {
	// id is the unique, monotonically increasing identifier of this attempt
	// within a Manager. It distinguishes a fresh session from an earlier one
	// that used the same channel ID.
	id uint64

	ChannelID ChannelID
	StreamID  StreamID

	startedAt time.Time

	mu    sync.Mutex
	state sessionState

	// stopC is closed exactly once when teardown begins. The heartbeat
	// goroutine selects on it, which is what makes cancellation prompt
	// instead of waiting for the next tick.
	stopC chan struct{}
	// loopDone is closed by the heartbeat goroutine on exit (or pre-closed
	// for placeholder sessions that never own a loop). Stop blocks on it
	// before issuing external retract/end calls, which guarantees no
	// heartbeat or metadata report can follow teardown.
	loopDone chan struct{}
	// doneC is closed exactly once when teardown finishes and the session
	// has been removed from the manager.
	doneC chan struct{}

	// stopReason records why teardown was triggered; guarded by mu.
	stopReason string

	// reapOnce guarantees doneC is closed exactly once even when a Start
	// failure path and a racing Shutdown finalize the same placeholder
	// session concurrently.
	reapOnce sync.Once
}

func newSession(id uint64, channel ChannelID, stream StreamID, now time.Time, withLoop bool) *Session {
	s := &Session{
		id:        id,
		ChannelID: channel,
		StreamID:  stream,
		startedAt: now,
		state:     stateStarting,
		stopC:     make(chan struct{}),
		loopDone:  make(chan struct{}),
		doneC:     make(chan struct{}),
	}
	if !withLoop {
		// Placeholder reservations own no heartbeat goroutine, so their
		// loop-exit signal is satisfied from birth. This keeps a Shutdown
		// racing an in-flight Start cheap instead of waiting out a timeout.
		close(s.loopDone)
	}
	return s
}

// State returns the current state machine state.
func (s *Session) State() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.String()
}

// Stopped reports whether teardown has begun.
func (s *Session) Stopped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state == stateReaping || s.state == stateReaped
}

// beginReaping atomically moves the session into the reaping state and closes
// stopC. It returns false (and changes nothing) if teardown already began,
// which is the mechanism that makes every stop trigger idempotent.
func (s *Session) beginReaping(reason string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == stateReaping || s.state == stateReaped {
		return false
	}
	s.state = stateReaping
	s.stopReason = reason
	close(s.stopC)
	return true
}

func (s *Session) markActive() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == stateStarting {
		s.state = stateActive
	}
}

func (s *Session) markReaped() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = stateReaped
}

// StopReason returns why the session was torn down.
func (s *Session) StopReason() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopReason
}

// waitLoopExit blocks until the heartbeat goroutine has exited or ctx
// expires.
func (s *Session) waitLoopExit(ctx context.Context) error {
	select {
	case <-s.loopDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// waitReaped blocks until full teardown has completed or ctx expires.
func (s *Session) waitReaped(ctx context.Context) error {
	select {
	case <-s.doneC:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// finalize marks the session reaped and closes doneC exactly once, no matter
// how many teardown paths converge on the same session.
func (s *Session) finalize() {
	s.reapOnce.Do(func() {
		s.markReaped()
		close(s.doneC)
	})
}
