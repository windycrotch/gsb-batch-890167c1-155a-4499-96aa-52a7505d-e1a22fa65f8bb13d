// Package lifecycle provides the single arbitration point for the terminal
// state of a [github.com/n0rdy/pippin/pipeline.Pipeline].
//
// A pipeline can be finished by several concurrent sources: normal
// aggregation completion, an explicit user interrupt, a pipeline/stage
// timeout, or a race between any of them. The Lifecycle makes sure that
// exactly one terminal status wins, that all other attempts become no-ops,
// and that callers can never send on a closed status channel or observe two
// competing final states.
package lifecycle

import (
	"sync"
	"sync/atomic"

	"github.com/n0rdy/pippin/types/statuses"
)

// Lifecycle is a goroutine-safe, one-shot terminal-state arbiter.
//
// The zero value is not usable; create one with [New].
type Lifecycle struct {
	// current holds the current [statuses.Status] as an int32 so that it can
	// be read atomically by any goroutine.
	current atomic.Int32

	// terminalOnce guarantees that the terminal transition (including the
	// optional onTerminal callback) happens at most once.
	terminalOnce sync.Once

	// terminalCh is closed exactly once when the terminal status is decided.
	terminalCh chan struct{}

	// winner is the terminal status that won the arbitration. It is written
	// once inside terminalOnce and read afterwards.
	winner statuses.Status

	// onTerminal, if non-nil, is invoked exactly once by the winning
	// [Lifecycle.Finish] call, before [Lifecycle.Finish] returns. It must not
	// block for a long time and must not call [Lifecycle.Finish] again.
	onTerminal func(statuses.Status)
}

// New creates a Lifecycle with the given initial status (typically
// [statuses.Pending] or [statuses.Running]).
//
// onTerminal is called exactly once, synchronously on the goroutine that
// wins the terminal arbitration, with the winning terminal status. It may be
// nil.
func New(initial statuses.Status, onTerminal func(statuses.Status)) *Lifecycle {
	l := &Lifecycle{
		terminalCh: make(chan struct{}),
		onTerminal: onTerminal,
	}
	l.current.Store(int32(initial))
	return l
}

// Status returns the current pipeline status. It is safe for concurrent use.
func (l *Lifecycle) Status() statuses.Status {
	return statuses.Status(l.current.Load())
}

// MarkRunningFromPending atomically transitions a manually started pipeline
// from [statuses.Pending] to [statuses.Running]. It returns false if the
// lifecycle is not Pending anymore (for example because a terminal status
// was decided concurrently). It does not affect the one-shot terminal
// arbitration.
func (l *Lifecycle) MarkRunningFromPending() bool {
	return l.current.CompareAndSwap(int32(statuses.Pending), int32(statuses.Running))
}

// Finish attempts to transition the lifecycle to the given terminal status.
//
// The first call wins: its status becomes the single terminal status, the
// terminal channel is closed and the onTerminal callback (if any) runs.
// Subsequent calls are idempotent no-ops and return the winning status.
//
// Finish never blocks on channels and never panics, even when called
// concurrently or repeatedly.
func (l *Lifecycle) Finish(status statuses.Status) statuses.Status {
	l.terminalOnce.Do(func() {
		l.winner = status
		l.current.Store(int32(status))
		close(l.terminalCh)
		if l.onTerminal != nil {
			l.onTerminal(status)
		}
	})
	return l.winner
}

// Done returns a channel that is closed once the lifecycle reaches a terminal
// status.
func (l *Lifecycle) Done() <-chan struct{} {
	return l.terminalCh
}

// IsTerminal reports whether a terminal status has already been decided.
// It is non-blocking and safe for concurrent use.
func (l *Lifecycle) IsTerminal() bool {
	select {
	case <-l.terminalCh:
		return true
	default:
		return false
	}
}

// Wait blocks until the lifecycle reaches a terminal status.
func (l *Lifecycle) Wait() {
	<-l.terminalCh
}
