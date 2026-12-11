package connector

import "sync/atomic"

// AgentState holds the lifecycle state shared by every concrete agent
// implementation. It is designed to be embedded; all operations are atomic so
// read/write paths can check the state without taking a lock.
type AgentState struct {
	state int32
}

// MarkActive flips the agent from the handshake phase to the active phase.
// A closed agent can never become active again, which prevents an old
// connection that lost an ownership race from resurrecting.
func (a *AgentState) MarkActive() {
	atomic.CompareAndSwapInt32(&a.state, StateHandshake, StateActive)
}

// TryClose flips the state to closed and returns true only for the caller
// that performed the transition, making Close/OnClose idempotent. It is
// safe to call from the kick path, the disconnect path and the shutdown path
// concurrently.
func (a *AgentState) TryClose() bool {
	return atomic.CompareAndSwapInt32(&a.state, StateHandshake, StateClosed) ||
		atomic.CompareAndSwapInt32(&a.state, StateActive, StateClosed)
}

// IsActive reports whether the agent is in the active phase.
func (a *AgentState) IsActive() bool {
	return atomic.LoadInt32(&a.state) == StateActive
}

// IsClosed reports whether the agent has been closed.
func (a *AgentState) IsClosed() bool {
	return atomic.LoadInt32(&a.state) == StateClosed
}

// State returns the raw lifecycle state.
func (a *AgentState) State() int32 {
	return atomic.LoadInt32(&a.state)
}
