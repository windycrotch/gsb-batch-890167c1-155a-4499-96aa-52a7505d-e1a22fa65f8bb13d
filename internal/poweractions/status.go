// Package poweractions gives every POST /v1/power request a stable identity
// and a queryable conclusion.
//
// Each power action is recorded before any BMC I/O happens and progresses
// through a small state machine:
//
//	queued -> running -> confirmed
//	                     \-> issued        (dispatched, outcome not confirmed)
//	                     \-> rejected      (never dispatched / unsupported)
//	queued --------------> cancelled      (abandoned before dispatch)
//	queued --------------> not-executed   (process shutdown before its turn)
//
// Only confirmed, issued, rejected, cancelled, and not-executed are terminal.
// Terminal records are frozen: repeating a query with the same request ID
// always returns the same conclusion. At most one action per (BMC, system)
// target is executing at any instant; later actions either wait in a FIFO
// queue or are rejected explicitly.
package poweractions

// Status is the lifecycle state of a power action record.
type Status string

const (
	// StatusQueued: accepted and waiting for the per-target execution slot.
	StatusQueued Status = "queued"
	// StatusRunning: holds the per-target slot and is interacting with the BMC.
	StatusRunning Status = "running"
	// StatusConfirmed (terminal): the target reached the expected power state.
	StatusConfirmed Status = "confirmed"
	// StatusIssued (terminal): the reset was dispatched to the BMC but its
	// final effect was not confirmed before the caller abandoned the request or
	// the confirmation deadline elapsed. It is never reported as confirmed.
	StatusIssued Status = "issued"
	// StatusRejected (terminal): the action could not be dispatched at all
	// (validation/conflict/unsupported operation/BMC connection failure).
	StatusRejected Status = "rejected"
	// StatusCancelled (terminal): the caller cancelled while the action was
	// still queued, so no BMC-side effect is possible.
	StatusCancelled Status = "cancelled"
	// StatusNotExecuted (terminal): the action never left the queue because the
	// process began shutting down.
	StatusNotExecuted Status = "not-executed"
)

// Terminal reports whether s is a frozen, never-changing conclusion.
func (s Status) Terminal() bool {
	switch s {
	case StatusConfirmed, StatusIssued, StatusRejected, StatusCancelled, StatusNotExecuted:
		return true
	default:
		return false
	}
}

// ConflictPolicy selects what a new action does when its target is busy.
type ConflictPolicy string

const (
	// PolicyQueue waits in FIFO order for the running action's conclusion.
	PolicyQueue ConflictPolicy = "queue"
	// PolicyReject fails immediately with an explicit rejection.
	PolicyReject ConflictPolicy = "reject"
)

// ParseConflictPolicy normalizes the optional onConflict request field.
func ParseConflictPolicy(v string) ConflictPolicy {
	if ConflictPolicy(v) == PolicyReject {
		return PolicyReject
	}
	return PolicyQueue
}

// Stable reason/kind tokens. They are stored verbatim (with optional detail
// appended after ": ") so API clients and HTTP handlers can classify a record
// without parsing human-readable sentences.
const (
	// KindConflict: rejected because another action holds the target slot.
	KindConflict = "conflict"
	// KindUnsupported: the target cannot perform the requested operation.
	KindUnsupported = "unsupported-operation"
	// KindDispatch: BMC connection/communication failure before any reset.
	KindDispatch = "dispatch-failed"
	// KindClientCancelled: the caller disconnected while work was in flight.
	KindClientCancelled = "client-cancelled"
	// KindClientTimeout: the server-side request deadline elapsed.
	KindClientTimeout = "client-timeout"
	// KindShutdown: the process shut down before the action could complete.
	KindShutdown = "shutdown"
)
