package poweractions

import (
	"context"
	"time"
)

// Request is one validated power action submitted to the manager.
type Request struct {
	BMC    string
	System string
	// Exactly one of Operation (vendor-neutral) or ResetType (raw Redfish
	// token) is non-empty.
	Operation string
	ResetType string
	// Wait asks the executor to confirm the resulting power state.
	Wait bool
	// ConfirmTimeout bounds confirmation when Wait is true. Zero selects the
	// executor's default.
	ConfirmTimeout time.Duration
	// Insecure skips TLS verification for the BMC connection.
	Insecure bool
	// Policy selects queueing or explicit rejection when the target is busy.
	Policy ConflictPolicy
}

// TargetKey is the mutual-exclusion scope: one BMC plus one ComputerSystem.
func (r Request) TargetKey() string { return r.BMC + "|" + r.System }

// Outcome is what an Executor reports after a dispatch attempt.
type Outcome struct {
	// Confirmed is true only when the target power state was verified.
	Confirmed bool
	// FinalState is the last observed Redfish power state.
	FinalState string
	// Escalated/EscalatedTo report the graceful->forced fallback.
	Escalated   bool
	EscalatedTo string
}

// DispatchError classifies a Dispatch failure so the manager can record a
// precise rejection kind instead of a generic message.
type DispatchError struct {
	// Kind is one of the Kind* tokens (typically KindUnsupported or
	// KindDispatch).
	Kind string
	// Detail is the underlying error text.
	Detail string
}

// Error implements error.
func (e *DispatchError) Error() string {
	if e.Detail == "" {
		return e.Kind
	}
	return e.Kind + ": " + e.Detail
}

// NewDispatchError builds a DispatchError for kind and wraps cause.
func NewDispatchError(kind string, cause error) *DispatchError {
	if cause == nil {
		return &DispatchError{Kind: kind}
	}
	return &DispatchError{Kind: kind, Detail: cause.Error()}
}

// Executor is the BMC-facing seam. Production code wraps service.Service;
// tests substitute a deterministic fake to simulate slow/flaky BMCs.
type Executor interface {
	// Dispatch carries out req. The context is detached from the originating
	// HTTP request: it is bounded by the action's own timeout and by process
	// shutdown, never by client cancellation.
	//
	// onDispatched is invoked exactly after a reset request has been accepted
	// by the BMC (and again after any escalation), before any confirmation
	// polling, so the manager can tell "never sent" apart from "sent,
	// unconfirmed". It must be safe to call from the dispatching goroutine.
	Dispatch(ctx context.Context, req Request, onDispatched func()) (Outcome, error)
}
