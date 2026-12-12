package connection

import (
	"errors"
	"fmt"
)

// ErrInvalidTransition marks a lifecycle request the state machine refuses,
// such as disabling a never-tested connection or naming an unknown status.
// It is a sentinel so HTTP and CLI callers can map the refusal to a stable
// client error rather than a generic failure or a 500.
var ErrInvalidTransition = errors.New("connection: invalid status transition")

// Activate returns the connection approved for logins. It accepts the
// untested creation state and the disabled incident state: both are explicit
// operator approvals, typically run right after a passing dry-run. An
// already-active connection returns unchanged (idempotent). There is no
// path back to untested, so a tested connection can never silently regress
// to pre-test state.
//
// A real transition advances Epoch; the idempotent no-op does not, so
// repeated calls cannot retire logins that were valid when they started.
//
// WHY a pure transition on the domain type: the CLI and the admin API both
// approve connections, and the legal states must be decided once — here —
// instead of re-implemented per entry point where they could drift apart.
// Callers persist the returned Status and Epoch themselves.
func (c Connection) Activate() (Connection, error) {
	switch c.Status {
	case ConnectionStatusActive:
		return c, nil
	case ConnectionStatusUntested, ConnectionStatusDisabled:
		c.Status = ConnectionStatusActive
		c.Epoch++
		return c, nil
	default:
		return Connection{}, fmt.Errorf("%w: activate connection %q has unknown status %q", ErrInvalidTransition, c.ID, c.Status)
	}
}

// Disable returns the connection removed from login service without losing
// its config, e.g. after an incident or key rotation. Only active
// connections may be disabled: untested ones already refuse logins, so
// disabling them would be noise. An already-disabled connection returns
// unchanged (idempotent). Re-enabling goes through Activate.
//
// A real transition advances Epoch so every login started under the old
// status is retired; the idempotent no-op leaves Epoch alone.
func (c Connection) Disable() (Connection, error) {
	switch c.Status {
	case ConnectionStatusDisabled:
		return c, nil
	case ConnectionStatusActive:
		c.Status = ConnectionStatusDisabled
		c.Epoch++
		return c, nil
	default:
		return Connection{}, fmt.Errorf("%w: disable connection %q is %q, not active", ErrInvalidTransition, c.ID, c.Status)
	}
}
