// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery

import (
	"context"
	"errors"
	"time"
)

// Ledger is the durable delivery state store. All methods are safe for
// concurrent use. Implementations must provide compare-and-set state
// transitions keyed by the lease token so that a worker whose lease expired
// cannot overwrite a newer claim.
//
// The identity uniqueness (Key) is enforced by the store: EnsureIntents is
// idempotent and never creates a second row for the same Key.
type Ledger interface {
	// EnsureIntents persists one ledger row per intent that does not yet exist
	// for its Key. Existing rows are left untouched (this is what makes rule
	// re-evaluation, duplicate actions and startup reconciliation safe).
	EnsureIntents(ctx context.Context, intents []Intent, maxAttempts int) error

	// ClaimDue atomically leases up to limit rows that are due for an attempt:
	// pending/waiting rows whose NextAttemptAt is due, and sending rows whose
	// lease expired (worker crashed or was stalled). Claimed rows move to
	// StatusSending, get a fresh lease token, a lease deadline and their
	// Attempts counter is incremented.
	ClaimDue(ctx context.Context, now time.Time, limit int, leaseTTL time.Duration) ([]Delivery, error)

	// MarkSucceeded transitions a leased row to terminal success. It returns
	// ErrLeaseLost when the row is no longer owned by leaseToken (e.g. the
	// lease expired and another worker re-claimed it).
	MarkSucceeded(ctx context.Context, id, leaseToken string) error

	// MarkRetry reschedules a leased row after a failed attempt.
	MarkRetry(ctx context.Context, id, leaseToken string, nextAttemptAt time.Time, lastError string) error

	// MarkFailed transitions a leased row to the terminal failed state.
	// The boolean result is true only for the caller that won the terminal
	// transition; only that caller may create the failure notice.
	MarkFailed(ctx context.Context, id, leaseToken, lastError string) (won bool, err error)

	// MarkFailureReported records that the user-facing failure notice was
	// created (and optionally its notification id).
	MarkFailureReported(ctx context.Context, id, noticeID string) error

	// ListUnreportedFailures returns terminal failures whose failure notice has
	// not been confirmed, used by the reporter loop to heal a failed notice
	// insertion.
	ListUnreportedFailures(ctx context.Context, limit int) ([]Delivery, error)

	// RecoverExpiredLeases resets all sending rows with an expired lease to
	// waiting with immediate due time. It is called once at startup.
	RecoverExpiredLeases(ctx context.Context, now time.Time) (int, error)

	// Stats returns an observable snapshot of the ledger.
	Stats(ctx context.Context) (Stats, error)

	// List returns all ledger rows ordered by creation time. Primarily used by
	// local verification samples and diagnostics.
	List(ctx context.Context) ([]Delivery, error)
}

// ErrLeaseLost is returned by a transition when the caller no longer owns the
// row's lease. The caller must stop touching the delivery.
var ErrLeaseLost = errors.New("delivery lease lost; another worker owns the delivery")
