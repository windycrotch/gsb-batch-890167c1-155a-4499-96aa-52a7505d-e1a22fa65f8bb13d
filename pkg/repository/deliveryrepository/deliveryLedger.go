// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package deliveryrepository provides the PostgreSQL implementation of
// pkg/delivery.Ledger. It is the production durable delivery store: every
// state transition is a compare-and-set UPDATE guarded by the lease token,
// and claiming uses FOR UPDATE SKIP LOCKED so multiple service replicas can
// dispatch the same ledger safely.
package deliveryrepository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/jmoiron/sqlx"
)

const ledgerTable = "notification_service.delivery_ledger"

// Ledger is the PostgreSQL-backed delivery ledger.
type Ledger struct {
	db *sqlx.DB
}

// NewLedger creates a PostgreSQL delivery ledger.
func NewLedger(db *sqlx.DB) (delivery.Ledger, error) {
	if db == nil {
		return nil, errors.New("nil db reference")
	}
	return &Ledger{db: db}, nil
}

// ledgerRow is the database representation of a ledger row.
type ledgerRow struct {
	ID              string          `db:"id"`
	NotificationID  string          `db:"notification_id"`
	ChannelID       string          `db:"channel_id"`
	ChannelType     string          `db:"channel_type"`
	Target          string          `db:"target"`
	IdempotencyKey  string          `db:"idempotency_key"`
	Payload         json.RawMessage `db:"payload"`
	Status          string          `db:"status"`
	Attempts        int             `db:"attempts"`
	MaxAttempts     int             `db:"max_attempts"`
	NextAttemptAt   time.Time       `db:"next_attempt_at"`
	LeaseToken      *string         `db:"lease_token"`
	LeaseUntil      *time.Time      `db:"lease_until"`
	LastError       *string         `db:"last_error"`
	FailureReported bool            `db:"failure_reported"`
	FailureNoticeID *string         `db:"failure_notice_id"`
	CreatedAt       time.Time       `db:"created_at"`
	UpdatedAt       time.Time       `db:"updated_at"`
}

func (r *ledgerRow) toDelivery() (delivery.Delivery, error) {
	var notification models.Notification
	if len(r.Payload) > 0 {
		if err := json.Unmarshal(r.Payload, &notification); err != nil {
			return delivery.Delivery{}, fmt.Errorf("unmarshal delivery payload for %s: %w", r.ID, err)
		}
	}
	d := delivery.Delivery{
		ID: r.ID,
		Key: delivery.Key{
			NotificationID: r.NotificationID,
			ChannelID:      r.ChannelID,
			Target:         r.Target,
		},
		IdempotencyKey:  r.IdempotencyKey,
		ChannelType:     models.ChannelType(r.ChannelType),
		Notification:    notification,
		Status:          delivery.Status(r.Status),
		Attempts:        r.Attempts,
		MaxAttempts:     r.MaxAttempts,
		NextAttemptAt:   r.NextAttemptAt,
		FailureReported: r.FailureReported,
		CreatedAt:       r.CreatedAt,
		UpdatedAt:       r.UpdatedAt,
	}
	if r.LeaseToken != nil {
		d.LeaseToken = *r.LeaseToken
	}
	if r.LeaseUntil != nil {
		d.LeaseUntil = *r.LeaseUntil
	}
	if r.LastError != nil {
		d.LastError = *r.LastError
	}
	if r.FailureNoticeID != nil {
		d.FailureNoticeID = *r.FailureNoticeID
	}
	return d, nil
}

// EnsureIntents implements delivery.Ledger.
func (l *Ledger) EnsureIntents(ctx context.Context, intents []delivery.Intent, maxAttempts int) error {
	tx, err := l.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin ensure-intents transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	query := `INSERT INTO ` + ledgerTable + `
        (notification_id, channel_id, channel_type, target, idempotency_key, payload, status, max_attempts, next_attempt_at)
    VALUES ($1, $2, $3, $4, $5, $6::jsonb, 'pending', $7, now())
    ON CONFLICT (notification_id, channel_id, target) DO NOTHING`

	for _, intent := range intents {
		payload, err := json.Marshal(intent.Notification)
		if err != nil {
			return fmt.Errorf("marshal delivery payload: %w", err)
		}
		_, err = tx.ExecContext(ctx, query,
			intent.Key.NotificationID,
			intent.Key.ChannelID,
			string(intent.ChannelType),
			intent.Key.Target,
			intent.Key.IdempotencyKey(),
			payload,
			maxAttempts,
		)
		if err != nil {
			return fmt.Errorf("insert delivery intent for %s: %w", intent.Key.String(), err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit ensure-intents: %w", err)
	}
	return nil
}

const claimDueQuery = `
WITH claimed AS (
    SELECT id
    FROM ` + ledgerTable + `
    WHERE (status IN ('pending', 'waiting') AND next_attempt_at <= $1)
       OR (status = 'sending' AND lease_until <= $1)
    ORDER BY next_attempt_at, created_at
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE ` + ledgerTable + ` d
SET status = 'sending',
    attempts = d.attempts + 1,
    lease_token = $3,
    lease_until = $4,
    updated_at = now()
FROM claimed c
WHERE d.id = c.id
RETURNING d.*`

// ClaimDue implements delivery.Ledger.
func (l *Ledger) ClaimDue(ctx context.Context, now time.Time, limit int, leaseTTL time.Duration) ([]delivery.Delivery, error) {
	leaseToken := uuid.NewString()
	leaseUntil := now.Add(leaseTTL)

	var rows []ledgerRow
	if err := l.db.SelectContext(ctx, &rows, claimDueQuery, now, limit, leaseToken, leaseUntil); err != nil {
		return nil, fmt.Errorf("claim due deliveries: %w", err)
	}
	deliveries := make([]delivery.Delivery, 0, len(rows))
	for i := range rows {
		d, err := rows[i].toDelivery()
		if err != nil {
			return nil, err
		}
		// The UPDATE assigned this token; the scanned row carries it.
		if rows[i].LeaseToken != nil {
			d.LeaseToken = *rows[i].LeaseToken
		}
		deliveries = append(deliveries, d)
	}
	return deliveries, nil
}

// MarkSucceeded implements delivery.Ledger.
func (l *Ledger) MarkSucceeded(ctx context.Context, id, leaseToken string) error {
	res, err := l.db.ExecContext(ctx, `UPDATE `+ledgerTable+`
        SET status = 'succeeded', lease_token = NULL, lease_until = NULL, last_error = NULL, updated_at = now()
        WHERE id = $1 AND status = 'sending' AND lease_token = $2`, id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark delivery succeeded: %w", err)
	}
	return checkLeaseTransition(res)
}

// MarkRetry implements delivery.Ledger.
func (l *Ledger) MarkRetry(ctx context.Context, id, leaseToken string, nextAttemptAt time.Time, lastError string) error {
	res, err := l.db.ExecContext(ctx, `UPDATE `+ledgerTable+`
        SET status = 'waiting', next_attempt_at = $3, last_error = $4,
            lease_token = NULL, lease_until = NULL, updated_at = now()
        WHERE id = $1 AND status = 'sending' AND lease_token = $2`,
		id, leaseToken, nextAttemptAt, lastError)
	if err != nil {
		return fmt.Errorf("mark delivery retry: %w", err)
	}
	return checkLeaseTransition(res)
}

// MarkFailed implements delivery.Ledger.
func (l *Ledger) MarkFailed(ctx context.Context, id, leaseToken, lastError string) (bool, error) {
	res, err := l.db.ExecContext(ctx, `UPDATE `+ledgerTable+`
        SET status = 'failed', last_error = $3,
            lease_token = NULL, lease_until = NULL, updated_at = now()
        WHERE id = $1 AND status = 'sending' AND lease_token = $2`,
		id, leaseToken, lastError)
	if err != nil {
		return false, fmt.Errorf("mark delivery failed: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected for mark failed: %w", err)
	}
	if affected == 0 {
		return false, delivery.ErrLeaseLost
	}
	return true, nil
}

// MarkFailureReported implements delivery.Ledger.
func (l *Ledger) MarkFailureReported(ctx context.Context, id, noticeID string) error {
	_, err := l.db.ExecContext(ctx, `UPDATE `+ledgerTable+`
        SET failure_reported = true,
            failure_notice_id = NULLIF($2, '')::uuid,
            updated_at = now()
        WHERE id = $1`, id, noticeID)
	if err != nil {
		return fmt.Errorf("mark failure reported: %w", err)
	}
	return nil
}

// ListUnreportedFailures implements delivery.Ledger.
func (l *Ledger) ListUnreportedFailures(ctx context.Context, limit int) ([]delivery.Delivery, error) {
	var rows []ledgerRow
	err := l.db.SelectContext(ctx, &rows, `SELECT * FROM `+ledgerTable+`
        WHERE status = 'failed' AND failure_reported = false
        ORDER BY updated_at, id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list unreported failures: %w", err)
	}
	return rowsToDeliveries(rows)
}

// RecoverExpiredLeases implements delivery.Ledger.
func (l *Ledger) RecoverExpiredLeases(ctx context.Context, now time.Time) (int, error) {
	res, err := l.db.ExecContext(ctx, `UPDATE `+ledgerTable+`
        SET status = 'waiting', next_attempt_at = $1,
            lease_token = NULL, lease_until = NULL, updated_at = now()
        WHERE status = 'sending' AND lease_until <= $1`, now)
	if err != nil {
		return 0, fmt.Errorf("recover expired leases: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("read rows affected for lease recovery: %w", err)
	}
	return int(affected), nil
}

// Stats implements delivery.Ledger.
func (l *Ledger) Stats(ctx context.Context) (delivery.Stats, error) {
	stats := delivery.Stats{ByStatus: make(map[delivery.Status]int)}

	var statusCounts []struct {
		Status string `db:"status"`
		Count  int    `db:"count"`
	}
	if err := l.db.SelectContext(ctx, &statusCounts,
		`SELECT status, count(*) AS count FROM `+ledgerTable+` GROUP BY status`); err != nil {
		return stats, fmt.Errorf("ledger status counts: %w", err)
	}
	for _, sc := range statusCounts {
		stats.ByStatus[delivery.Status(sc.Status)] = sc.Count
		stats.Total += sc.Count
	}

	if err := l.db.GetContext(ctx, &stats.UnreportedFailures,
		`SELECT count(*) FROM `+ledgerTable+` WHERE status = 'failed' AND failure_reported = false`); err != nil {
		return stats, fmt.Errorf("ledger unreported count: %w", err)
	}

	var oldestSeconds *float64
	if err := l.db.GetContext(ctx, &oldestSeconds,
		`SELECT COALESCE(EXTRACT(EPOCH FROM (now() - MIN(next_attempt_at)))::float8, 0)
         FROM `+ledgerTable+` WHERE status IN ('pending', 'waiting')`); err != nil {
		return stats, fmt.Errorf("ledger oldest pending age: %w", err)
	}
	if oldestSeconds != nil && *oldestSeconds > 0 {
		stats.OldestPendingAge = time.Duration(*oldestSeconds * float64(time.Second))
	}
	return stats, nil
}

// List implements delivery.Ledger.
func (l *Ledger) List(ctx context.Context) ([]delivery.Delivery, error) {
	var rows []ledgerRow
	if err := l.db.SelectContext(ctx, &rows,
		`SELECT * FROM `+ledgerTable+` ORDER BY created_at, id`); err != nil {
		return nil, fmt.Errorf("list ledger: %w", err)
	}
	return rowsToDeliveries(rows)
}

func rowsToDeliveries(rows []ledgerRow) ([]delivery.Delivery, error) {
	out := make([]delivery.Delivery, 0, len(rows))
	for i := range rows {
		d, err := rows[i].toDelivery()
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

func checkLeaseTransition(res interface {
	RowsAffected() (int64, error)
}) error {
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected: %w", err)
	}
	if affected == 0 {
		return delivery.ErrLeaseLost
	}
	return nil
}
