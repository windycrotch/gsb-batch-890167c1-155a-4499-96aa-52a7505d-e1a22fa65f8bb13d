// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package deliveryrepository

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/pgtesting"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// insertTestNotification creates the parent notification row required by the
// delivery_ledger foreign key and returns its id.
func insertTestNotification(t *testing.T, db *sqlx.DB) string {
	t.Helper()
	var id string
	err := db.QueryRowxContext(context.Background(),
		`INSERT INTO notification_service.notifications
            (origin, timestamp, title, detail, level)
         VALUES ('test-origin', $1, 'Test Notification', 'detail body', 'info')
         RETURNING id`,
		time.Now().UTC().Format(time.RFC3339Nano),
	).Scan(&id)
	require.NoError(t, err)
	return id
}

func testIntent(notificationID, channelID, target string) delivery.Intent {
	return delivery.Intent{
		Key: delivery.Key{
			NotificationID: notificationID,
			ChannelID:      channelID,
			Target:         target,
		},
		ChannelType: models.ChannelTypeMail,
		Notification: models.Notification{
			Id:        notificationID,
			Origin:    "test-origin",
			Timestamp: "2026-01-01T00:00:00Z",
			Title:     "Test Notification",
			Detail:    "detail body",
			Level:     "info",
		},
	}
}

// TestPostgresLedger_IdempotentIntentsAndClaimCAS exercises the production
// PostgreSQL adapter against the migrated test database: idempotent intent
// insertion, lease claiming with attempt counting, backoff rescheduling,
// compare-and-set transitions and terminal failure reporting.
func TestPostgresLedger_IdempotentIntentsAndClaimCAS(t *testing.T) {
	t.Parallel()

	db := pgtesting.NewDB(t)
	ledger, err := NewLedger(db)
	require.NoError(t, err)
	ctx := context.Background()

	notificationID := insertTestNotification(t, db)
	intent := testIntent(notificationID, "mail-channel-1", "a@example.com")

	// Ensuring the same intent twice (e.g. duplicate rule action / restart
	// reconciliation) must create exactly one row.
	require.NoError(t, ledger.EnsureIntents(ctx, []delivery.Intent{intent}, 11))
	require.NoError(t, ledger.EnsureIntents(ctx, []delivery.Intent{intent}, 11))

	all, err := ledger.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	d := all[0]
	assert.Equal(t, delivery.StatusPending, d.Status)
	assert.Equal(t, 0, d.Attempts)
	assert.Equal(t, intent.Key.IdempotencyKey(), d.IdempotencyKey)
	assert.Equal(t, models.ChannelTypeMail, d.ChannelType)
	assert.Equal(t, "Test Notification", d.Notification.Title)

	// Claim due rows.
	now := time.Now().UTC()
	claimed, err := ledger.ClaimDue(ctx, now, 16, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	claimedDelivery := claimed[0]
	assert.Equal(t, delivery.StatusSending, claimedDelivery.Status)
	assert.Equal(t, 1, claimedDelivery.Attempts)
	require.NotEmpty(t, claimedDelivery.LeaseToken)
	oldToken := claimedDelivery.LeaseToken

	// A stale/wrong lease token cannot transition the row.
	err = ledger.MarkSucceeded(ctx, d.ID, "wrong-token")
	assert.ErrorIs(t, err, delivery.ErrLeaseLost)

	// Reschedule with a future next attempt; it must not be claimable yet.
	future := now.Add(time.Hour)
	require.NoError(t, ledger.MarkRetry(ctx, d.ID, oldToken, future, "temporary failure"))
	notDue, err := ledger.ClaimDue(ctx, now.Add(time.Second), 16, time.Minute)
	require.NoError(t, err)
	assert.Empty(t, notDue)

	// After the backoff deadline the row is claimed again (attempt 2).
	reclaimed, err := ledger.ClaimDue(ctx, now.Add(2*time.Hour), 16, time.Minute)
	require.NoError(t, err)
	require.Len(t, reclaimed, 1)
	assert.Equal(t, 2, reclaimed[0].Attempts)
	newToken := reclaimed[0].LeaseToken
	assert.NotEqual(t, oldToken, newToken)

	// The rightful owner records success exactly once.
	require.NoError(t, ledger.MarkSucceeded(ctx, d.ID, newToken))
	err = ledger.MarkSucceeded(ctx, d.ID, newToken)
	assert.ErrorIs(t, err, delivery.ErrLeaseLost)

	final, err := ledger.List(ctx)
	require.NoError(t, err)
	require.Len(t, final, 1)
	assert.Equal(t, delivery.StatusSucceeded, final[0].Status)

	stats, err := ledger.Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, stats.Total)
	assert.Equal(t, 1, stats.ByStatus[delivery.StatusSucceeded])
}

// TestPostgresLedger_TerminalFailureAndReportReconciliation verifies the
// failed -> failure-notice-reported flow and expired-lease recovery.
func TestPostgresLedger_TerminalFailureAndReportReconciliation(t *testing.T) {
	t.Parallel()

	db := pgtesting.NewDB(t)
	ledger, err := NewLedger(db)
	require.NoError(t, err)
	ctx := context.Background()

	notificationID := insertTestNotification(t, db)
	intent := testIntent(notificationID, "mail-channel-1", "doomed@example.com")
	require.NoError(t, ledger.EnsureIntents(ctx, []delivery.Intent{intent}, 3))

	claimed, err := ledger.ClaimDue(ctx, time.Now().UTC(), 16, time.Second)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	d := claimed[0]

	won, err := ledger.MarkFailed(ctx, d.ID, d.LeaseToken, "channel down")
	require.NoError(t, err)
	assert.True(t, won)

	// A second terminal transition by a lost lease is rejected.
	won, err = ledger.MarkFailed(ctx, d.ID, d.LeaseToken, "again")
	assert.False(t, won)
	assert.ErrorIs(t, err, delivery.ErrLeaseLost)

	unreported, err := ledger.ListUnreportedFailures(ctx, 10)
	require.NoError(t, err)
	require.Len(t, unreported, 1)
	assert.Equal(t, d.ID, unreported[0].ID)

	noticeID := uuid.NewString()
	require.NoError(t, ledger.MarkFailureReported(ctx, d.ID, noticeID))
	unreported, err = ledger.ListUnreportedFailures(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, unreported)

	stats, err := ledger.Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, stats.ByStatus[delivery.StatusFailed])
	assert.Equal(t, 0, stats.UnreportedFailures)

	// Expired sending leases are reset to immediately-due waiting rows.
	intent2 := testIntent(insertTestNotification(t, db), "teams-channel-2", "")
	require.NoError(t, ledger.EnsureIntents(ctx, []delivery.Intent{intent2}, 3))
	claimed2, err := ledger.ClaimDue(ctx, time.Now().UTC(), 16, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed2, 1)
	recovered, err := ledger.RecoverExpiredLeases(ctx, time.Now().UTC().Add(2*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 1, recovered)
	dueAgain, err := ledger.ClaimDue(ctx, time.Now().UTC().Add(2*time.Hour), 16, time.Minute)
	require.NoError(t, err)
	require.Len(t, dueAgain, 1)
	assert.Equal(t, delivery.StatusSending, dueAgain[0].Status)
}
