// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationrepository

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/pgtesting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test_CreateDeliveryFailureNotification_Idempotent verifies that the
// terminal failure prompt is created at most once per delivery id, including
// when a reconciler retries or two processes report the same delivery.
func Test_CreateDeliveryFailureNotification_Idempotent(t *testing.T) {
	t.Parallel()

	db := pgtesting.NewDB(t)
	// Use the concrete repository because the idempotent failure-notice and
	// plan-reconciliation methods are additional capabilities asserted
	// structurally by the notification service.
	repo := &notificationRepository{client: db}
	ctx := context.Background()

	notice := models.Notification{
		Origin:       models.OriginInternalServiceName,
		OriginClass:  models.OriginInternalDeliveryNoticeClass,
		Timestamp:    time.Now().UTC().Format(time.RFC3339Nano),
		Title:        `Failed to forward notification "Alert"`,
		Detail:       "could not reach channel",
		Level:        "error",
		Internal:     true,
		CustomFields: map[string]any{"source": "delivery-exhausted"},
	}

	deliveryID := uuid.NewString()
	created1, err := repo.CreateDeliveryFailureNotification(ctx, notice, deliveryID)
	require.NoError(t, err)
	require.NotEmpty(t, created1.Id)
	assert.True(t, created1.Internal)
	assert.Equal(t, models.OriginInternalDeliveryNoticeClass, created1.OriginClass)

	// Repeated report for the same delivery returns the existing notice.
	created2, err := repo.CreateDeliveryFailureNotification(ctx, notice, deliveryID)
	require.NoError(t, err)
	assert.Equal(t, created1.Id, created2.Id)

	// A different delivery gets its own notice.
	created3, err := repo.CreateDeliveryFailureNotification(ctx, notice, uuid.NewString())
	require.NoError(t, err)
	assert.NotEqual(t, created1.Id, created3.Id)
}

// Test_ListPendingPlanNotifications verifies the startup reconciliation query
// and the plan-status transition used by the notification service.
func Test_ListPendingPlanNotifications(t *testing.T) {
	t.Parallel()

	db := pgtesting.NewDB(t)
	repo := &notificationRepository{client: db}
	ctx := context.Background()

	notification := models.Notification{
		Origin:      "backend",
		OriginClass: "/test/plan",
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Title:       "Pending plan notification",
		Detail:      "body",
		Level:       "info",
	}
	created, err := repo.CreateNotification(ctx, notification)
	require.NoError(t, err)
	require.NotEmpty(t, created.Id)

	pending, err := repo.ListPendingPlanNotifications(ctx, 100)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	assert.Equal(t, created.Id, pending[0].Id)
	assert.Equal(t, "pending", pending[0].PlanStatus)

	require.NoError(t, repo.MarkNotificationPlanStatus(ctx, created.Id, "planned"))
	pending, err = repo.ListPendingPlanNotifications(ctx, 100)
	require.NoError(t, err)
	assert.Empty(t, pending)
}
