// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/logs"
	"github.com/greenbone/opensight-notification-service/pkg/models"
)

const (
	planStatusPending = "pending"
	planStatusPlanned = "planned"
	planStatusFailed  = "failed"
)

// pendingPlanStore is the optional repository capability for durable
// planning-state reconciliation. The PostgreSQL notification repository
// implements it; mocks and in-memory test stores without it simply skip
// reconciliation (the in-process planning queue covers normal operation).
type pendingPlanStore interface {
	ListPendingPlanNotifications(ctx context.Context, limit int) ([]models.Notification, error)
	MarkNotificationPlanStatus(ctx context.Context, id, status string) error
}

// wirePlanReconciliation connects the engine's planning completion hook to the
// persisted plan_status and re-enqueues notifications left in 'pending' by a
// previous process (crash between insert and planning).
func (s *notificationService) wirePlanReconciliation() {
	pendingStore, isDurable := s.store.(pendingPlanStore)

	s.engine.PlanCompleted = func(notification models.Notification, planErr error) {
		if !isDurable || notification.Id == "" {
			return
		}
		status := planStatusPlanned
		if planErr != nil {
			status = planStatusFailed
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := pendingStore.MarkNotificationPlanStatus(ctx, notification.Id, status); err != nil {
			logs.Ctx(ctx).Warn().Err(err).
				Str("notificationId", notification.Id).
				Str("planStatus", status).
				Msg("failed to persist notification plan status")
		}
	}

	if !isDurable {
		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		pending, err := pendingStore.ListPendingPlanNotifications(ctx, 500)
		if err != nil {
			logs.Ctx(ctx).Error().Err(err).Msg("startup plan reconciliation failed to list pending notifications")
			return
		}
		for _, notification := range pending {
			logs.Ctx(ctx).Info().
				Str("notificationId", notification.Id).
				Msg("re-enqueuing notification with pending plan status")
			s.engine.SubmitPlanning(notification)
		}
	}()
}
