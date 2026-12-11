// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"fmt"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/notifications"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// deliveryFailureNoticeStore is an optional repository capability that creates
// the terminal failure prompt idempotently per delivery id. The PostgreSQL
// notification repository implements it with a unique
// notifications.source_delivery_id index; repositories/mocks without it fall
// back to a plain CreateNotification.
type deliveryFailureNoticeStore interface {
	CreateDeliveryFailureNotification(
		ctx context.Context,
		notification models.Notification,
		deliveryID string,
	) (models.Notification, error)
}

// failureSink implements delivery.FailureSink. It creates user-facing failure
// prompts directly through the notification repository — never through
// NotificationService.CreateNotification — and marks them as internal system
// notices with a reserved OriginClass. The delivery planner additionally
// skips notifications with Internal=true, so a failure prompt can never be
// evaluated against alert rules and re-forwarded.
type failureSink struct {
	store NotificationRepository
}

// ReportDeliveryFailure creates the failure prompt for a terminally failed
// delivery. The production store deduplicates by delivery id, so reconciler
// retries (or a second process during a rolling restart) yield at most one
// prompt per delivery.
func (s *failureSink) ReportDeliveryFailure(
	ctx context.Context,
	d delivery.Delivery,
	lastError string,
) (string, error) {
	notice := buildDeliveryFailureNotice(d, lastError)

	if idempotentStore, ok := s.store.(deliveryFailureNoticeStore); ok {
		created, err := idempotentStore.CreateDeliveryFailureNotification(ctx, notice, d.ID)
		if err != nil {
			return "", fmt.Errorf("create delivery failure notification: %w", err)
		}
		return created.Id, nil
	}

	created, err := s.store.CreateNotification(ctx, notice)
	if err != nil {
		return "", fmt.Errorf("create delivery failure notification: %w", err)
	}
	return created.Id, nil
}

// ReportPlanningFailure creates the user-facing prompt when alert-rule
// evaluation (or intent persistence) repeatedly fails for a notification.
func (s *failureSink) ReportPlanningFailure(
	ctx context.Context,
	notification models.Notification,
	attempts int,
	lastError string,
) error {
	notice := models.Notification{
		Origin:      models.OriginInternalServiceName,
		OriginClass: models.OriginInternalDeliveryNoticeClass,
		Timestamp:   time.Now().Format(time.RFC3339Nano),
		Title:       fmt.Sprintf("Failed to forward notification %q", notification.Title),
		Detail: fmt.Sprintf(
			"Could not evaluate alert rules for notification %q from %s after %d retries. "+
				"No more retries will be attempted for this notification, however you can see the "+
				"notification in this view. Please check the service logs and contact support if the issue persists. Last error: %s",
			notification.Title, notification.Timestamp, attempts, lastError,
		),
		Level:    notifications.LevelError,
		Internal: true,
		CustomFields: map[string]any{
			"source":         "delivery-planning",
			"notificationId": notification.Id,
		},
	}

	if _, err := s.store.CreateNotification(ctx, notice); err != nil {
		return fmt.Errorf("create planning failure notification: %w", err)
	}
	return nil
}

// buildDeliveryFailureNotice constructs the user-facing failure prompt for a
// terminal delivery failure.
func buildDeliveryFailureNotice(d delivery.Delivery, lastError string) models.Notification {
	recipient := d.Key.Target
	recipientDescription := "channel-wide destination"
	if recipient != "" {
		recipientDescription = fmt.Sprintf("recipient %q", recipient)
	}

	return models.Notification{
		Origin:      models.OriginInternalServiceName,
		OriginClass: models.OriginInternalDeliveryNoticeClass,
		Timestamp:   time.Now().Format(time.RFC3339Nano),
		Title:       fmt.Sprintf("Failed to forward notification %q", d.Notification.Title),
		Detail: fmt.Sprintf(
			"Notification %q from %s could not be forwarded to channel %q (%s) for %s after %d attempts. "+
				"No more retries will be attempted for this delivery; the original notification remains visible in this view. "+
				"Please check the channel configuration and availability if the issue persists. Last error: %s",
			d.Notification.Title,
			d.Notification.Timestamp,
			d.Key.ChannelID,
			d.ChannelType,
			recipientDescription,
			d.Attempts,
			lastError,
		),
		Level:    notifications.LevelError,
		Internal: true,
		CustomFields: map[string]any{
			"source":         "delivery-exhausted",
			"deliveryId":     d.ID,
			"notificationId": d.Key.NotificationID,
			"channelId":      d.Key.ChannelID,
			"channelType":    string(d.ChannelType),
			"recipient":      d.Key.Target,
		},
	}
}
