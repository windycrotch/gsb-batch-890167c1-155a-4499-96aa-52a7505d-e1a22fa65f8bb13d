// SPDX-FileCopyrightText: 2024 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationrepository

import (
	"context"
	"errors"
	"fmt"

	pgquery "github.com/greenbone/opensight-golang-libraries/pkg/postgres/query"
	"github.com/greenbone/opensight-golang-libraries/pkg/query"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/repository"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

type NotificationRepository interface {
	ListNotifications(
		ctx context.Context,
		resultSelector query.ResultSelector,
	) (notifications []models.Notification, totalResults uint64, err error)
	CreateNotification(
		ctx context.Context,
		notificationIn models.Notification,
	) (notification models.Notification, err error)
}

type notificationRepository struct {
	client *sqlx.DB
}

func NewNotificationRepository(db *sqlx.DB) (NotificationRepository, error) {
	if db == nil {
		return nil, errors.New("nil db reference")
	}
	client := &notificationRepository{
		client: db,
	}
	return client, nil
}

func (r *notificationRepository) ListNotifications(
	ctx context.Context,
	resultSelector query.ResultSelector,
) (notifications []models.Notification, totalResults uint64, err error) {
	querySettings := pgquery.Settings{
		FilterFieldMapping:      notificationFieldMapping(),
		SortingTieBreakerColumn: "id",
	}

	listQuery, queryParams, err := repository.BuildListQuery(resultSelector, unfilteredListNotificationsQuery, querySettings)
	if err != nil {
		return nil, 0, fmt.Errorf("error building list query: %w", err)
	}

	var notificationRows []notificationRow
	err = r.client.SelectContext(ctx, &notificationRows, listQuery, queryParams...)
	if err != nil {
		err = fmt.Errorf("error getting notifications from database: %w", err)
		return
	}

	countQuery, queryParams, err := repository.BuildCountQuery(resultSelector.Filter, unfilteredListNotificationsQuery, querySettings)
	if err != nil {
		return nil, 0, fmt.Errorf("error building count query: %w", err)
	}
	err = r.client.QueryRowxContext(ctx, countQuery, queryParams...).Scan(&totalResults)
	if err != nil {
		err = fmt.Errorf("error getting total results: %w", err)
		return
	}

	notifications = make([]models.Notification, 0, len(notificationRows))
	for _, row := range notificationRows {
		notification, err := row.ToNotificationModel()
		if err != nil {
			return nil, 0, fmt.Errorf("failed to transform notification db entry: %w", err)
		}
		notifications = append(notifications, notification)
	}
	return
}

func (r *notificationRepository) CreateNotification(
	ctx context.Context,
	notificationIn models.Notification,
) (notification models.Notification, err error) {
	insertRow, err := toNotificationRow(notificationIn)
	if err != nil {
		return notification, fmt.Errorf("invalid argument for inserting notification into database: %w", err)
	}

	createNotificationStatement, err := r.client.PrepareNamedContext(ctx, createNotificationQuery)
	if err != nil {
		return notification, fmt.Errorf("could not prepare sql statement: %w", err)
	}

	var row notificationRow
	err = createNotificationStatement.QueryRowxContext(ctx, insertRow).StructScan(&row)
	if err != nil {
		return notification, fmt.Errorf("could not insert into database: %w", err)
	}

	notification, err = row.ToNotificationModel()
	if err != nil {
		return notification, fmt.Errorf("failed to transform notification db entry to model: %w", err)
	}

	return notification, nil
}

// CreateDeliveryFailureNotification creates the user-facing failure prompt
// for a terminally failed delivery. It is idempotent per delivery id thanks to
// the unique partial index on notifications.source_delivery_id: a reconciler
// retry or a overlapping restart must not create a second prompt for the same
// delivery. On conflict the existing notice is returned.
func (r *notificationRepository) CreateDeliveryFailureNotification(
	ctx context.Context,
	notificationIn models.Notification,
	deliveryID string,
) (notification models.Notification, err error) {
	insertRow, err := toNotificationRow(notificationIn)
	if err != nil {
		return notification, fmt.Errorf("invalid argument for inserting failure notification: %w", err)
	}
	sourceDeliveryID := deliveryID
	insertRow.SourceDeliveryID = &sourceDeliveryID

	statement, err := r.client.PrepareNamedContext(ctx, createDeliveryFailureNoticeQuery)
	if err != nil {
		return notification, fmt.Errorf("could not prepare failure notice statement: %w", err)
	}
	defer func() { _ = statement.Close() }()

	var row notificationRow
	queryErr := statement.QueryRowxContext(ctx, insertRow).StructScan(&row)
	if queryErr == nil {
		return row.ToNotificationModel()
	}

	var pqErr *pq.Error
	if errors.As(queryErr, &pqErr) && pqErr.Code == "23505" { // unique_violation
		var existing notificationRow
		if getErr := r.client.GetContext(ctx, &existing, getNotificationBySourceDeliveryQuery, deliveryID); getErr != nil {
			return notification, fmt.Errorf("failure notice insert conflict but lookup failed: %w (original: %v)", getErr, queryErr)
		}
		return existing.ToNotificationModel()
	}

	return notification, fmt.Errorf("could not insert delivery failure notification: %w", queryErr)
}

// ListPendingPlanNotifications returns notifications whose rule evaluation
// and intent persistence have not completed. Used at startup to reconcile
// the small window between notification insert and asynchronous planning.
func (r *notificationRepository) ListPendingPlanNotifications(ctx context.Context, limit int) ([]models.Notification, error) {
	if limit <= 0 {
		limit = 500
	}
	var rows []notificationRow
	if err := r.client.SelectContext(ctx, &rows,
		`SELECT * FROM `+notificationsTable+` WHERE plan_status = 'pending' LIMIT $1`, limit); err != nil {
		return nil, fmt.Errorf("list pending plan notifications: %w", err)
	}
	notifications := make([]models.Notification, 0, len(rows))
	for _, row := range rows {
		notification, err := row.ToNotificationModel()
		if err != nil {
			return nil, fmt.Errorf("failed to transform notification db entry: %w", err)
		}
		notifications = append(notifications, notification)
	}
	return notifications, nil
}

// MarkNotificationPlanStatus records the planning outcome for a notification.
func (r *notificationRepository) MarkNotificationPlanStatus(ctx context.Context, id, status string) error {
	if _, err := r.client.ExecContext(ctx,
		`UPDATE `+notificationsTable+` SET plan_status = $2 WHERE id = $1`, id, status); err != nil {
		return fmt.Errorf("mark notification plan status %q: %w", status, err)
	}
	return nil
}
