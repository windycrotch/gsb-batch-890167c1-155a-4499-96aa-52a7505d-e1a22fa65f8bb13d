// SPDX-FileCopyrightText: 2024 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"fmt"

	"github.com/greenbone/opensight-golang-libraries/pkg/query"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// NotificationService is the application service behind the notification API.
// Ingestion (CreateNotification) only persists the notification and hands the
// stored row to the delivery engine; all rule evaluation and channel I/O happen
// asynchronously from durable ledger state. This keeps the create endpoint
// fast and independent of retry backlog and channel availability.
type NotificationService interface {
	ListNotifications(
		ctx context.Context,
		resultSelector query.ResultSelector,
	) (notifications []models.Notification, totalResult uint64, err error)
	CreateNotification(
		ctx context.Context,
		notificationIn models.Notification,
	) (notification models.Notification, err error)
}

// Shutdowner is implemented by the concrete service so main can drain the
// delivery pipeline during graceful process shutdown.
type Shutdowner interface {
	Shutdown(ctx context.Context) error
}

type NotificationRepository interface {
	ListNotifications(
		ctx context.Context,
		resultSelector query.ResultSelector,
	) (notifications []models.Notification, totalResult uint64, err error)
	CreateNotification(ctx context.Context, notification models.Notification) (models.Notification, error)
}

type RuleService interface {
	ProcessRules(ctx context.Context, notification models.Notification) ([]models.Action, error)
}

type NotificationChannelService interface {
	GetNotificationChannelByIdAndType(
		ctx context.Context,
		id string,
		channelType models.ChannelType,
	) (models.NotificationChannel, error)
}

type WebhookService interface {
	SendMessage(webhookUrl string, message string) error
}

type MailService interface {
	SendMail(
		ctx context.Context,
		channel models.NotificationChannel,
		recipient string,
		subject string,
		htmlBody string,
	) error
}

// Option configures the notification service and its delivery engine.
type Option func(*notificationService)

// WithDeliveryLedger injects the durable delivery ledger. The production
// wiring passes the PostgreSQL adapter; tests and local verification pass an
// in-memory or file-backed ledger. Without this option an in-memory ledger is
// used (retries survive worker restarts only within the process).
func WithDeliveryLedger(ledger delivery.Ledger) Option {
	return func(s *notificationService) {
		s.ledger = ledger
	}
}

// WithDeliveryConfig overrides the delivery engine tuning. The local
// verification samples use delivery.Config.WithFastTiming.
func WithDeliveryConfig(cfg delivery.Config) Option {
	return func(s *notificationService) {
		s.deliveryConfig = cfg
	}
}

type notificationService struct {
	store             NotificationRepository
	ruleService       RuleService
	channelService    NotificationChannelService
	mailService       MailService
	mattermostService WebhookService
	teamsService      WebhookService

	ledger         delivery.Ledger
	deliveryConfig delivery.Config
	engine         *delivery.Engine
}

func NewNotificationService(
	store NotificationRepository,
	ruleService RuleService,
	channelService NotificationChannelService,
	mailService MailService,
	mattermostService WebhookService,
	teamsService WebhookService,
	opts ...Option,
) NotificationService {

	service := &notificationService{
		store:             store,
		ruleService:       ruleService,
		channelService:    channelService,
		mailService:       mailService,
		mattermostService: mattermostService,
		teamsService:      teamsService,
	}
	for _, opt := range opts {
		opt(service)
	}
	if service.ledger == nil {
		service.ledger = delivery.NewMemoryLedger()
	}

	planner := &rulePlanner{ruleService: ruleService}
	resolver := &channelResolver{channelService: channelService}
	sender := &channelSender{
		mail:       mailService,
		mattermost: mattermostService,
		teams:      teamsService,
	}
	failureSink := &failureSink{store: store}

	service.engine = delivery.NewEngine(
		service.ledger,
		planner,
		resolver,
		sender,
		failureSink,
		service.deliveryConfig,
	)
	service.engine.Start()
	service.wirePlanReconciliation()

	return service
}

// Shutdown drains in-flight delivery work and stops the engine within the
// caller's deadline. All pending deliveries are already persisted in the
// ledger and are resumed by the next process via lease recovery.
func (s *notificationService) Shutdown(ctx context.Context) error {
	return s.engine.Shutdown(ctx)
}

// Engine exposes the underlying delivery engine for diagnostics and local
// verification samples that construct the service with fakes.
func (s *notificationService) Engine() *delivery.Engine {
	return s.engine
}

func (s *notificationService) ListNotifications(
	ctx context.Context,
	resultSelector query.ResultSelector,
) (notifications []models.Notification, totalResult uint64, err error) {
	return s.store.ListNotifications(ctx, resultSelector)
}

// CreateNotification persists the notification first (so the API contract and
// the "stored but never forwarded" failure mode are impossible) and then
// hands the stored row (with its generated id) to the delivery engine. The
// call itself never performs rule evaluation or channel I/O and never blocks
// on the retry backlog: planning is enqueued to a bounded queue with a
// non-blocking fallback, and all outbound work is durable in the ledger.
func (s *notificationService) CreateNotification(
	ctx context.Context,
	notificationIn models.Notification,
) (notification models.Notification, err error) {

	notification, err = s.store.CreateNotification(ctx, notificationIn)
	if err != nil {
		return models.Notification{}, fmt.Errorf("failed to store notification: %w", err)
	}

	// Use the stored notification so the delivery identity carries the
	// persisted notification id. Internal system notices are ignored by the
	// planner as a second line of defense (they are never enqueued here by the
	// failure sink, which writes directly through the repository).
	s.engine.SubmitPlanning(notification)

	return notification, nil
}
