// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package deliveryverify provides in-memory fakes and builders used by the
// repeatable local verification samples (cmd/delivery-verify and the
// notificationservice scenario tests). It exercises the real
// notificationservice.NotificationService.CreateNotification path and the
// real delivery engine without requiring PostgreSQL, Docker or external
// channels.
package deliveryverify

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/greenbone/opensight-golang-libraries/pkg/query"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/services/notificationservice"
)

// MemNotificationRepo is a concurrency-safe in-memory NotificationRepository.
type MemNotificationRepo struct {
	mu            sync.Mutex
	notifications map[string]models.Notification
}

// NewMemNotificationRepo creates an empty in-memory repository.
func NewMemNotificationRepo() *MemNotificationRepo {
	return &MemNotificationRepo{notifications: make(map[string]models.Notification)}
}

// CreateNotification implements notificationservice.NotificationRepository.
func (r *MemNotificationRepo) CreateNotification(_ context.Context, n models.Notification) (models.Notification, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n.Id == "" {
		n.Id = uuid.NewString()
	}
	r.notifications[n.Id] = n
	return n, nil
}

// ListNotifications implements notificationservice.NotificationRepository (not
// used by the delivery scenarios).
func (r *MemNotificationRepo) ListNotifications(
	_ context.Context,
	_ query.ResultSelector,
) ([]models.Notification, uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]models.Notification, 0, len(r.notifications))
	for _, n := range r.notifications {
		out = append(out, n)
	}
	return out, uint64(len(out)), nil
}

// Count returns the number of stored notifications.
func (r *MemNotificationRepo) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.notifications)
}

// Notifications returns all stored notifications.
func (r *MemNotificationRepo) Notifications() []models.Notification {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]models.Notification, 0, len(r.notifications))
	for _, n := range r.notifications {
		out = append(out, n)
	}
	return out
}

// InternalFailureNotices returns system-generated failure prompts
// (Internal=true) grouped by the delivery id recorded in CustomFields.
func (r *MemNotificationRepo) InternalFailureNotices() []models.Notification {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []models.Notification
	for _, n := range r.notifications {
		if n.Internal {
			out = append(out, n)
		}
	}
	return out
}

// ScriptedRuleService returns scripted actions per notification.
type ScriptedRuleService struct {
	mu      sync.Mutex
	Actions func(n models.Notification) []models.Action
	Calls   int
}

// ProcessRules implements notificationservice.RuleService.
func (s *ScriptedRuleService) ProcessRules(_ context.Context, n models.Notification) ([]models.Action, error) {
	s.mu.Lock()
	s.Calls++
	fn := s.Actions
	s.mu.Unlock()
	if fn == nil {
		return nil, nil
	}
	return fn(n), nil
}

// StaticChannelService always resolves to one channel.
type StaticChannelService struct {
	Channel models.NotificationChannel
}

// GetNotificationChannelByIdAndType implements
// notificationservice.NotificationChannelService.
func (s *StaticChannelService) GetNotificationChannelByIdAndType(
	_ context.Context,
	_ string,
	_ models.ChannelType,
) (models.NotificationChannel, error) {
	return s.Channel, nil
}

// MailChannel returns the standard fake mail channel configuration.
func MailChannel() models.NotificationChannel {
	sender := "alerting@example.com"
	domain := "mail.example.com"
	port := 587
	return models.NotificationChannel{
		Id:                 "mail-channel-1",
		ChannelType:        models.ChannelTypeMail,
		ChannelName:        "Verification Mail Channel",
		SenderEmailAddress: &sender,
		Domain:             &domain,
		Port:               &port,
	}
}

// IdempotentMail adapts a *delivery.FakeChannel to the service's MailService
// interface. It implements the optional idempotent method so the stable
// delivery key reaches the deduplicating fake channel.
type IdempotentMail struct {
	Channel *delivery.FakeChannel
}

// NewIdempotentMail wraps a fake channel as a MailService.
func NewIdempotentMail(channel *delivery.FakeChannel) *IdempotentMail {
	return &IdempotentMail{Channel: channel}
}

// SendMail implements notificationservice.MailService (fallback path without
// the idempotency key; the service uses SendMailWithIdempotency when present).
func (m *IdempotentMail) SendMail(
	ctx context.Context,
	channel models.NotificationChannel,
	recipient string,
	subject string,
	htmlBody string,
) error {
	return m.SendMailWithIdempotency(ctx, channel, recipient, subject, htmlBody, "")
}

// SendMailWithIdempotency is the key-aware mail entry point.
func (m *IdempotentMail) SendMailWithIdempotency(
	ctx context.Context,
	_ models.NotificationChannel,
	recipient string,
	subject string,
	htmlBody string,
	idempotencyKey string,
) error {
	return m.Channel.Send(ctx, delivery.Message{
		IdempotencyKey: idempotencyKey,
		ChannelType:    models.ChannelTypeMail,
		Recipient:      recipient,
		Notification: models.Notification{
			Title:  subject,
			Detail: htmlBody,
		},
	})
}

// RecipientGate is a mail transport that permanently fails a configured set
// of recipients while delegating all others to an inner idempotent mail.
// It models destinations whose channel never recovers.
type RecipientGate struct {
	mu        sync.Mutex
	Down      map[string]bool
	Inner     *IdempotentMail
	FailDelay time.Duration
}

// SendMail implements notificationservice.MailService.
func (g *RecipientGate) SendMail(
	ctx context.Context,
	channel models.NotificationChannel,
	recipient string,
	subject string,
	htmlBody string,
) error {
	return g.SendMailWithIdempotency(ctx, channel, recipient, subject, htmlBody, "")
}

// SendMailWithIdempotency implements the key-aware mail entry point.
func (g *RecipientGate) SendMailWithIdempotency(
	ctx context.Context,
	channel models.NotificationChannel,
	recipient string,
	subject string,
	htmlBody string,
	idempotencyKey string,
) error {
	g.mu.Lock()
	down := g.Down[recipient]
	delay := g.FailDelay
	g.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if down {
		return delivery.ErrChannelDown
	}
	return g.Inner.SendMailWithIdempotency(ctx, channel, recipient, subject, htmlBody, idempotencyKey)
}

// BuildService wires the REAL notificationservice over the given ledger with
// scripted rules/actions and the supplied mail transport. The returned
// NotificationService must be shut down via the Shutdowner interface.
func BuildService(
	repo notificationservice.NotificationRepository,
	ledger delivery.Ledger,
	cfg delivery.Config,
	mail notificationservice.MailService,
	actions func(n models.Notification) []models.Action,
) notificationservice.NotificationService {
	rules := &ScriptedRuleService{Actions: actions}
	channels := &StaticChannelService{Channel: MailChannel()}
	return notificationservice.NewNotificationService(
		repo,
		rules,
		channels,
		mail,
		nil,
		nil,
		notificationservice.WithDeliveryLedger(ledger),
		notificationservice.WithDeliveryConfig(cfg),
	)
}

// Shutdown is a test/helper convenience that shuts the service down with a
// bounded context.
func Shutdown(ctx context.Context, svc notificationservice.NotificationService) error {
	if shutdowner, ok := svc.(notificationservice.Shutdowner); ok {
		return shutdowner.Shutdown(ctx)
	}
	return nil
}

// MailActionFor builds the standard single mail action for a notification,
// addressed to user-<notification-id>@example.com.
func MailActionFor(n models.Notification) []models.Action {
	return []models.Action{{
		Channel: models.ChannelReference{
			ID:   MailChannel().Id,
			Type: models.ChannelTypeMail,
		},
		Recipient: "user-" + n.Id + "@example.com",
	}}
}
