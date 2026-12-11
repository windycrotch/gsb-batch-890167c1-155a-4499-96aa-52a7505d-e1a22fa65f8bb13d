// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"fmt"

	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// rulePlanner adapts the existing RuleService to the delivery.Planner
// interface. It expands rule actions into one delivery intent per
// (notification, channel, recipient) identity; the ledger's unique key makes
// duplicate/overlapping rule actions converge to a single delivery.
type rulePlanner struct {
	ruleService RuleService
}

// Plan implements delivery.Planner.
func (p *rulePlanner) Plan(ctx context.Context, notification models.Notification) ([]delivery.Intent, error) {
	if p.ruleService == nil {
		return nil, fmt.Errorf("rule service is not configured")
	}
	actions, err := p.ruleService.ProcessRules(ctx, notification)
	if err != nil {
		return nil, fmt.Errorf("failed to process rules: %w", err)
	}

	intents := make([]delivery.Intent, 0, len(actions))
	for _, action := range actions {
		target := normalizeRecipientTarget(action.Recipient)
		intents = append(intents, delivery.Intent{
			Key: delivery.Key{
				NotificationID: notification.Id,
				ChannelID:      action.Channel.ID,
				Target:         target,
			},
			ChannelType:  action.Channel.Type,
			Notification: notification,
		})
	}
	return intents, nil
}

// normalizeRecipientTarget trims the recipient identity. RuleService already
// splits comma-separated recipient lists and trims entries; this is a
// defensive normalization for direct callers.
func normalizeRecipientTarget(recipient string) string {
	return trimSpace(recipient)
}

func trimSpace(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t' || s[0] == '\r' || s[0] == '\n') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t' || s[len(s)-1] == '\r' || s[len(s)-1] == '\n') {
		s = s[:len(s)-1]
	}
	return s
}

// channelResolver adapts NotificationChannelService to delivery.ChannelResolver.
type channelResolver struct {
	channelService NotificationChannelService
}

// ResolveChannel implements delivery.ChannelResolver.
func (r *channelResolver) ResolveChannel(
	ctx context.Context,
	channelID string,
	channelType models.ChannelType,
) (models.NotificationChannel, error) {
	if r.channelService == nil {
		return models.NotificationChannel{}, fmt.Errorf("channel service is not configured")
	}
	return r.channelService.GetNotificationChannelByIdAndType(ctx, channelID, channelType)
}

// idempotentWebhookService is implemented by the concrete Mattermost/Teams
// services. The generated mocks only implement the legacy SendMessage method;
// the adapter falls back to it when the enhanced method is unavailable.
type idempotentWebhookService interface {
	SendMessageWithIdempotency(ctx context.Context, webhookUrl string, message string, idempotencyKey string) error
}

// idempotentMailService is implemented by the concrete mail service.
type idempotentMailService interface {
	SendMailWithIdempotency(
		ctx context.Context,
		channel models.NotificationChannel,
		recipient string,
		subject string,
		htmlBody string,
		idempotencyKey string,
	) error
}

// channelSender dispatches one delivery attempt to the configured channel
// implementation and carries the stable idempotency key where supported.
type channelSender struct {
	mail       MailService
	mattermost WebhookService
	teams      WebhookService
}

// Send implements delivery.Sender.
func (s *channelSender) Send(ctx context.Context, message delivery.Message) error {
	subject := createSubject(message.Notification)
	body := message.Notification.Detail

	switch message.ChannelType {
	case models.ChannelTypeMail:
		if s.mail == nil {
			return fmt.Errorf("mail service is not configured for channel %s", message.Key.ChannelID)
		}
		if idem, ok := s.mail.(idempotentMailService); ok {
			return idem.SendMailWithIdempotency(ctx, message.Channel, message.Recipient, subject, body, message.IdempotencyKey)
		}
		return s.mail.SendMail(ctx, message.Channel, message.Recipient, subject, body)

	case models.ChannelTypeTeams:
		if s.teams == nil {
			return fmt.Errorf("teams service is not configured for channel %s", message.Key.ChannelID)
		}
		markdown := convertToMarkDownMessage(subject, body)
		return sendWebhook(ctx, s.teams, message.Channel, markdown, message.IdempotencyKey)

	case models.ChannelTypeMattermost:
		if s.mattermost == nil {
			return fmt.Errorf("mattermost service is not configured for channel %s", message.Key.ChannelID)
		}
		markdown := convertToMarkDownMessage(subject, body)
		return sendWebhook(ctx, s.mattermost, message.Channel, markdown, message.IdempotencyKey)

	default:
		return fmt.Errorf("invalid channel type: %s, allowed are %v", message.ChannelType, models.AllowedChannels)
	}
}

func sendWebhook(
	ctx context.Context,
	service WebhookService,
	channel models.NotificationChannel,
	markdownMessage string,
	idempotencyKey string,
) error {
	if channel.WebhookUrl == nil || *channel.WebhookUrl == "" {
		return fmt.Errorf("webhook URL is not configured for channel %s", channel.Id)
	}
	if idem, ok := service.(idempotentWebhookService); ok {
		return idem.SendMessageWithIdempotency(ctx, *channel.WebhookUrl, markdownMessage, idempotencyKey)
	}
	return service.SendMessage(*channel.WebhookUrl, markdownMessage)
}
