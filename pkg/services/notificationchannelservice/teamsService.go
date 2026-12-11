// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationchannelservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/greenbone/opensight-notification-service/pkg/policy"
)

type TeamsService struct {
	transport *http.Client
}

func NewTeamsService(transport *http.Client) *TeamsService {
	return &TeamsService{transport: transport}
}

// SendMessage sends a message to the given MS Teams webhook URL.
// The message has to be in markdown format. For details see:
// https://learn.microsoft.com/en-us/adaptive-cards/authoring-cards/text-features#markdown-commonmark-subset
func (s *TeamsService) SendMessage(webhookUrl string, message string) error {
	return s.SendMessageWithIdempotency(context.Background(), webhookUrl, message, "")
}

// SendMessageWithIdempotency sends a message and attaches the stable
// idempotency key of the logical delivery. The key is identical across
// retries and restarts of the same notification/channel/recipient delivery.
func (s *TeamsService) SendMessageWithIdempotency(
	ctx context.Context,
	webhookUrl string,
	message string,
	idempotencyKey string,
) error {
	isTeamsOldWebhookUrl, err := policy.IsTeamsOldWebhookUrl(webhookUrl)
	if err != nil {
		return fmt.Errorf("failed to validate teams webhook url: %w", err)
	}

	var msg map[string]any
	if isTeamsOldWebhookUrl {
		msg = map[string]any{
			"text": message,
		}

	} else {
		msg = map[string]any{
			"type": "message",
			"attachments": []map[string]any{
				{
					"contentType": "application/vnd.microsoft.card.adaptive",
					"content": map[string]any{
						"$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
						"type":    "AdaptiveCard",
						"version": "1.2",
						"body": []map[string]any{
							{
								"type": "TextBlock",
								"text": message,
								"wrap": true,
							},
						},
					},
				},
			},
		}

	}

	body, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("can not marshal teams message: %w", err)
	}

	if err := postWebhookJSON(ctx, s.transport, webhookUrl, body, idempotencyKey); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("%w: timeout", ErrTeamsMessageDelivery)
		}
		return fmt.Errorf("%w: %w", ErrTeamsMessageDelivery, err)
	}
	return nil
}
