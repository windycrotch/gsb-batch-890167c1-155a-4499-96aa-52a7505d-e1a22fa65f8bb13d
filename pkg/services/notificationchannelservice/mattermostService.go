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
)

type MattermostService struct {
	transport *http.Client
}

func NewMattermostService(transport *http.Client) *MattermostService {
	return &MattermostService{transport: transport}
}

// SendMessage sends a message to the given Mattermost webhook URL.
// The message has to be in Markdown format. For details see:
// https://docs.mattermost.com/end-user-guide/collaborate/format-messages.html#use-markdown
func (m *MattermostService) SendMessage(webhookUrl string, message string) error {
	return m.SendMessageWithIdempotency(context.Background(), webhookUrl, message, "")
}

// SendMessageWithIdempotency sends a message and attaches the stable
// idempotency key of the logical delivery. The key is identical across
// retries and restarts of the same notification/channel/recipient delivery.
func (m *MattermostService) SendMessageWithIdempotency(
	ctx context.Context,
	webhookUrl string,
	message string,
	idempotencyKey string,
) error {
	body, err := json.Marshal(map[string]string{
		"text": message,
	})
	if err != nil {
		return fmt.Errorf("can not marshal mattermost message: %w", err)
	}

	if err := postWebhookJSON(ctx, m.transport, webhookUrl, body, idempotencyKey); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("%w: timeout", ErrMattermostMassageDelivery)
		}
		return fmt.Errorf("%w: %w", ErrMattermostMassageDelivery, err)
	}
	return nil
}
