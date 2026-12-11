// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationchannelservice

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
)

// IdempotencyKeyHeader is the HTTP header carrying the stable delivery
// idempotency key. Webhook endpoints that support deduplication (or a
// deduplicating proxy in front of them) can use it to suppress duplicate
// physical deliveries when an acknowledgement was lost and the delivery is
// retried. Endpoints that ignore unknown headers are unaffected.
const IdempotencyKeyHeader = "Idempotency-Key"

// postWebhookJSON posts a JSON body to a webhook URL and treats any 2xx status
// as success. When idempotencyKey is non-empty it is sent as the
// Idempotency-Key header so retries of the same logical delivery carry the
// same key across attempts and restarts.
func postWebhookJSON(ctx context.Context, client *http.Client, webhookURL string, body []byte, idempotencyKey string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, webhookURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("can not create webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		req.Header.Set(IdempotencyKeyHeader, idempotencyKey)
	}

	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return fmt.Errorf("webhook request timeout: %w", err)
		}
		return fmt.Errorf("webhook request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("webhook returned http status: %s", resp.Status)
	}
	return nil
}
