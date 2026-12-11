// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationchannelservice

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// roundTripFunc adapts a function to http.RoundTripper.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestMattermostSendMessageWithIdempotency_SetsHeader(t *testing.T) {
	t.Parallel()

	var gotHeader string
	var gotBody string
	svc := &MattermostService{
		transport: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				gotHeader = r.Header.Get(IdempotencyKeyHeader)
				body := make([]byte, r.ContentLength)
				_, _ = r.Body.Read(body)
				gotBody = string(body)
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       http.NoBody,
					Header:     make(http.Header),
				}, nil
			}),
		},
	}

	err := svc.SendMessageWithIdempotency(context.Background(),
		"https://mattermost.example.com/hook", "**hi**", "notif-delivery-abc")
	require.NoError(t, err)
	assert.Equal(t, "notif-delivery-abc", gotHeader)
	assert.Contains(t, gotBody, "**hi**")

	// Legacy entry point must not send the header.
	var legacyHeader string
	svc.transport = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			legacyHeader = r.Header.Get(IdempotencyKeyHeader)
			return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody, Header: make(http.Header)}, nil
		}),
	}
	require.NoError(t, svc.SendMessage("https://mattermost.example.com/hook", "msg"))
	assert.Empty(t, legacyHeader)
}

func TestTeamsSendMessageWithIdempotency_SetsHeader(t *testing.T) {
	t.Parallel()

	var gotHeader string
	svc := &TeamsService{
		transport: &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				gotHeader = r.Header.Get(IdempotencyKeyHeader)
				return &http.Response{
					StatusCode: http.StatusAccepted,
					Body:       http.NoBody,
					Header:     make(http.Header),
				}, nil
			}),
		},
	}

	// Use the classic webhook URL form so the payload path is the simple text one.
	err := svc.SendMessageWithIdempotency(context.Background(),
		"https://outlook.office.com/webhook/xxx/bbb@ccc/xxxx/yyyy", "**teams hi**", "notif-delivery-xyz")
	require.NoError(t, err)
	assert.Equal(t, "notif-delivery-xyz", gotHeader)
}

func TestPostWebhookJSON_ErrorStatus(t *testing.T) {
	t.Parallel()

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable", Body: http.NoBody, Header: make(http.Header)}, nil
		}),
	}
	err := postWebhookJSON(context.Background(), client, "https://example.com/hook", []byte("{}"), "key")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "503")
}
