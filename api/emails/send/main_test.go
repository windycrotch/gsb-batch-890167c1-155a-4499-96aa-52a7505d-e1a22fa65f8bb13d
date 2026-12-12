package main

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/harryzcy/mailbox/internal/platform"
	"github.com/harryzcy/mailbox/internal/sendtx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func boolPtr(v bool) *bool { return &v }

func TestSendErrorResponse(t *testing.T) {
	tests := []struct {
		name          string
		err           error
		wantStatus    int
		wantCode      string
		wantRetryable *bool
		wantMessageID string
	}{
		{
			name:       "throttled maps to 429",
			err:        platform.ErrTooManyRequests,
			wantStatus: 429,
		},
		{
			name:          "missing draft maps to 404 business code",
			err:           &sendtx.Error{Code: sendtx.CodeDraftNotFound, Message: "draft does not exist"},
			wantStatus:    404,
			wantCode:      "DRAFT_NOT_FOUND",
			wantRetryable: boolPtr(false),
		},
		{
			name:          "concurrent claim loser maps to 409 retryable",
			err:           &sendtx.Error{Code: sendtx.CodeSendInProgress, Retryable: true},
			wantStatus:    409,
			wantCode:      "DRAFT_SEND_IN_PROGRESS",
			wantRetryable: boolPtr(true),
		},
		{
			name: "sent but not persisted maps to 409 and is not retryable",
			err: &sendtx.Error{
				Code:          sendtx.CodeSentButNotPersisted,
				Message:       "accepted but commit failed",
				Retryable:     false,
				SentMessageID: "ses-after-send",
			},
			wantStatus:    409,
			wantCode:      "SENT_BUT_NOT_PERSISTED",
			wantRetryable: boolPtr(false),
			wantMessageID: "ses-after-send",
		},
		{
			name: "sent-but-not-persisted wrapping throttling still classifies as non-retryable",
			err: &sendtx.Error{
				Code:          sendtx.CodeSentButNotPersisted,
				Message:       "accepted but commit throttled",
				Retryable:     false,
				SentMessageID: "ses-throttled-commit",
				Cause:         platform.ErrTooManyRequests,
			},
			wantStatus:    409,
			wantCode:      "SENT_BUT_NOT_PERSISTED",
			wantRetryable: boolPtr(false),
			wantMessageID: "ses-throttled-commit",
		},
		{
			name:       "unexpected error maps to 500",
			err:        errors.New("boom"),
			wantStatus: 500,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := sendErrorResponse(tt.err)
			assert.Equal(t, tt.wantStatus, resp.StatusCode)

			var body map[string]any
			require.NoError(t, json.Unmarshal([]byte(resp.Body), &body))

			if tt.wantCode != "" {
				assert.Equal(t, tt.wantCode, body["code"])
			}
			if tt.wantRetryable != nil {
				assert.Equal(t, *tt.wantRetryable, body["retryable"])
			}
			if tt.wantMessageID != "" {
				assert.Equal(t, tt.wantMessageID, body["messageID"])
			}
		})
	}
}
