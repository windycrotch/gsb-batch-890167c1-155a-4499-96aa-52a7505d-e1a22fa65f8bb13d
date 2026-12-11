// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package delivery implements the durable, convergent outbound-delivery pipeline
// for the notification service.
//
// The core invariant is a delivery ledger: every logical outbound delivery is
// identified by the tuple (notification id, channel id, recipient target) and
// has exactly one ledger row. The row runs through an explicit state machine
// (pending -> sending -> succeeded | failed) with compare-and-set lease
// transitions, so retries, process restarts and duplicate rule actions can
// never produce two successful state transitions or both a success and a
// user-facing failure notice for the same delivery.
//
// The package is intentionally independent of Gin, PostgreSQL and the concrete
// channel clients: the Ledger interface has an in-memory and a file-backed
// implementation for repeatable local verification, while
// pkg/repository/deliveryrepository provides the production PostgreSQL adapter.
package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// Status is the state of a delivery ledger row.
type Status string

const (
	// StatusPending: intent was persisted but the delivery has never been claimed.
	StatusPending Status = "pending"
	// StatusWaiting: a send attempt failed; the row is scheduled for a later retry.
	StatusWaiting Status = "waiting"
	// StatusSending: the row is leased by a worker that is currently attempting delivery.
	StatusSending Status = "sending"
	// StatusSucceeded: terminal success. The channel accepted the message.
	StatusSucceeded Status = "succeeded"
	// StatusFailed: terminal exhaustion of all attempts. A user-facing failure
	// notice must be (and is tracked via FailureReported) created for it.
	StatusFailed Status = "failed"
)

// Key is the stable identity of one logical delivery: one notification to one
// channel for one recipient target.
//
// Target is the normalized recipient address for recipient-bearing channels
// (mail) and the empty string for channel-wide webhook destinations
// (Mattermost/Teams), where the channel itself is the recipient.
type Key struct {
	NotificationID string `json:"notificationId"`
	ChannelID      string `json:"channelId"`
	Target         string `json:"target"`
}

// String returns the canonical string form of the identity used in logs and
// persistence unique keys.
func (k Key) String() string {
	return k.NotificationID + "\x00" + k.ChannelID + "\x00" + k.Target
}

// IdempotencyKey returns a stable, transport-safe idempotency key derived
// from the identity. It is identical across all attempts of the same logical
// delivery and across process restarts, which lets supporting channels (and
// the verification fake) deduplicate a message that was accepted but whose
// acknowledgement was lost.
func (k Key) IdempotencyKey() string {
	sum := sha256.Sum256([]byte(k.String()))
	return "notif-delivery-" + hex.EncodeToString(sum[:16])
}

// Intent is one desired delivery derived from evaluating alert rules.
type Intent struct {
	Key          Key
	ChannelType  models.ChannelType
	Notification models.Notification
}

// Delivery is the persisted ledger view of a single logical delivery.
type Delivery struct {
	ID             string              `json:"id"`
	Key            Key                 `json:"key"`
	IdempotencyKey string              `json:"idempotencyKey"`
	ChannelType    models.ChannelType  `json:"channelType"`
	Notification   models.Notification `json:"notification"`

	Status          Status    `json:"status"`
	Attempts        int       `json:"attempts"`
	MaxAttempts     int       `json:"maxAttempts"`
	NextAttemptAt   time.Time `json:"nextAttemptAt"`
	LeaseToken      string    `json:"leaseToken,omitempty"`
	LeaseUntil      time.Time `json:"leaseUntil,omitempty"`
	LastError       string    `json:"lastError,omitempty"`
	FailureReported bool      `json:"failureReported"`
	FailureNoticeID string    `json:"failureNoticeId,omitempty"`

	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// Stats is an observable snapshot of the ledger.
type Stats struct {
	Total              int            `json:"total"`
	ByStatus           map[Status]int `json:"byStatus"`
	UnreportedFailures int            `json:"unreportedFailures"`
	OldestPendingAge   time.Duration  `json:"oldestPendingAge"`
}

// Message is the transport-level payload handed to a Sender for one attempt.
type Message struct {
	IdempotencyKey string
	Key            Key
	ChannelType    models.ChannelType
	Notification   models.Notification
	Channel        models.NotificationChannel
	Recipient      string
}

// Planner evaluates alert rules for a stored notification and returns the
// resulting delivery intents. It is implemented by the rule service adapter in
// the notificationservice package.
type Planner interface {
	Plan(ctx context.Context, notification models.Notification) ([]Intent, error)
}

// ChannelResolver loads the current channel configuration (including secrets
// and webhook URLs) for an action.
type ChannelResolver interface {
	ResolveChannel(ctx context.Context, channelID string, channelType models.ChannelType) (models.NotificationChannel, error)
}

// Sender performs one outbound attempt against a concrete channel.
// Implementations must be safe for concurrent use. The IdempotencyKey on
// Message stays stable across retries and restarts.
type Sender interface {
	Send(ctx context.Context, message Message) error
}

// FailureSink creates the user-facing failure notification for a delivery
// that reached its terminal failure (or for a notification whose rules could
// not be evaluated). Implementations must create the notice through the
// notification store directly and mark it as an internal/system notice so it
// never triggers rule forwarding.
//
// ReportDeliveryFailure returns the id of the created failure notification
// (may be empty for stores that do not expose ids).
type FailureSink interface {
	ReportDeliveryFailure(ctx context.Context, delivery Delivery, lastError string) (noticeID string, err error)
	ReportPlanningFailure(ctx context.Context, notification models.Notification, attempts int, lastError string) error
}
