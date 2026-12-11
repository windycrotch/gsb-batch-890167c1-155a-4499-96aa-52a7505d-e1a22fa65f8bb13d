// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ErrChannelDown is returned by FakeChannel while it is configured unhealthy.
var ErrChannelDown = errors.New("fake channel is unavailable")

// ErrAmbiguousDelivery simulates a channel that accepted and delivered a
// message but whose acknowledgement was lost (timeout/connection reset). The
// caller must retry with the same idempotency key; a deduplicating channel
// then reports success without a second physical delivery.
var ErrAmbiguousDelivery = errors.New("fake channel: delivery accepted but acknowledgement lost")

// FakeMessage is one physical message accepted by the FakeChannel.
type FakeMessage struct {
	IdempotencyKey string    `json:"idempotencyKey"`
	Key            Key       `json:"key"`
	ChannelType    string    `json:"channelType"`
	Recipient      string    `json:"recipient"`
	Subject        string    `json:"subject"`
	Body           string    `json:"body"`
	DeliveredAt    time.Time `json:"deliveredAt"`
}

// FakeChannel is a scriptable, concurrency-safe channel transport for local
// verification. It models two essential real-world properties:
//
//   - an availability gate that can fail all attempts (channel outage) and be
//     recovered later;
//   - idempotent deduplication by IdempotencyKey: once a key has been
//     physically delivered, later attempts with the same key succeed without
//     appending another message.
//
// It can additionally inject an ambiguous acknowledgement failure for a key
// exactly once, proving that the ledger's stable key plus channel dedup
// converges to exactly one physical delivery.
type FakeChannel struct {
	mu sync.Mutex

	healthy   bool
	delay     time.Duration
	ambiguous map[string]bool // keys for which the ambiguous fault is armed
	faulted   map[string]bool // keys that already injected the ambiguous fault

	// physical deliveries keyed by idempotency key (dedup table)
	delivered map[string]FakeMessage
	// every Send call, including failed attempts, in call order
	attempts []FakeAttempt
}

// FakeAttempt records one transport call.
type FakeAttempt struct {
	At             time.Time `json:"at"`
	IdempotencyKey string    `json:"idempotencyKey"`
	Recipient      string    `json:"recipient"`
	Result         string    `json:"result"` // "ok", "down", "ambiguous", "error"
}

// NewFakeChannel creates a channel that starts unhealthy (outage) with no
// artificial delay.
func NewFakeChannel() *FakeChannel {
	return &FakeChannel{
		healthy:   false,
		ambiguous: make(map[string]bool),
		faulted:   make(map[string]bool),
		delivered: make(map[string]FakeMessage),
	}
}

// SetHealthy flips the availability gate.
func (c *FakeChannel) SetHealthy(healthy bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.healthy = healthy
}

// Healthy reports the current gate state.
func (c *FakeChannel) Healthy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.healthy
}

// SetSendDelay configures an artificial per-call latency (for latency tests).
func (c *FakeChannel) SetSendDelay(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.delay = d
}

// ArmAmbiguousFailure makes the next physical delivery of idempotencyKey
// succeed at the channel but return ErrAmbiguousDelivery to the caller.
func (c *FakeChannel) ArmAmbiguousFailure(idempotencyKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ambiguous[idempotencyKey] = true
}

// Send implements Sender.
func (c *FakeChannel) Send(ctx context.Context, msg Message) error {
	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			c.recordAttempt(msg, "error")
			return ctx.Err()
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.healthy {
		c.attempts = append(c.attempts, FakeAttempt{At: time.Now().UTC(), IdempotencyKey: msg.IdempotencyKey, Recipient: msg.Recipient, Result: "down"})
		return fmt.Errorf("%w: %s", ErrChannelDown, msg.Key.ChannelID)
	}

	// Channel-side idempotency: a key already physically delivered is a
	// successful no-op (this is what a dedup-capable webhook/mail gateway
	// would provide with the stable key).
	if _, ok := c.delivered[msg.IdempotencyKey]; ok {
		c.attempts = append(c.attempts, FakeAttempt{At: time.Now().UTC(), IdempotencyKey: msg.IdempotencyKey, Recipient: msg.Recipient, Result: "ok-dedup"})
		return nil
	}

	subject := msg.Notification.Title
	body := msg.Notification.Detail
	physical := FakeMessage{
		IdempotencyKey: msg.IdempotencyKey,
		Key:            msg.Key,
		ChannelType:    string(msg.ChannelType),
		Recipient:      msg.Recipient,
		Subject:        subject,
		Body:           body,
		DeliveredAt:    time.Now().UTC(),
	}
	c.delivered[msg.IdempotencyKey] = physical

	if c.ambiguous[msg.IdempotencyKey] && !c.faulted[msg.IdempotencyKey] {
		c.faulted[msg.IdempotencyKey] = true
		c.attempts = append(c.attempts, FakeAttempt{At: time.Now().UTC(), IdempotencyKey: msg.IdempotencyKey, Recipient: msg.Recipient, Result: "ambiguous"})
		return ErrAmbiguousDelivery
	}

	c.attempts = append(c.attempts, FakeAttempt{At: time.Now().UTC(), IdempotencyKey: msg.IdempotencyKey, Recipient: msg.Recipient, Result: "ok"})
	return nil
}

func (c *FakeChannel) recordAttempt(msg Message, result string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempts = append(c.attempts, FakeAttempt{At: time.Now().UTC(), IdempotencyKey: msg.IdempotencyKey, Recipient: msg.Recipient, Result: result})
}

// DeliveredMessages returns all physical deliveries in acceptance order.
func (c *FakeChannel) DeliveredMessages() []FakeMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]FakeMessage, 0, len(c.delivered))
	for _, m := range c.delivered {
		out = append(out, m)
	}
	// map iteration is random; sort by delivery time then key for stable reports
	sortFakeMessages(out)
	return out
}

// DeliveryCount returns the number of physical deliveries for a key (the
// deduplicated channel-side count; must be exactly 1 for convergence).
func (c *FakeChannel) DeliveryCount(idempotencyKey string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.delivered[idempotencyKey]; ok {
		return 1
	}
	return 0
}

// SendAttemptCount returns how many Send calls were made for a key, including
// failed and deduplicated retries.
func (c *FakeChannel) SendAttemptCount(idempotencyKey string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, a := range c.attempts {
		if a.IdempotencyKey == idempotencyKey {
			n++
		}
	}
	return n
}

// TotalPhysicalDeliveries returns the number of distinct delivered keys.
func (c *FakeChannel) TotalPhysicalDeliveries() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.delivered)
}

// Attempts returns a copy of the raw attempt log.
func (c *FakeChannel) Attempts() []FakeAttempt {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]FakeAttempt, len(c.attempts))
	copy(out, c.attempts)
	return out
}

func sortFakeMessages(in []FakeMessage) {
	sort.Slice(in, func(i, j int) bool {
		if in[i].DeliveredAt.Equal(in[j].DeliveredAt) {
			return in[i].IdempotencyKey < in[j].IdempotencyKey
		}
		return in[i].DeliveredAt.Before(in[j].DeliveredAt)
	})
}
