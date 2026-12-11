// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery

import (
	"math/rand/v2"
	"time"
)

// Config tunes the delivery engine. The zero value is not usable; use
// DefaultConfig and override fields for fast local verification.
type Config struct {
	// PollInterval is how often each dispatcher worker looks for due rows.
	PollInterval time.Duration
	// ClaimBatch is the maximum number of rows a dispatcher claims per round.
	ClaimBatch int
	// SendWorkers is the number of concurrent dispatcher loops.
	SendWorkers int
	// PlannerWorkers is the number of concurrent rule-evaluation workers.
	PlannerWorkers int
	// PlanQueueSize is the capacity of the in-process planning wake queue.
	PlanQueueSize int

	// MaxAttempts is the total number of send attempts per delivery before it
	// is declared terminally failed and a failure notice is created.
	MaxAttempts int
	// BaseDelay is the base of the exponential backoff after a failed attempt.
	BaseDelay time.Duration
	// MaxDelay caps the exponential backoff.
	MaxDelay time.Duration
	// Multiplier is the exponential factor between attempts.
	Multiplier float64
	// JitterFraction is the relative +/- jitter applied to each backoff delay
	// (0.1 means +/-10%).
	JitterFraction float64

	// SendTimeout bounds the context handed to context-aware senders. Legacy
	// senders that ignore the context still have their own HTTP client timeout.
	SendTimeout time.Duration
	// LeaseTTL is how long a claimed row stays owned before the lease is
	// considered stale and the row is reclaimable after a crash/stall.
	LeaseTTL time.Duration

	// ReportInterval is how often the failure-notice reconciler runs.
	ReportInterval time.Duration

	// PlanningMaxAttempts and PlanningBaseDelay govern retries of rule
	// evaluation / intent persistence for one newly stored notification.
	PlanningMaxAttempts int
	PlanningBaseDelay   time.Duration
	PlanningMaxDelay    time.Duration
}

// DefaultConfig returns the production-safe tuning. Retry timing preserves the
// historical forwarding backoff (1 minute base, doubling, +/-10% jitter)
// while adding a cap and a fast poll loop for prompt convergence.
func DefaultConfig() Config {
	return Config{
		PollInterval:        200 * time.Millisecond,
		ClaimBatch:          8,
		SendWorkers:         8,
		PlannerWorkers:      2,
		PlanQueueSize:       4096,
		MaxAttempts:         11,
		BaseDelay:           time.Minute,
		MaxDelay:            10 * time.Minute,
		Multiplier:          2,
		JitterFraction:      0.1,
		SendTimeout:         15 * time.Second,
		LeaseTTL:            90 * time.Second,
		ReportInterval:      2 * time.Second,
		PlanningMaxAttempts: 11,
		PlanningBaseDelay:   10 * time.Second,
		PlanningMaxDelay:    time.Minute,
	}
}

// WithFastTiming returns a copy tuned for repeatable local verification:
// millisecond polling/backoff so the fail->recover and restart scenarios
// converge in seconds instead of minutes. Attempt counts stay high enough
// that a channel outage of a few seconds never reaches terminal failure.
func (c Config) WithFastTiming() Config {
	c.PollInterval = 5 * time.Millisecond
	c.ClaimBatch = 16
	c.SendWorkers = 4
	c.PlannerWorkers = 2
	c.PlanQueueSize = 1024
	c.MaxAttempts = 100
	c.BaseDelay = 5 * time.Millisecond
	c.MaxDelay = 100 * time.Millisecond
	c.Multiplier = 2
	c.JitterFraction = 0
	c.SendTimeout = 2 * time.Second
	c.LeaseTTL = 2 * time.Second
	c.ReportInterval = 10 * time.Millisecond
	c.PlanningMaxAttempts = 5
	c.PlanningBaseDelay = time.Millisecond
	c.PlanningMaxDelay = 20 * time.Millisecond
	return c
}

// BackoffDelay calculates the delay before retryCount-indexed retry
// (retryCount is 0 for the first retry after the initial attempt). The formula
// mirrors the service's historical exponential backoff with symmetric jitter
// and is capped at maxDelay.
func BackoffDelay(baseDelay time.Duration, retryCount int, multiplier float64, maxDelay time.Duration, jitterFraction float64) time.Duration {
	if retryCount < 0 {
		retryCount = 0
	}
	if multiplier <= 1 {
		multiplier = 2
	}
	shift := uint(min(retryCount, 60))
	delay := baseDelay * time.Duration(powFloat(multiplier, shift))
	if maxDelay > 0 && delay > maxDelay {
		delay = maxDelay
	}
	if jitterFraction > 0 {
		// jitter in [-jitterFraction, +jitterFraction) of delay
		jitter := time.Duration(float64(delay) * jitterFraction * (2*rand.Float64() - 1))
		delay += jitter
		if delay < 0 {
			delay = 0
		}
	}
	return delay
}

func powFloat(base float64, exp uint) float64 {
	result := 1.0
	for range exp {
		result *= base
	}
	return result
}
