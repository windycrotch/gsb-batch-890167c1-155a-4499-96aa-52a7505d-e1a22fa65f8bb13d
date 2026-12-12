package client

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// RetryConfig controls how transient API failures (rate limits, 5xx) are
// retried before giving up.
type RetryConfig struct {
	// InitialInterval is the first backoff wait between attempts.
	InitialInterval time.Duration
	// MaxInterval caps the backoff wait between attempts.
	MaxInterval time.Duration
	// Multiplier grows the wait after every failed attempt.
	Multiplier float64
	// MaxElapsedTime is the total budget for one logical call, including all
	// retries and waits. Once exceeded, the last error is returned instead of
	// waiting forever.
	MaxElapsedTime time.Duration
}

// DefaultRetryConfig returns a retry policy that recovers from bursts of
// rate limiting within a bounded budget instead of failing immediately or
// waiting indefinitely.
func DefaultRetryConfig() RetryConfig {
	return RetryConfig{
		InitialInterval: 500 * time.Millisecond,
		MaxInterval:     5 * time.Second,
		Multiplier:      2.0,
		MaxElapsedTime:  30 * time.Second,
	}
}

// withDefaults fills zero-valued fields with the defaults so a zero
// RetryConfig is usable.
func (c RetryConfig) withDefaults() RetryConfig {
	d := DefaultRetryConfig()
	if c.InitialInterval <= 0 {
		c.InitialInterval = d.InitialInterval
	}
	if c.MaxInterval <= 0 {
		c.MaxInterval = d.MaxInterval
	}
	if c.Multiplier <= 0 {
		c.Multiplier = d.Multiplier
	}
	if c.MaxElapsedTime <= 0 {
		c.MaxElapsedTime = d.MaxElapsedTime
	}
	return c
}

var statusCodeRe = regexp.MustCompile(`status code: (\d{3})`)

// StatusCode extracts the HTTP status code from errors returned by the
// coinpaprika client ("status code: 429, body: ..."). It returns 0 if the
// error does not carry a status code.
func StatusCode(err error) int {
	if err == nil {
		return 0
	}
	m := statusCodeRe.FindStringSubmatch(err.Error())
	if m == nil {
		return 0
	}
	var code int
	if _, err := fmt.Sscanf(m[1], "%d", &code); err != nil {
		return 0
	}
	return code
}

// IsRateLimitError reports whether err is an HTTP 429 (rate limited) failure.
func IsRateLimitError(err error) bool {
	return StatusCode(err) == 429
}

// IsRetryableError reports whether err is a transient API failure worth
// retrying: rate limiting (429) or server-side errors (5xx).
func IsRetryableError(err error) bool {
	code := StatusCode(err)
	return code == 429 || code >= 500
}

// DoWithRetry runs fn, retrying retryable failures with exponential backoff
// until fn succeeds, the error is not retryable, the elapsed budget is
// exhausted, or ctx is cancelled. Cancellation is honoured while waiting, so
// a cancelled sync stops promptly instead of sleeping through the backoff.
func DoWithRetry(ctx context.Context, cfg RetryConfig, fn func() error) error {
	cfg = cfg.withDefaults()
	start := time.Now()
	wait := cfg.InitialInterval
	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn()
		if err == nil {
			return nil
		}
		if !IsRetryableError(err) {
			return err
		}
		attempt++
		elapsed := time.Since(start)
		if elapsed+wait > cfg.MaxElapsedTime {
			return fmt.Errorf("retry budget of %s exhausted after %d attempt(s): %w", cfg.MaxElapsedTime, attempt, err)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		wait = time.Duration(float64(wait) * cfg.Multiplier)
		if wait > cfg.MaxInterval {
			wait = cfg.MaxInterval
		}
	}
}

// IsStatusError reports whether err carries the given HTTP status code.
// Kept for tests and the local simulator.
func IsStatusError(err error, code int) bool {
	return StatusCode(err) == code
}

// NewStatusError builds an error shaped like the ones returned by the
// coinpaprika client for non-200 responses. Used by the local API simulator.
func NewStatusError(code int, body string) error {
	return fmt.Errorf("status code: %d, body: %s", code, strings.TrimSpace(body))
}
