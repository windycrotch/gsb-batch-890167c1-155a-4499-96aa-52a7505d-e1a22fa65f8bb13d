package engine

import (
	"math"
	"time"
)

// RetryPolicy describes a bounded exponential backoff. A zero policy means
// "one attempt, no retry".
type RetryPolicy struct {
	// MaxAttempts is the total number of attempts, including the first one.
	// Values <= 0 are treated as 1.
	MaxAttempts int
	// InitialBackoff is the wait before the second attempt.
	InitialBackoff time.Duration
	// MaxBackoff caps the exponential growth.
	MaxBackoff time.Duration
	// Multiplier is applied to the backoff after every failed attempt.
	// Values <= 0 are treated as 2.
	Multiplier float64
	// Jitter, in [0,1], randomises each backoff by up to ±Jitter*backoff to
	// avoid thundering herds. Zero disables jitter (deterministic).
	Jitter float64
}

// DefaultRetryPolicy is a bounded, non-deterministic-jitter-free policy that
// converges quickly: with the defaults a permanently failing sink settles into
// the terminal Failed state after roughly two seconds instead of retrying
// forever.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:    6,
		InitialBackoff: 20 * time.Millisecond,
		MaxBackoff:     500 * time.Millisecond,
		Multiplier:     2,
	}
}

// attempts returns MaxAttempts normalised to at least one.
func (p RetryPolicy) attempts() int {
	if p.MaxAttempts <= 0 {
		return 1
	}
	return p.MaxAttempts
}

// backoff returns the wait before attempt n (n >= 1), clamped to MaxBackoff.
// It is exported to the package for deterministic testing.
func (p RetryPolicy) backoff(n int) time.Duration {
	if n <= 1 {
		return 0
	}
	initial := p.InitialBackoff
	if initial <= 0 {
		return 0
	}
	mult := p.Multiplier
	if mult <= 0 {
		mult = 2
	}

	d := float64(initial) * math.Pow(mult, float64(n-2))
	if p.MaxBackoff > 0 && d > float64(p.MaxBackoff) {
		d = float64(p.MaxBackoff)
	}
	if d < 0 {
		d = 0
	}
	return time.Duration(d)
}
