package engine

import (
	"testing"
	"time"

	"github.com/vnvo/prensio/pipeline/cdc_event"
)

func TestRetryBackoffIsBoundedAndMonotonic(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 6, InitialBackoff: 20 * time.Millisecond, MaxBackoff: 100 * time.Millisecond, Multiplier: 2}

	prev := time.Duration(0)
	for n := 2; n <= 10; n++ {
		d := p.backoff(n)
		if d > p.MaxBackoff {
			t.Fatalf("backoff(%d)=%v exceeds MaxBackoff %v", n, d, p.MaxBackoff)
		}
		if d < prev {
			t.Fatalf("backoff(%d)=%v is smaller than previous %v", n, d, prev)
		}
		prev = d
	}
	if p.backoff(1) != 0 {
		t.Fatalf("first retry wait must be zero, got %v", p.backoff(1))
	}
}

func TestRetryPolicyDefaultsToOneAttempt(t *testing.T) {
	if got := (RetryPolicy{}).attempts(); got != 1 {
		t.Fatalf("attempts()=%d, want 1", got)
	}
	if got := (RetryPolicy{MaxAttempts: 3}).attempts(); got != 3 {
		t.Fatalf("attempts()=%d, want 3", got)
	}
}

func TestWithDefaultsFitsAttemptInsideGrace(t *testing.T) {
	o := withDefaults(Options{
		AttemptTimeout: 10 * time.Second,
		ShutdownGrace:  time.Second,
	})
	if o.AttemptTimeout > o.ShutdownGrace {
		t.Fatalf("attempt timeout %v must not exceed shutdown grace %v", o.AttemptTimeout, o.ShutdownGrace)
	}
	if o.Retry.MaxAttempts == 0 {
		t.Fatal("defaults must provide a retry budget")
	}
}

// Compile-time check that the Transformer contract is what the engine expects.
var _ Transformer = (*transformStub)(nil)

type transformStub struct{}

func (*transformStub) Apply(_ *cdc_event.CDCEvent) (int, error) { return 0, nil }
