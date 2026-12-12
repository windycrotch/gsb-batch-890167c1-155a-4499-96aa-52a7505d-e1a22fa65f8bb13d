package timeutil

import (
	"context"
	"math/rand/v2"
	"time"
)

// ConflictWait returns a random wait before retrying a write that conflicted, so writers don't retry in lockstep.
// The wait is bounded by the send-chain budget: never more than 50ms.
func ConflictWait() time.Duration {
	return time.Duration(10+rand.IntN(41)) * time.Millisecond //nolint:gosec // jitter, not security
}

// Sleep waits for d, returning false if ctx is done first
func Sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
