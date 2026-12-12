package checks

import (
	"context"
	"net"
	"time"
)

// connCloser is the subset of net.Conn / dns.Conn needed to abort a blocked
// network read when the session is canceled.
type connCloser interface {
	Close() error
}

// watchContextClose closes c as soon as ctx is canceled. A blocked Read on c
// then returns immediately instead of waiting for its deadline. The returned
// cleanup stops the watcher and must be called when the operation finishes.
func watchContextClose(ctx context.Context, c connCloser) func() {
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = c.Close()
		case <-stop:
		}
	}()
	return func() {
		close(stop)
	}
}

// deadlineWithBudget returns the earlier of now+budget and an optional
// deadline carried by ctx, so a single network call can never outlive the
// remaining session budget.
func deadlineWithBudget(ctx context.Context, budget time.Duration) time.Time {
	deadline := time.Now().Add(budget)
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
			deadline = dl
		}
	}
	return deadline
}

// dialContext is a small wrapper around net.Dialer.DialContext that applies a
// per-call timeout budget in addition to the session context.
func dialContext(ctx context.Context, network, address string, budget time.Duration) (net.Conn, error) {
	dialer := net.Dialer{Timeout: budget}
	return dialer.DialContext(ctx, network, address)
}
