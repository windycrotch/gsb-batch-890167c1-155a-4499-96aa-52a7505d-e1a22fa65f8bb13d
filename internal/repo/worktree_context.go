package repo

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
)

// context returns the context bounding both prune phases. An explicitly configured
// context is used as-is; otherwise one cancelled by SIGINT (Ctrl+C) or SIGTERM is
// installed, so either phase can be interrupted while the progress file keeps the run
// resumable. The returned stop function releases the signal subscription.
func (c WorktreePruneConfig) context() (context.Context, context.CancelFunc) {
	if c.Context != nil {
		return c.Context, func() {}
	}
	return newPruneContext()
}

// newPruneContext returns a context cancelled by SIGINT (Ctrl+C) or SIGTERM. It backs
// commands that do not carry a [WorktreePruneConfig], such as the read-only worktree
// list.
func newPruneContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// errorsIsContext reports whether err is a context cancellation or deadline error.
func errorsIsContext(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// osRemoveIgnoringMissing removes path, treating an absent file as success.
func osRemoveIgnoringMissing(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
