package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestExitCodeForErrorDistinguishesFates(t *testing.T) {
	plain := errors.New("scanner exploded")
	canceled := fmt.Errorf("wrap: %w", context.Canceled)
	timedOut := fmt.Errorf("wrap: %w", context.DeadlineExceeded)
	both := fmt.Errorf("%w and %w", context.Canceled, context.DeadlineExceeded)
	for _, test := range []struct {
		name string
		err  error
		want int
	}{
		{"nil is success", nil, 0},
		{"ordinary failure", plain, exitCodeFailure},
		{"cancellation", canceled, exitCodeCanceled},
		{"deadline", timedOut, exitCodeTimedOut},
		{"deadline wins over cancellation", both, exitCodeTimedOut},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := exitCodeForError(test.err); got != test.want {
				t.Fatalf("exitCodeForError(%v) = %d, want %d", test.err, got, test.want)
			}
		})
	}
	if exitCodeCanceled == exitCodeFailure || exitCodeTimedOut == exitCodeFailure || exitCodeCanceled == exitCodeTimedOut {
		t.Fatal("cancellation and timeout exit codes must be distinct from each other and from failure")
	}
}
