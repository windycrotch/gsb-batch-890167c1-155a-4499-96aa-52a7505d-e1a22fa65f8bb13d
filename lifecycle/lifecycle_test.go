package lifecycle

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/n0rdy/pippin/types/statuses"
)

func TestLifecycle_FirstFinishWins(t *testing.T) {
	var callbacks atomic.Int32
	l := New(statuses.Running, func(s statuses.Status) {
		callbacks.Add(1)
	})

	if l.IsTerminal() {
		t.Fatal("new lifecycle must not be terminal")
	}
	if got := l.Status(); got != statuses.Running {
		t.Fatalf("initial status = %s, want Running", got)
	}

	if got := l.Finish(statuses.Interrupted); got != statuses.Interrupted {
		t.Fatalf("first Finish returned %s, want Interrupted", got)
	}
	if !l.IsTerminal() {
		t.Fatal("lifecycle must be terminal after Finish")
	}
	if got := l.Status(); got != statuses.Interrupted {
		t.Fatalf("status = %s, want Interrupted", got)
	}

	// Every later terminal attempt is a safe no-op that returns the winner.
	for _, s := range []statuses.Status{statuses.Done, statuses.TimedOut, statuses.Interrupted} {
		if got := l.Finish(s); got != statuses.Interrupted {
			t.Fatalf("subsequent Finish(%s) returned %s, want Interrupted", s, got)
		}
	}
	if callbacks.Load() != 1 {
		t.Fatalf("onTerminal callback ran %d times, want exactly 1", callbacks.Load())
	}

	select {
	case <-l.Done():
	case <-time.After(time.Second):
		t.Fatal("Done channel was not closed")
	}
}

func TestLifecycle_ConcurrentFinish_ExactlyOneWinner(t *testing.T) {
	const goroutines = 64
	const callsPerGoroutine = 100

	l := New(statuses.Running, nil)
	var wg sync.WaitGroup

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < callsPerGoroutine; i++ {
				var s statuses.Status
				switch (id + i) % 3 {
				case 0:
					s = statuses.Done
				case 1:
					s = statuses.Interrupted
				default:
					s = statuses.TimedOut
				}
				_ = l.Finish(s) // must never panic or block
			}
		}(g)
	}
	wg.Wait()

	winner := l.Status()
	if winner != statuses.Done && winner != statuses.Interrupted && winner != statuses.TimedOut {
		t.Fatalf("unexpected winner status %s", winner)
	}
	if l.Finish(winner) != winner {
		t.Fatal("Finish after settlement must keep returning the winner")
	}
}

func TestLifecycle_ConcurrentFinish_CallbackOnce(t *testing.T) {
	var mu sync.Mutex
	var callbackStatuses []statuses.Status
	l := New(statuses.Pending, func(s statuses.Status) {
		mu.Lock()
		callbackStatuses = append(callbackStatuses, s)
		mu.Unlock()
	})

	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.Finish(statuses.Interrupted)
			l.Finish(statuses.TimedOut)
		}()
	}
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(callbackStatuses) != 1 {
		t.Fatalf("callback invoked %d times, want 1: %v", len(callbackStatuses), callbackStatuses)
	}
	if callbackStatuses[0] != statuses.Interrupted {
		t.Fatalf("callback status = %s, want Interrupted", callbackStatuses[0])
	}
}
