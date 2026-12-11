package types

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// TestFuture_ConcurrentCompleteAndGet exercises the future under concurrent
// completion and waiting; it is meant to be run with -race as well.
func TestFuture_ConcurrentCompleteAndGet(t *testing.T) {
	for iter := 0; iter < 100; iter++ {
		f := NewFuture[int]()

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				v, err := f.Get()
				if err != nil {
					t.Errorf("unexpected error: %v", err)
					return
				}
				if v == nil || *v != 42 {
					t.Errorf("unexpected value: %v", v)
				}
			}()
		}

		// Give the waiters time to block on the completion channel.
		time.Sleep(time.Millisecond)
		f.Complete(42)
		// Repeated completion must be a safe no-op.
		f.Complete(43)
		f.Fail(errors.New("should not win"))

		wg.Wait()

		if !f.IsDone() {
			t.Fatal("future must be done")
		}
		v, err := f.GetWithTimeout(time.Second)
		if err != nil || v == nil || *v != 42 {
			t.Fatalf("final snapshot = (%v, %v), want (42, nil)", v, err)
		}
	}
}

func TestFuture_ConcurrentFailAndGet(t *testing.T) {
	f := NewFuture[string]()
	wantErr := errors.New("pipeline interrupted")

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := f.Get()
			if err != wantErr {
				t.Errorf("err = %v, want %v", err, wantErr)
			}
			if v != nil {
				t.Errorf("expected nil value, got %q", *v)
			}
		}()
	}

	time.Sleep(time.Millisecond)
	f.Fail(wantErr)
	f.Complete("late success")
	wg.Wait()

	v, err := f.GetWithTimeout(time.Second)
	if err != wantErr || v != nil {
		t.Fatalf("snapshot = (value=%v, err=%v), want (nil, %v)", v, err, wantErr)
	}
}

// TestFuture_GetWithTimeout_DoesNotCompleteFuture verifies that a caller-side
// wait timeout does not terminate the future; a later completion is observed.
func TestFuture_GetWithTimeout_TimeoutThenComplete(t *testing.T) {
	f := NewFuture[int]()

	if v, err := f.GetWithTimeout(5 * time.Millisecond); err == nil || v != nil {
		t.Fatalf("expected timeout error, got v=%v err=%v", v, err)
	}
	if f.IsDone() {
		t.Fatal("future must still be incomplete after a wait timeout")
	}

	f.Complete(7)
	v, err := f.GetWithTimeout(time.Second)
	if err != nil || v == nil || *v != 7 {
		t.Fatalf("after completion got v=%v err=%v", v, err)
	}
}
