/*
Copyright (c) 2022 RaptorML authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package engine

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

func newTestExecutor() *backfillExecutor {
	return newBackfillExecutor(loggerAdapter{l: logr.Discard()})
}

// TestBackfillExecutorCoalescesAndDrains proves that repeated submissions for one key
// collapse to a single task, and that Shutdown returns within the drain budget.
func TestBackfillExecutorCoalescesAndDrains(t *testing.T) {
	ex := newTestExecutor()
	var done int32

	// Many submissions against the SAME key: only one may ever be in flight.
	for i := 0; i < 50; i++ {
		ex.Submit("hotkey", context.Background(), func(_ context.Context) error {
			time.Sleep(10 * time.Millisecond)
			atomic.AddInt32(&done, 1)
			return nil
		})
	}

	start := time.Now()
	ex.Shutdown(2 * time.Second)
	elapsed := time.Since(start)

	if got := atomic.LoadInt32(&done); got != 1 {
		t.Fatalf("expected exactly 1 coalesced task to run, got %d", got)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Shutdown took %v, exceeded drain budget", elapsed)
	}

	// After shutdown, submissions must be no-ops.
	before := atomic.LoadInt32(&done)
	ex.Submit("hotkey", context.Background(), func(_ context.Context) error {
		atomic.AddInt32(&done, 1)
		return nil
	})
	time.Sleep(50 * time.Millisecond)
	if atomic.LoadInt32(&done) != before {
		t.Fatal("a task ran after Shutdown")
	}
}

// TestBackfillExecutorHonoursCancellation ensures a request whose context is cancelled
// before the task is picked up never performs its write.
func TestBackfillExecutorHonoursCancellation(t *testing.T) {
	ex := newTestExecutor()
	t.Cleanup(func() { ex.Shutdown(time.Second) })

	// Occupy every worker with a unique long-running key so the victim task waits in the queue.
	block := make(chan struct{})
	for i := 0; i < maxBackfillWorkers; i++ {
		key := fmt.Sprintf("blocker-%d", i)
		ex.Submit(key, context.Background(), func(_ context.Context) error {
			<-block
			return nil
		})
	}

	var wrote int32
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled before the task can be picked up
	ex.Submit("victim", ctx, func(_ context.Context) error {
		atomic.StoreInt32(&wrote, 1)
		return nil
	})

	time.Sleep(100 * time.Millisecond)
	close(block)

	// Give the queue time to drain and confirm the victim never wrote.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && atomic.LoadInt32(&wrote) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&wrote) != 0 {
		t.Fatal("cancelled task performed a write")
	}
}
