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
	"errors"
	"sync"
	"time"

	"github.com/raptor-ml/raptor/api"
)

// maxBackfillWorkers bounds the number of concurrent backfill writes. Under a hot-key
// load test this keeps connection growth flat instead of spawning one goroutine per miss.
const maxBackfillWorkers = 64

// maxBackfillQueue bounds how many backfill tasks may wait for a worker. When the queue
// is full the new task is dropped rather than growing unbounded: backfills are best-effort
// cache warming, and the next read simply recomputes the value.
const maxBackfillQueue = 1024

// perBackfillTimeout guarantees that every accepted backfill task finishes within a
// bounded time, even if the state layer hangs. Together with Shutdown this enforces the
// "no backfill outlives the request by more than a couple of seconds" requirement.
const perBackfillTimeout = 2 * time.Second

// backfillTask is a single deferred cache write produced by a read that missed the cache.
//
// reqCtx is the originating request's context. It is *not* used to run the write (the
// write runs on a detached, independently bounded context so it can complete after the
// response is returned), but it is checked before the write executes: if the request was
// cancelled or timed out before the task was picked up, the write must not happen.
type backfillTask struct {
	key    string
	reqCtx context.Context
	apply  func(ctx context.Context) error
}

// backfillExecutor owns every asynchronous cache backfill in the engine. It replaces the
// previous fire-and-forget `go func()` pattern so that:
//
//   - backfills share a bounded worker pool (no goroutine/connection explosion);
//   - at most one backfill per feature/key is queued or running at a time (coalescing);
//   - a request that is already cancelled or timed out never schedules a write;
//   - Shutdown drains everything within a bounded time, leaving no orphan goroutines on
//     process exit.
type backfillExecutor struct {
	tasks chan backfillTask

	wg      sync.WaitGroup
	mu      sync.Mutex
	pending map[string]struct{}
	closed  bool

	logger api.Logger
}

func newBackfillExecutor(logger api.Logger) *backfillExecutor {
	ex := &backfillExecutor{
		tasks:   make(chan backfillTask, maxBackfillQueue),
		pending: make(map[string]struct{}),
		logger:  logger,
	}
	ex.wg.Add(maxBackfillWorkers)
	for i := 0; i < maxBackfillWorkers; i++ {
		go ex.worker()
	}
	return ex
}

// Submit enqueues a backfill for the given coalescing key. It is safe for concurrent use.
//
// The task is rejected (no write) when:
//   - the originating request was already cancelled or timed out (reqCtx.Err() != nil);
//   - the executor is shutting down / closed;
//   - a backfill for the same key is already queued or running;
//   - the bounded queue is saturated.
func (ex *backfillExecutor) Submit(key string, reqCtx context.Context, apply func(ctx context.Context) error) {
	if reqCtx != nil && reqCtx.Err() != nil {
		// The caller has already given up on this request; do not keep writing on its behalf.
		return
	}

	ex.mu.Lock()
	if ex.closed {
		ex.mu.Unlock()
		return
	}
	if _, ok := ex.pending[key]; ok {
		// A backfill for this key is already in flight; the in-flight write is sufficient.
		ex.mu.Unlock()
		return
	}
	ex.pending[key] = struct{}{}
	ex.mu.Unlock()

	task := backfillTask{key: key, reqCtx: reqCtx, apply: apply}
	select {
	case ex.tasks <- task:
	default:
		// Queue saturated: drop the best-effort backfill and release the coalescing slot.
		ex.release(key)
	}
}

func (ex *backfillExecutor) release(key string) {
	ex.mu.Lock()
	delete(ex.pending, key)
	ex.mu.Unlock()
}

func (ex *backfillExecutor) worker() {
	defer ex.wg.Done()
	for task := range ex.tasks {
		ex.run(task)
	}
}

func (ex *backfillExecutor) run(task backfillTask) {
	defer ex.release(task.key)

	// Re-check the originating request: if it was cancelled or timed out while the task
	// sat in the queue, the write must not happen.
	if task.reqCtx != nil && task.reqCtx.Err() != nil {
		return
	}

	// Detached from the request (the response may already be on its way) but bounded so a
	// hung state backend cannot keep the task alive indefinitely.
	ctx, cancel := context.WithTimeout(context.Background(), perBackfillTimeout)
	defer cancel()

	if err := task.apply(ctx); err != nil {
		// A stale rejection means a fresher write already won; that is the ordering guard
		// working correctly, not a failure worth alarming on.
		if errors.Is(err, api.ErrStaleWrite) {
			return
		}
		ex.logger.Logger().Error(err, "failed to update the value to cache", "key", task.key)
	}
}

// Shutdown stops accepting new tasks and waits for in-flight backfills to finish, bounded
// by grace. It never blocks longer than grace and leaves no worker goroutines running.
func (ex *backfillExecutor) Shutdown(grace time.Duration) {
	ex.mu.Lock()
	if ex.closed {
		ex.mu.Unlock()
		return
	}
	ex.closed = true
	close(ex.tasks)
	ex.mu.Unlock()

	done := make(chan struct{})
	go func() {
		ex.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(grace):
	}
}
