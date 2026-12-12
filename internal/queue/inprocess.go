package queue

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/dionysia-dev/dionysia/internal/service"
)

// MemoryQueue is a real in-process task queue: EnqueuePackage delivers jobs
// over a buffered channel and a pool of worker goroutines invokes the same
// PackageRunner.Process lifecycle used by the asynq worker. It exists so the
// acceptance sample and tests exercise trigger -> dedup -> queue -> execute ->
// cleanup through the genuine call chain with no external Redis/Postgres.
//
// Delivery is at-least-once within one process (each enqueued payload is
// consumed exactly once by a worker); there is deliberately no retry loop,
// matching the production MaxRetry(0)/SkipRetry policy.
type MemoryQueue struct {
	jobs      chan service.StreamPayload
	enqueued  atomic.Int64
	processed atomic.Int64
}

// NewMemoryQueue creates a MemoryQueue with the given channel buffer size.
func NewMemoryQueue(bufferSize int) *MemoryQueue {
	if bufferSize <= 0 {
		bufferSize = 1024
	}

	return &MemoryQueue{jobs: make(chan service.StreamPayload, bufferSize)}
}

// EnqueuePackage implements service.TaskEnqueuer. It is safe for concurrent
// callers; the buffer is sized so trigger calls never block on the worker
// pool (dedup means at most one job per input is enqueued per run).
func (q *MemoryQueue) EnqueuePackage(_ context.Context, payload service.StreamPayload) (string, error) {
	q.enqueued.Add(1)
	q.jobs <- payload

	return payload.RunID, nil
}

// Run starts workerCount goroutines consuming jobs until ctx is cancelled.
// The process function is typically (*service.PackageRunner).Process.
// It blocks until ctx is cancelled and all workers have stopped; run it in
// a goroutine.
func (q *MemoryQueue) Run(ctx context.Context, workerCount int, process func(context.Context, service.StreamPayload) error) {
	if workerCount < 1 {
		workerCount = 1
	}

	var workers sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		workers.Add(1)

		go func() {
			defer workers.Done()

			for {
				select {
				case <-ctx.Done():
					return
				case payload, ok := <-q.jobs:
					if !ok {
						return
					}

					// The runner owns its own error handling and cleanup;
					// queue-level retry is intentionally absent.
					_ = process(ctx, payload)
					q.processed.Add(1)
				}
			}
		}()
	}

	<-ctx.Done()
	workers.Wait()
}

// Enqueued returns the total number of jobs accepted by the queue.
func (q *MemoryQueue) Enqueued() int64 { return q.enqueued.Load() }

// Processed returns the total number of jobs fully handled by workers.
func (q *MemoryQueue) Processed() int64 { return q.processed.Load() }
