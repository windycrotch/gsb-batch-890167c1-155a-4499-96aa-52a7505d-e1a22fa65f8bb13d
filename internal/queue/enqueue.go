package queue

import (
	"context"

	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/hibiken/asynq"
)

// PackageEnqueuer adapts the asynq Client to the service.TaskEnqueuer
// interface. Every package task is enqueued with MaxRetry(0): the worker
// also wraps command failures with asynq.SkipRetry, so a failed packaging
// command is never retried automatically. The next operator trigger acquires
// a fresh run after the runner releases the per-input lock.
type PackageEnqueuer struct {
	client Client
}

// NewPackageEnqueuer creates the asynq-backed package enqueuer.
func NewPackageEnqueuer(client Client) service.TaskEnqueuer {
	return &PackageEnqueuer{client: client}
}

// EnqueuePackage builds and enqueues the package task.
func (e *PackageEnqueuer) EnqueuePackage(ctx context.Context, payload service.StreamPayload) (string, error) {
	task, err := service.NewPackageTaskFromPayload(payload)
	if err != nil {
		return "", err
	}

	info, err := e.client.Enqueue(
		task,
		asynq.MaxRetry(0),
	)
	if err != nil {
		return "", err
	}

	return info.ID, nil
}
