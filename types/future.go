package types

import (
	"errors"
	"sync"
	"time"
)

// Future is a type that represents a value that will be available in the future.
// It is heavily inspired by Java's Future interface.
// It is used to represent the result of an asynchronous operation and a way to early return from a function.
//
// The creation and completion of the future is done internally, so the user is not expected to create it manually.
// The user is responsible for obtaining the value from the future.
// There are two ways to do that:
// 1. By calling Get() method. This method will block until the value is available. It returns either the pointer to the value or an error.
// In Pippin the error means that the pipeline was interrupted before it could complete that's why the value is not available.
// 2. By calling GetWithTimeout(timeout time.Duration) method. This method will block until the value is available or the timeout is reached.
//
// The recommended way to obtain the value is by calling GetWithTimeout() method, as otherwise the execution might be blocked forever.
//
// It is possible to manually check whether the future is done or not by calling IsDone() method.
// This method return a boolean value indicating whether the future is done or not. It is not blocking.
//
// Please, note that since it's the async operation, the value might not be available immediately.
//
// A Future is safe for concurrent use: it may be completed once by the
// pipeline and waited on by any number of goroutines. Completing an already
// completed future is a no-op (the first completion wins).
type Future[T any] struct {
	state *futureState[T]
}

type futureState[T any] struct {
	// doneCh is closed exactly once when the future is completed.
	doneCh chan struct{}

	// completionOnce guards the one-shot completion of the future.
	completionOnce sync.Once

	// mu protects value and err.
	mu    sync.RWMutex
	value *T
	err   error
}

// NewFuture creates a new future.
func NewFuture[T any]() Future[T] {
	return Future[T]{
		state: &futureState[T]{
			doneCh: make(chan struct{}),
		},
	}
}

// Get returns the value from the future.
// It blocks until the value is available.
// It returns either the pointer to the value or an error.
// The error means that the pipeline was interrupted before it could complete that's why the value is not available.
//
// Use it with caution as it might block the execution forever.
// As an alternative consider using GetWithTimeout() method.
func (f *Future[T]) Get() (*T, error) {
	<-f.state.doneCh
	return f.snapshot()
}

// GetWithTimeout returns the value from the future.
// It blocks until the value is available or the timeout is reached.
// It returns either the pointer to the value or an error.
// The error means that the pipeline was interrupted before it could complete that's why the value is not available.
//
// This is the recommended way to obtain the value from the future.
func (f *Future[T]) GetWithTimeout(timeout time.Duration) (*T, error) {
	if f.IsDone() {
		return f.snapshot()
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-f.state.doneCh:
		return f.snapshot()
	case <-timer.C:
		// The wait timed out. The future may still complete concurrently at
		// the same instant, so re-check its state before reporting a timeout.
		if f.IsDone() {
			return f.snapshot()
		}
		return nil, errors.New("timeout")
	}
}

// IsDone returns a boolean value indicating whether the future is done or not.
// It is not blocking.
// Due to the asynchronous nature of the future, it is possible that the value is not available / not up-to-date immediately.
func (f *Future[T]) IsDone() bool {
	select {
	case <-f.state.doneCh:
		return true
	default:
		return false
	}
}

// Complete completes the future with the provided value.
// If the future is already completed (with a value or an error), the call is a no-op.
func (f *Future[T]) Complete(value T) {
	f.state.completionOnce.Do(func() {
		f.state.mu.Lock()
		f.state.value = &value
		f.state.err = nil
		f.state.mu.Unlock()
		close(f.state.doneCh)
	})
}

// Fail completes the future with the provided error.
// If the future is already completed (with a value or an error), the call is a no-op.
func (f *Future[T]) Fail(err error) {
	f.state.completionOnce.Do(func() {
		f.state.mu.Lock()
		f.state.value = nil
		f.state.err = err
		f.state.mu.Unlock()
		close(f.state.doneCh)
	})
}

// snapshot returns the completed value/error. It must only be called after
// the done channel has been closed or IsDone reported true.
func (f *Future[T]) snapshot() (*T, error) {
	f.state.mu.RLock()
	defer f.state.mu.RUnlock()
	return f.state.value, f.state.err
}
