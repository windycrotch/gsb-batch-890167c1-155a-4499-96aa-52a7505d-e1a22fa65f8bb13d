package actor

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/pojol/braid/core"
	"github.com/pojol/braid/router/msg"
)

// Future represents an asynchronous operation
type Future struct {
	result    *msg.Wrapper
	done      chan struct{}
	callbacks []func(mw *msg.Wrapper)
	mutex     sync.Mutex
}

func NewFuture() *Future {
	return &Future{
		done: make(chan struct{}),
	}
}

func (f *Future) Then(callback func(mw *msg.Wrapper)) core.IFuture {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	if f.IsCompleted() {
		go callback(f.result)
		return NewFuture()
	}

	newFuture := NewFuture()
	f.callbacks = append(f.callbacks, func(mw *msg.Wrapper) {
		callback(mw)
		newFuture.Complete(mw)
	})

	return newFuture
}

func (f *Future) Complete(result *msg.Wrapper) {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	if f.IsCompleted() {
		return // 已经完成
	}

	f.result = result
	close(f.done)

	for _, callback := range f.callbacks {
		go callback(f.result)
	}
	f.callbacks = nil
}

func (f *Future) IsCompleted() bool {
	select {
	case <-f.done:
		return true
	default:
		return false
	}
}

// Wait blocks until the future is completed or ctx is canceled.
//
// It is intended for callers (and tests) that need a deterministic boundary on
// an asynchronous ReenterCall result. The returned wrapper carries the result
// or the terminal error (including the shutdown drain error).
func (f *Future) Wait(ctx context.Context) (*msg.Wrapper, error) {
	select {
	case <-f.done:
		f.mutex.Lock()
		result := f.result
		f.mutex.Unlock()
		return result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type reenterMessage struct {
	action EventHandler
	msg    interface{}
	slot   *reenterSlot
}

// reenterSlot tracks one outstanding ReenterCall so that shutdown draining can
// wait for its terminal result and, if the drain window elapses first, settle
// the returned future with a recognizable error instead of leaving it pending.
type reenterSlot struct {
	future    *Future
	rmw       *msg.Wrapper
	delivered atomic.Bool // a terminal outcome has been enqueued exactly once
}
