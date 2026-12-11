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
	"sync"

	"github.com/raptor-ml/raptor/api"
)

// readFlight is one in-progress miss-resolution for a single feature/key. Every concurrent
// caller that misses the same key joins the same flight, so the source is computed once
// and only one backfill is scheduled.
type readFlight struct {
	done  chan struct{}
	value api.Value
	err   error
}

// readCoalescer collapses concurrent reads of the same feature/key that miss the cache
// into a single source computation. Unlike a generic singleflight, each waiter keeps its
// own context: a follower whose request is cancelled returns immediately without waiting
// for the leader, and the leader's context is never cancelled merely because one follower
// gave up.
type readCoalescer struct {
	mu      sync.Mutex
	flights map[string]*readFlight
}

func newReadCoalescer() *readCoalescer {
	return &readCoalescer{flights: make(map[string]*readFlight)}
}

// do runs fn once per key. The first caller becomes the leader and executes fn; other
// concurrent callers for the same key block until the leader finishes (or their own
// context ends) and receive the leader's computed value. The leader's fn always runs with
// the leader's context and is never aborted by a follower's cancellation.
func (c *readCoalescer) do(ctx context.Context, key string, fn func(context.Context) (api.Value, error)) (api.Value, error) {
	c.mu.Lock()
	if f, ok := c.flights[key]; ok {
		c.mu.Unlock()
		return c.wait(ctx, f)
	}
	f := &readFlight{done: make(chan struct{})}
	c.flights[key] = f
	c.mu.Unlock()

	// Leader: compute outside the lock. A stopped timer must not leak; mark the flight
	// done under all outcomes so waiters never block forever.
	f.value, f.err = fn(ctx)
	close(f.done)

	c.mu.Lock()
	delete(c.flights, key)
	c.mu.Unlock()

	return f.value, f.err
}

func (c *readCoalescer) wait(ctx context.Context, f *readFlight) (api.Value, error) {
	select {
	case <-ctx.Done():
		// This caller gave up; the leader keeps running for the remaining waiters.
		return api.Value{}, ctx.Err()
	case <-f.done:
		return f.value, f.err
	}
}
