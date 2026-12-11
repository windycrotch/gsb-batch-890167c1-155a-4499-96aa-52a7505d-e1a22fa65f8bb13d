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
	"github.com/raptor-ml/raptor/api"
)

type Middlewares []api.Middleware
type Pipeline struct {
	Middlewares
	api.FeatureDescriptor
}

func (p Pipeline) Apply(ctx context.Context, keys api.Keys, first api.Value) (api.Value, error) {
	if len(p.Middlewares) == 0 {
		return first, nil
	}
	// Although this is probably redundant to have two appliers, we prefer to keep it simple when possible,
	// even if it's mainly for documentation purposes.
	if _, ok := ctx.Deadline(); ok {
		return p.applyWithTimeout(ctx, keys, first)
	}
	return p.apply(ctx, keys, first)
}

func (p Pipeline) apply(ctx context.Context, keys api.Keys, first api.Value) (api.Value, error) {
	var next api.MiddlewareHandler
	next = func(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, val api.Value) (api.Value, error) {
		return val, nil
	}
	for i := len(p.Middlewares) - 1; i >= 0; i-- {
		next = p.Middlewares[i](next)
	}
	return next(ctx, p.FeatureDescriptor, keys, first)
}

// applyWithTimeout runs the middleware chain in a goroutine while enforcing ctx's deadline.
//
// The result channel is buffered with room for a single value. When the context ends the
// caller returns immediately and the worker goroutine still completes its final send
// without blocking, then exits: no goroutine (and no source/network connection it holds)
// is leaked after a timeout or cancellation. The terminal error is delivered through the
// same channel, avoiding the previous shared-variable data race.
func (p Pipeline) applyWithTimeout(ctx context.Context, keys api.Keys, first api.Value) (api.Value, error) {
	type result struct {
		val api.Value
		err error
	}
	c := make(chan result, 1)

	var next api.MiddlewareHandler
	next = func(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, val api.Value) (api.Value, error) {
		return val, nil
	}
	for i := len(p.Middlewares) - 1; i >= 0; i-- {
		next = p.Middlewares[i](next)
	}

	go func() {
		v, err := next(ctx, p.FeatureDescriptor, keys, first)
		c <- result{val: v, err: err}
	}()

	select {
	case <-ctx.Done():
		// The worker keeps running until its own call returns (its source requests share
		// ctx and will abort), but it can never block on the send because c is buffered.
		return first, ctx.Err()
	case res := <-c:
		return res.val, res.err
	}
}
