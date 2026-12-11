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

package redis

import (
	"context"
	"errors"
	"fmt"
	"github.com/go-redis/redis/v8"
	"github.com/raptor-ml/raptor/api"
	"reflect"
	"time"
)

// emptyListSentinel is a value that cannot collide with a serialized primitive and tells
// the CAS script to replace the live key with an empty list rather than pushing an element.
const emptyListSentinel = "__raptor_empty_list__"

func primitiveKey(fd api.FeatureDescriptor, keys api.Keys, version uint) (string, error) {
	e, err := keys.Encode(fd)
	if err != nil {
		return "", fmt.Errorf("failed to encode keys: %w", err)
	}
	ver := ""
	if version > 0 {
		ver = fmt.Sprintf("/%d", version)
	}
	return fmt.Sprintf("%s:%s%s", fd.Keys, e, ver), nil
}

func (s *state) Get(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, version uint) (*api.Value, error) {
	if fd.ValidWindow() {
		if version != 0 {
			return nil, fmt.Errorf("%w: windowed feature %s", api.ErrVersionNotSupported, fd.FQN)
		}
		return s.getWindow(ctx, fd, keys)
	}
	return s.getPrimitive(ctx, fd, keys, version)
}

func (s *state) getPrimitive(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, version uint) (*api.Value, error) {
	key, err := primitiveKey(fd, keys, version)
	if err != nil {
		return nil, err
	}

	ts, err := getTimestamp(ctx, s.client, key)
	if errors.Is(err, redis.Nil) {
		if version > 0 {
			// A retained-version slot that was never populated is an explicit not-found so the
			// engine can surface ErrVersionNotFound instead of silently recomputing a value.
			return nil, fmt.Errorf("%w: version %d of %s", api.ErrVersionNotFound, version, fd.FQN)
		}
		return nil, nil
	} else if err != nil {
		return nil, err
	}

	var val any
	if fd.Primitive.Scalar() {
		res, err := s.client.Get(ctx, key).Result()
		if err != nil {
			return nil, err
		}
		val, err = api.ScalarFromString(res, fd.Primitive)
		if err != nil {
			return nil, err
		}
	} else {
		var ret []any
		res, err := s.client.LRange(ctx, key, 0, -1).Result()
		if err != nil {
			return nil, err
		}
		for _, v := range res {
			v2, err := api.ScalarFromString(v, fd.Primitive.Singular())
			if err != nil {
				return nil, err
			}
			ret = append(ret, v2)
		}
		val, err = api.NormalizeAny(ret)
		if err != nil {
			return nil, err
		}
	}

	return &api.Value{
		Value:     val,
		Timestamp: *ts,
		Fresh:     time.Since(*ts) < fd.Freshness,
	}, nil
}
func (s *state) Update(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, value any, ts time.Time) error {
	if fd.ValidWindow() {
		return s.WindowAdd(ctx, fd, keys, value, ts)
	}
	if fd.Primitive.Scalar() {
		return s.Set(ctx, fd, keys, value, ts)
	}
	return s.Append(ctx, fd, keys, value, ts)
}

// retentionArgs returns the fixed script arguments describing version retention and TTL.
func retentionArgs(fd api.FeatureDescriptor) (keepVersions int64, overTTLMs int64) {
	if fd.KeepPrevious == nil {
		return 0, 0
	}
	keepVersions = int64(fd.KeepPrevious.Versions)
	if fd.KeepPrevious.Over > 0 {
		overTTLMs = fd.KeepPrevious.Over.Milliseconds()
	}
	return keepVersions, overTTLMs
}

// casPrimitive applies a compare-and-swap write through luaCASPrimitive. It is the single
// entry point for every non-window mutation so that:
//   - a write whose timestamp is not strictly newer than the stored one is rejected
//     (a late backfill can never overwrite a fresher result);
//   - historical-version rotation happens atomically with the value write, so version N
//     always reflects the Nth retained write and cannot interleave with another batch.
func (s *state) casPrimitive(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, op string, ts time.Time, argv ...any) error {
	key, err := primitiveKey(fd, keys, 0)
	if err != nil {
		return err
	}

	keep, over := retentionArgs(fd)
	args := []any{
		ts.UnixMicro(),
		fd.Staleness.Milliseconds(),
		keep,
		over,
		op,
	}
	args = append(args, argv...)

	res, err := luaCASPrimitive.Run(ctx, s.client, []string{key}, args...).Int64()
	if err != nil {
		return err
	}
	if res == 0 {
		return casWriteRejected
	}
	return nil
}

// listElements converts a slice value into the string elements the Lua script RPUSHes.
func listElements(value any) ([]any, error) {
	rv := reflect.ValueOf(value)
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return nil, fmt.Errorf("expected a list value, got %T", value)
	}
	out := make([]any, 0, rv.Len())
	for i := 0; i < rv.Len(); i++ {
		out = append(out, api.ScalarString(rv.Index(i).Interface()))
	}
	return out, nil
}

func (s *state) Set(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, value any, ts time.Time) error {
	if fd.ValidWindow() {
		return s.WindowAdd(ctx, fd, keys, value, ts)
	}
	if time.Since(ts) > fd.Staleness {
		return fmt.Errorf("timestamp %s is too old", ts)
	}

	if fd.Primitive.Scalar() {
		return s.casPrimitive(ctx, fd, keys, "set", ts, api.ScalarString(value))
	}

	elems, err := listElements(value)
	if err != nil {
		return err
	}
	if len(elems) == 0 {
		// Sentinel consumed by the Lua script: the live key is DELeted with nothing pushed.
		elems = []any{emptyListSentinel}
	}
	return s.casPrimitive(ctx, fd, keys, "setlist", ts, elems...)
}

func (s *state) Append(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, value any, ts time.Time) error {
	if fd.ValidWindow() {
		return fmt.Errorf("cannot append a windowed feature")
	}
	if time.Since(ts) > fd.Staleness {
		return fmt.Errorf("timestamp %s is too old", ts)
	}
	if fd.Primitive.Scalar() {
		return fmt.Errorf("`Append` only supports slices and arrays")
	}

	elems, err := listElements(value)
	if err != nil {
		return err
	}
	return s.casPrimitive(ctx, fd, keys, "append", ts, elems...)
}

func (s *state) Incr(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, value any, ts time.Time) error {
	if fd.ValidWindow() {
		return fmt.Errorf("cannot increment to a windowed feature")
	}
	if time.Since(ts) > fd.Staleness {
		return fmt.Errorf("timestamp %s is too old", ts)
	}
	if !fd.Primitive.Scalar() {
		return fmt.Errorf("`Incr` only supports scalars")
	}

	var delta any
	switch v := value.(type) {
	case int:
		delta = v
	case float64:
		delta = v
	default:
		return fmt.Errorf("`Incr` only supports scalar numeric values")
	}
	return s.casPrimitive(ctx, fd, keys, "incr", ts, delta)
}
