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
	"sync"
	"time"

	"github.com/raptor-ml/raptor/api"
)

// fakeEntry is one stored version of a primitive feature.
type fakeEntry struct {
	value     any
	timestamp time.Time
}

// fakeState is an in-memory api.State that mirrors the Redis provider's correctness
// contract for primitives: compare-and-swap on timestamp and atomic version rotation.
// It lets the engine tests exercise concurrency, staleness and retention without Redis.
type fakeState struct {
	mu sync.Mutex
	// data[encodedKey][version] -> entry; version 0 is the live value.
	data map[string]map[uint]fakeEntry
}

func newFakeState() *fakeState {
	return &fakeState{data: make(map[string]map[uint]fakeEntry)}
}

func (s *fakeState) encoded(fd api.FeatureDescriptor, keys api.Keys) (string, error) {
	return keys.Encode(fd)
}

func (s *fakeState) Get(_ context.Context, fd api.FeatureDescriptor, keys api.Keys, version uint) (*api.Value, error) {
	if fd.ValidWindow() {
		if version != 0 {
			return nil, fmt.Errorf("%w: windowed feature %s", api.ErrVersionNotSupported, fd.FQN)
		}
		return s.getWindowLocked(fd, keys)
	}

	enc, err := s.encoded(fd, keys)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	versions, ok := s.data[enc]
	if !ok {
		if version > 0 {
			return nil, fmt.Errorf("%w: version %d of %s", api.ErrVersionNotFound, version, fd.FQN)
		}
		return nil, nil
	}
	e, ok := versions[version]
	if !ok {
		if version > 0 {
			return nil, fmt.Errorf("%w: version %d of %s", api.ErrVersionNotFound, version, fd.FQN)
		}
		return nil, nil
	}
	return &api.Value{
		Value:     e.value,
		Timestamp: e.timestamp,
		Fresh:     time.Since(e.timestamp) < fd.Freshness,
	}, nil
}

func (s *fakeState) getWindowLocked(fd api.FeatureDescriptor, keys api.Keys) (*api.Value, error) {
	enc, err := s.encoded(fd, keys)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	versions, ok := s.data[enc]
	if !ok {
		return nil, nil
	}
	e, ok := versions[0]
	if !ok {
		return nil, nil
	}
	return &api.Value{Value: e.value, Timestamp: e.timestamp, Fresh: true}, nil
}

// cas applies the same rule as luaCASPrimitive: reject unless ts is strictly newer than
// the stored live timestamp, then rotate retained versions atomically under the lock.
func (s *fakeState) cas(fd api.FeatureDescriptor, keys api.Keys, value any, ts time.Time) error {
	enc, err := s.encoded(fd, keys)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	versions := s.data[enc]
	if versions == nil {
		versions = make(map[uint]fakeEntry)
		s.data[enc] = versions
	}
	if cur, ok := versions[0]; ok && !ts.After(cur.timestamp) {
		return api.ErrStaleWrite
	}

	keep := uint(0)
	if fd.KeepPrevious != nil {
		keep = fd.KeepPrevious.Versions
	}
	if keep > 0 {
		// Rotate N-1 -> N ... 0 -> 1, dropping anything beyond retention.
		rotated := make(map[uint]fakeEntry, len(versions))
		for v, e := range versions {
			if v < keep {
				rotated[v+1] = e
			}
		}
		rotated[0] = fakeEntry{value: value, timestamp: ts}
		s.data[enc] = rotated
	} else {
		versions[0] = fakeEntry{value: value, timestamp: ts}
	}
	return nil
}

func (s *fakeState) Set(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, val any, ts time.Time) error {
	if fd.ValidWindow() {
		return s.WindowAdd(ctx, fd, keys, val, ts)
	}
	return s.cas(fd, keys, val, ts)
}

func (s *fakeState) Append(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, val any, ts time.Time) error {
	if fd.ValidWindow() {
		return fmt.Errorf("cannot append a windowed feature")
	}
	return s.cas(fd, keys, val, ts)
}

func (s *fakeState) Incr(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, by any, ts time.Time) error {
	return s.cas(fd, keys, by, ts)
}

func (s *fakeState) Update(ctx context.Context, fd api.FeatureDescriptor, keys api.Keys, val any, ts time.Time) error {
	if fd.ValidWindow() {
		return s.WindowAdd(ctx, fd, keys, val, ts)
	}
	return s.cas(fd, keys, val, ts)
}

func (s *fakeState) WindowAdd(_ context.Context, fd api.FeatureDescriptor, keys api.Keys, val any, ts time.Time) error {
	enc, err := s.encoded(fd, keys)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data[enc] == nil {
		s.data[enc] = make(map[uint]fakeEntry)
	}
	s.data[enc][0] = fakeEntry{value: val, timestamp: ts}
	return nil
}

func (s *fakeState) WindowBuckets(_ context.Context, _ api.FeatureDescriptor, _ api.Keys, _ []string) (api.RawBuckets, error) {
	return nil, nil
}

func (s *fakeState) DeadWindowBuckets(_ context.Context, _ api.FeatureDescriptor, _ api.RawBuckets) (api.RawBuckets, error) {
	return nil, nil
}

func (s *fakeState) Ping(_ context.Context) error { return nil }
