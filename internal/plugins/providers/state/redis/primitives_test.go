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
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/raptor-ml/raptor/api"
)

func newTestState(t *testing.T) (*state, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	st := &state{client: client}
	// Load the real Lua scripts exactly as production does.
	if err := scripts.Load(client); err != nil {
		t.Fatalf("load scripts: %v", err)
	}
	return st, mr
}

func scalarFD() api.FeatureDescriptor {
	return api.FeatureDescriptor{
		FQN:        "ns.scalar",
		Primitive:  api.PrimitiveTypeInteger,
		Staleness:  time.Hour,
		Keys:       []string{"id"},
		DataSource: "ds",
	}
}

func testKeys() api.Keys { return api.Keys{"id": "c1"} }

// TestRedisCASRejectsStaleWrite proves a late, older backfill cannot replace a newer value.
func TestRedisCASRejectsStaleWrite(t *testing.T) {
	st, _ := newTestState(t)
	ctx := context.Background()
	fd := scalarFD()
	keys := testKeys()
	now := time.Now()

	if err := st.Set(ctx, fd, keys, 100, now); err != nil {
		t.Fatalf("Set newer: %v", err)
	}
	// Older timestamp must be refused by the compare-and-swap guard.
	if err := st.Set(ctx, fd, keys, 1, now.Add(-time.Second)); !errors.Is(err, api.ErrStaleWrite) {
		t.Fatalf("expected ErrStaleWrite, got %v", err)
	}
	// Equal timestamp is also refused (only strictly-newer writes apply).
	if err := st.Set(ctx, fd, keys, 2, now); !errors.Is(err, api.ErrStaleWrite) {
		t.Fatalf("expected ErrStaleWrite for equal timestamp, got %v", err)
	}

	got, err := st.Get(ctx, fd, keys, 0)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Value.(int) != 100 {
		t.Fatalf("newer value overwritten: got %v want 100", got.Value)
	}
}

// TestRedisVersionRotation checks that version N stably maps to the Nth retained write,
// that over-retained reads are not-found, and that rotation is exact across batches.
func TestRedisVersionRotation(t *testing.T) {
	st, _ := newTestState(t)
	ctx := context.Background()
	fd := scalarFD()
	fd.KeepPrevious = &api.KeepPrevious{Versions: 2}
	keys := testKeys()

	base := time.Now()
	for i := 1; i <= 4; i++ {
		if err := st.Set(ctx, fd, keys, i, base.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}

	want := map[uint]int{0: 4, 1: 3, 2: 2}
	for ver, expected := range want {
		v, err := st.Get(ctx, fd, keys, ver)
		if err != nil {
			t.Fatalf("Get version %d: %v", ver, err)
		}
		if v.Value.(int) != expected {
			t.Fatalf("version %d = %d, want %d (batch misalignment)", ver, v.Value, expected)
		}
	}

	// Version 3 is beyond retention: must be an explicit not-found.
	if _, err := st.Get(ctx, fd, keys, 3); !errors.Is(err, api.ErrVersionNotFound) {
		t.Fatalf("expected ErrVersionNotFound beyond retention, got %v", err)
	}
}

// TestRedisUnpopulatedVersionNotFound covers a retained slot that has never been written.
func TestRedisUnpopulatedVersionNotFound(t *testing.T) {
	st, _ := newTestState(t)
	ctx := context.Background()
	fd := scalarFD()
	fd.KeepPrevious = &api.KeepPrevious{Versions: 3}
	keys := testKeys()

	if err := st.Set(ctx, fd, keys, 1, time.Now()); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if _, err := st.Get(ctx, fd, keys, 1); !errors.Is(err, api.ErrVersionNotFound) {
		t.Fatalf("expected ErrVersionNotFound for empty slot, got %v", err)
	}
}

// TestRedisWindowRejectsVersion ensures window features refuse versioned reads at the
// state layer in addition to the engine-level rejection.
func TestRedisWindowRejectsVersion(t *testing.T) {
	st, _ := newTestState(t)
	ctx := context.Background()
	fd := scalarFD()
	fd.Primitive = api.PrimitiveTypeFloat
	fd.Freshness = time.Second
	fd.Staleness = time.Minute
	fd.Aggr = []api.AggrFn{api.AggrFnSum}

	if _, err := st.Get(ctx, fd, testKeys(), 1); !errors.Is(err, api.ErrVersionNotSupported) {
		t.Fatalf("expected ErrVersionNotSupported, got %v", err)
	}
}

// TestRedisAppendAndIncr exercises the non-set mutation paths through the CAS script.
func TestRedisAppendAndIncr(t *testing.T) {
	st, _ := newTestState(t)
	ctx := context.Background()
	now := time.Now()

	// Distinct key names + entities keep these features from sharing a redis primitive key,
	// since primitiveKey is scoped by the key names and encoded entity, not the FQN.
	listFD := scalarFD()
	listFD.Primitive = api.PrimitiveTypeIntegerList
	listFD.FQN = "ns.list"
	listFD.Keys = []string{"listid"}
	listKeys := api.Keys{"listid": "l1"}
	if err := st.Append(ctx, listFD, listKeys, []int{1, 2}, now); err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	// A stale append must be rejected.
	if err := st.Append(ctx, listFD, listKeys, []int{3}, now.Add(-time.Second)); !errors.Is(err, api.ErrStaleWrite) {
		t.Fatalf("stale Append: expected ErrStaleWrite, got %v", err)
	}
	if err := st.Append(ctx, listFD, listKeys, []int{3}, now.Add(time.Second)); err != nil {
		t.Fatalf("Append 2: %v", err)
	}
	got, err := st.Get(ctx, listFD, listKeys, 0)
	if err != nil {
		t.Fatalf("Get list: %v", err)
	}
	list, ok := got.Value.([]int)
	if !ok || len(list) != 3 || list[0] != 1 || list[2] != 3 {
		t.Fatalf("unexpected list value: %#v", got.Value)
	}

	incrFD := scalarFD()
	incrFD.FQN = "ns.incr"
	incrFD.Keys = []string{"incrid"}
	incrKeys := api.Keys{"incrid": "i1"}
	if err := st.Incr(ctx, incrFD, incrKeys, 5, now); err != nil {
		t.Fatalf("Incr: %v", err)
	}
	if err := st.Incr(ctx, incrFD, incrKeys, 7, now.Add(2*time.Second)); err != nil {
		t.Fatalf("Incr 2: %v", err)
	}
	got2, err := st.Get(ctx, incrFD, incrKeys, 0)
	if err != nil {
		t.Fatalf("Get incr: %v", err)
	}
	if got2.Value.(int) != 12 {
		t.Fatalf("incr result = %v, want 12", got2.Value)
	}
}

// TestRedisConcurrentSetsStayOrdered hammers the real script concurrently. Producers retry
// on ErrStaleWrite with a fresher timestamp so every value is accepted, then asserts the
// retained history has full depth with strictly decreasing write timestamps and no
// duplicated batch. Sequential batch alignment is covered by TestRedisVersionRotation.
func TestRedisConcurrentSetsStayOrdered(t *testing.T) {
	st, _ := newTestState(t)
	ctx := context.Background()
	fd := scalarFD()
	fd.KeepPrevious = &api.KeepPrevious{Versions: 2}
	keys := testKeys()

	const n = 100
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 1; i <= n; i++ {
		i := i
		go func() {
			defer wg.Done()
			for {
				err := st.Set(ctx, fd, keys, i, time.Now())
				if err == nil {
					return
				}
				if !errors.Is(err, api.ErrStaleWrite) {
					t.Errorf("Set %d: unexpected error %v", i, err)
					return
				}
				time.Sleep(time.Millisecond)
			}
		}()
	}
	wg.Wait()

	live, err := st.Get(ctx, fd, keys, 0)
	if err != nil {
		t.Fatalf("live: %v", err)
	}
	v1, err := st.Get(ctx, fd, keys, 1)
	if err != nil {
		t.Fatalf("v1: %v", err)
	}
	v2, err := st.Get(ctx, fd, keys, 2)
	if err != nil {
		t.Fatalf("v2: %v", err)
	}

	// Timestamp ordering is the guarantee the CAS script provides under concurrency.
	if !(live.Timestamp.After(v1.Timestamp) && v1.Timestamp.After(v2.Timestamp)) {
		t.Fatalf("version timestamps not ordered: live=%v v1=%v v2=%v",
			live.Timestamp, v1.Timestamp, v2.Timestamp)
	}
	if live.Value.(int) == v1.Value.(int) || v1.Value.(int) == v2.Value.(int) ||
		live.Value.(int) == v2.Value.(int) {
		t.Fatalf("duplicated batch across versions: live=%d v1=%d v2=%d",
			live.Value, v1.Value, v2.Value)
	}
}
