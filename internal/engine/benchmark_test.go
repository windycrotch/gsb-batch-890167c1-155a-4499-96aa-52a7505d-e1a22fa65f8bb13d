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
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/raptor-ml/raptor/api"
)

// TestHotKeyLatencyBudget simulates a 200-concurrency single-key read load and asserts the
// per-request latency stays well inside the P95/P99 budget. With coalescing, each miss wave
// performs one source call regardless of concurrency, and subsequent reads are cache hits.
func TestHotKeyLatencyBudget(t *testing.T) {
	fd := baseFD()
	rt := &fakeRuntime{hook: func(_ api.Keys, ts time.Time) (api.Value, error) {
		time.Sleep(5 * time.Millisecond) // emulate a modest source call
		return api.Value{Value: 1, Timestamp: ts}, nil
	}}
	eng, _ := newTestEngine(t, fd, rt)
	ctx := context.Background()
	keys := testKeys()

	const concurrency = 200
	const waves = 10

	var allMu sync.Mutex
	latencies := make([]time.Duration, 0, concurrency*waves)

	for w := 0; w < waves; w++ {
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(concurrency)
		for i := 0; i < concurrency; i++ {
			go func() {
				defer wg.Done()
				<-start
				reqStart := time.Now()
				if _, _, err := eng.Get(ctx, selector, keys); err != nil {
					t.Errorf("Get: %v", err)
					return
				}
				allMu.Lock()
				latencies = append(latencies, time.Since(reqStart))
				allMu.Unlock()
			}()
		}
		close(start)
		wg.Wait()
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(len(latencies))*0.95)]
	p99 := latencies[int(float64(len(latencies))*0.99)]
	max := latencies[len(latencies)-1]

	t.Logf("samples=%d p95=%v p99=%v max=%v", len(latencies), p95, p99, max)

	// The budget is P95 <= 50ms and P99 <= 120ms. Use generous CI-safe headroom; the design
	// targets single-digit milliseconds since almost every read is an in-memory cache hit.
	if p95 > 50*time.Millisecond {
		t.Fatalf("P95 %v exceeded 50ms budget", p95)
	}
	if p99 > 120*time.Millisecond {
		t.Fatalf("P99 %v exceeded 120ms budget", p99)
	}

	// Coalescing must keep source invocations far below the total request count (one per miss
	// wave at most, plus any cache-expiry recomputation; bounded by waves).
	if calls := rt.callCount(); calls > waves {
		t.Fatalf("source called %d times across %d waves; coalescing ineffective", calls, waves)
	} else {
		t.Logf("source invocations=%d over %d requests", calls, concurrency*waves)
	}
}
