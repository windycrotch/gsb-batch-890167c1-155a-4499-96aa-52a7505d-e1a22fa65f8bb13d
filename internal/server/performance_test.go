package server_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestQueryLatencyP95Under50msP99Under120ms measures the action-conclusion
// query path against 20 concurrent requests. GETs hit the in-memory hot map and
// must be sub-millisecond; the 50ms/120ms acceptance bounds have large
// headroom for the local environment.
func TestQueryLatencyP95Under50msP99Under120ms(t *testing.T) {
	if testing.Short() {
		t.Skip("performance test skipped in -short mode")
	}
	ts := newLiveServer(t)
	// A non-blocking mock BMC advertising 24 systems: each reset is a fast,
	// local round trip and every requested target resolves in the collection.
	systemIDs := make([]string, 24)
	for i := range systemIDs {
		systemIDs[i] = fmt.Sprintf("Node%d", i)
	}
	mock := newControllableRedfishSystems(t, "Off", systemIDs)
	close(mock.release)

	// Submit 20 actions against distinct systems so they can run concurrently
	// without tripping the per-target exclusion gate.
	const n = 20
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := fmt.Sprintf(`{"bmc":%q,"system":%q,"operation":"on"}`,
				mock.url(), fmt.Sprintf("Node%d", i))
			resp, parsed := postPower(t, ts.URL, body)
			require.Equal(t, http.StatusAccepted, resp.StatusCode)
			ids[i] = parsed["id"].(string)
		}(i)
	}
	wg.Wait()

	// Let every action settle to a terminal state.
	for _, id := range ids {
		waitUntil(t, func() bool {
			_, q := getAction(t, ts.URL, id)
			return q["terminal"] == true
		})
	}

	// Measure repeated conclusion queries across all actions.
	const samplesPerAction = 20
	latencies := make([]time.Duration, 0, n*samplesPerAction)
	client := &http.Client{Timeout: 2 * time.Second}
	for s := 0; s < samplesPerAction; s++ {
		for _, id := range ids {
			start := time.Now()
			resp, err := client.Get(ts.URL + "/v1/power/actions/" + id)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			var parsed map[string]any
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&parsed))
			require.NoError(t, resp.Body.Close())
			require.Equal(t, true, parsed["terminal"])
			latencies = append(latencies, time.Since(start))
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100]
	p99 := latencies[(len(latencies)*99)/100]
	t.Logf("query latency over %d samples: p95=%s p99=%s max=%s",
		len(latencies), p95, p99, latencies[len(latencies)-1])
	require.Less(t, p95, 50*time.Millisecond, "P95 query latency must be under 50ms")
	require.Less(t, p99, 120*time.Millisecond, "P99 query latency must be under 120ms")
}

// TestSustainedLoadMemoryBoundedAndHistoryStable runs ~10 requests/second for 30
// seconds and asserts (1) heap growth stays under 64MB and (2) repeated queries
// never create additional records.
func TestSustainedLoadMemoryBoundedAndHistoryStable(t *testing.T) {
	if testing.Short() {
		t.Skip("performance test skipped in -short mode")
	}
	ts := newLiveServer(t)
	systemIDs := make([]string, 16)
	for i := range systemIDs {
		systemIDs[i] = fmt.Sprintf("Node%d", i)
	}
	mock := newControllableRedfishSystems(t, "Off", systemIDs)
	close(mock.release)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	const (
		rate          = 10 // requests per second
		durationS     = 30 // seconds
		total         = rate * durationS
		uniqueTargets = 8 // recycle targets to exercise queueing
	)
	var submitWG sync.WaitGroup
	ticker := time.NewTicker(time.Second / rate)
	for i := 0; i < total; i++ {
		<-ticker.C
		body := fmt.Sprintf(`{"bmc":%q,"system":%q,"operation":"on"}`,
			mock.url(), fmt.Sprintf("Node%d", i%uniqueTargets))
		submitWG.Add(1)
		go func(body string) {
			defer submitWG.Done()
			resp, err := http.Post(ts.URL+"/v1/power", "application/json", strings.NewReader(body))
			if err == nil {
				_ = resp.Body.Close()
			}
		}(body)
	}
	ticker.Stop()
	submitWG.Wait()

	// Allow in-flight actions to converge, then verify history size.
	deadline := time.Now().Add(15 * time.Second)
	var count int
	for time.Now().Before(deadline) {
		count = listActionCount(t, ts.URL)
		if count == total {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.Equal(t, total, count, "exactly one record per POST must exist")

	// Repeated queries must not grow the record set.
	for i := 0; i < 50; i++ {
		_ = listActionCount(t, ts.URL)
	}
	require.Equal(t, total, listActionCount(t, ts.URL),
		"repeated queries must not create records")

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("heap growth over %d requests: %d KB (before=%d KB after=%d KB)",
		total, growth/1024, before.HeapAlloc/1024, after.HeapAlloc/1024)
	require.Less(t, growth, int64(64*1024*1024), "resident growth must stay under 64MB")
}

// listActionCount reads the action history size via the list endpoint.
func listActionCount(t *testing.T, base string) int {
	t.Helper()
	resp, err := http.Get(base + "/v1/power/actions?limit=1000")
	require.NoError(t, err)
	defer resp.Body.Close()
	var listed struct {
		Actions []map[string]any `json:"actions"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&listed))
	return len(listed.Actions)
}
