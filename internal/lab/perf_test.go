package lab

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Balanov/equal/internal/cassette"
)

// percentile returns the nearest-rank percentile of sorted samples.
func percentile(samples []time.Duration, fraction float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	rank := int(math.Ceil(fraction*float64(len(samples)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(samples) {
		rank = len(samples) - 1
	}
	return samples[rank]
}

// TestReplayLatencyBudget replays 2,000 interactions through 16 concurrent
// clients and asserts the documented P95/P99 budget.
func TestReplayLatencyBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("latency budget is not meaningful in -short mode")
	}
	const (
		interactions = 2000
		clients      = 16
	)
	header := cassette.Header{Format: cassette.Format, Redactions: cassette.NormalizedNames(cassette.DefaultRedactions)}
	entries := make([]cassette.Entry, interactions)
	body := []byte(`{"ok":true,"value":"replayed"}`)
	text, encoding := cassette.SetBody(body)
	for index := range entries {
		entries[index] = cassette.Entry{
			ID:       uint64(index + 1),
			Request:  cassette.Request{Method: "GET", URI: fmt.Sprintf("/v1/items/%d", index)},
			Response: cassette.Response{Status: 200, Headers: http.Header{"Content-Type": {"application/json"}}, Body: text, BodyEncoding: encoding},
		}
	}
	server := httptest.NewServer(NewReplay(header, entries, false, nil, 0))
	defer server.Close()

	// Warm up connections and the code paths.
	for index := 0; index < clients; index++ {
		response, err := http.Get(fmt.Sprintf("%s/v1/items/%d", server.URL, index))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
	}

	start := clients // the first `clients` interactions are now consumed
	var mu sync.Mutex
	samples := make([]time.Duration, 0, interactions)
	var wait sync.WaitGroup
	work := make(chan int)
	for worker := 0; worker < clients; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
			for index := range work {
				began := time.Now()
				response, err := client.Get(fmt.Sprintf("%s/v1/items/%d", server.URL, index))
				if err != nil {
					mu.Lock()
					samples = append(samples, time.Duration(math.MaxInt64))
					mu.Unlock()
					continue
				}
				_, _ = io.Copy(io.Discard, response.Body)
				response.Body.Close()
				elapsed := time.Since(began)
				mu.Lock()
				samples = append(samples, elapsed)
				mu.Unlock()
			}
		}()
	}
	for index := start; index < interactions; index++ {
		work <- index
	}
	close(work)
	wait.Wait()

	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	p95 := percentile(samples, 0.95)
	p99 := percentile(samples, 0.99)
	t.Logf("replay latency: n=%d p50=%s p95=%s p99=%s max=%s", len(samples), percentile(samples, 0.50), p95, p99, samples[len(samples)-1])
	if p95 > 50*time.Millisecond {
		t.Fatalf("p95 replay latency %s exceeds the 50ms budget", p95)
	}
	if p99 > 120*time.Millisecond {
		t.Fatalf("p99 replay latency %s exceeds the 120ms budget", p99)
	}
}

// TestRecordMemoryBudget records 500 interactions with 64KiB request bodies and
// asserts that retained heap growth stays under 64MiB.
func TestRecordMemoryBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("memory budget is not meaningful in -short mode")
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	path := filepath.Join(t.TempDir(), "memory.jsonl")
	recorder, err := cassette.NewRecorder(path, cassette.Header{Format: cassette.Format, CreatedAt: "2026-01-01T00:00:00Z", Target: upstream.URL}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	defer recorder.Close()
	server := httptest.NewServer(NewRecord(RecordOptions{Target: target, Cassette: recorder}))
	defer server.Close()

	payload := bytes.Repeat([]byte("a"), 64<<10)
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1}}
	// Prime buffers so allocator growth from the first large body is not
	// mistaken for a per-interaction leak.
	prime := func() {
		request, _ := http.NewRequest("POST", server.URL+"/prime", bytes.NewReader(payload))
		response, err := client.Do(request)
		if err == nil {
			response.Body.Close()
		}
	}
	prime()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for index := 0; index < 500; index++ {
		request, err := http.NewRequest("POST", fmt.Sprintf("%s/v1/upload/%d", server.URL, index), bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		response.Body.Close()
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var growth uint64
	if after.HeapAlloc > before.HeapAlloc {
		growth = after.HeapAlloc - before.HeapAlloc
	}
	t.Logf("recording heap growth: %.1f MiB (before %.1f MiB, after %.1f MiB)", float64(growth)/(1<<20), float64(before.HeapAlloc)/(1<<20), float64(after.HeapAlloc)/(1<<20))
	if growth > 64<<20 {
		t.Fatalf("recording 500 x 64KiB interactions retained %.1f MiB, over the 64MiB budget", float64(growth)/(1<<20))
	}
	_, entries, err := cassette.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(cassette.Interactions(entries)); got != 501 {
		t.Fatalf("recorded %d interactions, want 501", got)
	}
}
