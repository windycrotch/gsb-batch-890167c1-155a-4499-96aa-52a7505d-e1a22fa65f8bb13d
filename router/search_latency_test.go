package router

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/guohuiyuan/music-lib/model"
)

// TestSearchLatencyBudgetWithSlowSources encodes the latency objective: with
// one healthy source and the rest artificially slow or failing, the P95
// end-to-end latency stays under two seconds and the P99 under three seconds.
func TestSearchLatencyBudgetWithSlowSources(t *testing.T) {
	if testing.Short() {
		t.Skip("latency budget test is slow")
	}

	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return fakeSongs("netease", 2)
	})
	installFakeSource(t, "qq", func(ctx context.Context, keyword string) ([]model.Song, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(30 * time.Second):
			return fakeSongs("qq", 2)
		}
	})
	installFakeSource(t, "kugou", func(ctx context.Context, keyword string) ([]model.Song, error) {
		return nil, errors.New("upstream 503")
	})
	installFakeSource(t, "kuwo", func(ctx context.Context, keyword string) ([]model.Song, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(30 * time.Second):
			return fakeSongs("kuwo", 2)
		}
	})

	const samples = 20
	latencies := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		start := time.Now()
		recorder, response := doSearch(t,
			fmt.Sprintf("/api/v1/music/search?q=kw-%d&sources=netease&sources=qq&sources=kugou&sources=kuwo", i), nil)
		latencies = append(latencies, time.Since(start))

		if recorder.Code != 200 {
			t.Fatalf("sample %d status = %d", i, recorder.Code)
		}
		if len(response.Data.Songs) != 2 {
			t.Fatalf("sample %d lost healthy source results: %+v", i, response.Data.Songs)
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(len(latencies))*0.95)-1]
	p99 := latencies[len(latencies)-1]
	if p95 > 2*time.Second {
		t.Fatalf("P95 latency %s exceeds the 2s budget", p95)
	}
	if p99 > 3*time.Second {
		t.Fatalf("P99 latency %s exceeds the 3s budget", p99)
	}
	t.Logf("P95=%s P99=%s over %d samples", p95, p99, samples)
}

// TestConcurrentSearchLoadStaysWithinBudget exercises the 50-way concurrent
// scenario and asserts every response stays under the hard budget.
func TestConcurrentSearchLoadStaysWithinBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("load test is slow")
	}

	installFakeSource(t, "netease", func(ctx context.Context, keyword string) ([]model.Song, error) {
		time.Sleep(20 * time.Millisecond)
		return fakeSongs("netease", 2)
	})
	installFakeSource(t, "qq", func(ctx context.Context, keyword string) ([]model.Song, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(30 * time.Second):
			return fakeSongs("qq", 2)
		}
	})

	const concurrency = 50
	type outcome struct {
		code     int
		latency  time.Duration
		songName []string
	}
	results := make(chan outcome, concurrency)

	for i := 0; i < concurrency; i++ {
		go func(i int) {
			start := time.Now()
			recorder, response := doSearch(t, fmt.Sprintf(
				"/api/v1/music/search?q=load-%d&sources=netease&sources=qq", i), nil)
			names := make([]string, 0, len(response.Data.Songs))
			for _, song := range response.Data.Songs {
				names = append(names, song.Name)
			}
			results <- outcome{code: recorder.Code, latency: time.Since(start), songName: names}
		}(i)
	}

	worst := time.Duration(0)
	for i := 0; i < concurrency; i++ {
		result := <-results
		if result.code != 200 {
			t.Fatalf("request %d status = %d", i, result.code)
		}
		if len(result.songName) != 2 || result.songName[0] != "netease track 0" {
			t.Fatalf("request %d carried foreign or missing results: %+v", i, result.songName)
		}
		if result.latency > worst {
			worst = result.latency
		}
	}
	if worst > 3*time.Second {
		t.Fatalf("worst-case latency %s exceeds the 3s P99 budget", worst)
	}
	t.Logf("worst-case concurrent latency = %s", worst)
}
