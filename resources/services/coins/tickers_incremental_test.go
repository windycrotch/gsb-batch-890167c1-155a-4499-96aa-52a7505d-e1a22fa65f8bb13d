package coins

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/cloudquery/plugin-sdk/v4/scheduler"
	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/cloudquery/plugin-sdk/v4/state"
	"github.com/cloudquery/plugin-sdk/v4/transformers"
	"github.com/coinpaprika/coinpaprika-api-go-client/v2/coinpaprika"
	"github.com/coinpaprika/cq-source-coinpaprika/client"
	"github.com/coinpaprika/cq-source-coinpaprika/internal/sim"
	"github.com/rs/zerolog"
)

var testBase = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// fastRetry keeps tests quick while still exercising the backoff path.
var fastRetry = client.RetryConfig{
	InitialInterval: time.Millisecond,
	MaxInterval:     5 * time.Millisecond,
	Multiplier:      2,
	MaxElapsedTime:  2 * time.Second,
}

func stateKey(coinID string) string {
	return fmt.Sprintf(stateKeyTpl, coinID)
}

func newTestClient(ts *sim.TickersService, be state.Client, start, end time.Time, interval string) *client.Client {
	return &client.Client{
		CoinpaprikaClient: client.CoinpaprikaServices{Tickers: ts},
		Backend:           be,
		StartDate:         start,
		EndDate:           end,
		Interval:          interval,
		Retry:             fastRetry,
	}
}

// runFetch executes fetchTickers for one coin and returns the emitted batches.
func runFetch(ctx context.Context, cl *client.Client, coinID string) ([][]*coinpaprika.TickerHistorical, error) {
	res := make(chan interface{})
	var mu sync.Mutex
	var emitted [][]*coinpaprika.TickerHistorical
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for item := range res {
			mu.Lock()
			emitted = append(emitted, item.([]*coinpaprika.TickerHistorical))
			mu.Unlock()
		}
	}()
	parent := &schema.Resource{Item: &coinpaprika.Coin{ID: &coinID}}
	err := fetchTickers(ctx, cl, parent, res)
	close(res)
	wg.Wait()
	return emitted, err
}

// assertTiling verifies that the served ranges exactly tile [start, end)
// without gaps or overlaps, i.e. no interval was skipped or produced twice.
func assertTiling(t *testing.T, ranges [][2]time.Time, start, end time.Time) {
	t.Helper()
	sort.Slice(ranges, func(i, j int) bool { return ranges[i][0].Before(ranges[j][0]) })
	cursor := start
	for _, r := range ranges {
		if !r[0].Equal(cursor) {
			t.Fatalf("gap or overlap at %s: next served range starts at %s (ranges: %v)", cursor, r[0], ranges)
		}
		cursor = r[1]
	}
	if !cursor.Equal(end) {
		t.Fatalf("ranges end at %s, expected %s (ranges: %v)", cursor, end, ranges)
	}
}

// assertMonotonicProgress verifies that every recorded SetKey for key moved
// progress forward or kept it, never backwards.
func assertMonotonicProgress(t *testing.T, be *sim.Backend, key string) {
	t.Helper()
	var prev time.Time
	for _, rec := range be.SetHistory {
		if rec.Key != key {
			continue
		}
		v, err := time.Parse(time.RFC3339, rec.Value)
		if err != nil {
			t.Fatalf("unparseable state value %q: %v", rec.Value, err)
		}
		if !prev.IsZero() && v.Before(prev) {
			t.Fatalf("state for %s regressed from %s to %s", key, prev, v)
		}
		prev = v
	}
}

// Normal resume: a second run continues from the saved position and does not
// re-fetch already confirmed ranges.
func TestTickersResumeAfterSuccess(t *testing.T) {
	start := testBase
	mid := start.Add(2000 * time.Minute)
	end := start.Add(3000 * time.Minute)

	ts := &sim.TickersService{}
	be := sim.NewBackend()
	cl := newTestClient(ts, be, start, mid, "1m")

	if _, err := runFetch(context.Background(), cl, "btc-bitcoin"); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != mid.Format(time.RFC3339) {
		t.Fatalf("state after first run = %s, want %s", got, mid)
	}
	assertTiling(t, ts.ServedRanges("btc-bitcoin"), start, mid)

	// Second run extends the window: only the missing tail may be fetched.
	ts.Reset()
	cl.EndDate = end
	if _, err := runFetch(context.Background(), cl, "btc-bitcoin"); err != nil {
		t.Fatalf("second run: %v", err)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != end.Format(time.RFC3339) {
		t.Fatalf("state after second run = %s, want %s", got, end)
	}
	assertTiling(t, ts.ServedRanges("btc-bitcoin"), mid, end)
	assertMonotonicProgress(t, be, stateKey("btc-bitcoin"))
}

// Failure rollback: when a partition request fails, progress must stay at the
// last confirmed partition; the rerun resumes at the failed partition and
// never re-produces confirmed ranges.
func TestTickersFailureDoesNotAdvanceProgress(t *testing.T) {
	start := testBase
	end := start.Add(3000 * time.Minute)
	failAt := start.Add(1000 * time.Minute) // second partition

	ts := &sim.TickersService{
		Hook: func(c sim.Call) error {
			if c.Start.Equal(failAt) {
				return fmt.Errorf("simulated API outage")
			}
			return nil
		},
	}
	be := sim.NewBackend()
	cl := newTestClient(ts, be, start, end, "1m")

	emitted, err := runFetch(context.Background(), cl, "btc-bitcoin")
	if err == nil {
		t.Fatal("expected error from failing partition")
	}
	if len(emitted) != 1 {
		t.Fatalf("expected 1 emitted partition before failure, got %d", len(emitted))
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != failAt.Format(time.RFC3339) {
		t.Fatalf("state advanced past failed partition: %s, want %s", got, failAt)
	}

	// Fix the API and rerun: only the failed partition and the tail are
	// fetched; the first partition is not produced again.
	ts.Hook = nil
	emitted, err = runFetch(context.Background(), cl, "btc-bitcoin")
	if err != nil {
		t.Fatalf("rerun: %v", err)
	}
	if len(emitted) != 2 {
		t.Fatalf("expected 2 emitted partitions on rerun, got %d", len(emitted))
	}
	assertTiling(t, ts.ServedRanges("btc-bitcoin"), start, end)
	if got := be.Value(stateKey("btc-bitcoin")); got != end.Format(time.RFC3339) {
		t.Fatalf("state after rerun = %s, want %s", got, end)
	}
	assertMonotonicProgress(t, be, stateKey("btc-bitcoin"))
}

// cancelOnFirstSet commits the first SetKey and then cancels the context,
// simulating a cancellation that lands right after a partition is confirmed.
type cancelOnFirstSet struct {
	*sim.Backend
	cancel context.CancelFunc
	once   sync.Once
}

func (b *cancelOnFirstSet) SetKey(ctx context.Context, key, value string) error {
	err := b.Backend.SetKey(ctx, key, value)
	b.once.Do(b.cancel)
	return err
}

// Cancellation: the sync stops issuing requests promptly and keeps resumable
// state; a later run continues from the confirmed position.
func TestTickersCancelStopsAndResumes(t *testing.T) {
	start := testBase
	end := start.Add(3000 * time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ts := &sim.TickersService{}
	be := &cancelOnFirstSet{Backend: sim.NewBackend(), cancel: cancel}
	cl := newTestClient(ts, be, start, end, "1m")

	begin := time.Now()
	_, err := runFetch(ctx, cl, "btc-bitcoin")
	elapsed := time.Since(begin)
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if calls := len(ts.Calls()); calls != 1 {
		t.Fatalf("requests continued after cancellation: %d calls", calls)
	}
	if elapsed > time.Second {
		t.Fatalf("sync did not stop promptly after cancel: %s", elapsed)
	}
	wantState := start.Add(1000 * time.Minute)
	if got := be.Value(stateKey("btc-bitcoin")); got != wantState.Format(time.RFC3339) {
		t.Fatalf("state after cancel = %s, want %s", got, wantState)
	}

	// Resume with a fresh context: remaining partitions are fetched, the
	// confirmed one is not repeated.
	ts.Hook = nil
	ts.Reset()
	if _, err := runFetch(context.Background(), cl, "btc-bitcoin"); err != nil {
		t.Fatalf("resume run: %v", err)
	}
	assertTiling(t, ts.ServedRanges("btc-bitcoin"), wantState, end)
	if got := be.Value(stateKey("btc-bitcoin")); got != end.Format(time.RFC3339) {
		t.Fatalf("state after resume = %s, want %s", got, end)
	}
}

// Rate limiting: 429 responses are retried with backoff and the sync recovers
// within budget instead of failing.
func TestTickersRateLimitRetryRecovers(t *testing.T) {
	start := testBase
	end := start.Add(1000 * time.Minute) // single partition

	var mu sync.Mutex
	failuresLeft := 3
	ts := &sim.TickersService{
		Hook: func(sim.Call) error {
			mu.Lock()
			defer mu.Unlock()
			if failuresLeft > 0 {
				failuresLeft--
				return client.NewStatusError(429, "rate limit exceeded")
			}
			return nil
		},
	}
	be := sim.NewBackend()
	cl := newTestClient(ts, be, start, end, "1m")
	cl.Retry = client.RetryConfig{
		InitialInterval: 50 * time.Millisecond,
		MaxInterval:     200 * time.Millisecond,
		Multiplier:      2,
		MaxElapsedTime:  5 * time.Second,
	}

	begin := time.Now()
	emitted, err := runFetch(context.Background(), cl, "btc-bitcoin")
	elapsed := time.Since(begin)
	if err != nil {
		t.Fatalf("expected retry to recover, got %v", err)
	}
	if len(emitted) != 1 {
		t.Fatalf("expected 1 emitted partition, got %d", len(emitted))
	}
	if calls := len(ts.Calls()); calls != 4 {
		t.Fatalf("expected 4 attempts (3x429 + success), got %d", calls)
	}
	if elapsed > 8*time.Second {
		t.Fatalf("retry recovery took too long: %s", elapsed)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != end.Format(time.RFC3339) {
		t.Fatalf("state = %s, want %s", got, end)
	}
}

// Persistent rate limiting exhausts the budget and fails fast instead of
// waiting forever; state is not advanced.
func TestTickersRateLimitBudgetExhausted(t *testing.T) {
	start := testBase
	end := start.Add(1000 * time.Minute)

	ts := &sim.TickersService{
		Hook: func(sim.Call) error {
			return client.NewStatusError(429, "rate limit exceeded")
		},
	}
	be := sim.NewBackend()
	cl := newTestClient(ts, be, start, end, "1m")
	cl.Retry = client.RetryConfig{
		InitialInterval: 20 * time.Millisecond,
		MaxInterval:     50 * time.Millisecond,
		Multiplier:      2,
		MaxElapsedTime:  300 * time.Millisecond,
	}

	begin := time.Now()
	_, err := runFetch(context.Background(), cl, "btc-bitcoin")
	elapsed := time.Since(begin)
	if err == nil {
		t.Fatal("expected budget exhaustion error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("did not fail within budget: %s", elapsed)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != "" {
		t.Fatalf("state advanced despite all requests failing: %s", got)
	}
}

// Concurrency: 8 coins syncing in parallel against one backend must not
// overwrite each other's progress, even with rate limiting mixed in.
func TestTickersConcurrentCoins(t *testing.T) {
	const numCoins = 8
	start := testBase
	end := start.Add(3000 * time.Minute)

	var mu sync.Mutex
	callCount := 0
	ts := &sim.TickersService{
		Hook: func(sim.Call) error {
			mu.Lock()
			defer mu.Unlock()
			callCount++
			if callCount%5 == 0 { // inject intermittent rate limiting
				return client.NewStatusError(429, "rate limit exceeded")
			}
			return nil
		},
	}
	be := sim.NewBackend()

	var wg sync.WaitGroup
	errs := make(chan error, numCoins)
	for i := 0; i < numCoins; i++ {
		coinID := fmt.Sprintf("coin-%d", i)
		cl := newTestClient(ts, be, start, end, "1m")
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := runFetch(context.Background(), cl, coinID); err != nil {
				errs <- fmt.Errorf("%s: %w", coinID, err)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	for i := 0; i < numCoins; i++ {
		coinID := fmt.Sprintf("coin-%d", i)
		key := stateKey(coinID)
		if got := be.Value(key); got != end.Format(time.RFC3339) {
			t.Fatalf("state for %s = %s, want %s", coinID, got, end)
		}
		assertTiling(t, ts.ServedRanges(coinID), start, end)
		assertMonotonicProgress(t, be, key)
	}
}

// Percentile returns the p-th percentile (0-100) of durations.
func percentile(d []time.Duration, p float64) time.Duration {
	sorted := append([]time.Duration(nil), d...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int((p / 100 * float64(len(sorted))) + 0.5)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// Performance: full sync of one coin over 30 days at 1h granularity through
// the real scheduler. P95 must stay within 3s without rate limiting and
// within 8s when retries recover from injected 429s.
func TestTickersSyncPerformance(t *testing.T) {
	const runs = 20
	start := testBase
	end := start.Add(30 * 24 * time.Hour) // 30 days, 720 hourly points

	table := CoinsTable()
	tables := schema.Tables{table}
	if err := transformers.TransformTables(tables); err != nil {
		t.Fatal(err)
	}
	logger := zerolog.Nop()

	syncOnce := func(ts *sim.TickersService, retry client.RetryConfig) time.Duration {
		cl := &client.Client{
			CoinpaprikaClient: client.CoinpaprikaServices{
				Coins:   &sim.CoinsService{IDs: []string{"btc-bitcoin"}},
				Tickers: ts,
			},
			Backend:   sim.NewBackend(),
			StartDate: start,
			EndDate:   end,
			Interval:  "1h",
			Retry:     retry,
		}
		sched := scheduler.NewScheduler(scheduler.WithLogger(logger))
		begin := time.Now()
		if _, err := sched.SyncAll(context.Background(), cl, tables); err != nil {
			t.Fatalf("sync: %v", err)
		}
		return time.Since(begin)
	}

	t.Run("clean", func(t *testing.T) {
		durations := make([]time.Duration, 0, runs)
		for i := 0; i < runs; i++ {
			durations = append(durations, syncOnce(&sim.TickersService{Latency: time.Millisecond}, fastRetry))
		}
		if p95 := percentile(durations, 95); p95 > 3*time.Second {
			t.Fatalf("clean sync P95 = %s, want <= 3s (durations: %v)", p95, durations)
		} else {
			t.Logf("clean sync P95 = %s", p95)
		}
	})

	t.Run("rate-limited", func(t *testing.T) {
		retry := client.RetryConfig{
			InitialInterval: 100 * time.Millisecond,
			MaxInterval:     500 * time.Millisecond,
			Multiplier:      2,
			MaxElapsedTime:  6 * time.Second,
		}
		durations := make([]time.Duration, 0, runs)
		for i := 0; i < runs; i++ {
			var mu sync.Mutex
			failuresLeft := 3
			ts := &sim.TickersService{
				Latency: time.Millisecond,
				Hook: func(sim.Call) error {
					mu.Lock()
					defer mu.Unlock()
					if failuresLeft > 0 {
						failuresLeft--
						return client.NewStatusError(429, "rate limit exceeded")
					}
					return nil
				},
			}
			durations = append(durations, syncOnce(ts, retry))
		}
		if p95 := percentile(durations, 95); p95 > 8*time.Second {
			t.Fatalf("rate-limited sync P95 = %s, want <= 8s (durations: %v)", p95, durations)
		} else {
			t.Logf("rate-limited sync P95 = %s", p95)
		}
	})
}
