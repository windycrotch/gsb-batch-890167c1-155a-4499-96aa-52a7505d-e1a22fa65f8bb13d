// Command local-sync is a self-contained, repeatable local sample for the
// incremental coinpaprika sync. It runs against an in-process simulation of
// the Coinpaprika API (no network, no credentials) and an in-memory state
// backend, and verifies the sync invariants:
//
//  1. normal resume        - a rerun continues from the saved position
//  2. failure rollback     - a failed partition never advances progress
//  3. cancel recovery      - cancellation stops fast and stays resumable
//  4. concurrent writes    - 8 coins in parallel never clobber each other
//  5. performance          - 30d/1h full sync P95 <= 3s, <= 8s with 429s
//
// Run with: go run ./examples/local-sync
package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/cloudquery/plugin-sdk/v4/scheduler"
	"github.com/cloudquery/plugin-sdk/v4/schema"
	"github.com/cloudquery/plugin-sdk/v4/state"
	"github.com/cloudquery/plugin-sdk/v4/transformers"
	"github.com/coinpaprika/cq-source-coinpaprika/client"
	"github.com/coinpaprika/cq-source-coinpaprika/internal/sim"
	"github.com/coinpaprika/cq-source-coinpaprika/resources/services/coins"
	"github.com/rs/zerolog"
)

var base = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

var retry = client.RetryConfig{
	InitialInterval: 20 * time.Millisecond,
	MaxInterval:     100 * time.Millisecond,
	Multiplier:      2,
	MaxElapsedTime:  5 * time.Second,
}

func main() {
	failures := 0
	run := func(name string, fn func() error) {
		begin := time.Now()
		err := fn()
		status := "PASS"
		if err != nil {
			status = "FAIL"
			failures++
		}
		fmt.Printf("[%s] %-28s %s\n", status, name, time.Since(begin).Round(time.Millisecond))
		if err != nil {
			fmt.Printf("       %v\n", err)
		}
	}

	run("normal resume", scenarioResume)
	run("failure rollback", scenarioFailure)
	run("cancel recovery", scenarioCancel)
	run("concurrent writes (8 coins)", scenarioConcurrent)
	run("performance P95", scenarioPerf)

	if failures > 0 {
		fmt.Printf("\n%d scenario(s) failed\n", failures)
		os.Exit(1)
	}
	fmt.Println("\nall scenarios passed")
}

func tickersTables() schema.Tables {
	tables := schema.Tables{coins.CoinsTable()}
	if err := transformers.TransformTables(tables); err != nil {
		panic(err)
	}
	return tables
}

func syncOnce(ctx context.Context, ts *sim.TickersService, be state.Client, coinIDs []string, start, end time.Time, interval string, concurrency int) error {
	cl := &client.Client{
		CoinpaprikaClient: client.CoinpaprikaServices{
			Coins:   &sim.CoinsService{IDs: coinIDs},
			Tickers: ts,
		},
		Backend:   be,
		StartDate: start,
		EndDate:   end,
		Interval:  interval,
		Retry:     retry,
	}
	sched := scheduler.NewScheduler(
		scheduler.WithLogger(zerolog.Nop()),
		scheduler.WithConcurrency(concurrency),
	)
	_, err := sched.SyncAll(ctx, cl, tickersTables())
	return err
}

func stateKey(coinID string) string { return "tickers_" + coinID }

// checkTiling verifies the served ranges tile [start, end) with no gaps or
// overlaps: nothing skipped, nothing produced twice.
func checkTiling(ranges [][2]time.Time, start, end time.Time) error {
	sort.Slice(ranges, func(i, j int) bool { return ranges[i][0].Before(ranges[j][0]) })
	cursor := start
	for _, r := range ranges {
		if !r[0].Equal(cursor) {
			return fmt.Errorf("gap/overlap at %s: next served range starts %s", cursor, r[0])
		}
		cursor = r[1]
	}
	if !cursor.Equal(end) {
		return fmt.Errorf("ranges end at %s, want %s", cursor, end)
	}
	return nil
}

// checkMonotonic verifies the recorded state writes for key never regress.
func checkMonotonic(be *sim.Backend, key string) error {
	var prev time.Time
	for _, rec := range be.SetHistory {
		if rec.Key != key {
			continue
		}
		v, err := time.Parse(time.RFC3339, rec.Value)
		if err != nil {
			return err
		}
		if !prev.IsZero() && v.Before(prev) {
			return fmt.Errorf("state for %s regressed %s -> %s", key, prev, v)
		}
		prev = v
	}
	return nil
}

// Scenario 1: a rerun continues from the saved position and does not
// re-fetch confirmed ranges.
func scenarioResume() error {
	start, mid, end := base, base.Add(2000*time.Hour), base.Add(3000*time.Hour)
	ts := &sim.TickersService{}
	be := sim.NewBackend()
	ctx := context.Background()

	if err := syncOnce(ctx, ts, be, []string{"btc-bitcoin"}, start, mid, "1h", 1); err != nil {
		return fmt.Errorf("run 1: %w", err)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != mid.Format(time.RFC3339) {
		return fmt.Errorf("state after run 1 = %s, want %s", got, mid)
	}

	ts.Reset()
	if err := syncOnce(ctx, ts, be, []string{"btc-bitcoin"}, start, end, "1h", 1); err != nil {
		return fmt.Errorf("run 2: %w", err)
	}
	if err := checkTiling(ts.ServedRanges("btc-bitcoin"), mid, end); err != nil {
		return fmt.Errorf("run 2 re-fetched or skipped ranges: %w", err)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != end.Format(time.RFC3339) {
		return fmt.Errorf("state after run 2 = %s, want %s", got, end)
	}
	fmt.Printf("       run 2 fetched only the missing tail [%s, %s)\n", mid, end)
	return checkMonotonic(be, stateKey("btc-bitcoin"))
}

// Scenario 2: a failing partition stops progress at the last confirmed
// partition; the rerun resumes there without re-producing confirmed ranges.
func scenarioFailure() error {
	start, end := base, base.Add(3000*time.Hour)
	failAt := base.Add(1000 * time.Hour)

	ts := &sim.TickersService{
		Hook: func(c sim.Call) error {
			if c.Start.Equal(failAt) {
				return fmt.Errorf("simulated API outage")
			}
			return nil
		},
	}
	be := sim.NewBackend()
	ctx := context.Background()

	// Note: the SDK scheduler reports resolver errors via metrics/logs rather
	// than failing the whole sync, so the invariant is checked on the state.
	_ = syncOnce(ctx, ts, be, []string{"btc-bitcoin"}, start, end, "1h", 1)
	if got := be.Value(stateKey("btc-bitcoin")); got != failAt.Format(time.RFC3339) {
		return fmt.Errorf("state advanced past failed partition: %s, want %s", got, failAt)
	}
	if err := checkTiling(ts.ServedRanges("btc-bitcoin"), start, failAt); err != nil {
		return fmt.Errorf("run 1 produced unconfirmed ranges: %w", err)
	}
	fmt.Printf("       run 1 failed as injected; progress held at %s\n", failAt)

	ts.Hook = nil
	if err := syncOnce(ctx, ts, be, []string{"btc-bitcoin"}, start, end, "1h", 1); err != nil {
		return fmt.Errorf("run 2: %w", err)
	}
	if err := checkTiling(ts.ServedRanges("btc-bitcoin"), start, end); err != nil {
		return fmt.Errorf("after recovery: %w", err)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != end.Format(time.RFC3339) {
		return fmt.Errorf("state after recovery = %s, want %s", got, end)
	}
	return checkMonotonic(be, stateKey("btc-bitcoin"))
}

// cancelOnFirstSet commits the first state write and then cancels.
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

// Scenario 3: cancellation stops new requests promptly and keeps resumable
// state; a later run finishes the remaining range.
func scenarioCancel() error {
	start, end := base, base.Add(3000*time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ts := &sim.TickersService{}
	be := &cancelOnFirstSet{Backend: sim.NewBackend(), cancel: cancel}

	begin := time.Now()
	_ = syncOnce(ctx, ts, be, []string{"btc-bitcoin"}, start, end, "1h", 1)
	elapsed := time.Since(begin)

	wantState := base.Add(1000 * time.Hour)
	if got := be.Value(stateKey("btc-bitcoin")); got != wantState.Format(time.RFC3339) {
		return fmt.Errorf("state after cancel = %q, want %s", got, wantState)
	}
	if calls := len(ts.Calls()); calls != 1 {
		return fmt.Errorf("requests continued after cancel: %d calls", calls)
	}
	if elapsed > 2*time.Second {
		return fmt.Errorf("sync did not stop promptly: %s", elapsed)
	}
	fmt.Printf("       cancelled after 1 partition in %s; resuming\n", elapsed.Round(time.Millisecond))

	ts.Reset()
	if err := syncOnce(context.Background(), ts, be, []string{"btc-bitcoin"}, start, end, "1h", 1); err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	if err := checkTiling(ts.ServedRanges("btc-bitcoin"), wantState, end); err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	if got := be.Value(stateKey("btc-bitcoin")); got != end.Format(time.RFC3339) {
		return fmt.Errorf("state after resume = %s, want %s", got, end)
	}
	return checkMonotonic(be.Backend, stateKey("btc-bitcoin"))
}

// Scenario 4: 8 coins synced concurrently with intermittent 429s must not
// overwrite each other's progress.
func scenarioConcurrent() error {
	const numCoins = 8
	start, end := base, base.Add(3000*time.Hour)

	var mu sync.Mutex
	callCount := 0
	ts := &sim.TickersService{
		Hook: func(sim.Call) error {
			mu.Lock()
			defer mu.Unlock()
			callCount++
			if callCount%5 == 0 {
				return client.NewStatusError(429, "rate limit exceeded")
			}
			return nil
		},
	}
	be := sim.NewBackend()

	if err := syncOnce(context.Background(), ts, be, sim.CoinIDs(numCoins), start, end, "1h", numCoins); err != nil {
		return fmt.Errorf("sync: %w", err)
	}
	for _, id := range sim.CoinIDs(numCoins) {
		if got := be.Value(stateKey(id)); got != end.Format(time.RFC3339) {
			return fmt.Errorf("state for %s = %s, want %s", id, got, end)
		}
		if err := checkTiling(ts.ServedRanges(id), start, end); err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
		if err := checkMonotonic(be, stateKey(id)); err != nil {
			return err
		}
	}
	fmt.Printf("       %d coins x 3 partitions, %d API calls (incl. 429 retries), all states at %s\n",
		numCoins, len(ts.Calls()), end)
	return nil
}

// Scenario 5: full sync of one coin over 30 days at 1h granularity.
// P95 <= 3s clean, P95 <= 8s with injected 429 rate limiting.
func scenarioPerf() error {
	const runs = 10
	start, end := base, base.Add(30*24*time.Hour)

	p95 := func(d []time.Duration) time.Duration {
		sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
		return d[int(float64(len(d))*0.95+0.5)-1]
	}

	clean := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		ts := &sim.TickersService{Latency: time.Millisecond}
		begin := time.Now()
		if err := syncOnce(context.Background(), ts, sim.NewBackend(), []string{"btc-bitcoin"}, start, end, "1h", 1); err != nil {
			return err
		}
		clean = append(clean, time.Since(begin))
	}
	if p := p95(clean); p > 3*time.Second {
		return fmt.Errorf("clean sync P95 = %s, want <= 3s", p)
	} else {
		fmt.Printf("       clean 30d/1h sync P95 = %s (limit 3s)\n", p.Round(time.Millisecond))
	}

	limited := make([]time.Duration, 0, runs)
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
		begin := time.Now()
		if err := syncOnce(context.Background(), ts, sim.NewBackend(), []string{"btc-bitcoin"}, start, end, "1h", 1); err != nil {
			return fmt.Errorf("rate-limited run should recover via retry: %w", err)
		}
		limited = append(limited, time.Since(begin))
	}
	if p := p95(limited); p > 8*time.Second {
		return fmt.Errorf("rate-limited sync P95 = %s, want <= 8s", p)
	} else {
		fmt.Printf("       rate-limited sync P95 = %s (limit 8s)\n", p.Round(time.Millisecond))
	}
	return nil
}
