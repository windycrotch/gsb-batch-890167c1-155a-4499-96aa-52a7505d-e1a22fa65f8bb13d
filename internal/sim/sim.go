// Package sim provides a local, in-process simulation of the Coinpaprika API
// and of the CloudQuery state backend. It is used by the incremental-sync
// tests and by the runnable example under examples/local-sync to reproduce
// rate limiting, failures, cancellation and concurrent syncs without network
// access.
package sim

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/coinpaprika/coinpaprika-api-go-client/v2/coinpaprika"
	"github.com/coinpaprika/cq-source-coinpaprika/client"
)

// Backend is a thread-safe in-memory implementation of state.Client.
// It records every SetKey call so tests can assert that progress per key
// never regresses, even under concurrency.
type Backend struct {
	mu         sync.Mutex
	kv         map[string]string
	SetHistory []SetRecord
}

type SetRecord struct {
	Key   string
	Value string
}

func NewBackend() *Backend {
	return &Backend{kv: make(map[string]string)}
}

func (b *Backend) GetKey(_ context.Context, key string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.kv[key], nil
}

func (b *Backend) SetKey(_ context.Context, key, value string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.kv[key] = value
	b.SetHistory = append(b.SetHistory, SetRecord{Key: key, Value: value})
	return nil
}

func (b *Backend) Flush(_ context.Context) error { return nil }

// Value returns the current value stored for key.
func (b *Backend) Value(key string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.kv[key]
}

// Call describes one simulated API request.
type Call struct {
	CoinID     string
	Start, End time.Time
	// Err is the error the simulator returned for this call, if any.
	Err error
}

// TickersService simulates the Coinpaprika historical-tickers endpoint.
// It is safe for concurrent use.
type TickersService struct {
	mu sync.Mutex
	// Latency simulates per-request server latency.
	Latency time.Duration
	// Hook, when set, runs before a request is served. Returning a non-nil
	// error fails the request (use client.NewStatusError(429, ...) to
	// simulate rate limiting). The call is recorded either way.
	Hook  func(Call) error
	calls []Call
}

func (s *TickersService) GetHistoricalTickersByID(coinID string, options *coinpaprika.TickersHistoricalOptions) ([]*coinpaprika.TickerHistorical, error) {
	call := Call{CoinID: coinID, Start: options.Start, End: options.End}
	s.mu.Lock()
	hook := s.Hook
	latency := s.Latency
	s.mu.Unlock()

	if hook != nil {
		call.Err = hook(call)
	}
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
	if call.Err != nil {
		return nil, call.Err
	}
	if latency > 0 {
		time.Sleep(latency)
	}
	return generateTickers(options.Start, options.End, options.Interval), nil
}

// Calls returns a copy of all recorded requests (served and failed).
func (s *TickersService) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Call(nil), s.calls...)
}

// ServedRanges returns the [start, end) ranges that were successfully served
// for a coin, in request order.
func (s *TickersService) ServedRanges(coinID string) [][2]time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ranges [][2]time.Time
	for _, c := range s.calls {
		if c.CoinID == coinID && c.Err == nil {
			ranges = append(ranges, [2]time.Time{c.Start, c.End})
		}
	}
	return ranges
}

// Reset clears the recorded calls (fault hooks stay in place).
func (s *TickersService) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = nil
}

// generateTickers produces one data point per interval step in [start, end).
func generateTickers(start, end time.Time, interval string) []*coinpaprika.TickerHistorical {
	d, err := client.WithCustomDurations(time.ParseDuration)(interval)
	if err != nil || d <= 0 {
		d = time.Hour
	}
	var out []*coinpaprika.TickerHistorical
	for ts := start; ts.Before(end); ts = ts.Add(d) {
		t := ts
		price := 100.0
		out = append(out, &coinpaprika.TickerHistorical{
			Timestamp: &t,
			Price:     &price,
		})
	}
	return out
}

// CoinsService simulates the Coinpaprika coins endpoint, returning one coin
// per configured ID.
type CoinsService struct {
	IDs []string
}

func (c *CoinsService) List() ([]*coinpaprika.Coin, error) {
	coins := make([]*coinpaprika.Coin, 0, len(c.IDs))
	for _, id := range c.IDs {
		id := id
		name := id
		symbol := id
		coins = append(coins, &coinpaprika.Coin{
			ID:       &id,
			Name:     &name,
			Symbol:   &symbol,
			IsActive: boolPtr(true),
		})
	}
	return coins, nil
}

func boolPtr(b bool) *bool { return &b }

// CoinIDs generates n coin IDs like "coin-0".
func CoinIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("coin-%d", i)
	}
	return ids
}
