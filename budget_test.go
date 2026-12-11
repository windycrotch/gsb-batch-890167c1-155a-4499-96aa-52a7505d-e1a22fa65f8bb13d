package nebula

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestRetryBudgetClampsServerHints proves that a Retry-After hint far beyond
// the retry budget cannot stretch a call: the wait is clamped to the budget, so
// the call stops once the budget is spent and the final error is still the
// classified 503. Waits and attempts are therefore deterministic.
func TestRetryBudgetClampsServerHints(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":true,"message":"down"}`)
	}))
	defer srv.Close()
	c, err := New("key", WithBaseURL(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = c.Account.Get(context.Background())
	elapsed := time.Since(start)
	if !errors.Is(err, ErrServiceUnavailable) {
		t.Fatalf("want classified 503, got %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("Retry-After stretched the call to %v", elapsed)
	}
	// The first wait consumes the whole 500 ms default budget, so exactly two
	// attempts run: the initial one and one after the clamped wait.
	if got := calls.Load(); got != 2 {
		t.Fatalf("attempts=%d want 2 (budget spent after one clamped wait)", got)
	}
}

// TestRetryBudgetStopsWhenExhausted proves a call stops as soon as the retry
// budget is spent instead of sleeping further: with a tiny budget, only the
// first two attempts run and the last 429 is returned.
func TestRetryBudgetStopsWhenExhausted(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":true,"message":"slow down"}`)
	}))
	defer srv.Close()
	c, err := New("key",
		WithBaseURL(srv.URL),
		WithRetryPolicy(RetryPolicy{MaxAttempts: 5, BaseDelay: 10 * time.Millisecond, MaxDelay: time.Second, MaxElapsed: 30 * time.Millisecond}),
	)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = c.Account.Get(context.Background())
	elapsed := time.Since(start)
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("want classified 429, got %v", err)
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("budget not enforced: %v", elapsed)
	}
	if got := calls.Load(); got > 2 {
		t.Fatalf("attempts=%d, budget should stop after the first wait", got)
	}
}

// TestRetryDeadlineStillReported keeps the historical guarantee that a waiter
// interrupted by the overall timeout reports context.DeadlineExceeded.
func TestRetryDeadlineStillReported(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	c, err := New("key", WithBaseURL(srv.URL),
		WithTimeout(40*time.Millisecond),
		WithRetry(3, time.Millisecond, time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Account.Get(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost deadline: %v", err)
	}
}

// TestNonRetryableFailuresMakeOneRequest locks in the single-attempt contract
// for auth failures, validation failures, and POSTs.
func TestNonRetryableFailuresMakeOneRequest(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":true,"message":"bad key"}`)
	}))
	defer srv.Close()
	c, err := New("key", WithBaseURL(srv.URL), WithRetry(5, time.Millisecond, 10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := c.Account.Get(context.Background()); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("auth: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("auth made %d requests", got)
	}

	calls.Store(0)
	_, err = c.Social.Sentiment(context.Background(), &SentimentRequest{
		Asset:   &AssetRef{ID: "NVDA", Class: AssetClassEquity},
		Subject: &SubjectRef{ID: "s1"},
	})
	if !errors.Is(err, ErrValidation) {
		t.Fatalf("validation: %v", err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("validation reached network %d times", got)
	}

	calls.Store(0)
	if _, err := c.Agent.CreateChatCompletion(context.Background(), streamRequest()); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("post: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("POST retried: %d requests", got)
	}
}

// TestConcurrentRetryLatency mirrors the acceptance load: 50 in-flight calls
// against a stub that alternates 429 and 503. Every call must converge, the
// whole batch must finish within two seconds, and P95 must stay under 800ms.
func TestConcurrentRetryLatency(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1)%2 == 0 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
		} else {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_, _ = io.WriteString(w, `{"error":true,"message":"unavailable"}`)
	}))
	defer srv.Close()
	c, err := New("key", WithBaseURL(srv.URL))
	if err != nil {
		t.Fatal(err)
	}

	const workers = 50
	var wg sync.WaitGroup
	latencies := make([]time.Duration, workers)
	batch := time.Now()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start := time.Now()
			_, err := c.Account.Get(context.Background())
			latencies[i] = time.Since(start)
			if err == nil {
				t.Errorf("worker %d: expected the stub to fail", i)
			}
		}(i)
	}
	wg.Wait()
	total := time.Since(batch)
	if total > 2*time.Second {
		t.Fatalf("batch took %v", total)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(workers*95)/100-1]
	if p95 > 800*time.Millisecond {
		t.Fatalf("P95=%v exceeds 800ms", p95)
	}
}

// TestStreamCloseClosesChannelAndErr checks that an explicit Close (the user
// navigating away) closes the events channel promptly, surfaces a cancellation
// reason from Err, and stops consuming the upstream body.
func TestStreamCloseClosesChannelAndErr(t *testing.T) {
	upstreamDone := make(chan struct{})
	var reads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		for i := 0; i < 1000; i++ {
			if _, err := fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"); err != nil {
				close(upstreamDone)
				return
			}
			reads.Add(1)
			fl.Flush()
		}
		close(upstreamDone)
		<-r.Context().Done()
	}))
	defer srv.Close()
	c, err := New("key", WithBaseURL(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := c.Agent.StreamChatCompletion(context.Background(), streamRequest())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := <-stream.Events(); !ok {
		t.Fatal("expected at least one event")
	}
	start := time.Now()
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-stream.Events():
			if !ok {
				if time.Since(start) > time.Second {
					t.Fatalf("channel closed after %v", time.Since(start))
				}
				if !errors.Is(stream.Err(), context.Canceled) {
					t.Fatalf("Err=%v want context.Canceled", stream.Err())
				}
				return
			}
		case <-deadline:
			t.Fatal("events channel did not close within 1s of Close")
		}
	}
}

// TestStreamCancelClosesChannelAndErr covers caller-context cancellation: the
// channel closes promptly, Err reports context.Canceled, and the upstream
// handler observes the client going away (the connection is released).
func TestStreamCancelClosesChannelAndErr(t *testing.T) {
	handlerDone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n")
		fl.Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()
	c, err := New("key", WithBaseURL(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := c.Agent.StreamChatCompletion(ctx, streamRequest())
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, ok := <-stream.Events(); !ok {
		t.Fatal("expected one event")
	}
	cancel()
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-stream.Events():
			if !ok {
				if !errors.Is(stream.Err(), context.Canceled) {
					t.Fatalf("Err=%v want context.Canceled", stream.Err())
				}
				select {
				case <-handlerDone:
				case <-time.After(time.Second):
					t.Fatal("server never saw the connection close")
				}
				return
			}
		case <-deadline:
			t.Fatal("events channel did not close within 1s of cancellation")
		}
	}
}

// stubbornBody blocks in Read until Close, ignoring its context. It models a
// RoundTripper that does not propagate request cancellation: Close() must still
// release the stream.
type stubbornBody struct{ closed chan struct{} }

func (b *stubbornBody) Read([]byte) (int, error) {
	<-b.closed
	return 0, errors.New("body closed")
}

func (b *stubbornBody) Close() error {
	select {
	case <-b.closed:
	default:
		close(b.closed)
	}
	return nil
}

// TestStreamCloseUnblocksStubbornBody proves that Close releases a reader
// parked in a body read that does not watch the context, so no goroutine can
// stay blocked on an abandoned connection.
func TestStreamCloseUnblocksStubbornBody(t *testing.T) {
	body := &stubbornBody{closed: make(chan struct{})}
	c, err := New("k", WithHTTPClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       body,
			Request:    r,
		}, nil
	})}))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := c.Agent.StreamChatCompletion(context.Background(), streamRequest())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-stream.Events():
			if !ok {
				if !errors.Is(stream.Err(), context.Canceled) {
					t.Fatalf("Err=%v", stream.Err())
				}
				return
			}
		case <-deadline:
			t.Fatal("stubborn body: events channel did not close after Close")
		}
	}
}

// TestStreamRepeatedCancelNoLeak runs the cancel path 200 times and asserts the
// reader goroutines exit and resident heap stays flat.
func TestStreamRepeatedCancelNoLeak(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		for i := 0; i < 100; i++ {
			if _, err := io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"); err != nil {
				return
			}
			fl.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	c, err := New("key", WithBaseURL(srv.URL))
	if err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()
	var baseMem runtime.MemStats
	runtime.ReadMemStats(&baseMem)

	for i := 0; i < 200; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		stream, err := c.Agent.StreamChatCompletion(ctx, streamRequest())
		if err != nil {
			cancel()
			t.Fatalf("iteration %d: %v", i, err)
		}
		if _, ok := <-stream.Events(); !ok {
			cancel()
			t.Fatalf("iteration %d: no event", i)
		}
		cancel()
		stream.Close()
		for range stream.Events() {
		}
		if !errors.Is(stream.Err(), context.Canceled) {
			t.Fatalf("iteration %d: Err=%v", i, stream.Err())
		}
	}

	// Give the last reader goroutines a moment to unwind, then measure.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+8 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	runtime.GC()
	var endMem runtime.MemStats
	runtime.ReadMemStats(&endMem)
	leaked := runtime.NumGoroutine() - baseGoroutines
	if leaked > 8 {
		t.Fatalf("goroutines grew by %d", leaked)
	}
	if endMem.HeapInuse > baseMem.HeapInuse+8<<20 {
		t.Fatalf("heap grew by %d bytes", endMem.HeapInuse-baseMem.HeapInuse)
	}
}
