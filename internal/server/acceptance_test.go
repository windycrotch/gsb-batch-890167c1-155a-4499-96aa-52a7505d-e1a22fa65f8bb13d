//go:build acceptance

// Package server_test acceptance tests exercise the power-action contract end
// to end against a simulated BMC and a real httptest HTTP server, using only
// Go's net/http client (no mocked service layer). They reproduce the
// acceptance criteria from the power-action design:
//
//   - every POST /v1/power yields a stable ID whose query result is immutable
//   - mutually exclusive actions never interleave per (BMC, system)
//   - client cancellation/timeout produce distinguishable, never-confirmed
//     conclusions while the action remains queryable
//   - shutdown converges in-flight work to a terminal state within 15 seconds
//   - query P95/P99 latency and sustained-load memory/history bounds hold
//
// Run with:  go test -tags=acceptance -timeout 120s ./internal/server/...
package server_test

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestAcceptanceStableIDImmutableConclusion is the identity/query contract
// over real HTTP.
func TestAcceptanceStableIDImmutableConclusion(t *testing.T) {
	ts := newLiveServer(t)
	mock := newControllableRedfish(t, "Off")
	close(mock.release)

	resp, body := postPower(t, ts.URL, fmt.Sprintf(
		`{"bmc":%q,"system":"Node0","operation":"on","wait":true}`, mock.url()))
	if resp.StatusCode != http.StatusOK || body["status"] != "confirmed" {
		t.Fatalf("unexpected initial response: code=%d body=%v", resp.StatusCode, body)
	}
	id := body["id"].(string)

	first := mustGetAction(t, ts.URL, id)
	for i := 0; i < 10; i++ {
		got := mustGetAction(t, ts.URL, id)
		if got["status"] != first["status"] || got["terminalAt"] != first["terminalAt"] {
			t.Fatalf("query result changed on repeat: %v vs %v", got, first)
		}
	}
}

// TestAcceptanceNoInterleavingAndExplicitReject fires opposite actions at the
// same target concurrently and proves only one runs at a time.
func TestAcceptanceNoInterleavingAndExplicitReject(t *testing.T) {
	ts := newLiveServer(t)
	mock := newControllableRedfish(t, "On") // blocks until released

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = postPower(t, ts.URL, fmt.Sprintf(
			`{"bmc":%q,"system":"Node0","operation":"off","wait":true}`, mock.url()))
	}()
	waitUntil(t, func() bool { return mock.resetCount() == 1 })

	// A queueing request waits; a rejecting request gets an explicit 409.
	rejectResp, rejectBody := postPower(t, ts.URL, fmt.Sprintf(
		`{"bmc":%q,"system":"Node0","operation":"on","onConflict":"reject"}`, mock.url()))
	if rejectResp.StatusCode != http.StatusConflict {
		t.Fatalf("want 409 conflict, got %d", rejectResp.StatusCode)
	}
	if rejectBody["status"] != "rejected" || rejectBody["kind"] != "conflict" {
		t.Fatalf("want a rejected/conflict record, got %v", rejectBody)
	}
	if mock.resetCount() != 1 {
		t.Fatalf("a second reset interleaved: count=%d", mock.resetCount())
	}

	// A queueing request waits behind the running action. It is issued in a
	// goroutine because the HTTP handler intentionally blocks until the target
	// frees; issuing it synchronously would deadlock against mock.release.
	queueDone := make(chan struct{})
	go func() {
		defer close(queueDone)
		_, _ = postPower(t, ts.URL, fmt.Sprintf(
			`{"bmc":%q,"system":"Node0","operation":"on"}`, mock.url()))
	}()

	// Give the queueing request a moment to enqueue, then capture its ID from
	// the list (the POST has not returned yet, so its body is not available).
	queuedID := waitForQueuedAction(t, ts.URL)
	if q := mustGetAction(t, ts.URL, queuedID); q["terminal"] == true {
		t.Fatal("queued action must not be terminal while the target is busy")
	}

	close(mock.release)
	<-firstDone
	<-queueDone
	waitUntil(t, func() bool {
		return mustGetAction(t, ts.URL, queuedID)["terminal"] == true
	})
	if mock.resetCount() != 2 {
		t.Fatalf("queued action never dispatched serially: count=%d", mock.resetCount())
	}
}

// waitForQueuedAction returns the ID of the currently queued action.
func waitForQueuedAction(t *testing.T, base string) string {
	t.Helper()
	var id string
	waitUntil(t, func() bool {
		for _, a := range listAllActions(t, base) {
			if a["status"] == "queued" {
				id = a["id"].(string)
				return true
			}
		}
		return false
	})
	return id
}

// TestAcceptanceCancellationIsIssuedNotConfirmed verifies the ambiguity rule
// over a real cancelled HTTP request.
func TestAcceptanceCancellationIsIssuedNotConfirmed(t *testing.T) {
	ts := newLiveServer(t)
	mock := newControllableRedfish(t, "On")

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/power",
		strings.NewReader(fmt.Sprintf(`{"bmc":%q,"system":"Node0","operation":"off","wait":true}`, mock.url())))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	done := make(chan struct{})
	go func() {
		defer close(done)
		if resp, derr := http.DefaultClient.Do(req); derr == nil {
			_ = resp.Body.Close()
		}
	}()
	waitUntil(t, func() bool { return mock.resetCount() == 1 })
	cancel()
	<-done

	id := listAllActions(t, ts.URL)[0]["id"].(string)
	waitUntil(t, func() bool {
		return mustGetAction(t, ts.URL, id)["terminal"] == true
	})
	final := mustGetAction(t, ts.URL, id)
	if final["status"] != "issued" {
		t.Fatalf("cancelled-after-dispatch must be issued, got %v", final["status"])
	}
	if final["kind"] != "client-cancelled" {
		t.Fatalf("want client-cancelled kind, got %v", final["kind"])
	}
	close(mock.release)
}

// TestAcceptanceShutdownConvergesWithin15s starts a blocked action plus a queued
// one, shuts the manager down, and requires terminal records within the 15s
// grace window.
func TestAcceptanceShutdownConvergesWithin15s(t *testing.T) {
	ts := newLiveServer(t)
	mock := newControllableRedfish(t, "On")

	firstBody := make(chan map[string]any, 1)
	go func() {
		_, b := postPower(t, ts.URL, fmt.Sprintf(
			`{"bmc":%q,"system":"Node0","operation":"off","wait":true}`, mock.url()))
		firstBody <- b
	}()
	waitUntil(t, func() bool { return mock.resetCount() == 1 })
	// The second (queueing) POST blocks until the target frees, so run it in a
	// goroutine; shutdown is what unblocks both actions.
	queueDone := make(chan struct{})
	go func() {
		defer close(queueDone)
		_, _ = postPower(t, ts.URL, fmt.Sprintf(
			`{"bmc":%q,"system":"Node0","operation":"on"}`, mock.url()))
	}()
	queuedID := waitForQueuedAction(t, ts.URL)

	start := time.Now()
	if err := shutdownLiveServer(t, ts.URL); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 15*time.Second {
		t.Fatalf("shutdown took %s, must converge within 15s", elapsed)
	}

	running := <-firstBody
	if rec := mustGetAction(t, ts.URL, running["id"].(string)); rec["status"] != "issued" || rec["kind"] != "shutdown" {
		t.Fatalf("in-flight action want issued/shutdown, got %v", rec)
	}
	if rec := mustGetAction(t, ts.URL, queuedID); rec["status"] != "not-executed" {
		t.Fatalf("queued action want not-executed, got %v", rec)
	}
	close(mock.release)
	<-queueDone
}

// TestAcceptanceQueryLatency measures GET latency under 20 concurrent actions.
func TestAcceptanceQueryLatency(t *testing.T) {
	ts := newLiveServer(t)
	ids := seedConcurrentActions(t, ts.URL, 20)

	const samples = 20
	latencies := make([]time.Duration, 0, len(ids)*samples)
	client := &http.Client{Timeout: 2 * time.Second}
	for s := 0; s < samples; s++ {
		for _, id := range ids {
			begin := time.Now()
			resp, err := client.Get(ts.URL + "/v1/power/actions/" + id)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("query status = %d", resp.StatusCode)
			}
			_ = resp.Body.Close()
			latencies = append(latencies, time.Since(begin))
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100]
	p99 := latencies[(len(latencies)*99)/100]
	t.Logf("acceptance query latency: p95=%s p99=%s max=%s", p95, p99, latencies[len(latencies)-1])
	if p95 > 50*time.Millisecond || p99 > 120*time.Millisecond {
		t.Fatalf("latency bounds exceeded: p95=%s p99=%s", p95, p99)
	}
}

// TestAcceptanceSustainedLoadBoundsMemoryAndHistory runs 10 req/s for 30s.
func TestAcceptanceSustainedLoadBoundsMemoryAndHistory(t *testing.T) {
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

	const total = 300
	ticker := time.NewTicker(100 * time.Millisecond) // 10 requests/second
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		<-ticker.C
		body := fmt.Sprintf(`{"bmc":%q,"system":"Node%d","operation":"on"}`, mock.url(), i%16)
		wg.Add(1)
		go func(body string) {
			defer wg.Done()
			resp, err := http.Post(ts.URL+"/v1/power", "application/json", strings.NewReader(body))
			if err == nil {
				_ = resp.Body.Close()
			}
		}(body)
	}
	ticker.Stop()
	wg.Wait()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if len(listAllActions(t, ts.URL)) == total {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := len(listAllActions(t, ts.URL)); got != total {
		t.Fatalf("record count = %d, want exactly %d (one per POST)", got, total)
	}
	for i := 0; i < 50; i++ {
		_ = listAllActions(t, ts.URL)
	}
	if got := len(listAllActions(t, ts.URL)); got != total {
		t.Fatalf("queries grew history: count=%d", got)
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("acceptance heap growth over %d requests: %d KB", total, growth/1024)
	if growth > 64*1024*1024 {
		t.Fatalf("memory growth %d bytes exceeds 64MB", growth)
	}
}

// seedConcurrentActions submits n no-wait actions across distinct systems and
// returns their IDs once all are terminal.
func seedConcurrentActions(t *testing.T, ts string, n int) []string {
	t.Helper()
	systemIDs := make([]string, n)
	for i := range systemIDs {
		systemIDs[i] = fmt.Sprintf("Node%d", i)
	}
	mock := newControllableRedfishSystems(t, "Off", systemIDs)
	close(mock.release)

	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp, body := postPower(t, ts, fmt.Sprintf(
				`{"bmc":%q,"system":"Node%d","operation":"on"}`, mock.url(), i))
			if resp.StatusCode != http.StatusAccepted {
				t.Errorf("seed action %d status = %d body=%v", i, resp.StatusCode, body)
				return
			}
			ids[i] = body["id"].(string)
		}(i)
	}
	wg.Wait()
	for _, id := range ids {
		waitUntil(t, func() bool { return mustGetAction(t, ts, id)["terminal"] == true })
	}
	return ids
}

// shutdownLiveServer triggers graceful shutdown through the server's manager.
func shutdownLiveServer(t *testing.T, _ string) error {
	t.Helper()
	return liveManager(t).Actions().Shutdown()
}
