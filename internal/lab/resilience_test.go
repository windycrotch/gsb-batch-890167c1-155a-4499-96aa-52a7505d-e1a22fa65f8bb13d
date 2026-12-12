package lab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Balanov/equal/internal/cassette"
)

// upstreamFailureServer returns a proxy to a target that fails in the requested
// way, plus the recorder handler wired to a real cassette file.
func newRecordFixture(t *testing.T, upstream http.HandlerFunc, timeout time.Duration) (*httptest.Server, *cassette.Recorder, string, *RecordHandler) {
	t.Helper()
	target := httptest.NewServer(upstream)
	t.Cleanup(target.Close)
	parsed, err := url.Parse(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "capture.jsonl")
	recorder, err := cassette.NewRecorder(path, cassette.Header{Format: cassette.Format, CreatedAt: time.Now().UTC().Format(time.RFC3339), Target: target.URL}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = recorder.Close() })
	handler := NewRecord(RecordOptions{
		Target: parsed, Cassette: recorder, Redactions: cassette.DefaultRedactions,
		Client: HTTPClient(timeout), MaxBody: DefaultMaxBody,
	})
	proxy := httptest.NewServer(handler)
	t.Cleanup(proxy.Close)
	return proxy, recorder, path, handler
}

func TestRecordUpstreamTimeoutLeavesTraceableFailure(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	proxy, recorder, path, _ := newRecordFixture(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}, 120*time.Millisecond)

	response, err := http.Get(proxy.URL + "/slow")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusBadGateway {
		t.Fatalf("timeout surfaced as %d, want 502", response.StatusCode)
	}
	// A successful interaction after the failure must still get id 1.
	if _, err := recorder.Append(cassette.Entry{Request: cassette.Request{Method: "GET", URI: "/next"}, Response: cassette.Response{Status: 200}}); err != nil {
		t.Fatal(err)
	}
	if err := recorder.Close(); err != nil {
		t.Fatal(err)
	}

	_, entries, err := cassette.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	interactions, failures := cassette.InteractionCounts(entries)
	if failures != 1 || interactions != 1 {
		t.Fatalf("counts = %d interactions, %d failures", interactions, failures)
	}
	failed := cassette.Failures(entries)[0]
	if failed.Error.Kind != cassette.FailureUpstreamTimeout {
		t.Fatalf("failure kind = %q, want %q", failed.Error.Kind, cassette.FailureUpstreamTimeout)
	}
	if failed.Request.URI != "/slow" {
		t.Fatalf("failure lost the request: %+v", failed.Request)
	}
	if got := cassette.Interactions(entries)[0].ID; got != 1 {
		t.Fatalf("success after failure got id %d; the failure consumed an interaction number", got)
	}
}

func TestRecordUpstreamErrorStatusLeavesFailureNotInteraction(t *testing.T) {
	proxy, recorder, path, _ := newRecordFixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"upstream exploded"}`))
	}, 5*time.Second)

	response, err := http.Get(proxy.URL + "/broken")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusBadGateway || !strings.Contains(string(body), "upstream exploded") {
		t.Fatalf("caller did not receive the upstream answer: %d %s", response.StatusCode, body)
	}
	if _, err := recorder.Append(cassette.Entry{Request: cassette.Request{Method: "GET", URI: "/ok"}, Response: cassette.Response{Status: 200}}); err != nil {
		t.Fatal(err)
	}
	_ = recorder.Close()

	_, entries, err := cassette.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, failures := cassette.InteractionCounts(entries); failures != 1 {
		t.Fatalf("upstream 502 was not recorded as a failure")
	}
	failed := cassette.Failures(entries)[0]
	if failed.Error.Kind != cassette.FailureUpstreamError || !strings.Contains(failed.Error.Detail, "502") {
		t.Fatalf("unexpected failure record: %+v", failed.Error)
	}
	// The failure record is not replayable.
	replay := httptest.NewServer(NewReplay(testHeader(""), entries, false, nil, 0))
	defer replay.Close()
	response, err = http.Get(replay.URL + "/broken")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != Missing {
		t.Fatalf("a failure record was served by replay: %d", response.StatusCode)
	}
}

func TestRecordClientDisconnectLeavesFailure(t *testing.T) {
	arrived := make(chan struct{}, 1)
	proxy, recorder, path, _ := newRecordFixture(t, func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		w.Header().Set("Content-Length", "1048576")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("x"), 1<<16))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}, 5*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	request, err := http.NewRequestWithContext(ctx, "GET", proxy.URL+"/disconnect", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{}
	go func() {
		response, err := client.Do(request)
		if err == nil {
			response.Body.Close()
		}
	}()
	<-arrived
	cancel()
	// Give the handler time to observe the cancellation and finish.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, failures := cassette.InteractionCounts(mustLoad(t, path)); failures == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := recorder.Append(cassette.Entry{Request: cassette.Request{Method: "GET", URI: "/after"}, Response: cassette.Response{Status: 200}}); err != nil {
		t.Fatal(err)
	}
	_ = recorder.Close()

	_, entries, err := cassette.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	failures := cassette.Failures(entries)
	if len(failures) != 1 {
		t.Fatalf("client disconnect left %d failure records", len(failures))
	}
	if failures[0].Error.Kind != cassette.FailureClientDisconnect {
		t.Fatalf("failure kind = %q, want %q", failures[0].Error.Kind, cassette.FailureClientDisconnect)
	}
	if got := cassette.Interactions(entries); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("successful interaction numbering was disturbed: %+v", got)
	}
}

func mustLoad(t *testing.T, path string) []cassette.Entry {
	t.Helper()
	_, entries, err := cassette.Load(path)
	if err != nil {
		return nil
	}
	return entries
}

func TestReplayExhaustionIsDistinguishableFromMiss(t *testing.T) {
	header := testHeader("")
	entries := []cassette.Entry{
		{ID: 1, Request: cassette.Request{Method: "GET", URI: "/limited"}, Response: cassette.Response{Status: 200, Body: "only", BodyEncoding: "utf8"}},
	}
	replay := httptest.NewServer(NewReplay(header, entries, false, nil, 0))
	defer replay.Close()

	response, err := http.Get(replay.URL + "/limited")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatalf("first call = %d", response.StatusCode)
	}

	response, err = http.Get(replay.URL + "/limited")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != Exhausted {
		t.Fatalf("exhausted call = %d, want %d", response.StatusCode, Exhausted)
	}
	if response.Header.Get("X-Equal-Replay-Exhausted") != "1" {
		t.Fatal("exhaustion marker header is missing")
	}
	var errorBody map[string]string
	if err := json.Unmarshal(body, &errorBody); err != nil {
		t.Fatalf("exhaustion body is not JSON: %v", err)
	}
	if errorBody["error"] != "quota_exhausted" {
		t.Fatalf("exhaustion error code = %q", errorBody["error"])
	}

	response, err = http.Get(replay.URL + "/never-recorded")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(response.Body)
	response.Body.Close()
	if response.StatusCode != Missing || response.StatusCode == Exhausted {
		t.Fatalf("miss = %d", response.StatusCode)
	}
	if err := json.Unmarshal(body, &errorBody); err != nil || errorBody["error"] != "no_matching_interaction" {
		t.Fatalf("miss error body = %s", body)
	}
}

func TestConcurrentSameKeyConsumesEachResponseExactlyOnce(t *testing.T) {
	header := testHeader("")
	const recorded = 200
	entries := make([]cassette.Entry, recorded)
	for index := range entries {
		entries[index] = cassette.Entry{
			ID:       uint64(index + 1),
			Request:  cassette.Request{Method: "GET", URI: "/shared"},
			Response: cassette.Response{Status: 200, Body: fmt.Sprintf("response-%d", index), BodyEncoding: "utf8"},
		}
	}
	replay := httptest.NewServer(NewReplay(header, entries, false, nil, 0))
	defer replay.Close()

	const callers = 200
	var wait sync.WaitGroup
	var mu sync.Mutex
	seen := map[string]int{}
	var exhausted atomic.Int32
	for index := 0; index < callers; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			response, err := http.Get(replay.URL + "/shared")
			if err != nil {
				return
			}
			body, _ := io.ReadAll(response.Body)
			response.Body.Close()
			if response.StatusCode == Exhausted {
				exhausted.Add(1)
				return
			}
			if response.StatusCode != 200 {
				return
			}
			mu.Lock()
			seen[string(body)]++
			mu.Unlock()
		}()
	}
	wait.Wait()
	if len(seen) != recorded {
		t.Fatalf("served %d distinct responses, want %d", len(seen), recorded)
	}
	for body, count := range seen {
		if count != 1 {
			t.Fatalf("response %q was served %d times", body, count)
		}
	}
	if exhausted.Load() != 0 {
		t.Fatalf("%d callers were told the quota was exhausted while responses remained", exhausted.Load())
	}
	// One more call must now report exhaustion, not a miss.
	response, err := http.Get(replay.URL + "/shared")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != Exhausted {
		t.Fatalf("post-drain call = %d, want %d", response.StatusCode, Exhausted)
	}
}

func TestStrictModeFailureDoesNotAdvanceGlobalSequence(t *testing.T) {
	header := testHeader("")
	entries := []cassette.Entry{
		{ID: 1, Request: cassette.Request{Method: "GET", URI: "/a"}, Response: cassette.Response{Status: 200, Body: "a", BodyEncoding: "utf8"}},
		{ID: 2, Request: cassette.Request{Method: "GET", URI: "/b"}, Response: cassette.Response{Status: 200, Body: "b", BodyEncoding: "utf8"}},
	}
	replay := httptest.NewServer(NewReplay(header, entries, true, nil, 0))
	defer replay.Close()
	for attempt := 0; attempt < 5; attempt++ {
		response, err := http.Get(replay.URL + "/b")
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusConflict {
			t.Fatalf("attempt %d = %d, want 409", attempt, response.StatusCode)
		}
	}
	for _, want := range []string{"/a", "/b"} {
		response, err := http.Get(replay.URL + want)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != 200 || strings.TrimPrefix(want, "/") != string(body) {
			t.Fatalf("%s returned %d %s", want, response.StatusCode, body)
		}
	}
	// Global sequence exhausted.
	response, err := http.Get(replay.URL + "/a")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != Exhausted {
		t.Fatalf("strict exhaustion = %d, want %d", response.StatusCode, Exhausted)
	}
}

func TestRecordResumeThroughCLIHandler(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fail" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	path := filepath.Join(t.TempDir(), "resume.jsonl")

	first, err := cassette.NewRecorder(path, cassette.Header{Format: cassette.Format, CreatedAt: "2026-01-01T00:00:00Z", Target: upstream.URL}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	firstProxy := httptest.NewServer(NewRecord(RecordOptions{Target: target, Cassette: first}))
	for _, uri := range []string{"/a", "/fail", "/b"} {
		response, err := http.Get(firstProxy.URL + uri)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
	}
	firstProxy.Close()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := cassette.ResumeRecorder(path, cassette.Header{Format: cassette.Format}, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := second.NextID(); got != 3 {
		t.Fatalf("resume starts at %d, want 3", got)
	}
	secondProxy := httptest.NewServer(NewRecord(RecordOptions{Target: target, Cassette: second}))
	response, err := http.Get(secondProxy.URL + "/c")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.Header.Get("X-Equal-Record") == "" {
		t.Fatal("recorder provenance header is missing")
	}
	secondProxy.Close()
	_ = second.Close()

	_, entries, err := cassette.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	interactions, failures := cassette.InteractionCounts(entries)
	if interactions != 3 || failures != 1 {
		t.Fatalf("after resume: %d interactions, %d failures", interactions, failures)
	}
	if got := cassette.Interactions(entries); got[0].ID != 1 || got[1].ID != 2 || got[2].ID != 3 {
		t.Fatalf("interaction ids are not contiguous: %+v", got)
	}
}

func TestClassifyInterruption(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	if kind := classifyInterruption(context.Canceled, ctx); kind != cassette.FailureUpstreamError {
		t.Fatalf("non-canceled context classified as %q", kind)
	}
	cancel()
	if kind := classifyInterruption(context.Canceled, ctx); kind != cassette.FailureClientDisconnect {
		t.Fatalf("canceled context classified as %q", kind)
	}
	if kind := classifyInterruption(context.DeadlineExceeded, context.Background()); kind != cassette.FailureUpstreamTimeout {
		t.Fatalf("deadline classified as %q", kind)
	}
	if kind := classifyInterruption(errors.New("connection reset"), context.Background()); kind != cassette.FailureUpstreamError {
		t.Fatalf("transport error classified as %q", kind)
	}
}

// TestResumeServesQuickly writes a large cassette, resumes it, and checks that
// the first new interaction is recorded well inside the 2s readiness budget.
func TestResumeServesQuickly(t *testing.T) {
	if testing.Short() {
		t.Skip("timing budget is not meaningful in -short mode")
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	path := filepath.Join(t.TempDir(), "large.jsonl")

	// 2,000 interactions is the documented cassette scale; small bodies keep the
	// measurement about resume latency rather than bulk disk throughput.
	payload := strings.Repeat("x", 1<<10)
	first, err := cassette.NewRecorder(path, cassette.Header{Format: cassette.Format, CreatedAt: "2026-01-01T00:00:00Z", Target: upstream.URL}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 2000; index++ {
		text, encoding := cassette.SetBody([]byte(payload))
		if _, err := first.Append(cassette.Entry{
			Request:  cassette.Request{Method: "POST", URI: fmt.Sprintf("/v1/items/%d", index), Body: text, BodyEncoding: encoding},
			Response: cassette.Response{Status: 200, Body: "{}", BodyEncoding: "utf8"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	resumed, err := cassette.ResumeRecorder(path, cassette.Header{Format: cassette.Format}, false)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(NewRecord(RecordOptions{Target: target, Cassette: resumed}))
	defer proxy.Close()
	response, err := http.Post(proxy.URL+"/v1/after-resume", "application/octet-stream", strings.NewReader("body"))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	elapsed := time.Since(started)
	if response.StatusCode != 200 {
		t.Fatalf("first post-resume request = %d", response.StatusCode)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("resume plus first served request took %s, over the 2s budget", elapsed)
	}
	t.Logf("resume plus first recorded interaction: %s", elapsed)
	if got := resumed.NextID(); got != 2002 {
		t.Fatalf("next interaction id = %d, want 2002", got)
	}
	proxy.Close()
	if err := resumed.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFailureDetailDoesNotLeakQuerySecrets(t *testing.T) {
	transportError := &url.Error{
		Op:  "Get",
		URL: "http://upstream/v1/slow?access_token=live-secret&page=2&api_key=other-secret",
		Err: context.DeadlineExceeded,
	}
	detail := failureDetail(transportError, cassette.DefaultRedactions)
	if strings.Contains(detail, "live-secret") || strings.Contains(detail, "other-secret") {
		t.Fatalf("failure detail leaked a secret: %q", detail)
	}
	if !strings.Contains(detail, "page=2") {
		t.Fatalf("failure detail lost diagnostic content: %q", detail)
	}
	if !strings.Contains(detail, "deadline exceeded") {
		t.Fatalf("failure detail lost the cause: %q", detail)
	}
}

func TestRecordTimeoutFailureDoesNotStoreSecretDetail(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	proxy, recorder, path, _ := newRecordFixture(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
	}, 100*time.Millisecond)

	response, err := http.Get(proxy.URL + "/slow?access_token=leak-me")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	_ = recorder.Close()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "leak-me") {
		t.Fatalf("cassette stored a secret from the failing URL:\n%s", raw)
	}
}
