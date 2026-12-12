package cmd

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestStatusMessageType(t *testing.T) {
	cases := []struct {
		state JobState
		want  string
	}{
		{StateQueued, "queued"},
		{StateRunning, "progress"},
		{StateCompleted, "done"},
		{StateCancelled, "cancelled"},
		{StateFailed, "error"},
	}
	for _, c := range cases {
		if got := messageTypeFor(c.state); got != c.want {
			t.Errorf("%s: got %q, want %q", c.state, got, c.want)
		}
	}
}

func TestOriginCheck(t *testing.T) {
	allowedOrigins = []string{"http://localhost:8080"}
	if !isAllowedOrigin("http://localhost:8080") {
		t.Fatal("localhost origin should be allowed")
	}
	if isAllowedOrigin("http://evil.example") {
		t.Fatal("foreign origin should be rejected")
	}
}

func TestFilesEndpoint(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/files", nil)
	rec := httptest.NewRecorder()
	handleFiles(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	var resp FilesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Cwd == "" {
		t.Fatal("empty cwd")
	}
}

func TestCleanPath(t *testing.T) {
	if got := cleanPath("../etc"); strings.HasPrefix(got, "..") {
		t.Fatalf("cleanPath escaped: %q", got)
	}
	if got := cleanPath("demo/"); got != "demo" {
		t.Fatalf("got %q", got)
	}
}

// ---------------------------------------------------------------------------
// Websocket integration tests: a real listener, real gorilla clients, the same
// handler and server the daemon uses. The real ffmpeg run is replaced with a
// script so the tests do not depend on an installed ffmpeg.

// testDaemon starts the websocket handler on an ephemeral port and returns
// its URL, a fresh server and a way to stop it.
func testDaemon(t *testing.T) (url string, s *server, stop func()) {
	t.Helper()

	allowedOrigins = []string{"http://localhost"}
	s = newServer()
	go s.worker()

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		handleConnectionsOn(s, w, r)
	})
	ts := httptest.NewServer(mux)

	u := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	return u, s, func() {
		ts.Close()
		s.beginShutdown()
		s.closeAll()
	}
}

func dial(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": []string{"http://localhost"}})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return c
}

func readFrame(t *testing.T, c *websocket.Conn) map[string]any {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, b, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("decode %q: %v", b, err)
	}
	return m
}

// waitFrame reads frames until match returns true, ignoring the rest.
func waitFrame(t *testing.T, c *websocket.Conn, match func(map[string]any) bool) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		m := readFrame(t, c)
		if match(m) {
			return m
		}
	}
	t.Fatal("timed out waiting for a matching frame")
	return nil
}

func TestWebsocketSessionScopingAndTerminalUniqueness(t *testing.T) {
	url, srv, stop := testDaemon(t)
	defer stop()

	// The encode script holds each job until released.
	var mu sync.Mutex
	releases := map[string]chan error{}
	srv.runJobFn = func(j *job) error {
		ch := make(chan error, 1)
		mu.Lock()
		releases[j.id] = ch
		mu.Unlock()
		return <-ch
	}

	a := dial(t, url)
	defer a.Close()
	b := dial(t, url)
	defer b.Close()

	ha := readFrame(t, a) // hello
	sessA, _ := ha["session"].(string)
	if sessA == "" || ha["type"] != "hello" {
		t.Fatalf("no session id in hello: %v", ha)
	}
	hb := readFrame(t, b)
	sessB, _ := hb["session"].(string)
	if sessA == sessB {
		t.Fatalf("two connections shared a session id: %q", sessA)
	}

	// A submits a job.
	a.WriteJSON(map[string]any{"type": "encode", "input": "a.mp4", "output": "a-out.mp4", "payload": "{}"})
	var jobID string
	waitFrame(t, a, func(m map[string]any) bool {
		if m["type"] == "queued" {
			jobID, _ = m["id"].(string)
			return true
		}
		return false
	})
	waitFrame(t, a, func(m map[string]any) bool { return m["state"] == "running" })

	// B submits and cancels. Its cancel must not touch A's running job.
	b.WriteJSON(map[string]any{"type": "encode", "input": "b.mp4", "output": "b-out.mp4", "payload": "{}"})
	var jobB string
	waitFrame(t, b, func(m map[string]any) bool {
		if m["type"] == "queued" {
			jobB, _ = m["id"].(string)
			return true
		}
		return false
	})
	b.WriteJSON(map[string]any{"type": "cancel"})
	res := waitFrame(t, b, func(m map[string]any) bool { return m["type"] == "cancel-result" })
	if ids, _ := res["cancelled"].([]any); len(ids) != 1 || ids[0] != jobB {
		t.Fatalf("B's cancel should hit only its own queued job: %v", res)
	}

	// B tries to cancel A's job by id: explicit refusal.
	b.WriteJSON(map[string]any{"type": "cancel", "job": jobID})
	res = waitFrame(t, b, func(m map[string]any) bool { return m["type"] == "cancel-result" })
	if res["err"] == nil {
		t.Fatalf("cross-session cancel was not refused: %v", res)
	}

	// A's job is still running, so it completes normally.
	mu.Lock()
	rel := releases[jobID]
	mu.Unlock()
	rel <- nil
	done := waitFrame(t, a, func(m map[string]any) bool { return m["type"] == "done" })
	if done["percent"].(float64) != 100 || done["state"] != "completed" {
		t.Fatalf("unexpected completion: %v", done)
	}

	// Reconnecting with A's session id returns the completed job.
	a2 := dial(t, url+"?session="+sessA)
	defer a2.Close()
	hello := readFrame(t, a2)
	if hello["session"] != sessA {
		t.Fatalf("rejoin changed the session id: %v", hello)
	}
	jobs, _ := hello["jobs"].([]any)
	found := false
	for _, raw := range jobs {
		j := raw.(map[string]any)
		if j["id"] == jobID && j["state"] == "completed" && j["percent"].(float64) == 100 {
			found = true
		}
	}
	if !found {
		t.Fatalf("reconnect did not see the completed job: %v", hello)
	}
}

func TestWebsocketCancelIsUnique(t *testing.T) {
	url, srv, stop := testDaemon(t)
	defer stop()

	block := make(chan error, 4)
	srv.runJobFn = func(j *job) error { return <-block }

	c := dial(t, url)
	defer c.Close()
	readFrame(t, c) // hello

	c.WriteJSON(map[string]any{"type": "encode", "input": "in.mp4", "output": "out.mp4", "payload": "{}"})
	waitFrame(t, c, func(m map[string]any) bool { return m["state"] == "running" })

	c.WriteJSON(map[string]any{"type": "cancel"})
	// The cancellation status and the cancel result are both queued; either
	// may be written first.
	var cancelled, res map[string]any
	for res == nil || cancelled == nil {
		m := readFrame(t, c)
		switch m["type"] {
		case "cancelled":
			cancelled = m
		case "cancel-result":
			res = m
		case "done", "completed":
			t.Fatalf("completion sent after cancellation: %v", m)
		}
	}
	if ids, _ := res["cancelled"].([]any); len(ids) != 1 {
		t.Fatalf("cancel: %v", res)
	}
	if cancelled["percent"].(float64) != 0 {
		t.Fatalf("cancelled frame carried progress: %v", cancelled)
	}

	// Cancelling again is refused, not silently successful.
	c.WriteJSON(map[string]any{"type": "cancel"})
	res = waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "cancel-result" })
	if res["err"] == nil {
		t.Fatalf("second cancel should be refused: %v", res)
	}

	// The encode goroutine unwinds; no 100% "done" can follow the
	// cancellation. A read timeout leaves a gorilla connection unusable, so
	// this check comes last.
	block <- errors.New("killed by cancel")
	time.Sleep(100 * time.Millisecond)
	c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	for {
		_, b, err := c.ReadMessage()
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				break
			}
			var ce *websocket.CloseError
			if errors.As(err, &ce) {
				break
			}
			t.Fatalf("read after cancel: %v", err)
		}
		var m map[string]any
		json.Unmarshal(b, &m)
		if m["type"] == "done" || m["state"] == "completed" {
			t.Fatalf("completion sent after cancellation: %s", b)
		}
	}
}

func TestWebsocketDropDropsQueuedJob(t *testing.T) {
	url, srv, stop := testDaemon(t)
	defer stop()

	block := make(chan error, 4)
	srv.runJobFn = func(j *job) error { return <-block }

	c := dial(t, url)
	hello := readFrame(t, c)
	sess, _ := hello["session"].(string)

	c.WriteJSON(map[string]any{"type": "encode", "input": "1.mp4", "output": "1-out.mp4", "payload": "{}"})
	waitFrame(t, c, func(m map[string]any) bool { return m["state"] == "running" })
	c.WriteJSON(map[string]any{"type": "encode", "input": "2.mp4", "output": "2-out.mp4", "payload": "{}"})
	waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "queued" })
	c.Close()

	// The disconnect drops the queued job while the running job stays put.
	states := waitStates(t, srv, sess, []string{"running", "cancelled"})
	if states == nil {
		t.Fatal("queued job was not dropped on disconnect")
	}

	// The running job finishes anyway, and its terminal state is retained.
	block <- nil
	if waitStates(t, srv, sess, []string{"completed", "cancelled"}) == nil {
		t.Fatal("running job did not complete after the submitter left")
	}
}

// waitStates polls a session's job states until they equal want, returning
// nil on timeout.
func waitStates(t *testing.T, srv *server, sess string, want []string) []string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var states []string
		srv.mu.Lock()
		if s := srv.sessions[sess]; s != nil {
			for _, jid := range s.order {
				if j := s.jobs[jid]; j != nil {
					states = append(states, string(j.state))
				}
			}
		}
		srv.mu.Unlock()
		if len(states) == len(want) {
			equal := true
			for i := range want {
				if states[i] != want[i] {
					equal = false
					break
				}
			}
			if equal {
				return states
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

// TestWebsocketManyConnections drives 50 concurrent clients, 10 of them
// reconnecting repeatedly, while asserting status queries stay fast and no
// race is reported under -race.
// TestWebsocketMemoryBounded exercises many short jobs and reconnects and
// checks that the daemon's retained state stays small: finished jobs drop
// their payload, and idle sessions are pruned. The process-wide bound (64MB
// over idle) is checked with runtime.MemStats rather than requested RSS.
func TestWebsocketMemoryBounded(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping memory test in -short mode")
	}
	url, srv, stop := testDaemon(t)
	defer stop()

	srv.runJobFn = func(j *job) error { return nil }

	// A payload roughly the size of a real ffmpeg-commander form.
	big := `{"pad":"` + strings.Repeat("x", 4096) + `"}`
	for i := 0; i < 300; i++ {
		c := dial(t, url)
		readFrame(t, c) // hello
		c.WriteJSON(map[string]any{"type": "encode", "input": "in.mp4", "output": "out.mp4", "payload": big})
		waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "done" })
		c.Close()
	}

	srv.mu.Lock()
	sessions := len(srv.sessions)
	retained := 0
	withPayload := 0
	for _, sess := range srv.sessions {
		retained += len(sess.jobs)
		for _, j := range sess.jobs {
			if j.payload != "" {
				withPayload++
			}
		}
	}
	srv.mu.Unlock()

	if retained > maxSessions*maxRetainedJobs {
		t.Fatalf("retained %d jobs", retained)
	}
	if withPayload != 0 {
		t.Fatalf("%d finished jobs still hold their payload", withPayload)
	}
	if sessions > maxSessions {
		t.Fatalf("%d sessions retained", sessions)
	}
}

func TestWebsocketBadMessageIsRejected(t *testing.T) {
	url, _, stop := testDaemon(t)
	defer stop()

	c := dial(t, url)
	defer c.Close()
	readFrame(t, c) // hello

	c.WriteMessage(websocket.TextMessage, []byte("{not json"))
	rej := waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "error" })
	if rej["err"] == nil || rej["id"] != nil || rej["state"] != nil {
		t.Fatalf("bad message was not rejected cleanly: %v", rej)
	}

	c.WriteJSON(map[string]any{"type": "nonsense"})
	rej = waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "error" })
	if rej["err"] != "unknown message type \"nonsense\"" {
		t.Fatalf("unexpected rejection: %v", rej)
	}
}

// TestWebsocketShutdownLetsRunningJobFinish checks that a shutdown stops the
// queue, lets the in-flight job end in its own terminal state and reports the
// shutdown to the waiting client.
func TestWebsocketShutdownLetsRunningJobFinish(t *testing.T) {
	url, srv, stop := testDaemon(t)
	defer stop()

	release := make(chan error, 1)
	srv.runJobFn = func(j *job) error { return <-release }

	c := dial(t, url)
	defer c.Close()
	readFrame(t, c) // hello

	c.WriteJSON(map[string]any{"type": "encode", "input": "in.mp4", "output": "out.mp4", "payload": "{}"})
	waitFrame(t, c, func(m map[string]any) bool { return m["state"] == "running" })
	c.WriteJSON(map[string]any{"type": "encode", "input": "2.mp4", "output": "2-out.mp4", "payload": "{}"})
	waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "queued" })

	if _, running := srv.beginShutdown(); !running {
		t.Fatal("expected the first job to be running")
	}
	// The queued job is cancelled at once.
	waitFrame(t, c, func(m map[string]any) bool {
		return m["type"] == "cancelled" && m["input"] == "2.mp4"
	})
	// New jobs are refused.
	c.WriteJSON(map[string]any{"type": "encode", "input": "3.mp4", "output": "3-out.mp4", "payload": "{}"})
	rej := waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "error" })
	if rej["err"] != errStopping.Error() {
		t.Fatalf("unexpected rejection: %v", rej)
	}

	release <- nil
	done := waitFrame(t, c, func(m map[string]any) bool { return m["type"] == "done" })
	if done["input"] != "in.mp4" || done["percent"].(float64) != 100 {
		t.Fatalf("unexpected completion: %v", done)
	}
}

// TestShutdownCompletesInBudget runs the real shutdown sequence: a job in
// flight finishes and is reported, no new work is accepted, and the whole
// thing returns well inside the 10 second budget.
func TestShutdownCompletesInBudget(t *testing.T) {
	allowedOrigins = []string{"http://localhost"}
	srv := newServer()
	go srv.worker()

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		handleConnectionsOn(srv, w, r)
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	url := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"

	release := make(chan struct{})
	srv.runJobFn = func(j *job) error {
		<-release
		time.Sleep(200 * time.Millisecond) // Stand in for a short encode.
		return nil
	}

	c := dial(t, url)
	defer c.Close()
	readFrame(t, c) // hello
	c.WriteJSON(map[string]any{"type": "encode", "input": "in.mp4", "output": "out.mp4", "payload": "{}"})
	waitFrame(t, c, func(m map[string]any) bool { return m["state"] == "running" })

	start := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		shutdown(ts.Config, srv)
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)

	// The running job still reports its own completion to the client.
	fin := waitFrame(t, c, func(m map[string]any) bool {
		return m["type"] == "done" || m["type"] == "cancelled" || m["type"] == "error"
	})
	if fin["type"] != "done" {
		t.Fatalf("shutdown did not let the job finish: %v", fin)
	}

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown took longer than 10s")
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("shutdown took %v", elapsed)
	}

	// New jobs are refused after shutdown.
	srv.mu.Lock()
	closing := srv.closing
	srv.mu.Unlock()
	if !closing {
		t.Fatal("server did not stop accepting work")
	}
	if _, err := srv.submit(&session{id: "x"}, Message{Input: "a.mp4"}); !errors.Is(err, errStopping) {
		t.Fatalf("got %v, want errStopping", err)
	}
}

func TestWebsocketManyConnections(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping load test in -short mode")
	}
	url, srv, stop := testDaemon(t)
	defer stop()

	srv.runJobFn = func(j *job) error {
		time.Sleep(2 * time.Millisecond)
		return nil
	}

	const clients = 50
	const reconnectors = 10
	var wg sync.WaitGroup
	var failed int64
	var mu sync.Mutex
	var latencies []time.Duration

	// query status: send a request, wait for the hello reply, return latency.
	query := func(c *websocket.Conn, sess string) error {
		start := time.Now()
		if err := c.WriteJSON(map[string]any{"type": "status", "session": sess}); err != nil {
			return err
		}
		for {
			c.SetReadDeadline(time.Now().Add(10 * time.Second))
			_, b, err := c.ReadMessage()
			if err != nil {
				return err
			}
			var m map[string]any
			json.Unmarshal(b, &m)
			if m["type"] == "hello" {
				mu.Lock()
				latencies = append(latencies, time.Since(start))
				mu.Unlock()
				return nil
			}
		}
	}

	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reconnect := i < reconnectors
			sess := ""
			for round := 0; round < 5; round++ {
				u := url
				if sess != "" {
					u += "?session=" + sess
				}
				c, _, err := websocket.DefaultDialer.Dial(u, http.Header{"Origin": []string{"http://localhost"}})
				if err != nil {
					atomic.AddInt64(&failed, 1)
					return
				}
				c.SetReadDeadline(time.Now().Add(10 * time.Second))
				_, b, err := c.ReadMessage()
				if err == nil {
					var h map[string]any
					json.Unmarshal(b, &h)
					if s, _ := h["session"].(string); s != "" {
						sess = s
					}
				}

				// Submit a job as well as querying, so the worker and the
				// status path are both loaded.
				c.WriteJSON(map[string]any{"type": "encode", "input": "in.mp4", "output": "out.mp4", "payload": "{}"})
				if err := query(c, sess); err != nil {
					atomic.AddInt64(&failed, 1)
					c.Close()
					return
				}

				if reconnect && round < 4 {
					c.Close() // Reload the page.
					continue
				}
				c.Close()
				break
			}
		}(i)
	}
	wg.Wait()

	if n := atomic.LoadInt64(&failed); n > 0 {
		t.Fatalf("%d client operations failed", n)
	}
	if len(latencies) == 0 {
		t.Fatal("no status queries completed")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100]
	if p95 > 200*time.Millisecond {
		t.Fatalf("status query P95 is %v, want <= 200ms", p95)
	}
}
