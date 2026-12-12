package guiserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/robert-kisteleki/netiscope/checks"
	"github.com/robert-kisteleki/netiscope/guiserver"
	"github.com/robert-kisteleki/netiscope/util"
)

// TestMain moves the test working directory to the repository root so the
// real netiscope.ini/cidr.ini are found by the /api/control/checks handler.
func TestMain(m *testing.M) {
	_ = os.Chdir("..")
	util.ReadConfig()
	util.ReadCIDRConfig()
	os.Exit(m.Run())
}

// ---- test harness ----------------------------------------------------------

type harness struct {
	t     *testing.T
	srv   *guiserver.Server
	ts    *httptest.Server
	httpc *http.Client
}

func newHarness(t *testing.T, runner guiserver.Runner) *harness {
	t.Helper()
	srv := guiserver.New(guiserver.Config{Version: "test-version", Runner: runner})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &harness{
		t:     t,
		srv:   srv,
		ts:    ts,
		httpc: &http.Client{Timeout: 10 * time.Second},
	}
}

func (h *harness) url(path string) string { return h.ts.URL + path }

func (h *harness) post(path string, body any) (int, map[string]any) {
	h.t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			h.t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(b)
	}
	resp, err := h.httpc.Post(h.url(path), "application/json", reader)
	if err != nil {
		h.t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	decoded := map[string]any{}
	_ = json.Unmarshal(raw, &decoded)
	return resp.StatusCode, decoded
}

func (h *harness) start(checksToRun ...string) (int, map[string]any) {
	return h.post(guiserver.PathStart, map[string]any{
		"checks": checksToRun,
		"ipv4":   true,
		"ipv6":   true,
	})
}

func (h *harness) stop() (int, map[string]any) {
	return h.post(guiserver.PathStop, map[string]any{})
}

func startSID(t *testing.T, resp map[string]any) string {
	t.Helper()
	params, ok := resp["params"].(map[string]any)
	if !ok {
		t.Fatalf("unexpected start response params: %#v", resp["params"])
	}
	sid, _ := params["session_id"].(string)
	if sid == "" {
		t.Fatalf("missing session_id in response: %#v", resp)
	}
	return sid
}

// wsConn collects every decoded message from one WebSocket connection.
type wsConn struct {
	t    *testing.T
	conn *websocket.Conn

	mu   sync.Mutex
	msgs []guiserver.Message
}

func dialWS(t *testing.T, h *harness) *wsConn {
	t.Helper()
	u := "ws" + h.ts.URL[len("http"):] + guiserver.PathResults
	conn, _, err := websocket.DefaultDialer.Dial(u, nil)
	if err != nil {
		t.Fatalf("dial websocket %s: %v", u, err)
	}
	c := &wsConn{t: t, conn: conn}
	go func() {
		for {
			var msg guiserver.Message
			if err := conn.ReadJSON(&msg); err != nil {
				return
			}
			c.mu.Lock()
			c.msgs = append(c.msgs, msg)
			c.mu.Unlock()
		}
	}()
	t.Cleanup(func() { _ = conn.Close() })
	return c
}

func (c *wsConn) snapshot() []guiserver.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]guiserver.Message, len(c.msgs))
	copy(out, c.msgs)
	return out
}

// waitForPredicate polls collected messages until pred matches or the timeout
// elapses. It is safe to call from any goroutine.
func (c *wsConn) waitForPredicate(pred func(guiserver.Message) bool, timeout time.Duration) (guiserver.Message, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, m := range c.snapshot() {
			if pred(m) {
				return m, true
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return guiserver.Message{}, false
}

// waitFor polls the collected messages until pred matches or the timeout
// elapses. It returns the matching message or fails the test.
func (c *wsConn) waitFor(t *testing.T, pred func(guiserver.Message) bool, timeout time.Duration) guiserver.Message {
	t.Helper()
	msg, ok := c.waitForPredicate(pred, timeout)
	if !ok {
		t.Fatalf("timed out waiting for websocket message")
	}
	return msg
}

func msgType(t guiserver.Message) string { return t.Type }

func isEndFor(sid string) func(guiserver.Message) bool {
	return func(m guiserver.Message) bool {
		return m.Type == guiserver.MessageSessionEnd && m.SessionID == sid
	}
}

// ---- deterministic fake runners ------------------------------------------

// immediateRunner emits n numbered findings and returns (session completes).
func immediateRunner(n int) guiserver.Runner {
	return func(ctx context.Context, req guiserver.RunnerRequest, emit func(checks.ResultItem)) error {
		for i := 0; i < n; i++ {
			emit(checks.NewFinding("fake", checks.LogLevelInfo, "FAKE_ITEM", strconv.Itoa(i)))
		}
		return nil
	}
}

// blockingReadyRunner emits one READY finding and then blocks until canceled,
// simulating a check stuck inside a blocking network call.
func blockingReadyRunner() guiserver.Runner {
	return func(ctx context.Context, req guiserver.RunnerRequest, emit func(checks.ResultItem)) error {
		emit(checks.NewFinding("fake", checks.LogLevelInfo, "READY", req.ID))
		<-ctx.Done()
		return nil
	}
}

// streamRunner runs workers that emit periodically until ctx is canceled.
func streamRunner(workers int, interval time.Duration) guiserver.Runner {
	return func(ctx context.Context, req guiserver.RunnerRequest, emit func(checks.ResultItem)) error {
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				i := 0
				ticker := time.NewTicker(interval)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						emit(checks.NewFinding("fake", checks.LogLevelDetail, "STREAM_ITEM",
							fmt.Sprintf("w=%d i=%d", worker, i)))
						i++
					}
				}
			}(w)
		}
		wg.Wait()
		return nil
	}
}

// stressRunner counts live runner invocations and special-cases the "final"
// check name as an immediate completing session.
func stressRunner(active *atomic.Int64) guiserver.Runner {
	return func(ctx context.Context, req guiserver.RunnerRequest, emit func(checks.ResultItem)) error {
		active.Add(1)
		defer active.Add(-1)
		if len(req.Checks) > 0 && req.Checks[0] == "final" {
			emit(checks.NewFinding("fake", checks.LogLevelInfo, "FINAL_DONE", "ok"))
			return nil
		}
		return streamRunner(4, 2*time.Millisecond)(ctx, req, emit)
	}
}

func panickingRunner() guiserver.Runner {
	return func(ctx context.Context, req guiserver.RunnerRequest, emit func(checks.ResultItem)) error {
		panic("boom")
	}
}

// ---- tests -----------------------------------------------------------------

// TestNormalStartStop verifies the full happy path: start gets a session
// boundary + results, stop produces an explicit terminal event with the right
// status, and stop-to-end latency is within the 2s budget.
func TestNormalStartStop(t *testing.T) {
	h := newHarness(t, blockingReadyRunner())
	c := dialWS(t, h)

	status, resp := h.start("fake")
	if status != http.StatusOK {
		t.Fatalf("start status = %d, body=%v", status, resp)
	}
	sid := startSID(t, resp)

	startMsg := c.waitFor(t, func(m guiserver.Message) bool {
		return m.Type == guiserver.MessageSessionStart && m.SessionID == sid
	}, 2*time.Second)
	if len(startMsg.Checks) != 1 || startMsg.Checks[0] != "fake" {
		t.Fatalf("session_start checks = %v", startMsg.Checks)
	}

	ready := c.waitFor(t, func(m guiserver.Message) bool {
		return m.Type == guiserver.MessageResult && m.SessionID == sid && m.Mnemonic == "READY"
	}, 2*time.Second)
	if ready.Details != sid {
		t.Fatalf("READY details = %q, want %q", ready.Details, sid)
	}

	t0 := time.Now()
	if status, _ := h.stop(); status != http.StatusOK {
		t.Fatalf("stop status = %d", status)
	}
	end := c.waitFor(t, isEndFor(sid), 2*time.Second)
	latency := time.Since(t0)

	if end.Status != guiserver.StatusStopped {
		t.Fatalf("end status = %q, want stopped", end.Status)
	}
	if end.Reason != guiserver.ReasonUserStop {
		t.Fatalf("end reason = %q, want user_stop", end.Reason)
	}
	if latency > 2*time.Second {
		t.Fatalf("stop -> end latency %v exceeds 2s budget", latency)
	}
	t.Logf("stop -> session_end latency: %v", latency)

	// The end frame must be the last frame of this session on the wire.
	msgs := c.snapshot()
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].SessionID == sid {
			if msgs[i].Type != guiserver.MessageSessionEnd {
				t.Fatalf("last %s frame is %s, want session_end", sid, msgs[i].Type)
			}
			break
		}
	}
}

// TestStopLatencyP95 measures the stop request -> end event latency over 20
// samples and asserts the P95 is within the required 2s.
func TestStopLatencyP95(t *testing.T) {
	h := newHarness(t, blockingReadyRunner())
	c := dialWS(t, h)

	var latencies []time.Duration
	for i := 0; i < 20; i++ {
		_, resp := h.start("fake")
		sid := startSID(t, resp)
		c.waitFor(t, func(m guiserver.Message) bool {
			return m.Type == guiserver.MessageResult && m.SessionID == sid && m.Mnemonic == "READY"
		}, 2*time.Second)

		t0 := time.Now()
		h.stop()
		c.waitFor(t, isEndFor(sid), 2*time.Second)
		latencies = append(latencies, time.Since(t0))
	}

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p95 := sorted[int(float64(len(sorted)-1)*0.95)]
	max := sorted[len(sorted)-1]
	t.Logf("stop->end latency min=%v p95=%v max=%v", sorted[0], p95, max)
	if p95 > 2*time.Second {
		t.Fatalf("P95 stop latency %v exceeds 2s", p95)
	}
	if max > 2*time.Second {
		t.Fatalf("max stop latency %v exceeds 2s", max)
	}
}

// TestFirstResultLatencyP95 measures click/start HTTP call -> first result
// frame over 20 warm samples; P95 must be <= 300ms on localhost.
func TestFirstResultLatencyP95(t *testing.T) {
	h := newHarness(t, immediateRunner(1))
	c := dialWS(t, h)

	// warmup (also lets scheduling/JIT settle)
	for i := 0; i < 3; i++ {
		_, resp := h.start("fake")
		sid := startSID(t, resp)
		c.waitFor(t, func(m guiserver.Message) bool {
			return m.Type == guiserver.MessageResult && m.SessionID == sid
		}, 2*time.Second)
		c.waitFor(t, isEndFor(sid), 2*time.Second)
	}

	var latencies []time.Duration
	for i := 0; i < 20; i++ {
		t0 := time.Now()
		_, resp := h.start("fake")
		sid := startSID(t, resp)
		c.waitFor(t, func(m guiserver.Message) bool {
			return m.Type == guiserver.MessageResult && m.SessionID == sid
		}, 2*time.Second)
		latencies = append(latencies, time.Since(t0))
		// drain the terminal event so sessions fully converge before next
		c.waitFor(t, isEndFor(sid), 2*time.Second)
	}

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p95 := sorted[int(float64(len(sorted)-1)*0.95)]
	max := sorted[len(sorted)-1]
	t.Logf("start->first-result latency min=%v p95=%v max=%v", sorted[0], p95, max)
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95 first-result latency %v exceeds 300ms", p95)
	}
}

// TestSessionTakeoverIsolation is the core regression for the "two rounds
// mixed" bug: starting a second session while the first is running must
// converge the first to a stopped terminal event, and no old-session frame
// may appear after the new session's start boundary.
func TestSessionTakeoverIsolation(t *testing.T) {
	h := newHarness(t, streamRunner(1, 10*time.Millisecond))
	c := dialWS(t, h)

	_, resp1 := h.start("alpha")
	sid1 := startSID(t, resp1)

	// wait until the old session has produced some results
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n := 0
		for _, m := range c.snapshot() {
			if m.SessionID == sid1 && m.Type == guiserver.MessageResult {
				n++
			}
		}
		if n >= 5 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := countSessionResults(c, sid1); got < 5 {
		t.Fatalf("old session produced only %d results", got)
	}

	_, resp2 := h.start("beta")
	sid2 := startSID(t, resp2)
	if sid1 == sid2 {
		t.Fatal("session ids must differ")
	}

	// Let the new session emit for a while.
	time.Sleep(300 * time.Millisecond)
	h.stop()
	c.waitFor(t, isEndFor(sid2), 2*time.Second)
	// Give any stray frames a moment to arrive.
	time.Sleep(100 * time.Millisecond)

	msgs := c.snapshot()

	index := map[string]int{} // first/last indices per session+type
	var start1, end1, start2, end2 int = -1, -1, -1, -1
	for i, m := range msgs {
		if m.Type == guiserver.MessageSessionStart {
			if m.SessionID == sid1 {
				start1 = i
			}
			if m.SessionID == sid2 {
				start2 = i
			}
		}
		if m.Type == guiserver.MessageSessionEnd {
			if m.SessionID == sid1 {
				end1 = i
			}
			if m.SessionID == sid2 {
				end2 = i
			}
		}
		index[m.SessionID+":"+m.Type] = i
	}
	if start1 < 0 || end1 < 0 || start2 < 0 || end2 < 0 {
		t.Fatalf("missing lifecycle frames: start1=%d end1=%d start2=%d end2=%d", start1, end1, start2, end2)
	}
	if !(start1 < end1 && end1 < start2 && start2 < end2) {
		t.Fatalf("lifecycle order wrong: start1=%d end1=%d start2=%d end2=%d", start1, end1, start2, end2)
	}

	// No frame of the old session may occur after the new session started.
	for i := start2; i < len(msgs); i++ {
		if msgs[i].SessionID == sid1 {
			t.Fatalf("old session %s frame %q (seq %d) appeared after new session start at index %d",
				sid1, msgs[i].Type, msgs[i].Seq, start2)
		}
	}

	// Per-session sequence numbers must be strictly increasing and contiguous.
	for _, sid := range []string{sid1, sid2} {
		var seqs []uint64
		for _, m := range msgs {
			if m.SessionID == sid {
				seqs = append(seqs, m.Seq)
			}
		}
		for i, seq := range seqs {
			if seq != uint64(i+1) {
				t.Fatalf("session %s seq gap/order at %d: got %d want %d", sid, i, seq, i+1)
			}
		}
	}

	var end1Msg, end2Msg guiserver.Message
	for _, m := range msgs {
		if m.Type == guiserver.MessageSessionEnd {
			if m.SessionID == sid1 {
				end1Msg = m
			}
			if m.SessionID == sid2 {
				end2Msg = m
			}
		}
	}
	if end1Msg.Status != guiserver.StatusStopped || end1Msg.Reason != guiserver.ReasonTakeover {
		t.Fatalf("old end = %s/%s, want stopped/takeover", end1Msg.Status, end1Msg.Reason)
	}
	if end2Msg.Status != guiserver.StatusStopped || end2Msg.Reason != guiserver.ReasonUserStop {
		t.Fatalf("new end = %s/%s, want stopped/user_stop", end2Msg.Status, end2Msg.Reason)
	}
	if countSessionResults(c, sid2) == 0 {
		t.Fatal("new session produced no results")
	}
}

func countSessionResults(c *wsConn, sid string) int {
	n := 0
	for _, m := range c.snapshot() {
		if m.SessionID == sid && m.Type == guiserver.MessageResult {
			n++
		}
	}
	return n
}

// pacedRunner emits n numbered items at a fixed cadence and then blocks until
// canceled, letting tests join a session while it is actively producing.
func pacedRunner(n int, interval time.Duration) guiserver.Runner {
	return func(ctx context.Context, req guiserver.RunnerRequest, emit func(checks.ResultItem)) error {
		for i := 0; i < n; i++ {
			emit(checks.NewFinding("fake", checks.LogLevelInfo, "PACED_ITEM", strconv.Itoa(i)))
			select {
			case <-time.After(interval):
			case <-ctx.Done():
				return nil
			}
		}
		<-ctx.Done()
		return nil
	}
}

// TestMidSessionJoinCompletesStream verifies that a WebSocket connection opened
// while a session is already running receives the replay of all earlier events
// followed by the live tail, yielding the complete ordered result set.
func TestMidSessionJoinCompletesStream(t *testing.T) {
	const n = 12
	h := newHarness(t, pacedRunner(n, 25*time.Millisecond))
	witness := dialWS(t, h)

	_, resp := h.start("paced")
	sid := startSID(t, resp)

	// Wait until the session has emitted roughly half its items.
	witness.waitFor(t, func(m guiserver.Message) bool {
		if m.SessionID != sid || m.Mnemonic != "PACED_ITEM" {
			return false
		}
		idx, _ := strconv.Atoi(m.Details)
		return idx >= 5
	}, 3*time.Second)

	// Join mid-session with a brand-new connection.
	late := dialWS(t, h)

	// Let the remaining items be emitted, then stop the idle runner.
	witness.waitFor(t, func(m guiserver.Message) bool {
		return m.SessionID == sid && m.Mnemonic == "PACED_ITEM" && m.Details == strconv.Itoa(n-1)
	}, 3*time.Second)
	h.stop()
	late.waitFor(t, isEndFor(sid), 3*time.Second)
	time.Sleep(50 * time.Millisecond)

	msgs := late.snapshot()
	if len(msgs) == 0 || msgs[0].Type != guiserver.MessageSessionStart || msgs[0].SessionID != sid {
		t.Fatalf("mid-join stream must begin with the replayed session_start, got %#v", msgs)
	}

	var indices []int
	seen := map[int]bool{}
	for _, m := range msgs {
		if m.SessionID == sid && m.Mnemonic == "PACED_ITEM" {
			idx, err := strconv.Atoi(m.Details)
			if err != nil {
				t.Fatalf("bad paced index %q: %v", m.Details, err)
			}
			if seen[idx] {
				t.Fatalf("item %d delivered twice to mid-join connection", idx)
			}
			seen[idx] = true
			indices = append(indices, idx)
		}
	}
	if len(indices) != n {
		t.Fatalf("mid-join received %d/%d items: %v", len(indices), n, indices)
	}
	for i, idx := range indices {
		if idx != i {
			t.Fatalf("mid-join order broken at %d: %v", i, indices)
		}
	}
}

// TestTenConnectionsFanOut verifies that 10 concurrent pages each receive the
// complete, ordered result set of one session with no loss.
func TestTenConnectionsFanOut(t *testing.T) {
	const n = 300
	h := newHarness(t, immediateRunner(n))

	const clients = 10
	conns := make([]*wsConn, clients)
	for i := range conns {
		conns[i] = dialWS(t, h)
	}

	_, resp := h.start("fanout")
	sid := startSID(t, resp)

	for i, c := range conns {
		end := c.waitFor(t, isEndFor(sid), 5*time.Second)
		if end.Status != guiserver.StatusCompleted {
			t.Fatalf("client %d end status = %s", i, end.Status)
		}

		// Extract FAKE_ITEM indices in arrival order.
		var got []int
		seqs := []uint64{}
		for _, m := range c.snapshot() {
			if m.SessionID != sid {
				continue
			}
			seqs = append(seqs, m.Seq)
			if m.Type == guiserver.MessageResult && m.Mnemonic == "FAKE_ITEM" {
				idx, err := strconv.Atoi(m.Details)
				if err != nil {
					t.Fatalf("client %d bad index %q: %v", i, m.Details, err)
				}
				got = append(got, idx)
			}
		}
		if len(got) != n {
			t.Fatalf("client %d received %d/%d items", i, len(got), n)
		}
		for j, idx := range got {
			if idx != j {
				t.Fatalf("client %d item order broken at %d: got index %d", i, j, idx)
			}
		}
		// seq must be contiguous across start + n results + end.
		if len(seqs) != n+2 {
			t.Fatalf("client %d saw %d frames, want %d", i, len(seqs), n+2)
		}
		for j, seq := range seqs {
			if seq != uint64(j+1) {
				t.Fatalf("client %d seq not contiguous: position %d got %d want %d", i, j, seq, j+1)
			}
		}
		if end.ResultCount != n || end.Counts["info"] != n {
			t.Fatalf("client %d end summary = count=%d counts=%v", i, end.ResultCount, end.Counts)
		}
	}
}

// TestConnectionFailureIsolation verifies that one connection dying does not
// affect the other nine or the server, and that the server accepts a new
// session afterwards.
func TestConnectionFailureIsolation(t *testing.T) {
	h := newHarness(t, streamRunner(2, 5*time.Millisecond))

	const clients = 10
	conns := make([]*wsConn, clients)
	for i := range conns {
		conns[i] = dialWS(t, h)
	}

	_, resp := h.start("iso")
	sid := startSID(t, resp)

	// Let traffic flow, then kill client 0 abruptly.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	_ = conns[0].conn.Close()

	// Wait for the server to notice the dead connection and unregister it.
	waitUntil(t, 2*time.Second, func() bool { return h.srv.Manager().ClientCount() == clients-1 })

	h.stop()
	for i := 1; i < clients; i++ {
		end := conns[i].waitFor(t, isEndFor(sid), 2*time.Second)
		if end.Status != guiserver.StatusStopped {
			t.Fatalf("surviving client %d got status %s", i, end.Status)
		}
	}

	// A fresh connection after the failure must work and receive a new session.
	fresh := dialWS(t, h)
	_, resp2 := h.start("after-failure")
	sid2 := startSID(t, resp2)
	fresh.waitFor(t, func(m guiserver.Message) bool {
		return m.Type == guiserver.MessageResult && m.SessionID == sid2
	}, 2*time.Second)
	h.stop()
	fresh.waitFor(t, isEndFor(sid2), 2*time.Second)
}

// TestReconnectReplaysTerminalSummary covers tab close/reopen: a brand-new
// connection after a session ended receives the full replay including the
// terminal summary instead of hanging, and can still receive later sessions.
func TestReconnectReplaysTerminalSummary(t *testing.T) {
	h := newHarness(t, immediateRunner(5))

	first := dialWS(t, h)
	_, resp := h.start("replay")
	sid := startSID(t, resp)
	end := first.waitFor(t, isEndFor(sid), 2*time.Second)
	if end.Status != guiserver.StatusCompleted {
		t.Fatalf("first session status %s", end.Status)
	}
	_ = first.conn.Close()

	// Reopen: a new connection must immediately get the replayed session.
	reopened := dialWS(t, h)
	replayEnd := reopened.waitFor(t, isEndFor(sid), 2*time.Second)
	if replayEnd.Status != guiserver.StatusCompleted {
		t.Fatalf("replayed end status = %s", replayEnd.Status)
	}
	msgs := reopened.snapshot()
	if len(msgs) == 0 || msgs[0].Type != guiserver.MessageSessionStart || msgs[0].SessionID != sid {
		t.Fatalf("replay must start with session_start, got %#v", msgs)
	}
	if msgs[len(msgs)-1].Type != guiserver.MessageSessionEnd {
		t.Fatalf("replay must end with session_end")
	}
	var indices []int
	for _, m := range msgs {
		if m.Mnemonic == "FAKE_ITEM" {
			idx, _ := strconv.Atoi(m.Details)
			indices = append(indices, idx)
		}
	}
	if len(indices) != 5 {
		t.Fatalf("replay contained %d items, want 5", len(indices))
	}
	for i, idx := range indices {
		if idx != i {
			t.Fatalf("replay order broken at %d: %v", i, indices)
		}
	}
	if replayEnd.Counts["info"] != 5 {
		t.Fatalf("replayed summary counts = %v", replayEnd.Counts)
	}

	// The reopened connection stays live and receives a subsequent session.
	_, resp2 := h.start("second")
	sid2 := startSID(t, resp2)
	reopened.waitFor(t, isEndFor(sid2), 2*time.Second)
}

// TestRapidReentry20Cycles hammers start/stop 20 times and verifies the
// service still accepts a new start and no runner goroutine remains.
func TestRapidReentry20Cycles(t *testing.T) {
	var active atomic.Int64
	h := newHarness(t, stressRunner(&active))
	c := dialWS(t, h)

	for i := 0; i < 20; i++ {
		status, resp := h.start("stress")
		if status != http.StatusOK {
			t.Fatalf("cycle %d start status=%d body=%v", i, status, resp)
		}
		sid := startSID(t, resp)
		if status, _ := h.stop(); status != http.StatusOK {
			t.Fatalf("cycle %d stop status=%d", i, status)
		}
		// Each cycle's session must reach its terminal event.
		c.waitFor(t, isEndFor(sid), 3*time.Second)
	}

	waitUntil(t, 2*time.Second, func() bool { return active.Load() == 0 })
	if active.Load() != 0 {
		t.Fatalf("%d stress runners still active after 20 cycles", active.Load())
	}

	// The service must still accept and complete a new start.
	_, resp := h.start("final")
	sid := startSID(t, resp)
	finalEnd := c.waitFor(t, isEndFor(sid), 3*time.Second)
	if finalEnd.Status != guiserver.StatusCompleted {
		t.Fatalf("final session status = %s", finalEnd.Status)
	}
	c.waitFor(t, func(m guiserver.Message) bool {
		return m.SessionID == sid && m.Mnemonic == "FINAL_DONE"
	}, 2*time.Second)

	waitUntil(t, 2*time.Second, func() bool { return active.Load() == 0 })
	if info := h.srv.Manager().CurrentInfo(); info == nil || info.Status != guiserver.StatusCompleted {
		t.Fatalf("current info after stress = %#v", info)
	}
}

// TestConcurrentStartStopStorm fires many overlapping start/stop requests from
// independent HTTP clients at once (worse than sequential clicks). The
// lifecycle lock must serialize them safely and the server must afterwards
// accept a normal session with no runner left active.
func TestConcurrentStartStopStorm(t *testing.T) {
	var active atomic.Int64
	h := newHarness(t, stressRunner(&active))
	c := dialWS(t, h)

	const goroutines = 12
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*2)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				status, resp := h.start("stress")
				if status != http.StatusOK {
					errCh <- fmt.Errorf("g%d i%d start status=%d body=%v", g, i, status, resp)
					return
				}
				params, _ := resp["params"].(map[string]any)
				sid, _ := params["session_id"].(string)
				if sid == "" {
					errCh <- fmt.Errorf("g%d i%d missing session id: %v", g, i, resp)
					return
				}
				if status, _ := h.stop(); status != http.StatusOK {
					errCh <- fmt.Errorf("g%d i%d stop status=%d", g, i, status)
					return
				}
				// Every started session must eventually emit its end.
				if _, ok := c.waitForPredicate(isEndFor(sid), 5*time.Second); !ok {
					errCh <- fmt.Errorf("g%d i%d session %s never reached end", g, i, sid)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}

	waitUntil(t, 2*time.Second, func() bool { return active.Load() == 0 })

	// Server still accepts a fresh, completing session.
	_, resp := h.start("final")
	sid := startSID(t, resp)
	end := c.waitFor(t, isEndFor(sid), 3*time.Second)
	if end.Status != guiserver.StatusCompleted {
		t.Fatalf("post-storm session status=%s", end.Status)
	}
	if active.Load() != 0 {
		t.Fatalf("runners still active after storm: %d", active.Load())
	}
}

// TestPanickingRunnerIsContained verifies a runner panic yields a failed
// terminal event and does not crash the server.
func TestPanickingRunnerIsContained(t *testing.T) {
	h := newHarness(t, panickingRunner())
	c := dialWS(t, h)
	_, resp := h.start("boom")
	sid := startSID(t, resp)
	end := c.waitFor(t, isEndFor(sid), 2*time.Second)
	if end.Status != guiserver.StatusFailed {
		t.Fatalf("panic session status = %s, want failed", end.Status)
	}

	// The server still serves and can run a healthy session afterwards.
	h2 := newHarness(t, immediateRunner(1))
	c2 := dialWS(t, h2)
	_, resp2 := h2.start("ok")
	sid2 := startSID(t, resp2)
	c2.waitFor(t, isEndFor(sid2), 2*time.Second)
}

// TestControlAPIShapes checks method handling, JSON validation and the
// version/checks/status endpoints.
func TestControlAPIShapes(t *testing.T) {
	h := newHarness(t, immediateRunner(0))

	// version
	resp, err := http.Get(h.url(guiserver.PathVersion))
	if err != nil {
		t.Fatal(err)
	}
	var versionBody map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&versionBody)
	resp.Body.Close()
	if versionBody["code"] != "OK" || versionBody["params"] != "test-version" {
		t.Fatalf("version body = %#v", versionBody)
	}

	// checks list comes from the real netiscope.ini
	resp, err = http.Get(h.url(guiserver.PathChecks))
	if err != nil {
		t.Fatal(err)
	}
	var checksBody struct {
		Code   string `json:"code"`
		Params []struct {
			Name    string `json:"name"`
			Enabled bool   `json:"enabled"`
		} `json:"params"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&checksBody)
	resp.Body.Close()
	if checksBody.Code != "OK" || len(checksBody.Params) < 8 {
		t.Fatalf("checks body = %#v", checksBody)
	}
	found := false
	for _, c := range checksBody.Params {
		if c.Name == "network_interfaces" {
			found = true
		}
	}
	if !found {
		t.Fatal("network_interfaces missing from checks list")
	}

	// wrong method: GET on a POST-only endpoint
	getResp, err := http.Get(h.url(guiserver.PathStart))
	if err != nil {
		t.Fatal(err)
	}
	if getResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET start status = %d, want 405", getResp.StatusCode)
	}
	getResp.Body.Close()

	// invalid JSON
	badResp, err := http.Post(h.url(guiserver.PathStart), "application/json", bytes.NewReader([]byte("{not-json")))
	if err != nil {
		t.Fatal(err)
	}
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad json status = %d, want 400", badResp.StatusCode)
	}
	badResp.Body.Close()

	// status reflects the current session after a run
	c := dialWS(t, h)
	_, startResp := h.start("x")
	sid := startSID(t, startResp)
	c.waitFor(t, isEndFor(sid), 2*time.Second)
	statusResp, err := http.Get(h.url(guiserver.PathStatus))
	if err != nil {
		t.Fatal(err)
	}
	var statusBody struct {
		Code   string         `json:"code"`
		Params map[string]any `json:"params"`
	}
	_ = json.NewDecoder(statusResp.Body).Decode(&statusBody)
	statusResp.Body.Close()
	if statusBody.Params["session_id"] != sid || statusBody.Params["status"] != guiserver.StatusCompleted {
		t.Fatalf("status body = %#v", statusBody)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not reached within %v", timeout)
}
