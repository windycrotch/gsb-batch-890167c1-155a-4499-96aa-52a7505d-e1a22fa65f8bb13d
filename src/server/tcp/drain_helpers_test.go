package tcp_test

/**
 * drain_helpers_test.go - real TCP link harness for the drain acceptance
 * tests (TestDrainNormal, TestDrainBudgetExpiry, TestDrainRecover,
 * TestDrainConcurrent, TestDrainZeroBudget, TestDrainDeleteDuring,
 * TestDrainLatency, TestDrainStateConsistency).
 *
 * Everything runs over real loopback TCP: a controllable fake backend that
 * answers the probe health-check protocol on the same listener that serves
 * proxied traffic, the real gobetween tcp.Server (scheduler + healthcheck +
 * stats), and raw TCP clients. No mocks replace the proxy data path.
 */

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/server/tcp"
	"github.com/yyyar/gobetween/stats"
)

/* ------------------------------------------------------------------ */
/* Test process setup: metrics are disabled so prometheus gauge vecs   */
/* (only defined when metrics.Start is called with enabled=true) are   */
/* never touched.                                                      */
/* ------------------------------------------------------------------ */

func TestMain(m *testing.M) {
	metrics.Start(config.MetricsConfig{Enabled: false})
	os.Exit(m.Run())
}

var harnessSeq uint64

/* ------------------------------------------------------------------ */
/* Small utilities                                                     */
/* ------------------------------------------------------------------ */

// freePort reserves a loopback TCP port and releases it immediately.
// It returns just the port number, suitable for "127.0.0.1:"+port binds.
func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("split free port: %v", err)
	}
	_ = ln.Close()
	return port
}

func waitFor(t *testing.T, timeout, interval time.Duration, cond func() bool, what string) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(interval)
	}
	if !cond() {
		t.Fatalf("timed out waiting for %s", what)
	}
	return true
}

/* ------------------------------------------------------------------ */
/* Fake backend: one listener serves both health probes and data       */
/* ------------------------------------------------------------------ */

type fakeBackend struct {
	ln   net.Listener
	addr string
	host string
	port string

	mu      sync.RWMutex
	healthy bool

	connMu sync.Mutex
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func newFakeBackend(t *testing.T) *fakeBackend {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake backend listen: %v", err)
	}

	host, port, _ := net.SplitHostPort(ln.Addr().String())
	f := &fakeBackend{
		ln:      ln,
		addr:    ln.Addr().String(),
		host:    host,
		port:    port,
		healthy: true,
		conns:   make(map[net.Conn]struct{}),
	}

	go f.acceptLoop()
	t.Cleanup(f.Close)
	return f
}

func (f *fakeBackend) Target() core.Target {
	return core.Target{Host: f.host, Port: f.port}
}

func (f *fakeBackend) Address() string { return f.addr }

func (f *fakeBackend) SetHealthy(h bool) {
	f.mu.Lock()
	f.healthy = h
	f.mu.Unlock()
}

func (f *fakeBackend) Healthy() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.healthy
}

// ActiveConns reports the number of currently accepted backend sockets
// (probe sockets are short-lived and usually already gone).
func (f *fakeBackend) ActiveConns() int {
	f.connMu.Lock()
	defer f.connMu.Unlock()
	return len(f.conns)
}

func (f *fakeBackend) Close() {
	_ = f.ln.Close()
	f.connMu.Lock()
	for c := range f.conns {
		_ = c.Close()
	}
	f.connMu.Unlock()
	f.wg.Wait()
}

func (f *fakeBackend) acceptLoop() {
	for {
		c, err := f.ln.Accept()
		if err != nil {
			return // listener closed
		}

		f.connMu.Lock()
		f.conns[c] = struct{}{}
		f.connMu.Unlock()

		f.wg.Add(1)
		go f.handleConn(c)
	}
}

func (f *fakeBackend) handleConn(c net.Conn) {
	defer f.wg.Done()
	defer func() {
		f.connMu.Lock()
		delete(f.conns, c)
		f.connMu.Unlock()
		_ = c.Close()
	}()

	br := bufio.NewReader(c)

	// The first line must arrive immediately for both probes and test
	// clients; keep a deadline only for this initial classification read.
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	first, err := br.ReadString('\n')
	if err != nil {
		return
	}
	_ = c.SetReadDeadline(time.Time{})

	line := trimLine(first)

	// Health-check probe from gobetween (probe_send = "PING\n").
	if line == "PING" {
		if f.Healthy() {
			_, _ = c.Write([]byte("PONG\n")) // exactly probe_recv "PONG\n"
		}
		// Unhealthy: close without the expected reply -> probe fails.
		return
	}

	// Data session protocol:
	//   ECHO <seq> <payload>\n -> OK <seq> <payload>\n (many per conn)
	//   HOLD <id>\n            -> HELD <id>\n then stay open until closed
	for {
		switch {
		case hasPrefix(line, "ECHO "):
			rest := line[len("ECHO "):]
			seq, payload, ok := split2(rest)
			if !ok {
				_, _ = c.Write([]byte("ERR bad-echo\n"))
				return
			}
			if _, err := c.Write([]byte("OK " + seq + " " + payload + "\n")); err != nil {
				return
			}
		case hasPrefix(line, "HOLD "):
			id := line[len("HOLD "):]
			if _, err := c.Write([]byte("HELD " + id + "\n")); err != nil {
				return
			}
			// Idle long-lived session: block until the proxy closes us.
			for {
				if _, err := br.ReadString('\n'); err != nil {
					return
				}
			}
		default:
			if _, err := c.Write([]byte("ERR unknown\n")); err != nil {
				return
			}
			return
		}

		next, err := br.ReadString('\n')
		if err != nil {
			return
		}
		line = trimLine(next)
	}
}

func trimLine(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

func hasPrefix(s, p string) bool { return len(s) >= len(p) && s[:len(p)] == p }

// split2 splits "a b" into a, b (b may contain spaces).
func split2(s string) (string, string, bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' {
			return s[:i], s[i+1:], true
		}
	}
	return "", "", false
}

/* ------------------------------------------------------------------ */
/* Client helpers                                                      */
/* ------------------------------------------------------------------ */

type testClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

func dialProxy(t *testing.T, proxyAddr string) *testClient {
	t.Helper()
	c, err := net.DialTimeout("tcp", proxyAddr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial proxy %s: %v", proxyAddr, err)
	}
	return &testClient{t: t, conn: c, r: bufio.NewReader(c)}
}

func (c *testClient) Close() { _ = c.conn.Close() }

func (c *testClient) writeLine(s string) error {
	_, err := c.conn.Write([]byte(s + "\n"))
	return err
}

func (c *testClient) readLine(timeout time.Duration) (string, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	defer func() { _ = c.conn.SetReadDeadline(time.Time{}) }()
	line, err := c.r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return trimLine(line), nil
}

// Echo performs one request/response round trip.
func (c *testClient) Echo(seq, payload string) (string, error) {
	if err := c.writeLine("ECHO " + seq + " " + payload); err != nil {
		return "", err
	}
	return c.readLine(5 * time.Second)
}

// Hold opens a long-lived session and waits for the HELD acknowledgement.
func (c *testClient) Hold(id string) error {
	if err := c.writeLine("HOLD " + id); err != nil {
		return err
	}
	line, err := c.readLine(5 * time.Second)
	if err != nil {
		return err
	}
	if line != "HELD "+id {
		return fmt.Errorf("unexpected hold reply %q", line)
	}
	return nil
}

// WaitClosed blocks until the peer closes the connection or the timeout.
// It returns the time at which closure was observed.
func (c *testClient) WaitClosed(timeout time.Duration) (time.Time, error) {
	type result struct {
		at  time.Time
		err error
	}
	ch := make(chan result, 1)
	go func() {
		_, err := c.r.ReadByte()
		ch <- result{at: time.Now(), err: err}
	}()
	select {
	case r := <-ch:
		if r.err == nil || errors.Is(r.err, io.EOF) {
			return r.at, nil
		}
		var opErr *net.OpError
		if errors.As(r.err, &opErr) {
			return r.at, nil // reset/abort counts as closure
		}
		return r.at, r.err
	case <-time.After(timeout):
		return time.Time{}, fmt.Errorf("connection was not closed within %s", timeout)
	}
}

// NewConnectionMustFail dials the proxy and expects the proxy to close the
// connection because no backend is electable.
func NewConnectionMustFail(t *testing.T, proxyAddr string, timeout time.Duration) {
	t.Helper()
	c, err := net.DialTimeout("tcp", proxyAddr, 5*time.Second)
	if err != nil {
		return // dial itself refused is also "not selected"
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err != nil {
		return // closed / reset / EOF as expected
	}
	t.Fatalf("expected new connection to be rejected while backend is not selectable, but got data")
}

// NewConnectionMustSucceed opens a connection and performs one echo.
func NewConnectionMustSucceed(t *testing.T, proxyAddr string) {
	t.Helper()
	c := dialProxy(t, proxyAddr)
	defer c.Close()
	reply, err := c.Echo("probe", "ok")
	if err != nil {
		t.Fatalf("new connection during healthy state failed: %v", err)
	}
	if reply != "OK probe ok" {
		t.Fatalf("unexpected echo reply %q", reply)
	}
}

/* ------------------------------------------------------------------ */
/* Server configuration / lifecycle                                    */
/* ------------------------------------------------------------------ */

type harness struct {
	t         *testing.T
	name      string
	server    *tcp.Server
	proxyAddr string
}

func drainConfig(proxyBind string, backends []string, budget, interval string, hcKind string) config.Server {
	maxConn := 0
	zero := "0"
	return config.Server{
		ConnectionOptions: config.ConnectionOptions{
			MaxConnections:           &maxConn,
			ClientIdleTimeout:        &zero,
			BackendIdleTimeout:       &zero,
			BackendConnectionTimeout: &zero,
		},
		Bind:     proxyBind,
		Protocol: "tcp",
		Balance:  "roundrobin",
		Discovery: &config.DiscoveryConfig{
			Kind:     "static",
			Interval: "0",
			StaticDiscoveryConfig: &config.StaticDiscoveryConfig{
				StaticList: backends,
			},
		},
		Healthcheck: &config.HealthcheckConfig{
			Kind:         hcKind,
			Interval:     interval,
			Timeout:      "2s",
			Fails:        1,
			Passes:       1,
			DrainTimeout: budget,
			ProbeHealthcheckConfig: &config.ProbeHealthcheckConfig{
				ProbeProtocol: "tcp",
				ProbeStrategy: "starts_with",
				ProbeSend:     "PING\n",
				ProbeRecv:     "PONG\n",
			},
		},
	}
}

// startHarness creates and starts a real tcp.Server with a unique stats
// name. Cleanup stops it.
func startHarness(t *testing.T, cfg config.Server) *harness {
	t.Helper()

	seq := atomic.AddUint64(&harnessSeq, 1)
	name := fmt.Sprintf("drain-test-%d-%d", time.Now().UnixNano(), seq)

	srv, err := tcp.New(name, cfg)
	if err != nil {
		t.Fatalf("tcp.New: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("tcp.Start: %v", err)
	}

	h := &harness{t: t, name: name, server: srv, proxyAddr: srv.Addr().String()}

	t.Cleanup(func() {
		// Stop is close-based and returns once the event loop acknowledges;
		// the test always waits for convergence before this cleanup runs.
		srv.Stop()
	})

	return h
}

/* ------------------------------------------------------------------ */
/* Management stats access (the same data path as GET /servers/:n/stats)*/
/* ------------------------------------------------------------------ */

func snapshotBackends(name string) []core.Backend {
	v := stats.GetStats(name)
	if v == nil {
		return nil
	}
	s, ok := v.(stats.Stats)
	if !ok {
		return nil
	}
	return s.Backends
}

func liveBackends(t *testing.T, name string) []core.Backend {
	t.Helper()
	v := stats.GetStats(name)
	if v == nil {
		return nil
	}
	if _, ok := v.(stats.Stats); !ok {
		t.Fatalf("unexpected stats type %T", v)
	}
	return snapshotBackends(name)
}

// backendSnapshot returns a copy of the backend stats for addr and true if
// the entry currently exists in the live management snapshot.
func backendSnapshot(t *testing.T, name, addr string) (core.BackendStats, bool) {
	t.Helper()
	for _, b := range liveBackends(t, name) {
		if b.Address() == addr {
			return b.Stats, true
		}
	}
	return core.BackendStats{}, false
}

func waitPhase(t *testing.T, name, addr, want string, timeout time.Duration) core.BackendStats {
	t.Helper()
	var got core.BackendStats
	waitFor(t, timeout, 10*time.Millisecond, func() bool {
		st, ok := backendSnapshot(t, name, addr)
		if !ok {
			return false
		}
		got = st
		return st.Phase == want
	}, fmt.Sprintf("backend %s phase=%s", addr, want))
	return got
}

func waitActiveCount(t *testing.T, name, addr string, want uint, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, 5*time.Millisecond, func() bool {
		st, ok := backendSnapshot(t, name, addr)
		return ok && st.ActiveConnections == want
	}, fmt.Sprintf("backend %s active_connections=%d", addr, want))
}

func waitBackendGone(t *testing.T, name, addr string, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, 10*time.Millisecond, func() bool {
		_, ok := backendSnapshot(t, name, addr)
		return !ok
	}, fmt.Sprintf("backend %s removed from stats", addr))
}

// countBackendEntries returns how many snapshot entries match addr (used to
// prove there are no duplicate backend entries/counters).
func countBackendEntries(name, addr string) int {
	n := 0
	for _, b := range snapshotBackends(name) {
		if b.Address() == addr {
			n++
		}
	}
	return n
}
