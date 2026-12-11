package tcp_test

/**
 * drain_test.go - acceptance scenarios for backend drain / removal / count
 * convergence.
 *
 * Test names match the post-run probe contracts in the task acceptance
 * plan (run by the workbench after the agent session):
 *
 *   TestDrainNormal          A1  healthy->unhealthy enters draining, old
 *                               connections keep serving, states observable
 *   TestDrainBudgetExpiry    A2  2s budget: in-budget requests succeed,
 *                               survivors closed at budget end, counts zero
 *                               within 500ms
 *   TestDrainRecover         A3  recovery before drain end rejoins the pool
 *                               with one entry / one counter (-race x3)
 *   TestDrainConcurrent      A4  200 connections, 5 flaps in ~1s: no crash,
 *                               no leak, final pool matches health (-race x5)
 *   TestDrainZeroBudget      A5  budget 0 -> immediate removal; healthcheck
 *                               kind=none never drains
 *   TestDrainDeleteDuring    A6  backend deleted while draining: conns and
 *                               counters cleaned with it
 *   TestDrainLatency         A7  flip->not-selected P95 <= 1 interval + 200ms
 *   TestDrainStateConsistency A8  management API states stay self-consistent
 *                               across drain/recover alternation (HTTP)
 */

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yyyar/gobetween/api"
	"github.com/yyyar/gobetween/config"
	"github.com/yyyar/gobetween/core"
)

const fastIntervalStr = "100ms"

/* ================================================================== */
/* A1: normal drain                                                    */
/* ================================================================== */

func TestDrainNormal(t *testing.T) {

	be := newFakeBackend(t)
	cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "2s", fastIntervalStr, "probe")
	h := startHarness(t, cfg)

	waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

	const n = 8
	clients := make([]*testClient, n)
	for i := 0; i < n; i++ {
		c := dialProxy(t, h.proxyAddr)
		reply, err := c.Echo(fmt.Sprintf("warm-%d", i), "hello")
		want := fmt.Sprintf("OK warm-%d hello", i)
		if err != nil || reply != want {
			t.Fatalf("warm echo %d failed: err=%v reply=%q", i, err, reply)
		}
		clients[i] = c
	}
	waitActiveCount(t, h.name, be.Address(), n, 3*time.Second)

	// Health goes bad: the backend must enter the draining phase and be
	// excluded from new election immediately.
	be.SetHealthy(false)
	st := waitPhase(t, h.name, be.Address(), core.PhaseDraining, 3*time.Second)
	if st.ActiveConnections != n {
		t.Fatalf("draining snapshot active=%d, want %d (still serving old conns)", st.ActiveConnections, n)
	}
	if st.Live {
		t.Fatal("draining backend must report live=false")
	}
	NewConnectionMustFail(t, h.proxyAddr, 3*time.Second)

	// Existing connections keep forwarding and complete requests inside the
	// drain budget; success must be 100% for this in-budget window.
	var wg sync.WaitGroup
	var ok, failed int64
	for i, c := range clients {
		wg.Add(1)
		go func(i int, c *testClient) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				seq := fmt.Sprintf("d-%d-%d", i, j)
				reply, err := c.Echo(seq, "payload")
				if err == nil && reply == "OK "+seq+" payload" {
					atomic.AddInt64(&ok, 1)
				} else {
					atomic.AddInt64(&failed, 1)
					t.Logf("in-drain echo failed i=%d j=%d err=%v reply=%q", i, j, err, reply)
				}
			}
		}(i, c)
	}
	wg.Wait()
	if failed != 0 || ok != int64(n*10) {
		t.Fatalf("in-budget requests: ok=%d failed=%d", ok, failed)
	}

	// Connections end for real: counters and phase must converge, and the
	// terminal entry stays observable without duplicates.
	for _, c := range clients {
		c.Close()
	}
	waitPhase(t, h.name, be.Address(), core.PhaseDrained, 5*time.Second)

	st, exists := backendSnapshot(t, h.name, be.Address())
	if !exists {
		t.Fatal("fully drained backend entry must remain observable")
	}
	if st.ActiveConnections != 0 {
		t.Fatalf("active_connections after real close = %d, want 0", st.ActiveConnections)
	}
	if got := countBackendEntries(h.name, be.Address()); got != 1 {
		t.Fatalf("backend entries for %s = %d, want exactly 1 (no duplicates)", be.Address(), got)
	}
}

/* ================================================================== */
/* A2: budget expiry closes survivors; count zero within 500ms        */
/* ================================================================== */

func TestDrainBudgetExpiry(t *testing.T) {

	be := newFakeBackend(t)
	const budget = 2 * time.Second
	cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "2s", fastIntervalStr, "probe")
	h := startHarness(t, cfg)

	waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

	// Long-lived idle connections that will outlive the budget.
	const holds = 24
	holdClients := make([]*testClient, holds)
	closeObserved := make([]chan time.Time, holds)
	for i := 0; i < holds; i++ {
		c := dialProxy(t, h.proxyAddr)
		if err := c.Hold(fmt.Sprintf("h%d", i)); err != nil {
			t.Fatalf("hold %d: %v", i, err)
		}
		holdClients[i] = c
		ch := make(chan time.Time, 1)
		closeObserved[i] = ch
		cc := c
		go func(ch chan time.Time) {
			at, err := cc.WaitClosed(12 * time.Second)
			if err == nil {
				ch <- at
			} else {
				ch <- time.Time{}
			}
		}(ch)
	}
	waitActiveCount(t, h.name, be.Address(), holds, 5*time.Second)

	// A pool of request connections generating traffic strictly inside the
	// 2s budget; their success rate must be >= 99%.
	const echoN = 10
	echoClients := make([]*testClient, echoN)
	for i := 0; i < echoN; i++ {
		c := dialProxy(t, h.proxyAddr)
		if _, err := c.Echo(fmt.Sprintf("warm-e-%d", i), "x"); err != nil {
			t.Fatalf("echo warm %d: %v", i, err)
		}
		echoClients[i] = c
	}

	var reqOK, reqFail int64
	stopTraffic := make(chan struct{})
	var trafficWG sync.WaitGroup
	for i, c := range echoClients {
		trafficWG.Add(1)
		go func(i int, c *testClient) {
			defer trafficWG.Done()
			j := 0
			for {
				select {
				case <-stopTraffic:
					return
				default:
				}
				seq := fmt.Sprintf("e-%d-%d", i, j)
				j++
				reply, err := c.Echo(seq, "payload")
				if err == nil && reply == "OK "+seq+" payload" {
					atomic.AddInt64(&reqOK, 1)
				} else {
					atomic.AddInt64(&reqFail, 1)
				}
			}
		}(i, c)
	}

	be.SetHealthy(false)
	st := waitPhase(t, h.name, be.Address(), core.PhaseDraining, 3*time.Second)
	armTime := time.Now()
	budgetDeadline := armTime.Add(budget)
	t.Logf("drain armed; snapshot active=%d phase=%s", st.ActiveConnections, st.Phase)

	// Keep traffic inside the budget window, then stop and close the echo
	// pool so the only remaining counted sessions are the long holds.
	time.Sleep(1200 * time.Millisecond)
	close(stopTraffic)
	trafficWG.Wait()

	total := atomic.LoadInt64(&reqOK) + atomic.LoadInt64(&reqFail)
	okN := atomic.LoadInt64(&reqOK)
	if total == 0 {
		t.Fatal("no in-budget requests were executed")
	}
	rate := float64(okN) / float64(total)
	t.Logf("in-budget requests total=%d ok=%d fail=%d success=%.4f", total, okN, reqFail, rate)
	if rate < 0.99 {
		t.Fatalf("in-budget request success rate %.4f < 0.99", rate)
	}

	for _, c := range echoClients {
		c.Close()
	}
	waitActiveCount(t, h.name, be.Address(), holds, 3*time.Second)

	// From the budget deadline, active count must reach zero within 500ms.
	var zeroAt time.Time
	pollDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(pollDeadline) {
		if s, ok := backendSnapshot(t, h.name, be.Address()); ok && s.ActiveConnections == 0 {
			zeroAt = time.Now()
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if zeroAt.IsZero() {
		st, _ := backendSnapshot(t, h.name, be.Address())
		t.Fatalf("active count never reached zero; last=%+v", st)
	}
	lag := zeroAt.Sub(budgetDeadline)
	t.Logf("active count reached zero %v after the 2s budget deadline", lag)
	if lag > 500*time.Millisecond {
		t.Fatalf("active count zero lag after budget = %v > 500ms", lag)
	}

	waitPhase(t, h.name, be.Address(), core.PhaseDrained, 3*time.Second)

	// Every long-lived client must have observed the forced close.
	for i, ch := range closeObserved {
		select {
		case at := <-ch:
			if at.IsZero() {
				t.Fatalf("hold connection %d was not closed after budget", i)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("hold connection %d closure observation timed out", i)
		}
	}
	for _, c := range holdClients {
		c.Close()
	}
}

/* ================================================================== */
/* A3: recovery before drain end rejoins without duplicates            */
/* ================================================================== */

func TestDrainRecover(t *testing.T) {

	be := newFakeBackend(t)
	cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "5s", fastIntervalStr, "probe")
	h := startHarness(t, cfg)

	waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

	// A pool of connections that stays open across the recover cycles.
	const n = 10
	clients := make([]*testClient, n)
	for i := range clients {
		c := dialProxy(t, h.proxyAddr)
		if _, err := c.Echo(fmt.Sprintf("r-warm-%d", i), "x"); err != nil {
			t.Fatalf("warm %d: %v", i, err)
		}
		clients[i] = c
	}
	waitActiveCount(t, h.name, be.Address(), n, 3*time.Second)

	for cycle := 0; cycle < 3; cycle++ {

		// -> unhealthy: draining and excluded.
		be.SetHealthy(false)
		waitPhase(t, h.name, be.Address(), core.PhaseDraining, 3*time.Second)
		NewConnectionMustFail(t, h.proxyAddr, 3*time.Second)

		// Let the drain run a little, then recover well inside the 5s budget.
		time.Sleep(250 * time.Millisecond)
		be.SetHealthy(true)

		st := waitPhase(t, h.name, be.Address(), core.PhaseActive, 3*time.Second)
		if !st.Live {
			t.Fatalf("cycle %d: recovered phase active but live=false", cycle)
		}

		// New connections are allocated to the backend again.
		NewConnectionMustSucceed(t, h.proxyAddr)

		// Old connections still work after recovery.
		for i, c := range clients {
			reply, err := c.Echo(fmt.Sprintf("r-%d-%d", cycle, i), "keep")
			want := fmt.Sprintf("OK r-%d-%d keep", cycle, i)
			if err != nil || reply != want {
				t.Fatalf("cycle %d old conn %d after recovery: err=%v reply=%q", cycle, i, err, reply)
			}
		}

		if got := countBackendEntries(h.name, be.Address()); got != 1 {
			t.Fatalf("cycle %d: duplicate backend entries after recover: %d", cycle, got)
		}
	}

	// Counters must be exactly the live sessions (no duplicated counting).
	waitActiveCount(t, h.name, be.Address(), n, 3*time.Second)

	for _, c := range clients {
		c.Close()
	}
	waitActiveCount(t, h.name, be.Address(), 0, 5*time.Second)
}

/* ================================================================== */
/* A4: 200 connections, 5 flaps in ~1s, no leak / consistent pool     */
/* ================================================================== */

func TestDrainConcurrent(t *testing.T) {

	be := newFakeBackend(t)
	cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "2s", "50ms", "probe")
	h := startHarness(t, cfg)

	waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

	const n = 200

	// Open 200 real connections concurrently, each with a warm round trip.
	clients := make([]*testClient, n)
	var dialWG sync.WaitGroup
	var dialFail int64
	for i := 0; i < n; i++ {
		dialWG.Add(1)
		go func(i int) {
			defer dialWG.Done()
			c := dialProxy(t, h.proxyAddr)
			if _, err := c.Echo(fmt.Sprintf("c-warm-%d", i), "x"); err != nil {
				atomic.AddInt64(&dialFail, 1)
				c.Close()
				return
			}
			clients[i] = c
		}(i)
	}
	dialWG.Wait()
	if dialFail != 0 {
		t.Fatalf("failed to establish %d connections (failures=%d)", n, dialFail)
	}
	waitActiveCount(t, h.name, be.Address(), n, 8*time.Second)
	t.Logf("established %d concurrent connections", n)

	// Each connection runs request traffic for the whole flap window.
	var reqOK, reqErr int64
	stopTraffic := make(chan struct{})
	var trafficWG sync.WaitGroup
	for i, c := range clients {
		trafficWG.Add(1)
		go func(i int, c *testClient) {
			defer trafficWG.Done()
			j := 0
			for {
				select {
				case <-stopTraffic:
					return
				default:
				}
				seq := fmt.Sprintf("c-%d-%d", i, j)
				j++
				reply, err := c.Echo(seq, "load")
				if err == nil && reply == "OK "+seq+" load" {
					atomic.AddInt64(&reqOK, 1)
				} else {
					atomic.AddInt64(&reqErr, 1)
				}
			}
		}(i, c)
	}

	// Five healthy<->unhealthy alternations inside roughly one second.
	for cycle := 0; cycle < 5; cycle++ {
		be.SetHealthy(false)
		time.Sleep(110 * time.Millisecond)
		be.SetHealthy(true)
		time.Sleep(80 * time.Millisecond)
	}
	// End in a definitely-healthy state and let the fast healthcheck converge.
	be.SetHealthy(true)

	// Stop traffic and tear down every client connection.
	close(stopTraffic)
	trafficWG.Wait()
	for _, c := range clients {
		c.Close()
	}

	// No counter leak on the proxy side and no socket leak on the backend.
	waitActiveCount(t, h.name, be.Address(), 0, 8*time.Second)
	waitFor(t, 5*time.Second, 20*time.Millisecond, func() bool {
		return be.ActiveConns() == 0
	}, "fake backend accepted connections to drain")

	// Final selectable set must match the final healthy state.
	waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)
	NewConnectionMustSucceed(t, h.proxyAddr)
	if got := countBackendEntries(h.name, be.Address()); got != 1 {
		t.Fatalf("final backend entries = %d, want 1", got)
	}

	t.Logf("concurrent run done: requests ok=%d err=%d", reqOK, reqErr)
	if atomic.LoadInt64(&reqErr) > 0 {
		t.Logf("note: %d request errors during flapping (short scheduling windows)", reqErr)
	}
}

/* ================================================================== */
/* A5: zero budget immediate removal; kind=none never drains           */
/* ================================================================== */

func TestDrainZeroBudget(t *testing.T) {

	t.Run("zero_budget_immediate_removal", func(t *testing.T) {
		be := newFakeBackend(t)
		cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "0", fastIntervalStr, "probe")
		h := startHarness(t, cfg)
		waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

		const n = 6
		clients := make([]*testClient, n)
		closed := make([]chan time.Time, n)
		for i := 0; i < n; i++ {
			c := dialProxy(t, h.proxyAddr)
			if err := c.Hold(fmt.Sprintf("z%d", i)); err != nil {
				t.Fatalf("hold %d: %v", i, err)
			}
			clients[i] = c
			ch := make(chan time.Time, 1)
			closed[i] = ch
			cc := c
			go func(ch chan time.Time) {
				at, err := cc.WaitClosed(8 * time.Second)
				if err == nil {
					ch <- at
				} else {
					ch <- time.Time{}
				}
			}(ch)
		}
		waitActiveCount(t, h.name, be.Address(), n, 3*time.Second)

		be.SetHealthy(false)

		// Immediate removal: the backend converges to drained with zero count
		// quickly and new connections are rejected.
		waitPhase(t, h.name, be.Address(), core.PhaseDrained, 3*time.Second)
		waitActiveCount(t, h.name, be.Address(), 0, 3*time.Second)
		NewConnectionMustFail(t, h.proxyAddr, 3*time.Second)

		for i, ch := range closed {
			select {
			case at := <-ch:
				if at.IsZero() {
					t.Fatalf("zero-budget hold %d was not closed", i)
				}
			case <-time.After(4 * time.Second):
				t.Fatalf("zero-budget hold %d closure timeout", i)
			}
		}
		for _, c := range clients {
			c.Close()
		}
	})

	t.Run("healthcheck_none_no_drain", func(t *testing.T) {
		be := newFakeBackend(t)
		// Even with a drain budget configured, kind=none must bypass the
		// whole healthcheck/drain machinery.
		cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "2s", fastIntervalStr, "none")
		h := startHarness(t, cfg)
		waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

		c := dialProxy(t, h.proxyAddr)
		defer c.Close()

		deadline := time.Now().Add(800 * time.Millisecond)
		samples := 0
		for time.Now().Before(deadline) {
			st, ok := backendSnapshot(t, h.name, be.Address())
			if !ok {
				t.Fatal("backend missing from stats for kind=none")
			}
			if st.Phase != core.PhaseActive || !st.Live {
				t.Fatalf("kind=none backend entered drain state: phase=%q live=%v", st.Phase, st.Live)
			}
			samples++
			reply, err := c.Echo(fmt.Sprintf("none-%d", samples), "x")
			if err != nil || reply != fmt.Sprintf("OK none-%d x", samples) {
				t.Fatalf("kind=none traffic failed at sample %d: err=%v reply=%q", samples, err, reply)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if samples < 10 {
			t.Fatalf("only %d state samples collected", samples)
		}
	})
}

/* ================================================================== */
/* A6: backend deleted during drain cleans connections and counts     */
/* ================================================================== */

func TestDrainDeleteDuring(t *testing.T) {

	beA := newFakeBackend(t)
	beB := newFakeBackend(t)

	// Initially only A is in the static pool.
	cfg := drainConfig("127.0.0.1:0", []string{beA.Address()}, "2s", fastIntervalStr, "probe")
	h := startHarness(t, cfg)
	waitPhase(t, h.name, beA.Address(), core.PhaseActive, 5*time.Second)

	const n = 8
	clients := make([]*testClient, n)
	closed := make([]chan time.Time, n)
	for i := 0; i < n; i++ {
		c := dialProxy(t, h.proxyAddr)
		if err := c.Hold(fmt.Sprintf("d%d", i)); err != nil {
			t.Fatalf("hold A-%d: %v", i, err)
		}
		clients[i] = c
		ch := make(chan time.Time, 1)
		closed[i] = ch
		cc := c
		go func(ch chan time.Time) {
			at, err := cc.WaitClosed(10 * time.Second)
			if err == nil {
				ch <- at
			} else {
				ch <- time.Time{}
			}
		}(ch)
	}
	waitActiveCount(t, h.name, beA.Address(), n, 3*time.Second)

	// A becomes unhealthy and enters the drain window.
	beA.SetHealthy(false)
	waitPhase(t, h.name, beA.Address(), core.PhaseDraining, 3*time.Second)

	// Discovery/management removes A and reports B as the current pool.
	h.server.ApplyBackendsUpdate([]core.Backend{{Target: beB.Target()}})

	// A's entry, counters and connections must be cleaned together.
	waitBackendGone(t, h.name, beA.Address(), 5*time.Second)
	for i, ch := range closed {
		select {
		case at := <-ch:
			if at.IsZero() {
				t.Fatalf("deleted-during-drain hold %d was not closed", i)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("deleted-during-drain hold %d closure timeout", i)
		}
	}
	waitFor(t, 5*time.Second, 20*time.Millisecond, func() bool {
		return beA.ActiveConns() == 0
	}, "deleted backend sockets cleaned")

	// B is the unique remaining selectable backend and serves new traffic.
	waitPhase(t, h.name, beB.Address(), core.PhaseActive, 5*time.Second)
	NewConnectionMustSucceed(t, h.proxyAddr)

	backends := snapshotBackends(h.name)
	if len(backends) != 1 || backends[0].Address() != beB.Address() {
		t.Fatalf("pool after deletion = %+v, want exactly [B=%s]", backends, beB.Address())
	}
	if got := countBackendEntries(h.name, beA.Address()); got != 0 {
		t.Fatalf("deleted backend A still has %d entries", got)
	}

	for _, c := range clients {
		c.Close()
	}
}

/* ================================================================== */
/* A7: reaction latency P95 <= one healthcheck interval + 200ms       */
/* ================================================================== */

func TestDrainLatency(t *testing.T) {

	const interval = 200 * time.Millisecond
	const samples = 10
	const holds = 4

	be := newFakeBackend(t)
	cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "2s", "200ms", "probe")
	h := startHarness(t, cfg)
	waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

	// Keep a few long-lived sessions open so the draining phase stays
	// observable (with zero connections the scheduler correctly converges
	// draining->drained inside the same transition event).
	holdClients := make([]*testClient, holds)
	for i := 0; i < holds; i++ {
		c := dialProxy(t, h.proxyAddr)
		if err := c.Hold(fmt.Sprintf("lat-%d", i)); err != nil {
			t.Fatalf("hold %d: %v", i, err)
		}
		holdClients[i] = c
	}
	waitActiveCount(t, h.name, be.Address(), holds, 3*time.Second)

	bound := interval + 200*time.Millisecond
	latencies := make([]time.Duration, 0, samples)

	for i := 0; i < samples; i++ {
		// Make sure the backend is healthy/selectable before each sample.
		be.SetHealthy(true)
		waitPhase(t, h.name, be.Address(), core.PhaseActive, 3*time.Second)
		time.Sleep(50 * time.Millisecond)

		t0 := time.Now()
		be.SetHealthy(false)

		var d time.Duration
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if st, ok := backendSnapshot(t, h.name, be.Address()); ok && st.Phase == core.PhaseDraining {
				d = time.Since(t0)
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if d == 0 {
			st, exists := backendSnapshot(t, h.name, be.Address())
			t.Fatalf("sample %d: backend never reached draining (exists=%v stats=%+v)", i, exists, st)
		}
		latencies = append(latencies, d)
		t.Logf("latency sample %02d: %v (bound %v)", i, d, bound)

		// The first sample additionally proves election exclusion tracks the
		// phase transition on the real data path.
		if i == 0 {
			NewConnectionMustFail(t, h.proxyAddr, 3*time.Second)
		}

		// Recover before the 2s drain budget; the next iteration re-arms.
		be.SetHealthy(true)
		waitPhase(t, h.name, be.Address(), core.PhaseActive, 3*time.Second)
	}

	// P95 via nearest-rank over the samples.
	sorted := make([]time.Duration, len(latencies))
	copy(sorted, latencies)
	for i := 0; i < len(sorted); i++ {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[j] < sorted[i] {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}
	rank := int(float64(len(sorted))*0.95 + 0.999) // ceil
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	p95 := sorted[rank-1]
	t.Logf("P95 toggle->draining = %v; max=%v; requirement bound=%v", p95, sorted[len(sorted)-1], bound)
	if p95 > bound {
		t.Fatalf("P95 latency %v exceeds interval+200ms bound %v (samples=%v)", p95, bound, latencies)
	}

	for _, c := range holdClients {
		c.Close()
	}
	waitActiveCount(t, h.name, be.Address(), 0, 5*time.Second)
}

/* ================================================================== */
/* A8: management API state self-consistency during alternation         */
/* ================================================================== */

type apiStatsResponse struct {
	ActiveConnections uint `json:"active_connections"`
	Backends          []struct {
		Host  string `json:"host"`
		Port  string `json:"port"`
		Stats struct {
			Live              bool   `json:"live"`
			Discovered        bool   `json:"discovered"`
			Phase             string `json:"phase"`
			ActiveConnections uint   `json:"active_connections"`
		} `json:"stats"`
	} `json:"backends"`
}

func startTestAPI(t *testing.T) string {
	t.Helper()
	port := freePort(t)
	api.Start(config.ApiConfig{Enabled: true, Bind: "127.0.0.1:" + port})

	base := "http://127.0.0.1:" + port
	waitFor(t, 5*time.Second, 20*time.Millisecond, func() bool {
		resp, err := http.Get(base + "/ping")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == 200
	}, "test API to come up")
	return port
}

// fetchAPIStats is the fatal-on-error variant used from the test goroutine.
func fetchAPIStats(t *testing.T, base, name string) *apiStatsResponse {
	t.Helper()
	out := tryFetchAPIStats(base, name)
	if out == nil {
		t.Fatalf("GET stats %s/%s failed", base, name)
	}
	return out
}

// tryFetchAPIStats is safe to call from poller goroutines: it returns nil on
// any transport/decode error and lets the caller skip the sample.
func tryFetchAPIStats(base, name string) *apiStatsResponse {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(base + "/servers/" + name + "/stats")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil
	}
	var out apiStatsResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil
	}
	return &out
}

// selectionProbe returns true if a brand-new connection can complete an echo
// through the proxy right now.
func selectionProbe(proxyAddr string) bool {
	c, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
	if err != nil {
		return false
	}
	defer c.Close()
	rc := bufio.NewReader(c)
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Write([]byte("ECHO sel probe\n")); err != nil {
		return false
	}
	line, err := rc.ReadString('\n')
	if err != nil {
		return false
	}
	return trimLine(line) == "OK sel probe"
}

// waitHTTPPhase polls the real management HTTP stats endpoint until the
// target backend reports the expected phase (with the matching live flag).
func waitHTTPPhase(t *testing.T, base, name, host, port, want string, timeout time.Duration) {
	t.Helper()
	wantLive := want == core.PhaseActive
	waitFor(t, timeout, 15*time.Millisecond, func() bool {
		s := fetchAPIStats(t, base, name)
		for _, b := range s.Backends {
			if b.Host == host && b.Port == port {
				return b.Stats.Phase == want && b.Stats.Live == wantLive
			}
		}
		return false
	}, fmt.Sprintf("HTTP phase=%s for %s:%s", want, host, port))
}

func TestDrainStateConsistency(t *testing.T) {

	be := newFakeBackend(t)
	cfg := drainConfig("127.0.0.1:0", []string{be.Address()}, "5s", fastIntervalStr, "probe")
	h := startHarness(t, cfg)
	waitPhase(t, h.name, be.Address(), core.PhaseActive, 5*time.Second)

	apiPort := startTestAPI(t)
	apiBase := "http://127.0.0.1:" + apiPort

	// Persistent connections that keep the backend count non-zero.
	const n = 20
	clients := make([]*testClient, n)
	for i := range clients {
		c := dialProxy(t, h.proxyAddr)
		if err := c.Hold(fmt.Sprintf("s%d", i)); err != nil {
			t.Fatalf("hold %d: %v", i, err)
		}
		clients[i] = c
	}
	waitActiveCount(t, h.name, be.Address(), n, 3*time.Second)

	var mu sync.Mutex
	var violations []string
	observedPhases := make(map[string]int)
	var samples int64

	pollStop := make(chan struct{})
	var pollWG sync.WaitGroup
	pollWG.Add(1)
	go func() {
		defer pollWG.Done()
		// High-frequency management-interface queries during the whole
		// alternation. Each response is checked for internal self-consistency:
		// exactly one entry for the backend and phase/live agreement. The
		// election-vs-API cross-check is done separately at controlled,
		// phase-known points below so the two observations refer to the same
		// scheduler state epoch (the scheduler serializes snapshots and
		// elections on one goroutine).
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-pollStop:
				return
			case <-ticker.C:
			}

			s := tryFetchAPIStats(apiBase, h.name)
			if s == nil {
				continue
			}
			atomic.AddInt64(&samples, 1)

			matches := 0
			var phase string
			var live bool
			for _, b := range s.Backends {
				if b.Host != be.host || b.Port != be.port {
					continue
				}
				matches++
				phase = b.Stats.Phase
				live = b.Stats.Live
			}

			mu.Lock()
			observedPhases[phase]++
			if matches != 1 {
				violations = append(violations, fmt.Sprintf("sample: matching backend entries=%d (want 1)", matches))
			} else {
				switch phase {
				case core.PhaseActive:
					if !live {
						violations = append(violations, "phase=active but live=false")
					}
				case core.PhaseDraining, core.PhaseDrained:
					if live {
						violations = append(violations, fmt.Sprintf("phase=%s but live=true", phase))
					}
				default:
					violations = append(violations, "unknown phase "+phase)
				}
			}
			mu.Unlock()
		}
	}()

	// Controlled drain/recover cycles: observe the phase through the real
	// HTTP management API FIRST, then exercise election on the real TCP
	// path while that state is stable (the next toggle happens only after
	// the election check).
	for cycle := 0; cycle < 5; cycle++ {
		be.SetHealthy(false)
		waitHTTPPhase(t, apiBase, h.name, be.host, be.port, core.PhaseDraining, 3*time.Second)
		NewConnectionMustFail(t, h.proxyAddr, 3*time.Second)

		be.SetHealthy(true)
		waitHTTPPhase(t, apiBase, h.name, be.host, be.port, core.PhaseActive, 3*time.Second)
		NewConnectionMustSucceed(t, h.proxyAddr)
	}

	// One more stable active observation before stopping the poller.
	waitHTTPPhase(t, apiBase, h.name, be.host, be.port, core.PhaseActive, 3*time.Second)

	close(pollStop)
	pollWG.Wait()

	mu.Lock()
	t.Logf("API samples=%d observed phases=%v violations=%d", atomic.LoadInt64(&samples), observedPhases, len(violations))
	for i, v := range violations {
		if i >= 10 {
			t.Logf("... and %d more violations", len(violations)-10)
			break
		}
		t.Logf("VIOLATION: %s", v)
	}
	mu.Unlock()

	if len(violations) != 0 {
		t.Fatalf("management API returned %d self-consistency violations", len(violations))
	}

	mu.Lock()
	sawDraining := observedPhases[core.PhaseDraining] > 0
	sawActive := observedPhases[core.PhaseActive] > 0
	mu.Unlock()
	if !sawDraining || !sawActive {
		t.Fatalf("test did not observe both phases: active=%v draining=%v", sawActive, sawDraining)
	}

	// Count converges after the persistent connections end; the healthy
	// backend stays active (zero connections is not a drain terminal state).
	for _, c := range clients {
		c.Close()
	}
	waitFor(t, 4*time.Second, 20*time.Millisecond, func() bool {
		s := fetchAPIStats(t, apiBase, h.name)
		for _, b := range s.Backends {
			if b.Host == be.host && b.Port == be.port {
				return b.Stats.ActiveConnections == 0
			}
		}
		return false
	}, "API active_connections to reach zero")

	s := fetchAPIStats(t, apiBase, h.name)
	for _, b := range s.Backends {
		if b.Host == be.host && b.Port == be.port {
			if b.Stats.Phase != core.PhaseActive || !b.Stats.Live {
				t.Fatalf("final healthy backend state = phase=%q live=%v", b.Stats.Phase, b.Stats.Live)
			}
		}
	}
}
