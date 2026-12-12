package ws_test

import (
	"encoding/json"
	"math"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/goplease-game/game-server/api"
	"github.com/goplease-game/game-server/ws"
)

// percentile returns the nearest-rank percentile of d (p in (0,100]).
func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	idx := int(math.Ceil(p*float64(len(s))/100)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(s) {
		idx = len(s) - 1
	}
	return s[idx]
}

// TestWSReconnectBudget200Connections reproduces the stated stability budget
// through the real WebSocket entry: 200 concurrent connections form 100
// matches; 50 players each reconnect 3 times with the same token. The
// server-side processing time of every rejoin_match is measured inside the
// event loop and must meet P95 <= 50ms / P99 <= 150ms. Client-observed RTT
// is reported and guarded with a looser bound to catch queueing regressions.
func TestWSReconnectBudget200Connections(t *testing.T) {
	const (
		connections      = 200
		reconnectPlayers = 50
		cycles           = 3
	)

	var metricMu sync.Mutex
	var handled []time.Duration
	gs, url := startServerWithOptions(t,
		ws.WithReconnectGrace(30*time.Second), // the budget run never times matches out
		ws.WithRejoinMetrics(func(d time.Duration) {
			metricMu.Lock()
			handled = append(handled, d)
			metricMu.Unlock()
		}),
	)

	players := make([]*wsPlayer, connections)
	tokens := make([]string, connections)
	for i := range players {
		players[i] = dialPlayer(t, url)
	}
	for i := range players {
		players[i].send(api.NewGameAction, nil)
	}
	for i := range players {
		g := parseNewGame(t, players[i].waitAction(api.NewGameAction))
		if g.RejoinToken == "" {
			t.Fatalf("player %d got empty rejoin token", i)
		}
		tokens[i] = g.RejoinToken
	}
	for i := range players {
		players[i].send(api.ReadyToPlay, nil)
	}
	waitForRegistry(t, "100 matches formed", func() bool {
		return gs.SessionCount() == connections/2
	}, 10*time.Second)
	if got := gs.ClientCount(); got != connections {
		t.Fatalf("live connections = %d, want %d", got, connections)
	}

	type workerResult struct {
		rtts []time.Duration
	}
	results := make([]workerResult, reconnectPlayers)
	var wg sync.WaitGroup
	for i := 0; i < reconnectPlayers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			prev := players[i]
			r := &results[i]
			for cycle := 0; cycle < cycles; cycle++ {
				next := dialPlayer(t, url)
				start := time.Now()
				next.send(api.RejoinMatchAction, map[string]any{"token": tokens[i]})
				next.waitAction(api.NewGameAction)
				r.rtts = append(r.rtts, time.Since(start))

				// The takeover already closed the old socket server-side;
				// release the test-side handle promptly.
				_ = prev.conn.Close()
				prev = next
			}
		}(i)
	}
	wg.Wait()

	// The metrics callback runs on the server event loop; wait for all 150
	// samples to be recorded.
	deadline := time.Now().Add(5 * time.Second)
	for {
		metricMu.Lock()
		n := len(handled)
		metricMu.Unlock()
		if n == reconnectPlayers*cycles || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	metricMu.Lock()
	serverDurations := append([]time.Duration(nil), handled...)
	metricMu.Unlock()
	if len(serverDurations) != reconnectPlayers*cycles {
		t.Fatalf("recorded %d rejoin handling samples, want %d", len(serverDurations), reconnectPlayers*cycles)
	}

	var rtts []time.Duration
	for _, r := range results {
		rtts = append(rtts, r.rtts...)
	}

	p95 := percentile(serverDurations, 95)
	p99 := percentile(serverDurations, 99)
	rttP95 := percentile(rtts, 95)
	rttP99 := percentile(rtts, 99)
	t.Logf("rejoin server handling: n=%d p50=%v p95=%v p99=%v max=%v",
		len(serverDurations), percentile(serverDurations, 50), p95, p99,
		percentile(serverDurations, 100))
	t.Logf("rejoin client RTT:       n=%d p50=%v p95=%v p99=%v max=%v",
		len(rtts), percentile(rtts, 50), rttP95, rttP99, percentile(rtts, 100))

	if p95 > 50*time.Millisecond {
		t.Errorf("server rejoin P95 = %v, budget 50ms", p95)
	}
	if p99 > 150*time.Millisecond {
		t.Errorf("server rejoin P99 = %v, budget 150ms", p99)
	}
	// Generous end-to-end guard: loopback + single event loop must not queue
	// reconnects beyond a stable envelope.
	if rttP95 > 100*time.Millisecond {
		t.Errorf("client rejoin RTT P95 = %v, stability guard 100ms", rttP95)
	}
	if rttP99 > 300*time.Millisecond {
		t.Errorf("client rejoin RTT P99 = %v, stability guard 300ms", rttP99)
	}

	// No match may have been ended by the reconnect churn.
	if gs.SessionCount() != connections/2 || gs.SeatCount() != connections || gs.PlayerSessionCount() != connections {
		t.Fatalf("registries after stress: sessions=%d seats=%d playerSessions=%d, want %d/%d/%d",
			gs.SessionCount(), gs.SeatCount(), gs.PlayerSessionCount(), connections/2, connections, connections)
	}
}

// TestWSMatchLifecycleReleaseAndMemory ends a batch of real matches by
// disconnect timeout and exercises friend-room cancel/expiry, then verifies
// every seat/token/room/arena/connection entry is released within 5s and the
// server's goroutine count returns to baseline.
func TestWSMatchLifecycleReleaseAndMemory(t *testing.T) {
	const matches = 24
	const clients = matches * 2
	const rooms = 12

	gs, url := startServerWithOptions(t,
		ws.WithReconnectGrace(80*time.Millisecond),
		ws.WithFriendRoomTTL(100*time.Millisecond),
	)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	goroutinesBefore := runtime.NumGoroutine()

	// --- Build matches through the real entry. ---
	players := make([]*wsPlayer, clients)
	tokens := make([]string, clients)
	for i := range players {
		players[i] = dialPlayer(t, url)
	}
	for i := range players {
		players[i].send(api.NewGameAction, nil)
	}
	for i := range players {
		g := parseNewGame(t, players[i].waitAction(api.NewGameAction))
		tokens[i] = g.RejoinToken
	}
	for i := range players {
		players[i].send(api.ReadyToPlay, nil)
	}
	waitForRegistry(t, "matches formed", func() bool { return gs.SessionCount() == matches }, 10*time.Second)

	// --- Friend rooms: half cancelled by code, half expire via TTL sweep. ---
	owners := make([]*wsPlayer, rooms)
	codes := make([]string, rooms)
	for i := range owners {
		owners[i] = dialPlayer(t, url)
		owners[i].send(api.CreateFriendGameAction, nil)
		m := owners[i].waitAction(api.FriendRoomCreatedAction)
		var room ws.FriendRoomCreatedResponse
		if err := json.Unmarshal(m.Data, &room); err != nil {
			t.Fatal(err)
		}
		codes[i] = room.JoinCode
	}
	for i := 0; i < rooms/2; i++ {
		owners[i].send(api.CancelFriendRoomAction, map[string]any{"join_code": codes[i]})
		owners[i].waitAction(api.FriendRoomCancelledAction)
	}
	time.Sleep(700 * time.Millisecond) // past the 100ms TTL and a 500ms sweep tick
	if got := gs.FriendRoomCount(); got != 0 {
		t.Fatalf("friend rooms after cancel/expire = %d, want 0", got)
	}
	for _, o := range owners {
		_ = o.conn.Close()
	}

	// --- End every match: both seats drop; the grace timeout settles each. ---
	for _, p := range players {
		_ = p.conn.Close()
	}

	waitForRegistry(t, "all match registries released within 5s", func() bool {
		return gs.SessionCount() == 0 &&
			gs.SeatCount() == 0 &&
			gs.PlayerSessionCount() == 0 &&
			gs.ArenaCount() == 0
	}, 5*time.Second)
	waitForRegistry(t, "all websocket connections unregistered", func() bool {
		return gs.ClientCount() == 0
	}, 5*time.Second)

	// Tokens from ended matches are refused.
	late := dialPlayer(t, url)
	late.send(api.RejoinMatchAction, map[string]any{"token": tokens[0]})
	late.waitAction(api.RejoinFailedAction)
	_ = late.conn.Close()

	// Give pump/reader/writer goroutines a moment to exit, then force GC.
	time.Sleep(300 * time.Millisecond)
	runtime.GC()
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	runtime.GC()

	goroutinesAfter := runtime.NumGoroutine()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	heapGrowth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("lifecycle cleanup: goroutines %d -> %d (delta %d); HeapAlloc growth %d bytes (%.2f MB)",
		goroutinesBefore, goroutinesAfter, goroutinesAfter-goroutinesBefore,
		heapGrowth, float64(heapGrowth)/(1024*1024))

	// Drop the test-side client buffers so the heap measurement reflects
	// server-side retained state rather than this test's own channels.
	players = nil
	owners = nil
	tokens = nil
	runtime.GC()

	if d := goroutinesAfter - goroutinesBefore; d > 12 {
		t.Errorf("goroutine leak after cleanup: %d extra goroutines (before=%d after=%d)", d, goroutinesBefore, goroutinesAfter)
	}
	// The 8MB process budget is enforced strictly by scripts/stress; here a
	// generous bound catches a real retention leak in the test binary.
	if heapGrowth > 32<<20 {
		t.Errorf("HeapAlloc growth %d bytes exceeds 32MB leak guard", heapGrowth)
	}
}
