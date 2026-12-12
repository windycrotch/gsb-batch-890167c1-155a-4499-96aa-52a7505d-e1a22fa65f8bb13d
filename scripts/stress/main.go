// Command stress drives the game server through its real WebSocket entry to
// verify the reconnect performance and lifecycle/memory budgets from the
// task:
//
//	200 concurrent connections form 100 matches; 50 players reconnect 3 times
//	each with their stable rejoin token (150 rejoin requests). The server
//	reports per-request processing percentiles (P95 <= 50ms, P99 <= 150ms).
//
// After the load phase every connection is closed and the matches time out
// (short grace): the script polls the server's live registries and requires
// sessions, seats, player bindings and arenas to reach zero within 5s, and
// reports GC heap growth (must stay <= 8MB) and goroutine count change.
//
// It uses only local loopback and the in-process server stack; no external
// credentials or content server are involved (reporting is disabled and all
// players are guests).
//
// Run from the repository root:
//
//	go run ./scripts/stress
//	go run ./scripts/stress -conns 200 -players 50 -cycles 3 -grace 200ms -ttl 200ms
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/goplease-game/game-server/api"
	"github.com/goplease-game/game-server/report"
	"github.com/goplease-game/game-server/ws"
	"github.com/gorilla/websocket"
)

type wsMsg struct {
	Action api.Action      `json:"action"`
	Data   json.RawMessage `json:"data"`
}

type stressClient struct {
	conn *websocket.Conn
	msgs chan wsMsg
}

func dialWS(url string) (*stressClient, error) {
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		return nil, err
	}
	c := &stressClient{conn: conn, msgs: make(chan wsMsg, 256)}
	go func() {
		defer close(c.msgs)
		for {
			var m wsMsg
			if err := conn.ReadJSON(&m); err != nil {
				return
			}
			c.msgs <- m
		}
	}()
	return c, nil
}

func (c *stressClient) send(action api.Action, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return c.conn.WriteJSON(api.InMessage{Action: action, Data: raw})
}

// waitAction reads until the given action arrives or the timeout elapses.
func (c *stressClient) waitAction(action api.Action, timeout time.Duration) (wsMsg, bool) {
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return wsMsg{}, false
		}
		select {
		case m, ok := <-c.msgs:
			if !ok {
				return wsMsg{}, false
			}
			if m.Action == action {
				return m, true
			}
		case <-time.After(remaining):
			return wsMsg{}, false
		}
	}
}

func rejoinToken(m wsMsg) string {
	var g struct {
		RejoinToken string `json:"rejoin_token"`
	}
	_ = json.Unmarshal(m.Data, &g)
	return g.RejoinToken
}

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

func main() {
	conns := flag.Int("conns", 200, "number of concurrent WebSocket connections")
	players := flag.Int("players", 50, "number of players that reconnect")
	cycles := flag.Int("cycles", 3, "reconnect cycles per player")
	grace := flag.Duration("grace", 200*time.Millisecond, "reconnect grace window")
	ttl := flag.Duration("ttl", 200*time.Millisecond, "friend-room code TTL")
	flag.Parse()

	if *players > *conns {
		fmt.Fprintln(os.Stderr, "players must be <= conns")
		os.Exit(2)
	}

	hub := ws.NewHub(nil)
	var metricMu sync.Mutex
	var handled []time.Duration
	gs := ws.NewGameServer(hub, report.NewReporter("", ""),
		ws.WithReconnectGrace(*grace),
		ws.WithFriendRoomTTL(*ttl),
		ws.WithRejoinMetrics(func(d time.Duration) {
			metricMu.Lock()
			handled = append(handled, d)
			metricMu.Unlock()
		}),
	)
	go hub.Run()
	go gs.Run()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen: %v\n", err)
		os.Exit(2)
	}
	httpSrv := &http.Server{Handler: http.HandlerFunc(hub.ServeWS)}
	go func() { _ = httpSrv.Serve(listener) }()
	defer httpSrv.Close()

	url := "ws://" + listener.Addr().String() + "/play/"
	fmt.Printf("[stress] server on %s (conns=%d players=%d cycles=%d grace=%s ttl=%s)\n",
		url, *conns, *players, *cycles, *grace, *ttl)

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)
	goroutinesBefore := runtime.NumGoroutine()

	var allMu sync.Mutex
	allClients := make([]*stressClient, 0, *conns+*players**cycles)
	addClient := func(c *stressClient) {
		allMu.Lock()
		allClients = append(allClients, c)
		allMu.Unlock()
	}

	// --- Open all connections and form matches. ---
	clients := make([]*stressClient, *conns)
	tokens := make([]string, *conns)
	for i := 0; i < *conns; i++ {
		c, err := dialWS(url)
		if err != nil {
			fmt.Fprintf(os.Stderr, "dial %d: %v\n", i, err)
			os.Exit(2)
		}
		clients[i] = c
		addClient(c)
	}
	for i, c := range clients {
		if err := c.send(api.NewGameAction, nil); err != nil {
			fmt.Fprintf(os.Stderr, "new_game %d: %v\n", i, err)
			os.Exit(2)
		}
	}
	for i, c := range clients {
		m, ok := c.waitAction(api.NewGameAction, 10*time.Second)
		if !ok {
			fmt.Fprintf(os.Stderr, "player %d did not receive new_game\n", i)
			os.Exit(2)
		}
		tokens[i] = rejoinToken(m)
		if tokens[i] == "" {
			fmt.Fprintf(os.Stderr, "player %d has no rejoin token\n", i)
			os.Exit(2)
		}
	}
	for _, c := range clients {
		_ = c.send(api.ReadyToPlay, nil)
	}
	if !waitUntil(10*time.Second, func() bool { return gs.SessionCount() == *conns/2 }) {
		fmt.Fprintf(os.Stderr, "matches not formed: sessions=%d want %d\n", gs.SessionCount(), *conns/2)
		os.Exit(2)
	}
	fmt.Printf("[stress] formed %d matches, live connections=%d\n", gs.SessionCount(), gs.ClientCount())

	// --- Friend-room convergence warmup for the cleanup phase. ---
	const rooms = 12
	roomOwners := make([]*stressClient, rooms)
	roomCodes := make([]string, rooms)
	for i := 0; i < rooms; i++ {
		c, err := dialWS(url)
		if err != nil {
			fmt.Fprintf(os.Stderr, "room owner dial: %v\n", err)
			os.Exit(2)
		}
		roomOwners[i] = c
		addClient(c)
		_ = c.send(api.CreateFriendGameAction, nil)
		m, ok := c.waitAction(api.FriendRoomCreatedAction, 5*time.Second)
		if !ok {
			fmt.Fprintln(os.Stderr, "no friend_room_created")
			os.Exit(2)
		}
		var resp struct {
			JoinCode string `json:"join_code"`
		}
		_ = json.Unmarshal(m.Data, &resp)
		roomCodes[i] = resp.JoinCode
	}
	for i := 0; i < rooms/2; i++ {
		_ = roomOwners[i].send(api.CancelFriendRoomAction, map[string]string{"join_code": roomCodes[i]})
		roomOwners[i].waitAction(api.FriendRoomCancelledAction, 2*time.Second)
	}
	time.Sleep(700 * time.Millisecond) // remaining codes expire (TTL 200ms + sweep)
	if n := gs.FriendRoomCount(); n != 0 {
		fmt.Fprintf(os.Stderr, "friend rooms not converged: %d live\n", n)
		os.Exit(2)
	}

	// --- Reconnect load: 50 players x 3 cycles, concurrently. ---
	var rttMu sync.Mutex
	var rtts []time.Duration
	var wg sync.WaitGroup
	loadStart := time.Now()
	for i := 0; i < *players; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			prev := clients[i]
			for cycle := 0; cycle < *cycles; cycle++ {
				next, err := dialWS(url)
				if err != nil {
					fmt.Fprintf(os.Stderr, "reconnect dial player %d cycle %d: %v\n", i, cycle, err)
					return
				}
				addClient(next)
				start := time.Now()
				_ = next.send(api.RejoinMatchAction, map[string]any{"token": tokens[i]})
				m, ok := next.waitAction(api.NewGameAction, 5*time.Second)
				if !ok || rejoinToken(m) != tokens[i] {
					fmt.Fprintf(os.Stderr, "reconnect player %d cycle %d failed (ok=%v)\n", i, cycle, ok)
					return
				}
				rttMu.Lock()
				rtts = append(rtts, time.Since(start))
				rttMu.Unlock()
				_ = prev.conn.Close()
				prev = next
			}
		}(i)
	}
	wg.Wait()
	loadElapsed := time.Since(loadStart)

	deadline := time.Now().Add(5 * time.Second)
	for {
		metricMu.Lock()
		n := len(handled)
		metricMu.Unlock()
		if n == *players**cycles || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	metricMu.Lock()
	serverDurations := append([]time.Duration(nil), handled...)
	metricMu.Unlock()

	fmt.Printf("[stress] reconnect load done in %s (%d requests)\n", loadElapsed, len(serverDurations))
	fmt.Printf("[stress] server handling P50=%v P95=%v P99=%v max=%v\n",
		percentile(serverDurations, 50), percentile(serverDurations, 95),
		percentile(serverDurations, 99), percentile(serverDurations, 100))
	fmt.Printf("[stress] client RTT      P50=%v P95=%v P99=%v max=%v\n",
		percentile(rtts, 50), percentile(rtts, 95), percentile(rtts, 99), percentile(rtts, 100))

	failed := false
	if p95 := percentile(serverDurations, 95); p95 > 50*time.Millisecond {
		fmt.Printf("FAIL budget: server P95=%v > 50ms\n", p95)
		failed = true
	}
	if p99 := percentile(serverDurations, 99); p99 > 150*time.Millisecond {
		fmt.Printf("FAIL budget: server P99=%v > 150ms\n", p99)
		failed = true
	}
	if gs.SessionCount() != *conns/2 {
		fmt.Printf("FAIL stability: sessions=%d want %d after reconnect churn\n", gs.SessionCount(), *conns/2)
		failed = true
	}

	// --- Cleanup phase: drop every connection; grace timeouts settle matches. ---
	cleanupStart := time.Now()
	allMu.Lock()
	for _, c := range allClients {
		_ = c.conn.Close()
	}
	allClients = nil
	allMu.Unlock()

	released := waitUntil(5*time.Second, func() bool {
		return gs.SessionCount() == 0 && gs.SeatCount() == 0 &&
			gs.PlayerSessionCount() == 0 && gs.ArenaCount() == 0 &&
			gs.FriendRoomCount() == 0 && gs.ClientCount() == 0
	})
	cleanupElapsed := time.Since(cleanupStart)
	if !released {
		fmt.Printf("FAIL release within 5s: sessions=%d seats=%d playerSessions=%d arenas=%d rooms=%d clients=%d\n",
			gs.SessionCount(), gs.SeatCount(), gs.PlayerSessionCount(), gs.ArenaCount(), gs.FriendRoomCount(), gs.ClientCount())
		failed = true
	} else {
		fmt.Printf("[stress] all registries and connections released in %s (<=5s)\n", cleanupElapsed)
	}

	time.Sleep(300 * time.Millisecond)
	runtime.GC()
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	runtime.GC()

	goroutinesAfter := runtime.NumGoroutine()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	heapGrowth := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
	fmt.Printf("[stress] goroutines %d -> %d (delta %d); HeapAlloc growth %.2f MB (budget 8MB)\n",
		goroutinesBefore, goroutinesAfter, goroutinesAfter-goroutinesBefore,
		float64(heapGrowth)/(1024*1024))
	if heapGrowth > 8<<20 {
		fmt.Printf("FAIL memory: HeapAlloc growth %d bytes > 8MB\n", heapGrowth)
		failed = true
	}
	if d := goroutinesAfter - goroutinesBefore; d > 16 {
		fmt.Printf("FAIL goroutine leak: delta %d > 16\n", d)
		failed = true
	}

	if failed {
		fmt.Println("[stress] RESULT: FAIL")
		os.Exit(1)
	}
	fmt.Println("[stress] RESULT: PASS (all latency, release and memory budgets met)")
}

// waitUntil polls cond until true or the timeout elapses.
func waitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}
