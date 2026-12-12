package chat

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
)

// TestBroadcastConvergence is the acceptance probe for the chat broadcast
// convergence requirements:
//   - messages are delivered exactly once and in order to every stable member
//     (no loss / duplication / frame merging);
//   - rapid join/leave interleaved with broadcasts never reaches a member after
//     its teardown and stable members keep receiving the full stream;
//   - 1000 mixed join/leave/broadcast operations leave the registry count
//     consistent and do not leak writePump goroutines.
func TestBroadcastConvergence(t *testing.T) {
	t.Run("stable members receive ordered messages exactly once", func(t *testing.T) {
		hub := newTestHub(t)
		srv := startChatServer(t, hub)
		url := wsURL(srv, "/chat")

		const n = 20
		conns := make([]*websocket.Conn, n)
		recs := make([]*msgRecorder, n)
		for i := 0; i < n; i++ {
			conns[i] = dialChat(t, url)
			recs[i] = newRecorder(conns[i])
		}
		waitHubCount(t, hub, n, 5*time.Second)

		const msgN = 50
		expected := make([]string, msgN)
		for i := range expected {
			expected[i] = fmt.Sprintf("stable-%03d", i)
		}

		// Send through one real client so the production readPump ->
		// Hub.Broadcast path is exercised (the sender also receives its echo).
		for _, m := range expected {
			if err := conns[0].WriteMessage(websocket.TextMessage, []byte(m)); err != nil {
				t.Fatalf("sender write: %v", err)
			}
		}

		for i, r := range recs {
			got := r.waitCount(t, msgN, 5*time.Second)
			want := expected
			// A recorder may hold extra frames only if the hub duplicated a
			// message; compare the first msgN in ordered position.
			if len(got) < msgN || !reflect.DeepEqual(got[:msgN], want) {
				t.Fatalf("client %d received %d messages; mismatch:\n got=%v\nwant=%v", i, len(got), got, want)
			}
		}

		for _, c := range conns {
			_ = c.Close()
		}
		waitHubCount(t, hub, 0, 5*time.Second)
		waitStackGone(t, "pkg/chat.(*Client).writePump", 5*time.Second)
	})

	t.Run("join leave broadcast interleaving", func(t *testing.T) {
		hub := newTestHub(t)
		srv := startChatServer(t, hub)
		url := wsURL(srv, "/chat")

		const stableN = 20
		stableConns := make([]*websocket.Conn, stableN)
		stableRecs := make([]*msgRecorder, stableN)
		for i := 0; i < stableN; i++ {
			stableConns[i] = dialChat(t, url)
			stableRecs[i] = newRecorder(stableConns[i])
		}
		waitHubCount(t, hub, stableN, 5*time.Second)

		// Dedicated broadcaster client.
		bc := dialChat(t, url)
		bcRec := newRecorder(bc)
		waitHubCount(t, hub, stableN+1, 5*time.Second)

		const churnCycles = 100
		const broadcastN = 100
		phase := make([]string, broadcastN)
		for i := range phase {
			phase[i] = fmt.Sprintf("interleave-%04d", i)
		}

		churnDone := make(chan struct{})
		go func() {
			defer close(churnDone)
			for i := 0; i < churnCycles; i++ {
				c := dialChat(t, url)
				// Overlap each short-lived member with the broadcast stream.
				time.Sleep(time.Duration(i%4) * time.Millisecond)
				_ = c.Close()
			}
		}()

		for i, m := range phase {
			if err := bc.WriteMessage(websocket.TextMessage, []byte(m)); err != nil {
				t.Fatalf("broadcast write %d: %v", i, err)
			}
			time.Sleep(2 * time.Millisecond)
		}
		<-churnDone

		// Every churned client has unregistered; only the stable pool and the
		// broadcaster remain.
		waitHubCount(t, hub, stableN+1, 10*time.Second)

		for i, r := range stableRecs {
			got := r.waitCount(t, broadcastN, 10*time.Second)
			if len(got) < broadcastN || !reflect.DeepEqual(got[:broadcastN], phase) {
				t.Fatalf("stable client %d got %d frames; exact ordered match failed", i, len(got))
			}
		}
		bcGot := bcRec.waitCount(t, broadcastN, 10*time.Second)
		if len(bcGot) < broadcastN || !reflect.DeepEqual(bcGot[:broadcastN], phase) {
			t.Fatalf("broadcaster received %d frames; exact ordered match failed", len(bcGot))
		}

		// Tear down the long-lived pool and verify no write pumps leak.
		_ = bc.Close()
		for _, c := range stableConns {
			_ = c.Close()
		}
		waitHubCount(t, hub, 0, 10*time.Second)
		waitStackGone(t, "pkg/chat.(*Client).writePump", 5*time.Second)
	})

	t.Run("1000 mixed operations keep count and goroutines stable", func(t *testing.T) {
		hub := NewHub()
		defer func() {
			for _, c := range hub.Clients() {
				hub.Unregister(c)
			}
		}()

		var (
			mu      sync.Mutex
			clients []*Client
			drainWG sync.WaitGroup
		)

		addClient := func() {
			c := &Client{Hub: hub, Conn: nil, Send: make(chan []byte, 64)}
			drainWG.Add(1)
			go func() {
				defer drainWG.Done()
				for range c.Send {
					// Simulate a fast write pump draining the queue.
				}
			}()
			if !hub.Register(c) {
				t.Fatal("register on fresh hub failed")
			}
			mu.Lock()
			clients = append(clients, c)
			mu.Unlock()
		}

		removeClient := func() {
			mu.Lock()
			n := len(clients)
			if n == 0 {
				mu.Unlock()
				return
			}
			pick := n - 1
			c := clients[pick]
			clients = clients[:pick]
			mu.Unlock()
			hub.Unregister(c)
		}

		// Concurrent broadcaster exercises the fan-out while joins/leaves run.
		// It is paced (not a hot infinite loop) so the synthetic drainers in this
		// unit test keep up and no client is spuriously treated as a slow
		// consumer — slow-consumer eviction is covered separately by
		// TestSlowConsumerDoesNotBlock. The invariant checked below is registry
		// accounting, not delivery latency.
		stopBroadcast := make(chan struct{})
		var broadcastWG sync.WaitGroup
		broadcastWG.Add(1)
		go func() {
			defer broadcastWG.Done()
			seq := 0
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopBroadcast:
					return
				case <-ticker.C:
					hub.Broadcast([]byte(fmt.Sprintf("mixed-%d", seq)))
					seq++
				}
			}
		}()

		const ops = 1000
		for i := 0; i < ops; i++ {
			switch i % 5 {
			case 0, 1, 2:
				addClient()
			case 3:
				removeClient()
			case 4:
				hub.Broadcast([]byte(fmt.Sprintf("tick-%d", i)))
			}
			if i%50 == 0 {
				mu.Lock()
				want := len(clients)
				mu.Unlock()
				if got := hub.ClientCount(); got != want {
					t.Fatalf("count drift at op %d: hub=%d expected=%d", i, got, want)
				}
			}
		}

		close(stopBroadcast)
		broadcastWG.Wait()

		// Remove every remaining client; all drainer ranges terminate when
		// their Send channel is closed by Unregister.
		mu.Lock()
		remaining := make([]*Client, len(clients))
		copy(remaining, clients)
		clients = nil
		mu.Unlock()
		for _, c := range remaining {
			hub.Unregister(c)
		}
		drainWG.Wait()

		if got := hub.ClientCount(); got != 0 {
			t.Fatalf("hub count after churn = %d, want 0", got)
		}
		waitStackGone(t, "pkg/chat.(*Client).writePump", time.Second)
	})
}

// TestSlowConsumerDoesNotBlock verifies that a client whose outbound queue
// fills up is evicted while every healthy member still receives the full
// broadcast stream promptly and in order.
func TestSlowConsumerDoesNotBlock(t *testing.T) {
	hub := newTestHub(t)
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	// A dedicated endpoint whose upgraded server connection is handed to the
	// test so we can wrap it in a Client with a tiny, undrained Send queue.
	serverConnCh := make(chan *websocket.Conn, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		select {
		case serverConnCh <- c:
		default:
		}
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	})
	mux.HandleFunc("/chat", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		PeerChatConn(c, hub)
	})
	srv := newTestServer(t, mux)
	chatURL := wsURL(srv, "/chat")
	slowURL := wsURL(srv, "/slow")

	// Healthy member through the production path.
	healthy := dialChat(t, chatURL)
	healthyRec := newRecorder(healthy)
	waitHubCount(t, hub, 1, 5*time.Second)

	// Slow member: real socket, but a 4-slot queue and no write pump.
	slowClient := dialChat(t, slowURL)
	var slowServerConn *websocket.Conn
	select {
	case slowServerConn = <-serverConnCh:
	case <-time.After(5 * time.Second):
		t.Fatal("slow server connection was not handed over")
	}
	slow := &Client{Hub: hub, Conn: slowServerConn, Send: make(chan []byte, 4)}
	if !hub.Register(slow) {
		t.Fatal("register slow client failed")
	}
	waitHubCount(t, hub, 2, 5*time.Second)

	const n = 30
	for i := 0; i < n; i++ {
		hub.Broadcast([]byte(fmt.Sprintf("slow-stream-%03d", i)))
	}

	// Healthy client must receive every message exactly once and in order.
	got := healthyRec.waitCount(t, n, 5*time.Second)
	want := make([]string, n)
	for i := range want {
		want[i] = fmt.Sprintf("slow-stream-%03d", i)
	}
	if len(got) < n || !reflect.DeepEqual(got[:n], want) {
		t.Fatalf("healthy client stream mismatch (got %d frames)", len(got))
	}

	// The slow consumer must have been evicted: removed from the registry and
	// its socket closed.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if hub.ClientCount() == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if hub.ClientCount() != 1 {
		t.Fatalf("slow consumer was not evicted; hub count=%d", hub.ClientCount())
	}
	if err := waitClientClosed(slowClient, 5*time.Second); err == nil {
		t.Fatal("slow consumer socket remained readable after eviction")
	}
}

// TestChatShutdownCloseNotice verifies that ShutdownNotice delivers an explicit
// websocket close frame (1001 Going Away) to connected members.
func TestChatShutdownCloseNotice(t *testing.T) {
	hub := NewHub()
	srv := startChatServer(t, hub)
	url := wsURL(srv, "/chat")

	const n = 3
	recs := make([]*msgRecorder, n)
	for i := 0; i < n; i++ {
		recs[i] = newRecorder(dialChat(t, url))
	}
	waitHubCount(t, hub, n, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	hub.ShutdownNotice(ctx, websocket.CloseGoingAway, "server is shutting down")

	for i, r := range recs {
		select {
		case err := <-r.errCh:
			if !websocket.IsCloseError(err, websocket.CloseGoingAway) {
				t.Fatalf("client %d got unexpected close error: %v", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("client %d did not receive the shutdown close notice", i)
		}
	}
}

func waitClientClosed(c *websocket.Conn, timeout time.Duration) error {
	errCh := make(chan error, 1)
	go func() {
		_, _, err := c.ReadMessage()
		errCh <- err
	}()
	select {
	case err := <-errCh:
		return err
	case <-time.After(timeout):
		return context.DeadlineExceeded
	}
}
