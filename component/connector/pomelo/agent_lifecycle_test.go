package pomelo

import (
	"github.com/gorilla/websocket"
	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/network"
	"github.com/kudoochui/kudos/protocol/pomelo/message"
	"github.com/kudoochui/kudos/protocol/pomelo/pkg"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testHarness builds a WSServer wired to real pomelo agents registered in a
// real SessionMap, without any RPC plumbing.
type testHarness struct {
	t      *testing.T
	sm     *connector.SessionMap
	server *network.WSServer
	addr   string
}

func newTestHarness(t *testing.T) *testHarness {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()

	h := &testHarness{
		t:    t,
		sm:   connector.NewSessionMap(),
		addr: addr,
	}
	c := &Connector{
		opts:     testOptions(),
		sessions: h.sm,
		timers:   newTestTimers(),
	}
	h.server = &network.WSServer{
		Addr:        addr,
		MaxConnNum:  500,
		MaxMsgLen:   4096,
		HTTPTimeout: 30 * time.Second,
		NewAgent: func(conn *network.WSConn) network.Agent {
			a := NewAgent(conn, c)
			if err := h.sm.AddSession(a); err != nil {
				t.Fatalf("AddSession: %v", err)
			}
			return a
		},
	}
	h.server.Start()
	time.Sleep(100 * time.Millisecond)
	return h
}

func (h *testHarness) dial() *websocket.Conn {
	c, _, err := websocket.DefaultDialer.Dial("ws://"+h.addr+"/", nil)
	if err != nil {
		h.t.Fatalf("dial: %v", err)
	}
	return c
}

func (h *testHarness) shutdown() {
	h.sm.Shutdown()
	h.server.Close()
}

// waitFor blocks until the registry reports want live sessions or fails.
func (h *testHarness) waitFor(want int32) {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if h.sm.GetSessionCount() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.t.Fatalf("session count = %d, want %d", h.sm.GetSessionCount(), want)
}

func TestAgentStateTransitions(t *testing.T) {
	h := newTestHarness(t)
	defer h.shutdown()

	conn := h.dial()
	defer conn.Close()
	h.waitFor(1)

	agents := h.sm.SnapshotAgents()
	if len(agents) != 1 {
		t.Fatalf("agents = %d, want 1", len(agents))
	}
	a := agents[0]
	if a.IsClosed() {
		t.Fatal("fresh agent unexpectedly closed")
	}
	if a.IsActive() {
		t.Fatal("agent active before handshake ack")
	}

	// Complete the pomelo handshake: handshake -> handshake ack.
	sendRaw := func(pkgType int, body []byte) {
		buf := pkg.Encode(pkgType, body)
		if err := conn.WriteMessage(websocket.BinaryMessage, *buf); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	sendRaw(pkg.TYPE_HANDSHAKE, []byte(`{"sys":{}}`))
	time.Sleep(50 * time.Millisecond)
	sendRaw(pkg.TYPE_HANDSHAKE_ACK, nil)
	time.Sleep(50 * time.Millisecond)

	if !a.IsActive() {
		t.Fatal("agent not active after handshake ack")
	}

	// Close from the client side: registry must drain to zero.
	conn.Close()
	h.waitFor(0)
}

func TestKickStopsTrafficWithinOneSecond(t *testing.T) {
	h := newTestHarness(t)
	defer h.shutdown()

	conn := h.dial()
	defer conn.Close()
	h.waitFor(1)
	a := h.sm.SnapshotAgents()[0]
	a.MarkActive()

	// A push before kick is accepted onto the write queue.
	a.PushMessage(1, []byte("hello"))
	time.Sleep(50 * time.Millisecond)
	if _, _, err := conn.ReadMessage(); err != nil {
		t.Fatalf("expected push frame, got %v", err)
	}

	// Kick: state flips synchronously inside Close.
	start := time.Now()
	a.KickMessage("bye")
	a.Close()
	stoppedAt := time.Since(start)

	if !a.IsClosed() {
		t.Fatal("agent not closed after kick")
	}
	if stoppedAt > 100*time.Millisecond {
		t.Fatalf("traffic-stop took %v, want < 1s", stoppedAt)
	}

	// From this instant, pushes are dropped and never reach the socket.
	a.PushMessage(2, []byte("must-not-arrive"))
	_ = conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("frame received on kicked connection")
	}
	conn.SetReadDeadline(time.Time{})

	// Registry drains once the socket teardown completes.
	h.waitFor(0)
}

func TestReconnectOldConnectionGetsNoPush(t *testing.T) {
	h := newTestHarness(t)
	defer h.shutdown()

	oldConn := h.dial()
	defer oldConn.Close()
	h.waitFor(1)
	old := h.sm.SnapshotAgents()[0]
	old.MarkActive()

	// Same account reconnects on a new connection and binds uid 42.
	newConn := h.dial()
	defer newConn.Close()
	h.waitFor(2)
	newA := h.sm.SnapshotAgents()
	var fresh connector.Agent
	for _, x := range newA {
		if x != old {
			fresh = x
		}
	}
	fresh.MarkActive()

	displaced := h.sm.Bind(old, 42)
	if displaced != nil {
		t.Fatal("first bind should not displace")
	}
	displaced = h.sm.Bind(fresh, 42)
	if displaced != old {
		t.Fatalf("reconnect displaced = %v, want old agent", displaced)
	}
	displaced.KickMessage("replaced")
	displaced.Close()

	// The uid index now resolves exclusively to the new connection.
	owner, err := h.sm.GetAgentByUserId(42)
	if err != nil || owner != fresh {
		t.Fatalf("uid owner wrong: %v %v", owner, err)
	}

	// Push to the owner: only the new socket may receive it.
	owner.PushMessage(3, []byte("for-new"))
	var gotOld, gotNew int32
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = oldConn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, _, err := oldConn.ReadMessage(); err == nil {
			atomic.StoreInt32(&gotOld, 1)
		}
		oldConn.SetReadDeadline(time.Time{})
	}()
	go func() {
		defer wg.Done()
		_ = newConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if _, _, err := newConn.ReadMessage(); err == nil {
			atomic.StoreInt32(&gotNew, 1)
		}
		newConn.SetReadDeadline(time.Time{})
	}()
	wg.Wait()
	if atomic.LoadInt32(&gotOld) != 0 {
		t.Fatal("old connection received a push after supersede")
	}
	if atomic.LoadInt32(&gotNew) != 1 {
		t.Fatal("new connection did not receive its push")
	}

	// Old connection's late disconnect must not affect the new registration.
	oldConn.Close()
	h.waitFor(1)
	if h.sm.GetSessionCount() != 1 {
		t.Fatalf("count = %d, want 1 (new connection only)", h.sm.GetSessionCount())
	}
}

func TestHandshakeDisconnectNoResidualCount(t *testing.T) {
	h := newTestHarness(t)
	defer h.shutdown()

	conn := h.dial()
	h.waitFor(1)
	// Disconnect before sending any handshake package.
	conn.Close()
	h.waitFor(0)
	if h.sm.GetSessionCount() != 0 {
		t.Fatalf("residual count = %d, want 0", h.sm.GetSessionCount())
	}
}

// guard against accidental import removal when trimming test helpers.
var _ = message.TYPE_PUSH
