package protobuf

import (
	"github.com/gorilla/websocket"
	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/network"
	"net"
	"testing"
	"time"
)

func pbTestOptions() *Options {
	return &Options{
		MaxConnNum:       500,
		MaxMsgLen:        4096,
		HTTPTimeout:      30 * time.Second,
		HeartbeatTimeout: time.Hour,
	}
}

func newPbHarness(t *testing.T) (*connector.SessionMap, *network.WSServer, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()

	sm := connector.NewSessionMap()
	c := &Connector{
		opts:     pbTestOptions(),
		sessions: sm,
		timers:   connector.NewTimer(),
	}
	go c.timers.RunTimer(make(chan bool, 1))
	server := &network.WSServer{
		Addr:        addr,
		MaxConnNum:  500,
		MaxMsgLen:   4096,
		HTTPTimeout: 30 * time.Second,
		NewAgent: func(conn *network.WSConn) network.Agent {
			a := NewAgent(conn, c)
			if err := sm.AddSession(a); err != nil {
				t.Fatalf("AddSession: %v", err)
			}
			return a
		},
	}
	server.Start()
	time.Sleep(100 * time.Millisecond)
	return sm, server, addr
}

func TestProtobufAgentActiveOnAcceptAndKickCloses(t *testing.T) {
	sm, server, addr := newPbHarness(t)
	defer func() {
		sm.Shutdown()
		server.Close()
	}()

	conn, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/", nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	waitCount := func(want int32) {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if sm.GetSessionCount() == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("count = %d, want %d", sm.GetSessionCount(), want)
	}
	waitCount(1)

	a := sm.SnapshotAgents()[0]
	// Protobuf has no handshake phase: active immediately.
	if !a.IsActive() {
		t.Fatal("protobuf agent should be active right after accept")
	}

	// Kick flips state synchronously; subsequent business traffic is rejected.
	a.KickMessage("kick")
	a.Close()
	if !a.IsClosed() {
		t.Fatal("agent not closed after kick")
	}
	a.PushMessage(1, []byte("dropped")) // must be a no-op, not a write

	waitCount(0)
}

func TestProtobufUniqueOwnershipOnReconnect(t *testing.T) {
	sm, server, addr := newPbHarness(t)
	defer func() {
		sm.Shutdown()
		server.Close()
	}()

	dial := func() *websocket.Conn {
		c, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/", nil)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		return c
	}
	oldConn := dial()
	defer oldConn.Close()
	time.Sleep(100 * time.Millisecond)
	old := sm.SnapshotAgents()[0]

	newConn := dial()
	defer newConn.Close()
	time.Sleep(100 * time.Millisecond)
	var fresh connector.Agent
	for _, x := range sm.SnapshotAgents() {
		if x != old {
			fresh = x
		}
	}
	if fresh == nil {
		t.Fatal("new agent not registered")
	}

	if displaced := sm.Bind(old, 77); displaced != nil {
		t.Fatal("first bind should not displace")
	}
	displaced := sm.Bind(fresh, 77)
	if displaced != old {
		t.Fatalf("displaced = %v, want old", displaced)
	}
	displaced.KickMessage("replaced")
	displaced.Close()

	owner, err := sm.GetAgentByUserId(77)
	if err != nil || owner != fresh {
		t.Fatalf("owner = %v, %v; want fresh agent", owner, err)
	}
	if !old.IsClosed() {
		t.Fatal("superseded old connection still open")
	}

	oldConn.Close()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && sm.GetSessionCount() != 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if sm.GetSessionCount() != 1 {
		t.Fatalf("count = %d, want 1", sm.GetSessionCount())
	}
}
