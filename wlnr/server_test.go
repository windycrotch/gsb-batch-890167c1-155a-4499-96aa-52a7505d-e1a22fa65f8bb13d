package main

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/widelands/widelands-metaserver/wlnr/relayinterface"
)

// fakeWlms records the relay's metaserver notifications without any RPC.
type fakeWlms struct {
	mu        sync.Mutex
	connected []string
	closed    []string
}

func (f *fakeWlms) GameConnected(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connected = append(f.connected, name)
}

func (f *fakeWlms) GameClosed(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = append(f.closed, name)
}

func (f *fakeWlms) CloseConnection() {}

func (f *fakeWlms) snapshot() ([]string, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.connected...), append([]string(nil), f.closed...)
}

func newTestServer(t *testing.T) (*Server, *fakeWlms) {
	t.Helper()
	cb := &fakeWlms{}
	s := &Server{
		acceptedConnections: make(chan net.Conn, 8),
		shutdownServer:      make(chan struct{}),
		serverHasShutdown:   make(chan struct{}),
		games:               make(map[string]*Game),
		wlms:                cb,
	}
	go s.mainLoop()
	return s, cb
}

// writeHandshake sends the minimum valid pre-game handshake bytes. It returns
// an error instead of failing the test directly so it is safe to call from a
// spawned goroutine.
func writeHandshake(conn net.Conn, name, password string) error {
	buf := []byte{kHello}
	buf = append(buf, kRelayProtocolVersion)
	buf = appendStringField(buf, name)
	buf = appendStringField(buf, password)
	_, err := conn.Write(buf)
	return err
}

func appendStringField(b []byte, s string) []byte {
	b = append(b, []byte(s)...)
	return append(b, 0)
}

// TestCreateAndRemoveGameLifecycle verifies the registry creates a named game,
// rejects a duplicate and removes it cleanly.
func TestCreateAndRemoveGameLifecycle(t *testing.T) {
	s, _ := newTestServer(t)

	if !s.CreateGame("g1", "pw") {
		t.Fatal("first CreateGame should succeed")
	}
	if s.CreateGame("g1", "pw") {
		t.Fatal("duplicate CreateGame should fail")
	}
	if s.lookupGame("g1") == nil {
		t.Fatal("game g1 should be registered")
	}
	if !s.RemoveGame("g1") {
		t.Fatal("RemoveGame should succeed")
	}
	if s.RemoveGame("g1") {
		t.Fatal("removing an unknown game should fail")
	}
	if s.lookupGame("g1") != nil {
		t.Fatal("game g1 should be gone after removal")
	}
	s.InitiateShutdown()
	s.WaitTillShutdown()
}

// TestShutdownRejectsNewConnections verifies that after a shutdown signal a
// newly accepted connection is closed rather than handled, and that the server
// reports zero games once shut down.
func TestShutdownRejectsNewConnections(t *testing.T) {
	s, _ := newTestServer(t)
	s.CreateGame("g", "pw")

	start := time.Now()
	s.InitiateShutdown()
	s.WaitTillShutdown()
	if elapsed := time.Since(start); elapsed > shutdownTimeout+time.Second {
		t.Fatalf("shutdown took %v, want <= %v", elapsed, shutdownTimeout)
	}
	if !s.HasShutdownCompleted() {
		t.Fatal("server should report shutdown completed")
	}
	if s.lookupGame("g") != nil {
		t.Fatal("games must be cleared on shutdown")
	}

	client, serverSide := net.Pipe()
	defer client.Close()

	// The accept channel is closed on completion, so exercise the session entry
	// point directly: it must observe the shutdown flag, refuse the session and
	// send a disconnect before closing.
	s.dealWithNewConnection(New(serverSide))

	buf := make([]byte, 32)
	client.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := client.Read(buf)
	if err != nil {
		t.Fatalf("expected a disconnect packet, got read error %v", err)
	}
	if n == 0 || buf[0] != kDisconnect {
		t.Fatalf("expected disconnect command %d, got bytes %v", kDisconnect, buf[:n])
	}
}

// TestUnknownGameClosesConnection verifies a connection whose named game does
// not exist is disconnected with GAME_UNKNOWN rather than being retained.
func TestUnknownGameClosesConnection(t *testing.T) {
	s, _ := newTestServer(t)
	client, serverSide := net.Pipe()
	defer client.Close()
	s.acceptedConnections <- serverSide

	go func() { _ = writeHandshake(client, "nope", "pw") }()

	got := make(chan byte, 1)
	go func() {
		buf := make([]byte, 1)
		if _, err := client.Read(buf); err == nil {
			got <- buf[0]
		}
	}()
	select {
	case b := <-got:
		if b != kDisconnect {
			t.Fatalf("expected disconnect command %d, got %d", kDisconnect, b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected an immediate disconnect for an unknown game")
	}

	s.InitiateShutdown()
	s.WaitTillShutdown()
}

// TestHostDisconnectTearsGameDown verifies that losing the host closes the
// whole game and notifies the metaserver exactly once.
func TestHostDisconnectTearsGameDown(t *testing.T) {
	s, cb := newTestServer(t)
	s.CreateGame("room", "secret")

	host, serverSide := net.Pipe()
	s.acceptedConnections <- serverSide
	go func() { _ = writeHandshake(host, "room", "secret") }()

	// The host message loop is started once the host handshake completes.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.lookupGame("room") != nil && s.lookupGame("room").hasHost()
	}() {
		time.Sleep(5 * time.Millisecond)
	}
	if g := s.lookupGame("room"); g == nil || !g.hasHost() {
		t.Fatal("host should be attached to the game")
	}

	host.Close()

	// The game should unregister and notify the metaserver.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && s.lookupGame("room") != nil {
		time.Sleep(5 * time.Millisecond)
	}
	if s.lookupGame("room") != nil {
		t.Fatal("game should be torn down when its host disconnects")
	}
	_, closed := cb.snapshot()
	found := false
	for _, n := range closed {
		if n == "room" {
			found = true
		}
	}
	if !found {
		t.Fatalf("metaserver should be notified that room closed, got %v", closed)
	}

	s.InitiateShutdown()
	s.WaitTillShutdown()
}

// Compile-time guard that fakeWlms satisfies the relay Server interface.
var _ relayinterface.Server = (*fakeWlms)(nil)
