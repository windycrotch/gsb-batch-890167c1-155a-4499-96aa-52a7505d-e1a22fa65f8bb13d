package main

import (
	"fmt"
	"sync"
	"time"

	"github.com/widelands/widelands-metaserver/wlms/packet"
	. "gopkg.in/check.v1"
)

// ConvergenceSuite groups tests that verify the global invariants of the
// server: unique online identity, consistent room membership, host-leave
// teardown and bounded shutdown.
type ConvergenceSuite struct{}

var _ = Suite(&ConvergenceSuite{})

// login opens an anonymous session with the given name and nonce and waits for
// the LOGIN reply. The assigned name is returned (it may be a suffixed rename
// when the requested name was already taken).
func login(c *C, conn FakeConn, name, nonce string) string {
	SendPacket(conn, "LOGIN", BUILD21, name, "build-16", false, nonce)
	pkg := waitForPacket(c, conn, "LOGIN")
	assigned := pkg.RawData[1]
	ExpectPacket(c, conn, "TIME", Matching("\\d+"))
	WaitForLoginToFinish()
	return assigned
}

// waitForPacket reads the next packet, asserting its command name.
func waitForPacket(c *C, conn FakeConn, command string) *packet.Packet {
	var got *packet.Packet
	deadline := time.Now().Add(packetWait)
	for time.Now().Before(deadline) {
		select {
		case got = <-conn.Packets:
			if len(got.RawData) > 0 && got.RawData[0] == command {
				return got
			}
		case <-time.After(5 * time.Millisecond):
		}
	}
	c.Fatalf("did not receive %s packet", command)
	return nil
}

// newConnection registers a fresh FakeConn with the server's accept channel.
func newConnection(c *C, server *Server) FakeConn {
	f := NewFakeConn(c)
	server.acceptedConnections <- f
	return f
}

// waitFor polls cond until it reports true or the patience window elapses,
// letting asynchronous session/registry work converge before an assertion.
func waitFor(cond func() bool) bool {
	deadline := time.Now().Add(packetWait)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return cond()
}

// markConnectable simulates the relay's GameConnected callback for a room.
func markConnectable(server *Server, name string) {
	if g := server.HasGame(name); g != nil {
		g.SetState(server, CONNECTABLE)
	}
}

// TestUniqueNameUnderConcurrentLogin proves that no player name can appear
// twice in the online registry even when many sessions race for it.
func (s *ConvergenceSuite) TestUniqueNameUnderConcurrentLogin(c *C) {
	server, _ := SetupServer(c, 0)

	const n = 40
	conns := make([]FakeConn, n)
	names := make([]string, n)
	var wg sync.WaitGroup
	for i := range conns {
		conns[i] = NewFakeConn(c)
		server.acceptedConnections <- conns[i]
		wg.Add(1)
		go func(f FakeConn, idx int) {
			defer wg.Done()
			// Same requested display name but a distinct nonce: every session
			// must end up with a unique assigned name.
			names[idx] = login(c, f, "racer", fmt.Sprintf("nonce-%d", idx))
		}(conns[i], i)
	}
	wg.Wait()

	c.Assert(server.NrActiveClients(), Equals, n)

	// Every assigned name is distinct and present once in the registry.
	assigned := make(map[string]bool, n)
	for _, name := range names {
		c.Assert(assigned[name], Equals, false, Commentf("duplicate assigned name %s", name))
		assigned[name] = true
		c.Assert(server.HasClient(name), NotNil)
	}

	server.mu.RLock()
	c.Assert(len(server.clientsByName), Equals, n)
	c.Assert(len(server.clients), Equals, n)
	for name, client := range server.clientsByName {
		c.Assert(assigned[name], Equals, true)
		c.Assert(client.Name(), Equals, name)
	}
	server.mu.RUnlock()

	ExpectServerToShutdownCleanly(c, server)
}

// TestTakeoverInheritsRoomAndKillsOldSession verifies the core reconnect
// contract: when the old connection does not answer the probe, the new
// connection inherits its identity and room membership while the old session
// is removed, keeping the name unique throughout.
func (s *ConvergenceSuite) TestTakeoverInheritsRoomAndKillsOldSession(c *C) {
	server, conns := SetupServer(c, 2)
	server.SetReconnectProbeTimeout(80 * time.Millisecond)

	login(c, conns[0], "host", "shared-nonce")
	login(c, conns[1], "guest", "guest-nonce")
	drainPackets(conns[0])
	drainPackets(conns[1])

	// Host opens a room; wait for the relay challenge response, then mark the
	// room connectable the way the real relay's GameConnected callback would.
	SendPacket(conns[0], "GAME_OPEN", "room", 4)
	waitForPacket(c, conns[0], "GAME_OPEN")
	room := server.HasGame("room")
	c.Assert(room, NotNil)
	markConnectable(server, "room")
	// markConnectable broadcasts GAMES_UPDATE; clear it before the join.
	drainPackets(conns[0])
	drainPackets(conns[1])

	// A second player joins the room.
	SendPacket(conns[1], "GAME_CONNECT", "room")
	ExpectPacket(c, conns[1], "GAME_CONNECT", "127.0.0.1", "true", "::1")
	drainPackets(conns[0])
	drainPackets(conns[1])
	c.Assert(room.NrPlayers(), Equals, 2)

	// Reconnect with the same nonce. The old session stays silent, so the
	// probe window expires and the new session takes over.
	reconnect := newConnection(c, server)
	SendPacket(reconnect, "RELOGIN", BUILD21, "host", "build-16", false, "shared-nonce")
	ExpectPacket(c, reconnect, "RELOGIN")
	ExpectClosed(c, conns[0])

	// Unique identity: exactly one "host" session remains and it is the new one.
	c.Assert(server.HasClient("host"), NotNil)
	c.Assert(server.HasClient("host").conn, Equals, reconnect)
	c.Assert(waitFor(func() bool { return server.NrActiveClients() == 2 }), Equals, true,
		Commentf("active clients did not converge to 2, got %d", server.NrActiveClients()))

	// The room survived and host membership was transferred, not duplicated.
	room2 := server.HasGame("room")
	c.Assert(room2, NotNil)
	c.Assert(waitFor(func() bool { return room2.NrPlayers() == 2 }), Equals, true,
		Commentf("room members did not converge to 2, got %d", room2.NrPlayers()))

	ExpectServerToShutdownCleanly(c, server)
}

// TestAliveOldSessionRejectsDuplicate verifies the other half of the
// reconnect contract: if the old session answers the probe, the duplicate
// connection is rejected and the original keeps working.
func (s *ConvergenceSuite) TestAliveOldSessionRejectsDuplicate(c *C) {
	server, conns := SetupServer(c, 1)
	server.SetReconnectProbeTimeout(200 * time.Millisecond)

	login(c, conns[0], "player", "the-nonce")
	drainPackets(conns[0])

	dup := newConnection(c, server)
	// Drive the handshake in the background so we can answer the probe.
	go func() {
		SendPacket(dup, "RELOGIN", BUILD21, "player", "build-16", false, "the-nonce")
	}()

	// The old session receives a probe PING and answers it.
	ExpectPacket(c, conns[0], "PING")
	SendPacket(conns[0], "PONG")

	// The duplicate must be rejected and closed; the original survives.
	ExpectPacket(c, dup, "ERROR", "RELOGIN", "CONNECTION_STILL_ALIVE")
	ExpectClosed(c, dup)
	c.Assert(server.NrActiveClients(), Equals, 1)
	c.Assert(server.HasClient("player").conn, Equals, conns[0])

	ExpectServerToShutdownCleanly(c, server)
}

// TestHostLeavingDestroysRoomAndDetachesMembers verifies that the room becomes
// unjoinable and every member is detached when the host leaves or times out.
func (s *ConvergenceSuite) TestHostLeavingDestroysRoomAndDetachesMembers(c *C) {
	server, conns := SetupServer(c, 2)

	login(c, conns[0], "host", "host-nonce")
	login(c, conns[1], "guest", "guest-nonce")
	drainPackets(conns[0])
	drainPackets(conns[1])

	SendPacket(conns[0], "GAME_OPEN", "room", 4)
	waitForPacket(c, conns[0], "GAME_OPEN")
	markConnectable(server, "room")
	drainPackets(conns[0])
	drainPackets(conns[1])
	SendPacket(conns[1], "GAME_CONNECT", "room")
	ExpectPacket(c, conns[1], "GAME_CONNECT", "127.0.0.1", "true", "::1")
	drainPackets(conns[0])
	drainPackets(conns[1])

	room := server.HasGame("room")
	c.Assert(room, NotNil)
	c.Assert(room.NrPlayers(), Equals, 2)

	// The host cleanly disconnects: the room must be torn down.
	SendPacket(conns[0], "DISCONNECT", "leaving")
	conns[0].Close()

	deadline := time.Now().Add(packetWait)
	for time.Now().Before(deadline) && server.HasGame("room") != nil {
		time.Sleep(2 * time.Millisecond)
	}
	c.Assert(server.HasGame("room"), IsNil)
	c.Assert(server.HasClient("guest").Game(), IsNil)
	c.Assert(server.TotalRoomMembers(), Equals, 0)

	// Nobody can join the dead room.
	late := newConnection(c, server)
	login(c, late, "late", "late-nonce")
	SendPacket(late, "GAME_CONNECT", "room")
	ExpectPacket(c, late, "ERROR", "GAME_CONNECT", "NO_SUCH_GAME")

	ExpectServerToShutdownCleanly(c, server)
}

// TestShutdownIsBoundedAndRejectsNewConnections verifies the 5-second
// shutdown contract: all sessions and rooms are cleared and subsequent
// connections are refused.
func (s *ConvergenceSuite) TestShutdownIsBoundedAndRejectsNewConnections(c *C) {
	server, conns := SetupServer(c, 3)
	for i, name := range []string{"a", "b", "c"} {
		login(c, conns[i], name, "n-"+name)
	}
	drainPackets(conns[0])
	drainPackets(conns[1])
	drainPackets(conns[2])

	c.Assert(server.NrActiveClients(), Equals, 3)

	start := time.Now()
	server.InitiateShutdown()
	server.WaitTillShutdown()
	elapsed := time.Since(start)

	c.Assert(elapsed <= shutdownTimeout+250*time.Millisecond, Equals, true,
		Commentf("shutdown took %v, want <= %v", elapsed, shutdownTimeout))
	c.Assert(server.NrActiveClients(), Equals, 0)
	c.Assert(server.NrGames(), Equals, 0)
	c.Assert(server.TotalRoomMembers(), Equals, 0)
	c.Assert(server.HasShutdownCompleted(), Equals, true)

	// A connection arriving after shutdown must be rejected, not accepted. The
	// accept channel is closed once shutdown completes, so drive the session
	// entry point directly: it must observe the shutdown flag and close.
	late := NewFakeConn(c)
	DealWithNewConnection(late, server)
	c.Assert(late.GotClosed(), Equals, true)
}

// TestStressReconnectConvergence drives many concurrent, independent reconnect
// chains and asserts the registry never holds duplicate names, zombies or
// rooms after the churn settles.
func (s *ConvergenceSuite) TestStressReconnectConvergence(c *C) {
	server, _ := SetupServer(c, 0)
	// Generous enough to absorb host scheduler jitter under 20 concurrent
	// workers while still keeping the test fast.
	server.SetReconnectProbeTimeout(100 * time.Millisecond)

	const workers = 20
	const iterations = 15
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// Each worker owns a unique name and nonce, so chains cannot
			// interfere with one another while still exercising the
			// takeover path heavily in parallel.
			name := fmt.Sprintf("user%d", id)
			nonce := fmt.Sprintf("nonce-%d", id)

			first := NewFakeConn(c)
			server.acceptedConnections <- first
			login(c, first, name, nonce)
			prev := first

			for i := 1; i < iterations; i++ {
				f := NewFakeConn(c)
				server.acceptedConnections <- f
				SendPacket(f, "RELOGIN", BUILD21, name, "build-16", false, nonce)
				select {
				case pkg := <-f.Packets:
					if len(pkg.RawData) == 0 || pkg.RawData[0] != "RELOGIN" {
						c.Errorf("worker %d iter %d: unexpected reply %v", id, i, pkg.RawData)
						return
					}
				case <-time.After(packetWait):
					c.Errorf("worker %d iter %d: no RELOGIN reply", id, i)
					return
				}
				prev.Close()
				prev = f
			}
		}(w)
	}
	wg.Wait()

	// After the churn: no rooms/members leaked and every name maps to exactly
	// one connected session. The closed predecessors finish unwinding
	// asynchronously, so poll until the registry converges to the steady state.
	c.Assert(server.NrGames(), Equals, 0)
	c.Assert(server.TotalRoomMembers(), Equals, 0)

	converged := waitFor(func() bool {
		if server.NrActiveClients() != workers {
			return false
		}
		server.mu.RLock()
		defer server.mu.RUnlock()
		if len(server.clientsByName) != workers || len(server.clients) != workers {
			return false
		}
		for name, client := range server.clientsByName {
			if client.State() != CONNECTED || client.Name() != name {
				return false
			}
		}
		return true
	})
	c.Assert(converged, Equals, true, Commentf(
		"registry did not converge: active=%d names=%d sessions=%d",
		server.NrActiveClients(),
		func() int { server.mu.RLock(); defer server.mu.RUnlock(); return len(server.clientsByName) }(),
		func() int { server.mu.RLock(); defer server.mu.RUnlock(); return len(server.clients) }()))

	ExpectServerToShutdownCleanly(c, server)
}
