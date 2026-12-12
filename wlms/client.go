package main

import (
	"log"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/widelands/widelands-metaserver/wlms/packet"
)

type Permissions int

const (
	UNREGISTERED Permissions = iota
	REGISTERED
	SUPERUSER
	IRC
)

func (p Permissions) String() string {
	switch p {
	case UNREGISTERED:
		return "UNREGISTERED"
	case REGISTERED:
		return "REGISTERED"
	case SUPERUSER:
		return "SUPERUSER"
	case IRC:
		return "IRC"
	default:
		log.Fatalf("Unknown Permissions: %d", p)
	}
	return ""
}

type State int

const (
	HANDSHAKE State = iota
	CHECK_PWD
	CONNECTED
	RECENTLY_DISCONNECTED
)

// The protocol versions supported by the metaserver
const (
	BUILD19 int = 0
	BUILD20 int = 5
	BUILD21 int = 6
)

func isSupportedVersion(version int) bool {
	// BUILD19 is no longer supported: it sends the password in plain text.
	switch version {
	case BUILD20, BUILD21:
		return true
	}
	return false
}

// Control events delivered to a session's run goroutine.
type controlEvent struct {
	kind    string // "ping", "force"
	pending *Client
}

// loginDecision is how an old session answers a reconnecting one.
type loginDecision struct {
	accepted bool // true: old session dead, new one inherits; false: rejected
	old      *Client
}

type Client struct {
	// The connection (net.Conn most likely) that let us talk to the other site.
	conn ReadWriteCloserWithIp

	// Packets read from the network, consumed by the run goroutine.
	dataStream chan *packet.Packet
	// Control events (fast ping, forced takeover) for the run goroutine.
	control chan controlEvent
	// Liveness verdicts delivered to a reconnecting session.
	loginResult chan *loginDecision

	// Serializes all writes to conn. Writes are synchronous (the run goroutine
	// writes PING/ERROR/DISCONNECT inline, like a single-threaded loop), while
	// broadcasts from other goroutines take this lock too. This keeps packet
	// ordering deterministic and avoids the extra latency of a writer queue.
	writeMu sync.Mutex

	// Closes the underlying connection exactly once.
	closeOnce sync.Once
	closed    atomic.Bool

	// Guards the run-goroutine-owned fields (state, timers, pendingLogin,
	// waitingForPong, timeLastMessage, forgetTimer). Registry membership and
	// room pointers are instead guarded by Server.mu.
	mu sync.Mutex

	// The current connection state.
	state State

	// True when the client cleanly logged out (DISCONNECT command): the
	// session is reclaimed immediately instead of being retained as a zombie.
	loggedOut bool

	// Time of the last message received from the user.
	timeLastMessage time.Time

	// The protocol version used for communication.
	protocolVersion int

	// Is this a registered user/super user?
	permissions Permissions

	// Name displayed in the GUI. Guaranteed unique on the Server for game
	// sessions.
	userName string

	// The buildId of the Widelands executable that this client is using.
	buildId string

	// The nonce to link multiple connections of the same client. For
	// registered clients it is used as temporary storage during the
	// challenge-response process.
	nonce string

	// The expected response to the challenge sent to a registered client.
	expectedResponse string

	// The game we are currently in. nil if not in a game. Guarded by Server.mu.
	game *Game

	// Ping / timeout bookkeeping, owned by the run goroutine.
	startToPingTimer *time.Timer
	timeoutTimer     *time.Timer
	waitingForPong   bool

	// A reconnecting session waiting for this session's liveness verdict.
	pendingLogin *Client

	// Whether the client has been announced in the chat and is returned in
	// client lists. Guarded by Server.mu.
	wasAnnounced bool

	// True when this handshaking session was rejected as a duplicate of a
	// still-alive session. It is closed and never retained as a zombie.
	rejected atomic.Bool

	// True once this session inherited its identity from a dead previous
	// session (a reconnect). Fresh logins keep it false, which suppresses the
	// immediate CLIENTS_UPDATE on connect: a fresh login is announced through
	// the debounced Announce instead, exactly like the original state machine.
	reconnecting bool

	// loginSeq is the monotonic order in which sessions were registered. It
	// makes the CLIENTS lobby list deterministic (login order) regardless of
	// Go map iteration.
	loginSeq uint64

	// Scheduled cleanup of a retained (zombie) session.
	forgetTimer *time.Timer
}

// ANNOUNCE_DELAY is how long a session must stay present before its lobby
// join/leave is announced. It is a variable (not a constant) solely so tests
// can shorten it; the production default keeps the 3 second debounce.
var ANNOUNCE_DELAY time.Duration = 3 * time.Second

type CmdError interface{}

type CmdPacketError struct {
	What string
}
type CriticalCmdPacketError struct {
	What string
}
type InvalidPacketError struct{}

func (c *Client) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// setState changes the connection state and broadcasts a lobby list update
// when the connected visibility changes.
func (c *Client) setState(s State, server *Server) {
	server.mu.Lock()
	needBroadcast := false
	switch s {
	case HANDSHAKE, RECENTLY_DISCONNECTED:
		needBroadcast = c.state == CONNECTED
	case CONNECTED:
		needBroadcast = c.state == HANDSHAKE || c.state == RECENTLY_DISCONNECTED
	default:
		log.Fatal("Unknown state in setState")
	}
	c.state = s
	server.mu.Unlock()
	if needBroadcast {
		server.BroadcastToConnectedClients("CLIENTS_UPDATE")
	}
}

func (client *Client) Name() string {
	return client.userName
}

func (client *Client) Nonce() string {
	return client.nonce
}

func (client *Client) Permissions() Permissions {
	return client.permissions
}

func (client *Client) PendingLogin() *Client {
	client.mu.Lock()
	defer client.mu.Unlock()
	return client.pendingLogin
}

// setGame moves the session between rooms, keeping both the session pointer
// and the room's member set consistent under the registry lock. A room can
// therefore never retain a player that has left or timed out. When the
// session is the host leaving its own room, the room is torn down and every
// other member is detached.
func (client *Client) setGame(game *Game, server *Server) {
	server.mu.Lock()
	roomToClose := client.setGameLocked(game, server)
	server.mu.Unlock()

	if roomToClose != nil {
		// The host left: close the room, which also detaches its members.
		server.RemoveGame(roomToClose)
	}
	server.BroadcastToConnectedClients("CLIENTS_UPDATE")
}

// setGameLocked is the lock-held half of setGame. Callers hold Server.mu.
// It returns a room that has just lost its host and therefore must be closed
// by the caller once the lock is released.
func (client *Client) setGameLocked(game *Game, server *Server) *Game {
	if client.game == game {
		return nil
	}
	var hostRoomToClose *Game
	if client.game != nil {
		old := client.game
		if old.Host() == client.Name() {
			// The host is leaving its own room: detach every member's session
			// pointer now, then let the caller remove the room itself.
			hostRoomToClose = old
			for member := range old.players {
				if memberClient := server.clientsByName[member]; memberClient != nil && memberClient.game == old {
					memberClient.game = nil
				}
			}
			old.players = make(map[string]struct{})
		} else {
			old.detachMemberLocked(client.Name())
		}
		client.game = nil
	}
	if game != nil {
		client.game = game
		game.AddPlayer(client.Name())
	}
	return hostRoomToClose
}

func (client *Client) Game() *Game {
	return client.game
}

func (c *Client) TimeLastMessage() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.timeLastMessage
}

// markZombie records the retained-disconnected state without broadcasting.
// It is synchronous so that a reconnect arriving in the verdict window always
// observes RECENTLY_DISCONNECTED and can take the immediate-inherit path.
func (client *Client) markZombie() {
	client.mu.Lock()
	if client.state != RECENTLY_DISCONNECTED {
		client.state = RECENTLY_DISCONNECTED
	}
	client.waitingForPong = false
	client.mu.Unlock()
}

// Disconnect marks the session as a retained zombie (so a quick reconnect can
// still inherit its room) and closes the socket. The CLIENTS_UPDATE broadcast
// is emitted once by the lifecycle owner in DealWithNewConnection.
func (client *Client) Disconnect(server *Server) {
	client.markZombie()
	client.closeConn()
}

// forceClose closes the network connection without changing registry state.
// Used for rejected duplicate connections and the bounded shutdown path.
func (client *Client) forceClose() {
	client.closeConn()
}

// gracefulClose is equivalent to forceClose in the synchronous model: there is
// no background queue to drain, so the final packet was already written inline.
func (client *Client) gracefulClose() {
	client.closeConn()
}

func (client *Client) closeConn() {
	client.closeOnce.Do(func() {
		client.closed.Store(true)
		if client.conn != nil {
			client.conn.Close()
		}
	})
}

func (client *Client) Announce(server *Server) {
	time.Sleep(server.AnnounceDelay())
	client.AnnounceNow(server)
}

// AnnounceNow applies the debounced join/leave side effects. For a session
// that is present it sends the IRC join message plus a CLIENTS_UPDATE; for one
// that has since gone away it sends the matching leave messages. The debounce
// means a connect followed by an immediate disconnect within ANNOUNCE_DELAY
// produces no announcement at all, and a fresh login does not interrupt an
// in-flight DISCONNECT packet with an early lobby update.
func (client *Client) AnnounceNow(server *Server) {
	// Read phase: take only an RLock so announce goroutines never queue as
	// writers and cannot starve/block the read locks a session's shutdown path
	// needs. The wasAnnounced flag is owned by the session lock.
	server.mu.RLock()
	isListed := server.hasClientObjectLocked(client)
	server.mu.RUnlock()

	client.mu.Lock()
	announced := client.wasAnnounced
	name := client.userName
	shouldJoin := isListed && !announced
	shouldLeave := !isListed && announced
	if shouldJoin {
		client.wasAnnounced = true
	} else if shouldLeave {
		client.wasAnnounced = false
	}
	client.mu.Unlock()

	if shouldJoin {
		server.BroadcastToIrc(name + " has joined the lobby.")
		server.BroadcastToConnectedClients("CLIENTS_UPDATE")
	} else if shouldLeave {
		server.BroadcastToIrcFromUser(name+" has left the lobby", name)
		server.BroadcastToConnectedClients("CLIENTS_UPDATE")
	}
}

// transitionTo changes the connection state and, when the connected
// visibility changes, broadcasts CLIENTS_UPDATE immediately after releasing
// the lock. This mirrors the original single-threaded state machine while
// keeping the state field serialized through the session lock.
func (client *Client) transitionTo(server *Server, newState State) {
	client.mu.Lock()
	needBroadcast := false
	switch newState {
	case HANDSHAKE, RECENTLY_DISCONNECTED:
		needBroadcast = client.state == CONNECTED
	case CONNECTED:
		needBroadcast = client.state == HANDSHAKE || client.state == RECENTLY_DISCONNECTED
	default:
		log.Fatal("Unknown state in transitionTo")
	}
	client.state = newState
	client.mu.Unlock()
	if needBroadcast {
		server.BroadcastToConnectedClients("CLIENTS_UPDATE")
	}
}

// writeDeadline bounds a single write on a real (TCP) connection so a stalled
// peer cannot block the server indefinitely. Fake in-memory connections ignore
// deadlines, keeping tests instant.
const writeDeadline = 2 * time.Second

// SendPacket writes a packet immediately, serialized against every other
// writer by writeMu. On a slow peer the write is bounded by writeDeadline; an
// error (or a closed connection) simply means the packet could not be
// delivered, which the liveness machinery will turn into a disconnect.
func (client *Client) SendPacket(data ...interface{}) {
	if client.closed.Load() {
		return
	}
	payload := packet.New(data...)
	client.writeMu.Lock()
	defer client.writeMu.Unlock()
	if client.closed.Load() {
		return
	}
	if tc, ok := client.conn.(*net.TCPConn); ok {
		_ = tc.SetWriteDeadline(time.Now().Add(writeDeadline))
	}
	if _, err := client.conn.Write(payload); err != nil {
		log.Printf("Warning: error while sending data to client %v: %v", client.Name(), err)
	}
	if tc, ok := client.conn.(*net.TCPConn); ok {
		_ = tc.SetWriteDeadline(time.Time{})
	}
}

// safeTimerReset stops t, discarding any value already sitting in its
// channel, and rearms it for d. A plain time.Timer.Reset on a timer that has
// already fired but whose channel has not been drained leaves the stale tick
// selectable, causing an immediate spurious event; draining first removes that
// race. The caller must own the timer's select (the run goroutine).
func safeTimerReset(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

func newClient(r ReadWriteCloserWithIp) *Client {
	ping := time.NewTimer(time.Hour)
	timeout := time.NewTimer(time.Hour)
	if !ping.Stop() {
		<-ping.C
	}
	if !timeout.Stop() {
		<-timeout.C
	}
	return &Client{
		conn:             r,
		dataStream:       make(chan *packet.Packet, 16),
		control:          make(chan controlEvent, 8),
		loginResult:      make(chan *loginDecision, 1),
		state:            HANDSHAKE,
		permissions:      UNREGISTERED,
		startToPingTimer: ping,
		timeoutTimer:     timeout,
	}
}

func NewIRCClient(nick string) *Client {
	return &Client{
		state:        CONNECTED,
		permissions:  IRC,
		userName:     nick,
		buildId:      "IRC",
		nonce:        "irc",
		wasAnnounced: true,
		control:      make(chan controlEvent, 1),
		dataStream:   make(chan *packet.Packet, 1),
		loginResult:  make(chan *loginDecision, 1),
	}
}

// readingLoop pumps decoded packets off the wire.
func (client *Client) readingLoop() {
	defer close(client.dataStream)
	for {
		pkg, err := packet.Read(client.conn)
		if err != nil {
			return
		}
		client.dataStream <- pkg
	}
}

// scheduleForget removes the retained session once it stays unreclaimed.
func (client *Client) scheduleForget(server *Server) {
	client.mu.Lock()
	if client.forgetTimer != nil {
		client.forgetTimer.Stop()
	}
	client.forgetTimer = time.AfterFunc(server.ClientForgetTimeout(), func() {
		server.forgetClient(client)
	})
	client.mu.Unlock()
}

// cancelForget stops the reaper when the session is reclaimed.
func (client *Client) cancelForget() {
	client.mu.Lock()
	if client.forgetTimer != nil {
		client.forgetTimer.Stop()
		client.forgetTimer = nil
	}
	client.mu.Unlock()
}

// forgetClient is the forget-timer action: reclaim an unreclaimed zombie and
// tear down any room it still hosted.
func (server *Server) forgetClient(client *Client) {
	server.mu.Lock()
	current := server.clientsByName[client.Name()]
	if current != client || client.State() != RECENTLY_DISCONNECTED {
		server.mu.Unlock()
		return
	}
	game := client.game
	roomToClose := client.setGameLocked(nil, server)
	server.removeClientLocked(client)
	server.mu.Unlock()

	if game != nil {
		log.Printf("Forget timeout: removing abandoned game '%v' of client %v", game.Name(), client.Name())
		server.RemoveGame(game)
	} else if roomToClose != nil {
		server.RemoveGame(roomToClose)
	}
	server.BroadcastToConnectedClients("CLIENTS_UPDATE")
}

type exitKind int

const (
	exitConnLost exitKind = iota
	exitLoggedOut
)

// DealWithNewConnection owns the lifecycle of one TCP session.
func DealWithNewConnection(conn ReadWriteCloserWithIp, server *Server) {
	if server.IsShuttingDown() {
		conn.Close()
		return
	}

	client := newClient(conn)
	go client.readingLoop()

	client.mu.Lock()
	safeTimerReset(client.startToPingTimer, server.PingCycleTime())
	safeTimerReset(client.timeoutTimer, server.ClientSendingTimeout())
	client.mu.Unlock()

	exited := client.run(server)

	// Resolve any replacement still waiting so its connection never hangs.
	client.mu.Lock()
	pending := client.pendingLogin
	client.pendingLogin = nil
	client.mu.Unlock()
	if pending != nil {
		pending.inheritFrom(server, client)
		pending.resolve(&loginDecision{accepted: true, old: client})
	}

	if exited == exitLoggedOut {
		// Handle_DISCONNECT already performed the synchronous cleanup; nothing
		// more to do once the read loop unwinds.
		return
	}

	if client.rejected.Load() {
		// A rejected duplicate connection: nothing to retain or announce.
		server.RemoveClient(client)
		return
	}

	if client.Name() != "" {
		// Network loss / timeout: retain the identity for a quick reconnect and
		// tell the lobby the player is currently offline.
		client.transitionTo(server, RECENTLY_DISCONNECTED)
		client.scheduleForget(server)
	}
}

// run is the session state machine. It returns when the connection is gone.
func (client *Client) run(server *Server) exitKind {
	for {
		// Priority path: if a packet or control event is already available,
		// process it before any timer. This matters when both a PONG (liveness
		// proof) and a ping/timeout timer are ready at the same time: a plain
		// select may pick the timer and wrongly time out a perfectly alive
		// peer. Already-received data must always win.
		select {
		case pkg, ok := <-client.dataStream:
			if !client.handlePacket(server, pkg, ok) {
				return client.exitKindForEnd()
			}
			continue
		case ev := <-client.control:
			if !client.handleControl(server, ev) {
				return exitConnLost
			}
			continue
		default:
		}

		select {
		case pkg, ok := <-client.dataStream:
			if !client.handlePacket(server, pkg, ok) {
				return client.exitKindForEnd()
			}

		case ev := <-client.control:
			if !client.handleControl(server, ev) {
				return exitConnLost
			}

		case <-client.timeoutTimer.C:
			// A packet may already be buffered while the timer was also ready;
			// received data proves liveness and must win over the timeout.
			if client.drainReadyPacket(server) {
				continue
			}
			log.Printf("Timeout of client %v", client.userName)
			client.handleTimeout(server)
			return exitConnLost

		case <-client.startToPingTimer.C:
			client.mu.Lock()
			shouldPing := !client.waitingForPong && client.state == CONNECTED
			if shouldPing {
				client.waitingForPong = true
				safeTimerReset(client.startToPingTimer, server.PingCycleTime())
			}
			client.mu.Unlock()
			if shouldPing {
				// Write outside the state lock so a stalled peer cannot hold it.
				client.SendPacket("PING")
			} else {
				// A PONG may already be buffered even though the timer fired.
				// Consume it instead of wrongly declaring the peer dead.
				if client.drainReadyPacket(server) {
					continue
				}
				log.Printf("Client %v failed to PONG. Will disconnect", client.Name())
				client.handleFailedPong(server)
				return exitConnLost
			}
		}
	}
}

// drainReadyPacket non-blockingly processes a packet that has already been
// received. It returns true when a packet was handled, which always means the
// peer is alive and any pending timeout/failed-pong verdict must be dropped.
func (client *Client) drainReadyPacket(server *Server) bool {
	select {
	case pkg, ok := <-client.dataStream:
		return client.handlePacket(server, pkg, ok)
	default:
		return false
	}
}

// exitKindForEnd reports how the run loop should leave once the read side
// closed.
func (client *Client) exitKindForEnd() exitKind {
	if client.loggedOut {
		return exitLoggedOut
	}
	return exitConnLost
}

// handlePacket processes one decoded packet or the end-of-stream marker.
func (client *Client) handlePacket(server *Server, pkg *packet.Packet, ok bool) bool {
	if !ok {
		if client.State() != RECENTLY_DISCONNECTED {
			log.Printf("Empty data stream for client %v. Will disconnect", client.Name())
			client.handleTimeout(server)
		}
		return false
	}
	client.mu.Lock()
	client.waitingForPong = false
	safeTimerReset(client.startToPingTimer, server.PingCycleTime())
	safeTimerReset(client.timeoutTimer, server.ClientSendingTimeout())
	client.timeLastMessage = time.Now()
	client.mu.Unlock()

	return client.dispatch(server, pkg)
}

// dispatch parses and runs one command packet.
func (client *Client) dispatch(server *Server, pkg *packet.Packet) bool {
	cmdName, err := pkg.ReadString()
	if err != nil {
		client.Disconnect(server)
		return false
	}

	handlerFunc := reflect.ValueOf(client).MethodByName("Handle_" + cmdName)
	pkgErr := CmdError(InvalidPacketError{})
	if handlerFunc.IsValid() {
		handlerFunc := handlerFunc.Interface().(func(*Server, *packet.Packet) CmdError)
		pkgErr = handlerFunc(server, pkg)
	}
	if pkgErr == nil {
		return true
	}
	switch pkgErr := pkgErr.(type) {
	case CmdPacketError:
		log.Printf("Error while handling command %v for client %v: %v", cmdName, client.Name(), pkgErr.What)
		client.SendPacket("ERROR", cmdName, pkgErr.What)
	case CriticalCmdPacketError:
		log.Printf("Critical error while handling command %v for client %v: %v", cmdName, client.Name(), pkgErr.What)
		client.SendPacket("ERROR", cmdName, pkgErr.What)
		client.Disconnect(server)
		return false
	case InvalidPacketError:
		log.Printf("Error while handling invalid command %v from client %v", cmdName, client.Name())
		client.SendPacket("ERROR", "GARBAGE_RECEIVED", "INVALID_CMD")
		client.Disconnect(server)
		return false
	default:
		log.Fatal("Unknown error type returned by handler function")
	}
	return true
}

func (client *Client) restartPingLoop(pingCycleTime time.Duration) {
	client.mu.Lock()
	shouldPing := client.state == CONNECTED
	if shouldPing {
		client.waitingForPong = true
	}
	safeTimerReset(client.startToPingTimer, pingCycleTime)
	client.mu.Unlock()
	if shouldPing {
		client.SendPacket("PING")
	}
}

// handleControl runs a fast-ping or forced-takeover event. Returns false when
// this session is being replaced / has died.
func (client *Client) handleControl(server *Server, ev controlEvent) bool {
	switch ev.kind {
	case "ping":
		client.restartPingLoop(server.ReconnectProbeTimeout())
		return true
	case "force":
		client.handleFailedPong(server)
		return false
	}
	return true
}

func (client *Client) handleTimeout(server *Server) {
	// handleFailedPong sends the DISCONNECT packet itself.
	client.handleFailedPong(server)
}

// handleFailedPong kills this session and hands identity to a waiting replacement.
func (client *Client) handleFailedPong(server *Server) {
	client.mu.Lock()
	pending := client.pendingLogin
	client.pendingLogin = nil
	client.mu.Unlock()

	// Deliver the reason before closing the socket so the displaced client
	// observes the same DISCONNECT whether the trigger was a hard timeout or a
	// reconnect probe that went unanswered.
	client.SendPacket("DISCONNECT", "CLIENT_TIMEOUT")
	client.Disconnect(server)

	if pending != nil {
		pending.inheritFrom(server, client)
		pending.resolve(&loginDecision{accepted: true, old: client})
	}
}

// resolve delivers the liveness verdict to the reconnecting session.
func (client *Client) resolve(d *loginDecision) {
	if client.loginResult == nil {
		return
	}
	select {
	case client.loginResult <- d:
	default:
	}
}

// inheritFrom copies identity, permissions and room ownership from a dead
// session onto this reconnecting one and swaps the registry entry. The new
// session stays in HANDSHAKE; its caller completes the CONNECTED transition
// (and the single CLIENTS_UPDATE) via loginDone / the legacy RELOGIN path.
//
// Locking: the new (calling) session's own fields are only ever written from
// its run goroutine, so they need no extra lock here. The old session's
// client-owned fields are taken under its own mu; registry structures stay
// under server.mu. The two locks are never held together, so no nesting
// deadlock is possible.
func (newClient *Client) inheritFrom(server *Server, old *Client) {
	// Snapshot the old session's client-owned state under its lock.
	old.mu.Lock()
	identity := struct {
		userName, buildId, nonce string
		protocolVersion          int
		permissions              Permissions
		wasAnnounced             bool
		game                     *Game
		state                    State
	}{
		userName:        old.userName,
		buildId:         old.buildId,
		nonce:           old.nonce,
		protocolVersion: old.protocolVersion,
		permissions:     old.permissions,
		wasAnnounced:    old.wasAnnounced,
		game:            old.game,
		state:           RECENTLY_DISCONNECTED,
	}
	old.state = RECENTLY_DISCONNECTED
	old.mu.Unlock()

	// Copy identity onto the new session (owned by the calling goroutine).
	newClient.userName = identity.userName
	newClient.buildId = identity.buildId
	newClient.protocolVersion = identity.protocolVersion
	newClient.permissions = identity.permissions
	newClient.nonce = identity.nonce
	newClient.expectedResponse = ""
	newClient.wasAnnounced = identity.wasAnnounced
	newClient.game = identity.game
	newClient.reconnecting = true

	// Swap the registry entry and move room membership under the server lock.
	server.mu.Lock()
	defer server.mu.Unlock()
	if identity.game != nil {
		// Membership belongs to the new session now.
		delete(identity.game.players, old.userName)
		identity.game.players[old.userName] = struct{}{}
	}
	if _, ok := server.clients[old]; ok {
		delete(server.clients, old)
	}
	if current := server.clientsByName[identity.userName]; current == old {
		delete(server.clientsByName, identity.userName)
	}
	server.clients[newClient] = struct{}{}
	server.clientsByName[identity.userName] = newClient
}

func (client *Client) remoteIp() string {
	host, _, err := net.SplitHostPort(client.conn.RemoteAddr().String())
	if err != nil {
		log.Fatalf("Client %v has no valid ip address", client.userName)
	}
	return host
}

// requestReplace drives the reconnect verdict against an existing session.
// Called by the new (handshaking) session.
func (newClient *Client) requestReplace(server *Server, old *Client) *loginDecision {
	old.mu.Lock()
	if old.pendingLogin != nil {
		old.mu.Unlock()
		return &loginDecision{accepted: false, old: old}
	}
	old.pendingLogin = newClient
	old.mu.Unlock()

	// The verdict is event-driven: a PONG from the old session resolves
	// loginResult immediately (rejection). Only silence past the probe timeout
	// forces the takeover.
	old.control <- controlEvent{kind: "ping", pending: newClient}
	timer := time.NewTimer(server.ReconnectProbeTimeout())
	defer timer.Stop()
	select {
	case decision := <-newClient.loginResult:
		return decision
	case <-timer.C:
		// No liveness answer within the window: take over the dead session.
		select {
		case old.control <- controlEvent{kind: "force", pending: newClient}:
		default:
		}
		select {
		case decision := <-newClient.loginResult:
			return decision
		case <-time.After(server.ReconnectProbeTimeout()):
			return &loginDecision{accepted: false, old: old}
		}
	}
}

// Handle_PONG answers a liveness probe. If a replacement is waiting and this
// session is alive, the duplicate connection is rejected while this one lives.
func (client *Client) Handle_PONG(server *Server, pkg *packet.Packet) CmdError {
	client.mu.Lock()
	client.waitingForPong = false
	pending := client.pendingLogin
	client.pendingLogin = nil
	client.mu.Unlock()

	if pending != nil {
		log.Printf("Client %v answered reconnect probe; rejecting duplicate session", client.Name())
		pending.rejected.Store(true)
		pending.SendPacket("ERROR", "RELOGIN", "CONNECTION_STILL_ALIVE")
		pending.gracefulClose()
		pending.resolve(&loginDecision{accepted: false, old: client})
	}
	return nil
}
