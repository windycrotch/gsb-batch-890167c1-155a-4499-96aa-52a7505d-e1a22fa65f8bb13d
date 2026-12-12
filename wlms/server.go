package main

import (
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/widelands/widelands-metaserver/wlnr/relayinterface"
)

const NETCMD_METASERVER_PING = "\x00\x03@"

// shutdownTimeout is the maximum time a shutdown may take. Every online
// session must be disconnected and every game removed within this window.
const shutdownTimeout = 5 * time.Second

type ReadWriteCloserWithIp interface {
	RemoteAddr() net.Addr
	Write(p []byte) (n int, err error)
	Read(p []byte) (n int, err error)
	Close() error
}

type BannedIP struct {
	ip    string
	until time.Time
}

// Server owns the global registry of online sessions and game rooms.
//
// All registry state (clients, games, bans, shutdown flags) is guarded by mu.
// Network I/O never happens while mu is held: packets are handed to the
// client's writer goroutine through a buffered channel. Callbacks that need to
// touch several clients/games therefore operate on snapshots taken under the
// lock. This makes the invariants
//
//   - a player name appears at most once in the online list
//   - a game room contains no detached or timed out player
//   - a game without a connected host is not joinable
//
// hold at every observation point, including reconnects and shutdown.
type Server struct {
	// Guards every field below this declaration in this struct.
	mu sync.RWMutex

	// All game (non-IRC) client sessions, connected or retained zombies.
	clients map[*Client]struct{}
	// Unique name -> session for game clients. The uniqueness invariant.
	clientsByName map[string]*Client

	// Monotonic counter assigning a stable login order to each new session.
	nextLoginSeq uint64
	// IRC nick -> session. IRC sessions have their own namespace.
	ircClients map[string]*Client
	// All game rooms.
	games map[*Game]struct{}
	// Unique room name -> room.
	gamesByName map[string]*Game
	// Currently banned IPs.
	banned []*BannedIP

	// True once shutdown has been requested. No new session is accepted then.
	shutdownRequested bool
	// True once the shutdown sequence has completed.
	shutdownDone bool

	// WaitGroup tracking all per-connection goroutines, so shutdown can wait
	// for every session to actually terminate.
	sessionWg sync.WaitGroup

	acceptedConnections chan ReadWriteCloserWithIp
	shutdownServer      chan struct{}
	serverHasShutdown   chan struct{}

	user_db              UserDb
	motd                 string
	clientSendingTimeout time.Duration
	pingCycleTime        time.Duration

	// announceDelay debounces lobby join/leave announcements. Kept per-server
	// so tests can shorten it without a racy package-level variable.
	announceDelay time.Duration

	// reconnectProbeTimeout bounds how long a reconnecting session waits for
	// the previous connection to prove it is still alive. A PONG within the
	// window rejects the duplicate; silence past it transfers the identity.
	reconnectProbeTimeout time.Duration

	// Time in which a game has to respond to the first ping.
	gameInitialPingTimeout time.Duration

	// Time a game has to respond to all consecutive pings.
	gamePingTimeout time.Duration

	clientForgetTimeout time.Duration
	gamePingerFactory   GamePingerFactory
	irc                 *IRCBridgerChannels
	relay               relayinterface.Client
	// The IP addresses of the wlnr instance
	relay_address AddressPair
}

type GamePingerFactory interface {
	New(ip string, timeout time.Duration) *GamePinger
}

func (s *Server) ClientSendingTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clientSendingTimeout
}

func (s *Server) SetClientSendingTimeout(d time.Duration) {
	s.mu.Lock()
	s.clientSendingTimeout = d
	s.mu.Unlock()
}

func (s *Server) PingCycleTime() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pingCycleTime
}
func (s *Server) SetPingCycleTime(d time.Duration) {
	s.mu.Lock()
	s.pingCycleTime = d
	s.mu.Unlock()
}

func (s *Server) AnnounceDelay() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.announceDelay
}
func (s *Server) SetAnnounceDelay(d time.Duration) {
	s.mu.Lock()
	s.announceDelay = d
	s.mu.Unlock()
}

func (s *Server) ReconnectProbeTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.reconnectProbeTimeout
}
func (s *Server) SetReconnectProbeTimeout(d time.Duration) {
	s.mu.Lock()
	s.reconnectProbeTimeout = d
	s.mu.Unlock()
}

func (s *Server) GamePingTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.gamePingTimeout
}
func (s *Server) SetGamePingTimeout(v time.Duration) {
	s.mu.Lock()
	s.gamePingTimeout = v
	s.mu.Unlock()
}

func (s *Server) GameInitialPingTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.gameInitialPingTimeout
}
func (s *Server) SetGameInitialPingTimeout(v time.Duration) {
	s.mu.Lock()
	s.gameInitialPingTimeout = v
	s.mu.Unlock()
}

func (s *Server) ClientForgetTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clientForgetTimeout
}
func (s *Server) SetClientForgetTimeout(v time.Duration) {
	s.mu.Lock()
	s.clientForgetTimeout = v
	s.mu.Unlock()
}

func (s *Server) Motd() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.motd
}
func (s *Server) SetMotd(v string) {
	s.mu.Lock()
	s.motd = v
	s.mu.Unlock()
}

func (s *Server) UserDb() UserDb {
	return s.user_db
}

func (s *Server) InitiateShutdown() error {
	s.mu.Lock()
	if s.shutdownRequested {
		s.mu.Unlock()
		return nil
	}
	s.shutdownRequested = true
	ch := s.shutdownServer
	s.mu.Unlock()
	close(ch)
	return nil
}

func (s *Server) WaitTillShutdown() {
	<-s.serverHasShutdown
}

// IsShuttingDown reports whether the shutdown sequence has started. New
// connections must be rejected while this is true.
func (s *Server) IsShuttingDown() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.shutdownRequested
}

func (s *Server) HasShutdownCompleted() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.shutdownDone
}

func (s *Server) NewGamePinger(ip string, ping_timeout time.Duration) *GamePinger {
	return s.gamePingerFactory.New(ip, ping_timeout)
}

// AddClient registers a fully logged in game or IRC session.
func (s *Server) AddClient(client *Client) {
	s.mu.Lock()
	if client.Permissions() == IRC {
		if _, exists := s.ircClients[client.Name()]; exists {
			log.Printf("Warning: IRC client %s is already listed", client.Name())
		}
		s.ircClients[client.Name()] = client
	} else {
		if existing, exists := s.clientsByName[client.Name()]; exists && existing != client {
			log.Printf("Warning: Game client %s is already connected, replacing stale entry", client.Name())
		}
		if client.loginSeq == 0 {
			s.nextLoginSeq++
			client.loginSeq = s.nextLoginSeq
		}
		s.clients[client] = struct{}{}
		s.clientsByName[client.Name()] = client
	}
	s.mu.Unlock()

	if client.Permissions() != IRC {
		go client.Announce(s)
	}
}

// claimNameLocked atomically reserves a game-client name under the registry
// lock. It returns false when the name is already taken by another session or
// reserved in the user database (reserved registered names cannot be claimed by
// an anonymous session). On success the session is inserted immediately, so a
// concurrent handshake can never observe the same name as free and claim it
// too. Callers that later fail the handshake must RemoveClient the session.
func (s *Server) claimNameLocked(client *Client, name string, rejectReserved bool) bool {
	if rejectReserved && s.user_db.ContainsName(name) {
		return false
	}
	if _, taken := s.clientsByName[name]; taken {
		return false
	}
	client.userName = name
	if client.loginSeq == 0 {
		s.nextLoginSeq++
		client.loginSeq = s.nextLoginSeq
	}
	s.clients[client] = struct{}{}
	s.clientsByName[name] = client
	return true
}

// RemoveClient unregisters a session. It only touches the registry; game
// membership must be cleaned up separately via Client.setGame().
func (s *Server) RemoveClient(client *Client) {
	s.mu.Lock()
	s.removeClientLocked(client)
	s.mu.Unlock()
}

func (s *Server) removeClientLocked(client *Client) {
	if client.Permissions() == IRC {
		if current := s.ircClients[client.Name()]; current == client {
			delete(s.ircClients, client.Name())
		}
		return
	}
	if _, exists := s.clients[client]; !exists {
		return
	}
	delete(s.clients, client)
	if current := s.clientsByName[client.Name()]; current == client {
		delete(s.clientsByName, client.Name())
	}
	log.Printf("Removing client %s", client.Name())
	if client.Permissions() != IRC {
		// Debounced: a quick reconnect within ANNOUNCE_DELAY suppresses the
		// IRC leave/rejoin noise because Announce re-checks registration.
		go client.Announce(s)
	}
}

func (s *Server) HasClient(name string) *Client {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clientsByName[name]
}

// hasClientObjectLocked reports registry membership. Callers hold s.mu.
func (s *Server) hasClientObjectLocked(c *Client) bool {
	_, ok := s.clients[c]
	return ok
}

func (s *Server) HasClientObject(c *Client) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.hasClientObjectLocked(c)
}

func (s *Server) HasIRCClient(name string) *Client {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ircClients[name]
}

// NrActiveClients counts connected game sessions (zombies and IRC excluded).
func (s *Server) NrActiveClients() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	count := 0
	for client := range s.clients {
		if client.State() == CONNECTED {
			count++
		}
	}
	return count
}

// snapshotActiveClients returns the connected game sessions under the lock.
func (s *Server) snapshotActiveClients() []*Client {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := make([]*Client, 0, len(s.clients))
	for client := range s.clients {
		if client.State() == CONNECTED {
			res = append(res, client)
		}
	}
	return res
}

func (s *Server) ForeachActiveClient(callback func(*Client)) {
	for _, client := range s.snapshotActiveClients() {
		callback(client)
	}
}

func (s *Server) AddKickedClient(c *Client) {
	ip := c.conn.RemoteAddr().(*net.TCPAddr).IP.String()
	log.Printf("Kicking IP %v for 5 minutes", ip)
	s.mu.Lock()
	s.banned = append(s.banned, &BannedIP{ip, time.Now().Add(5 * time.Minute)})
	s.mu.Unlock()
}

func (s *Server) AddBannedClient(c *Client) {
	ip := c.conn.RemoteAddr().(*net.TCPAddr).IP.String()
	log.Printf("Banning IP %v for 24 hours", ip)
	s.mu.Lock()
	s.banned = append(s.banned, &BannedIP{ip, time.Now().Add(24 * time.Hour)})
	s.mu.Unlock()
}

func (s *Server) IsBannedClient(c *Client) bool {
	ip := c.conn.RemoteAddr().(*net.TCPAddr).IP.String()
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.banned[:0]
	banned := false
	for _, entry := range s.banned {
		if entry.until.Before(now) {
			log.Printf("IP %v is no longer banned", entry.ip)
			continue
		}
		kept = append(kept, entry)
		if entry.ip == ip {
			banned = true
		}
	}
	s.banned = kept
	return banned
}

func (s *Server) AddGame(game *Game) {
	s.mu.Lock()
	if _, exists := s.gamesByName[game.Name()]; exists {
		s.mu.Unlock()
		log.Printf("Warning: game %s is already registered", game.Name())
		return
	}
	s.games[game] = struct{}{}
	s.gamesByName[game.Name()] = game
	s.mu.Unlock()
	s.BroadcastToConnectedClients("GAMES_UPDATE")
	s.BroadcastToIrc("A new game " + game.Name() + " was opened by " + game.Host())
}

// RemoveGame removes a room from the registry and detaches every remaining
// member, so no player ever keeps a reference to a dead room.
func (s *Server) RemoveGame(game *Game) {
	relayRemove := false
	usesRelay := false
	s.mu.Lock()
	if _, exists := s.games[game]; !exists {
		s.mu.Unlock()
		return
	}
	log.Printf("Removing game '%s'", game.Name())
	usesRelay = game.UsesRelay()
	delete(s.games, game)
	if current := s.gamesByName[game.Name()]; current == game {
		delete(s.gamesByName, game.Name())
	}
	// Detach every session that still points at this room.
	for client := range s.clients {
		if client.game == game {
			client.game = nil
		}
	}
	// Clear the member set so the room can never report stale players.
	game.players = make(map[string]struct{})
	relayRemove = usesRelay
	s.mu.Unlock()

	if relayRemove {
		s.RelayRemoveGame(game.Name())
	}
	s.BroadcastToConnectedClients("GAMES_UPDATE")
}

func (s *Server) HasGame(name string) *Game {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.gamesByName[name]
}

func (s *Server) NrGames() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.games)
}

func (s *Server) ForeachGame(callback func(*Game)) {
	s.mu.RLock()
	snap := make([]*Game, 0, len(s.games))
	for game := range s.games {
		snap = append(snap, game)
	}
	s.mu.RUnlock()
	for _, game := range snap {
		callback(game)
	}
}

// TotalRoomMembers is the sum of players over all rooms. It must never grow
// without bound while the session count is stable.
func (s *Server) TotalRoomMembers() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for game := range s.games {
		n += len(game.players)
	}
	return n
}

func (s *Server) BroadcastToConnectedClients(data ...interface{}) {
	for _, client := range s.snapshotActiveClients() {
		client.SendPacket(data...)
	}
}

func (s *Server) BroadcastToIrc(message string) {
	s.BroadcastToIrcFromUser(message, "")
}

func (s *Server) BroadcastToIrcFromUser(message, nick string) {
	select {
	case s.irc.messagesToIRC <- Message{
		message: message,
		nick:    nick,
	}:
	default:
		log.Println("Message queue to IRC full")
	}
}

func RunServer(db UserDb, irc *IRCBridgerChannels, hostname string) {
	ln, err := net.Listen("tcp", ":7395")
	if err != nil {
		log.Fatal(err)
	}

	C := make(chan ReadWriteCloserWithIp, 64)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			C <- conn
		}
	}()

	server := CreateServerUsing(C, db, irc, hostname)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		log.Printf("Signal received, initiating shutdown")
		server.InitiateShutdown()
	}()

	server.WaitTillShutdown()
	// Stop accepting new TCP connections and reject anything queued.
	ln.Close()
}

type RealGamePingerFactory struct {
	server *Server
}

func (gpf RealGamePingerFactory) New(ip string, timeout time.Duration) *GamePinger {
	pinger := &GamePinger{make(chan bool)}

	data := make([]byte, len(NETCMD_METASERVER_PING))
	go func() {
		conn, err := net.DialTimeout("tcp", net.JoinHostPort(ip, "7396"), timeout)
		if err != nil {
			pinger.C <- false
			return
		}
		defer conn.Close()

		conn.SetDeadline(time.Now().Add(timeout))
		n, err := conn.Write([]byte(NETCMD_METASERVER_PING))
		if err != nil || n != len(NETCMD_METASERVER_PING) {
			pinger.C <- false
			return
		}

		conn.SetDeadline(time.Now().Add(timeout))
		_, err = conn.Read(data)
		if err != nil || string(data) != NETCMD_METASERVER_PING {
			pinger.C <- false
			return
		}
		pinger.C <- true
	}()

	return pinger
}

func (server *Server) InjectGamePingerFactory(gpf GamePingerFactory) {
	server.mu.Lock()
	server.gamePingerFactory = gpf
	server.mu.Unlock()
}

func (server *Server) RelayCreateGame(name string, password string) bool {
	if !server.relay.CreateGame(name, password) {
		log.Printf("ERROR: Unable to create a game on the relay server. This should not happen")
		return false
	}
	return true
}

func (server *Server) RelayRemoveGame(name string) bool {
	if !server.relay.RemoveGame(name) {
		log.Printf("ERROR: Told to remove game %s on relay but unable to do so.", name)
		return false
	}
	return true
}

// The relay informs us that the game with the given name has been connected by the host
func (server *Server) GameConnected(name string) {
	log.Printf("Relay notifies us that the host connected to its game '%s'", name)
	server.mu.RLock()
	game := server.gamesByName[name]
	server.mu.RUnlock()
	if game == nil {
		log.Printf(" Game '%s' is unknown, might already been closed", name)
		return
	}
	game.SetState(server, CONNECTABLE)
}

// The relay informs us that the game with the given name has been closed
func (server *Server) GameClosed(name string) {
	log.Printf("Relay notifies us that the game '%s' has been closed", name)
	game := server.HasGame(name)
	if game == nil {
		// The game might have already been deleted when the host has notified us about its end
		return
	}
	server.RemoveGame(game)
}

// The current status has been requested over RPC
func (s *Server) Status() *relayinterface.ServerStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	users := 0
	clientsInGames := 0
	for c := range s.clients {
		if c.State() == CONNECTED && c.Permissions() != IRC {
			users++
			if c.Game() != nil {
				clientsInGames++
			}
		}
	}
	games := 0
	openGames := 0
	for g := range s.games {
		games++
		if g.State() == CONNECTABLE {
			openGames++
		}
	}

	return &relayinterface.ServerStatus{
		NClients:        users,
		NClientsInGames: clientsInGames,
		NGames:          games,
		NOpenGames:      openGames,
	}
}

func (server *Server) GetRelayAddresses() AddressPair {
	server.mu.RLock()
	defer server.mu.RUnlock()
	return server.relay_address
}

func newServer(db UserDb, irc *IRCBridgerChannels) *Server {
	return &Server{
		acceptedConnections:    make(chan ReadWriteCloserWithIp, 256),
		shutdownServer:         make(chan struct{}),
		serverHasShutdown:      make(chan struct{}),
		clients:                make(map[*Client]struct{}),
		clientsByName:          make(map[string]*Client),
		ircClients:             make(map[string]*Client),
		games:                  make(map[*Game]struct{}),
		gamesByName:            make(map[string]*Game),
		user_db:                db,
		gameInitialPingTimeout: time.Second * 10,
		gamePingTimeout:        time.Second * 30,
		pingCycleTime:          time.Second * 15,
		announceDelay:          ANNOUNCE_DELAY,
		reconnectProbeTimeout:  time.Second * 3,
		clientSendingTimeout:   time.Minute * 2,
		clientForgetTimeout:    time.Minute * 5,
		irc:                    irc,
		relay_address:          AddressPair{"", ""},
	}
}

func CreateServerUsing(acceptedConnections chan ReadWriteCloserWithIp, db UserDb, irc *IRCBridgerChannels, hostname string) *Server {
	server := newServer(db, irc)
	server.acceptedConnections = acceptedConnections

	// Get the IP addresses of our domain
	ips, err := net.LookupIP(hostname)
	if err != nil {
		log.Fatal("Failed to resolve own hostname")
		return nil
	}
	// Select one IPv4 and one IPv6 address and store them
	// Note: This program assumes that the server supports both IP versions
	for _, ip := range ips {
		if ip.To4() != nil {
			server.relay_address.ipv4 = ip.String()
			continue
		}
		server.relay_address.ipv6 = ip.String()
	}
	if server.relay_address.ipv4 == "" || server.relay_address.ipv6 == "" {
		log.Fatal("Could not get an IPv4 and an IPv6 address for own host")
		return nil
	}
	log.Printf("Using %v and %v as IP addresses of the relay", server.relay_address.ipv4, server.relay_address.ipv6)

	server.relay = relayinterface.NewClientRPC(server)

	server.gamePingerFactory = RealGamePingerFactory{server}
	go server.runIRCPump()
	go server.mainLoop()
	return server
}

// runIRCPump translates IRC bridge events into registry changes.
func (s *Server) runIRCPump() {
	for {
		select {
		case m := <-s.irc.messagesFromIRC:
			s.BroadcastToConnectedClients("CHAT", "<IRC> "+m.nick, m.message, "public")
		case nick := <-s.irc.clientsJoiningIRC:
			if s.HasIRCClient(nick) != nil {
				log.Printf("Warning: Told to add IRC client %v which is already listed", nick)
				continue
			}
			client := NewIRCClient(nick)
			s.AddClient(client)
			s.BroadcastToConnectedClients("CLIENTS_UPDATE")
		case nick := <-s.irc.clientsLeavingIRC:
			client := s.HasIRCClient(nick)
			if client != nil {
				s.RemoveClient(client)
				s.BroadcastToConnectedClients("CLIENTS_UPDATE")
			}
		case <-s.shutdownServer:
			return
		}
	}
}

func (s *Server) mainLoop() {
	defer s.relay.CloseConnection()
	for {
		select {
		case conn, ok := <-s.acceptedConnections:
			if !ok {
				s.finishShutdown()
				return
			}
			if s.IsShuttingDown() {
				// Do not start any new session once shutdown began.
				conn.Close()
				continue
			}
			s.sessionWg.Add(1)
			go func() {
				defer s.sessionWg.Done()
				DealWithNewConnection(conn, s)
			}()
		case <-s.shutdownServer:
			s.executeShutdown()
			return
		}
	}
}

// executeShutdown disconnects every session and removes every room, bounded by
// shutdownTimeout, then marks the server as fully shut down.
func (s *Server) executeShutdown() {
	log.Printf("Shutting down: disconnecting all sessions")
	deadline := time.Now().Add(shutdownTimeout)

	// Snapshot everything that has to go.
	s.mu.Lock()
	clients := make([]*Client, 0, len(s.clients))
	for c := range s.clients {
		clients = append(clients, c)
	}
	games := make([]*Game, 0, len(s.games))
	for g := range s.games {
		games = append(games, g)
	}
	s.mu.Unlock()

	// Rooms first: detach members and tell the relay to close them.
	for _, game := range games {
		s.RemoveGame(game)
	}

	// Then terminate every session, connected or zombie. The disconnect
	// packet is flushed by each writer goroutine before the socket closes.
	for _, client := range clients {
		client.SendPacket("DISCONNECT", "SERVER_SHUTDOWN")
		client.gracefulClose()
	}

	// Wait for the per-connection goroutines, but never past the deadline.
	done := make(chan struct{})
	go func() {
		s.sessionWg.Wait()
		close(done)
	}()
	remaining := time.Until(deadline)
	if remaining <= 0 {
		remaining = time.Millisecond
	}
	select {
	case <-done:
	case <-time.After(remaining):
		// A slow peer blocked a writer past the deadline: force it now.
		log.Printf("Warning: shutdown deadline of %v reached, forcing remaining sessions closed", shutdownTimeout)
		for _, client := range clients {
			client.forceClose()
		}
	}

	// Registry must be empty whatever the goroutines did.
	s.mu.Lock()
	for c := range s.clients {
		s.removeClientLocked(c)
	}
	for g := range s.games {
		delete(s.games, g)
		delete(s.gamesByName, g.Name())
	}
	s.shutdownDone = true
	s.mu.Unlock()

	close(s.acceptedConnections)
	log.Printf("Shutdown complete: %d sessions, %d games remaining", s.NrActiveClients(), s.NrGames())
	s.serverHasShutdown <- struct{}{}
}

// finishShutdown is used when the accepted-connections channel was closed
// without an explicit shutdown signal (tests drive the channel directly).
func (s *Server) finishShutdown() {
	s.mu.Lock()
	if s.shutdownDone {
		s.mu.Unlock()
		return
	}
	s.shutdownRequested = true
	for c := range s.clients {
		c.forceClose()
		s.removeClientLocked(c)
	}
	for g := range s.games {
		delete(s.games, g)
		delete(s.gamesByName, g.Name())
	}
	s.shutdownDone = true
	s.mu.Unlock()
	s.serverHasShutdown <- struct{}{}
}
