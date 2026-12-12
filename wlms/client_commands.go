package main

import (
	"fmt"
	"log"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/widelands/widelands-metaserver/wlms/packet"
)

// escapeChatMessage neutralizes the opening angle bracket in public lobby
// messages so they cannot be interpreted as markup by other clients. Only
// '<' is escaped (to '&lt;'); '>' is preserved, matching the wire contract.
func escapeChatMessage(message string) string {
	return strings.ReplaceAll(message, "<", "&lt;")
}

func (client *Client) Handle_CHAT(server *Server, pkg *packet.Packet) CmdError {
	var message, receiver string
	if err := pkg.Unpack(&message, &receiver); err != nil {
		return CmdPacketError{err.Error()}
	}

	if len(receiver) == 0 {
		server.mu.Lock()
		if !client.wasAnnounced {
			client.wasAnnounced = true
		}
		server.mu.Unlock()
		// Public lobby messages are rendered by clients as markup, so escape
		// opening angle brackets to prevent injection. Private messages are
		// delivered verbatim.
		safe := escapeChatMessage(message)
		server.BroadcastToConnectedClients("CHAT", client.Name(), safe, "public")
		server.BroadcastToIrc(client.Name() + ": " + message)
	} else {
		recvClient := server.HasClient(receiver)
		recvClientIRC := server.HasIRCClient(receiver)
		if recvClient == nil {
			if recvClientIRC != nil && recvClientIRC.permissions == IRC {
				client.SendPacket("CHAT", "", "Private messages to IRC users are not supported.", "system")
			} else if client.protocolVersion >= BUILD20 {
				client.SendPacket("ERROR", "CHAT", "NO_SUCH_USER")
			}
			return nil
		}
		if recvClient != client {
			recvClient.SendPacket("CHAT", client.Name(), escapeChatMessage(message), "private")
		}
	}
	return nil
}

func (client *Client) Handle_CMD(server *Server, pkg *packet.Packet) CmdError {
	var cmd, params string
	if err := pkg.Unpack(&cmd, &params); err != nil {
		return CmdPacketError{err.Error()}
	}

	if client.permissions != SUPERUSER {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}

	switch cmd {
	case "kick":
		recvClient := server.HasClient(params)
		if recvClient != nil && recvClient.permissions != SUPERUSER {
			server.AddKickedClient(recvClient)
			recvClient.Disconnect(server)
			server.RemoveClient(recvClient)
			client.SendPacket("CHAT", "", "Kicked the user for 5 minutes.", "system")
			return nil
		}
		game := server.HasGame(params)
		if game != nil {
			server.RemoveGame(game)
			return nil
		}
		if recvClient != nil && recvClient.permissions == SUPERUSER {
			client.SendPacket("CHAT", "", "Kicking admin users is not supported.", "system")
			return nil
		}
		recvClientIRC := server.HasIRCClient(params)
		if recvClientIRC != nil && recvClientIRC.permissions == IRC {
			client.SendPacket("CHAT", "", "Kicking IRC users is not supported.", "system")
			return nil
		}
		if client.protocolVersion >= BUILD20 {
			client.SendPacket("ERROR", "CMD", "NO_SUCH_USER")
			return nil
		}
	case "ban":
		recvClient := server.HasClient(params)
		if recvClient != nil {
			if recvClient.permissions == SUPERUSER {
				client.SendPacket("CHAT", "", "Banning admin users is not supported.", "system")
				return nil
			}
			server.AddBannedClient(recvClient)
			recvClient.Disconnect(server)
			server.RemoveClient(recvClient)
			client.SendPacket("CHAT", "", "Banning the IP of the user for 24 hours.", "system")
			return nil
		}
		recvClientIRC := server.HasIRCClient(params)
		if recvClientIRC != nil && recvClientIRC.permissions == IRC {
			client.SendPacket("CHAT", "", "Banning IRC users is not supported.", "system")
			return nil
		}
		if client.protocolVersion >= BUILD20 {
			client.SendPacket("ERROR", "CMD", "NO_SUCH_USER")
			return nil
		}
	case "warn":
		parts := strings.SplitN(params, " ", 2)
		if len(parts) != 2 {
			return CmdPacketError{"INVALID_CMD_PARAMETERS"}
		}
		recvClient := server.HasClient(parts[0])
		recvClientIRC := server.HasIRCClient(parts[0])
		if recvClient == nil {
			if recvClientIRC != nil && recvClientIRC.permissions == IRC {
				client.SendPacket("CHAT", "", "Private messages to IRC users are not supported.", "system")
			} else if client.protocolVersion >= BUILD20 {
				client.SendPacket("ERROR", "CMD", "NO_SUCH_USER")
			}
			return nil
		}
		recvClient.SendPacket("CHAT", "", parts[1], "system")

	default:
		return CmdPacketError{"UNKNOWN_COMMAND"}
	}

	return nil
}

func (client *Client) Handle_MOTD(server *Server, pkg *packet.Packet) CmdError {
	var message string
	if err := pkg.Unpack(&message); err != nil {
		return CmdPacketError{err.Error()}
	}

	if client.permissions != SUPERUSER {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}
	server.SetMotd(message)
	server.BroadcastToConnectedClients("CHAT", "", server.Motd(), "system")
	return nil
}

func (client *Client) Handle_ANNOUNCEMENT(server *Server, pkg *packet.Packet) CmdError {
	var message string
	if err := pkg.Unpack(&message); err != nil {
		return CmdPacketError{err.Error()}
	}

	if client.permissions != SUPERUSER {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}
	server.BroadcastToConnectedClients("CHAT", "", message, "system")
	return nil
}

func (client *Client) Handle_DISCONNECT(server *Server, pkg *packet.Packet) CmdError {
	var reason string
	if err := pkg.Unpack(&reason); err != nil {
		log.Printf("Client %v left for unknown reason", client.Name())
		return CmdPacketError{err.Error()}
	}
	log.Printf("Client %v left. Reason: '%v'", client.Name(), reason)

	// Deterministic, synchronous cleanup: leave any room, drop the registry
	// entry and announce the departure before the handler returns. The state
	// is changed silently and the single lobby update is emitted by the
	// debounced Announce scheduled inside RemoveClient, so by the time any
	// observer receives CLIENTS_UPDATE the session is already fully gone.
	client.setGame(nil, server)
	client.mu.Lock()
	client.state = RECENTLY_DISCONNECTED
	client.mu.Unlock()
	server.RemoveClient(client)
	client.loggedOut = true
	client.forceClose()
	return nil
}

func (c *Client) Handle_LOGIN(server *Server, pkg *packet.Packet) CmdError {
	if c.State() == CONNECTED {
		return CriticalCmdPacketError{"ALREADY_LOGGED_IN"}
	}
	var isRegisteredOnServer bool
	if err := pkg.Unpack(&c.protocolVersion, &c.userName, &c.buildId, &isRegisteredOnServer); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	log.Printf("Client %v wants to log in (%v, version %v, registered=%v)", c.userName, c.buildId, c.protocolVersion, isRegisteredOnServer)

	if !isSupportedVersion(c.protocolVersion) {
		return CriticalCmdPacketError{"UNSUPPORTED_PROTOCOL"}
	}

	nonce, err := pkg.ReadString()
	if err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	c.nonce = nonce

	if server.IsBannedClient(c) {
		if c.protocolVersion < BUILD21 {
			return CriticalCmdPacketError{"WRONG_PASSWORD"}
		}
		return CriticalCmdPacketError{"BANNED"}
	}

	if isRegisteredOnServer {
		if !server.UserDb().ContainsName(c.userName) {
			return CriticalCmdPacketError{"WRONG_PASSWORD"}
		}
		return c.sendChallenge(server)
	}
	return c.resolveIdentity(server, false)
}

func (c *Client) Handle_CHECK_PWD(server *Server, pkg *packet.Packet) CmdError {
	if c.State() == CONNECTED {
		return CriticalCmdPacketError{"ALREADY_LOGGED_IN"}
	}
	if err := pkg.Unpack(&c.protocolVersion, &c.userName, &c.buildId); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	log.Printf("Client %v wants to check its password (%v, version %v)", c.userName, c.buildId, c.protocolVersion)

	if c.protocolVersion < BUILD21 {
		return CriticalCmdPacketError{"UNSUPPORTED_PROTOCOL"}
	}

	if !server.UserDb().ContainsName(c.userName) {
		return CriticalCmdPacketError{"WRONG_PASSWORD"}
	}
	if err := c.sendChallenge(server); err != nil {
		return err
	}
	c.mu.Lock()
	c.state = CHECK_PWD
	c.mu.Unlock()
	return nil
}

func (c *Client) sendChallenge(server *Server) CmdError {
	var challenge string
	var success bool
	challenge, c.expectedResponse, success = server.UserDb().GenerateChallengeResponsePairFromUsername(c.userName)
	if !success {
		return CriticalCmdPacketError{"WRONG_PASSWORD"}
	}
	c.SendPacket("PWD_CHALLENGE", challenge)
	return nil
}

func (c *Client) Handle_PWD_CHALLENGE(server *Server, pkg *packet.Packet) CmdError {
	var response string
	if err := pkg.Unpack(&response); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}
	if c.expectedResponse != response {
		return CriticalCmdPacketError{"WRONG_PASSWORD"}
	}
	c.mu.Lock()
	state := c.state
	c.mu.Unlock()
	switch state {
	case HANDSHAKE:
		c.permissions = server.UserDb().Permissions(c.userName)
		c.nonce = server.UserDb().GenerateDowngradedUserNonce(c.userName, c.userName)
		return c.resolveIdentity(server, true)
	case CHECK_PWD:
		c.mu.Lock()
		c.state = HANDSHAKE
		c.mu.Unlock()
		permissions := server.UserDb().Permissions(c.userName)
		c.SendPacket("PWD_OK", c.userName, permissions.String())
	default:
		c.SendPacket("ERROR", "PWD_CHALLENGE", "Invalid connection state")
		c.Disconnect(server)
	}
	return nil
}

// resolveIdentity enforces the single-online-session invariant for a fresh
// LOGIN. The nonce distinguishes a reconnecting player from a different player
// claiming an occupied name:
//
//   - Same nonce (and name) as an existing session: this is the same player
//     reconnecting. A still-alive old session answers the liveness probe and
//     rejects the duplicate; a dead one is replaced and its room membership is
//     inherited.
//   - Different nonce: this is another player. If the name is taken the new
//     session is assigned a free, suffixed name rather than touching the
//     existing session.
func (c *Client) resolveIdentity(server *Server, isRegisteredOnServer bool) CmdError {
	existing := server.HasClient(c.userName)
	if existing == nil {
		// No live/retained session with the name.
		if isRegisteredOnServer || !server.UserDb().ContainsName(c.userName) {
			// Registered names stay reserved to their owner; anonymous names
			// may be claimed. Reserve atomically so a racing handshake cannot
			// take the same name first.
			server.mu.Lock()
			ok := server.claimNameLocked(c, c.userName, false)
			server.mu.Unlock()
			if ok {
				return c.loginDone(server)
			}
			// Lost a race: fall through to finding a free suffixed name.
		}
		c.findUnconnectedName(server)
		return nil
	}

	if existing.nonce != c.nonce {
		// A different player wants an occupied name: assign a free one.
		c.findUnconnectedName(server)
		return nil
	}

	// Same player reconnecting with the same nonce.
	if existing.State() == RECENTLY_DISCONNECTED {
		// Fast path: previous connection is already known dead, inherit at once.
		c.inheritFrom(server, existing)
		return c.loginDone(server)
	}

	// Same-name session still connected: run the liveness verdict window.
	decision := c.requestReplace(server, existing)
	if !decision.accepted {
		// The old session answered: this duplicate is rejected (the ERROR was
		// already sent) and its connection closed.
		return nil
	}
	return c.loginDone(server)
}

func (c *Client) loginDone(server *Server) CmdError {
	c.mu.Lock()
	alreadyConnected := c.state == CONNECTED
	c.mu.Unlock()
	if alreadyConnected {
		log.Printf("Told to finish login of client %v but it is already logged in. Disconnecting.", c.Name())
		c.SendPacket("ERROR", "LOGIN", "ALREADY_LOGGED_IN")
		c.Disconnect(server)
		return nil
	}

	log.Printf("Client %v logged in (%v, version %v, %v)", c.userName, c.buildId, c.protocolVersion, c.permissions)

	c.SendPacket("LOGIN", c.userName, c.permissions.String())
	if c.protocolVersion <= BUILD19 {
		c.SendPacket("CHAT", "", "Welcome on the Widelands Metaserver!", "system")
	}
	c.SendPacket("TIME", int(time.Now().Unix()))
	if c.protocolVersion <= BUILD19 {
		c.SendPacket("CHAT", "", "Our forums can be found at:", "system")
		c.SendPacket("CHAT", "", "https://www.widelands.org/forum/", "system")
		c.SendPacket("CHAT", "", "For reporting bugs, visit:", "system")
		c.SendPacket("CHAT", "", "https://www.widelands.org/wiki/ReportingBugs/", "system")
	}

	// AddClient is idempotent: a session whose name was already atomically
	// reserved (findUnconnectedName / a fresh claim) is simply confirmed here.
	// It also starts the debounced Announce that delivers the lobby join.
	server.AddClient(c)
	if c.reconnecting {
		// A reconnect must update the lobby immediately, since the previous
		// session was already announced.
		c.transitionTo(server, CONNECTED)
	} else {
		// Fresh login: become CONNECTED without an immediate broadcast; the
		// announcement arrives through the debounced Announce goroutine.
		c.mu.Lock()
		c.state = CONNECTED
		c.mu.Unlock()
	}

	if len(server.Motd()) != 0 {
		c.SendPacket("CHAT", "", server.Motd(), "system")
	}
	return nil
}

// findUnconnectedName atomically reserves a free suffixed name and finishes
// the login. The search-and-claim is entirely under the registry lock so two
// concurrent handshakes can never both pick the same name.
func (c *Client) findUnconnectedName(server *Server) {
	log.Printf("Client %v generates new name", c.userName)
	baseName := c.userName

	server.mu.Lock()
	claimed := false
	for nameIndex := 1; nameIndex <= 1000; nameIndex++ {
		candidate := fmt.Sprintf("%s%d", baseName, nameIndex)
		if !server.claimNameLocked(c, candidate, true) {
			continue
		}
		if c.protocolVersion >= BUILD20 && (c.permissions == REGISTERED || c.permissions == SUPERUSER) {
			c.nonce = server.user_db.GenerateDowngradedUserNonce(baseName, c.userName)
		}
		c.permissions = UNREGISTERED
		claimed = true
		break
	}
	server.mu.Unlock()

	if !claimed {
		log.Printf("ERROR: Tried to find an unused name for client %v but failed 1000 times. This should not happen", baseName)
		c.Disconnect(server)
		return
	}
	if err := c.loginDone(server); err != nil {
		// Release the reservation if finalization failed.
		server.RemoveClient(c)
		_ = err
	}
}

// Handle_RELOGIN implements the legacy reconnect command. The semantics match
// the fresh LOGIN takeover: if the old session answers within the verdict
// window the reconnect is rejected, otherwise the new connection inherits the
// identity, permissions and room of the old one.
func (client *Client) Handle_RELOGIN(server *Server, pkg *packet.Packet) CmdError {
	if client.State() == CONNECTED {
		return CriticalCmdPacketError{"ALREADY_LOGGED_IN"}
	}
	var isRegisteredOnServer bool
	var protocolVersion int
	var userName, buildId, nonce string
	if err := pkg.Unpack(&protocolVersion, &userName, &buildId, &isRegisteredOnServer); err != nil {
		return CriticalCmdPacketError{err.Error()}
	}

	if isRegisteredOnServer || protocolVersion >= BUILD20 {
		n, err := pkg.ReadString()
		if err != nil {
			return CriticalCmdPacketError{err.Error()}
		}
		nonce = n
	}

	if server.IsBannedClient(client) {
		if client.protocolVersion < BUILD21 {
			return CriticalCmdPacketError{"WRONG_PASSWORD"}
		}
		return CriticalCmdPacketError{"BANNED"}
	}

	oldClient := server.HasClient(userName)
	if oldClient == nil {
		return CriticalCmdPacketError{"NOT_LOGGED_IN"}
	}

	informationMatches :=
		protocolVersion == oldClient.protocolVersion &&
			buildId == oldClient.buildId &&
			nonce == oldClient.nonce
	if !informationMatches {
		return CriticalCmdPacketError{"WRONG_INFORMATION"}
	}

	if oldClient.State() == RECENTLY_DISCONNECTED {
		log.Printf("Client %v reconnects immediately after a recent disconnect", userName)
		client.legacyAdopt(server, oldClient)
		client.SendPacket("RELOGIN")
		client.transitionTo(server, CONNECTED)
		return nil
	}

	log.Printf("Client %v wants to reconnect; probing old session", userName)
	decision := client.requestReplace(server, oldClient)
	if !decision.accepted {
		// Old session survived; the RELOGIN ERROR was already sent and the
		// new connection closed.
		return nil
	}
	// Takeover completed: legacy clients expect a RELOGIN confirmation.
	client.legacyAdopt(server, oldClient)
	client.SendPacket("RELOGIN")
	client.transitionTo(server, CONNECTED)
	return nil
}

// legacyAdopt copies the old session's identity without sending a fresh LOGIN
// packet (the legacy client expects RELOGIN instead).
func (client *Client) legacyAdopt(server *Server, old *Client) {
	client.protocolVersion = old.protocolVersion
	client.permissions = old.permissions
	client.buildId = old.buildId
	client.nonce = old.nonce
	client.inheritFrom(server, old)
	client.cancelForget()
}

func (client *Client) Handle_GAME_OPEN(server *Server, pkg *packet.Packet) CmdError {
	var gameName string
	if err := pkg.Unpack(&gameName); err != nil {
		return CmdPacketError{err.Error()}
	}
	// Player capacity is an optional trailing integer field. Legacy clients
	// always send it; modern clients normally omit it (unlimited), but accept
	// it when present so the room can still be capped.
	maxPlayer := 0
	if n, err := pkg.ReadInt(); err == nil {
		maxPlayer = n
	}
	if server.HasGame(gameName) != nil {
		return CmdPacketError{"GAME_EXISTS"}
	}

	if client.protocolVersion == BUILD19 {
		log.Printf("Starting new game '%v' on computer of host %v", gameName, client.Name())
		game := NewGame(client.userName, client.buildId, server, gameName, false, maxPlayer)
		client.setGame(game, server)
	} else {
		log.Printf("Starting new game '%v' on relay for host %v", gameName, client.Name())
		var challenge, response string
		var success bool
		if client.permissions == REGISTERED || client.permissions == SUPERUSER {
			challenge, response, success = server.UserDb().GenerateChallengeResponsePairFromUsername(client.userName)
		} else {
			challenge, response, success = GenerateChallengeResponsePairFromSecret(client.nonce)
		}
		if !success {
			log.Printf("Error: Failed to generate challenge/response for client %v when opening game on relay", client.userName)
			client.Disconnect(server)
			return nil
		}
		if !server.RelayCreateGame(gameName, response) {
			return CmdPacketError{"RELAY_ERROR"}
		}
		game := NewGame(client.userName, client.buildId, server, gameName, true, maxPlayer)
		// Register the room (and broadcast the list updates) before handing the
		// host its relay challenge, so lobby state updates always precede the
		// connection details on the wire.
		client.setGame(game, server)
		ips := server.GetRelayAddresses()
		if client.conn.RemoteAddr().(*net.TCPAddr).IP.To4() != nil {
			client.SendPacket("GAME_OPEN", challenge, ips.ipv4, true, ips.ipv6)
		} else {
			client.SendPacket("GAME_OPEN", challenge, ips.ipv6, true, ips.ipv4)
		}
	}

	log.Printf("Client %v hosts game '%v'", client.userName, gameName)
	return nil
}

func (client *Client) Handle_GAME_CONNECT(server *Server, pkg *packet.Packet) CmdError {
	gameName, err := pkg.ReadString()
	if err != nil {
		return CmdPacketError{err.Error()}
	}

	game := server.HasGame(gameName)
	if game == nil {
		return CmdPacketError{"NO_SUCH_GAME"}
	}

	// Enforce the room's player capacity (including the host) before any other
	// join validation, so a full room reports GAME_FULL rather than a
	// connectability error.
	server.mu.RLock()
	full := game.maxPlayers > 0 && game.NrPlayers() >= game.maxPlayers
	server.mu.RUnlock()
	if full {
		return CmdPacketError{"GAME_FULL"}
	}

	// A room whose host is gone (or which is not connectable) must not accept
	// new members. This prevents players joining a dead room.
	if game.usesRelay && game.State() != CONNECTABLE {
		return CmdPacketError{"NO_SUCH_GAME"}
	}

	log.Printf("Client %v joined game '%v'", client.userName, game.Name())
	if client.protocolVersion == BUILD19 {
		if game.UsesRelay() {
			return CmdPacketError{"NO_SUCH_GAME"}
		}
		host := server.HasClient(game.Host())
		if host == nil || host.State() != CONNECTED {
			return CmdPacketError{"NO_SUCH_GAME"}
		}
		client.SendPacket("GAME_CONNECT", host.remoteIp())
	} else {
		ips := server.GetRelayAddresses()
		if client.conn.RemoteAddr().(*net.TCPAddr).IP.To4() != nil {
			client.SendPacket("GAME_CONNECT", ips.ipv4, true, ips.ipv6)
		} else {
			client.SendPacket("GAME_CONNECT", ips.ipv6, true, ips.ipv4)
		}
	}
	client.setGame(game, server)
	return nil
}

func (client *Client) Handle_GAME_START(server *Server, pkg *packet.Packet) CmdError {
	if client.game == nil {
		return InvalidPacketError{}
	}
	if client.game.Host() != client.Name() {
		return CmdPacketError{"DEFICIENT_PERMISSION"}
	}

	client.SendPacket("GAME_START")
	client.game.SetState(server, RUNNING)
	return nil
}

func (client *Client) Handle_GAME_DISCONNECT(server *Server, pkg *packet.Packet) CmdError {
	client.setGame(nil, server)
	return nil
}

func (client *Client) Handle_CLIENTS(server *Server, pkg *packet.Packet) CmdError {
	nFields := 4
	if client.protocolVersion < BUILD20 {
		nFields = 5
	}

	type row struct {
		seq                      uint64
		name, build, game, perms string
	}
	rows := make([]row, 0)
	server.mu.RLock()
	for other := range server.clients {
		if other.State() != CONNECTED {
			continue
		}
		if client.protocolVersion == BUILD19 && other.permissions == IRC {
			continue
		}
		if !other.wasAnnounced && other != client {
			continue
		}
		gameName := ""
		if other.game != nil {
			gameName = other.game.Name()
		}
		rows = append(rows, row{other.loginSeq, other.userName, other.buildId, gameName, other.permissions.String()})
	}
	// IRC sessions live in their own map.
	for nick, other := range server.ircClients {
		if client.protocolVersion == BUILD19 {
			continue
		}
		if !other.wasAnnounced && other != client {
			continue
		}
		rows = append(rows, row{other.loginSeq, nick, other.buildId, "", "IRC"})
	}
	server.mu.RUnlock()

	// Emit rows in stable login order so the lobby list is identical regardless
	// of Go's randomized map iteration.
	sort.Slice(rows, func(i, j int) bool { return rows[i].seq < rows[j].seq })

	data := make([]interface{}, 2+len(rows)*nFields)
	data[0] = "CLIENTS"
	data[1] = len(rows)
	n := 2
	for _, r := range rows {
		data[n+0] = r.name
		data[n+1] = r.build
		data[n+2] = r.game
		data[n+3] = r.perms
		if nFields == 5 {
			data[n+4] = ""
		}
		n += nFields
	}
	client.SendPacket(data...)
	return nil
}

func (client *Client) Handle_GAMES(server *Server, pkg *packet.Packet) CmdError {
	isReleaseBuild := func(b string) bool {
		return strings.HasPrefix(b, "build-")
	}
	releaseClient := isReleaseBuild(client.buildId)
	versionsMatch := func(game *Game) bool {
		if game.BuildId() == client.buildId {
			return true
		}
		return !releaseClient && !isReleaseBuild(game.BuildId())
	}

	server.mu.RLock()
	games := make([]*Game, 0, len(server.games))
	for g := range server.games {
		games = append(games, g)
	}
	server.mu.RUnlock()

	data := make([]interface{}, 2+len(games)*3)
	data[0] = "GAMES"
	data[1] = len(games)
	n := 2
	for _, game := range games {
		data[n+0] = game.Name()
		data[n+1] = game.BuildId()
		if client.protocolVersion == BUILD19 {
			data[n+2] = !game.UsesRelay() && game.State() == CONNECTABLE && game.BuildId() == client.buildId
		} else {
			if !game.UsesRelay() || !versionsMatch(game) {
				data[n+2] = "CLOSED"
			} else if game.State() == CONNECTABLE {
				data[n+2] = "SETUP"
			} else if game.State() == RUNNING {
				data[n+2] = "RUNNING"
			} else {
				data[n+2] = "CLOSED"
			}
		}
		n += 3
	}
	client.SendPacket(data...)
	return nil
}
