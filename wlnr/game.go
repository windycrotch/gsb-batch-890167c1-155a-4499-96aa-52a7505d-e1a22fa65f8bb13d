package main

import (
	"io"
	"log"
	"math"
	"sync"
	"time"
)

// ID inside the Client structure which denotes the host
const ID_HOST = 1

// The used protocol version is not known since the host has not yet connected
const VERSION_UNKNOWN = 0

type Game struct {
	// Guards host, clients and the bookkeeping fields touched by several
	// per-connection goroutines.
	mu sync.Mutex

	// The connection (net.Conn most likely) that let us talk to the game host
	host *Client

	// Game clients and observers. For the relay there is no difference
	// between them
	clients []*Client

	// The id the next client will get assigned
	nextClientId uint8

	// The protocol version used for communication. Set on connect of the host
	// and has to be the same for all clients.
	protocolVersion uint8

	// Name of the game. Used to make sure clients connect to the right
	// game. This is guaranteed to be unique by the metaserver.
	gameName string

	// The password which has to be presented by the host to make sure
	// he really is the host
	hostPassword string

	// A reference of the server since we have to tell him when we shut down
	server *Server

	// Whether we are currently shutting down
	currentlyShuttingDown bool
}

func NewGame(name, password string, server *Server) *Game {
	game := &Game{
		host:                  nil,
		nextClientId:          ID_HOST + 1,
		protocolVersion:       VERSION_UNKNOWN,
		gameName:              name,
		hostPassword:          password,
		server:                server,
		currentlyShuttingDown: false,
	}
	time.AfterFunc(30*time.Second, func() { server.RemoveGameIfNoHostIsConnected(name) })
	return game
}

func (game *Game) Name() string {
	return game.gameName
}

// hasHost reports whether a host is currently connected.
func (game *Game) hasHost() bool {
	game.mu.Lock()
	defer game.mu.Unlock()
	return game.host != nil
}

// Shutdown closes every client and unregisters the game. It is idempotent.
func (game *Game) Shutdown() {
	game.mu.Lock()
	if game.currentlyShuttingDown {
		game.mu.Unlock()
		return
	}
	game.currentlyShuttingDown = true
	host := game.host
	clients := append([]*Client(nil), game.clients...)
	game.host = nil
	game.clients = nil
	game.mu.Unlock()

	log.Printf("Shutting down game '%v'\n", game.gameName)
	for _, c := range clients {
		c.Disconnect("NORMAL")
	}
	if host != nil {
		host.Disconnect("NORMAL")
	}
	game.server.RemoveGameObject(game)
}

// forceCloseAll closes every connection without further protocol messages.
// Used by the bounded shutdown path.
func (game *Game) forceCloseAll() {
	game.mu.Lock()
	host := game.host
	clients := append([]*Client(nil), game.clients...)
	game.mu.Unlock()
	for _, c := range clients {
		c.Disconnect("NORMAL")
	}
	if host != nil {
		host.Disconnect("NORMAL")
	}
}

func (game *Game) addClient(client *Client, version uint8, password string) {
	game.mu.Lock()
	if game.currentlyShuttingDown {
		game.mu.Unlock()
		client.Disconnect("NORMAL")
		return
	}
	if game.host == nil {
		// First connection to this game / no host yet
		if password != game.hostPassword {
			game.mu.Unlock()
			client.Disconnect("NO_HOST")
			return
		}
		game.protocolVersion = version
		game.host = client
		host := client
		client.id = ID_HOST
		game.mu.Unlock()

		go game.handleHostMessages()
		// Send message to metaserver
		game.server.GameConnected(game.Name())
		log.Printf("Accepted new host (id=%v) with protocol version %v for game '%v'", ID_HOST, version, game.Name())
		game.sendWelcome(host)
		return
	}

	// A normal client
	if game.protocolVersion != version {
		game.mu.Unlock()
		client.Disconnect("WRONG_VERSION")
		return
	}
	if game.nextClientId >= 250 {
		// Avoid overflow of uint8 id
		log.Printf("Too many clients in game %v, disconnecting new client", game.Name())
		game.mu.Unlock()
		client.Disconnect("NORMAL")
		return
	}
	client.id = game.nextClientId
	game.nextClientId = game.nextClientId + 1
	game.clients = append(game.clients, client)
	host := game.host
	game.mu.Unlock()

	go game.handleClientMessages(client)
	cmd := NewCommand(kConnectClient)
	cmd.AppendUInt(client.id)
	host.SendCommand(cmd)
	log.Printf("Accepted new client (id=%v) with protocol version %v for game '%v'", client.id, version, game.Name())
	game.sendWelcome(client)
}

func (game *Game) sendWelcome(client *Client) {
	cmd := NewCommand(kWelcome)
	cmd.AppendUInt(game.protocolVersion)
	cmd.AppendString(game.gameName)
	client.SendCommand(cmd)
}

func (game *Game) getClient(id uint8) *Client {
	game.mu.Lock()
	defer game.mu.Unlock()
	for _, c := range game.clients {
		if c.id == id {
			return c
		}
	}
	return nil
}

func (game *Game) DisconnectClient(client *Client, reason string) {
	if client == nil {
		return
	}
	game.mu.Lock()
	if game.host == client {
		game.host = nil
		game.mu.Unlock()
		// When the host is sending trash or becomes disconnected there is
		// nothing we can do anyway: shut the whole game down.
		client.Disconnect(reason)
		game.Shutdown()
		return
	}
	idx := -1
	for i, c := range game.clients {
		if c == client {
			idx = i
			break
		}
	}
	if idx < 0 {
		game.mu.Unlock()
		return
	}
	game.clients = append(game.clients[:idx], game.clients[idx+1:]...)
	host := game.host
	game.mu.Unlock()

	if host != nil {
		cmd := NewCommand(kDisconnectClient)
		cmd.AppendUInt(client.id)
		host.SendCommand(cmd)
	}
	client.Disconnect(reason)
}

func (game *Game) handlePong(client *Client) {
	seq, err := client.ReadUint8()
	if err != nil {
		game.DisconnectClient(client, "PROTOCOL_VIOLATION")
		return
	}
	client.HandlePong(seq)
}

func (game *Game) addClientRTT(cmd *Command, client *Client) {
	rtt_ms := client.RttLastPing() / time.Millisecond
	time_s := time.Since(client.TimeLastPong()).Seconds()
	cmd.AppendUInt(client.id)
	cmd.AppendUInt(uint8(math.Min(float64(rtt_ms), 255)))
	cmd.AppendUInt(uint8(math.Min(time_s, 255)))
}

func (game *Game) sendRTTs(receiver *Client) {
	cmd := NewCommand(kRoundTripTimeResponse)
	game.mu.Lock()
	clientCount := 0
	if game.host != nil {
		clientCount++
	}
	clientCount += len(game.clients)
	host := game.host
	clients := append([]*Client(nil), game.clients...)
	game.mu.Unlock()

	cmd.AppendUInt(uint8(clientCount))
	if host != nil {
		game.addClientRTT(cmd, host)
	}
	for _, c := range clients {
		game.addClientRTT(cmd, c)
	}
	receiver.SendCommand(cmd)
}

func (game *Game) handleClientMessages(client *Client) {
	for {
		// Read for ever until an error occurres or we receive a disconnect
		command, err := client.ReadUint8()
		if err == io.EOF {
			game.DisconnectClient(client, "NORMAL")
			return
		} else if err != nil {
			game.DisconnectClient(client, "PROTOCOL_VIOLATION")
			return
		}
		switch command {
		case kToHost:
			packet, err := client.ReadPacket()
			if err != nil {
				game.DisconnectClient(client, "PROTOCOL_VIOLATION")
				return
			}
			cmd := NewCommand(kFromClient)
			cmd.AppendUInt(client.id)
			cmd.AppendBytes(packet)
			game.mu.Lock()
			host := game.host
			game.mu.Unlock()
			if host != nil {
				host.SendCommand(cmd)
			}
		case kDisconnect:
			// Read but ignore the reason
			client.ReadString()
			game.DisconnectClient(client, "NORMAL")
			return
		case kPong:
			game.handlePong(client)
		case kRoundTripTimeRequest:
			game.sendRTTs(client)
		}

	}
}

func (game *Game) handleHostMessages() {
	for {
		game.mu.Lock()
		host := game.host
		game.mu.Unlock()
		if host == nil {
			// host is nil: Disconnect induced by some other code
			return
		}

		command, err := host.ReadUint8()
		if err != nil {
			if err == io.EOF {
				game.DisconnectClient(host, "NORMAL")
			} else {
				game.DisconnectClient(host, "PROTOCOL_VIOLATION")
			}
			return
		}
		switch command {
		case kToClients:
			var destinations []*Client
			for {
				id, err := host.ReadUint8()
				if err != nil {
					game.DisconnectClient(host, "PROTOCOL_VIOLATION")
					return
				}
				if id == 0 {
					break
				}
				client := game.getClient(id)
				if client != nil {
					// Should always be the case but might not be due to
					// network delays (host did not receive our message yet)
					destinations = append(destinations, client)
				}
			}
			packet, err := host.ReadPacket()
			if err != nil {
				game.DisconnectClient(host, "PROTOCOL_VIOLATION")
				return
			}
			cmd := NewCommand(kFromHost)
			cmd.AppendBytes(packet)
			for _, client := range destinations {
				client.SendCommand(cmd)
			}
		case kDisconnect:
			// Read but ignore
			host.ReadString()
			game.DisconnectClient(host, "NORMAL")
			return
		case kPong:
			game.handlePong(host)
		case kRoundTripTimeRequest:
			game.sendRTTs(host)
		}
	}
}
