package main

import (
	"log"
	"time"
)

type GameState int

const (
	INITIAL_SETUP GameState = iota
	NOT_CONNECTABLE
	CONNECTABLE
	RUNNING
)

func (g GameState) String() string {
	switch g {
	case INITIAL_SETUP:
		return "INITIAL_SETUP"
	case NOT_CONNECTABLE:
		return "NOT_CONNECTABLE"
	case CONNECTABLE:
		return "CONNECTABLE"
	case RUNNING:
		return "RUNNING"
	default:
		log.Fatalf("Unknown game state: %d", g)
		return "UNKNOWN"
	}
}

type Game struct {
	// The host is also contained in players.
	host    string
	players map[string]struct{}
	name    string
	buildId string
	state   GameState

	// maxPlayers caps the member count (including the host). Zero means
	// unlimited. Enforced when another client tries to join.
	maxPlayers int

	usesRelay bool // True if all network traffic passes through our relay server.

	timeLastActivity time.Time
}

type GamePinger struct {
	C chan bool
}

func (game *Game) doPing(server *Server, host string, pingTimeout time.Duration) bool {
	pinger := server.NewGamePinger(host, pingTimeout)
	success, ok := <-pinger.C
	result := success && ok

	if result {
		switch game.state {
		case INITIAL_SETUP, NOT_CONNECTABLE:
			game.SetState(server, CONNECTABLE)
		case CONNECTABLE, RUNNING:
			// Do nothing
		default:
			log.Fatalf("Unhandled game.state: %v", game.state)
		}
	} else {
		switch game.state {
		case INITIAL_SETUP:
			game.SetState(server, NOT_CONNECTABLE)
		case NOT_CONNECTABLE:
			// Do nothing.
		case CONNECTABLE:
			game.SetState(server, NOT_CONNECTABLE)
		case RUNNING:
			// Do nothing
		default:
			log.Fatalf("Unhandled game.state: %v", game.state)
		}
		if !game.usesRelay {
			hostClient := server.HasClient(game.Host())
			if hostClient == nil || hostClient.Game() != game {
				// Can happen if a client has lost connection to the metaserver.
				// In that case, kick all players and remove the game.
				log.Printf("Removing unconnectable game '%v' of disconnected legacy player %v", game.Name(), game.Host())
				server.RemoveGame(game)
				return result
			}
		}
	}
	return result
}

func (game *Game) pingCycle(server *Server) {
	if game.usesRelay {
		log.Fatalf("Error: Started pingCycle for game %v on relay", game.Name())
	}

	pingTimeout := server.GameInitialPingTimeout()
	first_ping := true
	for {
		// This game is not even in our list anymore. Give up. If the game has no
		// host anymore or it has disconnected, remove the game.
		if server.HasGame(game.Name()) != game || game.NrPlayers() == 0 {
			return
		}
		host := server.HasClient(game.Host())
		if host == nil {
			return
		}

		connected := game.doPing(server, host.remoteIp(), pingTimeout)
		if first_ping {
			// On first ping, inform the client about the result
			if connected {
				host.SendPacket("GAME_OPEN")
			} else {
				host.SendPacket("ERROR", "GAME_OPEN", "GAME_TIMEOUT")
			}
			first_ping = false
		}
		if connected {
			server.mu.Lock()
			game.timeLastActivity = time.Now()
			server.mu.Unlock()
		}

		pingTimeout = server.GamePingTimeout()
		time.Sleep(server.GamePingTimeout())
	}
}

func NewGame(host string, buildId string, server *Server, gameName string, shouldUseRelay bool, maxPlayers int) *Game {
	game := &Game{
		players:          make(map[string]struct{}),
		host:             host,
		buildId:          buildId,
		name:             gameName,
		state:            INITIAL_SETUP,
		maxPlayers:       maxPlayers,
		usesRelay:        shouldUseRelay,
		timeLastActivity: time.Now(),
	}
	server.AddGame(game)

	if !shouldUseRelay {
		go game.pingCycle(server)
	}
	return game
}

func (g Game) Name() string {
	return g.name
}

func (g Game) BuildId() string {
	return g.buildId
}

func (g Game) State() GameState {
	return g.state
}

func (g *Game) SetState(server *Server, state GameState) {
	server.mu.Lock()
	changed := state != g.state
	if changed {
		g.state = state
	}
	server.mu.Unlock()
	if changed {
		server.BroadcastToConnectedClients("GAMES_UPDATE")
		log.Printf("Game '%v' is now in state %v", g.Name(), state.String())
	}
}

func (g Game) Host() string {
	return g.host
}

// AddPlayer registers a member. Callers must hold the server registry lock.
func (g *Game) AddPlayer(userName string) {
	g.timeLastActivity = time.Now()
	g.players[userName] = struct{}{}
}

// detachMemberLocked removes a member from the room's member set only. It is
// a pure map operation and never touches the registry, so it is safe to call
// while the registry lock is held. When the departing member is the host the
// caller must tear down the whole room (and detach every other member) via
// Server.removeGameLocked / RemoveGame.
func (g *Game) detachMemberLocked(userName string) {
	g.timeLastActivity = time.Now()
	if _, ok := g.players[userName]; ok {
		log.Printf("Client %v leaves game '%v'", userName, g.name)
		delete(g.players, userName)
	}
}

func (g Game) NrPlayers() int {
	return len(g.players)
}

func (g Game) UsesRelay() bool {
	return g.usesRelay
}

func (g Game) TimeLastActivity() time.Time {
	return g.timeLastActivity
}
