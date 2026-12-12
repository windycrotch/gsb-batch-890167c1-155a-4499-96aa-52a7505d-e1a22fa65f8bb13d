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

// shutdownTimeout bounds how long the relay waits for its games to wind down
// after a shutdown signal before forcing every remaining connection closed.
const shutdownTimeout = 5 * time.Second

type Server struct {
	// Guards games, acceptedConnections lifecycle and the shutdown flags.
	mu sync.RWMutex

	acceptedConnections chan net.Conn
	shutdownServer      chan struct{}
	serverHasShutdown   chan struct{}
	shutdownRequested   bool
	shutdownDone        bool

	games map[string]*Game
	wlms  relayinterface.Server

	// Tracks every accepted connection goroutine so shutdown can wait on them.
	sessionWg sync.WaitGroup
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

func (s *Server) CreateGame(name, password string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shutdownRequested {
		return false
	}
	if _, exists := s.games[name]; exists {
		log.Printf("Error: Ordered to create game '%v', but it already exists", name)
		return false
	}
	game := NewGame(name, password, s)
	log.Printf("Created game '%v'", name)
	s.games[name] = game
	return true
}

func (s *Server) RemoveGame(name string) bool {
	s.mu.Lock()
	g, ok := s.games[name]
	if ok {
		delete(s.games, name)
	}
	s.mu.Unlock()
	if !ok {
		log.Printf("Error: Did not find game '%v' to remove as told by metaserver", name)
		return false
	}
	log.Printf("Removing game '%v' as told by metaserver", name)
	g.Shutdown()
	return true
}

func (s *Server) GameConnected(name string) {
	s.wlms.GameConnected(name)
}

// Search for a game with the given name. If it exists but no host is connected, remove it.
func (s *Server) RemoveGameIfNoHostIsConnected(name string) {
	s.mu.Lock()
	g, ok := s.games[name]
	if !ok {
		s.mu.Unlock()
		return
	}
	if g.hasHost() {
		s.mu.Unlock()
		return
	}
	delete(s.games, name)
	s.mu.Unlock()

	log.Printf("Removing game '%v' since no host connected to it", name)
	s.wlms.GameClosed(name)
}

// RemoveGameObject unregisters a game that shut itself down.
func (s *Server) RemoveGameObject(game *Game) {
	s.mu.Lock()
	if current, ok := s.games[game.Name()]; ok && current == game {
		delete(s.games, game.Name())
	}
	s.mu.Unlock()
	s.wlms.GameClosed(game.Name())
}

// lookupGame returns the named game while briefly holding the registry lock.
func (s *Server) lookupGame(name string) *Game {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.games[name]
}

func RunServer() {
	ln, err := net.Listen("tcp", ":7397")
	if err != nil {
		log.Fatal(err)
	}

	C := make(chan net.Conn, 64)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			C <- conn
		}
	}()

	server := &Server{
		acceptedConnections: C,
		shutdownServer:      make(chan struct{}),
		serverHasShutdown:   make(chan struct{}),
		games:               make(map[string]*Game),
		wlms:                nil,
	}
	server.wlms = relayinterface.NewServerRPC(server)
	defer server.wlms.CloseConnection()

	go server.mainLoop()

	log.Println("The client ids are only unique within one game. Id=1 is host")

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		log.Printf("Signal received, initiating shutdown")
		server.InitiateShutdown()
	}()

	server.WaitTillShutdown()
	// Stop accepting new TCP connections once shutdown has completed.
	ln.Close()
}

func (s *Server) mainLoop() {
	for {
		select {
		case conn, ok := <-s.acceptedConnections:
			if !ok {
				s.finishShutdown()
				return
			}
			if s.IsShuttingDown() {
				conn.Close()
				continue
			}
			s.sessionWg.Add(1)
			go func(c net.Conn) {
				defer s.sessionWg.Done()
				s.dealWithNewConnection(New(c))
			}(conn)
		case <-s.shutdownServer:
			s.executeShutdown()
			return
		}
	}
}

// executeShutdown tears every game down within shutdownTimeout and rejects all
// further connections.
func (s *Server) executeShutdown() {
	log.Printf("Relay shutting down: closing all games")
	deadline := time.Now().Add(shutdownTimeout)

	s.mu.RLock()
	games := make([]*Game, 0, len(s.games))
	for _, g := range s.games {
		games = append(games, g)
	}
	s.mu.RUnlock()

	for _, g := range games {
		g.Shutdown()
	}

	done := make(chan struct{})
	go func() {
		s.sessionWg.Wait()
		close(done)
	}()
	if remaining := time.Until(deadline); remaining > 0 {
		select {
		case <-done:
		case <-time.After(remaining):
			log.Printf("Warning: relay shutdown deadline of %v reached", shutdownTimeout)
		}
	}

	s.mu.Lock()
	s.games = make(map[string]*Game)
	s.shutdownDone = true
	s.mu.Unlock()

	close(s.acceptedConnections)
	s.serverHasShutdown <- struct{}{}
}

func (s *Server) finishShutdown() {
	s.mu.Lock()
	if s.shutdownDone {
		s.mu.Unlock()
		return
	}
	s.shutdownRequested = true
	for _, g := range s.games {
		g.forceCloseAll()
	}
	s.games = make(map[string]*Game)
	s.shutdownDone = true
	s.mu.Unlock()
	s.serverHasShutdown <- struct{}{}
}

func (s *Server) dealWithNewConnection(client *Client) {
	if s.IsShuttingDown() {
		client.Disconnect("SERVER_SHUTDOWN")
		return
	}
	cmd, error := client.ReadUint8()
	if error != nil || cmd != kHello {
		client.Disconnect("PROTOCOL_VIOLATION")
		return
	}
	version, error := client.ReadUint8()
	if error != nil {
		client.Disconnect("PROTOCOL_VIOLATION")
		return
	}
	if version != kRelayProtocolVersion {
		client.Disconnect("WRONG_VERSION")
		return
	}

	name, error := client.ReadString()
	if error != nil {
		client.Disconnect("PROTOCOL_VIOLATION")
		return
	}
	password, error := client.ReadString()
	if error != nil {
		client.Disconnect("PROTOCOL_VIOLATION")
		return
	}
	// The game will handle the client. Re-check shutdown after the handshake:
	// a shutdown may have started while we were reading.
	if s.IsShuttingDown() {
		client.Disconnect("SERVER_SHUTDOWN")
		return
	}
	game := s.lookupGame(name)
	if game == nil {
		client.Disconnect("GAME_UNKNOWN")
		return
	}
	game.addClient(client, version, password)
}
