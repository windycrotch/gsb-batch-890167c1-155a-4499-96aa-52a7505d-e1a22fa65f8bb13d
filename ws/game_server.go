// Package ws ...
package ws

import (
	"encoding/json"
	"errors"
	"log"
	"os"
	"sync"
	"time"

	game "github.com/goplease-game/game-server"
	"github.com/goplease-game/game-server/api"
	"github.com/goplease-game/game-server/ds"
	"github.com/goplease-game/game-server/match"
	"github.com/goplease-game/game-server/report"
)

// GameServer wires the WebSocket communication layer with the core game domain.
type GameServer struct {
	hub           *Hub
	matchmaker    *match.Matchmaker
	log           *ActionLogger
	reporter      *report.Reporter
	sessions      sync.Map // ds.ID → *game.Session
	playerSession sync.Map // ds.ID → *game.Session
	// seats maps a rejoin token to the player it lets back into a match.
	seats sync.Map // string → seat

	// ReconnectGrace overrides the session's default 60s reconnect window
	// when positive. Zero keeps the product default (or the
	// GAME_RECONNECT_GRACE environment variable).
	ReconnectGrace time.Duration
	// FriendRoomTTL overrides the matchmaker's 10-minute invite-code
	// lifetime when positive. Zero keeps the product default (or the
	// GAME_FRIEND_ROOM_TTL environment variable).
	FriendRoomTTL time.Duration

	// OnRejoinHandled, when set, is invoked with the server-side time spent
	// processing one rejoin_match request (state transition included). It
	// feeds the local P95/P99 budget verification; production leaves it nil.
	OnRejoinHandled func(d time.Duration)
}

// Option configures a GameServer.
type Option func(*GameServer)

// WithReconnectGrace sets the reconnect window for sessions the server starts.
// It is used by tests and local verification tooling.
func WithReconnectGrace(d time.Duration) Option {
	return func(gs *GameServer) { gs.ReconnectGrace = d }
}

// WithFriendRoomTTL sets the lifetime of friend-room invite codes.
func WithFriendRoomTTL(d time.Duration) Option {
	return func(gs *GameServer) { gs.FriendRoomTTL = d }
}

// WithRejoinMetrics installs a callback receiving the processing duration of
// every rejoin_match request handled by the server event loop.
func WithRejoinMetrics(fn func(time.Duration)) Option {
	return func(gs *GameServer) { gs.OnRejoinHandled = fn }
}

// NewGameServer instantiates and returns a fully initialized GameServer.
// Finished matches are sent to reporter.
func NewGameServer(hub *Hub, reporter *report.Reporter, opts ...Option) *GameServer {
	gs := &GameServer{
		hub:      hub,
		log:      NewActionLogger(true),
		reporter: reporter,
	}
	// Environment knobs let the real entry point (cmd/server or a压测 driver)
	// shorten the windows for verification without changing product defaults.
	gs.ReconnectGrace = envDuration("GAME_RECONNECT_GRACE", 0)
	gs.FriendRoomTTL = envDuration("GAME_FRIEND_ROOM_TTL", 0)
	for _, opt := range opts {
		opt(gs)
	}

	gs.matchmaker = match.New(gs.notifyMatchFound, gs.profileOf)
	if gs.FriendRoomTTL > 0 {
		gs.matchmaker.SetFriendRoomTTL(gs.FriendRoomTTL)
	}
	return gs
}

// envDuration returns d when it is positive, otherwise parses the named
// environment variable as a Go duration; unset or unparsable values yield 0.
func envDuration(name string, d time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	if v := os.Getenv(name); v != "" {
		if parsed, err := time.ParseDuration(v); err == nil && parsed > 0 {
			return parsed
		}
		log.Printf("[ws] ignoring invalid %s=%q", name, v)
	}
	return 0
}

// reconnectGrace returns the configured window, or zero so the Session keeps
// its DefaultReconnectGrace.
func (gs *GameServer) reconnectGrace() time.Duration {
	if gs.ReconnectGrace > 0 {
		return gs.ReconnectGrace
	}
	return 0
}

// Run boots up the central server message polling thread.
func (gs *GameServer) Run() {
	for event := range gs.hub.Events {
		switch event.Kind {
		case EventConnected:
			gs.onConnect(event.Client)
		case EventDisconnected:
			gs.onDisconnect(event.Client)
		case EventMessage:
			gs.onMessage(event.Client, event.Msg)
		}
	}
}

// profileOf returns the signed-in user behind a connected player.
func (gs *GameServer) profileOf(playerID ds.ID) (match.Profile, bool) {
	c := gs.hub.ClientByPlayerID(playerID)
	if c == nil || c.Identity == nil {
		return match.Profile{}, false
	}

	return match.Profile{
		UserID:   c.Identity.UserID,
		Username: c.Identity.Username,
		Party:    c.Identity.Party,
	}, true
}

// onConnect sends the connected message to a newly joined client.
func (gs *GameServer) onConnect(c *Client) {
	resp := ConnectedResponse{PlayerID: c.PlayerID}
	if c.Identity != nil {
		resp.UserID = c.Identity.UserID
		resp.Username = c.Identity.Username
	}
	if c.AuthError != nil {
		resp.AuthError = c.AuthError.Error()
	}

	c.Send(api.OutMessage{
		Action: api.ConnectedAction,
		Data:   resp,
	})
}

// onDisconnect removes the client from matchmaking and, when it was in a
// match, tells the session, which waits for the player to rejoin.
//
// Ownership is fenced twice: first the hub's current player→connection map
// may already point at a newer connection, and second the Session compares
// the connection's seat generation with the seat's current generation. A
// late disconnect from a superseded connection can therefore never reopen
// the reconnect window or convict the match the new connection owns.
func (gs *GameServer) onDisconnect(c *Client) {
	// Fast ownership fence: the seat is held by another live connection now.
	if current := gs.hub.ClientByPlayerID(c.PlayerID); current != nil && current != c {
		return
	}

	gs.matchmaker.Cancel(c.PlayerID)

	session := gs.sessionByPlayerID(c.PlayerID)
	if session == nil {
		return
	}

	if epoch := c.seatEpoch.Load(); epoch != 0 {
		session.HandleDisconnectEpoch(c.PlayerID, epoch, c.Quit)
		return
	}
	session.HandleDisconnect(c.PlayerID, c.Quit)
}

// cancelFriendRoom cancels the owner's waiting room. An optional
// {"join_code":"XXXXXX"} payload cancels exactly that code; without a code
// every room owned by the connection's player ID is cancelled.
func (gs *GameServer) cancelFriendRoom(c *Client, data json.RawMessage) {
	code := ""
	if len(data) > 0 && string(data) != "null" {
		var req JoinFriendGameRequest
		if err := json.Unmarshal(data, &req); err == nil {
			code = req.JoinCode
		}
	}

	cancelled := false
	if code != "" {
		cancelled = gs.matchmaker.CancelFriendRoomByCode(code)
	} else {
		gs.matchmaker.CancelFriendRoom(c.PlayerID)
		cancelled = true
	}

	c.Send(api.OutMessage{
		Action: api.FriendRoomCancelledAction,
		Data:   FriendRoomCancelledResponse{JoinCode: code, Cancelled: cancelled},
	})
}

// onMessage dispatches an inbound client message to the appropriate handler.
func (gs *GameServer) onMessage(c *Client, msg api.InMessage) {
	gs.log.Received(c.PlayerID.String()[:8], string(msg.Action))

	switch msg.Action {
	case api.NewGameAction:
		gs.prepareNewGame(c)

	case api.CancelMatchAction:
		gs.matchmaker.Cancel(c.PlayerID)
		c.Send(api.OutMessage{Action: api.MatchCancelledAction})

	case api.CreateFriendGameAction:
		gs.createFriendGame(c)

	case api.JoinFriendGameAction:
		gs.joinFriendGame(c, msg.Data)

	case api.CancelFriendRoomAction:
		gs.cancelFriendRoom(c, msg.Data)

	case api.RejoinMatchAction:
		gs.rejoinMatch(c, msg.Data)

	default:
		session := gs.sessionByPlayerID(c.PlayerID)
		if session == nil {
			c.Send(errMsg("session not found"))
			return
		}
		session.Handle(c.PlayerID, msg.Action, msg.Data)
	}
}

// prepareNewGame enqueues the client in matchmaking.
func (gs *GameServer) prepareNewGame(c *Client) {
	gs.matchmaker.Enqueue(c.PlayerID, false, gs.notifyMatchFound)
	c.Send(api.OutMessage{Action: api.SearchingOppAction})
}

// notifyMatchFound is the matchmaker callback — creates a Session and wires both players.
func (gs *GameServer) notifyMatchFound(arena *game.Arena, playerIndex int) {
	p := arena.Players[playerIndex]
	client := gs.hub.ClientByPlayerID(p.ID)
	if client == nil {
		return
	}
	gs.startSession(arena, client)
}

// startSession creates a Session for the arena and wires the WebSocket client
// to it. The two match-found callbacks (one per player, possibly on separate
// goroutines for a friend room) may race for the same arena. The arena slot
// is claimed first: NewSessionFromSnapshot fills defaults on the shared
// Arena, so the Session (and all per-match registrations) are built exactly
// once by the winning callback.
func (gs *GameServer) startSession(arena *game.Arena, c *Client) {
	// The typed-nil placeholder marks the arena as claimed until the real
	// session is stored a few lines below.
	if _, loaded := gs.sessions.LoadOrStore(arena.ID, (*game.Session)(nil)); loaded {
		// The other player's callback already owns session construction.
		c.ArenaID = arena.ID
		return
	}

	p1 := arena.Players[0]
	p2 := arena.Players[1]

	session := game.NewSessionFromSnapshot(arena)
	if grace := gs.reconnectGrace(); grace > 0 {
		session.ReconnectGrace = grace
	}
	session.OnGameOver = func(res game.Result) {
		// The Session guarantees this callback runs at most once, so the
		// report and every per-match registry entry are released once.
		gs.reporter.Report(report.NewMatchReport(arena, res))

		gs.sessions.Delete(arena.ID)
		gs.playerSession.Delete(p1.ID)
		gs.playerSession.Delete(p2.ID)
		gs.seats.Delete(session.RejoinToken(0))
		gs.seats.Delete(session.RejoinToken(1))
		gs.matchmaker.CloseArena(arena.ID)

		// Close the event channels so the two pump goroutines drain the last
		// messages and exit; otherwise every finished match leaks two
		// goroutines and their buffers. This callback runs with the Session
		// mutex held, so Close (which takes that mutex) runs asynchronously.
		go session.Close()
	}

	gs.sessions.Store(arena.ID, session)
	gs.playerSession.Store(p1.ID, session)
	gs.playerSession.Store(p2.ID, session)
	gs.seats.Store(session.RejoinToken(0), seat{session: session, playerID: p1.ID})
	gs.seats.Store(session.RejoinToken(1), seat{session: session, playerID: p2.ID})

	// The connections present at match birth own generation 1 of each seat
	// (the Session initializes its seat generations to 1 as well). Tag the
	// live sockets so their eventual disconnect can be generation-fenced.
	for _, p := range arena.Players {
		if pc := gs.hub.ClientByPlayerID(p.ID); pc != nil {
			pc.seatEpoch.Store(1)
		}
	}

	go gs.pumpEvents(session.P1Events, p1.ID)
	go gs.pumpEvents(session.P2Events, p2.ID)

	session.Start()

	c.ArenaID = arena.ID
}

// SessionCount returns the number of live sessions currently registered.
func (gs *GameServer) SessionCount() int {
	n := 0
	gs.sessions.Range(func(_, _ any) bool { n++; return true })
	return n
}

// SeatCount returns the number of live rejoin-token seats.
func (gs *GameServer) SeatCount() int {
	n := 0
	gs.seats.Range(func(_, _ any) bool { n++; return true })
	return n
}

// PlayerSessionCount returns the number of player→session bindings.
func (gs *GameServer) PlayerSessionCount() int {
	n := 0
	gs.playerSession.Range(func(_, _ any) bool { n++; return true })
	return n
}

// FriendRoomCount returns the number of live, joinable friend-room codes.
func (gs *GameServer) FriendRoomCount() int {
	return gs.matchmaker.FriendRoomCount()
}

// ClientCount returns the number of live WebSocket connections in the hub.
func (gs *GameServer) ClientCount() int {
	return gs.hub.ClientCount()
}

// ArenaCount returns the number of arenas held by the matchmaker.
func (gs *GameServer) ArenaCount() int {
	return gs.matchmaker.ArenaCount()
}

// pumpEvents forwards Session events to the corresponding WebSocket client.
func (gs *GameServer) pumpEvents(events <-chan api.OutMessage, playerID ds.ID) {
	for msg := range events {
		c := gs.hub.ClientByPlayerID(playerID)
		if c != nil {
			c.Send(msg)
		}
	}
}

// sessionByPlayerID returns the active Session for the given player.
func (gs *GameServer) sessionByPlayerID(playerID ds.ID) *game.Session {
	v, ok := gs.playerSession.Load(playerID)
	if !ok {
		return nil
	}

	return v.(*game.Session)
}

// createFriendGame creates a friend room and returns the join code to the client.
func (gs *GameServer) createFriendGame(c *Client) {
	code := gs.matchmaker.CreateFriendRoom(c.PlayerID, gs.notifyMatchFound)
	c.Send(api.OutMessage{
		Action: api.FriendRoomCreatedAction,
		Data:   FriendRoomCreatedResponse{JoinCode: code},
	})
}

// joinFriendGame finds the room by code and starts the game for both players.
func (gs *GameServer) joinFriendGame(c *Client, data json.RawMessage) {
	var req JoinFriendGameRequest
	err := json.Unmarshal(data, &req)
	if err != nil {
		c.Send(errMsg("invalid request"))
		return
	}

	err = gs.matchmaker.JoinFriendRoom(req.JoinCode, c.PlayerID, gs.notifyMatchFound)
	switch {
	case errors.Is(err, match.ErrFriendRoomNotFound):
		c.Send(api.OutMessage{Action: api.FriendRoomNotFound})
	case errors.Is(err, match.ErrFriendRoomExpired):
		c.Send(api.OutMessage{Action: api.FriendRoomExpiredAction})
	case err != nil:
		c.Send(errMsg(err.Error()))
	}
}

// seat is a player's place in a match, for rejoining it.
type seat struct {
	session  *game.Session
	playerID ds.ID
}

// rejoinMatch puts the client back into the match its rejoin token is for,
// as the same player, or ends that match with the player losing when they
// abandon it. An unknown token (the match is over) gets rejoin_failed.
//
// Ownership moves as one converged step: the hub rebinds the connection to
// the seat (closing any previous socket still mapped to it), the Session
// takes a new seat generation and cancels the reconnect timeout, and the new
// connection is tagged with that generation. A late disconnect from any
// earlier connection carries an older generation and is fenced.
func (gs *GameServer) rejoinMatch(c *Client, data json.RawMessage) {
	start := time.Now()
	defer func() {
		if gs.OnRejoinHandled != nil {
			gs.OnRejoinHandled(time.Since(start))
		}
	}()

	var req game.RejoinMatchPayload
	err := json.Unmarshal(data, &req)
	if err != nil || req.Token == "" {
		c.Send(errMsg("invalid request"))
		return
	}

	v, ok := gs.seats.Load(req.Token)
	if !ok {
		// Never issued, or its match already converged and released the seat.
		c.Send(api.OutMessage{Action: api.RejoinFailedAction})
		return
	}
	st := v.(seat)

	// The fresh connection initially carries its own generated player ID;
	// cancel any queue entry under that ID before rebinding it to the seat.
	gs.matchmaker.Cancel(c.PlayerID)
	gs.hub.Rebind(c, st.playerID)
	c.ArenaID = st.session.Arena.ID

	if req.Abandon {
		// Rebind first so the terminal you_lose is delivered to this
		// connection via the event pump; Abandon is idempotent and its single
		// result is reported through the Session's end-once transition.
		c.seatEpoch.Store(0)
		st.session.Abandon(st.playerID)
		return
	}

	// The Session atomically checks the match is live, bumps the seat
	// generation, stops the grace timer and enqueues the current state.
	epoch, err := st.session.RejoinEpoch(st.playerID)
	if err != nil {
		// The timeout/abandon/normal end won the terminal race: the token is
		// no longer usable and the client is told so explicitly.
		c.Send(api.OutMessage{Action: api.RejoinFailedAction})
		return
	}
	c.seatEpoch.Store(epoch)
}

// errMsg builds a standard error OutMessage.
func errMsg(msg string) api.OutMessage {
	return api.OutMessage{Action: api.ErrorAction, Data: map[string]string{"message": msg}}
}

// ConnectedResponse is sent to a client after successfully joining the server.
type ConnectedResponse struct {
	PlayerID ds.ID `json:"player_id"`

	// UserID and Username are set when the client presented a valid game
	// ticket; otherwise the client plays as a guest.
	UserID   ds.ID  `json:"user_id,omitzero"`
	Username string `json:"username,omitempty"`

	// AuthError explains why a presented ticket was rejected.
	AuthError string `json:"auth_error,omitempty"`
}

// ErrorResponse holds a standardized error payload.
type ErrorResponse struct {
	Message string `json:"message"`
}

// FriendRoomCreatedResponse is sent after successfully creating a friend room.
type FriendRoomCreatedResponse struct {
	JoinCode string `json:"join_code"`
}

// FriendRoomCancelledResponse confirms a friend-room cancellation.
// Cancelled is false when a code was named but no live room carried it
// (already cancelled, expired or consumed).
type FriendRoomCancelledResponse struct {
	JoinCode  string `json:"join_code,omitempty"`
	Cancelled bool   `json:"cancelled"`
}

// JoinFriendGameRequest is sent by the client to join a friend room.
type JoinFriendGameRequest struct {
	JoinCode string `json:"join_code"`
}
