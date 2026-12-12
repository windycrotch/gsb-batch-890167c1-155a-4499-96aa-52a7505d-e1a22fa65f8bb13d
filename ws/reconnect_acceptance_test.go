package ws_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goplease-game/game-server/api"
	"github.com/goplease-game/game-server/report"
	"github.com/goplease-game/game-server/ws"
)

// startServerWithOptions boots the real Hub + GameServer over an httptest
// WebSocket endpoint, like startServer but returns the server handle so
// lifecycle registries can be asserted and windows can be shortened.
func startServerWithOptions(t *testing.T, opts ...ws.Option) (*ws.GameServer, string) {
	t.Helper()

	hub := ws.NewHub(nil)
	gs := ws.NewGameServer(hub, report.NewReporter("", ""), opts...)
	go hub.Run()
	go gs.Run()

	srv := httptest.NewServer(http.HandlerFunc(hub.ServeWS))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/play/"
	return gs, url
}

// waitForRegistry polls cond until it returns true or the deadline passes.
func waitForRegistry(t *testing.T, what string, cond func() bool, within time.Duration) {
	t.Helper()

	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("registry condition not reached within %s: %s", within, what)
}

// observeActions drains a player's message channel for the test's lifetime
// and counts terminal verdict actions. It returns the counter and a stop
// channel; the goroutine exits when the player's reader closes the channel.
func observeVerdicts(p *wsPlayer) *atomic.Int32 {
	var verdicts atomic.Int32
	go func() {
		for m := range p.msgs {
			if m.Action == api.OppDisconnectedAction || m.Action == api.YouWinAction || m.Action == api.YouLoseAction {
				verdicts.Add(1)
			}
		}
	}()
	return &verdicts
}

// TestWSRepeatedReconnectOldEventsNeverConvict drives the exact reported
// failure through the real WebSocket entry: one player reconnects six times
// with the same token, alternating between replacing a still-open connection
// (the server closes the old socket and its late disconnect follows) and an
// abrupt TCP drop followed by an immediate reconnect. The grace window is
// shortened so any stale event that re-armed the window would convict within
// the test. The opponent must never receive a disconnect verdict and the
// seat must stay owned by the newest connection.
func TestWSRepeatedReconnectOldEventsNeverConvict(t *testing.T) {
	gs, url := startServerWithOptions(t, ws.WithReconnectGrace(120*time.Millisecond))
	alice, bob, token := startMatch(t, url)

	bobVerdicts := observeVerdicts(bob)

	current := alice
	const cycles = 6
	for cycle := 0; cycle < cycles; cycle++ {
		if cycle%2 == 0 {
			// Simulate a broken link: drop the current socket without a
			// close frame. The server notices later; the reconnect races the
			// old connection's disconnect event.
			_ = current.conn.Close()
			time.Sleep(15 * time.Millisecond)
		}
		// Odd cycles leave the old socket open: Rebind takes the seat and
		// closes it server-side, producing the late stale disconnect.

		next := dialPlayer(t, url)
		next.send(api.RejoinMatchAction, map[string]any{"token": token})
		g := parseNewGame(t, next.waitAction(api.NewGameAction))
		if g.RejoinToken != token {
			t.Fatalf("cycle %d: token drifted to %q", cycle, g.RejoinToken)
		}

		// Give the old connection's unregister/disconnect event time to land
		// on the single server event loop after the takeover.
		time.Sleep(50 * time.Millisecond)
		current = next
	}

	// Far beyond the shortened grace: a stale disconnect that had re-armed
	// the window would now have produced opp_disconnected.
	time.Sleep(600 * time.Millisecond)

	if got := bobVerdicts.Load(); got != 0 {
		t.Fatalf("opponent received %d terminal verdict(s) after repeated reconnects, want 0", got)
	}
	if gs.SessionCount() != 1 || gs.SeatCount() != 2 || gs.PlayerSessionCount() != 2 {
		t.Fatalf("registries drifted: sessions=%d seats=%d playerSessions=%d, want 1/2/2",
			gs.SessionCount(), gs.SeatCount(), gs.PlayerSessionCount())
	}

	// The newest connection owns the seat and the game is still waiting for
	// Alice (player 0) to place her first unit.
	current.send(api.ReadyToPlay, nil)
	current.waitFor("placement turn after repeated reconnects", func(m wsMsg) bool {
		return m.Action == api.PlaceUnitAction || m.Action == api.WaitingForOpponent
	})
}

// TestWSTimeoutVerdictOnceAndRelease drives the 60s-window timeout path with
// a shortened window: the opponent gets exactly one opp_disconnected, the
// stale token is refused afterwards, and every per-match registry entry is
// released within the 5s budget.
func TestWSTimeoutVerdictOnceAndRelease(t *testing.T) {
	gs, url := startServerWithOptions(t, ws.WithReconnectGrace(120*time.Millisecond))
	alice, bob, token := startMatch(t, url)

	// Raw close (no WebSocket close frame) = connection broke.
	_ = alice.conn.Close()
	bob.waitLog(" lost connection. Waiting 0s for them to come back")

	bob.waitAction(api.OppDisconnectedAction)

	// Wait long enough for any duplicate timer or late event to fire.
	time.Sleep(500 * time.Millisecond)
	var extra int
	for {
		select {
		case m := <-bob.msgs:
			if m.Action == api.OppDisconnectedAction {
				extra++
			}
		default:
			if extra != 0 {
				t.Fatalf("opponent got %d additional opp_disconnected after the first", extra)
			}
			goto settled
		}
	}
settled:

	// The token must be unusable once the match converged.
	late := dialPlayer(t, url)
	late.send(api.RejoinMatchAction, map[string]any{"token": token})
	late.waitAction(api.RejoinFailedAction)

	waitForRegistry(t, "match registries released", func() bool {
		return gs.SessionCount() == 0 && gs.SeatCount() == 0 && gs.PlayerSessionCount() == 0 && gs.ArenaCount() == 0
	}, 5*time.Second)
}

// TestWSAbandonReleasesSeats verifies the give-up path through the real
// entry: one surrender result each side, token refused, registries released.
func TestWSAbandonReleasesSeats(t *testing.T) {
	gs, url := startServerWithOptions(t)
	_, bob, token := startMatch(t, url)

	again := dialPlayer(t, url)
	again.send(api.RejoinMatchAction, map[string]any{"token": token, "abandon": true})
	again.waitAction(api.YouLoseAction)
	bob.waitAction(api.OppSurrenderedAction)

	late := dialPlayer(t, url)
	late.send(api.RejoinMatchAction, map[string]any{"token": token})
	late.waitAction(api.RejoinFailedAction)

	waitForRegistry(t, "abandoned match registries released", func() bool {
		return gs.SessionCount() == 0 && gs.SeatCount() == 0 && gs.PlayerSessionCount() == 0 && gs.ArenaCount() == 0
	}, 5*time.Second)
}

// TestWSFriendRoomCancelByCodeThenJoinFails drives the friend-room entry:
// the owner creates a 6-digit code, cancels it with the code payload, and
// a later join receives friend_room_not_found and starts no game.
func TestWSFriendRoomCancelByCodeThenJoinFails(t *testing.T) {
	gs, url := startServerWithOptions(t)

	owner := dialPlayer(t, url)
	owner.send(api.CreateFriendGameAction, nil)
	created := owner.waitAction(api.FriendRoomCreatedAction)
	var room ws.FriendRoomCreatedResponse
	if err := json.Unmarshal(created.Data, &room); err != nil || room.JoinCode == "" {
		t.Fatalf("friend_room_created payload %s: %v", created.Data, err)
	}
	if len(room.JoinCode) != 6 {
		t.Fatalf("join code %q has length %d, want 6", room.JoinCode, len(room.JoinCode))
	}

	owner.send(api.CancelFriendRoomAction, map[string]any{"join_code": room.JoinCode})
	cancelled := owner.waitAction(api.FriendRoomCancelledAction)
	var cancelResp ws.FriendRoomCancelledResponse
	if err := json.Unmarshal(cancelled.Data, &cancelResp); err != nil || !cancelResp.Cancelled {
		t.Fatalf("cancel response %s: %v", cancelled.Data, err)
	}

	joiner := dialPlayer(t, url)
	joiner.send(api.JoinFriendGameAction, map[string]any{"join_code": room.JoinCode})
	m := joiner.waitFor("cancelled code join failure", func(m wsMsg) bool {
		return m.Action == api.FriendRoomNotFound || m.Action == api.FriendRoomExpiredAction || m.Action == api.ErrorAction
	})
	if m.Action == api.NewGameAction {
		t.Fatal("a cancelled code started a game")
	}

	// A second join from another connection fails the same way.
	joiner2 := dialPlayer(t, url)
	joiner2.send(api.JoinFriendGameAction, map[string]any{"join_code": room.JoinCode})
	joiner2.waitAction(api.FriendRoomNotFound)

	if gs.FriendRoomCount() != 0 || gs.SessionCount() != 0 || gs.ArenaCount() != 0 {
		t.Fatalf("cancelled room left state: rooms=%d sessions=%d arenas=%d",
			gs.FriendRoomCount(), gs.SessionCount(), gs.ArenaCount())
	}
}

// TestWSFriendRoomCancelByOwnerIdentity cancels via the legacy payloadless
// cancel_friend_room (the owner connection's player id), then join fails.
func TestWSFriendRoomCancelByOwnerIdentity(t *testing.T) {
	gs, url := startServerWithOptions(t)

	owner := dialPlayer(t, url)
	owner.send(api.CreateFriendGameAction, nil)
	created := owner.waitAction(api.FriendRoomCreatedAction)
	var room ws.FriendRoomCreatedResponse
	if err := json.Unmarshal(created.Data, &room); err != nil {
		t.Fatal(err)
	}

	owner.send(api.CancelFriendRoomAction, nil)
	owner.waitAction(api.FriendRoomCancelledAction)

	joiner := dialPlayer(t, url)
	joiner.send(api.JoinFriendGameAction, map[string]any{"join_code": room.JoinCode})
	joiner.waitAction(api.FriendRoomNotFound)

	if gs.FriendRoomCount() != 0 {
		t.Fatalf("friend room count = %d, want 0", gs.FriendRoomCount())
	}
}

// TestWSFriendRoomExpiredCodeJoinFails shortens the code TTL and verifies
// the expired failure action and that no game/session is created.
func TestWSFriendRoomExpiredCodeJoinFails(t *testing.T) {
	gs, url := startServerWithOptions(t, ws.WithFriendRoomTTL(120*time.Millisecond))

	owner := dialPlayer(t, url)
	owner.send(api.CreateFriendGameAction, nil)
	created := owner.waitAction(api.FriendRoomCreatedAction)
	var room ws.FriendRoomCreatedResponse
	if err := json.Unmarshal(created.Data, &room); err != nil {
		t.Fatal(err)
	}

	time.Sleep(350 * time.Millisecond) // past the 120ms TTL (and a sweep tick)

	joiner := dialPlayer(t, url)
	joiner.send(api.JoinFriendGameAction, map[string]any{"join_code": room.JoinCode})
	joiner.waitAction(api.FriendRoomExpiredAction)

	// The code is now gone for good.
	joiner2 := dialPlayer(t, url)
	joiner2.send(api.JoinFriendGameAction, map[string]any{"join_code": room.JoinCode})
	joiner2.waitAction(api.FriendRoomNotFound)

	if gs.FriendRoomCount() != 0 || gs.SessionCount() != 0 || gs.ArenaCount() != 0 {
		t.Fatalf("expired room left state: rooms=%d sessions=%d arenas=%d",
			gs.FriendRoomCount(), gs.SessionCount(), gs.ArenaCount())
	}
}
