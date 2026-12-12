package match_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	game "github.com/goplease-game/game-server"
	"github.com/goplease-game/game-server/ds"
	"github.com/goplease-game/game-server/match"
)

// TestFriendRoomSingleClaimUnderConcurrentJoins hammers one code with many
// simultaneous joins across many codes: each single-use code is consumed by
// exactly one join and starts exactly one game (two match-found callbacks).
func TestFriendRoomSingleClaimUnderConcurrentJoins(t *testing.T) {
	const rounds = 100
	const joiners = 8

	var successfulJoins atomic.Int64
	var callbacks atomic.Int64
	cb := func(*game.Arena, int) { callbacks.Add(1) }

	for round := 0; round < rounds; round++ {
		mm := match.New(cb, nil)
		code := mm.CreateFriendRoom(ds.NewID(), cb)

		start := make(chan struct{})
		var wg sync.WaitGroup
		for range joiners {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if err := mm.JoinFriendRoom(code, ds.NewID(), cb); err == nil {
					successfulJoins.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		// The winning join spawns its two callbacks asynchronously.
		deadline := time.Now().Add(time.Second)
		for callbacks.Load() < int64(2*(round+1)) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}

	if got := successfulJoins.Load(); got != rounds {
		t.Fatalf("successful joins = %d across %d codes, want exactly %d", got, rounds, rounds)
	}
	if got := callbacks.Load(); got != 2*rounds {
		t.Fatalf("match callbacks = %d, want %d (one game per code, two players)", got, 2*rounds)
	}
}

// TestFriendRoomCancelRacesJoin converges the cancel/join transition: after
// the dust settles every code is gone and at most one game exists per code.
func TestFriendRoomCancelRacesJoin(t *testing.T) {
	const rounds = 30
	const joiners = 16

	var successfulJoins atomic.Int64
	cb := func(*game.Arena, int) {}

	for round := 0; round < rounds; round++ {
		mm := match.New(cb, nil)
		owner := ds.NewID()
		code := mm.CreateFriendRoom(owner, cb)

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(round%4) * 50 * time.Microsecond)
			mm.CancelFriendRoom(owner)
		}()
		for range joiners {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := mm.JoinFriendRoom(code, ds.NewID(), cb); err == nil {
					successfulJoins.Add(1)
				}
			}()
		}
		wg.Wait()

		if got := mm.FriendRoomCount(); got != 0 {
			t.Fatalf("round %d: %d live codes remain after cancel/join convergence", round, got)
		}
		// A late join after convergence must fail, never start a game.
		if err := mm.JoinFriendRoom(code, ds.NewID(), cb); !errors.Is(err, match.ErrFriendRoomNotFound) {
			t.Fatalf("late join after convergence err = %v, want ErrFriendRoomNotFound", err)
		}
	}

	if got := successfulJoins.Load(); got > rounds {
		t.Fatalf("successful joins = %d, want at most one per code (%d)", got, rounds)
	}
}

// TestFriendRoomExpiryConverges verifies the 10-minute (here shortened) TTL:
// an expired code is reported as expired on join, then not found, and the
// background sweep releases the entry.
func TestFriendRoomExpiryConverges(t *testing.T) {
	noopCB := func(*game.Arena, int) {}
	mm := match.New(noopCB, nil)
	mm.SetFriendRoomTTL(80 * time.Millisecond)

	code := mm.CreateFriendRoom(ds.NewID(), noopCB)
	time.Sleep(180 * time.Millisecond)

	err := mm.JoinFriendRoom(code, ds.NewID(), noopCB)
	if !errors.Is(err, match.ErrFriendRoomExpired) {
		t.Fatalf("expired join err = %v, want ErrFriendRoomExpired", err)
	}
	if err := mm.JoinFriendRoom(code, ds.NewID(), noopCB); !errors.Is(err, match.ErrFriendRoomNotFound) {
		t.Fatalf("re-join expired code err = %v, want ErrFriendRoomNotFound", err)
	}
	if got := mm.FriendRoomCount(); got != 0 {
		t.Fatalf("room count after expiry = %d, want 0", got)
	}

	// The periodic sweep also removes expired rooms on its own.
	code = mm.CreateFriendRoom(ds.NewID(), noopCB)
	deadline := time.Now().Add(2 * time.Second)
	for mm.FriendRoomCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := mm.FriendRoomCount(); got != 0 {
		t.Fatalf("sweep did not release expired code: count=%d", got)
	}
}

// TestCancelFriendRoomByCode covers the explicit-code cancel entry used by the
// WebSocket cancel_friend_room payload.
func TestCancelFriendRoomByCode(t *testing.T) {
	mm := match.New(func(*game.Arena, int) {}, nil)
	code := mm.CreateFriendRoom(ds.NewID(), func(*game.Arena, int) {})

	if !mm.CancelFriendRoomByCode(code) {
		t.Fatal("CancelFriendRoomByCode of a live room = false, want true")
	}
	if mm.CancelFriendRoomByCode(code) {
		t.Fatal("second cancel of the same code = true, want false")
	}
	if err := mm.JoinFriendRoom(code, ds.NewID(), func(*game.Arena, int) {}); !errors.Is(err, match.ErrFriendRoomNotFound) {
		t.Fatalf("join cancelled code err = %v, want ErrFriendRoomNotFound", err)
	}
	if got := mm.FriendRoomCount(); got != 0 {
		t.Fatalf("room count = %d, want 0", got)
	}
}
