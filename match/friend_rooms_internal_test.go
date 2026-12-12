package match

import (
	"sync/atomic"
	"testing"
	"time"

	game "github.com/goplease-game/game-server"
	"github.com/goplease-game/game-server/ds"
)

// TestFriendRoomCodeReissueHasNoStaleState verifies that a code which left
// the map through cancel can be issued again to a brand-new room and that
// joining it starts exactly the new game: no tombstone, no old owner or
// arena linkage survives.
func TestFriendRoomCodeReissueHasNoStaleState(t *testing.T) {
	var started atomic.Int64
	done := make(chan struct{}, 4)
	cb := func(*game.Arena, int) {
		started.Add(1)
		done <- struct{}{}
	}

	mm := New(cb, nil)

	// First life of the code: created then cancelled by the owner.
	code := mm.CreateFriendRoom(ds.NewID(), cb)
	if !mm.CancelFriendRoomByCode(code) {
		t.Fatal("cancel live code returned false")
	}

	// Simulate a new room drawing the same 6-char code (a random collision
	// after the old entry was released): the map holds only the new room.
	newOwner := ds.NewID()
	mm.roomsMu.Lock()
	mm.friendRooms[code] = &friendRoom{
		entry: queueEntry{playerID: newOwner, cb: cb, at: time.Now()},
		code:  code,
		at:    time.Now(),
	}
	mm.roomsMu.Unlock()

	joiner := ds.NewID()
	if err := mm.JoinFriendRoom(code, joiner, cb); err != nil {
		t.Fatalf("join reissued code: %v", err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("match callbacks did not run for the reissued room")
	}
	// Two callbacks per game; allow the second to land.
	deadline := time.Now().Add(time.Second)
	for started.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := started.Load(); got != 2 {
		t.Fatalf("callbacks = %d, want 2 for the single reissued game", got)
	}
	if mm.FriendRoomCount() != 0 {
		t.Fatalf("code entry still live after join: %d rooms", mm.FriendRoomCount())
	}
	if mm.ArenaCount() != 1 {
		t.Fatalf("arenas = %d, want exactly the new game's arena", mm.ArenaCount())
	}
}
