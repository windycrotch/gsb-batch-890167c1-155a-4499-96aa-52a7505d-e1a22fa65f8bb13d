package webrtc

import (
	"context"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
)

// resetRegistry isolates a test from the global registry.
func resetRegistry(t *testing.T, idle time.Duration) {
	t.Helper()
	old := IdleTimeout
	IdleTimeout = idle
	ResetForTest()
	t.Cleanup(func() {
		ResetForTest()
		IdleTimeout = old
	})
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s (timed out after %v)", msg, timeout)
}

// TestRoomReclaimLifecycle exercises the registry directly: a room created by a
// page visit is reclaimed after the idle timeout, and a room held open by a
// lease is not; releasing the lease arms reclamation.
func TestRoomReclaimLifecycle(t *testing.T) {
	resetRegistry(t, 120*time.Millisecond)

	room := GetOrCreateRoom("rr")
	if room == nil {
		t.Fatal("room was not created")
	}
	if GetStream(room.SUUID) != room {
		t.Fatal("stream alias missing")
	}

	// A plain page visit holds no lease: the idle timer must reclaim it.
	waitFor(t, 3*time.Second, func() bool {
		return GetRoom("rr") == nil && GetStream(room.SUUID) == nil
	}, "idle room was not reclaimed")

	// Recreate and hold a lease: reclamation must be suppressed while held.
	room2 := GetOrCreateRoom("rr")
	if room2 == room {
		t.Fatal("reclaim did not create a fresh room instance")
	}
	lease := room2.Acquire()
	if lease == nil {
		t.Fatal("acquire on a fresh room failed")
	}
	time.Sleep(300 * time.Millisecond) // > idle timeout
	if GetRoom("rr") != room2 {
		t.Fatal("room was reclaimed while a lease was still held")
	}

	lease.Release()
	waitFor(t, 3*time.Second, func() bool {
		return GetRoom("rr") == nil
	}, "room not reclaimed after lease release")

	// Double release must be a no-op (refs never go negative).
	lease.Release()
	if TotalLeases() != 0 {
		t.Fatalf("leases after double release = %d", TotalLeases())
	}
}

// TestAcquireRejectsReclaimedRoom verifies Acquire returns nil once the room is
// reaped, so a late connection is rejected rather than resurrecting stale state.
func TestAcquireRejectsReclaimedRoom(t *testing.T) {
	resetRegistry(t, 80*time.Millisecond)

	room := GetOrCreateRoom("late")
	waitFor(t, 3*time.Second, func() bool { return GetRoom("late") == nil }, "room not reclaimed")

	if l := room.Acquire(); l != nil {
		l.Release()
		t.Fatal("Acquire on a reclaimed room returned a lease")
	}
}

// TestPeersCountConverges verifies the peer membership bookkeeping reflects
// exactly the live connections and notifies subscribers on every change.
func TestPeersCountConverges(t *testing.T) {
	p := NewPeers()
	id, counts := p.SubscribeCount(4)
	defer p.UnsubscribeCount(id)

	// Initial subscription push.
	select {
	case n := <-counts:
		if n != 0 {
			t.Fatalf("initial count = %d, want 0", n)
		}
	case <-time.After(time.Second):
		t.Fatal("no initial count push")
	}

	states := []PeerConnectionState{{}, {}, {}}
	for _, s := range states {
		p.AddConnection(s)
	}
	if p.Count() != len(states) {
		t.Fatalf("count after adds = %d, want %d", p.Count(), len(states))
	}
	for i := range states {
		p.RemoveConnection(states[i])
		if want := len(states) - 1 - i; p.Count() != want {
			t.Fatalf("count after remove %d = %d, want %d", i, p.Count(), want)
		}
	}

	// Removing a connection twice must not double-decrement.
	p.RemoveConnection(states[0])
	if p.Count() != 0 {
		t.Fatalf("count after re-remove = %d, want 0", p.Count())
	}
}

// TestShutdownAllNotifiesAndClears verifies ShutdownAll latches the flag,
// clears both indexes and rejects further acquisitions.
func TestShutdownAllNotifiesAndClears(t *testing.T) {
	ResetForTest()
	t.Cleanup(ResetForTest)

	room := GetOrCreateRoom("sd")
	lease := room.Acquire()
	if lease == nil {
		t.Fatal("acquire failed")
	}
	lease.Release()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ShutdownAll(ctx)

	if GetRoom("sd") != nil || GetStream(room.SUUID) != nil {
		t.Fatalf("indexes not cleared: rooms=%d streams=%d", RoomCount(), StreamCount())
	}
	if !ShuttingDown() {
		t.Fatal("shuttingDown flag not set")
	}
	if l := room.Acquire(); l != nil {
		l.Release()
		t.Fatal("Acquire succeeded after shutdown")
	}
}

// TestConnSetBroadcastsClose verifies ConnSet tolerates empty broadcasts.
func TestConnSetBroadcastsClose(t *testing.T) {
	set := NewConnSet()
	if set.Len() != 0 {
		t.Fatalf("fresh set len = %d", set.Len())
	}
	// An empty set must broadcast without panicking.
	set.CloseAll(websocket.CloseGoingAway, ShutdownReason)
}
