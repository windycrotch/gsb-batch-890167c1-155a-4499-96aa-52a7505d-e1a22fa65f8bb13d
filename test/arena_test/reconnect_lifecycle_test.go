package arena_test

import (
	"sync"
	"testing"
	"time"

	game "github.com/goplease-game/game-server"
	"github.com/goplease-game/game-server/api"
)

// waitNoResult fails the test if a terminal result arrives within wait.
func waitNoResult(t *testing.T, results <-chan game.Result, wait time.Duration, what string) {
	t.Helper()

	select {
	case r := <-results:
		t.Fatalf("%s: unexpected terminal result %+v", what, r)
	case <-time.After(wait):
	}
}

// waitResult waits for exactly one terminal result or fails.
func waitResult(t *testing.T, results <-chan game.Result, within time.Duration) game.Result {
	t.Helper()

	select {
	case r := <-results:
		return r
	case <-time.After(within):
		t.Fatal("timed out waiting for the unique terminal result")
		return game.Result{}
	}
}

// A disconnect event carrying a seat generation older than the current owner
// is fenced: it must not reopen the grace window or end a match the new
// connection took over. The current generation's real drop still convicts
// after the grace, exactly once.
func TestSeatEpochFencesLateDisconnect(t *testing.T) {
	s, p1 := startedSession(t)
	s.ReconnectGrace = 40 * time.Millisecond
	results := gameOver(s)

	if got := s.SeatEpoch(p1.ID); got != 1 {
		t.Fatalf("initial seat epoch = %d, want 1", got)
	}

	// The original connection drops: generation 1 owns the seat and the
	// grace window opens.
	s.HandleDisconnectEpoch(p1.ID, 1, false)
	drain(s.P2Events)

	// The player comes back on a new connection: ownership moves to gen 2
	// and the pending timeout is cancelled.
	epoch2, err := s.RejoinEpoch(p1.ID)
	if err != nil {
		t.Fatalf("RejoinEpoch: %v", err)
	}
	if epoch2 != 2 || s.SeatEpoch(p1.ID) != 2 {
		t.Fatalf("epoch after rejoin = %d (reported %d), want 2", s.SeatEpoch(p1.ID), epoch2)
	}
	drain(s.P1Events)
	drain(s.P2Events)

	// The old connection's late disconnect (possibly delivered twice, and
	// tagged with the superseded generation) must be ignored.
	s.HandleDisconnectEpoch(p1.ID, 1, false)
	s.HandleDisconnectEpoch(p1.ID, 1, true)
	waitNoResult(t, results, 150*time.Millisecond, "stale generation-1 disconnect")

	if s.Arena.Phase != game.PlacementPhase {
		t.Fatalf("phase = %v, want the match still running", s.Arena.Phase)
	}

	// The NEW connection itself drops for real on generation 2: the window
	// opens and expires to a single disconnect verdict. A stale gen-1 event
	// arriving in the meantime changes nothing.
	s.HandleDisconnectEpoch(p1.ID, epoch2, false)
	drain(s.P2Events)
	s.HandleDisconnectEpoch(p1.ID, 1, false)

	res := waitResult(t, results, time.Second)
	if res.WinnerIndex != 1 || res.Reason != game.EndReasonDisconnect {
		t.Fatalf("result = %+v, want player 2 winning by disconnect", res)
	}
	waitNoResult(t, results, 150*time.Millisecond, "result after timeout")

	if got := count(drain(s.P2Events), api.OppDisconnectedAction); got != 1 {
		t.Errorf("opponent got %d opp_disconnected after drain, want 1", got)
	}
}

// Every reconnect bumps the seat generation, so a chain of repeated
// reconnects never lets an earlier connection's disconnect touch the seat.
func TestRepeatedRejoinGenerationsAreMonotonic(t *testing.T) {
	s, p1 := startedSession(t)
	s.ReconnectGrace = time.Hour // this test never lets the window expire
	defer s.Close()

	for cycle := 1; cycle <= 5; cycle++ {
		want := uint64(cycle + 1)
		got, err := s.RejoinEpoch(p1.ID)
		if err != nil {
			t.Fatalf("cycle %d RejoinEpoch: %v", cycle, err)
		}
		if got != want || s.SeatEpoch(p1.ID) != want {
			t.Fatalf("cycle %d epoch = reported %d/current %d, want %d", cycle, got, s.SeatEpoch(p1.ID), want)
		}

		// Every previous generation's late disconnect is fenced.
		for old := uint64(1); old < want; old++ {
			s.HandleDisconnectEpoch(p1.ID, old, false)
		}
		if s.Arena.Phase == game.GameOverPhase {
			t.Fatalf("cycle %d: stale disconnects ended the match", cycle)
		}
	}

	drain(s.P1Events)
	drain(s.P2Events)
}

// Timeout, abandon and late surrender/disconnect arriving concurrently or
// after the match settled must produce exactly one OnGameOver result.
func TestTerminalResultReportedExactlyOnce(t *testing.T) {
	s, p1 := startedSession(t)
	s.ReconnectGrace = 20 * time.Millisecond

	results := make(chan game.Result, 32)
	s.OnGameOver = func(r game.Result) { results <- r }

	// Timeout settles the match first.
	s.HandleDisconnect(p1.ID, false)
	res := waitResult(t, results, time.Second)
	if res.Reason != game.EndReasonDisconnect || res.WinnerIndex != 1 {
		t.Fatalf("timeout result = %+v", res)
	}

	// All the other terminal paths then fire (including racing goroutines).
	s.Abandon(p1.ID)
	s.Handle(p1.ID, api.SurrenderAction, nil)
	s.HandleDisconnect(p1.ID, false)
	s.HandleDisconnectEpoch(p1.ID, s.SeatEpoch(p1.ID), false)

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Abandon(p1.ID)
		}()
	}
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Handle(p1.ID, api.SurrenderAction, nil)
		}()
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.HandleDisconnect(p1.ID, false)
		}()
	}
	wg.Wait()

	// Nothing further may ever be reported.
	deadline := time.After(300 * time.Millisecond)
	for {
		select {
		case r := <-results:
			t.Fatalf("second terminal result reported: %+v", r)
		case <-deadline:
			return
		}
	}
}

// A player who abandons after dropping gets the surrender result once, and a
// later rejoin is rejected because the match is over.
func TestAbandonIsTheUniqueTerminalPath(t *testing.T) {
	s, p1 := startedSession(t)
	results := gameOver(s)

	s.HandleDisconnect(p1.ID, true)
	drain(s.P2Events)
	s.Abandon(p1.ID)

	res := waitResult(t, results, time.Second)
	if res.Reason != game.EndReasonSurrender || res.WinnerIndex != 1 {
		t.Fatalf("abandon result = %+v, want surrender win for player 2", res)
	}
	waitNoResult(t, results, 150*time.Millisecond, "post-abandon event")

	if err := s.Rejoin(p1.ID); err != game.ErrMatchOver {
		t.Fatalf("Rejoin after abandon = %v, want ErrMatchOver", err)
	}
}
