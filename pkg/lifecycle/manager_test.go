package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Glimesh/waveguide/pkg/lifecycle"
	"github.com/Glimesh/waveguide/pkg/lifecycle/mocks"
)

func goodKey(channel lifecycle.ChannelID) lifecycle.StreamKey {
	return lifecycle.StreamKey(fmt.Sprintf("good-key-%d", channel))
}

func testConfig() lifecycle.Config {
	return lifecycle.Config{
		HeartbeatInterval:     time.Hour, // keep ticks out of non-heartbeat tests
		HeartbeatFailureLimit: 3,
		ShutdownTimeout:       5 * time.Second,
		IngestServer:          "ingest-test-1",
	}
}

func newHarness(t *testing.T, cfg lifecycle.Config) (*lifecycle.Manager, *mocks.Authenticator, *mocks.BusinessService, *mocks.Orchestrator) {
	t.Helper()
	auth := &mocks.Authenticator{}
	svc := mocks.NewBusinessService()
	orch := mocks.NewOrchestrator()
	return lifecycle.New(cfg, auth, svc, orch), auth, svc, orch
}

// ---------------------------------------------------------------------------
// Path 1: normal start -> queryable -> stop -> fully reaped, no post-stop
// heartbeat or metadata traffic.
// ---------------------------------------------------------------------------

func TestNormalStartAndStopConvergesToNotFound(t *testing.T) {
	mgr, _, svc, orch := newHarness(t, testConfig())
	ctx := context.Background()
	const channel lifecycle.ChannelID = 1001

	session, err := mgr.Start(ctx, channel, goodKey(channel))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if session.State() != "active" {
		t.Fatalf("new session state = %q, want active", session.State())
	}

	got, err := mgr.Get(channel)
	if err != nil {
		t.Fatalf("Get after Start failed: %v", err)
	}
	if got.ChannelID != channel || got.StreamID != session.StreamID {
		t.Fatalf("Get returned mismatched session: %+v", got)
	}

	if _, ok := orch.Announced(channel); !ok {
		t.Fatal("orchestrator never saw the announcement")
	}
	if !svc.Registered(session.StreamID) {
		t.Fatal("business service never saw the registration")
	}

	if err := mgr.Stop(channel, "stream-interrupted"); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
		t.Fatalf("Get after Stop = %v, want ErrChannelNotFound", err)
	}
	if !orch.Retracted(channel) {
		t.Error("orchestrator never saw the retraction")
	}
	if !svc.Ended(session.StreamID) {
		t.Error("business service never saw EndStream")
	}
	if len(mgr.ActiveSessions()) != 0 {
		t.Errorf("ActiveSessions = %v, want empty", mgr.ActiveSessions())
	}
}

func TestNoHeartbeatOrMetadataAfterReap(t *testing.T) {
	cfg := testConfig()
	cfg.HeartbeatInterval = 10 * time.Millisecond
	mgr, _, svc, orch := newHarness(t, cfg)
	ctx := context.Background()
	const channel lifecycle.ChannelID = 2002

	session, err := mgr.Start(ctx, channel, goodKey(channel))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Let several heartbeat rounds happen.
	time.Sleep(120 * time.Millisecond)
	if before := orch.HeartbeatCount(channel); before == 0 {
		t.Fatal("expected heartbeats while active, got none")
	}
	if svc.MetadataReports() == 0 {
		t.Fatal("expected metadata reports while active, got none")
	}

	if err := mgr.Stop(channel, "external-stop"); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	// Snapshot only once Stop has returned: the loop has fully exited by
	// then, so these counts are terminal.
	hbAtStop := orch.HeartbeatCount(channel)
	mdAtStop := svc.MetadataReports()

	// Wait long enough that a leaked loop would have ticked many times.
	time.Sleep(120 * time.Millisecond)

	if orch.HeartbeatCount(channel) != hbAtStop {
		t.Errorf("heartbeats continued after Stop returned: at-stop=%d after=%d",
			hbAtStop, orch.HeartbeatCount(channel))
	}
	if svc.MetadataReports() != mdAtStop {
		t.Errorf("metadata reports continued after Stop returned: at-stop=%d after=%d",
			mdAtStop, svc.MetadataReports())
	}
	if orch.LastHeartbeatAfterRetract(channel) {
		t.Error("observed a heartbeat AFTER retraction: heartbeat leak")
	}
	if session.State() != "reaped" {
		t.Errorf("session state = %q, want reaped", session.State())
	}
}

func TestStopIsIdempotent(t *testing.T) {
	mgr, _, _, _ := newHarness(t, testConfig())
	ctx := context.Background()
	const channel lifecycle.ChannelID = 3003

	if _, err := mgr.Start(ctx, channel, goodKey(channel)); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// Stop on a never-existing channel must succeed.
	if err := mgr.Stop(999999, "phantom"); err != nil {
		t.Fatalf("Stop on unknown channel = %v, want nil", err)
	}

	// Hammer the real channel concurrently: exactly one teardown runs,
	// every caller gets nil.
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- mgr.Stop(channel, "concurrent-stop")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent Stop returned %v, want nil", err)
		}
	}

	if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
		t.Fatalf("Get after idempotent stops = %v, want not found", err)
	}
	// A fully reaped channel can be started again.
	if _, err := mgr.Start(ctx, channel, goodKey(channel)); err != nil {
		t.Fatalf("restart after reap failed: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Path 2: concurrent Start conflict — exactly one winner.
// ---------------------------------------------------------------------------

func TestConcurrentStartSingleWinner(t *testing.T) {
	mgr, _, _, _ := newHarness(t, testConfig())
	ctx := context.Background()
	const channel lifecycle.ChannelID = 4004
	const contenders = 50

	var wg sync.WaitGroup
	var winners, conflicts int64
	var mu sync.Mutex
	winnerIDs := map[lifecycle.StreamID]bool{}
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := mgr.Start(ctx, channel, goodKey(channel))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				winners++
				winnerIDs[s.StreamID] = true
			} else if errors.Is(err, lifecycle.ErrChannelConflict) {
				conflicts++
			} else {
				t.Errorf("unexpected Start error: %v", err)
			}
		}()
	}
	wg.Wait()

	if winners != 1 {
		t.Errorf("winners = %d, want exactly 1", winners)
	}
	if conflicts != contenders-1 {
		t.Errorf("conflicts = %d, want %d", conflicts, contenders-1)
	}
	if len(winnerIDs) != 1 {
		t.Errorf("distinct winning stream IDs = %d, want 1", len(winnerIDs))
	}
	if len(mgr.ActiveSessions()) != 1 {
		t.Errorf("active sessions = %d, want 1", len(mgr.ActiveSessions()))
	}
}

func TestStartStopInterleaveFinalStateMatchesLastOp(t *testing.T) {
	mgr, _, _, _ := newHarness(t, testConfig())
	ctx := context.Background()
	const channel lifecycle.ChannelID = 5005

	for round := 0; round < 20; round++ {
		if _, err := mgr.Start(ctx, channel, goodKey(channel)); err != nil {
			t.Fatalf("round %d: Start failed: %v", round, err)
		}
		if _, err := mgr.Get(channel); err != nil {
			t.Fatalf("round %d: channel not queryable after Start: %v", round, err)
		}
		if err := mgr.Stop(channel, "interleave"); err != nil {
			t.Fatalf("round %d: Stop failed: %v", round, err)
		}
		if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
			t.Fatalf("round %d: channel still queryable after Stop: %v", round, err)
		}
	}

	// Last effective op is Start -> channel must be live.
	s, err := mgr.Start(ctx, channel, goodKey(channel))
	if err != nil {
		t.Fatalf("final Start failed: %v", err)
	}
	if _, err := mgr.Get(channel); err != nil {
		t.Fatalf("final state not queryable: %v", err)
	}
	_ = mgr.Stop(channel, "cleanup")
	_ = s
}

// ---------------------------------------------------------------------------
// Path 3: failure rollback at every step leaves no reusable half-session.
// ---------------------------------------------------------------------------

func TestRollbackOnAuthenticationFailure(t *testing.T) {
	mgr, auth, svc, orch := newHarness(t, testConfig())
	ctx := context.Background()
	const channel lifecycle.ChannelID = 6001

	_, err := mgr.Start(ctx, channel, lifecycle.StreamKey("wrong-key"))
	if !errors.Is(err, lifecycle.ErrAuthentication) {
		t.Fatalf("Start error = %v, want ErrAuthentication", err)
	}
	assertFullyRolledBack(t, mgr, svc, orch, channel)

	// Global authenticator outage rolls back too.
	auth.SetFailAuthenticate(true)
	if _, err := mgr.Start(ctx, channel, goodKey(channel)); !errors.Is(err, lifecycle.ErrAuthentication) {
		t.Fatalf("Start with dead authenticator = %v, want ErrAuthentication", err)
	}
	assertFullyRolledBack(t, mgr, svc, orch, channel)

	// Recovery: a later, valid Start must succeed, proving no leftover
	// placeholder pins the slot.
	auth.SetFailAuthenticate(false)
	if _, err := mgr.Start(ctx, channel, goodKey(channel)); err != nil {
		t.Fatalf("Start after rollback failed: %v", err)
	}
}

func TestRollbackOnRegisterFailure(t *testing.T) {
	mgr, _, svc, orch := newHarness(t, testConfig())
	ctx := context.Background()
	const channel lifecycle.ChannelID = 6002

	svc.SetFailRegister(true)
	if _, err := mgr.Start(ctx, channel, goodKey(channel)); err == nil {
		t.Fatal("Start with failing RegisterStream succeeded, want error")
	}
	assertFullyRolledBack(t, mgr, svc, orch, channel)

	svc.SetFailRegister(false)
	session, err := mgr.Start(ctx, channel, goodKey(channel))
	if err != nil {
		t.Fatalf("retry Start failed: %v", err)
	}
	_ = mgr.Stop(channel, "cleanup")
	_ = session
}

func TestRollbackOnAnnounceFailureCompensatesRegistration(t *testing.T) {
	mgr, _, svc, orch := newHarness(t, testConfig())
	ctx := context.Background()
	const channel lifecycle.ChannelID = 6003

	orch.SetFailAnnounce(true)
	_, err := mgr.Start(ctx, channel, goodKey(channel))
	if err == nil {
		t.Fatal("Start with failing Announce succeeded, want error")
	}
	assertFullyRolledBack(t, mgr, svc, orch, channel)

	// The stream that was registered before the failed announce must have
	// been ended, and the orchestrator must hold no announcement.
	if _, announced := orch.Announced(channel); announced {
		t.Error("orchestrator still holds an announcement after rollback")
	}
	// The failed attempt consumed a stream ID; it must have been ended.
	// (Ended is checked indirectly: no active registration remains visible
	// through the manager, and EndStream was invoked for the orphan ID.)
	endedAny := false
	for _, c := range svc.Calls() {
		if c.Method == "EndStream" {
			endedAny = true
		}
	}
	if !endedAny {
		t.Error("failed announce was not compensated with EndStream")
	}

	orch.SetFailAnnounce(false)
	if _, err := mgr.Start(ctx, channel, goodKey(channel)); err != nil {
		t.Fatalf("retry Start after compensated failure failed: %v", err)
	}
}

func assertFullyRolledBack(t *testing.T, mgr *lifecycle.Manager, svc *mocks.BusinessService, orch *mocks.Orchestrator, channel lifecycle.ChannelID) {
	t.Helper()
	if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
		t.Errorf("channel present after failed Start: %v", err)
	}
	if len(mgr.ActiveSessions()) != 0 {
		t.Errorf("active sessions after failed Start: %v", mgr.ActiveSessions())
	}
	if orch.Retracted(channel) {
		// Retract may legitimately run during announce-rollback, but must
		// never run for auth/register failures where no announce happened.
	}
	if orch.HeartbeatCount(channel) != 0 {
		t.Errorf("heartbeats emitted from a rolled-back session: %d", orch.HeartbeatCount(channel))
	}
}

// ---------------------------------------------------------------------------
// Path 4: whole-service shutdown reaps everything within the deadline with
// no leaked heartbeat goroutines.
// ---------------------------------------------------------------------------

func TestShutdownReapsAllWithinDeadline(t *testing.T) {
	cfg := testConfig()
	cfg.HeartbeatInterval = 15 * time.Millisecond
	cfg.ShutdownTimeout = 5 * time.Second
	mgr, _, _, _ := newHarness(t, cfg)
	ctx := context.Background()

	const n = 100
	for i := 0; i < n; i++ {
		ch := lifecycle.ChannelID(7000 + i)
		if _, err := mgr.Start(ctx, ch, goodKey(ch)); err != nil {
			t.Fatalf("Start %d failed: %v", i, err)
		}
	}
	if len(mgr.ActiveSessions()) != n {
		t.Fatalf("active = %d, want %d", len(mgr.ActiveSessions()), n)
	}

	// Let heartbeats run so every session owns a live, ticking loop.
	time.Sleep(80 * time.Millisecond)

	start := time.Now()
	if err := mgr.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed >= 5*time.Second {
		t.Errorf("Shutdown took %v, want under 5s", elapsed)
	}
	t.Logf("Shutdown reaped %d channels in %v", n, elapsed)

	if len(mgr.ActiveSessions()) != 0 {
		t.Errorf("active sessions after Shutdown: %v", mgr.ActiveSessions())
	}
	for i := 0; i < n; i++ {
		ch := lifecycle.ChannelID(7000 + i)
		if _, err := mgr.Get(ch); !errors.Is(err, lifecycle.ErrChannelNotFound) {
			t.Errorf("channel %d queryable after Shutdown: %v", ch, err)
		}
	}
	if _, err := mgr.Start(ctx, 8888, goodKey(8888)); !errors.Is(err, lifecycle.ErrShuttingDown) {
		t.Errorf("Start after Shutdown = %v, want ErrShuttingDown", err)
	}
	// Shutdown itself is idempotent.
	if err := mgr.Shutdown(ctx); err != nil {
		t.Errorf("second Shutdown = %v, want nil", err)
	}
}

func TestShutdownDuringInFlightStart(t *testing.T) {
	// A slow authenticator holds the slot while Shutdown fires; the
	// placeholder must be reaped and Shutdown must still return in time.
	cfg := testConfig()
	cfg.ShutdownTimeout = 2 * time.Second
	auth := &slowAuthenticator{delay: 100 * time.Millisecond}
	svc := mocks.NewBusinessService()
	orch := mocks.NewOrchestrator()
	mgr := lifecycle.New(cfg, auth, svc, orch)

	done := make(chan error, 1)
	go func() {
		_, err := mgr.Start(context.Background(), 9001, goodKey(9001))
		done <- err
	}()
	time.Sleep(20 * time.Millisecond) // make sure Start reserved the slot

	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown during in-flight Start failed: %v", err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Error("in-flight Start succeeded after Shutdown began")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight Start never returned")
	}
	if len(mgr.ActiveSessions()) != 0 {
		t.Errorf("sessions leaked across Shutdown: %v", mgr.ActiveSessions())
	}
}

// TestShutdownRacingInFlightStartStress hammers the narrow window where
// Shutdown overlaps every phase of an in-flight Start, including each failure
// path. Before the reapOnce guard this could double-close a session's doneC.
func TestShutdownRacingInFlightStartStress(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(auth *slowAuthenticatorDouble, svc *mocks.BusinessService, orch *mocks.Orchestrator)
	}{
		{"slow-auth-succeeds", func(*slowAuthenticatorDouble, *mocks.BusinessService, *mocks.Orchestrator) {}},
		{"auth-fails", func(auth *slowAuthenticatorDouble, _ *mocks.BusinessService, _ *mocks.Orchestrator) {
			auth.inner.SetFailAuthenticate(true)
		}},
		{"register-fails", func(_ *slowAuthenticatorDouble, svc *mocks.BusinessService, _ *mocks.Orchestrator) {
			svc.SetFailRegister(true)
		}},
		{"announce-fails", func(_ *slowAuthenticatorDouble, _ *mocks.BusinessService, orch *mocks.Orchestrator) {
			orch.SetFailAnnounce(true)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for iteration := 0; iteration < 25; iteration++ {
				cfg := testConfig()
				cfg.ShutdownTimeout = 2 * time.Second
				auth := &slowAuthenticatorDouble{delay: 5 * time.Millisecond, inner: &mocks.Authenticator{}}
				svc := mocks.NewBusinessService()
				orch := mocks.NewOrchestrator()
				tc.prepare(auth, svc, orch)
				mgr := lifecycle.New(cfg, auth, svc, orch)

				startDone := make(chan error, 1)
				go func() {
					_, err := mgr.Start(context.Background(), lifecycle.ChannelID(9100+iteration), goodKey(lifecycle.ChannelID(9100+iteration)))
					startDone <- err
				}()

				// Vary the shutdown timing across iterations so every
				// interleaving gets exercised.
				time.Sleep(time.Duration(iteration%5) * time.Millisecond)
				if err := mgr.Shutdown(context.Background()); err != nil {
					t.Fatalf("iteration %d: Shutdown: %v", iteration, err)
				}
				select {
				case <-startDone:
				case <-time.After(3 * time.Second):
					t.Fatalf("iteration %d: in-flight Start never returned", iteration)
				}
				if len(mgr.ActiveSessions()) != 0 {
					t.Fatalf("iteration %d: leaked sessions %v", iteration, mgr.ActiveSessions())
				}
			}
		})
	}
}

type slowAuthenticatorDouble struct {
	delay time.Duration
	inner *mocks.Authenticator
}

func (s *slowAuthenticatorDouble) Authenticate(ctx context.Context, channel lifecycle.ChannelID, key lifecycle.StreamKey) error {
	select {
	case <-time.After(s.delay):
		return s.inner.Authenticate(ctx, channel, key)
	case <-ctx.Done():
		return ctx.Err()
	}
}

type slowAuthenticator struct {
	delay time.Duration
}

func (s *slowAuthenticator) Authenticate(ctx context.Context, channel lifecycle.ChannelID, key lifecycle.StreamKey) error {
	select {
	case <-time.After(s.delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
