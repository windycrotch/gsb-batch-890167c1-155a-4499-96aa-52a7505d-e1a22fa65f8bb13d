// Command lifecycle-demo is a dependency-free, repeatable walkthrough of the
// four acceptance paths of the channel lifecycle manager:
//
//  1. normal start -> queryable -> stop -> "not found",
//  2. concurrent start conflict (exactly one winner),
//  3. failure rollback at every startup step,
//  4. whole-service shutdown within 5s with no heartbeat leaks.
//
// Run everything:
//
//	go run ./cmd/lifecycle-demo
//
// Run a single path:
//
//	go run ./cmd/lifecycle-demo -scenario normal
//	go run ./cmd/lifecycle-demo -scenario conflict
//	go run ./cmd/lifecycle-demo -scenario rollback
//	go run ./cmd/lifecycle-demo -scenario shutdown
//
// The demo exits non-zero if any invariant is violated, so it doubles as a
// smoke test in CI. All collaborators are in-memory; no network is used.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/Glimesh/waveguide/pkg/lifecycle"
	"github.com/Glimesh/waveguide/pkg/lifecycle/mocks"
)

func main() {
	scenario := flag.String("scenario", "all", "one of: all, normal, conflict, rollback, shutdown")
	flag.Parse()

	runner := &runner{}
	switch *scenario {
	case "all":
		runner.run("normal lifecycle + idempotent stop", demoNormal)
		runner.run("concurrent start conflict", demoConflict)
		runner.run("failure rollback", demoRollback)
		runner.run("whole-service shutdown", demoShutdown)
	case "normal":
		runner.run("normal lifecycle + idempotent stop", demoNormal)
	case "conflict":
		runner.run("concurrent start conflict", demoConflict)
	case "rollback":
		runner.run("failure rollback", demoRollback)
	case "shutdown":
		runner.run("whole-service shutdown", demoShutdown)
	default:
		fmt.Printf("unknown scenario %q\n", *scenario)
		os.Exit(2)
	}

	runner.summary()
}

type runner struct{ failures int }

func (r *runner) run(name string, fn func() error) {
	fmt.Printf("\n==> %s\n", name)
	if err := fn(); err != nil {
		r.failures++
		fmt.Printf("    FAIL: %v\n", err)
		return
	}
	fmt.Println("    PASS")
}

func (r *runner) summary() {
	fmt.Println()
	if r.failures == 0 {
		fmt.Println("ALL SCENARIOS PASSED")
		return
	}
	fmt.Printf("%d SCENARIO(S) FAILED\n", r.failures)
	os.Exit(1)
}

func newManager(interval time.Duration) (*lifecycle.Manager, *mocks.Authenticator, *mocks.BusinessService, *mocks.Orchestrator) {
	auth := &mocks.Authenticator{}
	svc := mocks.NewBusinessService()
	orch := mocks.NewOrchestrator()
	mgr := lifecycle.New(lifecycle.Config{
		HeartbeatInterval:     interval,
		HeartbeatFailureLimit: 3,
		ShutdownTimeout:       5 * time.Second,
		IngestServer:          "ingest-demo-1",
	}, auth, svc, orch)
	return mgr, auth, svc, orch
}

func key(ch lifecycle.ChannelID) lifecycle.StreamKey {
	return lifecycle.StreamKey(fmt.Sprintf("good-key-%d", ch))
}

// demoNormal exercises start, query, heartbeat traffic, stop, the not-found
// terminal state, idempotent repeat stops and a clean restart.
func demoNormal() error {
	mgr, _, svc, orch := newManager(20 * time.Millisecond)
	ctx := context.Background()
	const channel lifecycle.ChannelID = 1001

	session, err := mgr.Start(ctx, channel, key(channel))
	if err != nil {
		return fmt.Errorf("start: %w", err)
	}
	fmt.Printf("    channel %d started, streamID=%d, state=%s\n", channel, session.StreamID, session.State())

	if _, err := mgr.Get(channel); err != nil {
		return fmt.Errorf("channel should be queryable: %w", err)
	}
	if _, ok := orch.Announced(channel); !ok {
		return errors.New("orchestrator announcement missing")
	}

	time.Sleep(90 * time.Millisecond)
	fmt.Printf("    while active: %d heartbeats, %d metadata reports\n",
		orch.HeartbeatCount(channel), svc.MetadataReports())

	if err := mgr.Stop(channel, "stream-interrupted"); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	// Repeat stops are idempotent and must succeed.
	for i := 0; i < 3; i++ {
		if err := mgr.Stop(channel, "duplicate-stop"); err != nil {
			return fmt.Errorf("duplicate stop %d not idempotent: %w", i, err)
		}
	}
	if err := mgr.Stop(424242, "phantom-channel"); err != nil {
		return fmt.Errorf("stop on unknown channel should succeed: %w", err)
	}

	if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
		return fmt.Errorf("after stop Get = %v, want ErrChannelNotFound", err)
	}
	if !orch.Retracted(channel) || !svc.Ended(session.StreamID) {
		return errors.New("external retract/end not both observed")
	}

	time.Sleep(90 * time.Millisecond) // a leaked loop would tick here
	if orch.LastHeartbeatAfterRetract(channel) {
		return errors.New("heartbeat observed after retraction (leak)")
	}

	// Restart on the same channel works because the slot was fully released.
	session2, err := mgr.Start(ctx, channel, key(channel))
	if err != nil {
		return fmt.Errorf("restart after reap: %w", err)
	}
	fmt.Printf("    channel restarted cleanly with new streamID=%d\n", session2.StreamID)
	if err := mgr.Stop(channel, "demo-cleanup"); err != nil {
		return err
	}
	fmt.Printf("    terminal state: Get -> %v, active sessions %d\n",
		lifecycle.ErrChannelNotFound, len(mgr.ActiveSessions()))
	return nil
}

// demoConflict fires many concurrent Starts at one channel and proves exactly
// one wins while every loser gets the explicit conflict error.
func demoConflict() error {
	mgr, _, _, _ := newManager(time.Hour)
	ctx := context.Background()
	const channel lifecycle.ChannelID = 2002
	const contenders = 50

	var wg sync.WaitGroup
	var mu sync.Mutex
	winners, conflicts, other := 0, 0, 0
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := mgr.Start(ctx, channel, key(channel))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				winners++
			case errors.Is(err, lifecycle.ErrChannelConflict):
				conflicts++
			default:
				other++
			}
		}()
	}
	wg.Wait()

	fmt.Printf("    %d concurrent starts -> %d winner, %d conflicts, %d other errors\n",
		contenders, winners, conflicts, other)
	if winners != 1 || conflicts != contenders-1 || other != 0 {
		return fmt.Errorf("invariant broken: winners=%d conflicts=%d other=%d", winners, conflicts, other)
	}
	if len(mgr.ActiveSessions()) != 1 {
		return errors.New("map must hold exactly one session")
	}
	return mgr.Stop(channel, "demo-cleanup")
}

// demoRollback fails each startup step in turn and proves the channel returns
// to the not-started state with no orphan registrations or heartbeats.
func demoRollback() error {
	ctx := context.Background()
	const channel lifecycle.ChannelID = 3003

	// 1. Authentication failure.
	mgr, auth, svc, orch := newManager(time.Hour)
	if _, err := mgr.Start(ctx, channel, lifecycle.StreamKey("wrong-key")); !errors.Is(err, lifecycle.ErrAuthentication) {
		return fmt.Errorf("bad key: want ErrAuthentication, got %v", err)
	}
	assertRolledBack(mgr, orch, channel, "auth failure")
	fmt.Println("    auth failure      -> channel back to not-started, no side effects")

	// 2. Registration failure.
	svc.SetFailRegister(true)
	if _, err := mgr.Start(ctx, channel, key(channel)); err == nil {
		return errors.New("register failure should reject the start")
	}
	svc.SetFailRegister(false)
	assertRolledBack(mgr, orch, channel, "register failure")
	fmt.Println("    register failure  -> slot released, retry possible")

	// 3. Orchestrator announcement failure: registration must be compensated.
	orch.SetFailAnnounce(true)
	if _, err := mgr.Start(ctx, channel, key(channel)); err == nil {
		return errors.New("announce failure should reject the start")
	}
	orch.SetFailAnnounce(false)
	assertRolledBack(mgr, orch, channel, "announce failure")
	ended := 0
	for _, c := range svc.Calls() {
		if c.Method == "EndStream" {
			ended++
		}
	}
	if ended == 0 {
		return errors.New("announce failure was not compensated with EndStream")
	}
	fmt.Printf("    announce failure  -> orphan registration ended (%d EndStream call(s))\n", ended)

	// 4. Recovery after all failures: a valid start now succeeds.
	auth.SetFailAuthenticate(false)
	session, err := mgr.Start(ctx, channel, key(channel))
	if err != nil {
		return fmt.Errorf("retry after rollbacks failed: %w", err)
	}
	fmt.Printf("    recovery          -> start succeeded, streamID=%d; stopping\n", session.StreamID)
	return mgr.Stop(channel, "demo-cleanup")
}

func assertRolledBack(mgr *lifecycle.Manager, orch *mocks.Orchestrator, channel lifecycle.ChannelID, label string) error {
	if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
		return fmt.Errorf("%s: channel still present: %w", label, err)
	}
	if len(mgr.ActiveSessions()) != 0 {
		return fmt.Errorf("%s: leftover sessions: %v", label, mgr.ActiveSessions())
	}
	if orch.HeartbeatCount(channel) != 0 {
		return fmt.Errorf("%s: rolled-back session emitted heartbeats", label)
	}
	return nil
}

// demoShutdown starts 100 channels, lets every heartbeat loop run, then
// measures whole-service reaping and checks goroutine/memory return to
// baseline and that no heartbeats survive.
func demoShutdown() error {
	const n = 100
	mgr, _, _, orch := newManager(15 * time.Millisecond)
	ctx := context.Background()

	time.Sleep(150 * time.Millisecond)
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	for i := 0; i < n; i++ {
		ch := lifecycle.ChannelID(7000 + i)
		if _, err := mgr.Start(ctx, ch, key(ch)); err != nil {
			return fmt.Errorf("start %d: %w", i, err)
		}
	}
	time.Sleep(80 * time.Millisecond) // let loops tick
	fmt.Printf("    %d channels live, active sessions = %d\n", n, len(mgr.ActiveSessions()))

	start := time.Now()
	if err := mgr.Shutdown(ctx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	elapsed := time.Since(start)
	fmt.Printf("    reaped all channels in %v (budget 5s)\n", elapsed)
	if elapsed >= 5*time.Second {
		return fmt.Errorf("shutdown took %v, exceeds 5s", elapsed)
	}
	if len(mgr.ActiveSessions()) != 0 {
		return errors.New("sessions remain after shutdown")
	}

	// Drain any detaching helper goroutines, then compare against baseline.
	deadline := time.Now().Add(2 * time.Second)
	nowG := runtime.NumGoroutine()
	for time.Now().Before(deadline) {
		time.Sleep(40 * time.Millisecond)
		runtime.GC()
		nowG = runtime.NumGoroutine()
		if abs(nowG-baseGoroutines) <= 10 {
			break
		}
	}
	if diff := nowG - baseGoroutines; abs(diff) > 10 {
		return fmt.Errorf("goroutine drift %d (base %d, now %d), budget +/-10", diff, baseGoroutines, nowG)
	}

	var after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&after)
	growthMB := float64(after.HeapAlloc-base.HeapAlloc) / 1024 / 1024
	fmt.Printf("    goroutines %d -> %d (drift %d, budget +/-10)\n", baseGoroutines, nowG, nowG-baseGoroutines)
	fmt.Printf("    heap growth %.3f MB (budget 32 MB)\n", growthMB)
	if growthMB > 32 {
		return fmt.Errorf("heap growth %.2f MB exceeds 32 MB", growthMB)
	}

	// No channel may receive another heartbeat, and post-shutdown starts fail.
	time.Sleep(80 * time.Millisecond)
	for i := 0; i < n; i++ {
		ch := lifecycle.ChannelID(7000 + i)
		if orch.LastHeartbeatAfterRetract(ch) {
			return fmt.Errorf("channel %d: heartbeat after retraction", ch)
		}
		if _, err := mgr.Get(ch); !errors.Is(err, lifecycle.ErrChannelNotFound) {
			return fmt.Errorf("channel %d queryable after shutdown", ch)
		}
	}
	if _, err := mgr.Start(ctx, 9999, key(9999)); !errors.Is(err, lifecycle.ErrShuttingDown) {
		return fmt.Errorf("post-shutdown start = %v, want ErrShuttingDown", err)
	}
	fmt.Println("    post-shutdown Start correctly rejected with ErrShuttingDown")
	return nil
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
