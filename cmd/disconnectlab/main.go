// Command disconnectlab is the repeatable local acceptance sample for the
// channel disconnect / migration convergence work.
//
// It constructs, without MySQL or the game client, every required entry and
// edge case against the same convergence kernel used by the channel and cash
// shop servers (channel.DepartureCoordinator + channel.MemoryLifecycleStore):
//
//	go run ./cmd/disconnectlab                 # all scenarios + budget report
//	go run ./cmd/disconnectlab -scenario=db   # only database recovery
//	go run ./cmd/disconnectlab -concurrency=200
//
// Exit code is non-zero if any functional assertion or performance/memory
// budget is breached. The Go test entry points
// (go test ./channel -run TestDisconnectConvergence / TestDisconnectBudget)
// run the same scenarios inside the test harness.
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/Hucaru/Valhalla/channel"
)

const (
	limitSettleP95    = 50 * time.Millisecond
	limitSettleP99    = 200 * time.Millisecond
	limitQueueP99     = 100 * time.Millisecond
	limitConverge     = 5 * time.Second
	limitMemoryGrowth = 64 << 20
)

type report struct {
	failures int
}

func (r *report) check(cond bool, format string, args ...any) {
	if cond {
		fmt.Printf("  PASS  %s\n", fmt.Sprintf(format, args...))
		return
	}
	r.failures++
	fmt.Printf("  FAIL  %s\n", fmt.Sprintf(format, args...))
}

func newFastCoord(store *channel.MemoryLifecycleStore) *channel.DepartureCoordinator {
	c := channel.NewDepartureCoordinator(store)
	c.Sleep = func(time.Duration) {}
	c.Logf = func(string, ...any) {}
	return c
}

func percentile(xs []time.Duration, p float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), xs...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	idx := int(p/100*float64(len(s)-1) + 0.5)
	if idx >= len(s) {
		idx = len(s) - 1
	}
	return s[idx]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func main() {
	scenario := flag.String("scenario", "all", "one of: all, logout, migration, crash, duplicate, concurrent, db, budget")
	concurrency := flag.Int("concurrency", 200, "number of simultaneous disconnects for the concurrent/budget scenarios")
	opDelay := flag.Duration("op-delay", 500*time.Microsecond, "simulated per-store-operation latency for the budget scenario")
	flag.Parse()

	fmt.Println("=== Valhalla disconnect convergence local sample ===")
	fmt.Printf("time=%s scenario=%s concurrency=%d opDelay=%s go=%s os=%s/%s\n\n",
		time.Now().Format(time.RFC3339), *scenario, *concurrency, *opDelay, runtime.Version(), runtime.GOOS, runtime.GOARCH)

	rep := &report{}
	run := func(name string, fn func()) {
		if *scenario != "all" && *scenario != name {
			return
		}
		fmt.Printf("--- scenario: %s ---\n", name)
		fn()
		fmt.Println()
	}

	run("logout", func() { scenarioLogout(rep) })
	run("crash", func() { scenarioCrash(rep) })
	run("migration", func() { scenarioMigration(rep) })
	run("duplicate", func() { scenarioDuplicate(rep) })
	run("concurrent", func() { scenarioConcurrent(rep, *concurrency, false, *opDelay) })
	run("db", func() { scenarioDBRecovery(rep) })
	run("budget", func() { scenarioBudget(rep, *concurrency, *opDelay) })

	if *scenario == "all" {
		// The budget scenario already includes the concurrent burst with
		// measurements; the plain concurrent scenario covers correctness.
	}

	if rep.failures > 0 {
		fmt.Printf("RESULT FAIL: %d assertion(s) failed\n", rep.failures)
		os.Exit(1)
	}
	fmt.Println("RESULT PASS: all requested scenarios and budgets satisfied")
}

func scenarioLogout(r *report) {
	store := channel.NewMemoryLifecycleStore()
	store.SeedAccount(1001, true)
	store.SeedCharacter(5001, 1001, 0, -1, false, nil)
	coord := newFastCoord(store)

	fut := coord.Submit(channel.DepartureRequest{
		AccountID: 1001, CharID: 5001, Name: "LogoutGuy", GuildID: 77,
		Kind: channel.DepartureFull, Owner: channel.OwnerChannel, OwnerID: 0,
		Source: channel.SourceGracefulLogout, Save: store.SaveFunc(5001),
	})
	out, ok := fut.WaitTimeout(2 * time.Second)
	r.check(ok && out == channel.OutcomeSettled, "normal logout outcome=%s ok=%v", out, ok)
	ch := store.Character(5001)
	r.check(ch.ChannelID == -1 && ch.MigrationID == -1 && !ch.InCashShop, "character terminal: %+v", ch)
	r.check(store.CanLogin(1001), "account unlocked and immediately reloginable")
	r.check(store.NoticeCount(5001) == 1, "exactly one world offline notice: %+v", store.Notices())
	want := []string{"save", "presence", "clear", "reconcile", "notify"}
	r.check(equalStrings(store.Events(), want), "step order %v", store.Events())
}

func scenarioCrash(r *report) {
	store := channel.NewMemoryLifecycleStore()
	store.SeedAccount(1002, true)
	store.SeedCharacter(5002, 1002, 2, -1, false, nil)
	coord := newFastCoord(store)
	fut := coord.Submit(channel.DepartureRequest{
		AccountID: 1002, CharID: 5002, Name: "CrashDude",
		Kind: channel.DepartureFull, Owner: channel.OwnerChannel, OwnerID: 2,
		Source: channel.SourceSocketCrash, Save: store.SaveFunc(5002),
	})
	out, ok := fut.WaitTimeout(2 * time.Second)
	r.check(ok && out == channel.OutcomeSettled, "abnormal disconnect outcome=%s ok=%v", out, ok)
	ch := store.Character(5002)
	r.check(ch.ChannelID == -1 && store.CanLogin(1002) && store.NoticeCount(5002) == 1,
		"crash converges to logout terminal (char=%+v login=%v notices=%d)", ch, store.CanLogin(1002), store.NoticeCount(5002))
}

func scenarioMigration(r *report) {
	store := channel.NewMemoryLifecycleStore()
	store.SeedAccount(1003, true)
	store.SeedCharacter(5003, 1003, 0, 1, false, &channel.MemoryPending{
		DestinationType: "channel", DestinationID: 1, ExpiresAtMS: time.Now().Add(30 * time.Second).UnixMilli(),
	})
	coord := newFastCoord(store)

	mig := coord.Submit(channel.DepartureRequest{
		AccountID: 1003, CharID: 5003, Name: "Mover",
		Kind: channel.DepartureMigration, Owner: channel.OwnerChannel, OwnerID: 0,
		Source: channel.SourceMigrationHandoff, Save: store.SaveFunc(5003),
	})
	out, ok := mig.WaitTimeout(2 * time.Second)
	r.check(ok && out == channel.OutcomeMigrationSaved, "migration save-only outcome=%s", out)
	ch := store.Character(5003)
	r.check(ch.ChannelID == 0 && ch.MigrationID == 1 && ch.Pending != nil, "handoff presence untouched by old channel: %+v", ch)
	r.check(store.IsAccountLoggedIn(1003), "account stays locked while migration is in flight")
	r.check(store.NoticeCount(5003) == 0, "old channel sends no offline notification during migration")

	// Destination claims the migration.
	store.ClaimMigration(5003, 1)

	// Interleaved stale full settlement from the old channel must be superseded.
	stale := coord.Submit(channel.DepartureRequest{
		AccountID: 1003, CharID: 5003, Name: "Mover",
		Kind: channel.DepartureFull, Owner: channel.OwnerChannel, OwnerID: 0,
		Source: channel.SourceDuplicateEvent, Save: store.SaveFunc(5003),
	})
	out, ok = stale.WaitTimeout(2 * time.Second)
	r.check(ok && out == channel.OutcomeSuperseded, "stale old-channel settlement outcome=%s (want superseded)", out)
	ch = store.Character(5003)
	r.check(ch.ChannelID == 1 && ch.MigrationID == -1, "new channel ownership preserved: %+v", ch)
	r.check(store.NoticeCount(5003) == 0, "no stale offline notification clobbers new channel")

	// Collapsed handoff interleaving: migration then abort for the same char.
	store2 := channel.NewMemoryLifecycleStore()
	store2.SeedAccount(1004, true)
	store2.SeedCharacter(5004, 1004, 0, 1, false, &channel.MemoryPending{
		DestinationType: "channel", DestinationID: 1, ExpiresAtMS: time.Now().Add(30 * time.Second).UnixMilli(),
	})
	coord2 := newFastCoord(store2)
	m1 := coord2.Submit(channel.DepartureRequest{
		AccountID: 1004, CharID: 5004, Name: "Racer", Kind: channel.DepartureMigration,
		Owner: channel.OwnerChannel, OwnerID: 0, Source: channel.SourceMigrationHandoff, Save: store2.SaveFunc(5004),
	})
	a1 := coord2.Submit(channel.DepartureRequest{
		AccountID: 1004, CharID: 5004, Name: "Racer", Kind: channel.DepartureFull,
		Owner: channel.OwnerChannel, OwnerID: 0, AbortMigration: true, Source: channel.SourceMigrationAbort,
	})
	o1, _ := m1.WaitTimeout(2 * time.Second)
	o2, ok := a1.WaitTimeout(2 * time.Second)
	r.check(o1 == channel.OutcomeMigrationSaved && ok && o2 == channel.OutcomeSettled,
		"interleaved migration+abort outcomes=%s,%s", o1, o2)
	ch2 := store2.Character(5004)
	r.check(ch2.ChannelID == -1 && store2.CanLogin(1004) && store2.NoticeCount(5004) == 1,
		"interleaved pair converges uniquely (char=%+v login=%v notices=%d)", ch2, store2.CanLogin(1004), store2.NoticeCount(5004))
}

func scenarioDuplicate(r *report) {
	store := channel.NewMemoryLifecycleStore()
	store.SeedAccount(1005, true)
	store.SeedCharacter(5005, 1005, 0, -1, false, nil)
	coord := newFastCoord(store)
	req := channel.DepartureRequest{
		AccountID: 1005, CharID: 5005, Name: "Dup", Kind: channel.DepartureFull,
		Owner: channel.OwnerChannel, OwnerID: 0, Source: channel.SourceDuplicateEvent, Save: store.SaveFunc(5005),
	}
	f1 := coord.Submit(req)
	f2 := coord.Submit(req)
	o1, _ := f1.WaitTimeout(2 * time.Second)
	o2, _ := f2.WaitTimeout(2 * time.Second)
	r.check(o1 == channel.OutcomeSettled && o2 == channel.OutcomeAlreadyTerminal,
		"duplicate outcomes=%s,%s", o1, o2)
	r.check(store.NoticeCount(5005) == 1 && store.CanLogin(1005),
		"duplicate notifications -> one transition, account reloginable (notices=%d)", store.NoticeCount(5005))
}

func scenarioConcurrent(r *report, n int, measured bool, opDelay time.Duration) {
	store := channel.NewMemoryLifecycleStore()
	if measured {
		store.OpDelay = func(string) { time.Sleep(opDelay) }
	}
	for i := 0; i < n; i++ {
		charID := int32(6000 + i)
		accountID := int32(2000 + i)
		store.SeedAccount(accountID, true)
		store.SeedCharacter(charID, accountID, 0, -1, false, nil)
	}
	coord := newFastCoord(store)
	futures := make([]*channel.Future, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		charID := int32(6000 + i)
		accountID := int32(2000 + i)
		futures[i] = coord.Submit(channel.DepartureRequest{
			AccountID: accountID, CharID: charID, Name: "Burst", Kind: channel.DepartureFull,
			Owner: channel.OwnerChannel, OwnerID: 0, Source: channel.SourceSocketCrash,
			Save: store.SaveFunc(charID),
		})
	}
	for i, f := range futures {
		out, ok := f.WaitTimeout(limitConverge)
		if !ok || out != channel.OutcomeSettled {
			r.failures++
			fmt.Printf("  FAIL  char %d outcome=%s ok=%v\n", 6000+i, out, ok)
			return
		}
	}
	wall := time.Since(start)
	allTerminal := true
	allLogin := true
	for i := 0; i < n; i++ {
		ch := store.Character(int32(6000 + i))
		if ch.ChannelID != -1 || ch.MigrationID != -1 {
			allTerminal = false
		}
		if !store.CanLogin(int32(2000 + i)) {
			allLogin = false
		}
	}
	r.check(wall <= limitConverge, "%d concurrent disconnects converged in %s (limit %s)", n, wall, limitConverge)
	r.check(allTerminal, "all %d characters at terminal offline state", n)
	r.check(allLogin, "all %d accounts unlocked and reloginable", n)
	r.check(len(store.Notices()) == n, "exactly %d world offline notices (got %d)", n, len(store.Notices()))
}

func scenarioDBRecovery(r *report) {
	// Finite failure burst.
	store := channel.NewMemoryLifecycleStore()
	store.SeedAccount(1006, true)
	store.SeedCharacter(5006, 1006, 0, -1, false, nil)
	store.FailNextN(15)
	coord := newFastCoord(store)
	fut := coord.Submit(channel.DepartureRequest{
		AccountID: 1006, CharID: 5006, Name: "Retry", Kind: channel.DepartureFull,
		Owner: channel.OwnerChannel, OwnerID: 0, Source: channel.SourceSocketCrash, Save: store.SaveFunc(5006),
	})
	out, ok := fut.WaitTimeout(5 * time.Second)
	r.check(ok && out == channel.OutcomeSettled, "finite fault burst retried to settlement outcome=%s", out)
	r.check(store.CanLogin(1006) && store.NoticeCount(5006) == 1, "recovery补齐: unlocked + one notice")

	// Sustained outage with a controlled recovery.
	store2 := channel.NewMemoryLifecycleStore()
	store2.SeedAccount(1007, true)
	store2.SeedCharacter(5007, 1007, 0, -1, false, nil)
	coord2 := channel.NewDepartureCoordinator(store2)
	coord2.BackoffBase = 2 * time.Millisecond
	coord2.Logf = func(string, ...any) {}
	store2.SetDBDown(true)
	fut2 := coord2.Submit(channel.DepartureRequest{
		AccountID: 1007, CharID: 5007, Name: "Outage", Kind: channel.DepartureFull,
		Owner: channel.OwnerChannel, OwnerID: 0, Source: channel.SourceSocketCrash, Save: store2.SaveFunc(5007),
	})
	time.Sleep(60 * time.Millisecond)
	r.check(store2.IsAccountLoggedIn(1007), "account remains locked while DB down")
	r.check(store2.NoticeCount(5007) == 0, "no world offline notify before settlement completes")
	store2.SetDBDown(false)
	out, ok = fut2.WaitTimeout(5 * time.Second)
	r.check(ok && out == channel.OutcomeSettled, "settlement completes after DB recovery outcome=%s", out)
	r.check(store2.CanLogin(1007) && store2.NoticeCount(5007) == 1, "post-recovery final state unique and reloginable")
}

func scenarioBudget(r *report, n int, opDelay time.Duration) {
	store := channel.NewMemoryLifecycleStore()
	store.OpDelay = func(string) { time.Sleep(opDelay) }
	for i := 0; i < n; i++ {
		charID := int32(7000 + i)
		accountID := int32(3000 + i)
		store.SeedAccount(accountID, true)
		store.SeedCharacter(charID, accountID, 0, -1, false, nil)
	}
	coord := channel.NewDepartureCoordinator(store)
	coord.Logf = func(string, ...any) {}

	runtime.GC()
	runtime.GC()
	rssBefore := channel.CurrentResidentBytes()

	futures := make([]*channel.Future, n)
	submitAt := make([]time.Time, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		charID := int32(7000 + i)
		accountID := int32(3000 + i)
		submitAt[i] = time.Now()
		futures[i] = coord.Submit(channel.DepartureRequest{
			AccountID: accountID, CharID: charID, Name: "Budget", Kind: channel.DepartureFull,
			Owner: channel.OwnerChannel, OwnerID: 0, Source: channel.SourceSocketCrash,
			Save: store.SaveFunc(charID),
		})
	}
	latencies := make([]time.Duration, n)
	for i, f := range futures {
		out, ok := f.WaitTimeout(limitConverge)
		if !ok || out != channel.OutcomeSettled {
			r.failures++
			fmt.Printf("  FAIL  budget settlement %d outcome=%s ok=%v\n", i, out, ok)
			return
		}
		latencies[i] = time.Since(submitAt[i])
	}
	wall := time.Since(start)

	queueP99, handlerP99 := measureQueueBurst(n)

	runtime.GC()
	runtime.GC()
	rssAfter := channel.CurrentResidentBytes()
	var rssGrowth int64
	if rssAfter >= rssBefore {
		rssGrowth = int64(rssAfter - rssBefore)
	}

	p95 := percentile(latencies, 95)
	p99 := percentile(latencies, 99)
	fmt.Printf("  BUDGET_REPORT\n")
	fmt.Printf("    settlement_ms      p50=%.3f p95=%.3f p99=%.3f (limits p95<=%.0f p99<=%.0f)\n",
		ms(percentile(latencies, 50)), ms(p95), ms(p99), float64(limitSettleP95.Milliseconds()), float64(limitSettleP99.Milliseconds()))
	fmt.Printf("    dispatch_queue_ms  p99=%.3f (limit <=%.0f); sync_handler_p99=%.4fms\n",
		ms(queueP99), float64(limitQueueP99.Milliseconds()), ms(handlerP99))
	fmt.Printf("    convergence_wall  %.1f ms (limit <=%.0f ms)\n", float64(wall.Milliseconds()), float64(limitConverge.Milliseconds()))
	fmt.Printf("    rss_growth         %.2f MiB (before=%.1f after=%.1f; limit <=64 MiB)\n",
		float64(rssGrowth)/(1<<20), float64(rssBefore)/(1<<20), float64(rssAfter)/(1<<20))

	r.check(p95 <= limitSettleP95, "settlement P95 %s <= %s", p95, limitSettleP95)
	r.check(p99 <= limitSettleP99, "settlement P99 %s <= %s", p99, limitSettleP99)
	r.check(queueP99 <= limitQueueP99, "dispatch queue P99 %s <= %s", queueP99, limitQueueP99)
	r.check(wall <= limitConverge, "convergence wall %s <= %s", wall, limitConverge)
	r.check(rssGrowth <= int64(limitMemoryGrowth), "RSS growth %.2f MiB <= 64 MiB", float64(rssGrowth)/(1<<20))
}

// measureQueueBurst reproduces the single-loop dispatch queueing measurement
// used by TestDisconnectBudget (local copy for the standalone sample).
func measureQueueBurst(n int) (queueP99, handlerP99 time.Duration) {
	bench := channel.NewDepartureCoordinator(noopStore{})
	bench.Logf = func(string, ...any) {}
	type job struct {
		id         int
		enqueuedAt time.Time
	}
	q := make(chan job, n)
	var (
		mu           sync.Mutex
		qd, hd       []time.Duration
		wg           sync.WaitGroup
		consumerDone = make(chan struct{})
	)
	go func() {
		defer close(consumerDone)
		state := make(map[int]struct{}, n)
		for j := range q {
			start := time.Now()
			mu.Lock()
			qd = append(qd, start.Sub(j.enqueuedAt))
			mu.Unlock()
			delete(state, j.id)
			state[j.id] = struct{}{}
			bench.Submit(channel.DepartureRequest{CharID: int32(8000 + j.id), Kind: channel.DepartureFull, Owner: channel.OwnerChannel, OwnerID: 0})
			mu.Lock()
			hd = append(hd, time.Since(start))
			mu.Unlock()
		}
	}()
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(id int) {
			defer wg.Done()
			q <- job{id: id, enqueuedAt: time.Now()}
		}(i)
	}
	wg.Wait()
	close(q)
	<-consumerDone
	mu.Lock()
	defer mu.Unlock()
	return percentile(qd, 99), percentile(hd, 99)
}

type noopStore struct{}

func (noopStore) LoadPresence(int32) (channel.Presence, error) { return channel.Presence{}, nil }
func (noopStore) ClearPresence(channel.ClearRequest) (bool, error) {
	return true, nil
}
func (noopStore) ReconcileAccount(int32) error       { return nil }
func (noopStore) NotifyOffline(int32, string, int32) {}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
