package verify

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db/redistore"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// runCleanupBoundary proves the cleanup ownership boundary at three levels:
//
//	A. in-memory RecordOriginStore + RunLock token CAS;
//	B. the production Redis implementations and their Lua scripts against a
//	   real Redis-protocol server (miniredis) with real go-redis calls;
//	C. the real PackageRunner chain with a blocked command: while run A is
//	   still executing, a later run B writes a fresh address; when A exits its
//	   token-scoped cleanup must skip B's record.
func runCleanupBoundary(ctx context.Context, opts Options) ScenarioReport {
	start := time.Now()
	sr := ScenarioReport{
		Name:  "cleanup-boundary",
		Title: "token-scoped cleanup preserves a later run's new address",
		Stats: map[string]string{},
	}

	sr.Checks = append(sr.Checks, boundaryMemory(ctx)...)
	sr.Checks = append(sr.Checks, boundaryRedis(ctx)...)
	sr.Checks = append(sr.Checks, boundaryChain(ctx, opts)...)

	sr.Duration = time.Since(start)
	sr.OK = allChecksPass(sr.Checks)

	return sr
}

// boundaryMemory exercises the token boundary on the in-memory stores.
func boundaryMemory(_ context.Context) []Check {
	var checks []Check

	id := uuid.New()
	store := service.NewMemoryOriginRecords()
	ttl := 5 * time.Second

	if err := store.PutRecord(context.Background(), id, "http://origin-a:8081/playout", "run-A", ttl); err != nil {
		return []Check{check("memory_put_a", false, err.Error())}
	}

	got, err := store.Get(context.Background(), id)
	checks = append(checks, check("memory_a_readable", err == nil && got.Address == "http://origin-a:8081/playout",
		fmt.Sprintf("got=%+v err=%v", got, err)))

	// A later task for the same input writes its new address while A is alive.
	if err := store.PutRecord(context.Background(), id, "http://origin-b:8081/playout", "run-B", ttl); err != nil {
		checks = append(checks, check("memory_put_b", false, err.Error()))
		return checks
	}

	got, err = store.Get(context.Background(), id)
	checks = append(checks, check("memory_b_overwrites_a", err == nil && got.Address == "http://origin-b:8081/playout",
		fmt.Sprintf("got=%+v err=%v", got, err)))

	// A's deferred cleanup runs now: it must NOT delete B's record.
	deleted, err := store.DeleteRecordOwned(context.Background(), id, "run-A")
	checks = append(checks, check("memory_old_cleanup_skips_new", err == nil && !deleted,
		fmt.Sprintf("deleted=%v err=%v", deleted, err)))

	got, err = store.Get(context.Background(), id)
	checks = append(checks, check("memory_b_survives_old_cleanup", err == nil && got.Address == "http://origin-b:8081/playout",
		fmt.Sprintf("got=%+v err=%v", got, err)))

	// B cleans its own record.
	deleted, err = store.DeleteRecordOwned(context.Background(), id, "run-B")
	checks = append(checks, check("memory_new_owner_cleanup_ok", err == nil && deleted,
		fmt.Sprintf("deleted=%v err=%v", deleted, err)))

	if _, err := store.Get(context.Background(), id); err == service.ErrOriginNotFound {
		checks = append(checks, check("memory_record_gone_after_owner_cleanup", true, "Get returns ErrOriginNotFound"))
	} else {
		checks = append(checks, check("memory_record_gone_after_owner_cleanup", false, fmt.Sprintf("err=%v", err)))
	}

	// Lock fencing across TTL expiry: a stale Release from the old token must
	// not remove a lock acquired by a newer run.
	locks := service.NewMemoryRunLock()
	lockID := uuid.New()

	acquired, err := locks.Acquire(context.Background(), lockID, "old-token", 40*time.Millisecond)
	checks = append(checks, check("memory_lock_a_acquired", err == nil && acquired, fmt.Sprintf("acquired=%v err=%v", acquired, err)))

	second, err := locks.Acquire(context.Background(), lockID, "old-token-2", time.Second)
	checks = append(checks, check("memory_lock_duplicate_blocked", err == nil && !second, fmt.Sprintf("acquired=%v err=%v", second, err)))

	time.Sleep(90 * time.Millisecond) // let the short TTL expire

	newAcquired, err := locks.Acquire(context.Background(), lockID, "new-token", time.Second)
	checks = append(checks, check("memory_lock_reacquired_after_ttl", err == nil && newAcquired,
		fmt.Sprintf("acquired=%v err=%v", newAcquired, err)))

	if err := locks.Release(context.Background(), lockID, "old-token"); err != nil {
		checks = append(checks, check("memory_stale_release_no_error", false, err.Error()))
	}

	checks = append(checks, check("memory_stale_release_keeps_new_lock", locks.Held(lockID),
		"old token Release must not delete the new owner's lock"))

	if err := locks.Release(context.Background(), lockID, "new-token"); err != nil {
		checks = append(checks, check("memory_new_release_ok", false, err.Error()))
	}

	checks = append(checks, check("memory_lock_free_after_owner_release", !locks.Held(lockID), "lock released by its current owner"))

	return checks
}

// boundaryRedis runs the same boundary sequence against miniredis using the
// exact production Redis store/lock types and Lua scripts.
func boundaryRedis(ctx context.Context) []Check {
	var checks []Check

	mr, err := miniredis.Run()
	if err != nil {
		return []Check{check("redis_miniredis_start", false, err.Error())}
	}
	defer mr.Close()

	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer client.Close()

	if err := client.Ping(ctx).Err(); err != nil {
		return []Check{check("redis_ping", false, err.Error())}
	}

	cfg := &config.Config{OriginTTL: 5}
	origins := redistore.NewOriginStore(client, cfg)
	locks := redistore.NewRunLock(client)

	id := uuid.New()

	if err := origins.PutRecord(ctx, id, "http://origin-a:8081/playout", "run-A", 5*time.Second); err != nil {
		return []Check{check("redis_put_a", false, err.Error())}
	}

	got, err := origins.Get(ctx, id)
	checks = append(checks, check("redis_a_readable", err == nil && got.Address == "http://origin-a:8081/playout",
		fmt.Sprintf("got=%+v err=%v", got, err)))

	// The canonical routing key is the bare input ID and the owner tag is a
	// companion key; both must carry a real Redis TTL.
	addrTTL := client.PTTL(ctx, id.String()).Val()
	ownerTTL := client.PTTL(ctx, id.String()+":owner").Val()
	checks = append(checks, check("redis_keys_have_ttl", addrTTL > 0 && ownerTTL > 0,
		fmt.Sprintf("addr_pttl=%s owner_pttl=%s", addrTTL, ownerTTL)))

	if err := origins.PutRecord(ctx, id, "http://origin-b:8081/playout", "run-B", 5*time.Second); err != nil {
		checks = append(checks, check("redis_put_b", false, err.Error()))
		return checks
	}

	got, err = origins.Get(ctx, id)
	checks = append(checks, check("redis_b_overwrites_a", err == nil && got.Address == "http://origin-b:8081/playout",
		fmt.Sprintf("got=%+v err=%v", got, err)))

	deleted, err := origins.DeleteRecordOwned(ctx, id, "run-A")
	checks = append(checks, check("redis_old_cleanup_skips_new", err == nil && !deleted,
		fmt.Sprintf("deleted=%v err=%v", deleted, err)))

	got, err = origins.Get(ctx, id)
	checks = append(checks, check("redis_b_survives_old_cleanup", err == nil && got.Address == "http://origin-b:8081/playout",
		fmt.Sprintf("got=%+v err=%v", got, err)))

	// The old run's token must not even be able to remove the companion keys
	// directly: after the skipped delete both keys still exist.
	existsAddr := client.Exists(ctx, id.String()).Val()
	existsOwner := client.Exists(ctx, id.String()+":owner").Val()
	checks = append(checks, check("redis_both_keys_still_present", existsAddr == 1 && existsOwner == 1,
		fmt.Sprintf("addr_exists=%d owner_exists=%d", existsAddr, existsOwner)))

	deleted, err = origins.DeleteRecordOwned(ctx, id, "run-B")
	checks = append(checks, check("redis_new_owner_cleanup_ok", err == nil && deleted,
		fmt.Sprintf("deleted=%v err=%v", deleted, err)))

	existsAddr = client.Exists(ctx, id.String()).Val()
	existsOwner = client.Exists(ctx, id.String()+":owner").Val()
	checks = append(checks, check("redis_both_keys_removed", existsAddr == 0 && existsOwner == 0,
		fmt.Sprintf("addr_exists=%d owner_exists=%d", existsAddr, existsOwner)))

	// Redis lock CAS boundary.
	lockID := uuid.New()

	acquired, err := locks.Acquire(ctx, lockID, "redis-old", 40*time.Millisecond)
	checks = append(checks, check("redis_lock_a_acquired", err == nil && acquired, fmt.Sprintf("acquired=%v err=%v", acquired, err)))

	blocked, err := locks.Acquire(ctx, lockID, "redis-other", time.Second)
	checks = append(checks, check("redis_lock_duplicate_blocked", err == nil && !blocked, fmt.Sprintf("acquired=%v err=%v", blocked, err)))

	// miniredis drives TTL expiry through its own clock; FastForward is the
	// deterministic equivalent of waiting for the 40ms PX TTL on real Redis.
	mr.FastForward(100 * time.Millisecond)

	newAcquired, err := locks.Acquire(ctx, lockID, "redis-new", time.Second)
	checks = append(checks, check("redis_lock_reacquired_after_ttl", err == nil && newAcquired,
		fmt.Sprintf("acquired=%v err=%v", newAcquired, err)))

	if err := locks.Release(ctx, lockID, "redis-old"); err != nil {
		checks = append(checks, check("redis_stale_release_error", false, err.Error()))
	}

	stillHeld := client.Get(ctx, "packaging:run-lock:"+lockID.String()).Val() == "redis-new"
	checks = append(checks, check("redis_stale_release_keeps_new_lock", stillHeld,
		"Lua CAS release with old token must leave the new token's lock"))

	if err := locks.Release(ctx, lockID, "redis-new"); err != nil {
		checks = append(checks, check("redis_new_release_error", false, err.Error()))
	}

	missing := client.Get(ctx, "packaging:run-lock:"+lockID.String()).Err()
	checks = append(checks, check("redis_lock_gone_after_owner_release", missing == redis.Nil, fmt.Sprintf("get_err=%v", missing)))

	return checks
}

// gateExecutor blocks Execute until release is closed, letting the scenario
// interleave a newer origin write while a run is mid-command.
type gateExecutor struct {
	started chan struct{}
	release chan struct{}
	count   atomic.Int32
	once    sync.Once
}

func newGateExecutor() *gateExecutor {
	return &gateExecutor{started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gateExecutor) Execute(_ context.Context, _ service.StreamPayload) error {
	g.count.Add(1)
	g.once.Do(func() { close(g.started) })
	<-g.release
	return nil
}

func (g *gateExecutor) waitStarted(ctx context.Context) bool {
	select {
	case <-g.started:
		return true
	case <-ctx.Done():
		return false
	case <-time.After(5 * time.Second):
		return false
	}
}

func (g *gateExecutor) releaseNow() { close(g.release) }

// boundaryChain drives the real HTTP trigger + runner chain with the gate
// executor and performs the dangerous interleaving.
func boundaryChain(ctx context.Context, opts Options) []Check {
	var checks []Check

	gate := newGateExecutor()

	h, err := NewHarness(ctx, opts, WithExecutor(gate))
	if err != nil {
		return []Check{check("chain_harness", false, err.Error())}
	}
	defer h.Close()

	trigger := h.Trigger(ctx, h.InputID)
	if trigger.err != nil || trigger.status < 200 || trigger.status >= 300 {
		return []Check{check("chain_trigger", false, fmt.Sprintf("status=%d err=%v body=%s", trigger.status, trigger.err, trigger.rawBody))}
	}

	runA := trigger.resp.Data.RunID
	checks = append(checks, check("chain_run_a_accepted", trigger.resp.Data.Accepted && runA != "",
		fmt.Sprintf("status=%d run=%s", trigger.status, runA)))

	if !gate.waitStarted(ctx) {
		return append(checks, check("chain_command_started", false, "gate executor never started"))
	}

	// The origin record of run A is present and owned by A.
	addr, token, _, exists := h.Origins.Inspect(h.InputID)
	checks = append(checks, check("chain_run_a_origin_present", exists && token == runA && addr == h.Cfg.OriginBaseURL,
		fmt.Sprintf("addr=%s token=%s exists=%v", addr, token, exists)))

	// Simulate a subsequent run B writing its fresh address while A is still
	// executing (the exact race the boundary requirement describes).
	const originB = "http://worker-b:8081/playout"
	const runB = "run-B-fencing-token"

	if err := h.Origins.PutRecord(ctx, h.InputID, originB, runB, 30*time.Second); err != nil {
		checks = append(checks, check("chain_inject_b", false, err.Error()))
		gate.releaseNow()
		return checks
	}

	// Let A finish; its deferred cleanup runs token CAS with runA.
	gate.releaseNow()

	if !h.WaitProcessed(ctx, 1, 10*time.Second) {
		checks = append(checks, check("chain_run_a_finishes", false, "timeout waiting for run A"))
		return checks
	}

	addr, token, _, exists = h.Origins.Inspect(h.InputID)
	checks = append(checks, check("chain_a_cleanup_preserves_b", exists && addr == originB && token == runB,
		fmt.Sprintf("after A cleanup: addr=%s token=%s exists=%v", addr, token, exists)))

	snap := h.Metrics.Snapshot()
	checks = append(checks, check("chain_reported_foreign_cleanup",
		snap.OriginCleanupsForeign >= 1 && snap.OriginCleanupsOwned == 0,
		fmt.Sprintf("owned=%d foreign=%d", snap.OriginCleanupsOwned, snap.OriginCleanupsForeign)))

	checks = append(checks, check("chain_lock_a_released", !h.Locks.Held(h.InputID),
		"run A released its lock via token CAS"))

	// B's own lifecycle would clean its record; do that through the same API.
	deleted, err := h.Origins.DeleteRecordOwned(ctx, h.InputID, runB)
	checks = append(checks, check("chain_b_cleanup", err == nil && deleted, fmt.Sprintf("deleted=%v err=%v", deleted, err)))

	return checks
}
