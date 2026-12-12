// Command background-task-demo is a repeatable, dependency-light local
// verification sample for the background task lifecycle contract implemented
// in github.com/joakimcarlsson/ai/agent.TaskManager.
//
// It exercises the five required paths end to end and exits non-zero if any
// invariant is violated:
//
//  1. normal completion      -> one immutable completed terminal state + result
//  2. cancellation            -> cancelled terminal state; repeated cancel safe
//  3. wait timeout           -> timeout ends only the wait; task still completes
//  4. panic                  -> recovered into a readable failed terminal state
//  5. parent cleanup         -> CancelAll+WaitAll (Shutdown) reclaims all workers
//
// Run it from the repository root (go.work is used):
//
//	go run ./tests/cmd/background-task-demo
//
// or from the tests module directory:
//
//	cd tests && go run ./cmd/background-task-demo
package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/joakimcarlsson/ai/agent"
)

type checker struct {
	failures int
}

func (c *checker) ok(cond bool, format string, args ...any) {
	if cond {
		fmt.Printf("  [PASS] "+format+"\n", args...)
		return
	}
	c.failures++
	fmt.Printf("  [FAIL] "+format+"\n", args...)
}

func waitTerminal(
	c *checker,
	tm *agent.TaskManager,
	id string,
	timeout time.Duration,
) *agent.BackgroundTask {
	bt, err := tm.GetResult(context.Background(), id, true, timeout)
	if err != nil {
		c.ok(false, "GetResult(%s) wait error: %v", id, err)
		return nil
	}
	if bt.Status == agent.TaskRunning {
		c.ok(false, "task %s stayed running after %v", id, timeout)
	}
	return bt
}

func main() {
	fmt.Println("=== Background task lifecycle verification (five paths) ===")
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "demo aborted: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	c := &checker{}

	// Path 1: normal completion -------------------------------------------
	fmt.Println("\n[1/5] Normal completion")
	{
		tm := agent.NewTaskManager()
		var stops atomic.Int64
		tm.SetHooks(agent.Hooks{
			OnSubagentStop: func(context.Context, agent.SubagentEventContext) {
				stops.Add(1)
			},
		})

		id := tm.Submit(ctx, "demo-normal", func(context.Context) (string, error) {
			return "the-answer", nil
		})
		bt := waitTerminal(c, tm, id, 5*time.Second)
		if bt != nil {
			c.ok(bt.Status == agent.TaskCompleted, "terminal status = completed (got %s)", bt.Status)
			c.ok(bt.Result == "the-answer", "completed task carries result %q (got %q)", "the-answer", bt.Result)
			c.ok(bt.Error == "", "completed task has no error (got %q)", bt.Error)
		}
		c.ok(stops.Load() == 1, "completion callback fired exactly once (got %d)", stops.Load())

		// Cancelling a finished task must be a no-op.
		c.ok(tm.Stop(id) == nil, "Stop on completed task returns nil")
		again, _ := tm.GetResult(ctx, id, false, 0)
		c.ok(again.Status == agent.TaskCompleted && again.Result == "the-answer",
			"terminal state unchanged after Stop (got %s/%q)", again.Status, again.Result)
		tm.Shutdown()
	}

	// Path 2: cancellation + idempotency ----------------------------------
	fmt.Println("\n[2/5] Cancellation and repeated cancel")
	{
		tm := agent.NewTaskManager()
		started := make(chan struct{})
		release := make(chan struct{})
		id := tm.Submit(ctx, "demo-cancel", func(taskCtx context.Context) (string, error) {
			close(started)
			select {
			case <-release:
				return "late-success", nil
			case <-taskCtx.Done():
				return "", taskCtx.Err()
			}
		})
		<-started

		c.ok(tm.Stop(id) == nil, "first Stop returns nil")
		bt := waitTerminal(c, tm, id, 5*time.Second)
		if bt != nil {
			c.ok(bt.Status == agent.TaskCancelled, "terminal status = cancelled (got %s)", bt.Status)
			c.ok(bt.Result == "", "cancelled task carries no success result (got %q)", bt.Result)
			c.ok(strings.Contains(bt.Error, "cancelled"), "cancelled task has readable reason (got %q)", bt.Error)
			endedAt := bt.EndedAt

			for i := 0; i < 5; i++ {
				if err := tm.Stop(id); err != nil {
					c.ok(false, "duplicate Stop #%d error: %v", i+1, err)
				}
			}
			tm.CancelAll()
			tm.WaitAll()

			again, _ := tm.GetResult(ctx, id, false, 0)
			c.ok(again.Status == agent.TaskCancelled, "repeated cancel keeps status cancelled (got %s)", again.Status)
			c.ok(again.EndedAt.Equal(endedAt), "terminal timestamp not rewritten")
		}
		c.ok(tm.Stop("missing-task") != nil, "Stop on unknown ID returns an error")
		close(release)
		tm.Shutdown()
	}

	// Path 3: wait timeout only ends the wait -----------------------------
	fmt.Println("\n[3/5] Wait timeout does not fail the task")
	{
		tm := agent.NewTaskManager()
		proceed := make(chan struct{})
		id := tm.Submit(ctx, "demo-timeout", func(taskCtx context.Context) (string, error) {
			select {
			case <-proceed:
				return "finished-after-timeout", nil
			case <-taskCtx.Done():
				return "", taskCtx.Err()
			}
		})

		start := time.Now()
		snap, err := tm.GetResult(ctx, id, true, 25*time.Millisecond)
		elapsed := time.Since(start)
		c.ok(err == nil, "timed-out wait returns nil error (got %v)", err)
		c.ok(snap != nil && snap.Status == agent.TaskRunning,
			"wait timeout observes still-running task (got %v)", snap)
		c.ok(elapsed < time.Second, "timeout wait returned promptly (took %v)", elapsed)

		close(proceed)
		bt := waitTerminal(c, tm, id, 5*time.Second)
		if bt != nil {
			c.ok(bt.Status == agent.TaskCompleted && bt.Result == "finished-after-timeout",
				"task still completes after wait timeout (got %s/%q)", bt.Status, bt.Result)
		}
		tm.Shutdown()
	}

	// Path 4: panic -> failed terminal ------------------------------------
	fmt.Println("\n[4/5] Panic is recovered into a failed state")
	{
		tm := agent.NewTaskManager()
		id := tm.Submit(ctx, "demo-panic", func(context.Context) (string, error) {
			panic("demo intentional panic boom")
		})
		bt := waitTerminal(c, tm, id, 5*time.Second)
		if bt != nil {
			c.ok(bt.Status == agent.TaskFailed, "panic task status = failed (got %s)", bt.Status)
			c.ok(strings.Contains(bt.Error, "panic") && strings.Contains(bt.Error, "boom"),
				"panic error is readable (got %q)", truncate(bt.Error, 120))
		}

		// The process survived: a sibling task on the same manager completes.
		id2 := tm.Submit(ctx, "demo-after-panic", func(context.Context) (string, error) {
			return "survived", nil
		})
		bt2 := waitTerminal(c, tm, id2, 5*time.Second)
		c.ok(bt2 != nil && bt2.Status == agent.TaskCompleted && bt2.Result == "survived",
			"manager keeps working after panic (got %v)", bt2)

		done := make(chan struct{})
		go func() { tm.Shutdown(); close(done) }()
		select {
		case <-done:
			c.ok(tm.ActiveCount() == 0, "Shutdown reclaimed all workers (active=%d)", tm.ActiveCount())
		case <-time.After(3 * time.Second):
			c.ok(false, "Shutdown hung after panic")
		}
	}

	// Path 5: parent cleanup cancels and reclaims --------------------------
	fmt.Println("\n[5/5] Parent cleanup (cancel all + wait)")
	{
		tm := agent.NewTaskManager()
		const n = 32
		ids := make([]string, n)
		for i := 0; i < n; i++ {
			i := i
			ids[i] = tm.Submit(ctx, fmt.Sprintf("demo-cleanup-%d", i),
				func(taskCtx context.Context) (string, error) {
					<-taskCtx.Done()
					return "", taskCtx.Err()
				})
		}

		start := time.Now()
		tm.Shutdown()
		cleanup := time.Since(start)
		c.ok(cleanup < 2*time.Second, "cleanup of %d tasks returned in %v (<2s)", n, cleanup)
		c.ok(tm.ActiveCount() == 0, "no worker goroutines remain (active=%d)", tm.ActiveCount())

		allCancelled := true
		for _, id := range ids {
			bt, err := tm.GetResult(ctx, id, false, 0)
			if err != nil || bt.Status != agent.TaskCancelled || bt.Result != "" {
				allCancelled = false
				break
			}
		}
		c.ok(allCancelled, "every cleaned-up task is cancelled with no success result")

		// State must freeze after cleanup.
		before := snapshotFingerprint(tm)
		time.Sleep(60 * time.Millisecond)
		after := snapshotFingerprint(tm)
		c.ok(before == after, "snapshots are identical after cleanup (no late state changes)")
		tm.Shutdown() // idempotent
	}

	fmt.Println()
	if c.failures > 0 {
		return fmt.Errorf("%d verification check(s) failed", c.failures)
	}
	fmt.Println("ALL FIVE BACKGROUND-TASK PATHS VERIFIED")
	return nil
}

// snapshotFingerprint renders the full terminal state of every task so the demo
// can detect any state change after cleanup.
func snapshotFingerprint(tm *agent.TaskManager) string {
	var b strings.Builder
	for _, bt := range tm.ListAll() {
		fmt.Fprintf(&b, "%s|%s|%s|%s|%d;", bt.ID, bt.Status, bt.Result, bt.Error, bt.EndedAt.UnixNano())
	}
	return b.String()
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
