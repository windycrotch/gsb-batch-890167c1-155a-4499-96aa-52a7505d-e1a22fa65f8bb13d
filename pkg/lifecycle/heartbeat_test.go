package lifecycle_test

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/Glimesh/waveguide/pkg/lifecycle"
)

// Heartbeat failures funnel through the same reaping path as an external
// stop: after HeartbeatFailureLimit consecutive failed rounds the channel
// converges to ErrChannelNotFound with no further traffic.
func TestHeartbeatFailureTriggersSameReapPath(t *testing.T) {
	cfg := testConfig()
	cfg.HeartbeatInterval = 15 * time.Millisecond
	cfg.HeartbeatFailureLimit = 3
	mgr, _, svc, orch := newHarness(t, cfg)
	ctx := context.Background()
	const channel lifecycle.ChannelID = 4100

	session, err := mgr.Start(ctx, channel, goodKey(channel))
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	streamID := session.StreamID

	// Every metadata + orchestrator heartbeat fails until the limit trips.
	svc.SetFailMetadata(true)
	orch.SetFailHeartbeat(true)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := mgr.Get(channel); errors.Is(err, lifecycle.ErrChannelNotFound) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
		t.Fatalf("channel not reaped after heartbeat failures: %v", err)
	}
	if !orch.Retracted(channel) {
		t.Error("self-reap did not retract from orchestrator")
	}
	if !svc.Ended(streamID) {
		t.Error("self-reap did not end the stream on the business service")
	}
	if got := session.StopReason(); got != "heartbeat-failure-limit" {
		t.Errorf("stop reason = %q, want heartbeat-failure-limit", got)
	}

	// A transient failure under the limit recovers instead of reaping.
	svc.SetFailMetadata(false)
	orch.SetFailHeartbeat(false)
	cfg2 := testConfig()
	cfg2.HeartbeatInterval = 15 * time.Millisecond
	cfg2.HeartbeatFailureLimit = 3
	mgr2, _, svc2, orch2 := newHarness(t, cfg2)
	const channel2 lifecycle.ChannelID = 4101
	// Configure the transient faults before any heartbeat goroutine can
	// observe the doubles.
	orch2.HeartbeatFailUntil = 2 // two failures, then recovery
	svc2.MetadataFailUntil = 2
	if _, err := mgr2.Start(ctx, channel2, goodKey(channel2)); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if _, err := mgr2.Get(channel2); err != nil {
		t.Fatalf("channel reaped despite recovering heartbeats: %v", err)
	}
	if err := mgr2.Stop(channel2, "cleanup"); err != nil {
		t.Fatalf("cleanup Stop failed: %v", err)
	}
}

// All three stop triggers must converge on identical terminal state. This is
// a table-driven check of the single-reaping-path invariant.
func TestAllStopTriggersConverge(t *testing.T) {
	triggers := []struct {
		name   string
		reason string
	}{
		{"stream interruption", "stream-interrupted"},
		{"external stop", "external-stop"},
		{"service shutdown", "service-shutdown"},
	}

	for _, trig := range triggers {
		t.Run(trig.name, func(t *testing.T) {
			mgr, _, svc, orch := newHarness(t, testConfig())
			ctx := context.Background()
			const channel lifecycle.ChannelID = 4200
			session, err := mgr.Start(ctx, channel, goodKey(channel))
			if err != nil {
				t.Fatalf("Start failed: %v", err)
			}

			switch trig.reason {
			case "service-shutdown":
				if err := mgr.Shutdown(ctx); err != nil {
					t.Fatalf("Shutdown failed: %v", err)
				}
			default:
				if err := mgr.Stop(channel, trig.reason); err != nil {
					t.Fatalf("Stop failed: %v", err)
				}
			}

			if _, err := mgr.Get(channel); !errors.Is(err, lifecycle.ErrChannelNotFound) {
				t.Errorf("Get = %v, want not found", err)
			}
			if !orch.Retracted(channel) {
				t.Error("orchestrator not retracted")
			}
			if !svc.Ended(session.StreamID) {
				t.Error("stream not ended on business service")
			}
			if session.State() != "reaped" {
				t.Errorf("state = %q, want reaped", session.State())
			}
		})
	}
}

// Performance budget: 100 channels started and fully reaped must not leave
// goroutines or resident memory behind.
func TestNoGoroutineLeakAfterMassReap(t *testing.T) {
	cfg := testConfig()
	cfg.HeartbeatInterval = 20 * time.Millisecond
	cfg.ShutdownTimeout = 5 * time.Second
	mgr, _, _, _ := newHarness(t, cfg)
	ctx := context.Background()
	const n = 100

	// Settle runtime background goroutines, then take the baseline.
	time.Sleep(200 * time.Millisecond)
	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()
	var baseStats runtime.MemStats
	runtime.ReadMemStats(&baseStats)

	for i := 0; i < n; i++ {
		ch := lifecycle.ChannelID(5000 + i)
		if _, err := mgr.Start(ctx, ch, goodKey(ch)); err != nil {
			t.Fatalf("Start %d failed: %v", i, err)
		}
	}
	time.Sleep(100 * time.Millisecond) // let every heartbeat loop tick
	if got := runtime.NumGoroutine(); got <= baseGoroutines {
		t.Errorf("expected goroutines to grow while %d sessions active, base=%d now=%d", n, baseGoroutines, got)
	}

	if err := mgr.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	// Give detached helper goroutines (context watchers) time to drain.
	deadline := time.Now().Add(3 * time.Second)
	var nowGoroutines int
	for time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
		runtime.GC()
		nowGoroutines = runtime.NumGoroutine()
		if abs(nowGoroutines-baseGoroutines) <= 10 {
			break
		}
	}
	if diff := nowGoroutines - baseGoroutines; abs(diff) > 10 {
		t.Errorf("goroutine drift = %d (base=%d now=%d), budget is +/-10", diff, baseGoroutines, nowGoroutines)
	} else {
		t.Logf("goroutines base=%d after-reap=%d (drift %d)", baseGoroutines, nowGoroutines, nowGoroutines-baseGoroutines)
	}

	var afterStats runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&afterStats)
	growthMB := float64(afterStats.HeapAlloc-baseStats.HeapAlloc) / 1024 / 1024
	if growthMB > 32 {
		t.Errorf("resident heap growth = %.2f MB, budget 32 MB (base=%d after=%d)",
			growthMB, baseStats.HeapAlloc, afterStats.HeapAlloc)
	} else {
		t.Logf("heap growth after %d channels reaped = %.3f MB (budget 32 MB)", n, growthMB)
	}
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

// Start latency budget: P95 end-to-end start-to-queryable under 200ms. The
// in-memory doubles make the external calls effectively free; this guards
// against regressions in locking/channel overhead rather than measuring
// network latency.
func TestStartLatencyP95UnderBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("latency test skipped in -short mode")
	}
	mgr, _, _, _ := newHarness(t, testConfig())
	ctx := context.Background()

	const samples = 200
	latencies := make([]time.Duration, samples)
	for i := 0; i < samples; i++ {
		ch := lifecycle.ChannelID(6000 + i)
		start := time.Now()
		if _, err := mgr.Start(ctx, ch, goodKey(ch)); err != nil {
			t.Fatalf("Start %d failed: %v", i, err)
		}
		if _, err := mgr.Get(ch); err != nil {
			t.Fatalf("Get %d failed: %v", i, err)
		}
		latencies[i] = time.Since(start)
		if err := mgr.Stop(ch, "latency-cleanup"); err != nil {
			t.Fatalf("Stop %d failed: %v", i, err)
		}
	}

	// P95 index for 200 samples = element 190 (0-based) of sorted values.
	sorted := append([]time.Duration(nil), latencies...)
	for i := 0; i < len(sorted); i++ {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[j] < sorted[i] {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}
	p95 := sorted[int(float64(samples)*0.95)-1]
	var max, sum time.Duration
	for _, d := range latencies {
		sum += d
		if d > max {
			max = d
		}
	}
	t.Logf("start-to-queryable: p95=%v max=%v avg=%v (budget 200ms)", p95, max, sum/samples)
	if p95 > 200*time.Millisecond {
		t.Errorf("P95 start latency = %v, want <= 200ms", p95)
	}
}
