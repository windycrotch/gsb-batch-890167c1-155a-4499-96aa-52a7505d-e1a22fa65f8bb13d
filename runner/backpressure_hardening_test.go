//go:build unit

package runner

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hugolhafner/go-streams/kafka"
	mockkafka "github.com/hugolhafner/go-streams/kafka/mock"
	"github.com/hugolhafner/go-streams/logger"
	streamsotel "github.com/hugolhafner/go-streams/otel"
	"github.com/hugolhafner/go-streams/processor"
	"github.com/hugolhafner/go-streams/processor/builtins"
	"github.com/hugolhafner/go-streams/serde"
	"github.com/hugolhafner/go-streams/task"
	"github.com/hugolhafner/go-streams/topology"
	"github.com/stretchr/testify/require"
)

// hardeningMapTopology builds an input -> map(fn) -> output topology with
// plain string serde. It is self-contained so this file does not depend on
// helpers defined in other test files.
func hardeningMapTopology(fn func(context.Context, string, string) (string, string, error)) *topology.Topology {
	topo := topology.New()
	topo.AddSource(
		"source", "input",
		serde.ToUntypedDeserialser(serde.String()),
		serde.ToUntypedDeserialser(serde.String()),
	)
	var supplier processor.Supplier[string, string, string, string] = func() processor.Processor[string, string, string, string] {
		return builtins.NewMapProcessor(fn)
	}
	topo.AddProcessor("proc", supplier.ToUntyped(), "source")
	topo.AddSink(
		"sink", "output",
		serde.ToUntypedSerialiser(serde.String()),
		serde.ToUntypedSerialiser(serde.String()),
		"proc",
	)
	return topo
}

type hardeningHarness struct {
	t       *testing.T
	client  *mockkafka.Client
	runner  *PartitionedRunner
	ctx     context.Context
	cancel  context.CancelFunc
	runErr  chan error
	factory task.Factory
}

func hardeningStart(
	t *testing.T,
	topo *topology.Topology,
	client *mockkafka.Client,
	runCtx context.Context,
	opts ...PartitionedOption,
) *hardeningHarness {
	t.Helper()

	factory, err := task.NewTopologyTaskFactory(topo, logger.NewNoopLogger())
	require.NoError(t, err)

	rf := NewPartitionedRunner(append([]PartitionedOption{WithLogger(logger.NewNoopLogger())}, opts...)...)
	r, err := rf(topo, factory, client, client, streamsotel.Noop())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(runCtx)
	h := &hardeningHarness{
		t:       t,
		client:  client,
		runner:  r.(*PartitionedRunner),
		ctx:     ctx,
		cancel:  cancel,
		runErr:  make(chan error, 1),
		factory: factory,
	}
	go func() {
		h.runErr <- r.Run(ctx)
	}()

	require.Eventually(t, func() bool {
		return len(client.Subscriptions()) > 0
	}, 3*time.Second, 10*time.Millisecond, "runner should subscribe")

	return h
}

func (h *hardeningHarness) stop() {
	h.t.Helper()
	h.cancel()
	select {
	case err := <-h.runErr:
		require.NoError(h.t, err)
	case <-time.After(10 * time.Second):
		h.t.Fatal("timeout waiting for runner to stop")
	}
}

func hardeningTP(p int32) kafka.TopicPartition {
	return kafka.TopicPartition{Topic: "input", Partition: p}
}

// hardeningProducedKeys returns the set of produced output keys.
func hardeningProducedKeys(client *mockkafka.Client) map[string]int {
	counts := make(map[string]int)
	for _, rec := range client.ProducedRecords() {
		counts[string(rec.Key)]++
	}
	return counts
}

// TestHardening_RevokeDrainsPendingRecords verifies H2: when a partition is
// revoked while backpressure buffers records in pendingRecords, every
// buffered record is explicitly disposed (processed to completion here) and
// the committed offset advances past them; nothing is silently dropped.
func TestHardening_RevokeDrainsPendingRecords(t *testing.T) {
	const n = 12
	tp := hardeningTP(0)

	gate := make(chan struct{})
	var blockOnce sync.Once
	blockStarted := make(chan struct{})

	topo := hardeningMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		if k == "block" {
			blockOnce.Do(func() { close(blockStarted) })
			select {
			case <-gate:
			case <-ctx.Done():
				return k, v, ctx.Err()
			}
		}
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(50))
	records := []kafka.ConsumerRecord{mockkafka.SimpleRecord("block", "v0")}
	for i := 1; i < n; i++ {
		records = append(records, mockkafka.SimpleRecord(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)))
	}
	client.AddRecords("input", 0, records...)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	h := hardeningStart(
		t, topo, client, ctx,
		WithChannelBufferSize(2),
		WithResumeThreshold(0.5),
		WithWorkerShutdownTimeout(3*time.Second),
	)
	defer h.cancel()

	// Wait until the first record is in flight and backpressure has created
	// a non-empty pending buffer.
	select {
	case <-blockStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("block record never started processing")
	}
	require.Eventually(t, func() bool {
		return len(h.runner.PendingDepths()) > 0
	}, 3*time.Second, 10*time.Millisecond, "pending buffer should exist before revoke")

	// Release the blocked worker shortly AFTER the revoke callback has
	// entered its drain path, so the revocation genuinely has to dispose the
	// backlog rather than the worker racing through it first.
	go func() {
		time.Sleep(150 * time.Millisecond)
		close(gate)
	}()

	// TriggerRevoke invokes OnRevoked synchronously; with correct disposal it
	// only returns after all buffered/queued records have been drained.
	client.TriggerRevoke([]kafka.TopicPartition{tp})

	require.Eventually(t, func() bool {
		return len(h.runner.PendingDepths()) == 0 &&
			len(h.runner.PausedPartitions()) == 0 &&
			h.runner.WorkerCount() == 0
	}, 3*time.Second, 10*time.Millisecond, "revoke should clear runner bookkeeping and remove the worker")

	// Every record must have been processed exactly once — no silent loss.
	require.Eventually(t, func() bool {
		return len(client.ProducedRecords()) == n
	}, 3*time.Second, 10*time.Millisecond,
		"all %d records (including pending backlog) must be disposed on revoke, got %d",
		n, len(client.ProducedRecords()))

	keys := hardeningProducedKeys(client)
	require.Len(t, keys, n, "all distinct keys should be produced")
	for i := 0; i < n; i++ {
		key := "block"
		if i > 0 {
			key = fmt.Sprintf("k%d", i)
		}
		require.Equal(t, 1, keys[key], "key %s must be processed exactly once", key)
	}

	// Revoke commits marked offsets; the committed offset must cover all n.
	committed, ok := client.CommittedOffset(tp)
	require.True(t, ok, "offsets should be committed on revoke")
	require.Equal(t, int64(n), committed.Offset, "commit must advance past all drained records")

	h.stop()
}

// TestHardening_ShutdownDrainsPendingWithinBudget verifies H3 and the 5s
// shutdown budget: pending records are handed to the worker and drained
// during shutdown instead of being discarded, and Run returns promptly.
func TestHardening_ShutdownDrainsPendingWithinBudget(t *testing.T) {
	const n = 60

	var processed atomic.Int32
	topo := hardeningMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		time.Sleep(time.Millisecond)
		processed.Add(1)
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(100))
	for i := 0; i < n; i++ {
		client.AddRecords("input", 0, mockkafka.SimpleRecord(fmt.Sprintf("k%02d", i), "v"))
	}

	ctx, cancel := context.WithCancel(context.Background())
	h := hardeningStart(
		t, topo, client, ctx,
		WithChannelBufferSize(8),
		WithResumeThreshold(0.5),
		WithWorkerShutdownTimeout(5*time.Second),
		WithDrainTimeout(5*time.Second),
	)

	require.Eventually(t, func() bool {
		return processed.Load() >= 3
	}, 3*time.Second, 10*time.Millisecond, "processing should start")

	// Give the poll loop a moment to build the pending backlog.
	require.Eventually(t, func() bool {
		return len(h.runner.PendingDepths()) > 0
	}, 3*time.Second, 10*time.Millisecond, "pending backlog should build under load")

	shutdownStart := time.Now()
	cancel()

	select {
	case err := <-h.runErr:
		elapsed := time.Since(shutdownStart)
		require.NoError(t, err)
		require.Less(t, elapsed, 5*time.Second, "shutdown must complete within the 5s budget, took %v", elapsed)
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for runner to stop")
	}

	// All records — including those that were only in the pending buffer at
	// cancel time — must be completed (or left uncommitted for redelivery;
	// with the mock and ordered drain we require completion here).
	require.Equal(t, int32(n), processed.Load(), "every record should be processed during shutdown drain")
	require.Len(t, client.ProducedRecords(), n, "all records should be produced after shutdown")

	keys := hardeningProducedKeys(client)
	require.Len(t, keys, n, "no duplicate or missing keys after shutdown")
	for k, count := range keys {
		require.Equal(t, 1, count, "key %s processed %d times", k, count)
	}
}

// TestHardening_RevokeReassignSameInstanceContinues verifies the rebalance
// loop: after revoke drains and commits the partition, reassigning the same
// topic-partition to this runner creates a fresh worker that consumes new
// records without reprocessing committed ones.
func TestHardening_RevokeReassignSameInstanceContinues(t *testing.T) {
	const oldN = 8
	tp := hardeningTP(0)

	gate := make(chan struct{})
	var blockOnce sync.Once
	blockStarted := make(chan struct{})
	topo := hardeningMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		if k == "block" {
			blockOnce.Do(func() { close(blockStarted) })
			<-gate
			return k, v, nil
		}
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(50))
	recs := []kafka.ConsumerRecord{mockkafka.SimpleRecord("block", "v0")}
	for i := 1; i < oldN; i++ {
		recs = append(recs, mockkafka.SimpleRecord(fmt.Sprintf("old%d", i), "v"))
	}
	client.AddRecords("input", 0, recs...)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h := hardeningStart(t, topo, client, ctx,
		WithChannelBufferSize(2), WithWorkerShutdownTimeout(3*time.Second))
	defer h.cancel()

	<-blockStarted
	require.Eventually(t, func() bool { return len(h.runner.PendingDepths()) > 0 },
		3*time.Second, 10*time.Millisecond)

	go func() { time.Sleep(100 * time.Millisecond); close(gate) }()
	client.TriggerRevoke([]kafka.TopicPartition{tp})

	require.Eventually(t, func() bool { return h.runner.WorkerCount() == 0 },
		3*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool { return len(client.ProducedRecords()) == oldN },
		3*time.Second, 10*time.Millisecond, "old generation must be fully drained")

	// Reassign the same partition to the same runner instance.
	client.TriggerAssign([]kafka.TopicPartition{tp})
	require.Eventually(t, func() bool { return h.runner.WorkerCount() == 1 },
		3*time.Second, 10*time.Millisecond, "fresh worker should be created on reassignment")

	// New records arrive after the committed offset.
	const newN = 5
	newRecs := make([]kafka.ConsumerRecord, 0, newN)
	for i := 0; i < newN; i++ {
		newRecs = append(newRecs, mockkafka.SimpleRecord(fmt.Sprintf("new%d", i), "v"))
	}
	client.AddRecords("input", 0, newRecs...)

	require.Eventually(t, func() bool {
		return len(client.ProducedRecords()) == oldN+newN
	}, 5*time.Second, 10*time.Millisecond, "reassigned partition must continue consuming")

	keys := hardeningProducedKeys(client)
	require.Len(t, keys, oldN+newN, "all old and new keys should be distinct and processed once")
	for k, c := range keys {
		require.Equal(t, 1, c, "key %s must not be duplicated after reassignment", k)
	}

	h.stop()
}

// TestHardening_ResumeWithinOneSecond measures the resume latency contract:
// once the worker queue reaches the resume watermark (with pending flushed),
// the partition must leave the paused set within 1 second.
func TestHardening_ResumeWithinOneSecond(t *testing.T) {
	const n = 10
	release := make(chan struct{})
	topo := hardeningMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		select {
		case <-release:
		case <-ctx.Done():
			return k, v, ctx.Err()
		}
		return k, v, nil
	})

	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(20))
	for i := 0; i < n; i++ {
		client.AddRecords("input", 0, mockkafka.SimpleRecord(fmt.Sprintf("k%d", i), "v"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	h := hardeningStart(t, topo, client, ctx,
		WithChannelBufferSize(4), WithResumeThreshold(0.5))
	defer h.cancel()

	tp := hardeningTP(0)
	require.Eventually(t, func() bool { return len(h.runner.PausedPartitions()) == 1 },
		3*time.Second, 10*time.Millisecond, "partition should pause under backpressure")

	// Five completions drain the in-flight record and fill the queue with the
	// pending backlog (see TestPartitionedRunner_ResumeOnlyBelowWatermark).
	for i := 0; i < 5; i++ {
		release <- struct{}{}
	}
	require.Eventually(t, func() bool { return len(h.runner.PendingDepths()) == 0 },
		3*time.Second, 10*time.Millisecond, "pending should flush into the queue")
	require.Greater(t, h.runner.WorkerQueueDepths()[tp], 2,
		"queue should still be above the watermark before the final drains")

	// Two more completions bring the queue to the watermark; measure how fast
	// the state machine resumes.
	start := time.Now()
	release <- struct{}{}
	release <- struct{}{}

	require.Eventually(t, func() bool {
		return len(h.runner.PausedPartitions()) == 0
	}, time.Second, 5*time.Millisecond, "partition must resume within 1s of reaching the watermark")
	resumeLatency := time.Since(start)
	t.Logf("Resume latency after watermark reached: %v", resumeLatency)
	require.Less(t, resumeLatency, time.Second, "resume latency %v exceeds 1s", resumeLatency)

	close(release)
	require.Eventually(t, func() bool { return len(client.ProducedRecords()) == n },
		3*time.Second, 10*time.Millisecond, "all records should be processed")

	h.stop()
}

// TestHardening_SustainedLoadDefaultBudget checks the literal performance
// contract with the runner's DEFAULT settings: 300 records, 1ms processing
// each, must finish within 3s with at most 25 pause events.
func TestHardening_SustainedLoadDefaultBudget(t *testing.T) {
	const n = 300

	topo := hardeningMapTopology(func(ctx context.Context, k, v string) (string, string, error) {
		time.Sleep(time.Millisecond)
		return k, v, nil
	})

	// Small poll batches exercise the pause/resume cycle across batch boundaries.
	client := mockkafka.NewClient(mockkafka.WithMaxPollRecords(20))
	for i := 0; i < n; i++ {
		client.AddRecords("input", 0, mockkafka.SimpleRecord(fmt.Sprintf("k%03d", i), "v"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	start := time.Now()
	h := hardeningStart(t, topo, client, ctx)
	defer h.cancel()

	require.Eventually(t, func() bool {
		return len(client.ProducedRecords()) == n
	}, 5*time.Second, 10*time.Millisecond, "all 300 records must be processed")

	elapsed := time.Since(start)
	pauses := client.PauseEventCount(hardeningTP(0))
	t.Logf("300x1ms default-config total time: %v, pause events: %d", elapsed, pauses)

	require.Less(t, elapsed, 3*time.Second, "total processing time %v exceeds the 3s budget", elapsed)
	require.LessOrEqual(t, pauses, 25, "pause events %d exceed the 25 budget", pauses)
	require.Empty(t, h.runner.PausedPartitions(), "partition should not remain paused after the load drains")

	h.stop()
}
