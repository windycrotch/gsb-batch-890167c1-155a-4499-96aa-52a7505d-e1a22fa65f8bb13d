package reconciler_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/kelseyhightower/envconfig"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/netboxlabs/diode/diode-server/gen/diode/v1/diodepb"
	"github.com/netboxlabs/diode/diode-server/gen/diode/v1/reconcilerpb"
	"github.com/netboxlabs/diode/diode-server/netboxdiodeplugin"
	"github.com/netboxlabs/diode/diode-server/reconciler"
	"github.com/netboxlabs/diode/diode-server/reconciler/mocks"
	reconops "github.com/netboxlabs/diode/diode-server/reconciler/ops"
)

// reliabilityHarness wires a miniredis-backed stream client and a processor
// with the package timing vars shrunk so backoff/reaping is observable in
// tests without multi-second waits.
type reliabilityHarness struct {
	t       *testing.T
	srv     *miniredis.Miniredis
	client  *redis.Client // shared observation client (DB1); do not pass to the processor
	ops     *mocks.IngestionProcessorOps
	metrics *mocks.Metrics
	cfg     reconciler.Config
}

func newReliabilityHarness(t *testing.T) *reliabilityHarness {
	t.Helper()
	srv := miniredis.RunT(t)
	srv.DB(1)

	setupEnv(srv.Addr())
	t.Cleanup(teardownEnv)
	var cfg reconciler.Config
	envconfig.MustProcess("", &cfg)

	client := redis.NewClient(&redis.Options{Addr: srv.Addr(), DB: 1})
	t.Cleanup(func() { _ = client.Close() })

	return &reliabilityHarness{
		t:       t,
		srv:     srv,
		client:  client,
		ops:     mocks.NewIngestionProcessorOps(t),
		metrics: mocks.NewMetrics(t),
		cfg:     cfg,
	}
}

// newProcessor builds a processor with its own Redis client handles so that
// calling Stop (which closes them) does not break the shared observation
// client used by the test for assertions.
func (h *reliabilityHarness) newProcessor() *reconciler.IngestionProcessor {
	h.t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db0 := redis.NewClient(&redis.Options{Addr: h.srv.Addr(), DB: 0})
	stream := redis.NewClient(&redis.Options{Addr: h.srv.Addr(), DB: 1})
	h.t.Cleanup(func() {
		_ = db0.Close()
		_ = stream.Close()
	})
	p, err := reconciler.NewIngestionProcessor(
		context.Background(), logger, h.cfg,
		db0, stream,
		reconciler.DefaultRedisStreamID, reconciler.DefaultRedisConsumerGroup,
		h.ops, h.metrics,
	)
	require.NoError(h.t, err)
	return p
}

func (h *reliabilityHarness) addMessage(t *testing.T, req *diodepb.IngestRequest) string {
	t.Helper()
	reqBytes, err := proto.Marshal(req)
	require.NoError(t, err)
	id, err := h.client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: reconciler.DefaultRedisStreamID,
		Values: map[string]any{
			"request":      string(reqBytes),
			"ingestion_ts": "1720425600",
		},
	}).Result()
	require.NoError(t, err)
	return id
}

func siteRequest(id string) *diodepb.IngestRequest {
	return &diodepb.IngestRequest{
		Id:              id,
		ProducerAppName: "test-app",
		Entities: []*diodepb.Entity{{
			Entity: &diodepb.Entity_Site{Site: &diodepb.Site{Name: "site-" + id}},
		}},
	}
}

func bulkOKResults(logs []*reconcilerpb.IngestionLog) []*reconops.CreateIngestionLogResult {
	results := make([]*reconops.CreateIngestionLogResult, len(logs))
	for i, l := range logs {
		results[i] = &reconops.CreateIngestionLogResult{ID: int32(i + 1), IngestionLog: l}
	}
	return results
}

// withShrunkTiming sets the reliability timing on the harness Config (which
// NewIngestionProcessor applies) so the values survive the constructor's
// applyReliabilityConfig call, and also on the package vars defensively.
// Values are restored on cleanup.
func withShrunkTiming(t *testing.T, h *reliabilityHarness, reap, orphan, block, baseDelay time.Duration) {
	t.Helper()
	prevReap, prevOrphan, prevBlock, prevBase := reconciler.TestReliabilityTimingSnapshot()
	prevCfg := h.cfg
	h.cfg.IngestStreamReapInterval = reap
	h.cfg.IngestStreamOrphanMinIdle = orphan
	h.cfg.IngestStreamReadBlock = block
	h.cfg.IngestStreamRetryBaseDelay = baseDelay
	reconciler.TestSetReliabilityTiming(reap, orphan, block, baseDelay)
	t.Cleanup(func() {
		h.cfg = prevCfg
		reconciler.TestSetReliabilityTiming(prevReap, prevOrphan, prevBlock, prevBase)
	})
}

func allowCommonMetrics(h *reliabilityHarness) {
	h.metrics.On("RecordHandleMessage", mock.Anything, mock.Anything).Return().Maybe()
	h.metrics.On("RecordIngestionLogCreate", mock.Anything, mock.Anything).Return().Maybe()
	h.metrics.On("RecordIngestStreamRetry", mock.Anything, mock.Anything).Return().Maybe()
	h.metrics.On("RecordIngestStreamDeadLetter", mock.Anything, mock.Anything).Return().Maybe()
}

// mockBulkCreate wires the bulk ingestion-log mock to the given function,
// using the Run+Return form (the generated mock does not expose RunAndReturn).
func mockBulkCreate(h *reliabilityHarness, fn func(logs []*reconcilerpb.IngestionLog) ([]*reconops.CreateIngestionLogResult, error)) {
	h.ops.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(func(_ context.Context, logs []*reconcilerpb.IngestionLog, _ [][]byte, _ []string) ([]*reconops.CreateIngestionLogResult, error) {
			return fn(logs)
		}, nil)
}

// mockBulkCreateMaybe is the optional variant for paths where the processor
// may not process any entry during the test window.
func mockBulkCreateMaybe(h *reliabilityHarness, fn func(logs []*reconcilerpb.IngestionLog) ([]*reconops.CreateIngestionLogResult, error)) {
	h.ops.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(func(_ context.Context, logs []*reconcilerpb.IngestionLog, _ [][]byte, _ []string) ([]*reconops.CreateIngestionLogResult, error) {
			return fn(logs)
		}, nil).Maybe()
}

func startProcessor(t *testing.T, p *reconciler.IngestionProcessor) chan error {
	t.Helper()
	startErr := make(chan error, 1)
	go func() { startErr <- p.Start(context.Background()) }()
	return startErr
}

// A transient bulk-write failure must redeliver the entry after the backoff
// floor, then succeed: the entry is never acknowledged on failure and is only
// removed once it has been persisted.
func TestIngestionProcessor_RetryThenSucceeds(t *testing.T) {
	h := newReliabilityHarness(t)
	withShrunkTiming(t, h, 50*time.Millisecond, time.Hour, 50*time.Millisecond, 50*time.Millisecond)

	var attempts atomic.Int64
	h.ops.On("DefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil).Maybe()
	mockBulkCreate(h, func(logs []*reconcilerpb.IngestionLog) ([]*reconops.CreateIngestionLogResult, error) {
		if attempts.Add(1) == 1 {
			return nil, errors.New("connection refused")
		}
		return bulkOKResults(logs), nil
	})
	allowCommonMetrics(h)

	p := h.newProcessor()
	createConsumerGroup(context.Background(), t, h.client)
	startErr := startProcessor(t, p)

	h.addMessage(t, siteRequest("retry-ok"))

	require.Eventually(t, func() bool {
		n, err := h.client.XLen(context.Background(), reconciler.DefaultRedisStreamID).Result()
		return err == nil && n == 0
	}, 5*time.Second, 25*time.Millisecond, "entry must be removed after the retried write succeeds")

	require.GreaterOrEqual(t, attempts.Load(), int64(2), "the entry must have been redelivered at least once")
	require.NoError(t, p.Stop())
	require.NoError(t, <-startErr)
	h.metrics.AssertCalled(t, "RecordIngestStreamRetry", mock.Anything, "ingestion_log_db")
}

// An entry that never succeeds is retried the bounded number of times and then
// lands in the dead-letter stream, while the main stream drains to empty.
func TestIngestionProcessor_DeadLetterAfterExhaustedRetries(t *testing.T) {
	h := newReliabilityHarness(t)
	withShrunkTiming(t, h, 25*time.Millisecond, time.Hour, 50*time.Millisecond, 25*time.Millisecond)

	h.ops.On("DefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil).Maybe()
	mockBulkCreate(h, func(_ []*reconcilerpb.IngestionLog) ([]*reconops.CreateIngestionLogResult, error) {
		return nil, errors.New("permanent downstream outage")
	})
	allowCommonMetrics(h)

	p := h.newProcessor()
	createConsumerGroup(context.Background(), t, h.client)
	startErr := startProcessor(t, p)

	h.addMessage(t, siteRequest("poison"))

	dlqStream := reconciler.DefaultRedisStreamID + ".dead-letter"
	require.Eventually(t, func() bool {
		n, err := h.client.XLen(context.Background(), dlqStream).Result()
		return err == nil && n == 1
	}, 10*time.Second, 50*time.Millisecond, "poison entry must reach the dead-letter stream")

	require.Eventually(t, func() bool {
		n, err := h.client.XLen(context.Background(), reconciler.DefaultRedisStreamID).Result()
		return err == nil && n == 0
	}, 2*time.Second, 25*time.Millisecond, "main stream must not retain the dead-lettered entry")

	// Inspect the DLQ before Stop: Stop closes the shared client handles.
	entries, err := h.client.XRange(context.Background(), dlqStream, "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.NotEmpty(t, entries[0].Values["last_error"])
	require.NotEmpty(t, entries[0].Values["original_stream_id"])
	require.Equal(t, "ingestion_log_db", entries[0].Values["failure_reason"])

	require.NoError(t, p.Stop())
	require.NoError(t, <-startErr)
}

// Stop while a batch is in flight must wait for the current entry to finish
// and converge (ack/delete here), and shutdown stays inside the budget.
func TestIngestionProcessor_GracefulStopDrainsInFlightEntry(t *testing.T) {
	h := newReliabilityHarness(t)
	withShrunkTiming(t, h, time.Hour, time.Hour, 50*time.Millisecond, 50*time.Millisecond)

	release := make(chan struct{})
	var bulkDone atomic.Bool
	h.ops.On("DefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil).Maybe()
	h.ops.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(_ mock.Arguments) {
			<-release
			bulkDone.Store(true)
		}).
		Return(func(_ context.Context, logs []*reconcilerpb.IngestionLog, _ [][]byte, _ []string) ([]*reconops.CreateIngestionLogResult, error) {
			return bulkOKResults(logs), nil
		}, nil).Once()
	allowCommonMetrics(h)

	p := h.newProcessor()
	createConsumerGroup(context.Background(), t, h.client)
	startErr := startProcessor(t, p)

	h.addMessage(t, siteRequest("drain"))

	require.Eventually(t, func() bool {
		pending, err := h.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
			Stream: reconciler.DefaultRedisStreamID,
			Group:  reconciler.DefaultRedisConsumerGroup,
			Start:  "-", End: "+", Count: 100,
		}).Result()
		return err == nil && len(pending) > 0
	}, 2*time.Second, 25*time.Millisecond, "entry should be pending (in flight)")

	stopDone := make(chan error, 1)
	go func() { stopDone <- p.Stop() }()

	select {
	case <-stopDone:
		t.Fatal("Stop returned before the in-flight entry completed")
	case <-time.After(150 * time.Millisecond):
	}
	require.False(t, bulkDone.Load())

	close(release)

	select {
	case err := <-stopDone:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Stop exceeded the graceful-shutdown budget")
	}
	require.True(t, bulkDone.Load())
	require.NoError(t, <-startErr)

	n, err := h.client.XLen(context.Background(), reconciler.DefaultRedisStreamID).Result()
	require.NoError(t, err)
	require.Zero(t, n, "the drained entry must be acked and deleted, not abandoned")
}

// An entry sitting in a dead consumer's PEL is reclaimed by the orphan sweep
// and processed by the live pod: the rolling-deploy / scale-in path.
func TestIngestionProcessor_OrphanedEntryIsReclaimed(t *testing.T) {
	h := newReliabilityHarness(t)
	withShrunkTiming(t, h, 50*time.Millisecond, 250*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond)

	h.ops.On("DefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil).Maybe()
	mockBulkCreateMaybe(h, func(logs []*reconcilerpb.IngestionLog) ([]*reconops.CreateIngestionLogResult, error) {
		return bulkOKResults(logs), nil
	})
	allowCommonMetrics(h)

	createConsumerGroup(context.Background(), t, h.client)
	msgID := h.addMessage(t, siteRequest("orphan"))

	claimed, err := h.client.XReadGroup(context.Background(), &redis.XReadGroupArgs{
		Group:    reconciler.DefaultRedisConsumerGroup,
		Consumer: "dead-consumer",
		Streams:  []string{reconciler.DefaultRedisStreamID, ">"},
		Count:    10,
	}).Result()
	require.NoError(t, err)
	require.Len(t, claimed[0].Messages, 1)

	// Advance miniredis's clock so the PEL entry looks long-idle, then start
	// the live processor whose orphan sweep reclaims it. FastForward only
	// affects TTLs; SetTime is what XAUTOCLAIM's idle comparison reads.
	h.srv.SetTime(time.Now().Add(300 * time.Millisecond))

	p := h.newProcessor()
	startErr := startProcessor(t, p)

	require.Eventually(t, func() bool {
		n, err := h.client.XLen(context.Background(), reconciler.DefaultRedisStreamID).Result()
		return err == nil && n == 0
	}, 5*time.Second, 25*time.Millisecond, "orphaned entry must be reclaimed and processed")
	_ = msgID

	require.NoError(t, p.Stop())
	require.NoError(t, <-startErr)
}

// New messages must not be blocked behind a failing one: while the failing
// entry waits out its backoff in the PEL, subsequent healthy entries are still
// consumed.
func TestIngestionProcessor_FailingEntryDoesNotBlockHealthyOnes(t *testing.T) {
	h := newReliabilityHarness(t)
	withShrunkTiming(t, h, 50*time.Millisecond, time.Hour, 50*time.Millisecond, 50*time.Millisecond)

	var failSeen atomic.Bool
	h.ops.On("DefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil).Maybe()
	h.ops.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(func(_ context.Context, logs []*reconcilerpb.IngestionLog, _ [][]byte, _ []string) ([]*reconops.CreateIngestionLogResult, error) {
			if logs[0].RequestId == "failing" {
				failSeen.Store(true)
				return nil, errors.New("boom")
			}
			return bulkOKResults(logs), nil
		}, nil)
	allowCommonMetrics(h)

	p := h.newProcessor()
	createConsumerGroup(context.Background(), t, h.client)
	startErr := startProcessor(t, p)

	h.addMessage(t, siteRequest("failing"))
	require.Eventually(t, failSeen.Load, 2*time.Second, 25*time.Millisecond)

	healthyID := h.addMessage(t, siteRequest("healthy"))
	require.Eventually(t, func() bool {
		pending, err := h.client.XPendingExt(context.Background(), &redis.XPendingExtArgs{
			Stream: reconciler.DefaultRedisStreamID,
			Group:  reconciler.DefaultRedisConsumerGroup,
			Start:  "-", End: "+", Count: 100,
		}).Result()
		if err != nil {
			return false
		}
		for _, pe := range pending {
			if pe.ID == healthyID {
				return false
			}
		}
		return true
	}, 5*time.Second, 25*time.Millisecond, "healthy message must not be blocked by the failing one")

	require.NoError(t, p.Stop())
	require.NoError(t, <-startErr)
}

// Two consecutive deliveries of the same failing entry must be separated by at
// least the configured 200ms backoff floor.
func TestIngestionProcessor_RetryHonorsBackoffFloor(t *testing.T) {
	h := newReliabilityHarness(t)
	// Keep the production 200ms base delay; reap fast so redelivery fires as
	// soon as the entry's not-before time is reached.
	withShrunkTiming(t, h, 25*time.Millisecond, time.Hour, 50*time.Millisecond, 200*time.Millisecond)

	var (
		mu            sync.Mutex
		deliveryTimes []time.Time
	)
	done := make(chan struct{})
	h.ops.On("DefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil).Maybe()
	h.ops.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(func(_ context.Context, _ []*reconcilerpb.IngestionLog, _ [][]byte, _ []string) ([]*reconops.CreateIngestionLogResult, error) {
			mu.Lock()
			deliveryTimes = append(deliveryTimes, time.Now())
			n := len(deliveryTimes)
			mu.Unlock()
			if n >= 2 {
				select {
				case <-done:
				default:
					close(done)
				}
			}
			return nil, errors.New("still failing")
		}, nil)
	allowCommonMetrics(h)

	p := h.newProcessor()
	createConsumerGroup(context.Background(), t, h.client)
	startErr := startProcessor(t, p)
	h.addMessage(t, siteRequest("backoff"))

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("did not observe two deliveries")
	}

	mu.Lock()
	gap := deliveryTimes[1].Sub(deliveryTimes[0])
	mu.Unlock()
	require.GreaterOrEqual(t, gap, 190*time.Millisecond,
		"consecutive redeliveries must respect the ~200ms backoff floor")

	require.NoError(t, p.Stop())
	require.NoError(t, <-startErr)
}

// Under sustained write pressure the consumer must keep the stream drained:
// with a fast (mocked) database, the in-flight stream length stays a small
// fraction of the backpressure threshold rather than growing without bound.
// This is the test-scale stand-in for the 200 msg/s / 1.5x-threshold SLO.
func TestIngestionProcessor_StreamStaysDrainedUnderLoad(t *testing.T) {
	h := newReliabilityHarness(t)
	withShrunkTiming(t, h, 25*time.Millisecond, time.Hour, 50*time.Millisecond, 50*time.Millisecond)

	var processed atomic.Int64
	h.ops.On("DefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil).Maybe()
	mockBulkCreateMaybe(h, func(logs []*reconcilerpb.IngestionLog) ([]*reconops.CreateIngestionLogResult, error) {
		processed.Add(int64(len(logs)))
		return bulkOKResults(logs), nil
	})
	allowCommonMetrics(h)

	p := h.newProcessor()
	createConsumerGroup(context.Background(), t, h.client)
	startErr := startProcessor(t, p)

	const total = 300
	const threshold = int64(100)
	stop := make(chan struct{})
	var maxLen atomic.Int64
	go func() {
		ticker := time.NewTicker(5 * time.Millisecond) // ~200 messages/s
		defer ticker.Stop()
		for i := 0; i < total; i++ {
			select {
			case <-stop:
				return
			case <-ticker.C:
				h.addMessage(t, siteRequest("load-"+strconv.Itoa(i)))
			}
		}
	}()

	require.Eventually(t, func() bool {
		n, err := h.client.XLen(context.Background(), reconciler.DefaultRedisStreamID).Result()
		if err == nil && n > maxLen.Load() {
			maxLen.Store(n)
		}
		return processed.Load() >= total
	}, 10*time.Second, 25*time.Millisecond, "all messages must be processed under sustained load")
	close(stop)

	require.NoError(t, p.Stop())
	require.NoError(t, <-startErr)

	// The stream must end empty and must never have run far past the
	// backpressure threshold while the consumer was keeping up.
	n, err := h.client.XLen(context.Background(), reconciler.DefaultRedisStreamID).Result()
	require.NoError(t, err)
	require.Zero(t, n)
	require.LessOrEqual(t, maxLen.Load(), threshold*3/2,
		"stream length exceeded 1.5x the backpressure threshold under load (peak=%d)", maxLen.Load())
}
