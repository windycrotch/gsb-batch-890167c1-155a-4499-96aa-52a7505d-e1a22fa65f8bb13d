package reconciler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/netboxlabs/diode/diode-server/gen/diode/v1/diodepb"
	"github.com/netboxlabs/diode/diode-server/gen/diode/v1/reconcilerpb"
	"github.com/netboxlabs/diode/diode-server/netboxdiodeplugin"
	mnp "github.com/netboxlabs/diode/diode-server/netboxdiodeplugin/mocks"
	mr "github.com/netboxlabs/diode/diode-server/reconciler/mocks"
	"github.com/netboxlabs/diode/diode-server/reconciler/ops"
)

func reliabilityTestRequest(id string) *diodepb.IngestRequest {
	return &diodepb.IngestRequest{
		Id:       id,
		Entities: []*diodepb.Entity{{Entity: &diodepb.Entity_Site{Site: &diodepb.Site{Name: "site"}}}},
	}
}

func reliabilityTestMessage(id string, reqBytes []byte) redis.XMessage {
	return redis.XMessage{
		ID:     id,
		Values: map[string]interface{}{"request": string(reqBytes), "ingestion_ts": "1720425600"},
	}
}

func newReliabilityProcessor(t *testing.T, client *mr.RedisClient, logger *slog.Logger) (*IngestionProcessor, *mr.Repository, *mnp.NetBoxAPI, *mr.Metrics) {
	t.Helper()
	mockNbClient := new(mnp.NetBoxAPI)
	mockRepository := new(mr.Repository)
	mockMetrics := mr.NewMetrics(t)

	mockNbClient.On("GetDefaultBranch", mock.Anything).Return((*netboxdiodeplugin.Branch)(nil), nil)
	mockRepository.EXPECT().WithDedupLocks(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ []string, fn func(ops.DedupRepository) error) error {
			return fn(mockRepository)
		}).Maybe()
	mockRepository.On("FindPriorIngestionLogsByEntityHashes", mock.Anything, mock.Anything).
		Return(map[string]*ops.PriorIngestionLog{}, nil).Maybe()

	p := &IngestionProcessor{
		redisStreamClient:  client,
		redisStreamID:      "test-stream",
		redisConsumerGroup: "test-group",
		hostname:           "host",
		logger:             logger,
		ops:                NewOps(mockRepository, mockNbClient, logger, nil),
		metrics:            mockMetrics,
	}
	return p, mockRepository, mockNbClient, mockMetrics
}

// A message whose ingestion_logs bulk write fails must NOT be acknowledged or
// deleted: it stays in the consumer group PEL with a persisted retry schedule,
// so a later redelivery can persist it instead of losing it.
func TestHandleStreamMessageRetriesWhenIngestionLogsFail(t *testing.T) {
	ctx := context.Background()
	mockRedisStreamClient := new(mr.RedisClient)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	p, mockRepository, _, mockMetrics := newReliabilityProcessor(t, mockRedisStreamClient, logger)

	reqBytes, err := proto.Marshal(reliabilityTestRequest("req-fail"))
	require.NoError(t, err)
	msg := reliabilityTestMessage("1700000000000-0", reqBytes)

	mockRepository.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, errors.New("connection refused"))

	missCmd := redis.NewStringCmd(ctx)
	missCmd.SetErr(redis.Nil)
	mockRedisStreamClient.On("HGet", mock.Anything, "test-stream.retry-state", msg.ID).Return(missCmd).Once()
	mockRedisStreamClient.On("HSet", mock.Anything, "test-stream.retry-state", msg.ID, mock.Anything).
		Return(redis.NewIntCmd(ctx)).Once()
	mockMetrics.On("RecordIngestionLogCreate", mock.Anything, false).Return()
	mockMetrics.On("RecordHandleMessage", mock.Anything, false).Return()
	mockMetrics.On("RecordIngestStreamRetry", mock.Anything, failureReasonIngestionLogDB).Return().Once()

	require.NoError(t, p.handleStreamMessage(ctx, msg))

	mockRedisStreamClient.AssertNotCalled(t, "XAck", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockRedisStreamClient.AssertNotCalled(t, "XDel", mock.Anything, mock.Anything, mock.Anything)
	mockRedisStreamClient.AssertExpectations(t)
}

// Once the retry budget is exhausted the entry is copied to the dead-letter
// stream and only then removed from the main stream and PEL.
func TestHandleStreamMessageDeadLettersAfterRetriesExhausted(t *testing.T) {
	ctx := context.Background()
	mockRedisStreamClient := new(mr.RedisClient)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	p, mockRepository, _, mockMetrics := newReliabilityProcessor(t, mockRedisStreamClient, logger)

	reqBytes, err := proto.Marshal(reliabilityTestRequest("req-dlq"))
	require.NoError(t, err)
	msg := reliabilityTestMessage("1700000000001-0", reqBytes)

	mockRepository.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, errors.New("connection refused"))

	st := ingestRetryState{Attempts: ingestStreamMaxRetries, Reason: failureReasonIngestionLogDB, LastError: "connection refused"}
	raw, err := json.Marshal(st)
	require.NoError(t, err)
	hitCmd := redis.NewStringCmd(ctx)
	hitCmd.SetVal(string(raw))
	mockRedisStreamClient.On("HGet", mock.Anything, "test-stream.retry-state", msg.ID).Return(hitCmd).Once()

	var dlqArgs *redis.XAddArgs
	mockRedisStreamClient.On("XAdd", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		dlqArgs = args.Get(1).(*redis.XAddArgs)
	}).Return(redis.NewStringCmd(ctx)).Once()
	mockRedisStreamClient.On("XAck", mock.Anything, "test-stream", "test-group", msg.ID).Return(redis.NewIntCmd(ctx)).Once()
	mockRedisStreamClient.On("XDel", mock.Anything, "test-stream", msg.ID).Return(redis.NewIntCmd(ctx)).Once()
	mockRedisStreamClient.On("HDel", mock.Anything, "test-stream.retry-state", msg.ID).Return(redis.NewIntCmd(ctx)).Once()
	mockMetrics.On("RecordIngestionLogCreate", mock.Anything, false).Return()
	mockMetrics.On("RecordHandleMessage", mock.Anything, false).Return()
	mockMetrics.On("RecordIngestStreamDeadLetter", mock.Anything, failureReasonIngestionLogDB).Return().Once()

	require.NoError(t, p.handleStreamMessage(ctx, msg))

	require.NotNil(t, dlqArgs)
	require.Equal(t, "test-stream.dead-letter", dlqArgs.Stream)
	dlqValues := dlqArgs.Values.(map[string]interface{})
	require.Equal(t, msg.ID, dlqValues["original_stream_id"])
	require.Equal(t, failureReasonIngestionLogDB, dlqValues["failure_reason"])
	mockRedisStreamClient.AssertExpectations(t)
}

// If the dead-letter write itself fails, the original entry stays in the PEL:
// removing it would be silent data loss.
func TestHandleStreamMessageKeepsEntryWhenDLQWriteFails(t *testing.T) {
	ctx := context.Background()
	mockRedisStreamClient := new(mr.RedisClient)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	p, mockRepository, _, mockMetrics := newReliabilityProcessor(t, mockRedisStreamClient, logger)

	reqBytes, err := proto.Marshal(reliabilityTestRequest("req-dlq-fail"))
	require.NoError(t, err)
	msg := reliabilityTestMessage("1700000000002-0", reqBytes)

	mockRepository.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, errors.New("connection refused"))

	st := ingestRetryState{Attempts: ingestStreamMaxRetries, Reason: failureReasonIngestionLogDB}
	raw, err := json.Marshal(st)
	require.NoError(t, err)
	hitCmd := redis.NewStringCmd(ctx)
	hitCmd.SetVal(string(raw))
	mockRedisStreamClient.On("HGet", mock.Anything, "test-stream.retry-state", msg.ID).Return(hitCmd).Once()

	addErr := redis.NewStringCmd(ctx)
	addErr.SetErr(errors.New("READONLY replica is read only"))
	mockRedisStreamClient.On("XAdd", mock.Anything, mock.Anything).Return(addErr).Once()
	mockMetrics.On("RecordIngestionLogCreate", mock.Anything, false).Return()
	mockMetrics.On("RecordHandleMessage", mock.Anything, false).Return()

	err = p.handleStreamMessage(ctx, msg)
	require.Error(t, err)

	mockRedisStreamClient.AssertNotCalled(t, "XAck", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockRedisStreamClient.AssertNotCalled(t, "XDel", mock.Anything, mock.Anything, mock.Anything)
}

// A delete that fails after a successful ack must not be silent: the entry is
// no longer consumable but still counts toward XLEN, so the warning surfaces
// it and the handler returns cleanly (the consume loop must not die).
func TestHandleStreamMessageLogsWhenDeleteFails(t *testing.T) {
	ctx := context.Background()
	mockRedisStreamClient := new(mr.RedisClient)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	p, mockRepository, _, mockMetrics := newReliabilityProcessor(t, mockRedisStreamClient, logger)

	reqBytes, err := proto.Marshal(reliabilityTestRequest("req-del"))
	require.NoError(t, err)
	msg := reliabilityTestMessage("1700000000003-0", reqBytes)

	mockRepository.On("BulkCreateIngestionLogs", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, logs []*reconcilerpb.IngestionLog, _ [][]byte, _ []string) map[string]int32 {
			result := make(map[string]int32, len(logs))
			for _, log := range logs {
				result[log.Id] = 1
			}
			return result
		}, nil)
	mockRedisStreamClient.On("XAck", mock.Anything, "test-stream", "test-group", msg.ID).Return(redis.NewIntCmd(ctx))
	failedDel := redis.NewIntCmd(ctx)
	failedDel.SetErr(errors.New("NOPERM this user has no permissions to run the 'xdel' command"))
	mockRedisStreamClient.On("XDel", mock.Anything, "test-stream", msg.ID).Return(failedDel)
	mockMetrics.On("RecordIngestionLogCreate", mock.Anything, true).Return()
	mockMetrics.On("RecordHandleMessage", mock.Anything, false).Return()

	require.NoError(t, p.handleStreamMessage(ctx, msg))

	require.Contains(t, logBuf.String(), "failed to ack/delete")
	require.Contains(t, logBuf.String(), msg.ID)
}

// Decompression and deserialization failures follow the same bounded-retry
// path, each with its own observable reason class.
func TestHandleStreamMessageMalformedPayloadSchedulesClassifiedRetry(t *testing.T) {
	ctx := context.Background()
	mockRedisStreamClient := new(mr.RedisClient)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	p, _, _, mockMetrics := newReliabilityProcessor(t, mockRedisStreamClient, logger)

	tests := []struct {
		name   string
		msg    redis.XMessage
		reason string
	}{
		{
			name: "brotli decompress failure",
			msg: redis.XMessage{
				ID:     "1700000000010-0",
				Values: map[string]interface{}{"request": "not-brotli", "encoding": "br", "ingestion_ts": "1720425600"},
			},
			reason: failureReasonDecompress,
		},
		{
			name: "protobuf unmarshal failure",
			msg: redis.XMessage{
				ID:     "1700000000011-0",
				Values: map[string]interface{}{"request": "not-protobuf", "ingestion_ts": "1720425600"},
			},
			reason: failureReasonDeserialize,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			missCmd := redis.NewStringCmd(ctx)
			missCmd.SetErr(redis.Nil)
			mockRedisStreamClient.On("HGet", mock.Anything, "test-stream.retry-state", tt.msg.ID).Return(missCmd).Once()
			mockRedisStreamClient.On("HSet", mock.Anything, "test-stream.retry-state", tt.msg.ID, mock.Anything).
				Return(redis.NewIntCmd(ctx)).Once()
			mockMetrics.On("RecordHandleMessage", mock.Anything, false).Return()
			mockMetrics.On("RecordIngestStreamRetry", mock.Anything, tt.reason).Return().Once()

			require.NoError(t, p.handleStreamMessage(ctx, tt.msg))
			mockRedisStreamClient.AssertNotCalled(t, "XAck", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// retryBackoff must never produce a delay below the configured floor, so the
// gap between two redeliveries of the same failing entry is always >=200ms.
func TestRetryBackoffRespectsFloorAndCap(t *testing.T) {
	prevBase, prevMax := ingestStreamRetryBaseDelay, ingestStreamRetryMaxDelay
	ingestStreamRetryBaseDelay = 200 * time.Millisecond
	ingestStreamRetryMaxDelay = 2 * time.Second
	t.Cleanup(func() {
		ingestStreamRetryBaseDelay, ingestStreamRetryMaxDelay = prevBase, prevMax
	})

	mgr := newStreamRetryManager(nil, "s", "g", "c", slog.New(slog.NewJSONHandler(io.Discard, nil)), nil)
	for attempt := 1; attempt <= 10; attempt++ {
		for range 50 {
			d := mgr.jitteredBackoff(attempt)
			require.GreaterOrEqual(t, d, 200*time.Millisecond, "attempt %d below floor", attempt)
			require.LessOrEqual(t, d, 2*time.Second, "attempt %d above cap", attempt)
		}
	}
}
