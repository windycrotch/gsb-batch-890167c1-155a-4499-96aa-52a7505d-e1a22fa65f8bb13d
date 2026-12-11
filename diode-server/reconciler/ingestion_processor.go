package reconciler

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/andybalholm/brotli"
	"github.com/cloudflare/backoff"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/proto"

	"github.com/netboxlabs/diode/diode-server/entityhash"
	"github.com/netboxlabs/diode/diode-server/gen/diode/v1/diodepb"
	"github.com/netboxlabs/diode/diode-server/gen/diode/v1/reconcilerpb"
	"github.com/netboxlabs/diode/diode-server/gen/netbox"
	"github.com/netboxlabs/diode/diode-server/graph"
	"github.com/netboxlabs/diode/diode-server/netboxdiodeplugin"
	"github.com/netboxlabs/diode/diode-server/reconciler/ops"
	"github.com/netboxlabs/diode/diode-server/telemetry"
)

const (
	// DefaultRedisStreamID is the default redis stream id for ingestion
	DefaultRedisStreamID = "diode.v1.ingest-stream"

	// DefaultRedisConsumerGroup is the default redis consumer group for ingestion
	DefaultRedisConsumerGroup = "diode-reconciler"

	// RedisIngestEntityIndexName is the name of the redis index for ingest entities
	RedisIngestEntityIndexName = "ingest-entity"

	// RedisConsumerGroupExistsErrMsg is the error message returned by the redis client when the consumer group already exists
	RedisConsumerGroupExistsErrMsg = "BUSYGROUP Consumer Group name already exists"

	// ingestStreamReadCount is the maximum number of new entries pulled per
	// XREADGROUP call (one batch).
	ingestStreamReadCount int64 = 100
)

// RedisClient is an interface that represents the methods used from redis.Client
type RedisClient interface {
	Ping(ctx context.Context) *redis.StatusCmd
	Close() error
	XGroupCreateMkStream(ctx context.Context, stream, group, start string) *redis.StatusCmd
	XReadGroup(ctx context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd
	XAck(ctx context.Context, stream, group string, ids ...string) *redis.IntCmd
	XDel(ctx context.Context, stream string, ids ...string) *redis.IntCmd
	XAutoClaim(ctx context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd
	XClaim(ctx context.Context, a *redis.XClaimArgs) *redis.XMessageSliceCmd
	HSet(ctx context.Context, key string, values ...interface{}) *redis.IntCmd
	HGet(ctx context.Context, key, field string) *redis.StringCmd
	HKeys(ctx context.Context, key string) *redis.StringSliceCmd
	HDel(ctx context.Context, key string, fields ...string) *redis.IntCmd
	XAdd(ctx context.Context, a *redis.XAddArgs) *redis.StringCmd
	Do(ctx context.Context, args ...interface{}) *redis.Cmd
	Scan(ctx context.Context, cursor uint64, match string, count int64) *redis.ScanCmd
	Del(ctx context.Context, keys ...string) *redis.IntCmd
	Pipeline() redis.Pipeliner
	TxPipeline() redis.Pipeliner
}

// IngestionProcessor processes ingested data
type IngestionProcessor struct {
	Config             Config
	logger             *slog.Logger
	hostname           string
	redisClient        RedisClient
	redisStreamClient  RedisClient
	redisStreamID      string
	redisConsumerGroup string
	ops                IngestionProcessorOps
	metrics            Metrics
	graphService       *graph.Service // nil when ENABLE_GRAPH_DB is false
	graphPruneInterval time.Duration  // 0 means graphHistoryPruneInterval

	// Lifecycle. The work ctx is detached from the Start ctx so an in-flight
	// batch survives cancellation until it reaches a terminal state; the poll
	// ctx is the graceful shutdown signal that stops new reads and the reaper.
	mx           sync.Mutex
	workCancel   context.CancelFunc
	pollCancel   context.CancelFunc
	done         chan struct{}
	inFlight     sync.WaitGroup
	retryMgr     *streamRetryManager
	retryMgrOnce sync.Once
}

// IngestionProcessorOps represents the basic operations that the ingestion processor performs
type IngestionProcessorOps interface {
	CreateIngestionLog(ctx context.Context, ingestionLog *reconcilerpb.IngestionLog, sourceMetadata []byte) (*ops.CreateIngestionLogResult, error)
	BulkCreateIngestionLogs(ctx context.Context, ingestionLogs []*reconcilerpb.IngestionLog, sourceMetadata [][]byte, entityHashes []string) ([]*ops.CreateIngestionLogResult, error)
	BulkPlan(ctx context.Context, items []ops.QueuedIngestionLog, branchID string) []ops.BulkGenerateChangeSetResult
	BulkPlanApply(ctx context.Context, items []ops.QueuedIngestionLog, branchID string) []ops.BulkPlanApplyResult
	DefaultBranch(ctx context.Context) (*netboxdiodeplugin.Branch, error)
	RefreshDefaultBranch(ctx context.Context) (*netboxdiodeplugin.Branch, error)
	HasBranchLoaded() bool
}

// ProcessorOption is a functional option for configuring IngestionProcessor
type ProcessorOption func(*IngestionProcessor)

// WithGraphService sets the graph.Service for graph-based entity extraction.
// When set, entities are also stored in the graph database for relationship tracking.
// Pass nil to disable graph extraction.
func WithGraphService(svc *graph.Service) ProcessorOption {
	return func(p *IngestionProcessor) {
		p.graphService = svc
	}
}

// NewIngestionProcessor creates a new ingestion processor
func NewIngestionProcessor(_ context.Context, logger *slog.Logger, cfg Config, redisClient, redisStreamClient RedisClient, redisStreamID string, redisConsumerGroup string, ops IngestionProcessorOps, metrics Metrics, opts ...ProcessorOption) (*IngestionProcessor, error) {
	hostname, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("failed to get hostname: %v", err)
	}

	component := &IngestionProcessor{
		Config:             cfg,
		logger:             logger,
		hostname:           hostname,
		redisClient:        redisClient,
		redisStreamClient:  redisStreamClient,
		redisStreamID:      redisStreamID,
		redisConsumerGroup: redisConsumerGroup,
		ops:                ops,
		metrics:            metrics,
	}

	// Apply functional options
	for _, opt := range opts {
		opt(component)
	}

	component.applyReliabilityConfig(cfg)
	component.retryMgrOnce.Do(func() {
		component.retryMgr = newStreamRetryManager(
			redisStreamClient, redisStreamID, redisConsumerGroup,
			component.consumerName(), logger, metrics,
		)
	})

	return component, nil
}

// applyReliabilityConfig maps the env-driven Config onto the package-level
// timing vars. Non-positive values keep the built-in defaults so a
// misconfiguration cannot disable backoff or the drain bound.
func (p *IngestionProcessor) applyReliabilityConfig(cfg Config) {
	if cfg.IngestStreamMaxRetries > 0 {
		ingestStreamMaxRetries = cfg.IngestStreamMaxRetries
	}
	if cfg.IngestStreamRetryBaseDelay > 0 {
		ingestStreamRetryBaseDelay = cfg.IngestStreamRetryBaseDelay
	}
	if cfg.IngestStreamRetryMaxDelay > 0 {
		ingestStreamRetryMaxDelay = cfg.IngestStreamRetryMaxDelay
	}
	if cfg.IngestStreamReapInterval > 0 {
		ingestStreamReapInterval = cfg.IngestStreamReapInterval
	}
	if cfg.IngestStreamOrphanMinIdle > 0 {
		ingestStreamOrphanMinIdle = cfg.IngestStreamOrphanMinIdle
	}
	if cfg.IngestStreamReadBlock > 0 {
		ingestStreamReadBlock = cfg.IngestStreamReadBlock
	}
	if cfg.IngestStreamDLQMaxLen > 0 {
		ingestStreamDLQMaxLen = cfg.IngestStreamDLQMaxLen
	}
	if cfg.IngestStreamGracefulShutdownTime > 0 {
		ingestStreamGracefulDrainTime = cfg.IngestStreamGracefulShutdownTime
	}
}

// Name returns the name of the component
func (p *IngestionProcessor) Name() string {
	return "reconciler-ingestion-processor"
}

func (p *IngestionProcessor) consumerName() string {
	return fmt.Sprintf("%s-%s", p.redisConsumerGroup, p.hostname)
}

// ensureRetryManager lazily builds the retry manager for processors assembled
// as struct literals in tests. Production wiring always sets it in the
// constructor, so this is a no-op there. sync.Once makes the lazy build safe
// if a test ever drives messages concurrently.
func (p *IngestionProcessor) ensureRetryManager() {
	p.retryMgrOnce.Do(func() {
		if p.retryMgr == nil {
			p.retryMgr = newStreamRetryManager(
				p.redisStreamClient, p.redisStreamID, p.redisConsumerGroup,
				p.consumerName(), p.logger, p.metrics,
			)
		}
	})
}

// Start starts the component.
//
// The work ctx is deliberately detached from the caller's ctx: when a stop
// signal arrives we cancel only the poll ctx (new reads + reaper), while work
// already in progress keeps running against workCtx until it finishes and
// reaches a terminal state (ack/delete, scheduled retry, or dead-letter).
// Stop() bounds that drain and force-cancels workCtx if it overruns.
func (p *IngestionProcessor) Start(ctx context.Context) error {
	p.logger.Info("starting component", "name", p.Name())

	workCtx, workCancel := context.WithCancel(context.WithoutCancel(ctx))
	pollCtx, pollCancel := context.WithCancel(workCtx)
	done := make(chan struct{})

	p.mx.Lock()
	p.workCancel = workCancel
	p.pollCancel = pollCancel
	p.done = done
	p.mx.Unlock()

	if p.graphService != nil && p.Config.GraphSnapshotHistoryRetentionDays > 0 {
		// Stop the pruning before Start returns: callers may release the
		// database pool as soon as it does.
		pruneCtx, stopPrune := context.WithCancel(workCtx)
		pruneDone := make(chan struct{})
		go func() {
			defer close(pruneDone)
			p.pruneGraphHistory(pruneCtx)
		}()
		defer func() {
			stopPrune()
			<-pruneDone
		}()
	}

	// Parent-ctx cancellation (orchestrator-driven restart) triggers the same
	// graceful drain as an explicit Stop() call.
	go func() {
		select {
		case <-ctx.Done():
			p.shutdown()
		case <-workCtx.Done():
		}
	}()

	var loopWG sync.WaitGroup
	loopWG.Add(2)
	go func() {
		defer loopWG.Done()
		p.runReaper(pollCtx)
	}()
	go func() {
		defer loopWG.Done()
		_ = p.consumeIngestionStream(pollCtx, workCtx)
	}()

	loopWG.Wait()

	// Wait for entries that were already being handled when the poll ctx was
	// canceled. Each of them converges to a terminal state, so no entry is
	// left neither acknowledged nor rolled back to the PEL.
	p.inFlight.Wait()
	close(done)
	return nil
}

// Stop stops the component. It initiates graceful drain and waits up to
// ingestStreamGracefulDrainTime for in-flight entries to reach a terminal
// state, then force-cancels. Entries interrupted by the force cancel remain in
// the consumer group PEL and are reclaimed by the orphan sweep on the next
// pod (or by this one if it restarts), so they are never silently lost.
func (p *IngestionProcessor) Stop() error {
	p.logger.Info("stopping component", "name", p.Name())
	p.shutdown()
	redisClientErr := p.redisClient.Close()
	redisStreamErr := p.redisStreamClient.Close()

	return errors.Join(redisStreamErr, redisClientErr)
}

// shutdown cancels polling, waits for the bounded drain, then force-cancels.
// Safe to call multiple times and before Start.
func (p *IngestionProcessor) shutdown() {
	p.mx.Lock()
	pollCancel := p.pollCancel
	workCancel := p.workCancel
	done := p.done
	p.mx.Unlock()

	if pollCancel == nil || done == nil {
		return
	}
	pollCancel()

	select {
	case <-done:
	case <-time.After(ingestStreamGracefulDrainTime):
		p.logger.Warn("ingestion processor did not drain within timeout; forcing cancel of in-flight work",
			"name", p.Name(), "timeout", ingestStreamGracefulDrainTime)
		if workCancel != nil {
			workCancel()
		}
		<-done
	}
}

func (p *IngestionProcessor) consumeIngestionStream(pollCtx, workCtx context.Context) error {
	err := p.redisStreamClient.XGroupCreateMkStream(workCtx, p.redisStreamID, p.redisConsumerGroup, "$").Err()
	if err != nil && err.Error() != RedisConsumerGroupExistsErrMsg {
		return err
	}

	b := backoff.New(10*time.Second, time.Second)
	for {
		select {
		case <-pollCtx.Done():
			p.logger.Debug("ingestion processor exiting consumer loop on request")
			return nil
		default:
		}

		streams, err := p.redisStreamClient.XReadGroup(pollCtx, &redis.XReadGroupArgs{
			Group:    p.redisConsumerGroup,
			Consumer: p.consumerName(),
			Streams:  []string{p.redisStreamID, ">"},
			Count:    ingestStreamReadCount,
			Block:    ingestStreamReadBlock,
		}).Result()
		if err != nil || len(streams) == 0 {
			if err != nil && strings.Contains(err.Error(), "NOGROUP") {
				if gErr := p.redisStreamClient.XGroupCreateMkStream(workCtx, p.redisStreamID, p.redisConsumerGroup, "$").Err(); gErr != nil && gErr.Error() != RedisConsumerGroupExistsErrMsg {
					p.logger.Debug("Failed to recreate Redis consumer group.", "error", gErr)
				}
			}
			// A block timeout (redis.Nil) or empty result is the normal idle
			// path: do not apply the error backoff to it.
			if err != nil && !errors.Is(err, redis.Nil) && pollCtx.Err() == nil {
				select {
				case <-pollCtx.Done():
					return nil
				case <-time.After(b.Duration()):
				}
				continue
			}
			b.Reset()
			select {
			case <-pollCtx.Done():
				return nil
			default:
			}
			continue
		}
		b.Reset()

		for _, msg := range streams[0].Messages {
			select {
			case <-pollCtx.Done():
				// Do not start new entries; already-read but unhandled
				// entries stay in this consumer's PEL and are recovered by
				// the orphan sweep after the idle timeout.
				return nil
			default:
			}
			p.processOne(workCtx, msg)
		}
	}
}

// processOne runs the full per-entry state machine and tracks in-flight work
// for graceful shutdown. It never returns an error to the caller: every
// failure is either scheduled for bounded retry or moved to the dead-letter
// stream, so one bad entry cannot tear down the consume loop anymore.
func (p *IngestionProcessor) processOne(ctx context.Context, msg redis.XMessage) {
	p.inFlight.Add(1)
	defer p.inFlight.Done()

	p.ensureRetryManager()
	if err := p.handleStreamMessage(ctx, msg); err != nil {
		// handleStreamMessage only returns errors for the retry bookkeeping
		// itself (Redis state/DLQ unavailable). The entry stays in the PEL and
		// a later reaper pass retries it. Log loudly: this is not a normal
		// processing failure.
		p.logger.Error("failed to record stream entry failure disposition; entry remains pending for recovery",
			"error", err, "redis_stream_msg_id", msg.ID)
	}
}

// handleStreamMessage processes one stream entry.
//
// Success ordering: the database write (CreateIngestionLogs) commits first,
// then the entry is XACK-ed and only then XDEL-ed. A crash at any earlier
// point leaves the entry in the PEL for redelivery, and because ingestion-log
// creation is idempotent on entity hash, redelivery never produces duplicate
// persisted records. A crash between XACK and XDEL leaves an unconsumable but
// non-growing stream entry that the reclaim/trim path removes.
//
// Failure ordering: nothing is acknowledged. The retry manager either arms a
// backoff timer (entry re-delivered by the reaper, without blocking later
// entries) or, once the retry budget is spent, copies the payload to the
// dead-letter stream before removing it from the main stream.
func (p *IngestionProcessor) handleStreamMessage(ctx context.Context, msg redis.XMessage) (err error) {
	p.ensureRetryManager()
	ctx, span := telemetry.StartSpan(ctx, telemetry.SpanIngestionHandleStreamMessage,
		attribute.String(telemetry.AttributeHostname, p.hostname),
	)
	defer func() { telemetry.End(span, err) }()

	attrs := []attribute.KeyValue{
		attribute.String(telemetry.AttributeHostname, p.hostname),
	}
	ctx = telemetry.ContextWithMetricAttributes(ctx, attrs...)

	ingestReq, reason, decodeErr := p.decodeStreamMessage(ctx, msg)
	if decodeErr != nil {
		p.metrics.RecordHandleMessage(ctx, false)
		return p.retryMgr.registerFailure(ctx, msg, reason, decodeErr)
	}

	attrs = append(attrs,
		attribute.String(telemetry.AttributeSDKName, ingestReq.SdkName),
		attribute.String(telemetry.AttributeSDKVersion, ingestReq.SdkVersion),
		attribute.String(telemetry.AttributeProducerAppName, ingestReq.ProducerAppName),
		attribute.String(telemetry.AttributeProducerAppVersion, ingestReq.ProducerAppVersion),
	)
	ctx = telemetry.ContextWithMetricAttributes(ctx, attrs...)

	ingestionTs, tsErr := strconv.Atoi(msg.Values["ingestion_ts"].(string))
	if tsErr != nil {
		// A bad timestamp does not make the payload unprocessable; keep the
		// existing semantics of logging it and continuing with a zero value.
		p.logger.Warn("failed to convert ingestion timestamp", "error", tsErr, "redis_stream_msg_id", msg.ID)
		ingestionTs = 0
	} else {
		streamLag := int64(time.Since(time.Unix(0, int64(ingestionTs))).Seconds())
		span.SetAttributes(attribute.Int64(telemetry.AttributeStreamLag, streamLag))
	}

	span.SetAttributes(
		attribute.String(telemetry.AttributeRequestID, ingestReq.GetId()),
		attribute.Int(telemetry.AttributeEntityCount, len(ingestReq.GetEntities())),
	)

	p.logger.Debug("handling ingest request", "request", ingestReq)

	createErrs := p.CreateIngestionLogs(ctx, ingestReq, ingestionTs)

	// CreateIngestionLogs returns validation errors for individual entities
	// alongside a successful bulk write, and a hard error when the bulk write
	// itself failed. Only the latter makes persistence unreliable and therefore
	// warrants redelivery; per-entity validation errors were already persisted
	// as failed ingestion logs in the existing semantics.
	if bulkFailed := bulkIngestionFailure(createErrs); bulkFailed != nil {
		p.metrics.RecordHandleMessage(ctx, false)
		return p.retryMgr.registerFailure(ctx, msg, failureReasonIngestionLogDB, bulkFailed)
	}

	// Persistence committed. Now converge the stream state: ack first, then
	// delete. If either call fails the entry stays in the PEL; redelivery is
	// safe because the write is idempotent.
	if ackErr := p.retryMgr.ackAndDelete(ctx, msg.ID); ackErr != nil {
		p.logger.Error("failed to ack/delete processed stream entry; it will be redelivered idempotently",
			"error", ackErr, "redis_stream_msg_id", msg.ID)
		p.metrics.RecordHandleMessage(ctx, false)
		return nil
	}
	p.retryMgr.clearState(ctx, msg.ID)

	if len(createErrs) > 0 {
		errsStr := make([]string, 0, len(createErrs))
		for _, e := range createErrs {
			errsStr = append(errsStr, e.Error())
		}
		p.logger.Warn("ingest request handled with per-entity validation errors",
			slog.String("request_id", ingestReq.Id), slog.Any("errors", errsStr))
		p.metrics.RecordHandleMessage(ctx, false)
	} else {
		p.metrics.RecordHandleMessage(ctx, true)
	}

	return nil
}

// decodeStreamMessage performs brotli decompression (when marked) and protobuf
// unmarshal, returning a classified reason on failure.
func (p *IngestionProcessor) decodeStreamMessage(ctx context.Context, msg redis.XMessage) (*diodepb.IngestRequest, string, error) {
	reqBytes := []byte(msg.Values["request"].(string))
	if enc, ok := msg.Values["encoding"].(string); ok && enc == "br" {
		decoded, err := decompressBrotli(reqBytes)
		if err != nil {
			return nil, failureReasonDecompress, fmt.Errorf("%w: decompressing request: %v", ErrMalformedStreamEntry, err)
		}
		reqBytes = decoded
	}

	ingestReq := &diodepb.IngestRequest{}
	if err := proto.Unmarshal(reqBytes, ingestReq); err != nil {
		return nil, failureReasonDeserialize, fmt.Errorf("%w: unmarshalling request: %v", ErrMalformedStreamEntry, err)
	}
	return ingestReq, "", nil
}

// bulkIngestionFailure reports the hard bulk-write error if one is present in
// the error list. BulkCreateIngestionLogs failures are wrapped with the
// "failed to bulk create ingestion logs" prefix in CreateIngestionLogs;
// per-entity validation errors use other prefixes.
func bulkIngestionFailure(errs []error) error {
	for _, e := range errs {
		if strings.Contains(e.Error(), "failed to bulk create ingestion logs") {
			return e
		}
	}
	return nil
}

// CreateIngestionLogs creates ingestion logs for an ingest request using bulk operations
func (p *IngestionProcessor) CreateIngestionLogs(ctx context.Context, ingestReq *diodepb.IngestRequest, ingestionTs int) (errs []error) {
	ctx, span := telemetry.StartSpan(ctx, telemetry.SpanIngestionCreateIngestionLogs,
		attribute.String(telemetry.AttributeRequestID, ingestReq.GetId()),
		attribute.Int(telemetry.AttributeEntityCount, len(ingestReq.GetEntities())),
	)
	defer func() {
		if len(errs) > 0 {
			telemetry.End(span, errors.Join(errs...))
		} else {
			telemetry.End(span, nil)
		}
	}()

	errs = make([]error, 0)

	// Resolve the default branch via the 60s LRU cache. A short staleness
	// window on a value that changes rarely is acceptable, and avoids a
	// per-batch NetBox hit that thrashes plugin workers under burst ingest.
	_, _ = p.ops.DefaultBranch(ctx)

	// Phase 1: Pre-validate entities, build ingestion log protos, and generate entity hashes
	fingerprinter := entityhash.NewEntityFingerprinter()

	type validEntity struct {
		index        int
		ingestionLog *reconcilerpb.IngestionLog
		entityHash   string
		entity       *diodepb.Entity
		objectType   string
	}

	var valid []validEntity

	for i, v := range ingestReq.GetEntities() {
		if v.GetEntity() == nil {
			errs = append(errs, fmt.Errorf("entity at index %d is nil", i))
			continue
		}

		objectType, err := netbox.GetObjectType(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to extract object type for index %d: %v", i, err))
			continue
		}

		hash, err := fingerprinter.GenerateEntityHash(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to generate entity hash for index %d: %v", i, err))
			continue
		}

		ingestionLog := &reconcilerpb.IngestionLog{
			Id:                 uuid.NewString(),
			RequestId:          ingestReq.GetId(),
			ProducerAppName:    ingestReq.GetProducerAppName(),
			ProducerAppVersion: ingestReq.GetProducerAppVersion(),
			SdkName:            ingestReq.GetSdkName(),
			SdkVersion:         ingestReq.GetSdkVersion(),
			DataType:           objectType, // backwards compatibility
			ObjectType:         objectType,
			Entity:             v,
			IngestionTs:        int64(ingestionTs),
			State:              reconcilerpb.State_QUEUED,
			SourceTs:           v.GetTimestamp().AsTime().UnixNano(),
		}

		valid = append(valid, validEntity{
			index:        i,
			ingestionLog: ingestionLog,
			entityHash:   hash,
			entity:       v,
			objectType:   objectType,
		})
	}

	if len(valid) == 0 {
		return errs
	}

	// Phase 2-4: Bulk create via Ops
	logs := make([]*reconcilerpb.IngestionLog, len(valid))
	sourceMetadata := make([][]byte, len(valid))
	entityHashes := make([]string, len(valid))
	for i, v := range valid {
		logs[i] = v.ingestionLog
		sourceMetadata[i] = nil
		entityHashes[i] = v.entityHash
	}

	results, err := p.ops.BulkCreateIngestionLogs(ctx, logs, sourceMetadata, entityHashes)
	if err != nil {
		errs = append(errs, fmt.Errorf("failed to bulk create ingestion logs: %v", err))
		p.metrics.RecordIngestionLogCreate(ctx, false)
		return errs
	}

	// Entities of one request often share nested entities; a graph request
	// processes each shared entity once.
	var graphReq *graph.Request
	if p.graphService != nil {
		// Pass request-level metadata (e.g. run_id) for graph storage
		var reqMeta map[string]any
		if md := ingestReq.GetMetadata(); md != nil {
			reqMeta = md.AsMap()
		}
		graphReq = p.graphService.NewRequest(reqMeta)
	}

	// Phase 5: Post-processing — metrics, graph upserts, send to channel
	for i, result := range results {
		if result == nil {
			continue
		}

		v := valid[i]
		ingestionLog := result.IngestionLog
		id := result.ID

		if !result.WasDuplicate {
			p.logger.Debug("created new ingestion log", "id", id, "externalID", ingestionLog.GetId())
		} else {
			p.logger.Debug("ingested duplicate ingestion log", "id", id, "externalID", ingestionLog.GetId())
		}

		if result.Requeued {
			p.logger.Debug("requeued duplicate ingestion log for re-plan", "id", id, "externalID", ingestionLog.GetId())
			p.metrics.RecordIngestionLogRequeue(ctx)
		}

		attrs := []attribute.KeyValue{
			attribute.Bool(telemetry.AttributeDuplicate, result.WasDuplicate),
		}
		metricsCtx := telemetry.ContextWithMetricAttributes(ctx, attrs...)
		p.metrics.RecordIngestionLogCreate(metricsCtx, true)

		// Upsert entity into graph if graph DB is enabled (non-blocking, errors logged but not fatal)
		if graphReq != nil {
			start := time.Now()
			_, graphErr := graphReq.UpsertEntity(ctx, v.entity)
			duration := time.Since(start).Seconds()
			if graphErr != nil {
				p.logger.Warn("graph upsert entity failed",
					"error", graphErr,
					"ingestion_log_id", id,
					"entity_type", v.objectType)
				p.metrics.RecordGraphUpsert(ctx, false, v.objectType, duration)
			} else {
				p.metrics.RecordGraphUpsert(ctx, true, v.objectType, duration)
			}
		}

		if result.WasDuplicate && result.IngestionLog.State == reconcilerpb.State_IGNORED {
			p.logger.Debug("skipping ingestion log because it is a duplicate of an ignored ingestion log", "id", id, "externalID", ingestionLog.GetId())
		}
	}

	return errs
}

// graphHistoryPruneInterval is how often the processor prunes graph snapshot history.
const graphHistoryPruneInterval = 5 * time.Minute

// pruneGraphHistory deletes graph snapshot history older than the configured
// retention every graphHistoryPruneInterval, until ctx ends. Every pod runs
// it; the prune lock lets one of them work at a time.
func (p *IngestionProcessor) pruneGraphHistory(ctx context.Context) {
	retention := time.Duration(p.Config.GraphSnapshotHistoryRetentionDays) * 24 * time.Hour
	ticker := time.NewTicker(cmp.Or(p.graphPruneInterval, graphHistoryPruneInterval))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		result, err := p.graphService.PruneSnapshotHistory(ctx, retention)
		if err != nil {
			if ctx.Err() == nil {
				p.logger.Warn("graph snapshot history prune failed", "error", err)
			}
			continue
		}
		if result.SightingsDeleted > 0 || result.MetadataEmptied {
			p.logger.Info("pruned graph snapshot history",
				"sightings_deleted", result.SightingsDeleted,
				"snapshot_metadata_emptied", result.MetadataEmptied)
		}
	}
}

func decompressBrotli(data []byte) ([]byte, error) {
	r := brotli.NewReader(bytes.NewReader(data))
	out, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("brotli decompress: %w", err)
	}
	return out, nil
}
