package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/netboxlabs/diode/diode-server/sentry"
)

const (
	// defaultIngestStreamMaxRetries bounds how many times a stream entry is
	// re-delivered after repeated processing failures. Once exhausted the
	// entry is moved to the dead-letter stream so it stops occupying the main
	// stream while remaining observable and recoverable.
	defaultIngestStreamMaxRetries = 5

	// defaultIngestStreamRetryBaseDelay is the floor between two deliveries of
	// the same continuously failing message. The requirement is >=200ms; the
	// jittered exponential backoff always returns at least this value, so a
	// transient outage cannot be replayed against the downstream at full rate.
	defaultIngestStreamRetryBaseDelay = 200 * time.Millisecond

	// defaultIngestStreamRetryMaxDelay caps the exponential growth so a long
	// outage does not park an entry for minutes once the downstream recovers.
	defaultIngestStreamRetryMaxDelay = 30 * time.Second

	// defaultIngestStreamReapInterval is how often the recovery loop scans
	// the group's pending entries list for retryable and orphaned entries.
	defaultIngestStreamReapInterval = time.Second

	// defaultIngestStreamOrphanMinIdle is how long an entry must sit in the
	// PEL without any retry state before the recovery loop treats its owning
	// consumer as dead (rolling deploy, scale-in, hard crash) and claims it.
	// It is deliberately much larger than the retry backoff: an entry still
	// being processed for the first time must not be stolen out from under a
	// healthy, slow consumer.
	defaultIngestStreamOrphanMinIdle = 30 * time.Second

	// defaultIngestStreamReadBlock is the XREADGROUP BLOCK duration. A bounded
	// block keeps idle Redis commands cheap while still letting the consume
	// loop notice shutdown promptly (at most one block away).
	defaultIngestStreamReadBlock = 2 * time.Second

	// defaultIngestStreamReapCount caps entries claimed per recovery pass so
	// a large backlog is drained in bounded chunks.
	defaultIngestStreamReapCount int64 = 100

	// defaultIngestStreamDLQMaxLen bounds the dead-letter stream so abandoned
	// payloads cannot grow Redis memory without limit.
	defaultIngestStreamDLQMaxLen int64 = 10000

	// dlqStreamSuffix is appended to the main stream ID to name the
	// dead-letter stream (same Redis DB as the ingest stream).
	dlqStreamSuffix = ".dead-letter"

	// retryStateHashSuffix names the Redis HASH holding retry bookkeeping.
	// One field per in-flight/failing stream entry ID; the value is a JSON
	// encoded ingestRetryState. Keeping the state in Redis (not in memory)
	// makes retries survive the pod restart that triggered them.
	retryStateHashSuffix = ".retry-state"
)

// Tunable retry/shutdown knobs. They are package-level vars rather than consts
// so tests can shrink the multi-second timing without env manipulation.
var (
	ingestStreamMaxRetries        = defaultIngestStreamMaxRetries
	ingestStreamRetryBaseDelay    = defaultIngestStreamRetryBaseDelay
	ingestStreamRetryMaxDelay     = defaultIngestStreamRetryMaxDelay
	ingestStreamReapInterval      = defaultIngestStreamReapInterval
	ingestStreamOrphanMinIdle     = defaultIngestStreamOrphanMinIdle
	ingestStreamReadBlock         = defaultIngestStreamReadBlock
	ingestStreamReapCount         = defaultIngestStreamReapCount
	ingestStreamDLQMaxLen         = defaultIngestStreamDLQMaxLen
	ingestStreamGracefulDrainTime = 3 * time.Second
)

// Failure reason classes. They are deliberately low-cardinality: the metrics
// label must stay cheap even under a poison-message storm.
const (
	failureReasonDecompress     = "decompress"
	failureReasonDeserialize    = "deserialize"
	failureReasonIngestionLogDB = "ingestion_log_db"
)

// ErrMalformedStreamEntry marks an entry whose payload cannot be decoded at
// all (decompression or protobuf unmarshal). Such entries cannot succeed by
// retrying forever, but they still get the full bounded retry budget before
// being dead-lettered, so a transient shared resource failure is not confused
// with a permanently bad payload.
var ErrMalformedStreamEntry = errors.New("malformed stream entry")

// ingestRetryState is the persisted per-entry retry bookkeeping.
type ingestRetryState struct {
	Attempts        int    `json:"attempts"`
	NotBeforeUnixMs int64  `json:"not_before_unix_ms"`
	LastError       string `json:"last_error"`
	Reason          string `json:"reason"`
	FirstFailureMs  int64  `json:"first_failure_unix_ms"`
}

// retryBackoff returns the delay before the next delivery of an entry that has
// already failed `attempt` times. It is exponential with full jitter and is
// clamped to [ingestStreamRetryBaseDelay, ingestStreamRetryMaxDelay], so the
// observed gap between two consecutive deliveries of the same entry is never
// shorter than the configured 200ms floor.
func retryBackoff(attempt int, rng *rand.Rand) time.Duration {
	base := ingestStreamRetryBaseDelay
	max := ingestStreamRetryMaxDelay
	if max < base {
		max = base
	}

	// Exponential growth on the attempt number (1-based): base * 2^(attempt-1).
	d := base
	for i := 1; i < attempt && d < max; i++ {
		d *= 2
		if d > max {
			d = max
			break
		}
	}

	// Full jitter within [base, d] keeps the floor intact while scattering
	// retry storms across clients.
	span := d - base
	if span <= 0 {
		return base
	}
	return base + time.Duration(rng.Int63n(int64(span)+1))
}

// streamRetryManager owns the Redis-backed retry state, the recovery
// (XAUTOCLAIM) loop and the dead-letter stream. All retry bookkeeping lives in
// Redis so any pod in the consumer group can recover any entry; nothing about
// an in-flight entry is held only in the memory of the pod that read it.
type streamRetryManager struct {
	client       RedisClient
	streamID     string
	group        string
	consumer     string
	dlqStreamID  string
	retryHashKey string
	logger       *slog.Logger
	metrics      Metrics
	rngMu        sync.Mutex
	rng          *rand.Rand
	now          func() time.Time
}

func newStreamRetryManager(client RedisClient, streamID, group, consumer string, logger *slog.Logger, metrics Metrics) *streamRetryManager {
	return &streamRetryManager{
		client:       client,
		streamID:     streamID,
		group:        group,
		consumer:     consumer,
		dlqStreamID:  streamID + dlqStreamSuffix,
		retryHashKey: streamID + retryStateHashSuffix,
		logger:       logger,
		metrics:      metrics,
		rng:          rand.New(rand.NewSource(time.Now().UnixNano())),
		now:          time.Now,
	}
}

func (m *streamRetryManager) jitteredBackoff(attempt int) time.Duration {
	m.rngMu.Lock()
	defer m.rngMu.Unlock()
	return retryBackoff(attempt, m.rng)
}

// loadState returns the persisted retry state for an entry, or nil when the
// entry has no recorded failure (first delivery or a state that was cleaned
// up). A Redis error is returned to the caller rather than swallowed because
// treating an unreadable state as "fresh" would reset an entry's retry budget.
func (m *streamRetryManager) loadState(ctx context.Context, entryID string) (*ingestRetryState, error) {
	raw, err := m.client.HGet(ctx, m.retryHashKey, entryID).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load retry state for %s: %w", entryID, err)
	}
	var st ingestRetryState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return nil, fmt.Errorf("decode retry state for %s: %w", entryID, err)
	}
	return &st, nil
}

func (m *streamRetryManager) saveState(ctx context.Context, entryID string, st *ingestRetryState) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("encode retry state for %s: %w", entryID, err)
	}
	if err := m.client.HSet(ctx, m.retryHashKey, entryID, raw).Err(); err != nil {
		return fmt.Errorf("save retry state for %s: %w", entryID, err)
	}
	return nil
}

func (m *streamRetryManager) clearState(ctx context.Context, entryID string) {
	if err := m.client.HDel(ctx, m.retryHashKey, entryID).Err(); err != nil {
		// Best effort: a stale field only occupies a little memory; the entry
		// itself is already gone from the stream, so nothing re-reads it.
		m.logger.Warn("failed to clear retry state", "error", err, "redis_stream_msg_id", entryID)
	}
}

// registerFailure records a processing failure for an entry and decides its
// disposition. The entry stays in the group PEL either way (it is never
// acknowledged on failure):
//
//   - attempts still within budget: its not-before time is set to now+backoff
//     and the recovery loop re-delivers it once that delay elapses, without
//     blocking any other entry.
//   - attempts exhausted: the payload is copied to the dead-letter stream and
//     the original is acknowledged and deleted, giving up its main-stream
//     slot while preserving the data for offline inspection/replay.
func (m *streamRetryManager) registerFailure(ctx context.Context, msg redis.XMessage, reason string, cause error) error {
	entryID := msg.ID
	st, err := m.loadState(ctx, entryID)
	if err != nil {
		return err
	}
	if st == nil {
		st = &ingestRetryState{FirstFailureMs: m.now().UnixMilli()}
	}
	st.Attempts++
	st.LastError = cause.Error()
	st.Reason = reason
	if st.FirstFailureMs == 0 {
		st.FirstFailureMs = m.now().UnixMilli()
	}

	if st.Attempts > ingestStreamMaxRetries {
		return m.deadLetter(ctx, msg, st, cause)
	}

	delay := m.jitteredBackoff(st.Attempts)
	st.NotBeforeUnixMs = m.now().Add(delay).UnixMilli()
	if err := m.saveState(ctx, entryID, st); err != nil {
		return err
	}
	m.metrics.RecordIngestStreamRetry(ctx, reason)
	m.logger.Warn("ingest stream entry processing failed; scheduled for retry with backoff",
		"redis_stream_msg_id", entryID,
		"attempt", st.Attempts,
		"max_retries", ingestStreamMaxRetries,
		"backoff_ms", delay.Milliseconds(),
		"reason", reason,
		"error", cause.Error())
	return nil
}

// deadLetter copies the failed entry to the bounded dead-letter stream, then
// removes it from the main stream + PEL. The DLQ write happens first: if the
// process dies between the two operations the entry is still in the main
// stream PEL and gets re-claimed, so the only possible duplicate is in the
// DLQ, never silent loss from the main path.
func (m *streamRetryManager) deadLetter(ctx context.Context, msg redis.XMessage, st *ingestRetryState, cause error) error {
	dlqValues := make(map[string]any, len(msg.Values)+5)
	for k, v := range msg.Values {
		dlqValues[k] = v
	}
	dlqValues["original_stream_id"] = msg.ID
	dlqValues["dead_letter_at_unix_ms"] = strconv.FormatInt(m.now().UnixMilli(), 10)
	dlqValues["failure_reason"] = st.Reason
	dlqValues["attempts"] = strconv.Itoa(st.Attempts)
	dlqValues["last_error"] = st.LastError

	addErr := m.client.XAdd(ctx, &redis.XAddArgs{
		Stream: m.dlqStreamID,
		MaxLen: ingestStreamDLQMaxLen,
		Approx: true,
		Values: dlqValues,
	}).Err()
	if addErr != nil {
		// Do not remove the original: leaving it in the PEL lets a later
		// recovery pass retry the DLQ write instead of losing the payload.
		return fmt.Errorf("write dead-letter entry for %s: %w", msg.ID, addErr)
	}

	if err := m.ackAndDelete(ctx, msg.ID); err != nil {
		return err
	}
	m.clearState(ctx, msg.ID)

	m.metrics.RecordIngestStreamDeadLetter(ctx, st.Reason)
	m.logger.Error("ingest stream entry exhausted retries and was moved to the dead-letter stream",
		"redis_stream_msg_id", msg.ID,
		"dead_letter_stream", m.dlqStreamID,
		"attempts", st.Attempts,
		"reason", st.Reason,
		"error", cause.Error())

	sentry.CaptureError(
		fmt.Errorf("ingest stream entry dead-lettered after %d attempts: %w", st.Attempts, cause),
		nil,
		"Ingestion stream dead letter",
		map[string]any{
			"redis_stream_msg_id": msg.ID,
			"dead_letter_stream":  m.dlqStreamID,
			"attempts":            st.Attempts,
			"reason":              st.Reason,
			"consumer":            m.consumer,
		},
	)
	return nil
}

// ackAndDelete acknowledges an entry and then deletes it, in that fixed
// order. Ack-before-delete is the ordering that makes the two states
// consistent under any crash:
//
//   - crash before XACK: nothing happened; the entry is still in the PEL and
//     is redelivered by the recovery loop (the DB write is idempotent on the
//     entity hash, so redelivery cannot create duplicate ingestion records).
//   - crash between XACK and XDEL: the entry is acknowledged but still in the
//     stream; it can never be consumed again, and a reclaim/trim pass removes
//     it. There is no window where it is deleted but not persisted, because
//     the caller only reaches here after the database write committed.
//
// Both commands are individually retried by the go-redis client; if XACK
// succeeds but XDEL fails, the entry is invisible to consumers yet still
// counted in XLEN, which is logged loudly by the caller rather than hidden.
func (m *streamRetryManager) ackAndDelete(ctx context.Context, entryID string) error {
	if err := m.client.XAck(ctx, m.streamID, m.group, entryID).Err(); err != nil {
		return fmt.Errorf("ack stream entry %s: %w", entryID, err)
	}
	if err := m.client.XDel(ctx, m.streamID, entryID).Err(); err != nil {
		return fmt.Errorf("delete stream entry %s: %w", entryID, err)
	}
	return nil
}

// runReaper periodically claims two classes of entries from the consumer
// group PEL and hands them to process:
//
//  1. Retryable entries whose recorded not-before time has elapsed. These are
//     claimed with the 200ms retry floor as min-idle; entries without retry
//     state (i.e. healthy first attempts) are skipped so the reaper never
//     steals work from a live consumer.
//  2. Orphaned entries that have been idle past ingestStreamOrphanMinIdle
//     without any retry state — their consumer died (deploy/scale-in/crash)
//     without finishing the batch. Claiming them puts the data back in flight.
//
// XAUTOCLAIM atomically transfers PEL ownership to this consumer, so multiple
// reconciler pods running the reaper cannot both process the same entry.
func (p *IngestionProcessor) runReaper(ctx context.Context) {
	ticker := time.NewTicker(ingestStreamReapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.reapOnce(ctx)
		}
	}
}

func (p *IngestionProcessor) reapOnce(ctx context.Context) {
	// A reaper run must not be cut short by the shutdown signal mid-claim:
	// every entry it claims is either processed to completion or left in this
	// consumer's PEL, which the next pod's orphan sweep recovers. Detaching
	// from the parent ctx gives each claimed entry its own bounded window.
	// The window is capped below the graceful drain timeout so that a reaper
	// pass already in flight at shutdown leaves headroom for the consume loop's
	// in-flight entry instead of consuming the whole budget.
	reapTimeout := ingestStreamGracefulDrainTime - ingestStreamReadBlock
	if reapTimeout <= 0 {
		reapTimeout = ingestStreamGracefulDrainTime
	}
	reapCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reapTimeout)
	defer cancel()

	p.reapRetryable(reapCtx)
	if reapCtx.Err() != nil {
		return
	}
	p.reapOrphans(reapCtx)
}

// reapRetryable redelivers entries that have explicit retry state and whose
// not-before time has elapsed. It enumerates the retry-state HASH rather than
// the whole PEL and claims entries by ID with XCLAIM: a healthy in-flight
// entry has no retry state, so this sweep can never steal it from a live
// consumer (which would reset its idle timer and hide it from the orphan
// sweep). XCLAIM is atomic per entry, so multiple pods cannot both take it.
func (p *IngestionProcessor) reapRetryable(ctx context.Context) {
	ids, err := p.redisStreamClient.HKeys(ctx, p.retryMgr.retryHashKey).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		if ctx.Err() == nil {
			p.logger.Warn("retry sweep could not enumerate retry state", "error", err)
		}
		return
	}
	nowMs := p.retryMgr.now().UnixMilli()
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		st, err := p.retryMgr.loadState(ctx, id)
		if err != nil || st == nil {
			continue
		}
		if nowMs < st.NotBeforeUnixMs {
			continue
		}
		msgs, claimErr := p.redisStreamClient.XClaim(ctx, &redis.XClaimArgs{
			Stream:   p.redisStreamID,
			Group:    p.redisConsumerGroup,
			Consumer: p.consumerName(),
			MinIdle:  ingestStreamRetryBaseDelay,
			Messages: []string{id},
		}).Result()
		if claimErr != nil {
			if !isRedisNoGroupErr(claimErr) && ctx.Err() == nil {
				p.logger.Warn("retry sweep XCLAIM failed", "error", claimErr, "redis_stream_msg_id", id)
			}
			continue
		}
		for _, msg := range msgs {
			p.processOne(ctx, msg)
		}
	}
}

// reapOrphans claims entries whose consumer has been silent far longer than
// any normal processing batch takes, recovering work abandoned by a dead pod.
func (p *IngestionProcessor) reapOrphans(ctx context.Context) {
	start := "0-0"
	for {
		msgs, next, err := p.redisStreamClient.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   p.redisStreamID,
			Group:    p.redisConsumerGroup,
			Consumer: p.consumerName(),
			MinIdle:  ingestStreamOrphanMinIdle,
			Start:    start,
			Count:    ingestStreamReapCount,
		}).Result()
		if err != nil {
			if !isRedisNoGroupErr(err) && ctx.Err() == nil {
				p.logger.Warn("orphan sweep XAUTOCLAIM failed", "error", err)
			}
			return
		}
		for _, msg := range msgs {
			if ctx.Err() != nil {
				return
			}
			st, err := p.retryMgr.loadState(ctx, msg.ID)
			if err != nil {
				p.logger.Warn("orphan sweep could not load entry state; leaving for next pass",
					"error", err, "redis_stream_msg_id", msg.ID)
				continue
			}
			if st != nil {
				// Managed by the retry sweep; do not double-process.
				continue
			}
			p.logger.Warn("reclaimed stream entry orphaned by a dead consumer",
				"redis_stream_msg_id", msg.ID, "min_idle", ingestStreamOrphanMinIdle)
			p.processOne(ctx, msg)
		}
		if next == "0-0" || len(msgs) == 0 {
			return
		}
		start = next
	}
}

func isRedisNoGroupErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}
