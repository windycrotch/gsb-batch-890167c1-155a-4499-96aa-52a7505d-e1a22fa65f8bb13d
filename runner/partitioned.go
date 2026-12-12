package runner

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/hugolhafner/go-streams/errorhandler"
	"github.com/hugolhafner/go-streams/kafka"
	"github.com/hugolhafner/go-streams/logger"
	streamsotel "github.com/hugolhafner/go-streams/otel"
	"github.com/hugolhafner/go-streams/task"
	"github.com/hugolhafner/go-streams/topology"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
	"go.opentelemetry.io/otel/trace"
)

var _ Runner = (*PartitionedRunner)(nil)
var _ kafka.RebalanceCallback = (*PartitionedRunner)(nil)

// PartitionedRunner processes records in parallel, with one goroutine per partition
type PartitionedRunner struct {
	consumer    kafka.Consumer
	producer    kafka.Producer
	taskManager task.Manager
	topology    *topology.Topology

	errorHandler errorhandler.Handler
	config       PartitionedConfig

	workers map[kafka.TopicPartition]*partitionWorker
	mu      sync.RWMutex

	// pendingRecords holds records that couldn't be dispatched because the worker channel was full
	// processed FIFO before new records from Poll
	pendingRecords map[kafka.TopicPartition][]kafka.ConsumerRecord
	pausedTPs      map[kafka.TopicPartition]struct{}
	pendingMu      sync.Mutex

	// capacityCh is signaled by backpressured workers when their queue drains
	// to resumeDepth, waking drainLoop without waiting for the next poll
	capacityCh chan struct{}

	// shutdownCh is closed once when shutdown begins, stopping the
	// reconciliation loop even if its context is still alive.
	shutdownCh   chan struct{}
	shutdownOnce sync.Once

	errCh chan error

	runCtx context.Context

	logger    logger.Logger
	telemetry *streamsotel.Telemetry

	observableRegs []metric.Registration
}

// NewPartitionedRunner creates a factory function for PartitionedRunner
func NewPartitionedRunner(opts ...PartitionedOption) Factory {
	config := defaultPartitionedConfig()
	for _, opt := range opts {
		opt.applyPartitioned(&config)
	}

	return func(
		t *topology.Topology,
		f task.Factory,
		consumer kafka.Consumer,
		producer kafka.Producer,
		telemetry *streamsotel.Telemetry,
	) (Runner, error) {
		l := config.Logger.With("component", "runner", "runner", "partitioned")

		return &PartitionedRunner{
			consumer:    consumer,
			producer:    producer,
			taskManager: task.NewManager(f, producer, config.Logger),
			topology:    t,
			errorHandler: errorhandler.NewPhaseRouter(
				config.ErrorHandler, config.SerdeErrorHandler,
				config.ProcessingErrorHandler, config.ProductionErrorHandler,
			),
			config:         config,
			workers:        make(map[kafka.TopicPartition]*partitionWorker),
			pendingRecords: make(map[kafka.TopicPartition][]kafka.ConsumerRecord),
			pausedTPs:      make(map[kafka.TopicPartition]struct{}),
			capacityCh:     make(chan struct{}, 1),
			shutdownCh:     make(chan struct{}),
			errCh:          make(chan error, 1),
			logger:         l,
			telemetry:      telemetry,
		}, nil
	}
}

func (r *PartitionedRunner) registerObservables() error {
	if err := r.registerDepthGauge(r.telemetry.PartitionedQueueDepth, r.WorkerQueueDepths); err != nil {
		return err
	}

	return r.registerDepthGauge(r.telemetry.PartitionedPausedDepth, r.PendingDepths)
}

func (r *PartitionedRunner) registerDepthGauge(
	gauge metric.Int64ObservableGauge, depths func() map[kafka.TopicPartition]int,
) error {
	reg, err := r.telemetry.RegisterCallback(
		func(_ context.Context, observer metric.Observer) error {
			for tp, depth := range depths() {
				observer.ObserveInt64(
					gauge, int64(depth), metric.WithAttributes(
						semconv.MessagingDestinationName(tp.Topic),
						semconv.MessagingDestinationPartitionID(strconv.FormatInt(int64(tp.Partition), 10)),
					),
				)
			}

			return nil
		}, gauge,
	)
	if err != nil {
		return err
	}

	r.observableRegs = append(r.observableRegs, reg)

	return nil
}

// Run starts the partitioned runner and blocks until the context is cancelled
// or a fatal error occurs.
func (r *PartitionedRunner) Run(ctx context.Context) error {
	// The worker/reconcile lifecycle is owned by Run and is torn down
	// explicitly inside shutdown (ordered pending handoff followed by a
	// drain). It is intentionally not derived from the caller context:
	// caller cancellation only stops the poll loop; shutting workers down
	// via context cancellation concurrently would race the handoff of
	// records still held in pendingRecords.
	runCtx, cancelRun := context.WithCancel(context.Background())
	r.runCtx = runCtx
	defer cancelRun()
	// Registered after cancelRun so shutdown runs first on return; the
	// deferred cancelRun then releases any worker contexts still alive.
	defer r.shutdown()

	if err := r.registerObservables(); err != nil {
		return fmt.Errorf("failed to register telemetry observables: %w", err)
	}

	topics := r.topology.SourceTopics()
	if err := r.consumer.Subscribe(topics, r); err != nil {
		return fmt.Errorf("failed to subscribe to topics: %w", err)
	}

	go r.drainLoop(runCtx)

	r.logger.Info("Partitioned runner started", "topics", topics)

	return runPollLoop(ctx, r.logger, r.errCh, r.config.PollErrorBackoff, r.doPoll)
}

func (r *PartitionedRunner) doPoll(ctx context.Context) error {
	// process pending before new Poll
	r.dispatchPending(ctx)

	tel := r.telemetry
	pollStart := time.Now()

	var receiveSpan trace.Span
	ctx, receiveSpan = tel.Tracer.Start(
		ctx, "receive",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingOperationTypeReceive,
		),
	)
	records, err := r.consumer.Poll(ctx)

	if err != nil {
		receiveSpan.RecordError(err)
		receiveSpan.End()

		tel.PollDuration.Record(
			ctx, time.Since(pollStart).Seconds(), metric.WithAttributes(
				streamsotel.AttrPollStatus.String(streamsotel.StatusError),
			),
		)
		return fmt.Errorf("%w: %w", ErrPoll, err)
	}

	tel.PollDuration.Record(
		ctx, time.Since(pollStart).Seconds(), metric.WithAttributes(
			streamsotel.AttrPollStatus.String(streamsotel.StatusSuccess),
		),
	)
	tel.PollRecords.Record(ctx, int64(len(records)))

	receiveSpan.SetAttributes(semconv.MessagingBatchMessageCount(len(records)))
	receiveSpan.End()

	if len(records) == 0 {
		r.logger.Debug("No records received from poll")
		return nil
	}

	r.logger.Debug("Polled records", "count", len(records))

	for _, record := range records {
		tel.MessagesConsumed.Add(
			ctx, 1, metric.WithAttributes(
				semconv.MessagingDestinationName(record.Topic),
				semconv.MessagingDestinationPartitionID(strconv.FormatInt(int64(record.Partition), 10)),
			),
		)
		tp := record.TopicPartition()

		worker, ok := r.getWorker(tp)
		if !ok {
			// The partition was revoked and its worker detached; the record
			// is not marked, so the upstream commits/redelivers it. Never
			// process it against a stale task.
			r.logger.Warn(
				"No worker for partition, may have been rebalanced; leaving record for upstream redelivery",
				"topic", tp.Topic,
				"partition", tp.Partition,
				"offset", record.Offset,
			)
			continue
		}

		// A partition already in backpressure buffers every record in FIFO
		// order until reconciliation resumes it.
		r.pendingMu.Lock()
		_, paused := r.pausedTPs[tp]
		r.pendingMu.Unlock()
		if paused {
			r.pendingMu.Lock()
			r.pendingRecords[tp] = append(r.pendingRecords[tp], record)
			r.pendingMu.Unlock()
			continue
		}

		if worker.TrySubmit(ctx, record) {
			continue
		}

		if worker.IsStopped() {
			r.logger.Warn(
				"Worker stopped while dispatching record; leaving it uncommitted for upstream redelivery",
				"topic", tp.Topic,
				"partition", tp.Partition,
				"offset", record.Offset,
			)
			continue
		}

		// Queue full: enter the paused episode. Re-check the paused set
		// under the lock because reconciliation/revocation may have changed
		// the state while we were submitting.
		r.pendingMu.Lock()
		if _, paused := r.pausedTPs[tp]; paused {
			r.pendingRecords[tp] = append(r.pendingRecords[tp], record)
			r.pendingMu.Unlock()
			continue
		}
		r.pendingRecords[tp] = append(r.pendingRecords[tp], record)
		r.pausedTPs[tp] = struct{}{}
		worker.setBackpressured(true)
		r.consumer.PausePartitions(tp)
		r.pendingMu.Unlock()

		// re-check capacity in case the worker drained to the watermark before
		// the backpressured flag was set (it won't signal again until its next
		// dequeue); the reconcile ticker is a further backstop.
		worker.notifyCapacity()
		r.kickReconcile()

		r.recordBackpressureEvent(ctx, tp, streamsotel.BackpressureEventPaused)
		r.logger.Warn(
			"Paused partition due to backpressure",
			"topic", tp.Topic,
			"partition", tp.Partition,
		)
	}

	return nil
}

// kickReconcile wakes the drain loop immediately; the signal is coalesced into
// the single buffered capacity slot and is safe to call from any goroutine.
func (r *PartitionedRunner) kickReconcile() {
	select {
	case r.capacityCh <- struct{}{}:
	default:
	}
}

// dispatchPending flushes buffered records for pausedTPs partitions via TrySubmit.
// A partition is resumed once its pendingRecords records are fully flushed AND its
// worker queue has drained to the resume watermark
func (r *PartitionedRunner) dispatchPending(ctx context.Context) {
	for _, tp := range r.flushPending(ctx) {
		r.recordBackpressureEvent(ctx, tp, streamsotel.BackpressureEventResumed)
		r.logger.Info(
			"Resumed partition after backpressure drain",
			"topic", tp.Topic,
			"partition", tp.Partition,
		)
	}
}

// flushPending dispatches buffered records and resumes drained partitions,
// returning the partitions it resumed.
//
// The resume decision is a strict hysteresis invariant, evaluated while
// holding pendingMu together with the paused-set transition: a partition is
// resumed only when (a) its pending backlog has been fully handed to the
// worker and (b) the worker queue depth is at or below the resume watermark.
// Because every dispatch into a paused partition goes through this same lock
// and the consumer stays paused until the transition, the depth cannot grow
// between the watermark check and the resume.
func (r *PartitionedRunner) flushPending(ctx context.Context) []kafka.TopicPartition {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()

	var resumed []kafka.TopicPartition

	for tp := range r.pausedTPs {
		worker, ok := r.getWorker(tp)
		if !ok {
			// Defensive: revocation/shutdown own record disposal and clear
			// these maps under the same lock. If a stale entry remains, do
			// not leave the partition paused forever.
			r.logger.Warn(
				"Paused partition has no worker; clearing stale backpressure state",
				"topic", tp.Topic,
				"partition", tp.Partition,
				"pending", len(r.pendingRecords[tp]),
			)
			delete(r.pendingRecords, tp)
			delete(r.pausedTPs, tp)
			continue
		}

		records := r.pendingRecords[tp]
		dispatched := 0
		for _, rec := range records {
			if !worker.TrySubmit(ctx, rec) {
				break
			}
			dispatched++
		}

		if dispatched < len(records) {
			// Queue still full: keep the remainder buffered and stay paused.
			r.pendingRecords[tp] = records[dispatched:]
			continue
		}
		delete(r.pendingRecords, tp)

		// The worker only consumes from its queue while paused, so a depth at
		// or below the watermark here cannot grow before the resume applies.
		if !worker.atResumeWatermark() {
			continue
		}

		delete(r.pausedTPs, tp)
		worker.setBackpressured(false)
		r.consumer.ResumePartitions(tp)
		resumed = append(resumed, tp)
	}

	return resumed
}

// drainLoop reconciles backpressure state whenever a backpressured worker
// signals capacity (edge-triggered, coalesced), and additionally on a fixed
// ticker (level-triggered safety net) so a lost or coalesced wake-up can
// never leave a paused partition stuck after its queue reaches the
// watermark.
func (r *PartitionedRunner) drainLoop(ctx context.Context) {
	ticker := time.NewTicker(r.config.ReconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.shutdownCh:
			return
		case <-r.capacityCh:
			r.dispatchPending(ctx)
		case <-ticker.C:
			r.dispatchPending(ctx)
		}
	}
}

func (r *PartitionedRunner) recordBackpressureEvent(ctx context.Context, tp kafka.TopicPartition, event string) {
	r.telemetry.BackpressureEvents.Add(
		ctx, 1, metric.WithAttributes(
			semconv.MessagingDestinationName(tp.Topic),
			semconv.MessagingDestinationPartitionID(strconv.FormatInt(int64(tp.Partition), 10)),
			streamsotel.AttrBackpressureEvent.String(event),
		),
	)
}

func (r *PartitionedRunner) getWorker(tp kafka.TopicPartition) (*partitionWorker, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	worker, ok := r.workers[tp]
	return worker, ok
}

func (r *PartitionedRunner) OnAssigned(ctx context.Context, partitions []kafka.TopicPartition) {
	r.logger.Info("Partitions assigned", "partitions", partitions)

	r.telemetry.RebalanceCount.Add(
		ctx, 1, metric.WithAttributes(
			streamsotel.AttrRebalanceType.String(streamsotel.RebalanceTypeAssigned),
		),
	)

	// A rebalance assignment arriving while Run is shutting down must not
	// start a fresh worker that the shutdown drain will never see.
	select {
	case <-r.shutdownCh:
		r.logger.Warn("Ignoring partition assignment during runner shutdown", "partitions", partitions)
		return
	default:
	}

	if err := r.taskManager.CreateTasks(partitions); err != nil {
		r.logger.Error("Failed to create tasks for assigned partitions", "error", err)
		emitError(r.errCh, r.logger, fmt.Errorf("failed to create tasks: %w", err))
		return
	}

	r.telemetry.TasksActive.Add(
		ctx, int64(len(partitions)), metric.WithAttributes(
			streamsotel.AttrRunnerType.String(streamsotel.RunnerTypePartitioned),
		),
	)

	r.mu.Lock()
	defer r.mu.Unlock()

	for _, tp := range partitions {
		if _, exists := r.workers[tp]; exists {
			r.logger.Warn("Worker already exists for partition", "partition", tp)
			continue
		}

		t, ok := r.taskManager.TaskFor(tp)
		if !ok {
			r.logger.Error("No task found for partition after creation", "partition", tp)
			continue
		}

		worker := newPartitionWorker(
			tp,
			t,
			r.consumer,
			r.producer,
			r.errorHandler,
			r.config.ChannelBufferSize,
			int(r.config.ResumeThreshold*float64(r.config.ChannelBufferSize)),
			r.capacityCh,
			r.config.WorkerShutdownTimeout,
			r.errCh,
			r.logger,
			r.telemetry,
		)

		r.workers[tp] = worker

		// make sure partition is resumed in case it was paused when revoked but then reassigned to this runner
		// should be a no-op if the partition wasn't paused
		r.consumer.ResumePartitions(tp)

		worker.Start(r.runCtx)

		r.logger.Debug("Started worker for partition", "partition", tp)
	}
}

// revokedWorker pairs a detached worker with the pending backlog that must
// be handed to it before its drain.
type revokedWorker struct {
	tp      kafka.TopicPartition
	worker  *partitionWorker
	pending []kafka.ConsumerRecord
}

func (r *PartitionedRunner) OnRevoked(ctx context.Context, partitions []kafka.TopicPartition) {
	r.logger.Info("Partitions revoked", "partitions", partitions)

	r.telemetry.RebalanceCount.Add(
		ctx, 1, metric.WithAttributes(
			streamsotel.AttrRebalanceType.String(streamsotel.RebalanceTypeRevoked),
		),
	)

	// 1) Detach backpressure bookkeeping and take ownership of the pending
	//    backlog under the same lock reconciliation uses. The slices are
	//    moved into the drain targets below — never deleted and abandoned.
	r.pendingMu.Lock()
	pendingByTP := make(map[kafka.TopicPartition][]kafka.ConsumerRecord, len(partitions))
	for _, tp := range partitions {
		if recs := r.pendingRecords[tp]; len(recs) > 0 {
			pendingByTP[tp] = recs
		}
		delete(r.pendingRecords, tp)
		delete(r.pausedTPs, tp)
	}
	r.pendingMu.Unlock()

	// 2) Detach workers from the map immediately so poll/reconcile paths no
	//    longer dispatch into the revoked generation. The worker instances
	//    are drained privately below.
	r.mu.Lock()
	targets := make([]revokedWorker, 0, len(partitions))
	for _, tp := range partitions {
		worker, exists := r.workers[tp]
		if !exists {
			continue
		}
		delete(r.workers, tp)
		targets = append(targets, revokedWorker{tp: tp, worker: worker, pending: pendingByTP[tp]})
	}
	r.mu.Unlock()

	// 3) Explicitly dispose every in-memory record: hand the FIFO backlog
	//    into the worker queue and drain the worker to completion within the
	//    per-worker timeout. On timeout the worker is hard-stopped and the
	//    records left unmarked are redelivered by the upstream.
	var wg sync.WaitGroup
	for _, target := range targets {
		wg.Add(1)
		go func(tw revokedWorker) {
			defer wg.Done()
			r.drainRevokedWorker(tw)
		}(target)
	}
	wg.Wait()

	// 4) Commit offsets of all successfully processed records so the next
	//    assignment resumes after them and does not reprocess committed
	//    records.
	commitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := r.consumer.Commit(commitCtx); err != nil {
		r.logger.Error("Failed to commit offsets on revoke", "error", err)
	}
	cancel()

	// 5) Close and delete the per-partition tasks.
	if err := r.taskManager.CloseTasks(partitions); err != nil {
		r.logger.Error("Failed to close tasks for revoked partitions", "error", err)
	}
	if err := r.taskManager.DeleteTasks(partitions); err != nil {
		r.logger.Error("Failed to delete tasks for revoked partitions", "error", err)
	}

	r.telemetry.TasksActive.Add(
		ctx, -int64(len(partitions)), metric.WithAttributes(
			streamsotel.AttrRunnerType.String(streamsotel.RunnerTypePartitioned),
		),
	)

	r.logger.Debug("Completed handling partition revocation", "partitions", partitions)
}

// drainRevokedWorker hands the runner-level pending backlog to a revoked
// worker in FIFO order and then requests a full queue drain.
func (r *PartitionedRunner) drainRevokedWorker(tw revokedWorker) {
	timeout := r.config.WorkerShutdownTimeout

	if tw.worker.IsDone() {
		r.logger.Warn(
			"Revoked worker already exited; its buffered records stay uncommitted and will be redelivered",
			"topic", tw.tp.Topic,
			"partition", tw.tp.Partition,
			"pending", len(tw.pending),
		)
		return
	}

	if len(tw.pending) > 0 {
		enqCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		for _, rec := range tw.pending {
			if err := tw.worker.Submit(enqCtx, rec); err != nil {
				r.logger.Error(
					"Failed to hand pending record to revoked worker; it stays uncommitted and will be redelivered",
					"topic", tw.tp.Topic,
					"partition", tw.tp.Partition,
					"offset", rec.Offset,
					"error", err,
				)
				break
			}
		}
	}

	if err := tw.worker.DrainAndWait(timeout); err != nil {
		r.logger.Warn(
			"Timed out draining revoked partition worker; unprocessed records remain eligible for upstream redelivery",
			"topic", tw.tp.Topic,
			"partition", tw.tp.Partition,
			"pending", len(tw.pending),
			"error", err,
		)
		tw.worker.Stop()
		return
	}

	r.logger.Info(
		"Revoked partition worker drained; buffered records disposed",
		"topic", tw.tp.Topic,
		"partition", tw.tp.Partition,
		"pending", len(tw.pending),
		"queue_depth", tw.worker.QueueDepth(),
	)
}

// shutdown gracefully stops all workers and commits final offsets. It is
// idempotent and runs once from Run's deferred call.
func (r *PartitionedRunner) shutdown() {
	r.shutdownOnce.Do(r.shutdownRun)
}

// shutdownWorkerTarget pairs a worker with the pending backlog owned by its
// partition at shutdown time.
type shutdownWorkerTarget struct {
	tp     kafka.TopicPartition
	worker *partitionWorker
}

func (r *PartitionedRunner) shutdownRun() {
	r.logger.Info("Shutting down partitioned runner")

	// Stop the reconciliation loop first so it cannot mutate backpressure
	// state while the ordered drain below is in progress.
	close(r.shutdownCh)

	// Take ownership of the pending backlog under pendingMu; the lock also
	// serializes against any in-flight flushPending. Pending records are NOT
	// discarded: they are handed to their workers for draining below.
	r.pendingMu.Lock()
	pendingByTP := make(map[kafka.TopicPartition][]kafka.ConsumerRecord, len(r.pendingRecords))
	for tp, recs := range r.pendingRecords {
		pendingByTP[tp] = recs
	}
	r.pendingRecords = make(map[kafka.TopicPartition][]kafka.ConsumerRecord)
	r.pausedTPs = make(map[kafka.TopicPartition]struct{})
	r.pendingMu.Unlock()

	r.mu.RLock()
	targets := make([]shutdownWorkerTarget, 0, len(r.workers))
	for tp, worker := range r.workers {
		targets = append(targets, shutdownWorkerTarget{tp: tp, worker: worker})
	}
	r.mu.RUnlock()

	// Drain every worker concurrently, handing over its partition's pending
	// backlog first. The phase is bounded by DrainTimeout so Run returns
	// within the shutdown budget; workers still stuck after the deadline are
	// hard-stopped and their unmarked records are redelivered upstream.
	var wg sync.WaitGroup
	for _, target := range targets {
		wg.Add(1)
		go func(t shutdownWorkerTarget) {
			defer wg.Done()
			r.drainShutdownWorker(t.tp, t.worker, pendingByTP[t.tp])
		}(target)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		r.logger.Debug("All workers drained during shutdown")
	case <-time.After(r.config.DrainTimeout):
		r.logger.Warn(
			"Timeout waiting for workers to drain during shutdown; unprocessed records remain eligible for upstream redelivery",
			"drain_timeout", r.config.DrainTimeout,
		)
		for _, target := range targets {
			target.worker.Stop()
		}
	}

	commitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := r.consumer.Commit(commitCtx); err != nil {
		r.logger.Error("Failed to commit offsets during shutdown", "error", err)
	}
	cancel()

	flushCtx, flushCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := r.producer.Flush(flushCtx); err != nil {
		r.logger.Error("Failed to flush producer during shutdown", "error", err)
	}
	flushCancel()

	if err := r.taskManager.Close(); err != nil {
		r.logger.Error("Failed to close task manager", "error", err)
	}

	for _, reg := range r.observableRegs {
		if err := reg.Unregister(); err != nil {
			r.logger.Error("Failed to unregister telemetry observable", "error", err)
		}
	}

	r.logger.Info("Partitioned runner shutdown complete")
}

// drainShutdownWorker hands the partition's pending backlog to the worker in
// FIFO order and then requests a full queue drain within WorkerShutdownTimeout.
func (r *PartitionedRunner) drainShutdownWorker(
	tp kafka.TopicPartition, worker *partitionWorker, pending []kafka.ConsumerRecord,
) {
	timeout := r.config.WorkerShutdownTimeout

	if worker.IsDone() {
		r.logger.Warn(
			"Shutdown worker already exited; its buffered records stay uncommitted and will be redelivered",
			"topic", tp.Topic,
			"partition", tp.Partition,
			"pending", len(pending),
		)
		return
	}

	if len(pending) > 0 {
		enqCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		for _, rec := range pending {
			if err := worker.Submit(enqCtx, rec); err != nil {
				r.logger.Error(
					"Failed to hand pending record to shutting-down worker; it stays uncommitted and will be redelivered",
					"topic", tp.Topic,
					"partition", tp.Partition,
					"offset", rec.Offset,
					"error", err,
				)
				break
			}
		}
	}

	if err := worker.DrainAndWait(timeout); err != nil {
		r.logger.Warn(
			"Timed out draining worker during shutdown; unprocessed records remain eligible for upstream redelivery",
			"topic", tp.Topic,
			"partition", tp.Partition,
			"pending", len(pending),
			"error", err,
		)
		worker.Stop()
		return
	}

	r.logger.Debug(
		"Worker drained during shutdown",
		"topic", tp.Topic,
		"partition", tp.Partition,
		"pending", len(pending),
	)
}

// WorkerCount returns the number of active partition workers
func (r *PartitionedRunner) WorkerCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.workers)
}

// WorkerQueueDepths returns the queue depth for each partition worker
func (r *PartitionedRunner) WorkerQueueDepths() map[kafka.TopicPartition]int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	depths := make(map[kafka.TopicPartition]int, len(r.workers))
	for tp, worker := range r.workers {
		depths[tp] = worker.QueueDepth()
	}
	return depths
}

// PendingDepths returns the number of pending records per partition
func (r *PartitionedRunner) PendingDepths() map[kafka.TopicPartition]int {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()

	depths := make(map[kafka.TopicPartition]int, len(r.pendingRecords))
	for tp, records := range r.pendingRecords {
		depths[tp] = len(records)
	}
	return depths
}

// PausedPartitions returns the set of partitions currently paused due to backpressure
func (r *PartitionedRunner) PausedPartitions() []kafka.TopicPartition {
	r.pendingMu.Lock()
	defer r.pendingMu.Unlock()

	result := make([]kafka.TopicPartition, 0, len(r.pausedTPs))
	for tp := range r.pausedTPs {
		result = append(result, tp)
	}
	return result
}
