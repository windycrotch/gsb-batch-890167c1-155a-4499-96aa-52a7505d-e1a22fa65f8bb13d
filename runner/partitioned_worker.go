package runner

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hugolhafner/go-streams/errorhandler"
	"github.com/hugolhafner/go-streams/kafka"
	"github.com/hugolhafner/go-streams/logger"
	streamsotel "github.com/hugolhafner/go-streams/otel"
	"github.com/hugolhafner/go-streams/task"
	"go.opentelemetry.io/otel/trace"
)

type recordWithContext struct {
	ctx    context.Context
	record kafka.ConsumerRecord
}

// partitionWorker processes records for a single partition in its own goroutine
type partitionWorker struct {
	partition    kafka.TopicPartition
	task         task.Task
	consumer     kafka.Consumer
	producer     kafka.Producer
	errorHandler errorhandler.Handler
	logger       logger.Logger
	telemetry    *streamsotel.Telemetry

	recordCh chan recordWithContext
	doneCh   chan struct{}
	stopCh   chan struct{}
	// drainCh is closed once to request a graceful drain: the run loop keeps
	// consuming recordCh until it is empty (bounded by drainTimeout) and
	// then exits. Unlike stopCh it never skips queued records.
	drainCh      chan struct{}
	drainOnce    sync.Once
	errCh        chan error
	drainTimeout time.Duration

	// while backpressured, the worker signals capacityCh (shared with the runner)
	// once its queue drains to resumeDepth so the runner can flush pending records
	// and resume the partition
	resumeDepth   int
	capacityCh    chan<- struct{}
	backpressured atomic.Bool

	mu      sync.RWMutex
	stopped bool
}

// newPartitionWorker creates a new worker for the given partition
func newPartitionWorker(
	partition kafka.TopicPartition,
	t task.Task,
	consumer kafka.Consumer,
	producer kafka.Producer,
	errorHandler errorhandler.Handler,
	bufferSize int,
	resumeDepth int,
	capacityCh chan<- struct{},
	drainTimeout time.Duration,
	errCh chan error,
	l logger.Logger,
	tel *streamsotel.Telemetry,
) *partitionWorker {
	return &partitionWorker{
		partition:    partition,
		task:         t,
		consumer:     consumer,
		producer:     producer,
		errorHandler: errorHandler,
		telemetry:    tel,
		logger: l.With(
			"component", "partition-worker",
			"topic", partition.Topic,
			"partition", partition.Partition,
		),
		recordCh:     make(chan recordWithContext, bufferSize),
		doneCh:       make(chan struct{}),
		stopCh:       make(chan struct{}),
		drainCh:      make(chan struct{}),
		errCh:        errCh,
		drainTimeout: drainTimeout,
		resumeDepth:  resumeDepth,
		capacityCh:   capacityCh,
	}
}

// Start begins processing records in a separate goroutine
func (w *partitionWorker) Start(ctx context.Context) {
	go w.run(ctx)
}

// run is the main processing loop for the worker
func (w *partitionWorker) run(ctx context.Context) {
	defer close(w.doneCh)

	w.logger.Debug("Partition worker started")

	for {
		select {
		case <-ctx.Done():
			w.logger.Debug("Context cancelled, draining remaining records")
			w.drainWithTimeout(w.drainTimeout)
			return

		case <-w.stopCh:
			w.logger.Debug("Stop signal received, returning without drain")
			return

		case <-w.drainCh:
			w.logger.Debug("Drain requested, processing queued records before exit")
			w.drainWithTimeout(w.drainTimeout)
			return

		case r, ok := <-w.recordCh:
			if !ok {
				w.logger.Debug("Record channel closed")
				return
			}

			// signal before processing so runner can refill during processing
			w.notifyCapacity()

			// Process under the worker's lifetime context rather than the
			// submit/poll context: the poll context is cancelled as soon as
			// Run's caller context ends, which must not kill the worker while
			// the runner's ordered shutdown/revoke drain is still handing
			// over and draining records. The trace span from the poll context
			// is preserved so spans keep their parentage.
			procCtx := withRecordSpan(ctx, r.ctx)
			if err := w.processRecord(procCtx, r.record); err != nil {
				w.logger.Error("Error processing record", "error", err, "offset", r.record.Offset)
				emitError(w.errCh, w.logger, fmt.Errorf("worker %v: fatal processing error: %w", w.partition, err))
				return
			}
		}
	}
}

// withRecordSpan returns a context derived from parent (the worker/drain
// lifetime context) that carries the trace span found in the record's
// submit context, so processing cancellation follows the worker lifecycle
// while observability parentage is preserved.
func withRecordSpan(parent, recordCtx context.Context) context.Context {
	if span := trace.SpanFromContext(recordCtx); span != nil {
		return trace.ContextWithSpan(parent, span)
	}
	return parent
}

// drainWithTimeout processes every record currently queued in recordCh,
// bounded by timeout. It is used by both context-cancellation (shutdown) and
// explicit drain requests (partition revocation).
func (w *partitionWorker) drainWithTimeout(timeout time.Duration) {
	drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	w.drain(drainCtx)
}

// drain processes remaining records in the channel before stopping. It returns
// as soon as the channel is empty or the drain context expires; records left
// unprocessed when the deadline hits are expected to remain uncommitted and
// be redelivered by the upstream.
func (w *partitionWorker) drain(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			w.logger.Warn("Drain context cancelled, stopping drain; unprocessed records remain eligible for upstream redelivery",
				"partition", w.partition, "queue_depth", w.QueueDepth())
			return
		case <-w.stopCh:
			w.logger.Debug("Stop signal received during drain, aborting drain")
			return
		case r, ok := <-w.recordCh:
			if !ok {
				return
			}

			recordCtx := withRecordSpan(ctx, r.ctx)
			if err := w.processRecord(recordCtx, r.record); err != nil {
				w.logger.Error(
					"Error processing record during drain, exiting...", "error", err, "offset", r.record.Offset,
				)
				emitError(
					w.errCh, w.logger,
					fmt.Errorf("worker %v: fatal processing error during drain: %w", w.partition, err),
				)
				return
			}
		default:
			return
		}
	}
}

// processRecord handles a single record with error handling and marking
func (w *partitionWorker) processRecord(ctx context.Context, rec kafka.ConsumerRecord) error {
	return processRecordWithRetry(ctx, rec, w.task, w.consumer, w.producer, w.errorHandler, w.telemetry, w.logger)
}

// Submit adds a record to the worker's processing queue
func (w *partitionWorker) Submit(ctx context.Context, record kafka.ConsumerRecord) error {
	w.mu.RLock()
	if w.stopped {
		w.mu.RUnlock()
		return fmt.Errorf("worker for partition %v is stopped", w.partition)
	}
	w.mu.RUnlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.stopCh:
		return fmt.Errorf("worker for partition %v is stopping", w.partition)
	case w.recordCh <- recordWithContext{ctx: ctx, record: record}:
		return nil
	}
}

// TrySubmit non blocking submit to processing queue, true if submitted, false if full or stopped
func (w *partitionWorker) TrySubmit(ctx context.Context, record kafka.ConsumerRecord) bool {
	w.mu.RLock()
	if w.stopped {
		w.mu.RUnlock()
		return false
	}
	w.mu.RUnlock()

	select {
	case <-w.stopCh:
		return false
	case w.recordCh <- recordWithContext{ctx: ctx, record: record}:
		return true
	default:
		return false
	}
}

// Stop signals the worker to stop and returns immediately
func (w *partitionWorker) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.stopped {
		return
	}

	w.stopped = true
	close(w.stopCh)
}

// WaitForStop waits for the worker to fully stop processing
func (w *partitionWorker) WaitForStop(timeout time.Duration) error {
	select {
	case <-w.doneCh:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("timeout waiting for partition worker %v to stop", w.partition)
	}
}

// StopAndWait stops the worker and waits for it to finish.
func (w *partitionWorker) StopAndWait(timeout time.Duration) error {
	w.Stop()
	return w.WaitForStop(timeout)
}

// RequestDrain asks the worker to finish processing every queued record and
// then exit. It is the graceful counterpart of Stop: records are not skipped.
// It is safe to call multiple times and concurrently with Stop.
func (w *partitionWorker) RequestDrain() {
	w.drainOnce.Do(func() {
		close(w.drainCh)
	})
}

// DrainAndWait requests a graceful drain and waits for the worker to exit.
// On timeout the worker is left running; callers may fall back to Stop.
func (w *partitionWorker) DrainAndWait(timeout time.Duration) error {
	w.RequestDrain()
	return w.WaitForStop(timeout)
}

// IsStopped returns whether the worker has been stopped
func (w *partitionWorker) IsStopped() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.stopped
}

// IsDone reports whether the worker run loop has exited (normally, via drain,
// stop, or a fatal processing error).
func (w *partitionWorker) IsDone() bool {
	select {
	case <-w.doneCh:
		return true
	default:
		return false
	}
}

// Partition returns the partition this worker is responsible for
func (w *partitionWorker) Partition() kafka.TopicPartition {
	return w.partition
}

// QueueDepth returns the number of records currently queued for processing
func (w *partitionWorker) QueueDepth() int {
	return len(w.recordCh)
}

// setBackpressured marks whether this worker's partition is paused due to backpressure
func (w *partitionWorker) setBackpressured(v bool) {
	w.backpressured.Store(v)
}

// atResumeWatermark reports whether the queue has drained to or below the resume watermark
func (w *partitionWorker) atResumeWatermark() bool {
	return w.QueueDepth() <= w.resumeDepth
}

// notifyCapacity signals the runner that the worker has drained
// below the resume watermark
func (w *partitionWorker) notifyCapacity() {
	if w.capacityCh == nil || !w.backpressured.Load() || !w.atResumeWatermark() {
		return
	}

	select {
	case w.capacityCh <- struct{}{}:
	default:
	}
}
