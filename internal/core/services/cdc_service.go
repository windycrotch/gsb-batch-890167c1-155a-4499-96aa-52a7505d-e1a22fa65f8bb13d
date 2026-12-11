package services

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/core/ports"
	"github.com/emoss08/gtc/internal/infrastructure/metrics"
)

type CDCServiceConfig struct {
	ParallelSinks  bool
	ExcludedTables map[string]struct{}
	// StallBackoffInitial and StallBackoffMax pace the retries of a batch
	// held for an unavailable sink (defaults 1s and 30s).
	StallBackoffInitial time.Duration
	StallBackoffMax     time.Duration
	// ShutdownBudget bounds how long Stop waits for in-flight batch handlers
	// after signaling shutdown. A downstream waiting in backoff or inside a
	// context-aware delivery is canceled immediately; the budget is the
	// hard upper bound for the exit flow (default 2s, the delivery SLO).
	ShutdownBudget time.Duration
	// OnStallChange, when set, is called with the sink name and true when a
	// sink enters the stalled set and false when its stall converges away.
	// It lets the HTTP readiness layer update its health verdict from real
	// delivery results without waiting for the periodic health monitor.
	OnStallChange StallChangeFunc
}

// defaultShutdownBudget is the maximum time the service spends waiting for
// held/in-flight deliveries once a stop signal arrives.
const defaultShutdownBudget = 2 * time.Second

type cdcService struct {
	config    CDCServiceConfig
	walReader ports.WALReader
	registry  ports.SinkRegistry
	logger    *slog.Logger
	stalls    *stalls
	wg        sync.WaitGroup
	shutdown  chan struct{}
	stopOnce  sync.Once

	// rootCtx is canceled as soon as Stop begins. Every batch context is
	// derived from the caller's context AND this root, so a shutdown cancels
	// in-flight sink calls even when the batch was started with
	// context.Background (the common case in tests and direct callers).
	rootCtx    context.Context
	rootCancel context.CancelFunc

	// admitMu guards stopping and the WaitGroup Add/Wait ordering: a batch
	// admitted before Stop flips stopping is tracked by wg; every later batch
	// is rejected before it can touch a sink.
	admitMu  sync.RWMutex
	stopping bool
}

type CDCServiceParams struct {
	WALReader ports.WALReader
	Registry  ports.SinkRegistry
	Logger    *slog.Logger
	Config    CDCServiceConfig
}

func NewCDCService(params CDCServiceParams) ports.CDCService {
	cfg := params.Config
	if cfg.StallBackoffInitial <= 0 {
		cfg.StallBackoffInitial = time.Second
	}
	if cfg.StallBackoffMax < cfg.StallBackoffInitial {
		cfg.StallBackoffMax = max(30*time.Second, cfg.StallBackoffInitial)
	}
	if cfg.ShutdownBudget <= 0 {
		cfg.ShutdownBudget = defaultShutdownBudget
	}
	logger := params.Logger.With(slog.String("component", "cdc_service"))
	rootCtx, rootCancel := context.WithCancel(context.Background())
	return &cdcService{
		config:     cfg,
		walReader:  params.WALReader,
		registry:   params.Registry,
		logger:     logger,
		stalls:     newStalls(logger, cfg.OnStallChange),
		shutdown:   make(chan struct{}),
		rootCtx:    rootCtx,
		rootCancel: rootCancel,
	}
}

// Stalls lists the sinks the pipeline is currently waiting for, in stable
// lexicographic order.
func (s *cdcService) Stalls() []domain.SinkStall {
	return s.stalls.list()
}

func (s *cdcService) Start(ctx context.Context) error {
	sinks := s.registry.All()
	sinkNames := make([]string, len(sinks))
	for i, sink := range sinks {
		sinkNames[i] = sink.Name()
	}

	excludedTables := make([]string, 0, len(s.config.ExcludedTables))
	for table := range s.config.ExcludedTables {
		excludedTables = append(excludedTables, table)
	}

	s.logger.Info("starting CDC service",
		slog.Bool("parallel_sinks", s.config.ParallelSinks),
		slog.Int("sink_count", len(sinks)),
		slog.Any("sinks", sinkNames),
		slog.Int("excluded_table_count", len(excludedTables)),
		slog.Any("excluded_tables", excludedTables),
	)

	s.logger.Debug("initializing sinks")
	if err := s.registry.InitializeAll(ctx); err != nil {
		s.logger.Error("failed to initialize sinks", slog.String("error", err.Error()))
		return err
	}
	s.logger.Info("all sinks initialized", slog.Int("count", len(sinks)))
	metrics.ActiveSinks.Set(float64(len(sinks)))

	return s.walReader.Start(ctx, s.handleBatch)
}

func (s *cdcService) Stop(ctx context.Context) error {
	s.logger.Info("stopping CDC service")
	s.stopOnce.Do(func() {
		// Close admission first so no new batch can register with the
		// WaitGroup after the wait below starts, then signal every waiting
		// hold and cancel every in-flight batch context.
		s.admitMu.Lock()
		s.stopping = true
		s.admitMu.Unlock()

		close(s.shutdown)
		s.rootCancel()
	})

	s.logger.Debug("waiting for in-flight events to complete",
		slog.Duration("budget", s.config.ShutdownBudget))
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	// Never exceed the caller's deadline or the service's own 2s budget: a
	// downstream that is merely waiting in backoff or honoring its context
	// exits immediately once shutdown is signaled; the cap keeps the exit
	// flow bounded even for a sink that ignores cancellation.
	waitCtx, cancelWait := context.WithTimeout(ctx, s.config.ShutdownBudget)
	defer cancelWait()
	select {
	case <-done:
		s.logger.Debug("all in-flight events completed")
	case <-waitCtx.Done():
		s.logger.Warn("shutdown budget exceeded, some events may not have completed",
			slog.Duration("budget", s.config.ShutdownBudget))
	}

	// No handler is still publishing stall state once wg drained (or the
	// budget expired and cancellation was delivered); drop the published
	// stall set so a post-stop read cannot show an episode that is over.
	s.stalls.reset()

	if err := s.walReader.Stop(ctx); err != nil {
		s.logger.Error("failed to stop WAL reader", slog.String("error", err.Error()))
	}

	s.logger.Debug("shutting down sinks")
	if err := s.registry.ShutdownAll(ctx); err != nil {
		s.logger.Error("failed to shutdown sinks", slog.String("error", err.Error()))
		return err
	}

	s.logger.Info("CDC service stopped")
	return nil
}

// handleBatch fans a batch out to all sinks. It returns an error when any
// sink fails so the WAL reader does not confirm the batch's positions and the
// events are redelivered after reconnect — sinks must tolerate duplicates
// (at-least-once delivery).
func (s *cdcService) handleBatch(ctx context.Context, events []domain.CDCEvent) error {
	// Admission and WaitGroup Add are serialized with Stop's flip of
	// stopping, so Wait can never race an Add and no batch reaches a sink
	// after Stop has begun.
	s.admitMu.RLock()
	if s.stopping {
		s.admitMu.RUnlock()
		return domain.ErrShuttingDown
	}
	s.wg.Add(1)
	s.admitMu.RUnlock()
	defer s.wg.Done()

	// Cancel this batch when the service stops even if the caller's context
	// is never canceled (direct calls and tests pass context.Background).
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopCancelWatcher := context.AfterFunc(s.rootCtx, cancel)
	defer stopCancelWatcher()

	select {
	case <-s.shutdown:
		return domain.ErrShuttingDown
	default:
	}

	events = s.admit(events)
	if len(events) == 0 {
		return nil
	}

	metrics.BatchSize.Observe(float64(len(events)))
	metrics.InFlightEvents.Add(float64(len(events)))
	defer metrics.InFlightEvents.Sub(float64(len(events)))

	results := s.ProcessBatch(ctx, events)

	var errs []error
	for _, r := range results {
		if r.Success {
			continue
		}
		s.logger.Error("sink processing failed",
			slog.String("sink", r.SinkName),
			slog.String("error", r.Error.Error()),
			slog.Int("events", len(events)),
			slog.String("first_event_id", events[0].ID),
			slog.String("last_lsn", events[len(events)-1].Metadata.LSN),
			slog.Duration("duration", r.Duration),
		)
		errs = append(errs, fmt.Errorf("sink %s: %w", r.SinkName, r.Error))
	}

	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", domain.ErrSinkProcessFailed, errors.Join(errs...))
	}
	return nil
}

type tableOp struct {
	schema, table, op string
}

// admit counts the batch per table and operation and drops events of
// excluded tables, copying only when something is dropped.
func (s *cdcService) admit(events []domain.CDCEvent) []domain.CDCEvent {
	received := make(map[tableOp]int, 4)
	excluded := make(map[tableOp]int)
	kept := events
	copied := false

	for i := range events {
		e := &events[i]
		key := tableOp{e.Schema, e.Table, e.Operation.String()}
		received[key]++

		if s.isTableExcluded(e.Schema, e.Table) {
			excluded[tableOp{schema: e.Schema, table: e.Table}]++
			if !copied {
				kept = append(make([]domain.CDCEvent, 0, len(events)), events[:i]...)
				copied = true
			}
			continue
		}
		if copied {
			kept = append(kept, *e)
		}
	}

	for k, n := range received {
		metrics.EventsReceived.WithLabelValues(k.schema, k.table, k.op).Add(float64(n))
	}
	for k, n := range excluded {
		metrics.EventsExcluded.WithLabelValues(k.schema, k.table).Add(float64(n))
	}
	return kept
}

func (s *cdcService) ProcessBatch(ctx context.Context, events []domain.CDCEvent) []domain.SinkResult {
	sinks := s.registry.All()
	results := make([]domain.SinkResult, len(sinks))

	if len(sinks) == 0 {
		s.logger.Warn("no sinks registered, events will not be persisted",
			slog.Int("events", len(events)),
		)
		return results
	}

	if s.config.ParallelSinks && len(sinks) > 1 {
		var wg sync.WaitGroup
		for i, sink := range sinks {
			wg.Add(1)
			go func() {
				defer wg.Done()
				results[i] = s.processSink(ctx, sink, events)
			}()
		}
		wg.Wait()
	} else {
		for i, sink := range sinks {
			results[i] = s.processSink(ctx, sink, events)
		}
	}

	return results
}

// processSink delivers the batch to one sink. Attempts are bounded by the
// resilience layer's per-attempt timeout; the stream's keepalives continue
// while sinks work, so a long delivery cannot time the replication
// connection out. A sink that is unavailable holds the batch here (see
// hold) rather than failing it.
func (s *cdcService) processSink(
	ctx context.Context,
	sink domain.Sink,
	events []domain.CDCEvent,
) domain.SinkResult {
	start := time.Now()
	done, err := deliver(ctx, sink, events)
	if domain.IsUnavailable(err) {
		err = s.hold(ctx, sink, events[done:], err)
	}

	// Reconcile the published stall state with the final result of this
	// sink's round in one place. A nil outcome, a data (Permanent) failure or
	// any non-availability error means the sink answered and the episode is
	// over: drop the record, its attempt count and its last error so the
	// panel and readiness converge within this single delivery. A final
	// Unavailable error only survives a shutdown/cancellation that ended the
	// wait without a successful delivery; Stop resets the set afterwards.
	if err == nil || !domain.IsUnavailable(err) {
		s.stalls.clear(sink.Name())
	}

	duration := time.Since(start)

	metrics.SinkBatchDuration.WithLabelValues(sink.Name()).Observe(duration.Seconds())
	if err != nil {
		metrics.EventsProcessed.WithLabelValues(sink.Name(), "failure").Add(float64(len(events)))
		metrics.SinkErrors.WithLabelValues(sink.Name(), classifyError(err)).Inc()
	} else {
		metrics.EventsProcessed.WithLabelValues(sink.Name(), "success").Add(float64(len(events)))
	}

	return domain.SinkResult{
		SinkName: sink.Name(),
		Success:  err == nil,
		Error:    err,
		Duration: duration,
	}
}

// hold keeps delivering a batch to a sink that is unavailable, with
// exponential backoff, until it takes the batch, fails it for a reason that
// is not about its availability, or the service stops. The stream does not
// advance meanwhile: its position is confirmed only after every sink took the
// batch, the replication slot keeps the changes, and the reader keeps the
// connection alive and stops reading ahead once its small queue is full.
// Nothing is dead-lettered: a sink that is down is not a bad change.
//
// Holding the batch here, instead of failing it and replaying the stream,
// means the sinks that took it are not sent it again on every retry and the
// replication connection is not torn down once per attempt. A sink with a
// smaller delivery unit resumes at the piece that failed.
func (s *cdcService) hold(
	ctx context.Context,
	sink domain.Sink,
	events []domain.CDCEvent,
	err error,
) error {
	name := sink.Name()
	backoff := s.config.StallBackoffInitial
	for {
		s.stalls.record(name, err)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-s.shutdown:
			timer.Stop()
			return err
		case <-timer.C:
		}
		backoff = min(backoff*2, s.config.StallBackoffMax)

		var done int
		done, err = deliver(ctx, sink, events)
		if !domain.IsUnavailable(err) {
			s.stalls.clear(name)
			return err
		}
		events = events[done:]
	}
}

// deliver hands the batch over in pieces no larger than the sink's own
// delivery unit, in order, stopping at the first failure. It reports how
// many events were delivered before the failure.
func deliver(ctx context.Context, sink domain.Sink, events []domain.CDCEvent) (int, error) {
	limit := domain.MaxBatchEvents(sink)
	if limit <= 0 || len(events) <= limit {
		if err := sink.Process(ctx, events); err != nil {
			return 0, err
		}
		return len(events), nil
	}
	for start := 0; start < len(events); start += limit {
		if err := sink.Process(ctx, events[start:min(start+limit, len(events))]); err != nil {
			return start, err
		}
	}
	return len(events), nil
}

func classifyError(err error) string {
	switch {
	case errors.Is(err, domain.ErrCircuitOpen):
		return "circuit_open"
	case domain.IsPermanent(err):
		return "permanent"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case domain.IsUnavailable(err):
		return "unavailable"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "other"
	}
}

func (s *cdcService) isTableExcluded(schema, table string) bool {
	if len(s.config.ExcludedTables) == 0 {
		return false
	}

	if _, ok := s.config.ExcludedTables[table]; ok {
		return true
	}
	_, ok := s.config.ExcludedTables[schema+"."+table]
	return ok
}
