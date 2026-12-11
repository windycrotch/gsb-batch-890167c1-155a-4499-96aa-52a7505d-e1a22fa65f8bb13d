// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/logs"
	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// Engine runs the convergent delivery pipeline: planning workers evaluate
// rules and persist idempotent intents, dispatcher workers claim due ledger
// rows with leases and perform sends, and a reporter loop creates (and
// reconciles) terminal failure notices.
//
// The engine never blocks notification ingestion: SubmitPlanning is a
// non-blocking enqueue and all channel I/O happens in workers.
type Engine struct {
	ledger   Ledger
	planner  Planner
	resolver ChannelResolver
	sender   Sender
	failures FailureSink
	cfg      Config
	now      func() time.Time

	planCh chan models.Notification
	wake   chan struct{}

	// PlanCompleted, if set, is called after a notification's planning run
	// finishes (success with or without intents, or terminal failure). The
	// service uses it to persist the plan_status for startup reconciliation.
	// The hook must be non-blocking and safe for concurrent use.
	PlanCompleted func(notification models.Notification, planErr error)

	wg       sync.WaitGroup
	runCtx   context.Context
	cancel   context.CancelFunc
	stopOnce sync.Once
}

// NewEngine creates an engine with the given dependencies and configuration.
// A zero Config is replaced by DefaultConfig; callers can use
// Config.WithFastTiming for local verification.
func NewEngine(
	ledger Ledger,
	planner Planner,
	resolver ChannelResolver,
	sender Sender,
	failures FailureSink,
	cfg Config,
) *Engine {
	cfg = withDefaults(cfg)
	e := &Engine{
		ledger:   ledger,
		planner:  planner,
		resolver: resolver,
		sender:   sender,
		failures: failures,
		cfg:      cfg,
		now:      time.Now,
		planCh:   make(chan models.Notification, cfg.PlanQueueSize),
		wake:     make(chan struct{}, 1),
	}
	e.runCtx, e.cancel = context.WithCancel(context.Background())
	return e
}

func withDefaults(cfg Config) Config {
	d := DefaultConfig()
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = d.PollInterval
	}
	if cfg.ClaimBatch <= 0 {
		cfg.ClaimBatch = d.ClaimBatch
	}
	if cfg.SendWorkers <= 0 {
		cfg.SendWorkers = d.SendWorkers
	}
	if cfg.PlannerWorkers <= 0 {
		cfg.PlannerWorkers = d.PlannerWorkers
	}
	if cfg.PlanQueueSize <= 0 {
		cfg.PlanQueueSize = d.PlanQueueSize
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = d.MaxAttempts
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = d.BaseDelay
	}
	if cfg.MaxDelay <= 0 {
		cfg.MaxDelay = d.MaxDelay
	}
	if cfg.Multiplier <= 0 {
		cfg.Multiplier = d.Multiplier
	}
	if cfg.JitterFraction == 0 && cfg.BaseDelay == d.BaseDelay {
		cfg.JitterFraction = d.JitterFraction
	}
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = d.SendTimeout
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = d.LeaseTTL
	}
	if cfg.ReportInterval <= 0 {
		cfg.ReportInterval = d.ReportInterval
	}
	if cfg.PlanningMaxAttempts <= 0 {
		cfg.PlanningMaxAttempts = d.PlanningMaxAttempts
	}
	if cfg.PlanningBaseDelay <= 0 {
		cfg.PlanningBaseDelay = d.PlanningBaseDelay
	}
	if cfg.PlanningMaxDelay <= 0 {
		cfg.PlanningMaxDelay = d.PlanningMaxDelay
	}
	return cfg
}

// Start launches all background workers and recovers leases left in the
// sending state by a previous process. It returns immediately.
func (e *Engine) Start() {
	ctx := context.Background()
	if n, err := e.ledger.RecoverExpiredLeases(ctx, e.now()); err != nil {
		logs.Ctx(ctx).Error().Err(err).Msg("delivery engine: failed to recover expired leases")
	} else if n > 0 {
		logs.Ctx(ctx).Info().Int("recovered", n).Msg("delivery engine: recovered stale sending leases")
	}

	for range e.cfg.PlannerWorkers {
		e.wg.Add(1)
		go e.planLoop()
	}
	for i := range e.cfg.SendWorkers {
		e.wg.Add(1)
		go e.dispatchLoop(i)
	}
	e.wg.Add(1)
	go e.reporterLoop()

	logs.Ctx(ctx).Info().
		Int("sendWorkers", e.cfg.SendWorkers).
		Int("plannerWorkers", e.cfg.PlannerWorkers).
		Int("maxAttempts", e.cfg.MaxAttempts).
		Msg("delivery engine started")
}

// Shutdown stops new claim/planning activity and waits for in-flight workers
// to finish their current attempt and persist their transition. The provided
// context bounds the drain (the service passes a 10 second shutdown budget).
// All pending state is already durable in the ledger, so on timeout the
// remaining work is safely recovered after restart.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.stopOnce.Do(e.cancel)
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		logs.Ctx(context.Background()).Info().Msg("delivery engine stopped: all workers drained")
		return nil
	case <-ctx.Done():
		logs.Ctx(context.Background()).Warn().Err(ctx.Err()).Msg("delivery engine shutdown deadline reached; durable ledger will resume after restart")
		return ctx.Err()
	}
}

// SubmitPlanning hands a stored notification to the planning workers without
// blocking the caller. The notification must already be persisted by the
// caller; the engine only creates idempotent delivery intents from it.
//
// The enqueue is deliberately non-blocking: a saturated planning queue can
// never slow or drop notification ingestion (the notification row is already
// committed). On overflow the planning is executed in a tracked detached
// goroutine.
func (e *Engine) SubmitPlanning(notification models.Notification) {
	select {
	case e.planCh <- notification:
	default:
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.planOne(e.runCtx, notification)
		}()
	}
}

// Wake signals dispatcher workers to claim immediately instead of waiting for
// the poll interval. It is coalesced and never blocks.
func (e *Engine) Wake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Stats returns the current ledger statistics.
func (e *Engine) Stats(ctx context.Context) (Stats, error) {
	return e.ledger.Stats(ctx)
}

// ListDeliveries returns all ledger rows (diagnostics / verification).
func (e *Engine) ListDeliveries(ctx context.Context) ([]Delivery, error) {
	return e.ledger.List(ctx)
}

// ---- planning ----

func (e *Engine) planLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.runCtx.Done():
			return
		case notification := <-e.planCh:
			e.planOne(e.runCtx, notification)
		}
	}
}

func (e *Engine) planOne(ctx context.Context, notification models.Notification) {
	// Internal/system notices (e.g. terminal failure prompts) must never be
	// evaluated against alert rules and re-forwarded.
	if notification.Internal {
		return
	}

	var lastErr error
	for attempt := 0; attempt < e.cfg.PlanningMaxAttempts; attempt++ {
		intents, err := e.planner.Plan(ctx, notification)
		if err == nil {
			if len(intents) == 0 {
				e.notifyPlanCompleted(notification, nil)
				return
			}
			storeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err = e.ledger.EnsureIntents(storeCtx, intents, e.cfg.MaxAttempts)
			cancel()
			if err == nil {
				e.Wake()
				e.notifyPlanCompleted(notification, nil)
				return
			}
			lastErr = fmt.Errorf("persist delivery intents: %w", err)
		} else {
			lastErr = fmt.Errorf("evaluate rules: %w", err)
		}

		logs.Ctx(ctx).Error().Err(lastErr).
			Str("notificationId", notification.Id).
			Int("attempt", attempt+1).
			Msg("delivery planning failed; retrying")

		if attempt == e.cfg.PlanningMaxAttempts-1 {
			break
		}
		delay := BackoffDelay(e.cfg.PlanningBaseDelay, attempt, e.cfg.Multiplier, e.cfg.PlanningMaxDelay, e.cfg.JitterFraction)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}

	logs.Ctx(ctx).Error().Err(lastErr).
		Str("notificationId", notification.Id).
		Msg("delivery planning exhausted retries; creating user-facing failure notice")
	// A shutdown cancellation must not be misreported as an exhausted rule
	// evaluation; the notification remains stored and is reconciled on restart.
	if ctx.Err() != nil {
		return
	}
	if e.failures != nil {
		if err := e.failures.ReportPlanningFailure(context.Background(), notification, e.cfg.PlanningMaxAttempts, lastErr.Error()); err != nil {
			logs.Ctx(context.Background()).Error().Err(err).Msg("failed to create planning failure notice")
		}
	}
	e.notifyPlanCompleted(notification, lastErr)
}

func (e *Engine) notifyPlanCompleted(notification models.Notification, planErr error) {
	if e.PlanCompleted == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			logs.Ctx(context.Background()).Error().Interface("recover", r).Msg("PlanCompleted hook panicked")
		}
	}()
	e.PlanCompleted(notification, planErr)
}

// ---- dispatching ----

func (e *Engine) dispatchLoop(workerID int) {
	defer e.wg.Done()
	ticker := time.NewTicker(e.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-e.runCtx.Done():
			return
		case <-e.wake:
			e.pump(workerID)
		case <-ticker.C:
			e.pump(workerID)
		}
	}
}

func (e *Engine) pump(workerID int) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	deliveries, err := e.ledger.ClaimDue(ctx, e.now(), e.cfg.ClaimBatch, e.cfg.LeaseTTL)
	cancel()
	if err != nil {
		logs.Ctx(context.Background()).Error().Err(err).Int("worker", workerID).Msg("delivery claim failed")
		return
	}
	for i := range deliveries {
		e.processDelivery(deliveries[i])
	}
}

func (e *Engine) processDelivery(d Delivery) {
	logger := logs.Ctx(context.Background()).With().
		Str("deliveryId", d.ID).
		Str("notificationId", d.Key.NotificationID).
		Str("channelId", d.Key.ChannelID).
		Str("channelType", string(d.ChannelType)).
		Str("target", d.Key.Target).
		Int("attempt", d.Attempts).
		Logger()

	resolveCtx, resolveCancel := context.WithTimeout(context.Background(), 10*time.Second)
	channel, err := e.resolver.ResolveChannel(resolveCtx, d.Key.ChannelID, d.ChannelType)
	resolveCancel()
	if err != nil {
		logger.Error().Err(err).Msg("failed to resolve channel for delivery")
		e.scheduleFailure(d, fmt.Errorf("resolve channel %s (%s): %w", d.Key.ChannelID, d.ChannelType, err))
		return
	}

	sendCtx, sendCancel := context.WithTimeout(e.runCtx, e.cfg.SendTimeout)
	message := Message{
		IdempotencyKey: d.IdempotencyKey,
		Key:            d.Key,
		ChannelType:    d.ChannelType,
		Notification:   d.Notification,
		Channel:        channel,
		Recipient:      d.Key.Target,
	}
	err = e.sender.Send(sendCtx, message)
	sendCancel()

	if err == nil {
		storeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		markErr := e.ledger.MarkSucceeded(storeCtx, d.ID, d.LeaseToken)
		cancel()
		switch {
		case markErr == nil:
			logger.Info().Msg("delivery succeeded")
		case errors.Is(markErr, ErrLeaseLost):
			logger.Warn().Err(markErr).Msg("delivery success not recorded: lease lost")
		default:
			logger.Error().Err(markErr).Msg("failed to mark delivery succeeded")
		}
		return
	}

	logger.Error().Err(err).Msg("delivery attempt failed")
	e.scheduleFailure(d, err)
}

// scheduleFailure applies the retry/terminal state transition after a failed
// attempt. The failure notice itself is created by the single reporter loop
// from rows in StatusFailed, which serializes notice creation per engine.
func (e *Engine) scheduleFailure(d Delivery, cause error) {
	lastError := truncateError(cause, 1000)
	storeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if d.Attempts >= e.cfg.MaxAttempts {
		won, err := e.ledger.MarkFailed(storeCtx, d.ID, d.LeaseToken, lastError)
		if err != nil {
			if !errors.Is(err, ErrLeaseLost) {
				logs.Ctx(context.Background()).Err(err).Str("deliveryId", d.ID).Msg("failed to mark delivery failed")
			}
			return
		}
		if won {
			logs.Ctx(context.Background()).Error().
				Str("deliveryId", d.ID).
				Str("channelId", d.Key.ChannelID).
				Str("target", d.Key.Target).
				Int("attempts", d.Attempts).
				Msg("delivery exhausted all attempts; failure notice will be created")
			e.Wake() // let the reporter pick the terminal row promptly
		}
		return
	}

	retryCount := d.Attempts - 1 // first retry uses backoff index 0
	delay := BackoffDelay(e.cfg.BaseDelay, retryCount, e.cfg.Multiplier, e.cfg.MaxDelay, e.cfg.JitterFraction)
	nextAttemptAt := e.now().Add(delay)
	if err := e.ledger.MarkRetry(storeCtx, d.ID, d.LeaseToken, nextAttemptAt, lastError); err != nil {
		if !errors.Is(err, ErrLeaseLost) {
			logs.Ctx(context.Background()).Err(err).Str("deliveryId", d.ID).Msg("failed to reschedule delivery")
		}
	}
}

// ---- failure notice reconciliation ----

func (e *Engine) reporterLoop() {
	defer e.wg.Done()
	ticker := time.NewTicker(e.cfg.ReportInterval)
	defer ticker.Stop()

	e.reportUnreported()
	for {
		select {
		case <-e.runCtx.Done():
			return
		case <-ticker.C:
			e.reportUnreported()
		case <-e.wake:
			// wake is shared with dispatchers; a spuriously consumed wake here
			// just triggers an extra reconciliation, which is cheap.
			e.reportUnreported()
		}
	}
}

func (e *Engine) reportUnreported() {
	if e.failures == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	failed, err := e.ledger.ListUnreportedFailures(ctx, 64)
	cancel()
	if err != nil {
		logs.Ctx(context.Background()).Err(err).Msg("failed to list unreported delivery failures")
		return
	}
	for _, d := range failed {
		noticeCtx, noticeCancel := context.WithTimeout(context.Background(), 15*time.Second)
		noticeID, reportErr := e.failures.ReportDeliveryFailure(noticeCtx, d, d.LastError)
		noticeCancel()
		if reportErr != nil {
			logs.Ctx(context.Background()).Err(reportErr).Str("deliveryId", d.ID).Msg("failed to create user-facing failure notice; will retry")
			continue
		}
		markCtx, markCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if markErr := e.ledger.MarkFailureReported(markCtx, d.ID, noticeID); markErr != nil {
			logs.Ctx(context.Background()).Err(markErr).Str("deliveryId", d.ID).Msg("failed to mark failure notice reported")
		}
		markCancel()
	}
}

func truncateError(err error, maxLen int) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if len(msg) > maxLen {
		return msg[:maxLen] + "...(truncated)"
	}
	return msg
}

// PlannerFunc adapts a function to the Planner interface.
type PlannerFunc func(ctx context.Context, notification models.Notification) ([]Intent, error)

// Plan implements Planner.
func (f PlannerFunc) Plan(ctx context.Context, notification models.Notification) ([]Intent, error) {
	return f(ctx, notification)
}

// StaticChannelResolver always returns the same channel (and optional error),
// useful for local verification samples.
type StaticChannelResolver struct {
	Channel models.NotificationChannel
	Err     error
}

// ResolveChannel implements ChannelResolver.
func (r *StaticChannelResolver) ResolveChannel(_ context.Context, _ string, _ models.ChannelType) (models.NotificationChannel, error) {
	return r.Channel, r.Err
}
