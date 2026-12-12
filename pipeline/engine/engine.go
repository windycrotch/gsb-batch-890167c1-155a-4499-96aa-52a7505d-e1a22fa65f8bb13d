package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/pipeline/cdc_event"
	"github.com/vnvo/prensio/pipeline/transform"
)

// ErrDrainTimeout is not returned to callers; incomplete work during shutdown is
// reported through Status.Incomplete instead. It is kept for tests that want to
// assert intent.
var ErrDrainTimeout = errors.New("drain grace period elapsed")

// errStopInterleaved signals that a change failed while a stop signal was in
// flight. It is not a terminal failure.
var errStopInterleaved = errors.New("stop signal interleaved with processing")

// Outbound is an encoded, downstream-ready message.
type Outbound struct {
	Topic string
	Key   []byte
	Value []byte
}

// Engine is the deterministic processing loop for a single pipeline. It is safe
// to run one Engine per pipeline; engines share nothing and therefore cannot
// block one another.
type Engine struct {
	name    string
	source  Source
	sink    Sink
	state   StateStore
	transf  Transformer
	opts    Options
	started time.Time

	mu     sync.Mutex
	status Status

	// stopAt records the wall-clock time a stop signal was observed, in Unix
	// nanoseconds. Zero means no stop has occurred.
	stopAt atomic.Int64
}

const (
	defaultAttemptTimeout = 500 * time.Millisecond
	defaultShutdownGrace  = 5 * time.Second
)

// New builds an Engine. A nil transformer forwards every event unchanged.
func New(name string, source Source, sink Sink, state StateStore, transf Transformer, opts Options) *Engine {
	opts = withDefaults(opts)
	if name == "" {
		name = opts.Name
	}
	now := time.Now()
	return &Engine{
		name:    name,
		source:  source,
		sink:    sink,
		state:   state,
		transf:  transf,
		opts:    opts,
		started: now,
		status:  Status{Name: name, State: StatePending, StartedAt: now, UpdatedAt: now},
	}
}

func withDefaults(o Options) Options {
	if o.AttemptTimeout <= 0 {
		o.AttemptTimeout = defaultAttemptTimeout
	}
	if o.ShutdownGrace <= 0 {
		o.ShutdownGrace = defaultShutdownGrace
	}
	// A single in-flight change must be able to finish (or be abandoned) inside
	// the shutdown grace period, otherwise the drain budget cannot be honoured.
	if o.AttemptTimeout > o.ShutdownGrace {
		o.AttemptTimeout = o.ShutdownGrace
	}
	if o.Retry.MaxAttempts <= 0 && o.Retry.InitialBackoff <= 0 {
		o.Retry = DefaultRetryPolicy()
	}
	if o.Retry.MaxAttempts <= 0 {
		o.Retry.MaxAttempts = 1
	}
	return o
}

// Status returns a snapshot of the engine's externally observable state.
func (e *Engine) Status() Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.status
}

func (e *Engine) setName(s State, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	// A terminal failure is sticky.
	if e.status.State == StateFailed {
		return
	}
	e.status.State = s
	e.status.UpdatedAt = time.Now()
	if err != nil {
		e.status.Err = err.Error()
	}
}

func (e *Engine) setPosition(pos Position) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if pos != "" {
		e.status.Position = pos
	}
	e.status.UpdatedAt = time.Now()
}

func (e *Engine) addDelivered() {
	e.mu.Lock()
	e.status.Delivered++
	e.status.UpdatedAt = time.Now()
	e.mu.Unlock()
}

func (e *Engine) addDropped() {
	e.mu.Lock()
	e.status.Dropped++
	e.status.UpdatedAt = time.Now()
	e.mu.Unlock()
}

func (e *Engine) addAttempts(n int) {
	e.mu.Lock()
	e.status.Attempts += uint64(n)
	e.mu.Unlock()
}

func (e *Engine) addIncomplete(n int) {
	e.mu.Lock()
	e.status.Incomplete += uint64(n)
	e.mu.Unlock()
}

func (e *Engine) stopping() bool { return e.stopAt.Load() != 0 }

// Run processes events until the source is exhausted, the context is cancelled
// (a stop signal), or a terminal failure occurs. In every case the engine stops
// pulling, drains what it already read within the grace period, closes its
// resources and leaves the committed position consistent with what was
// delivered.
func (e *Engine) Run(ctx context.Context) error {
	// Watch for the stop signal so we can stamp its arrival time even while an
	// in-flight change is still being processed. The stamp is what bounds the
	// drain budget to the grace period measured from the signal.
	watchDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			e.stopAt.CompareAndSwap(0, time.Now().UnixNano())
		case <-watchDone:
		}
	}()
	defer close(watchDone)

	from, err := e.state.Load(ctx)
	if err != nil {
		e.fail(fmt.Errorf("load position: %w", err))
		e.closeResources()
		return e.statusErr()
	}
	e.setPosition(from)

	if err := e.source.Open(ctx, from); err != nil {
		e.fail(fmt.Errorf("open source: %w", err))
		e.closeResources()
		return e.statusErr()
	}
	e.setName(StateRunning, nil)
	log.Infof("[%s] engine started. from=%q", e.name, from)

	var runErr error
	evCh := e.source.Events()
	normalExit := false
	interleaved := false

loop:
	for {
		select {
		case ev, ok := <-evCh:
			if !ok {
				normalExit = true
				break loop
			}
			// Once a stop is observed, the remaining buffered changes are
			// drained under the shutdown deadline even though they arrive via
			// the normal path, so the total shutdown time stays bounded.
			if err := e.process(&ev, e.effectiveDeadline(time.Time{})); err != nil {
				if e.stopping() || ctx.Err() != nil {
					// The change was already read; it is not a terminal
					// failure. Count it incomplete and drain the rest.
					interleaved = true
					break loop
				}
				e.fail(err)
				runErr = err
				break loop
			}
		case <-ctx.Done():
			e.stopAt.CompareAndSwap(0, time.Now().UnixNano())
			break loop
		}
	}

	if cErr := e.source.Err(); cErr != nil && runErr == nil {
		e.fail(fmt.Errorf("source: %w", cErr))
		runErr = cErr
	}

	if runErr == nil && !normalExit {
		// Stop signal: drain what was already read, bounded by the grace period
		// measured from the moment the signal arrived.
		e.setName(StateDraining, nil)
		if interleaved {
			e.addIncomplete(1)
		}
		e.drain(evCh)
		e.setName(StateStopped, nil)
	} else if normalExit {
		e.setName(StateStopped, nil)
	}

	e.closeResources()
	log.Infof("[%s] engine closed. state=%s delivered=%d dropped=%d incomplete=%d pos=%q",
		e.name, e.Status().State, e.Status().Delivered, e.Status().Dropped,
		e.Status().Incomplete, e.Status().Position)

	if runErr != nil {
		return runErr
	}
	return nil
}

func (e *Engine) fail(err error) {
	e.mu.Lock()
	e.status.State = StateFailed
	e.status.Err = err.Error()
	e.status.UpdatedAt = time.Now()
	e.mu.Unlock()
	log.Errorf("[%s] engine entering terminal failure: %v", e.name, err)
}

func (e *Engine) statusErr() error {
	s := e.Status()
	if s.State == StateFailed {
		return errors.New(s.Err)
	}
	return nil
}

// process handles exactly one change: transform, deliver, then commit. A nil
// error means the change is fully accounted for (delivered and committed, or
// dropped and committed). A non-zero deadline caps the total time spent, which
// is how the drain phase honours the shutdown grace period.
//
// The whole read->transform->deliver->commit chain is timed and reported to the
// observer only after the position commit succeeds, so the measurement covers
// every step the operator cares about.
func (e *Engine) process(ev *cdc_event.CDCEvent, deadline time.Time) error {
	start := time.Now()

	// A commit-only marker carries no payload; it advances the position at a
	// safe transaction boundary.
	if ev.CommitOnly {
		return e.commit(ev.Position, deadline)
	}

	verdict := transform.ACTION_CONT
	if e.transf != nil {
		v, err := e.transf.Apply(ev)
		if err != nil {
			return fmt.Errorf("transform event: %w", err)
		}
		verdict = v
	}

	if verdict == transform.ACTION_DROP {
		// A dropped change is considered handled: the position advances and no
		// downstream message is produced.
		if err := e.commit(ev.Position, deadline); err != nil {
			return err
		}
		e.addDropped()
		if e.opts.Observer != nil {
			e.opts.Observer.OnDropped(ev)
		}
		return nil
	}

	payload, err := ev.ToJson()
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	msg := Outbound{
		Topic: ev.Kafka.Topic,
		Key:   []byte(ev.Kafka.Key),
		Value: []byte(payload),
	}

	if err := e.deliver(msg, deadline); err != nil {
		return err
	}
	if err := e.commit(ev.Position, deadline); err != nil {
		return err
	}
	e.addDelivered()
	if e.opts.Observer != nil {
		e.opts.Observer.OnDelivered(ev, time.Since(start))
	}
	return nil
}

// deliver writes one message, retrying within the configured budget. deadline,
// when non-zero, caps the total time spent (used during drain). Even when it is
// zero, a stop signal that arrives mid-flight converts it into the shutdown
// deadline, so in-flight retries cannot overrun the shutdown budget.
func (e *Engine) deliver(msg Outbound, deadline time.Time) error {
	policy := e.opts.Retry
	attempts := policy.attempts()
	var lastErr error

	for n := 1; n <= attempts; n++ {
		deadline = e.effectiveDeadline(deadline)
		if !deadline.IsZero() && time.Now().After(deadline) {
			return fmt.Errorf("delivery abandoned: drain deadline reached: %w", ErrDrainTimeout)
		}
		e.addAttempts(1)

		actx, cancel := e.attemptCtx(deadline)
		err := e.sink.Write(actx, []Outbound{msg})
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err

		if n == attempts {
			break
		}
		if !sleepUntil(policy.backoff(n+1), deadline) {
			return fmt.Errorf("delivery abandoned during backoff: %w", ErrDrainTimeout)
		}
	}

	return fmt.Errorf("delivery failed after %d attempt(s): %w", attempts, lastErr)
}

// commit persists the position, retrying within the same budget. A position is
// never committed before the corresponding message was delivered, and a failed
// commit is a failure rather than a silent no-op.
func (e *Engine) commit(pos Position, deadline time.Time) error {
	if pos == "" {
		return nil
	}
	policy := e.opts.Retry
	attempts := policy.attempts()
	var lastErr error

	for n := 1; n <= attempts; n++ {
		deadline = e.effectiveDeadline(deadline)
		if !deadline.IsZero() && time.Now().After(deadline) {
			return fmt.Errorf("commit abandoned: drain deadline reached: %w", ErrDrainTimeout)
		}
		e.addAttempts(1)

		cctx, cancel := e.attemptCtx(deadline)
		err := e.state.Commit(cctx, pos)
		cancel()
		if err == nil {
			e.setPosition(pos)
			return nil
		}
		lastErr = err

		if n == attempts {
			break
		}
		if !sleepUntil(policy.backoff(n+1), deadline) {
			return fmt.Errorf("commit abandoned during backoff: %w", ErrDrainTimeout)
		}
	}

	return fmt.Errorf("commit position %q failed after %d attempt(s): %w", pos, attempts, lastErr)
}

// attemptCtx returns a context for a single attempt. It is deliberately
// independent of the run context so that an in-flight change can still complete
// after a stop signal; the drain deadline, not cancellation, bounds its time.
func (e *Engine) attemptCtx(deadline time.Time) (context.Context, context.CancelFunc) {
	timeout := e.opts.AttemptTimeout
	if !deadline.IsZero() {
		if remaining := time.Until(deadline); remaining < timeout {
			timeout = remaining
		}
	}
	if timeout < 0 {
		timeout = 0
	}
	return context.WithTimeout(context.Background(), timeout)
}

// drain processes the changes that were already read before the stop signal,
// using the remaining grace period. Anything that cannot be completed is
// counted as incomplete and left uncommitted so it is replayed after restart.
//
// A closed events channel is always ready, so the receive case observes the
// source stopping; the timeout case exists only to re-check the deadline while
// the channel is open but momentarily empty.
func (e *Engine) drain(evCh <-chan cdc_event.CDCEvent) {
	deadline := e.drainDeadline()

	for {
		select {
		case ev, ok := <-evCh:
			if !ok {
				return
			}
			if time.Now().After(deadline) {
				e.addIncomplete(1)
				e.discardRemaining(evCh)
				return
			}
			if err := e.process(&ev, deadline); err != nil {
				e.addIncomplete(1)
				e.discardRemaining(evCh)
				return
			}
		case <-time.After(time.Millisecond):
			if time.Now().After(deadline) {
				e.discardRemaining(evCh)
				return
			}
		}
	}
}

func (e *Engine) drainDeadline() time.Time {
	stop := e.stopAt.Load()
	if stop == 0 {
		stop = time.Now().UnixNano()
	}
	return time.Unix(0, stop).Add(e.opts.ShutdownGrace)
}

// effectiveDeadline merges an explicit (drain) deadline with the shutdown
// deadline implied by a stop signal, so in-flight work cannot overrun the
// shutdown grace period.
func (e *Engine) effectiveDeadline(deadline time.Time) time.Time {
	if stop := e.stopAt.Load(); stop != 0 {
		sd := time.Unix(0, stop).Add(e.opts.ShutdownGrace)
		if deadline.IsZero() || sd.Before(deadline) {
			return sd
		}
	}
	return deadline
}

// discardRemaining counts buffered changes that will not be processed.
func (e *Engine) discardRemaining(evCh <-chan cdc_event.CDCEvent) {
	n := 0
	for {
		select {
		case _, ok := <-evCh:
			if !ok {
				e.addIncomplete(n)
				return
			}
			n++
		default:
			e.addIncomplete(n)
			return
		}
	}
}

func (e *Engine) closeResources() {
	if err := e.source.Close(); err != nil {
		log.Warnf("[%s] closing source: %v", e.name, err)
	}
	if err := e.sink.Close(); err != nil {
		log.Warnf("[%s] closing sink: %v", e.name, err)
	}
	if err := e.state.Close(); err != nil {
		log.Warnf("[%s] closing state store: %v", e.name, err)
	}
}

func sleepUntil(d time.Duration, deadline time.Time) bool {
	if d <= 0 {
		if deadline.IsZero() {
			return true
		}
		return time.Now().Before(deadline)
	}
	if !deadline.IsZero() {
		if remaining := time.Until(deadline); d > remaining {
			if remaining <= 0 {
				return false
			}
			d = remaining
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	<-t.C
	if deadline.IsZero() {
		return true
	}
	return time.Now().Before(deadline)
}
