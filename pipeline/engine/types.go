// Package engine implements the deterministic, correctness-first processing
// loop shared by every Prensio pipeline.
//
// The loop is intentionally small:
//
//	read -> transform -> encode -> deliver -> commit position
//
// and every step has an explicit outcome:
//
//   - A position may only advance after the corresponding change has been
//     delivered successfully (or has been deliberately dropped by the
//     transformer).
//   - A failed delivery or transformation never advances the position.
//   - Delivery failures are retried within a bounded budget. When the budget
//     is exhausted the pipeline enters a terminal Failed state, stops pulling
//     new changes and reports the error instead of silently continuing.
//   - On shutdown the engine first stops pulling, then drains the changes that
//     were already read, all within a bounded grace period.
//
// The engine has no dependency on MySQL or Kafka. Concrete sources, sinks and
// state stores are injected, which is what makes the local acceptance suite
// runnable without any external service.
package engine

import (
	"context"
	"time"

	"github.com/vnvo/prensio/pipeline/cdc_event"
)

// Position is an opaque, source-defined resume token. The engine only compares
// it for emptiness and reflects it back into the state store; it never
// interprets its contents. A position is committed strictly after the change it
// belongs to has been delivered, which gives at-least-once delivery: a crash in
// the small window between delivery and commit can replay a change, but can
// never skip one.
type Position = string

// Source produces ordered change events starting from a committed position.
//
// Implementations must:
//   - start delivering strictly after from (an empty from means "from the
//     earliest position the source can offer"),
//   - close the Events channel when they stop producing, either because the
//     stream ended, Close was called, or the Open context was cancelled,
//   - never send on Events after the channel is closed,
//   - report a terminal read error through Err.
type Source interface {
	Open(ctx context.Context, from Position) error
	Events() <-chan cdc_event.CDCEvent
	Err() error
	Close() error
}

// Sink delivers encoded messages downstream. Write must be synchronous: it only
// returns nil once the events are durably accepted. Returning an error means the
// engine must not advance the position and must retry within its budget.
type Sink interface {
	Write(ctx context.Context, msgs []Outbound) error
	Close() error
}

// StateStore persists the last committed position. Commit must be synchronous
// and must surface failures: a swallowed error here is exactly what lets a
// position advance while the corresponding message is missing downstream.
type StateStore interface {
	Load(ctx context.Context) (Position, error)
	Commit(ctx context.Context, pos Position) error
	Close() error
}

// Transformer mutates an event in place and returns a verdict. A nil
// transformer means every event is forwarded unchanged.
type Transformer interface {
	Apply(e *cdc_event.CDCEvent) (int, error)
}

// State is the externally observable lifecycle state of a pipeline.
type State string

const (
	StatePending  State = "pending"
	StateRunning  State = "running"
	StateDraining State = "draining"
	StateStopped  State = "stopped"
	StateFailed   State = "failed"
)

// Status is an immutable snapshot of a pipeline's progress. It is the
// observability surface required to tell a healthy, a draining and a
// terminally failed pipeline apart.
type Status struct {
	Name        string
	State       State
	Position    Position // last position committed successfully
	Delivered   uint64   // events written downstream
	Dropped     uint64   // events dropped by the transformer
	Attempts    uint64   // downstream write attempts, including retries
	Incomplete  uint64   // changes read but never delivered before shutdown
	Err         string   // non-empty only in the Failed state
	StartedAt   time.Time
	UpdatedAt   time.Time
}

// Failed reports whether the pipeline reached its terminal failure state.
func (s Status) Failed() bool { return s.State == StateFailed }

// Options tune the engine. Zero values fall back to defaults.
type Options struct {
	Name string

	// Retry governs downstream delivery and state commit attempts.
	Retry RetryPolicy

	// AttemptTimeout bounds a single delivery/commit attempt. It must stay
	// below ShutdownGrace so a stuck write cannot overrun the drain budget.
	AttemptTimeout time.Duration

	// ShutdownGrace is the total time allowed from the moment a stop signal is
	// observed until resources are closed.
	ShutdownGrace time.Duration

	// Observer, when set, receives per-event completion callbacks. It must not
	// block. OnDelivered reports the latency of the full
	// read->transform->deliver->commit chain for that change.
	Observer Observer
}

// Observer receives per-event outcomes. Implementations must be fast and must
// not call back into the engine.
type Observer interface {
	OnDelivered(ev *cdc_event.CDCEvent, latency time.Duration)
	OnDropped(ev *cdc_event.CDCEvent)
}
