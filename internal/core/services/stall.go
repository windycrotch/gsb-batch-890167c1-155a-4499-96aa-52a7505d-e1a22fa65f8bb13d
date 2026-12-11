package services

import (
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/emoss08/gtc/internal/core/domain"
	"github.com/emoss08/gtc/internal/infrastructure/metrics"
)

// stallLogInterval is how often a sink that stays unavailable is reported
// again after the first warning.
const stallLogInterval = time.Minute

// StallChangeFunc is notified after a sink's stall set changes: a sink enters
// the stalled set (stalled=true, on the first failed delivery of an outage)
// or leaves it (stalled=false, on the first successful delivery that
// converges the episode). Callbacks run without the stalls lock held.
type StallChangeFunc func(sink string, stalled bool)

// stalls tracks the sinks the pipeline is waiting for, for readiness, the
// cdc_sink_stalled gauge and the log: one warning when a sink stalls, one a
// minute while it stays down, and one line when it is back.
type stalls struct {
	logger   *slog.Logger
	onChange StallChangeFunc

	mu     sync.Mutex
	bySink map[string]*stall
}

type stall struct {
	since    time.Time
	attempts int
	err      string
	loggedAt time.Time
}

func newStalls(logger *slog.Logger, onChange StallChangeFunc) *stalls {
	return &stalls{
		logger:   logger,
		onChange: onChange,
		bySink:   make(map[string]*stall),
	}
}

// record notes a failed delivery to an unavailable sink. The first one of an
// outage starts the stall; a stall that continues across stream replays keeps
// its start and accumulates only the failed delivery rounds.
func (t *stalls) record(sink string, err error) {
	now := time.Now()
	t.mu.Lock()

	st, ok := t.bySink[sink]
	created := false
	if !ok {
		st = &stall{since: now, loggedAt: now}
		t.bySink[sink] = st
		created = true
		metrics.SinkStalled.WithLabelValues(sink).Set(1)
		t.logger.Warn("sink unavailable: holding the stream position until it recovers; nothing is dead-lettered",
			slog.String("sink", sink),
			slog.String("error", err.Error()),
		)
	} else {
		metrics.SinkStallRetries.WithLabelValues(sink).Inc()
	}
	st.attempts++
	st.err = err.Error()

	if now.Sub(st.loggedAt) >= stallLogInterval {
		st.loggedAt = now
		t.logger.Warn("sink still unavailable; stream held",
			slog.String("sink", sink),
			slog.Duration("stalled_for", now.Sub(st.since).Round(time.Second)),
			slog.Int("attempts", st.attempts),
			slog.String("error", st.err),
		)
	}
	t.mu.Unlock()

	if created && t.onChange != nil {
		t.onChange(sink, true)
	}
}

// clear ends a sink's stall: it took a batch, or answered with a failure that
// is about the data rather than its availability. The stall record — start
// time, attempt count and the last error — is removed in the same step, so a
// later outage starts from a clean record and the panel never shows stale
// error or count.
func (t *stalls) clear(sink string) {
	t.mu.Lock()
	st, ok := t.bySink[sink]
	if !ok {
		t.mu.Unlock()
		return
	}
	delete(t.bySink, sink)
	metrics.SinkStalled.WithLabelValues(sink).Set(0)
	t.mu.Unlock()

	t.logger.Info("sink available again; stream resumed",
		slog.String("sink", sink),
		slog.Duration("stalled_for", time.Since(st.since).Round(time.Millisecond)),
		slog.Int("attempts", st.attempts),
	)
	if t.onChange != nil {
		t.onChange(sink, false)
	}
}

// reset drops every stall record (used when the service stops). It does not
// fire change callbacks: the process is exiting and readiness is no longer
// served by this instance.
func (t *stalls) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for sink := range t.bySink {
		metrics.SinkStalled.WithLabelValues(sink).Set(0)
		delete(t.bySink, sink)
	}
}

// list returns the current stalls in a stable, reproducible order: sink
// names are sorted lexicographically, so repeated polls and several
// downstreams recovering in different orders produce the same sequence for
// the same set of stalled sinks.
func (t *stalls) list() []domain.SinkStall {
	t.mu.Lock()
	defer t.mu.Unlock()

	if len(t.bySink) == 0 {
		return nil
	}
	names := make([]string, 0, len(t.bySink))
	for name := range t.bySink {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]domain.SinkStall, 0, len(names))
	for _, name := range names {
		st := t.bySink[name]
		out = append(out, domain.SinkStall{
			Sink:     name,
			Since:    st.since,
			Attempts: st.attempts,
			Error:    st.err,
		})
	}
	return out
}
