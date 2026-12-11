package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"ftvx/pkg/config"
	"ftvx/pkg/models"
)

// breakDecisionState is the lifecycle of ONE ad break from the moment it enters
// the plan until it leaves the playlist. The state machine is the single place
// that decides which material a break carries.
type breakDecisionState int

const (
	// decisionOpen: no final decision yet. The planner stops before the break,
	// so none of its seconds can be released from a drifting decision.
	decisionOpen breakDecisionState = iota
	// decisionReady: a pod (possibly empty: an explicit "no creatives") is
	// locked. The same items are expanded into every quantum of the break.
	decisionReady
	// decisionAbandoned: the break's first second reached its release deadline
	// without a pod. Every remaining second of THIS break is slate, forever;
	// a pod that arrives later is discarded for this break.
	decisionAbandoned
)

// lockedDecision is the persisted, immutable-for-the-break decision.
type lockedDecision struct {
	Start     time.Time          `json:"start"`
	DurationS int                `json:"duration_s"`
	State     breakDecisionState `json:"state"`
	Items     []models.AdItem    `json:"items,omitempty"`
	Fallback  bool               `json:"fallback,omitempty"`
}

type decisionStoreFile struct {
	Version int              `json:"version"`
	Breaks  []lockedDecision `json:"breaks"`
}

// breakRegistry is the plan-layer owner of break decisions. It wraps the
// transport pod source (the ad server broker, the registry file or noAds) and
// adds the guarantees the transport alone does not have:
//
//   - the decision is made once per break and stays fixed for all its seconds
//     and all later ticks;
//   - the tick's ad wait is bounded: background fetches and retries run off the
//     tick, and at a break's release deadline the transport may wait at most
//     dueWait (300 ms) for an answer already in flight, once per break;
//   - an abandoned break never switches back to ads, while the NEXT break has
//     its own decision and recovers as soon as the server answers;
//   - locked decisions are written next to the playlist and restored after a
//     channel restart, so a restart in the middle of a break keeps the same
//     material and does not re-announce the break as new.
//
// All methods are safe for concurrent use; in production the engine tick is the
// only caller of BreakDecision, while the transport's fetch goroutines touch
// only the inner source.
type breakRegistry struct {
	inner      podSource
	onFallback func(start time.Time)
	storePath  string

	mu     sync.Mutex
	breaks map[int64]*lockedDecision // keyed by break start Unix seconds
}

func newBreakRegistry(inner podSource, onFallback func(start time.Time), storePath string) *breakRegistry {
	r := &breakRegistry{
		inner:      inner,
		onFallback: onFallback,
		storePath:  storePath,
		breaks:     map[int64]*lockedDecision{},
	}
	r.load()
	return r
}

// BreakDecision is what buildPlan asks for a break at plan anchor now. due is
// the planner's deadline signal for the break's first second: that second is
// within LiveLeadS of the clock and is about to be released.
//
// It returns the pod items to expand (nil means slate) and locked=false while
// the decision is still open; in that case the planner must truncate the plan
// before the break. It never blocks on the network.
func (r *breakRegistry) BreakDecision(e models.TimelineEntry, due bool) ([]models.AdItem, bool) {
	key := e.Start.UTC().Unix()

	r.mu.Lock()
	lb := r.breaks[key]
	finalized := lb != nil && lb.State != decisionOpen
	r.mu.Unlock()
	if finalized {
		return r.snapshotItems(key), true
	}

	// Pump the transport. Before the deadline this is a non-blocking kick/poll
	// (background fetches and retries). At the deadline the transport may take
	// its bounded dueWait for an answer already in flight; the registry then
	// locks the decision exactly once.
	items, state := r.inner.pod(e, due)

	r.mu.Lock()
	lb = r.breaks[key]
	if lb == nil {
		lb = &lockedDecision{Start: e.Start.UTC(), DurationS: e.DurationS}
		r.breaks[key] = lb
	}
	if lb.State == decisionOpen && state == podReady {
		lb.State = decisionReady
		lb.Items = cloneItems(items)
		r.persistLocked()
	}
	if lb.State == decisionOpen && due {
		lb.State = decisionAbandoned
		lb.Items = nil
		lb.Fallback = true
		r.persistLocked()
		fb := r.onFallback
		start := e.Start
		r.mu.Unlock()
		// Stop this break's retries and make the transport discard a late pod.
		r.inner.giveUp(start)
		if fb != nil {
			fb(start)
		}
		r.mu.Lock()
	}
	switch lb.State {
	case decisionReady:
		items := cloneItems(lb.Items)
		r.mu.Unlock()
		return items, true
	case decisionAbandoned:
		r.mu.Unlock()
		return nil, true
	default:
		r.mu.Unlock()
		return cloneItems(items), false
	}
}

// podSource implementation: buildPlan talks to the registry through the
// breakDecider interface when available; these keep it usable as a podSource.
func (r *breakRegistry) pod(e models.TimelineEntry, due bool) ([]models.AdItem, podState) {
	items, locked := r.BreakDecision(e, due)
	if locked {
		return items, podReady
	}
	return items, podPending
}

// giveUp locks a break as abandoned (used by the planner's legacy fallback path
// and by tests). The decision is made at most once and the fallback event at
// most once.
func (r *breakRegistry) giveUp(start time.Time) {
	key := start.UTC().Unix()
	r.mu.Lock()
	lb := r.breaks[key]
	if lb == nil {
		lb = &lockedDecision{Start: start.UTC()}
		r.breaks[key] = lb
	}
	already := lb.State == decisionAbandoned
	if !already {
		lb.State = decisionAbandoned
		lb.Items = nil
		lb.Fallback = true
		r.persistLocked()
		fb := r.onFallback
		r.mu.Unlock()
		r.inner.giveUp(start)
		if fb != nil {
			fb(start)
		}
		return
	}
	r.mu.Unlock()
	r.inner.giveUp(start)
}

// evict forgets breaks that ended more than an hour ago and forwards eviction to
// the transport (which keeps its own per-break maps).
func (r *breakRegistry) evict(now time.Time) {
	r.inner.evict(now)
	cutoff := now.Add(-time.Hour).Unix()
	r.mu.Lock()
	changed := false
	for key, lb := range r.breaks {
		end := lb.Start.Unix() + int64(lb.DurationS)
		if end < cutoff {
			delete(r.breaks, key)
			changed = true
		}
	}
	if changed {
		r.persistLocked()
	}
	r.mu.Unlock()
}

// decisionFor is used by tests and status code: the current state and a copy of
// the locked items for a break.
func (r *breakRegistry) decisionFor(start time.Time) (breakDecisionState, []models.AdItem) {
	r.mu.Lock()
	defer r.mu.Unlock()
	lb := r.breaks[start.UTC().Unix()]
	if lb == nil {
		return decisionOpen, nil
	}
	return lb.State, cloneItems(lb.Items)
}

// snapshotDecisions returns copies of all finalized decisions (used to restore
// the announced on-air program after a restart).
func (r *breakRegistry) snapshotDecisions() []lockedDecision {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]lockedDecision, 0, len(r.breaks))
	for _, lb := range r.breaks {
		if lb.State == decisionOpen {
			continue
		}
		cp := *lb
		cp.Items = cloneItems(lb.Items)
		out = append(out, cp)
	}
	return out
}

func (r *breakRegistry) snapshotItems(key int64) []models.AdItem {
	r.mu.Lock()
	defer r.mu.Unlock()
	lb := r.breaks[key]
	if lb == nil {
		return nil
	}
	return cloneItems(lb.Items)
}

func cloneItems(in []models.AdItem) []models.AdItem {
	if len(in) == 0 {
		return nil
	}
	return append([]models.AdItem(nil), in...)
}

// persistLocked writes the decision file atomically. The caller holds r.mu; the
// file is tiny (one record per recent break), so a synchronous write keeps the
// restart state deterministic.
func (r *breakRegistry) persistLocked() {
	if r.storePath == "" {
		return
	}
	rec := decisionStoreFile{Version: 1}
	for _, lb := range r.breaks {
		if lb.State == decisionOpen {
			continue
		}
		cp := *lb
		cp.Items = cloneItems(lb.Items)
		rec.Breaks = append(rec.Breaks, cp)
	}
	bs, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return
	}
	if err := atomicWrite(r.storePath, bs, config.Config{IOTmpSuffix: ".tmp"}); err != nil {
		// A lost decision file only weakens restart reconciliation; the live
		// state machine in memory keeps working and the next lock rewrites it.
		_ = err
	}
}

func (r *breakRegistry) load() {
	if r.storePath == "" {
		return
	}
	bs, err := os.ReadFile(r.storePath)
	if err != nil {
		return
	}
	var rec decisionStoreFile
	if err := json.Unmarshal(bs, &rec); err != nil {
		return
	}
	for i := range rec.Breaks {
		lb := rec.Breaks[i]
		if lb.State != decisionReady && lb.State != decisionAbandoned {
			continue
		}
		lb.Start = lb.Start.UTC()
		lb.Items = cloneItems(lb.Items)
		r.breaks[lb.Start.Unix()] = &lb
	}
}

// creativeAt returns the creative that owns quantum offset seconds inside a
// locked pod, mirroring buildAdBreakQuanta's expansion (creatives in order, each
// occupying DurationS/seg quanta; slate padding is not part of the pod).
func creativeAt(items []models.AdItem, offsetS, segSec int) *models.AdItem {
	if segSec <= 0 {
		segSec = 1
	}
	pos := 0
	for i := range items {
		n := items[i].DurationS / segSec
		if offsetS >= pos && offsetS < pos+n {
			return &items[i]
		}
		pos += n
	}
	return nil
}

// decisionStorePath is the durable location of break decisions for a variant.
func decisionStorePath(originRoot, channelID string) string {
	return filepath.Join(originRoot, "hls", channelID, "break-decisions.json")
}

// reconcileOnAir adopts the program state of the restored window after a restart
// so the first segments appended by the new process do not re-announce a break
// that was already on the air. It uses the persisted locked decisions together
// with the newest restored ProgramDateTime (the release edge of the old run).
func (e *engine) reconcileOnAir() {
	if e.restoreBaseline.IsZero() {
		return
	}
	reg, ok := e.pods.(*breakRegistry)
	if !ok {
		return
	}
	base := e.restoreBaseline.UTC()
	for _, lb := range reg.snapshotDecisions() {
		start := lb.Start.UTC()
		end := start.Add(time.Duration(lb.DurationS) * time.Second)
		if base.Before(start) || !base.Before(end) {
			continue // the restored release edge is outside this break
		}
		switch lb.State {
		case decisionAbandoned:
			// The old run already filled this break with slate; keep announcing
			// the same slate state instead of a new slate.started.
			e.onAir = onAir{kind: "slate"}
		case decisionReady:
			cur := onAir{kind: "ad", brk: start}
			if off := int(base.Sub(start) / time.Second); off >= 0 {
				if c := creativeAt(lb.Items, off, e.cfg.SegmentSec); c != nil {
					cur.title = c.CreativeID
				}
			}
			e.onAir = cur
		}
		return
	}
}
