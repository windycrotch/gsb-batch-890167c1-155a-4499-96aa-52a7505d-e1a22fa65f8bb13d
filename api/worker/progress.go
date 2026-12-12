package worker

import (
	"math"
	"strconv"
	"sync"

	"github.com/alfg/openencoder/api/types"
)

// Job-wide progress scale. The single progress column represents one whole job
// (download -> probe -> encode -> upload). Mapping each stage's relative
// 0..100 progress into disjoint, ordered ranges makes the percentage monotonic
// across stage boundaries instead of jumping from download's 100 back to a
// small encode frame percentage.
const (
	rangeDownloadLo = 0.0
	rangeDownloadHi = 15.0

	rangeProbeLo = 15.0
	rangeProbeHi = 20.0

	rangeEncodeLo = 20.0
	rangeEncodeHi = 90.0

	rangeUploadLo = 90.0
	rangeUploadHi = 99.0
)

// roundPercent rounds to two decimals to avoid float noise creating phantom
// regressions between sampled values.
func roundPercent(p float64) float64 {
	return math.Round(p*100) / 100
}

// clampPercent clamps a percentage into [0,100]. NaN/Inf are treated as 0 by
// callers that first validate; this helper is intentionally total.
func clampPercent(p float64) float64 {
	if math.IsNaN(p) || math.IsInf(p, 0) {
		return 0
	}
	if p < 0 {
		return 0
	}
	if p > 100 {
		return 100
	}
	return p
}

// mapStageProgress maps stage-relative progress in [0,100] onto the job-wide
// interval [lo, hi].
func mapStageProgress(lo, hi, stagePct float64) float64 {
	p := clampPercent(stagePct)
	return roundPercent(lo + (hi-lo)*p/100)
}

// progressKey identifies the monotonic sequence of one job generation. A
// restart increments attempt and therefore starts a fresh sequence.
func progressKey(guid string, attempt int64) string {
	return guid + "/" + strconv.FormatInt(attempt, 10)
}

// package-level high-water registry used by the legacy/report helper and by
// tests that exercise acceptProgress directly.
var (
	progressMu        sync.Mutex
	progressHighWater = map[string]float64{}
)

// forgetProgress drops the high-water mark for a generation. The runner calls
// it when the execution ends so a reused process/guid starts cleanly.
func forgetProgress(guid string, attempt int64) {
	progressMu.Lock()
	delete(progressHighWater, progressKey(guid, attempt))
	progressMu.Unlock()
}

// acceptProgress applies the strict monotonic gate for a job generation.
//
// The input is clamped to [0,100] and rounded to two decimals. It is accepted
// only when strictly greater than the last accepted value for the same
// (guid, attempt); equal or backwards values are rejected. Strictness means
// duplicate samples never move the bar and rounding jitter cannot regress it.
func acceptProgress(guid string, attempt int64, pct float64) (float64, bool) {
	pct = roundPercent(clampPercent(pct))

	progressMu.Lock()
	defer progressMu.Unlock()

	key := progressKey(guid, attempt)
	if last, ok := progressHighWater[key]; ok && pct <= last {
		return 0, false
	}
	progressHighWater[key] = pct
	return pct, true
}

// ProgressSink persists progress for one job generation. The production
// implementation is data.Jobs.UpdateEncodeProgressByID, whose SQL additionally
// enforces monotonicity, the generation fence and the active-status fence.
type ProgressSink interface {
	UpdateEncodeProgressByID(encodeID int64, attempt int64, progress float64, speed string, fps float64) error
}

// progressReporter is the per-execution monotonic progress writer. It keeps its
// own high-water mark so each Runner instance is independent and testable.
type progressReporter struct {
	guid     string
	attempt  int64
	encodeID int64
	sink     ProgressSink

	mu   sync.Mutex
	last float64
	has  bool
}

func newProgressReporter(sink ProgressSink, guid string, attempt, encodeID int64) *progressReporter {
	return &progressReporter{
		guid:     guid,
		attempt:  attempt,
		encodeID: encodeID,
		sink:     sink,
	}
}

// accept applies the instance-level strict monotonic gate.
func (p *progressReporter) accept(overall float64) (float64, bool) {
	v := roundPercent(clampPercent(overall))

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.has && v <= p.last {
		return 0, false
	}
	p.last = v
	p.has = true
	return v, true
}

// reportOverall gates and persists a job-wide percentage. Returns true when
// the value was accepted and handed to the sink.
func (p *progressReporter) reportOverall(overall float64, speed string, fps float64) bool {
	v, ok := p.accept(overall)
	if !ok {
		return false
	}
	if p.sink != nil {
		if err := p.sink.UpdateEncodeProgressByID(p.encodeID, p.attempt, v, speed, fps); err != nil {
			log.Error("failed to persist progress: ", err)
		}
	}
	return true
}

// reportStage maps a stage-relative percentage into the job-wide scale and
// reports it with encoder speed/fps metadata.
func (p *progressReporter) reportStage(lo, hi, stagePct float64, speed string, fps float64) bool {
	return p.reportOverall(mapStageProgress(lo, hi, stagePct), speed, fps)
}

// pin reports an exact job-wide boundary value (for example 15 after download
// or 100 just before the completed transition).
func (p *progressReporter) pin(value float64) bool {
	return p.reportOverall(value, "", 0)
}

// snapshotLast returns the last accepted value (tests/observability).
func (p *progressReporter) snapshotLast() (float64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.last, p.has
}

// activeStatuses returns the statuses in which progress may be written; kept
// here so worker-side tests and the reporter share the same contract.
func activeProgressStatuses() []string {
	return types.ActiveJobStatuses
}
