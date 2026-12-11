package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/guohuiyuan/music-lib/model"
)

// SearchItems holds the items returned by a single source for one search
// request. A source only fills the slice that matches the requested search
// kind, but the struct keeps all three so the aggregation layer does not need
// to know which kind is being searched.
type SearchItems struct {
	Songs     []model.Song
	Playlists []model.Playlist
	Albums    []model.Playlist
}

// Len reports the total number of items in the result set.
func (i SearchItems) Len() int {
	return len(i.Songs) + len(i.Playlists) + len(i.Albums)
}

// IsEmpty reports whether the source produced no items at all.
func (i SearchItems) IsEmpty() bool {
	return i.Len() == 0
}

// SourceStatus describes how a single source finished (or did not finish)
// within the aggregation budget.
type SourceStatus string

const (
	// SourceStatusSuccess means the source returned before the request
	// finished; it may still have returned an empty list.
	SourceStatusSuccess SourceStatus = "success"
	// SourceStatusFailed means the source returned an error or panicked.
	SourceStatusFailed SourceStatus = "failed"
	// SourceStatusTimeout means the source did not finish within the
	// request budget and its results were not included.
	SourceStatusTimeout SourceStatus = "timeout"
	// SourceStatusCanceled means the request context was canceled (for
	// example the client disconnected, or a newer request on the same
	// search session superseded this one) before the source finished.
	SourceStatusCanceled SourceStatus = "canceled"
	// SourceStatusUnsupported means the source cannot answer this search
	// kind at all.
	SourceStatusUnsupported SourceStatus = "unsupported"
)

// SourceRun is one unit of work handed to Aggregate: a source name plus the
// function that performs the search. A nil Run marks a source that does not
// support the requested search kind; it is reported as unsupported without
// being executed.
type SourceRun struct {
	Source string
	Name   string
	Run    func(ctx context.Context) (SearchItems, error)
}

// SourceReport is the per-source outcome included in the aggregate result.
type SourceReport struct {
	Source     string       `json:"source"`
	Name       string       `json:"name,omitempty"`
	Status     SourceStatus `json:"status"`
	Count      int          `json:"count"`
	DurationMS int64        `json:"duration_ms"`
	Error      string       `json:"error,omitempty"`
}

// AggregateOptions controls the aggregation deadline behaviour.
type AggregateOptions struct {
	// Budget is the hard upper bound on how long Aggregate waits for all
	// sources, measured from the moment it is called.
	Budget time.Duration
	// GraceAfterFirstSuccess is how long Aggregate keeps waiting for the
	// remaining sources once the first source has succeeded. It bounds how
	// long a slow platform can delay results that are already available.
	// A zero value uses DefaultSearchGrace; a negative value disables the
	// grace period entirely.
	GraceAfterFirstSuccess time.Duration
}

const (
	// DefaultSearchBudget is the hard ceiling on how long one aggregation may
	// wait. 1.6s leaves headroom under the two second P95 objective for
	// request parsing and response encoding.
	DefaultSearchBudget = 1600 * time.Millisecond
	// DefaultSearchGrace keeps waiting for the remaining platforms for up to
	// 700ms after the first platform succeeds. Fast platforms are therefore
	// never held back by a stuck one, while platforms that answer promptly
	// still make it into the same response.
	DefaultSearchGrace = 700 * time.Millisecond
	// defaultMaxInflightSearchCalls caps how many provider calls may be in
	// flight at once. Provider calls that ignore cancellation keep their
	// slot until they return, so the cap bounds goroutine and memory growth
	// under a flood of abandoned requests.
	defaultMaxInflightSearchCalls = 1024
)

// DefaultAggregateOptions returns the production aggregation settings,
// optionally overridden through MUSIC_SEARCH_BUDGET_MS and
// MUSIC_SEARCH_GRACE_MS for local experiments.
func DefaultAggregateOptions() AggregateOptions {
	return AggregateOptions{
		Budget:                 durationFromEnv("MUSIC_SEARCH_BUDGET_MS", DefaultSearchBudget),
		GraceAfterFirstSuccess: durationFromEnv("MUSIC_SEARCH_GRACE_MS", DefaultSearchGrace),
	}
}

func durationFromEnv(name string, fallback time.Duration) time.Duration {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	ms, err := strconv.Atoi(raw)
	if err != nil || ms <= 0 {
		return fallback
	}
	return time.Duration(ms) * time.Millisecond
}

func (o AggregateOptions) normalized() AggregateOptions {
	if o.Budget <= 0 {
		o.Budget = DefaultSearchBudget
	}
	if o.GraceAfterFirstSuccess < 0 {
		o.GraceAfterFirstSuccess = 0
	} else if o.GraceAfterFirstSuccess == 0 {
		o.GraceAfterFirstSuccess = DefaultSearchGrace
	}
	if o.GraceAfterFirstSuccess > o.Budget {
		o.GraceAfterFirstSuccess = o.Budget
	}
	return o
}

// AggregateResult is the outcome of one multi-source search.
type AggregateResult struct {
	// Items contains only the results produced during this call, ordered by
	// the order of the input runs so responses are deterministic.
	Items SearchItems `json:"-"`
	// Reports describes each source in input order.
	Reports []SourceReport `json:"sources"`
	// Partial is true when at least one source did not succeed.
	Partial bool `json:"partial"`
}

var searchSlotPool = make(chan struct{}, defaultMaxInflightSearchCalls)

func acquireSearchSlot(ctx context.Context) error {
	select {
	case searchSlotPool <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releaseSearchSlot() {
	<-searchSlotPool
}

// Aggregate runs every source concurrently, waits for results under a single
// request deadline and returns only the data produced by this call. Once the
// first source succeeds it waits at most GraceAfterFirstSuccess for the rest,
// so a slow platform can never hold back results that are already available.
// Aggregate never blocks on sources that ignore the deadline: every worker
// writes into a buffered channel so it can finish and be collected even after
// the caller has moved on.
func Aggregate(ctx context.Context, runs []SourceRun, opts AggregateOptions) AggregateResult {
	opts = opts.normalized()
	start := time.Now()

	// Derive a cancellable context so that once the caller has its answer,
	// any cooperative source still running is told to stop.
	callCtx, cancel := context.WithTimeout(ctx, opts.Budget)
	defer cancel()

	reports := make([]SourceReport, len(runs))
	collected := make([]SearchItems, len(runs))
	finished := make([]bool, len(runs))
	pending := 0

	// The channel is buffered with one slot per run so a worker whose result
	// is no longer needed can still send and exit instead of leaking.
	outcomes := make(chan sourceOutcome, len(runs))

	for index := range runs {
		reports[index] = SourceReport{
			Source: runs[index].Source,
			Name:   runs[index].Name,
			Status: SourceStatusUnsupported,
		}
		if runs[index].Run == nil {
			reports[index].Error = "source does not support this search type"
			finished[index] = true
			continue
		}
		pending++
		go func(index int, run func(context.Context) (SearchItems, error)) {
			started := time.Now()
			items, err := executeSearch(callCtx, run)
			outcomes <- sourceOutcome{
				index:   index,
				items:   items,
				err:     err,
				elapsed: time.Since(started),
			}
		}(index, runs[index].Run)
	}

	budgetTimer := time.NewTimer(opts.Budget)
	defer budgetTimer.Stop()

	var graceTimer *time.Timer
	var graceC <-chan time.Time
	defer func() {
		if graceTimer != nil {
			graceTimer.Stop()
		}
	}()

	canceled := false

collect:
	for pending > 0 {
		select {
		case outcome := <-outcomes:
			pending--
			finished[outcome.index] = true
			report := &reports[outcome.index]
			report.DurationMS = outcome.elapsed.Milliseconds()
			if outcome.err != nil {
				switch {
				case ctx.Err() != nil && errors.Is(outcome.err, ctx.Err()):
					// The caller went away (client disconnect or a newer
					// search superseded this one). A cooperative source
					// surfaced that cancellation as an error; report it as
					// canceled so it is not mistaken for a platform failure.
					report.Status = SourceStatusCanceled
				case callCtx.Err() != nil && errors.Is(outcome.err, callCtx.Err()):
					// The request's own budget expired while the source was
					// still running.
					report.Status = SourceStatusTimeout
				default:
					report.Status = SourceStatusFailed
				}
				report.Error = outcome.err.Error()
				continue
			}
			report.Status = SourceStatusSuccess
			report.Count = outcome.items.Len()
			collected[outcome.index] = outcome.items
			if graceC == nil {
				// First source to succeed: start the grace countdown that
				// bounds how long the remaining (possibly stuck) sources may
				// keep the response waiting.
				graceTimer = time.NewTimer(opts.GraceAfterFirstSuccess)
				graceC = graceTimer.C
			}
		case <-graceC:
			break collect
		case <-budgetTimer.C:
			break collect
		case <-callCtx.Done():
			// Distinguish "the caller canceled (client gone / superseded)"
			// from "the hard deadline elapsed".
			canceled = ctx.Err() != nil
			break collect
		}
	}

	result := AggregateResult{Reports: reports}
	for index := range reports {
		if finished[index] {
			continue
		}
		reports[index].DurationMS = time.Since(start).Milliseconds()
		if canceled {
			// The caller gave up (client disconnect or a newer request on the
			// same session). Surface the context error so callers can tell a
			// canceled request from a slow one.
			reports[index].Status = SourceStatusCanceled
			reports[index].Error = callCtx.Err().Error()
			continue
		}
		// Grace or budget expired while this source was still running.
		reports[index].Status = SourceStatusTimeout
		reports[index].Error = fmt.Sprintf(
			"source did not respond within the %s search budget",
			opts.Budget,
		)
	}

	// Assemble in input order. Only data captured by this call is used, so a
	// response can never contain items from another request.
	for index := range collected {
		if !finished[index] || reports[index].Status != SourceStatusSuccess {
			continue
		}
		result.Items.Songs = append(result.Items.Songs, collected[index].Songs...)
		result.Items.Playlists = append(result.Items.Playlists, collected[index].Playlists...)
		result.Items.Albums = append(result.Items.Albums, collected[index].Albums...)
	}

	for index := range reports {
		if reports[index].Status != SourceStatusSuccess {
			result.Partial = true
			break
		}
	}

	return result
}

type sourceOutcome struct {
	index   int
	items   SearchItems
	err     error
	elapsed time.Duration
}

// executeSearch bounds concurrent provider calls and isolates panics. The
// slot is held until the provider actually returns, so this cap also bounds
// how much abandoned work can pile up.
func executeSearch(ctx context.Context, run func(context.Context) (SearchItems, error)) (SearchItems, error) {
	if err := acquireSearchSlot(ctx); err != nil {
		return SearchItems{}, err
	}
	defer releaseSearchSlot()
	return runSafely(ctx, run)
}

// runSafely isolates a provider panic so one broken platform cannot take the
// whole aggregation (and therefore the HTTP handler) down.
func runSafely(ctx context.Context, run func(context.Context) (SearchItems, error)) (items SearchItems, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			items = SearchItems{}
			err = fmt.Errorf("source panicked: %v", recovered)
		}
	}()
	return run(ctx)
}
