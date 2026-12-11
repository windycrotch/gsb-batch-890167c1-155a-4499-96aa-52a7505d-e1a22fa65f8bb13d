package schedule

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// LiveBreakConflict is returned when a schedule change would put a new slot into
// the remaining seconds of an ad break that is already on the air.
//
// An ad break owns one material decision for its whole life (see the engine's
// breakRegistry): once the break is on the air, its seconds must stay with the
// same pod or with the slate the break was abandoned to. Cutting a new slot into
// the middle of it would make one break carry two material decisions and would
// move the resume point of the program after it. The change is therefore refused
// and the original schedule is left exactly as it was.
type LiveBreakConflict struct {
	BreakStart time.Time
	BreakEnd   time.Time
	At         time.Time
}

func (e *LiveBreakConflict) Error() string {
	return fmt.Sprintf("a live ad break (%s..%s) cannot be cut by a schedule change at %s; keep the break whole",
		e.BreakStart.Format(time.RFC3339), e.BreakEnd.Format(time.RFC3339), e.At.Format(time.RFC3339))
}

// LiveBreakAt returns the ad_break entry whose interval contains t ([Start, End)).
// When several entries cover t (an overlapping schedule), the first sorted one is
// returned; callers normally validate that schedules never overlap.
func LiveBreakAt(entries []Entry, t time.Time) (Entry, bool) {
	for _, e := range entries {
		if e.Type == "ad_break" && !e.Start.After(t) && endOf(e).After(t) {
			return e, true
		}
	}
	return Entry{}, false
}

// RejectInsertIntoLiveBreak returns a *LiveBreakConflict when at lies inside an
// ad break that is on the air at at. It never mutates entries.
func RejectInsertIntoLiveBreak(entries []Entry, at time.Time) error {
	if b, ok := LiveBreakAt(entries, at); ok {
		return &LiveBreakConflict{BreakStart: b.Start, BreakEnd: endOf(b), At: at}
	}
	return nil
}

// IntervalsOverlap reports whether the half-open intervals [a.Start, a.End) and
// [b.Start, b.End) share at least one whole second.
func IntervalsOverlap(a, b Entry) bool {
	return a.Start.Before(endOf(b)) && b.Start.Before(endOf(a))
}

// CheckReplacementAgainstSurvivors guards a window replacement.
//
// existing are the entries that overlap the replaced window [from,to) as read
// inside the change transaction. Entries whose Start is before from are not
// deleted by the replacement (the store deletes only entries that start in
// [from,to)); a proposed entry overlapping such a survivor would create two
// owners for the same seconds and is refused.
//
// Independently of the window bookkeeping, no proposed entry may reach into the
// remaining interval [now, breakEnd) of an ad break that is live at now: that is
// the "insert a new slot into a break that is already airing" race.
func CheckReplacementAgainstSurvivors(existing []Entry, now, from time.Time, proposed []Entry) error {
	for _, p := range proposed {
		pEnd := endOf(p)
		for _, e := range existing {
			if e.Start.Before(from) && IntervalsOverlap(p, e) {
				return bad("entries", "entry at %s overlaps the surviving entry %s (%s..%s) outside the replaced window",
					p.Start.Format(time.RFC3339), e.Type, e.Start.Format(time.RFC3339), endOf(e).Format(time.RFC3339))
			}
		}
		if b, ok := LiveBreakAt(existing, now); ok {
			if p.Start.Before(endOf(b)) && pEnd.After(now) {
				return &LiveBreakConflict{BreakStart: b.Start, BreakEnd: endOf(b), At: now}
			}
		}
	}
	return nil
}

// Normalize sorts entries by start and checks their shape and mutual
// non-overlap, without the window bounds that Validate adds for an API request.
func Normalize(entries []Entry) ([]Entry, error) {
	if len(entries) > MaxEntries {
		return nil, bad("entries", "more than %d entries", MaxEntries)
	}
	out := append([]Entry(nil), entries...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Start.Before(out[j].Start) })
	for i, e := range out {
		f := fmt.Sprintf("entries[%d]", i)
		if !validTypes[e.Type] {
			return nil, bad(f+".type", "must be content, bumper, slate or ad_break")
		}
		switch e.Type {
		case "content", "bumper":
			if e.AssetID == "" && e.URI == "" {
				return nil, bad(f, "a %s needs an asset_id or a uri", e.Type)
			}
		case "ad_break":
			if e.AssetID != "" || e.URI != "" {
				return nil, bad(f, "an ad_break has no asset: the ads service chooses what to play")
			}
		}
		if e.DurationS <= 0 {
			return nil, bad(f+".duration", "must be positive")
		}
		if e.OffsetS < 0 {
			return nil, bad(f+".offset_s", "must not be negative")
		}
		if e.Start.Nanosecond() != 0 {
			return nil, bad(f+".start", "must be a whole second")
		}
		if i > 0 && e.Start.Before(endOf(out[i-1])) {
			return nil, bad(f, "overlaps the entry before it (it ends at %s)", endOf(out[i-1]).Format(time.RFC3339))
		}
	}
	return out, nil
}

// MergeWindow applies a window replacement the way the store does: entries that
// start in [from,to) are removed, the proposed entries are added, and the result
// is sorted. It returns the merged list; callers validate it afterwards.
func MergeWindow(old []Entry, from, to time.Time, proposed []Entry) []Entry {
	var out []Entry
	for _, e := range old {
		if e.Start.Before(from) || !e.Start.Before(to) {
			out = append(out, e)
		}
	}
	out = append(out, proposed...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Start.Before(out[j].Start) })
	return out
}

// Board is a concurrency-safe in-memory schedule. Every mutation is serialized
// and passes the same normalization and live-break guards as the HTTP API and
// the PostgreSQL transaction, so concurrent schedule changes can never leave
// two entries owning the same second or cut a break that is on the air.
//
// The production control-api keeps the authoritative schedule in PostgreSQL and
// serializes edits with a row lock; Board is the pure, testable expression of
// that same invariant and is useful for embedders that keep a local plan.
type Board struct {
	mu      sync.Mutex
	entries []Entry
	now     func() time.Time
}

// NewBoard creates a board from an already complete schedule.
func NewBoard(entries []Entry) (*Board, error) {
	sorted, err := Normalize(entries)
	if err != nil {
		return nil, err
	}
	return &Board{entries: sorted, now: time.Now}, nil
}

// SetClock overrides the clock used by the live-break guard (tests).
func (b *Board) SetClock(now func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now != nil {
		b.now = now
	}
}

// Snapshot returns a copy of the current entries, sorted.
func (b *Board) Snapshot() []Entry {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Entry(nil), b.entries...)
}

// Insert applies InsertShift under the board lock and refuses to insert into a
// live ad break. On any error the board is unchanged.
func (b *Board) Insert(at time.Time, ins Entry) (Edit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if at.Nanosecond() != 0 {
		return Edit{}, bad("at", "must be a whole second")
	}
	if err := RejectInsertIntoLiveBreak(b.entries, at); err != nil {
		return Edit{}, err
	}
	ed, err := InsertShift(b.entries, at, ins)
	if err != nil {
		return Edit{}, err
	}
	merged := MergeWindow(b.entries, ed.From, ed.To, ed.Entries)
	if _, err := Normalize(merged); err != nil {
		return Edit{}, err
	}
	b.entries = merged
	return ed, nil
}

// ReplaceWindow replaces the entries starting in [from,to) with proposed after
// validating the request, the survivors and the live-break guard. On any error
// the board is unchanged.
func (b *Board) ReplaceWindow(from, to time.Time, proposed []Entry) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, err := Validate(proposed, from, to); err != nil {
		return err
	}
	now := b.now()
	if err := CheckReplacementAgainstSurvivors(b.entries, now, from, proposed); err != nil {
		return err
	}
	merged := MergeWindow(b.entries, from, to, proposed)
	if _, err := Normalize(merged); err != nil {
		return err
	}
	b.entries = merged
	return nil
}
