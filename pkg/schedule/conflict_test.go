package schedule

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A7: a schedule change that inserts a new slot into the interior of an ad break
// that is already on the air is rejected, and the original break stays whole.
func TestInsertIntoLiveBreakRejected(t *testing.T) {
	breakStart := at(100)
	// A valid schedule with the live break embedded in the movie: the movie was
	// split around the break (the shape InsertShift produces).
	existing := []Entry{
		content("m", 0, 100, 0), // movie prefix [0,100)
		{Type: "ad_break", Start: breakStart, DurationS: 30, Category: "midroll"}, // [100,130)
		content("m", 130, 270, 100), // movie resumes at source second 100, [130,400)
		content("n", 400, 60, 0),    // [400,460)
	}

	// the caller must be able to keep using its slice: the guard is read-only
	original := append([]Entry(nil), existing...)

	inside := breakStart.Add(5 * time.Second)
	err := RejectInsertIntoLiveBreak(existing, inside)
	var conflict *LiveBreakConflict
	if !errors.As(err, &conflict) {
		t.Fatalf("insert into a live break must be rejected with *LiveBreakConflict, got %v", err)
	}
	if !conflict.BreakStart.Equal(breakStart) || !conflict.BreakEnd.Equal(breakStart.Add(30*time.Second)) {
		t.Fatalf("conflict reports the wrong break window: %+v", conflict)
	}
	if fmt.Sprint(existing) != fmt.Sprint(original) {
		t.Fatalf("the guard mutated the schedule: %+v vs %+v", existing, original)
	}

	// Every kind of new slot is refused while the break is live inside it.
	for _, ins := range []Entry{
		{Type: "ad_break", DurationS: 3},
		{Type: "slate", DurationS: 3},
		content("promo", 0, 3, 0),
	} {
		if err := RejectInsertIntoLiveBreak(existing, breakStart.Add(10*time.Second)); err == nil {
			t.Fatalf("inserting %s into the live break was accepted", ins.Type)
		}
	}

	// The concurrency-safe board applies the same rule and changes nothing.
	b, err := NewBoard(existing)
	if err != nil {
		t.Fatal(err)
	}
	before := b.Snapshot()
	if _, err := b.Insert(inside, Entry{Type: "content", AssetID: "intruder", DurationS: 4}); err == nil {
		t.Fatal("Board.Insert into a live break must fail")
	}
	got := b.Snapshot()
	if fmt.Sprint(got) != fmt.Sprint(before) {
		t.Fatalf("a rejected Board.Insert changed the board:\nbefore %+v\nafter  %+v", before, got)
	}
	var breaks int
	for _, e := range got {
		if e.Type == "ad_break" {
			breaks++
			if !e.Start.Equal(breakStart) || e.DurationS != 30 {
				t.Fatalf("the original live break is no longer whole: %+v", e)
			}
		}
	}
	if breaks != 1 {
		t.Fatalf("want exactly the original break, got %d", breaks)
	}

	// The same insertion is allowed right after the break ends (the movie
	// suffix starts there and is cut/shifted by the normal edit).
	gapAt := breakStart.Add(30 * time.Second) // exactly where the break ends
	if err := RejectInsertIntoLiveBreak(existing, gapAt); err != nil {
		t.Fatalf("an insertion at the break's end second is not inside it: %v", err)
	}
	ed, err := b.Insert(gapAt, Entry{Type: "ad_break", DurationS: 5})
	if err != nil {
		t.Fatalf("insert after the break must succeed: %v", err)
	}
	if _, err := Normalize(b.Snapshot()); err != nil {
		t.Fatalf("schedule after a legal insert overlaps: %v\n%+v", err, ed.Entries)
	}

	// A window replacement whose proposed entries reach into the live break's
	// remaining seconds is rejected by the transaction guard as well.
	now := breakStart.Add(8 * time.Second)
	proposed := []Entry{{Type: "slate", Start: breakStart.Add(5 * time.Second), DurationS: 10}}
	if err := CheckReplacementAgainstSurvivors(existing, now, breakStart.Add(-time.Second), proposed); err == nil {
		t.Fatal("a replacement overlapping the live break was accepted")
	}
}

// A8: many concurrent schedule changes against one board can never produce two
// owners for the same second, and a concurrent burst aimed at a live break is
// rejected in full while the original break stays intact.
func TestConcurrentNoOverlap(t *testing.T) {
	base := []Entry{content("movie", 0, 1200, 0)}
	b, err := NewBoard(base)
	if err != nil {
		t.Fatal(err)
	}

	// Phase 1: 32 goroutines race to insert short breaks at seconds across the
	// movie. Serialization + normalization is the whole guarantee.
	const goroutines, perG = 32, 25
	var accepted, rejected int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			// deterministic per-goroutine sequence, no shared rand
			x := int64(g*7919 + 13)
			for k := 0; k < perG; k++ {
				x = (x*1103515245 + 12345) % (1 << 31)
				sec := 10 + int(x%520)
				at := at(sec)
				ins := Entry{Type: "ad_break", DurationS: 2, Category: "midroll"}
				if _, err := b.Insert(at, ins); err != nil {
					if errors.As(err, new(*LiveBreakConflict)) || errors.As(err, new(ErrNothing)) ||
						strings.Contains(err.Error(), "overlaps") {
						atomic.AddInt64(&rejected, 1)
						continue
					}
					t.Errorf("unexpected concurrent insert error at %d: %v", sec, err)
					return
				}
				atomic.AddInt64(&accepted, 1)
			}
		}()
	}
	wg.Wait()

	snap := b.Snapshot()
	if _, err := Normalize(snap); err != nil {
		t.Fatalf("concurrent changes produced an overlapping schedule: %v\n%+v", err, snap)
	}
	// every second in the covered range belongs to at most one entry
	occupancy := map[int64]int{}
	for _, e := range snap {
		for s := e.Start.Unix(); s < endOf(e).Unix(); s++ {
			occupancy[s]++
			if occupancy[s] > 1 {
				t.Fatalf("second %d belongs to %d entries", s, occupancy[s])
			}
		}
	}
	if accepted == 0 {
		t.Fatal("the concurrency test never accepted an insert: it proves nothing")
	}
	t.Logf("concurrent inserts: %d accepted, %d rejected, %d entries in final schedule", accepted, rejected, len(snap))

	// Phase 2: a concurrent burst all trying to cut the same live break.
	breakStart := at(1000)
	live := Entry{Type: "ad_break", Start: breakStart, DurationS: 20}
	base2 := []Entry{
		content("m", 0, 1000, 0),      // movie prefix [0,1000)
		live,                          // the live break [1000,1020)
		content("m", 1020, 980, 1000), // movie resumes at source second 1000, [1020,2000)
	}
	b2, err := NewBoard(base2)
	if err != nil {
		t.Fatal(err)
	}
	var burstOK, burstRej int64
	var wg2 sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg2.Add(1)
		go func(g int) {
			defer wg2.Done()
			target := breakStart.Add(time.Duration(2+g%15) * time.Second) // inside the break
			_, err := b2.Insert(target, Entry{Type: "content", AssetID: "intruder", DurationS: 2})
			if err == nil {
				atomic.AddInt64(&burstOK, 1)
				return
			}
			var lbc *LiveBreakConflict
			if !errors.As(err, &lbc) {
				t.Errorf("burst insert into live break: want LiveBreakConflict, got %v", err)
				return
			}
			atomic.AddInt64(&burstRej, 1)
		}(g)
	}
	wg2.Wait()
	if burstOK != 0 || burstRej != 16 {
		t.Fatalf("live-break burst: %d accepted, %d rejected, want 0/16", burstOK, burstRej)
	}
	final := b2.Snapshot()
	if _, err := Normalize(final); err != nil {
		t.Fatalf("after the burst the schedule is invalid: %v", err)
	}
	var found *Entry
	for i := range final {
		if final[i].Type == "ad_break" {
			found = &final[i]
		}
	}
	if found == nil || !found.Start.Equal(breakStart) || found.DurationS != 20 {
		t.Fatalf("the live break must remain the single intact break: %+v", final)
	}
}
