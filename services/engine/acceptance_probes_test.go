package main

// Acceptance probes for the ad-slot decision lock contract (task A1..A6).
//
// These tests are the reproducible acceptance harness the task asks for: they
// run the REAL engine tick against a locally generated source server (the same
// deterministic fMP4 fixtures the rest of the suite uses) and a locally built
// ad server whose timing/failure/late-answer behaviour is scripted. They check
// the observable stream (the picture embedded in every retimed segment), the
// locked decision state and the event stream, and they print repeatable timing
// percentiles for the step budget.
//
// Run exactly the graded probes:
//
//	go test ./services/engine -run 'TestAdBreakDecisionLocked|TestAdBreakGiveUpLocked|TestResumeAfterBreak|TestTickBudgetUnderAdTimeout|TestAdRecoveryAfterOutage|TestRestartNoReannounce' -count=1 -v

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"ftvx/pkg/config"
	"ftvx/pkg/fmp4"
	"ftvx/pkg/models"
	"ftvx/pkg/schedule"
)

// --- a scriptable local ad server -------------------------------------------------

type accAds struct {
	mu     sync.Mutex
	mode   string // "ok" | "fail" | "gate"
	gate   chan struct{}
	calls  int
	pod    models.AdPodResponse
	bodies [][]byte
}

func newAccAds(t *testing.T, pod models.AdPodResponse) (*httptest.Server, *accAds) {
	t.Helper()
	c := &accAds{mode: "ok", gate: make(chan struct{}), pod: pod}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.calls++
		c.bodies = append(c.bodies, append([]byte(nil), body...))
		mode, gate, pod := c.mode, c.gate, c.pod
		c.mu.Unlock()
		switch mode {
		case "fail":
			http.Error(w, "ad server down", http.StatusInternalServerError)
			return
		case "gate":
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(pod)
	}))
	t.Cleanup(srv.Close)
	return srv, c
}

func (c *accAds) setMode(m string) { c.mu.Lock(); c.mode = m; c.mu.Unlock() }

func (c *accAds) releaseGate() {
	c.mu.Lock()
	ch := c.gate
	c.mu.Unlock()
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func (c *accAds) count() int { c.mu.Lock(); defer c.mu.Unlock(); return c.calls }

// accPodFor builds a pod of n one-second creatives served by the rig's ad source.
func accPodFor(srcURL string, secs int, id string) models.AdPodResponse {
	return models.AdPodResponse{Items: []models.AdItem{{
		URI: srcURL + "/vod/ad/index.m3u8", DurationS: secs, CreativeID: id, Type: "partner",
	}}}
}

// picturesByPDT maps every collected segment's ProgramDateTime Unix second to the
// picture payload embedded in its retimed fMP4 (what a player decodes).
func picturesByPDT(w *watch) map[int64]string {
	out := map[int64]string{}
	for _, seq := range w.order {
		s := w.got[seq]
		pic, _ := fmp4.MediaData(s.data)
		out[s.seg.ProgramDateTime.UTC().Unix()] = string(pic)
	}
	return out
}

func picAt(pics map[int64]string, ts time.Time) string {
	return pics[ts.UTC().Unix()]
}

// accReplaceAds points a running rig's engine at a scripted ad server by
// rebuilding the registry around a broker with the new URL.
func accReplaceAds(r *rig, adsURL string) *breakRegistry {
	cfg := r.e.cfg
	cfg.AdsURL = adsURL
	broker := newAdBroker(cfg, r.e.lg)
	reg := newBreakRegistry(broker, func(start time.Time) {
		r.e.publish("ads.fallback", map[string]any{"break_start": start})
	}, decisionStorePath(cfg.OriginRoot, cfg.ChannelID))
	r.e.pods = reg
	return reg
}

func accFallbackCount(r *rig, breakStart time.Time) int {
	_, evs := published(r)
	n := 0
	for _, ev := range evs {
		if ev.Type != "ads.fallback" {
			continue
		}
		switch v := ev.Data["break_start"].(type) {
		case time.Time:
			if v.Equal(breakStart) {
				n++
			}
		case string:
			if t, err := time.Parse(time.RFC3339Nano, v); err == nil && t.Equal(breakStart) {
				n++
			}
		}
	}
	return n
}

// --- A1: timely pod -> the whole break is one material decision ------------------

func TestAdBreakDecisionLocked(t *testing.T) {
	r := newTightRig(t) // real source server + healthy default ad server (3 s pod)
	w := newWatch(t, r)
	r.sched.set(r.content("a", 0, 8), r.adBreak(8, 3), r.content("a", 11, 8))

	for n := 0; n <= 12; n++ {
		w.tickAndPoll(r.at(n))
	}
	pics := picturesByPDT(w)

	// the break seconds 8..10 are all the same locked ad pod, no slate mixed in
	for n, want := range map[int]string{8: "ad_0", 9: "ad_1", 10: "ad_2"} {
		if got := picAt(pics, r.at(n)); got != want {
			t.Fatalf("break second %d shows %q, want %q; full picture map: %v", n, got, want, pics)
		}
	}
	for n := 8; n <= 10; n++ {
		if got := picAt(pics, r.at(n)); got == "" || strings.HasPrefix(got, "slate_") {
			t.Fatalf("break second %d must not be slate, got %q", n, got)
		}
	}
	// the movie before and after keeps its own source seconds
	if got := picAt(pics, r.at(7)); got != "a_7" {
		t.Fatalf("second 7 (movie) = %q, want a_7", got)
	}
	if got := picAt(pics, r.at(11)); got != "a_0" {
		t.Fatalf("first post-break second 11 = %q, want a_0", got)
	}
	reg := r.e.pods.(*breakRegistry)
	state, items := reg.decisionFor(r.at(8))
	if state != decisionReady || len(items) != 1 || items[0].DurationS != 3 {
		t.Fatalf("the break must carry one locked ready pod: state=%d items=%+v", state, items)
	}
	w.stream() // decode times follow each other across the whole collected stream
}

// --- A2: timeout/abandon locks the whole break to slate; a late pod never switches it

func TestAdBreakGiveUpLocked(t *testing.T) {
	srcSrv, _ := sourceServerCtl(t)
	adsSrv, adsCtl := newAccAds(t, accPodFor(srcSrv.URL, 4, "late-ad"))
	adsCtl.setMode("gate") // the first (and only) answer is held until after the abandon

	r := newRigWith(t, func(c *config.Config) { tight(c); c.AdsURL = adsSrv.URL })
	w := newWatch(t, r)
	B := r.at(4) // break [4,8), tight lead 1 -> deadline at the tick of second 3
	r.sched.set(r.content("a", 0, 4), r.adBreak(4, 4), r.content("a", 8, 8))
	reg := r.e.pods.(*breakRegistry)

	// drive through the deadline: the gated request is still in flight, so the
	// registry explicitly abandons the break and locks it to slate.
	for n := 0; n <= 3; n++ {
		w.tickAndPoll(r.at(n))
	}
	if state, _ := reg.decisionFor(B); state != decisionAbandoned {
		t.Fatalf("at the deadline the break must be abandoned, state=%d", state)
	}
	if n := accFallbackCount(r, B); n != 1 {
		t.Fatalf("exactly one ads.fallback for the break, got %d", n)
	}

	// the ad server's material arrives late (the gate opens): it must be discarded
	adsCtl.releaseGate()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if adsCtl.count() > 0 {
			// give the in-flight fetch a moment to process the late answer
			time.Sleep(150 * time.Millisecond)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// the rest of the break and the return to the movie are played out
	for n := 4; n <= 10; n++ {
		w.tickAndPoll(r.at(n))
	}
	pics := picturesByPDT(w)
	for n := 4; n <= 7; n++ {
		got := picAt(pics, r.at(n))
		if !strings.HasPrefix(got, "slate_") {
			t.Fatalf("abandoned break second %d must be slate, got %q", n, got)
		}
	}
	if got := picAt(pics, r.at(8)); got != "a_0" {
		t.Fatalf("the movie must return at second 8: got %q want a_0", got)
	}
	if state, _ := reg.decisionFor(B); state != decisionAbandoned {
		t.Fatalf("the abandoned decision must stay locked, state=%d", state)
	}
	if n := accFallbackCount(r, B); n != 1 {
		t.Fatalf("the fallback must be announced once, got %d", n)
	}
	if adsCtl.count() == 0 {
		t.Fatal("the local ad server was never asked: the reproduction proves nothing")
	}
	w.stream()
}

// --- A3: after the break the movie resumes at the interrupted second, continuous

func TestResumeAfterBreak(t *testing.T) {
	r := newTightRig(t)
	w := newWatch(t, r)
	movie := models.TimelineEntry{Type: "content", URI: r.srv.URL + "/vod/a/index.m3u8", Start: r.at(0), DurationS: 30}
	// exactly the edit the command path performs when an ad break is cut in:
	// the movie is split and its second part carries OffsetS=10.
	ed, err := schedule.InsertShift([]models.TimelineEntry{movie}, r.at(10),
		models.TimelineEntry{Type: "ad_break", DurationS: 3, Category: "midroll"})
	if err != nil {
		t.Fatal(err)
	}
	r.sched.set(ed.Entries...)

	for n := 0; n <= 16; n++ {
		w.tickAndPoll(r.at(n))
	}
	pics := picturesByPDT(w)
	want := map[int]string{
		0: "a_0", 1: "a_1", 2: "a_2", 3: "a_3", 4: "a_4", 5: "a_5", 6: "a_6", 7: "a_7", 8: "a_8", 9: "a_9",
		10: "ad_0", 11: "ad_1", 12: "ad_2",
		13: "a_10", 14: "a_11", 15: "a_12", 16: "a_13", // resume at the interrupted second 10
	}
	for n, wantPic := range want {
		if got := picAt(pics, r.at(n)); got != wantPic {
			t.Fatalf("second %d: picture %q, want %q (no repeat/hole)", n, got, wantPic)
		}
	}
	// the decode timeline is continuous across every collected segment
	w.stream()
}

// --- A4: step latency percentiles under a continuously timing-out ad server ----

func TestTickBudgetUnderAdTimeout(t *testing.T) {
	r := newTightRig(t)
	// the ad server answers only after 5 s while the engine's ad client gives up
	// after 2 s: every break is in sustained-timeout/retry state.
	r.ads.set(5*time.Second, false)
	// A valid non-overlapping timeline: the movie is split around the five breaks
	// (the shape the schedule editor produces), so every break is really planned.
	movieSeg := func(from, dur, offset int) models.TimelineEntry {
		return models.TimelineEntry{Type: "content", URI: r.srv.URL + "/vod/a/index.m3u8",
			Start: r.at(from), DurationS: dur, OffsetS: offset}
	}
	var entries []models.TimelineEntry
	entries = append(entries, movieSeg(0, 5, 0)) // movie [0,5)
	for _, b := range []int{5, 10, 15, 20, 25} {
		entries = append(entries, r.adBreak(b, 2)) // break [b,b+2)
		switch b {
		case 5:
			entries = append(entries, movieSeg(7, 3, 5)) // movie [7,10) resumes at source 5
		case 10:
			entries = append(entries, movieSeg(12, 3, 8))
		case 15:
			entries = append(entries, movieSeg(17, 3, 11))
		case 20:
			entries = append(entries, movieSeg(22, 3, 14))
		case 25:
			entries = append(entries, movieSeg(27, 5, 17)) // movie [27,32)
		}
	}
	r.sched.set(entries...)

	const ticks = 300 // 30 s of fake time at 100 ms steps, 10 steps per second
	durations := make([]time.Duration, 0, ticks)
	waits := 0
	for k := 0; k < ticks; k++ {
		now := r.base.Add(time.Duration(k) * 100 * time.Millisecond)
		started := time.Now()
		r.e.tick(context.Background(), now)
		d := time.Since(started)
		durations = append(durations, d)
		if d > 100*time.Millisecond {
			waits++ // the one bounded deadline wait per break
		}
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	pct := func(p float64) time.Duration {
		idx := int(math.Ceil(p*float64(len(durations)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(durations) {
			idx = len(durations) - 1
		}
		return durations[idx]
	}
	p50, p95, p99, max := pct(0.50), pct(0.95), pct(0.99), durations[len(durations)-1]
	t.Logf("tick budget under sustained ad timeout: n=%d longTicks(>100ms)=%d min=%dns P50=%dns P95=%v P99=%v max=%v",
		ticks, waits, durations[0].Nanoseconds(), p50.Nanoseconds(), p95, p99, max)
	top := durations[len(durations)-8:]
	t.Logf("slowest ticks: %v", top)

	if p95 > 250*time.Millisecond {
		t.Errorf("P95 step latency %v exceeds 250 ms budget", p95)
	}
	if p99 > 600*time.Millisecond {
		t.Errorf("P99 step latency %v exceeds 600 ms budget", p99)
	}
	if max > time.Second {
		t.Errorf("a single step took %v: the tick may not block on the ad server for more than 1 s", max)
	}
}

// --- A5: after the ad server recovers, the NEXT break is ready within 3 s ------

func TestAdRecoveryAfterOutage(t *testing.T) {
	srcSrv, _ := sourceServerCtl(t)
	adsSrv, adsCtl := newAccAds(t, accPodFor(srcSrv.URL, 3, "recovered-ad"))
	adsCtl.setMode("fail") // sustained 500/outage at the start

	r := newRigWith(t, func(c *config.Config) { tight(c); c.AdsURL = adsSrv.URL })
	w := newWatch(t, r)
	reg := r.e.pods.(*breakRegistry)

	// whole-second anchors on the real clock: B1 is live during the outage and
	// is abandoned; B2 is the next break after recovery.
	base := time.Now().UTC().Truncate(time.Second).Add(3 * time.Second)
	B1 := base
	B2 := base.Add(9 * time.Second)
	r.sched.set(
		models.TimelineEntry{Type: "content", URI: r.srv.URL + "/vod/a/index.m3u8", Start: base.Add(-20 * time.Second), DurationS: 20},
		models.TimelineEntry{Type: "ad_break", Start: B1, DurationS: 3, Category: "midroll"},
		models.TimelineEntry{Type: "content", URI: r.srv.URL + "/vod/a/index.m3u8", Start: base.Add(3 * time.Second), DurationS: 6, OffsetS: 20},
		models.TimelineEntry{Type: "ad_break", Start: B2, DurationS: 3, Category: "midroll"},
		models.TimelineEntry{Type: "content", URI: r.srv.URL + "/vod/a/index.m3u8", Start: base.Add(12 * time.Second), DurationS: 20, OffsetS: 26},
	)

	ctx := context.Background()
	start := time.Now()
	recoverAt := time.Time{}
	readyAt := time.Time{}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for time.Now().Before(start.Add(17 * time.Second)) {
		now := time.Now().UTC()
		r.e.tick(ctx, now)
		w.poll(now)
		if recoverAt.IsZero() && time.Since(start) >= 4*time.Second {
			adsCtl.setMode("ok") // the ad server is back
			recoverAt = time.Now()
		}
		if readyAt.IsZero() {
			if st, _ := reg.decisionFor(B2); st == decisionReady {
				readyAt = time.Now()
			}
		}
		<-ticker.C
	}

	if recoverAt.IsZero() {
		t.Fatal("the recovery phase never ran")
	}
	if readyAt.IsZero() {
		t.Fatal("the next break never became ready after the ad server recovered")
	}
	lat := readyAt.Sub(recoverAt)
	t.Logf("ad server recovered at %s; next break %s became ready after %v", recoverAt.Format("15:04:05.000"), B2.Format("15:04:05"), lat)
	if lat > 3*time.Second {
		t.Fatalf("the next break took %v to become ready after recovery, limit 3 s", lat)
	}
	// the abandoned first break stays slate; the recovered next break carries ads
	if st, _ := reg.decisionFor(B1); st != decisionAbandoned {
		t.Fatalf("B1 must remain abandoned after recovery, state=%d", st)
	}
	pics := picturesByPDT(w)
	for n := 0; n < 3; n++ {
		got := picAt(pics, B1.Add(time.Duration(n)*time.Second))
		if !strings.HasPrefix(got, "slate_") {
			t.Fatalf("B1 second %d must stay slate, got %q", n, got)
		}
	}
	for n, want := range map[int]string{0: "ad_0", 1: "ad_1", 2: "ad_2"} {
		if got := picAt(pics, B2.Add(time.Duration(n)*time.Second)); got != want {
			t.Fatalf("recovered B2 second %d = %q, want %q (pics=%v)", n, got, want, pics)
		}
	}
}

// --- A6: a restart in the middle of a break does not re-announce break.started -

func TestRestartNoReannounce(t *testing.T) {
	r := newTightRig(t)
	w := newWatch(t, r)
	B := r.at(4) // 3 s break [4,7), the healthy ad pod is exactly 3 s
	r.sched.set(r.content("a", 0, 4), r.adBreak(4, 3), r.content("a", 7, 8))

	for n := 0; n <= 5; n++ {
		w.tickAndPoll(r.at(n))
	}
	_, oldEvents := published(r)
	oldStarts := 0
	for _, ev := range oldEvents {
		if ev.Type == "break.started" {
			oldStarts++
			if s, ok := ev.Data["break_start"].(string); ok {
				tt, _ := time.Parse(time.RFC3339Nano, s)
				if !tt.Equal(B) {
					t.Fatalf("unexpected break.started for %v (want %v)", tt, B)
				}
			}
		}
	}
	if oldStarts != 1 {
		t.Fatalf("before restart exactly one break.started is expected, got %d: %v", oldStarts, oldEvents)
	}

	// a new process on the same output directory restores the playlist and the
	// persisted break decision; the test harness swaps the engine like the
	// existing restart tests do.
	again := newEngine(r.e.cfg, r.e.lg, r.sched, newResolver(r.e.cfg))
	if err := again.prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st, _ := again.pods.(*breakRegistry).decisionFor(B); st != decisionReady {
		t.Fatalf("the persisted break decision must survive restart, state=%d", st)
	}
	r.e = again
	w.r = r

	for n := 6; n <= 9; n++ {
		w.tickAndPoll(r.at(n))
	}
	_, newEvents := published(r)
	newStarts := 0
	for _, ev := range newEvents {
		if ev.Type == "break.started" {
			newStarts++
		}
	}
	if newStarts != 0 {
		t.Fatalf("the restarted engine re-announced break.started %d times: %v", newStarts, newEvents)
	}
	ended := false
	for _, ev := range newEvents {
		if ev.Type == "break.ended" {
			ended = true
		}
	}
	if !ended {
		t.Fatalf("the break that was in progress must still be closed after restart: %v", newEvents)
	}
	w.stream()
}
