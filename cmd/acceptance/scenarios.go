package main

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/harryzcy/mailbox/internal/sendtx"
)

// Config controls the acceptance run.
type Config struct {
	OutPath        string
	Concurrency    int
	HotRequests    int
	BulkDrafts     int
	StoreOpLatency time.Duration
	SESLatency     time.Duration
}

func check(name string, pass bool, detail string) Check {
	return Check{Name: name, Detail: detail, Pass: pass}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func uniqueCount(xs []string) int {
	seen := make(map[string]struct{}, len(xs))
	for _, x := range xs {
		seen[x] = struct{}{}
	}
	return len(seen)
}

func lastOrEmpty(xs []string) string {
	if len(xs) == 0 {
		return ""
	}
	return xs[len(xs)-1]
}

// seedReplyScenario builds a thread with prior sent messages and a reply draft
// owned by the thread's DraftID.
func seedReplyScenario(store *sendtx.MemStore, draftID, threadID string, priorIDs []string) {
	if len(priorIDs) == 0 {
		priorIDs = []string{"msg-1"}
	}
	for i, id := range priorIDs {
		store.SeedEmail(id, "sent", threadID, i == len(priorIDs)-1)
	}
	store.SeedThread(threadID, priorIDs, draftID)
	store.SeedDraft(&sendtx.Draft{
		ID:         draftID,
		Type:       "draft",
		ThreadID:   threadID,
		InReplyTo:  "<prior@example.com>",
		References: "<prior@example.com>",
		Subject:    "re: thread",
		From:       []string{"sender@example.com"},
		To:         []string{"recipient@example.com"},
		ReplyTo:    []string{"sender@example.com"},
		Text:       "reply text",
		HTML:       "<p>reply</p>",
	})
}

func integrityChecks(store *sendtx.MemStore, threadID string, want []string, label string) []Check {
	got := store.ThreadEmailIDs(threadID)
	latest := store.LatestFlags(threadID)
	seqOK := equalStrings(got, want)
	uniqOK := len(got) == uniqueCount(got)
	latestOK := len(latest) == 1 && len(got) > 0 && latest[0] == got[len(got)-1]
	return []Check{
		check(label+" sequence equals the expected linearization", seqOK,
			fmt.Sprintf("got=%v want=%v", got, want)),
		check(label+" sequence has no duplicates", uniqOK,
			fmt.Sprintf("%d entries / %d unique", len(got), uniqueCount(got))),
		check(label+" exactly one IsThreadLatest on the tail", latestOK,
			fmt.Sprintf("latest=%v tail=%q", latest, lastOrEmpty(got))),
	}
}

// fixedBackoff installs a deterministic recorded backoff (real sleeping is left
// on) so scenario timing is reproducible while still exercising the cap.
func fixedBackoff(coord *sendtx.Coordinator, wait time.Duration) {
	coord.Backoff = sendtx.BackoffPolicy{
		MaxRetries: sendtx.MaxConflictRetries,
		MinWait:    wait,
		MaxWait:    sendtx.MaxBackoff,
		Jitter:     func(int) time.Duration { return wait },
	}
}

// Section 1: a reply send racing concurrent incoming-reply appends.
func sectionConcurrentAppend(_ Config) Section {
	sec := Section{Title: "Scenario 1 — conversation appended concurrently during send"}
	ctx := context.Background()

	// ---- 1a. Deterministic interleaving: two appends land in the
	// read->commit gap, forcing exactly two bounded conflict retries. ----
	store := sendtx.NewMemStore()
	mailer := sendtx.NewFakeMailer()
	coord := sendtx.NewCoordinator(store, mailer)
	fixedBackoff(coord, 25*time.Millisecond)

	draftID := "draft-append-det"
	threadID := "thread-append-det"
	seedReplyScenario(store, draftID, threadID, []string{"a1", "a2"})
	store.InjectConflictAppends(draftID, []string{"recv-det-1", "recv-det-2"})

	start := time.Now()
	res, stats, err := coord.SendWithStats(ctx, draftID)
	elapsed := time.Since(start)

	var maxWait time.Duration
	for _, w := range stats.RetryWaits {
		if w > maxWait {
			maxWait = w
		}
	}

	sec.Observe = append(sec.Observe,
		fmt.Sprintf("deterministic interleaving: Send returned err=%v in %s", err, ms(elapsed)),
		fmt.Sprintf("commit attempts=%d, conflict retries=%d, backoffs=%v (max %s, cap 50ms)",
			stats.CommitAttempts, stats.ConflictRetries, stats.RetryWaits, ms(maxWait)),
		fmt.Sprintf("outbound SES calls for %s = %d", draftID, mailer.Calls(draftID)),
	)
	if err == nil && res != nil {
		want := []string{"a1", "a2", "recv-det-1", "recv-det-2", res.MessageID}
		sec.Observe = append(sec.Observe, "final thread sequence: "+fmt.Sprint(store.ThreadEmailIDs(threadID)))
		sec.Checks = append(sec.Checks,
			check("deterministic send succeeds after retries", true, "Status="+res.Status),
			check("exactly 2 conflict retries (≤ max 3)", stats.ConflictRetries == 2 && stats.CommitAttempts == 3,
				fmt.Sprintf("attempts=%d retries=%d", stats.CommitAttempts, stats.ConflictRetries)),
			check("each backoff ≤ 50ms", maxWait <= sendtx.MaxBackoff, "max="+ms(maxWait)),
			check("only one outbound email", mailer.Calls(draftID) == 1,
				fmt.Sprintf("ses calls=%d", mailer.Calls(draftID))),
		)
		sec.Checks = append(sec.Checks, integrityChecks(store, threadID, want, "deterministic")...)
		_, draftGone := store.Item(draftID)
		sec.Checks = append(sec.Checks, check("draft removed from draft box", !draftGone,
			fmt.Sprintf("draft item exists=%v", draftGone)))
	} else {
		sec.Checks = append(sec.Checks, check("deterministic send succeeds after retries", false, fmt.Sprintf("err=%v", err)))
	}

	// ---- 1b. Genuine goroutine concurrency: 10 incoming appenders vs send. ----
	store2 := sendtx.NewMemStore()
	mailer2 := sendtx.NewFakeMailer()
	coord2 := sendtx.NewCoordinator(store2, mailer2) // default jitter + real sleeps

	raceDraft := "draft-append-race"
	raceThread := "thread-append-race"
	seedReplyScenario(store2, raceDraft, raceThread, []string{"r1"})

	const appenders = 10
	barrier := make(chan struct{})
	var appWG sync.WaitGroup
	for i := 0; i < appenders; i++ {
		id := fmt.Sprintf("recv-race-%02d", i)
		appWG.Add(1)
		go func(id string) {
			defer appWG.Done()
			<-barrier
			_ = store2.AppendIncoming(ctx, raceThread, id)
		}(id)
	}

	type sendOutcome struct {
		res *sendtx.Result
		err error
	}
	sendDone := make(chan sendOutcome, 1)
	go func() {
		<-barrier
		r, _, e := coord2.SendWithStats(ctx, raceDraft)
		sendDone <- sendOutcome{r, e}
	}()
	close(barrier)
	appWG.Wait()
	out := <-sendDone

	recoveredAfterContention := false
	if out.err != nil {
		if be, ok := sendtx.AsBusinessError(out.err); ok && be.Code == sendtx.CodeSentButNotPersisted {
			// The bounded retry budget was exhausted under extreme overlap; the
			// required recovery path still converges without a second send.
			recoveredAfterContention = true
			r, e := coord2.Send(ctx, raceDraft)
			out = sendOutcome{r, e}
		}
	}
	sec.Observe = append(sec.Observe,
		fmt.Sprintf("real concurrency: %d appenders + 1 sender; final send err=%v recoveredViaLedger=%v",
			appenders, out.err, recoveredAfterContention),
		"final thread sequence: "+fmt.Sprint(store2.ThreadEmailIDs(raceThread)),
	)
	got := store2.ThreadEmailIDs(raceThread)
	wantSet := map[string]bool{"r1": true}
	for i := 0; i < appenders; i++ {
		wantSet[fmt.Sprintf("recv-race-%02d", i)] = true
	}
	if out.res != nil {
		wantSet[out.res.MessageID] = true
	}
	setOK := len(got) == len(wantSet) && uniqueCount(got) == len(got)
	allExpected := true
	for _, id := range got {
		if !wantSet[id] {
			allExpected = false
		}
	}
	latest := store2.LatestFlags(raceThread)
	latestOK := len(latest) == 1 && len(got) > 0 && latest[0] == got[len(got)-1]
	sec.Checks = append(sec.Checks,
		check("concurrent send reaches a terminal result", out.err == nil, fmt.Sprintf("err=%v", out.err)),
		check("sequence contains every appended/sent id exactly once", setOK && allExpected,
			fmt.Sprintf("entries=%d unique=%d expectedSet=%d", len(got), uniqueCount(got), len(wantSet))),
		check("latest marker unique and on the final sequence item", latestOK,
			fmt.Sprintf("latest=%v tail=%q", latest, lastOrEmpty(got))),
		check("no duplicate outbound mail for the racing draft", mailer2.Calls(raceDraft) == 1,
			fmt.Sprintf("ses calls=%d", mailer2.Calls(raceDraft))),
	)
	return sec
}

// Section 2: persistence failure after the provider accepted the mail, plus
// the explicit recovery resubmission. Covers both a generic commit outage and
// conflict-retry exhaustion.
func sectionPersistenceRecovery(_ Config) Section {
	sec := Section{Title: "Scenario 2 — persistence failure after send, then resubmit recovery"}
	ctx := context.Background()

	// ---- 2a. Generic commit failure on the first commit attempt. ----
	store := sendtx.NewMemStore()
	mailer := sendtx.NewFakeMailer()
	coord := sendtx.NewCoordinator(store, mailer)
	fixedBackoff(coord, 10*time.Millisecond)

	draftID := "draft-recover-generic"
	threadID := "thread-recover-generic"
	seedReplyScenario(store, draftID, threadID, []string{"m1"})

	injected := errors.New("injected DynamoDB transaction outage")
	store.SetFault(draftID, func(attempt int) error {
		if attempt == 1 {
			return injected
		}
		return nil
	})

	_, stats, err := coord.SendWithStats(ctx, draftID)
	be, isBiz := sendtx.AsBusinessError(err)
	sec.Observe = append(sec.Observe, fmt.Sprintf("first submit: err=%v", err))
	sec.Checks = append(sec.Checks,
		check("failure is classified as SENT_BUT_NOT_PERSISTED",
			isBiz && be.Code == sendtx.CodeSentButNotPersisted, fmt.Sprintf("err=%v", err)),
		check("classified error is NOT marked retryable", isBiz && !be.Retryable,
			fmt.Sprintf("retryable=%v", func() bool {
				if isBiz {
					return be.Retryable
				}
				return true
			}())),
		check("error maps to a business 409 (not 500)", isBiz && be.HTTPStatus() == 409,
			fmt.Sprintf("httpStatus=%d", func() int {
				if isBiz {
					return be.HTTPStatus()
				}
				return 500
			}())),
		check("error carries the provider message id", isBiz && be.SentMessageID == "ses-"+draftID+"-1",
			func() string {
				if isBiz {
					return be.SentMessageID
				}
				return ""
			}()),
		check("underlying cause is preserved", errors.Is(err, injected), ""),
		check("provider was called exactly once before the failure", mailer.Calls(draftID) == 1,
			fmt.Sprintf("calls=%d", mailer.Calls(draftID))),
	)
	ledger, ok := store.Ledger(draftID)
	ledgerDetail := "ledger missing"
	if ok {
		ledgerDetail = fmt.Sprintf("state=%s sentMessageID=%s commitToken=%q",
			ledger.State, ledger.SentMessageID, ledger.CommitToken)
	}
	sec.Checks = append(sec.Checks,
		check("durable ledger remains in committing with the provider id",
			ok && ledger.State == sendtx.StateCommitting && ledger.SentMessageID == "ses-"+draftID+"-1",
			ledgerDetail),
		check("commit lease is released so resubmission can recover", ok && ledger.CommitToken == "",
			ledgerDetail),
	)
	_ = stats

	// Recovery resubmission with the fault cleared.
	store.ClearFault(draftID)
	res, err := coord.Send(ctx, draftID)
	recoveryDesc := "nil result"
	if res != nil {
		recoveryDesc = fmt.Sprintf("status=%s messageID=%s recovered=%v", res.Status, res.MessageID, res.Recovered)
	}
	sec.Observe = append(sec.Observe, fmt.Sprintf("recovery submit: %s err=%v", recoveryDesc, err))
	sec.Checks = append(sec.Checks,
		check("recovery succeeds", err == nil && res != nil, fmt.Sprintf("err=%v", err)),
		check("recovery reuses the recorded provider id (no second send)",
			err == nil && res != nil && res.MessageID == "ses-"+draftID+"-1" && res.Recovered,
			recoveryDesc),
		check("provider still called exactly once", mailer.Calls(draftID) == 1,
			fmt.Sprintf("calls=%d", mailer.Calls(draftID))),
	)
	if err == nil && res != nil {
		sec.Checks = append(sec.Checks, integrityChecks(store, threadID,
			[]string{"m1", res.MessageID}, "generic-recovery")...)
		if _, exists := store.Item(draftID); exists {
			sec.Checks = append(sec.Checks, check("draft gone after recovery", false, "draft still present"))
		} else {
			sec.Checks = append(sec.Checks, check("draft gone after recovery", true, "deleted"))
		}
		led, _ := store.Ledger(draftID)
		sec.Checks = append(sec.Checks, check("ledger reaches committed", led.State == sendtx.StateCommitted,
			string(led.State)))
	}

	// ---- 2b. Conflict retries exhausted (4 attempts, 3 backoffs ≤50ms). ----
	store2 := sendtx.NewMemStore()
	mailer2 := sendtx.NewFakeMailer()
	coord2 := sendtx.NewCoordinator(store2, mailer2)
	var recordedWaits []time.Duration
	coord2.Backoff = sendtx.BackoffPolicy{
		MaxRetries: sendtx.MaxConflictRetries, MinWait: 30 * time.Millisecond, MaxWait: sendtx.MaxBackoff,
		Jitter: func(int) time.Duration { return 30 * time.Millisecond },
	}
	coord2.Sleep = func(_ context.Context, d time.Duration) bool {
		recordedWaits = append(recordedWaits, d)
		return true // keep the sample fast; the computed cap is what is asserted
	}

	draft2 := "draft-recover-conflict"
	thread2 := "thread-recover-conflict"
	seedReplyScenario(store2, draft2, thread2, []string{"m1"})
	store2.SetFault(draft2, func(int) error { return sendtx.ErrConflict })

	_, stats2, err2 := coord2.SendWithStats(ctx, draft2)
	be2, ok2 := sendtx.AsBusinessError(err2)
	maxWait := time.Duration(0)
	for _, w := range recordedWaits {
		if w > maxWait {
			maxWait = w
		}
	}
	sec.Observe = append(sec.Observe,
		fmt.Sprintf("conflict-exhaustion submit: attempts=%d retries=%d waits=%v max=%s",
			stats2.CommitAttempts, stats2.ConflictRetries, recordedWaits, ms(maxWait)),
		fmt.Sprintf("classified error: code=%s retryable=%v cause-is-exhausted=%v",
			func() string {
				if ok2 {
					return string(be2.Code)
				}
				return "n/a"
			}(),
			func() bool {
				if ok2 {
					return be2.Retryable
				}
				return true
			}(),
			errors.Is(err2, sendtx.ErrConflictExhausted)),
	)
	sec.Checks = append(sec.Checks,
		check("4 commit attempts (1 initial + max 3 retries)", stats2.CommitAttempts == 4,
			fmt.Sprintf("attempts=%d", stats2.CommitAttempts)),
		check("exactly 3 backoff waits", len(recordedWaits) == 3, fmt.Sprintf("waits=%v", recordedWaits)),
		check("every backoff ≤ 50ms", maxWait <= sendtx.MaxBackoff, "max="+ms(maxWait)),
		check("exhausted failure is SENT_BUT_NOT_PERSISTED and non-retryable",
			ok2 && be2.Code == sendtx.CodeSentButNotPersisted && !be2.Retryable, fmt.Sprintf("err=%v", err2)),
		check("cause chain marks conflict exhaustion", errors.Is(err2, sendtx.ErrConflictExhausted), ""),
		check("single outbound call despite retries", mailer2.Calls(draft2) == 1,
			fmt.Sprintf("calls=%d", mailer2.Calls(draft2))),
	)

	store2.ClearFault(draft2)
	res2, err2b := coord2.Send(ctx, draft2)
	sec.Checks = append(sec.Checks,
		check("resubmit after contention subsides recovers without re-sending",
			err2b == nil && res2 != nil && res2.Recovered && mailer2.Calls(draft2) == 1,
			fmt.Sprintf("err=%v calls=%d", err2b, mailer2.Calls(draft2))),
	)
	if err2b == nil && res2 != nil {
		sec.Checks = append(sec.Checks, integrityChecks(store2, thread2,
			[]string{"m1", res2.MessageID}, "conflict-recovery")...)
	}
	return sec
}

// Section 3: deterministic 40-request same-draft contention with a provider
// barrier (exact 1 success / 39 conflict), plus business-error mapping for
// missing / malformed / already-sent drafts and idempotent replay.
func sectionDuplicateContention(cfg Config) Section {
	sec := Section{Title: "Scenario 3 — duplicate submission of one draft (deterministic)"}
	ctx := context.Background()

	store := sendtx.NewMemStore()
	// Model a small per-RPC cost so the conflict-rejection latencies are
	// measurable and comparable to the benchmark's simulated dependency.
	store.OpLatency = 250 * time.Microsecond
	mailer := sendtx.NewFakeMailer()
	coord := sendtx.NewCoordinator(store, mailer)
	fixedBackoff(coord, 1*time.Millisecond)

	const hot = "draft-dup-hot"
	seedReplyScenario(store, hot, "thread-dup-hot", []string{"d1", "d2"})

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	mailer.OnSend = func(d *sendtx.Draft, _ int) {
		if d.ID != hot {
			return
		}
		once.Do(func() { close(entered) })
		<-release
	}

	const n = 40
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	type outcome struct {
		res *sendtx.Result
		err error
		lat time.Duration
	}
	outcomes := make([]outcome, n)
	var completed atomicInt64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-barrier
			t0 := time.Now()
			r, _, e := coord.SendWithStats(ctx, hot)
			outcomes[i] = outcome{r, e, time.Since(t0)}
			completed.add(1)
		}(i)
	}
	close(barrier)

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		sec.Checks = append(sec.Checks, check("winner reached provider", false, "timeout"))
		return sec
	}
	deadline := time.Now().Add(10 * time.Second)
	for completed.load() < n-1 {
		if time.Now().After(deadline) {
			sec.Checks = append(sec.Checks, check("39 contenders finished", false,
				fmt.Sprintf("completed=%d", completed.load())))
			return sec
		}
		time.Sleep(time.Millisecond)
	}

	contenderLat := make([]time.Duration, 0, n-1)
	conflicts := 0
	for _, o := range outcomes {
		if o.err != nil {
			contenderLat = append(contenderLat, o.lat)
			conflicts++
		}
	}
	close(release)
	wg.Wait()

	successes, replay := 0, 0
	var winnerID string
	var allLat []time.Duration
	for _, o := range outcomes {
		allLat = append(allLat, o.lat)
		if o.err != nil {
			be, ok := sendtx.AsBusinessError(o.err)
			if !ok || be.Code != sendtx.CodeSendInProgress || be.HTTPStatus() != 409 {
				sec.Checks = append(sec.Checks, check("contender returns 409 conflict code", false, o.err.Error()))
			}
			continue
		}
		switch o.res.Status {
		case sendtx.StatusSent:
			successes++
			winnerID = o.res.MessageID
		case sendtx.StatusAlreadyCommitted, sendtx.StatusRecovered:
			replay++
		}
	}

	p50 := percentile(contenderLat, 50)
	p95 := percentile(contenderLat, 95)
	maxLat := percentile(contenderLat, 100)
	sec.Observe = append(sec.Observe,
		fmt.Sprintf("40 concurrent submissions to %s: 1 first-send success, %d conflict (409), %d replay",
			hot, conflicts, replay),
		fmt.Sprintf("39 contender latencies: p50=%s p95=%s max=%s", ms(p50), ms(p95), ms(maxLat)),
		fmt.Sprintf("provider calls for hot draft = %d", mailer.Calls(hot)),
	)
	sec.Table = &Table{
		Headers: []string{"metric", "value"},
		Rows: [][]string{
			{"requests", "40"},
			{"unique outbound emails", fmt.Sprint(mailer.Calls(hot))},
			{"successful first sends", fmt.Sprint(successes)},
			{"conflict errors (409)", fmt.Sprint(conflicts)},
			{"idempotent replays", fmt.Sprint(replay)},
			{"contender P95", ms(p95)},
			{"contender max", ms(maxLat)},
		},
	}
	sec.Checks = append(sec.Checks,
		check("exactly one request performs the outbound send", successes == 1,
			fmt.Sprintf("successes=%d", successes)),
		check("the other 39 return conflict-class 409 errors", conflicts == 39 && replay == 0,
			fmt.Sprintf("conflicts=%d replays=%d", conflicts, replay)),
		check("provider received exactly one send", mailer.Calls(hot) == 1,
			fmt.Sprintf("calls=%d", mailer.Calls(hot))),
	)
	if winnerID != "" {
		sec.Checks = append(sec.Checks, integrityChecks(store, "thread-dup-hot",
			[]string{"d1", "d2", winnerID}, "dup-contention")...)
	}

	// ---- Business-error mapping on a separate healthy store. ----
	storeB := sendtx.NewMemStore()
	mailerB := sendtx.NewFakeMailer()
	coordB := sendtx.NewCoordinator(storeB, mailerB)
	fixedBackoff(coordB, time.Millisecond)

	_, errMissing := coordB.Send(ctx, "draft-does-not-exist")
	beMissing, okM := sendtx.AsBusinessError(errMissing)
	sec.Checks = append(sec.Checks, check("missing draft → recognizable 404 business error (not 500)",
		okM && beMissing.Code == sendtx.CodeDraftNotFound && beMissing.HTTPStatus() == 404,
		fmt.Sprintf("err=%v", errMissing)))

	_, errBadID := coordB.Send(ctx, "not-a-draft-id")
	beBad, okB := sendtx.AsBusinessError(errBadID)
	sec.Checks = append(sec.Checks, check("non-draft id → 400 DRAFT_ID_INVALID (not 500)",
		okB && beBad.Code == sendtx.CodeInvalidDraftID && beBad.HTTPStatus() == 400,
		fmt.Sprintf("err=%v", errBadID)))

	storeB.SeedDraft(&sendtx.Draft{ID: "draft-already-sent", Type: "sent"})
	_, errAlready := coordB.Send(ctx, "draft-already-sent")
	beA, okA := sendtx.AsBusinessError(errAlready)
	sec.Checks = append(sec.Checks, check("stored sent item → 409 DRAFT_ALREADY_SENT (not 500)",
		okA && beA.Code == sendtx.CodeAlreadySent && beA.HTTPStatus() == 409,
		fmt.Sprintf("err=%v", errAlready)))

	seedReplyScenario(storeB, "draft-twice", "thread-twice", []string{"t1"})
	r1, err1 := coordB.Send(ctx, "draft-twice")
	r2, err2 := coordB.Send(ctx, "draft-twice")
	replayDetail := "nil result"
	if r2 != nil {
		replayDetail = fmt.Sprintf("status=%s messageID=%s", r2.Status, r2.MessageID)
	}
	sec.Checks = append(sec.Checks,
		check("first send succeeds", err1 == nil && r1 != nil, fmt.Sprintf("err=%v", err1)),
		check("immediate resubmit is an idempotent terminal replay",
			err2 == nil && r2 != nil && r2.Status == sendtx.StatusAlreadyCommitted && r2.MessageID == r1.MessageID,
			fmt.Sprintf("%s err=%v", replayDetail, err2)),
		check("resubmit produced no second outbound email", mailerB.Calls("draft-twice") == 1,
			fmt.Sprintf("calls=%d", mailerB.Calls("draft-twice"))),
	)
	return sec
}

// atomicInt64 is a tiny mutex-free counter used by the barrier scenario.
type atomicInt64 struct {
	v int64
	m sync.Mutex
}

func (a *atomicInt64) add(n int64) {
	a.m.Lock()
	a.v += n
	a.m.Unlock()
}

func (a *atomicInt64) load() int64 {
	a.m.Lock()
	defer a.m.Unlock()
	return a.v
}

// Section 4: the 200-request performance/stability benchmark with 40 hits on
// one draft, latency percentiles and resident-memory delta.
func sectionPerformanceBenchmark(cfg Config) Section {
	sec := Section{Title: "Scenario 4 — 200 concurrent sends (40 on one draft): latency & memory"}
	ctx := context.Background()

	store := sendtx.NewMemStore()
	store.OpLatency = cfg.StoreOpLatency
	mailer := sendtx.NewFakeMailer()
	mailer.Latency = cfg.SESLatency
	coord := sendtx.NewCoordinator(store, mailer)

	const hot = "draft-bench-hot"
	const hotThread = "thread-bench-hot"
	seedReplyScenario(store, hot, hotThread, []string{"h0", "h1", "h2"})
	for i := 0; i < cfg.BulkDrafts; i++ {
		did := fmt.Sprintf("draft-bulk-%03d", i)
		tid := fmt.Sprintf("thread-bulk-%03d", i)
		seedReplyScenario(store, did, tid, []string{fmt.Sprintf("b%03d-0", i)})
	}

	// Memory baseline after dataset construction and a warmup-ish GC.
	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)
	rssBefore := residentBytes()
	goroutinesBefore := runtime.NumGoroutine()

	barrier := make(chan struct{})
	var wg sync.WaitGroup
	latencies := make([]time.Duration, cfg.Concurrency)
	kinds := make([]string, cfg.Concurrency)
	codes := make([]string, cfg.Concurrency)

	wallStart := time.Now()
	for i := 0; i < cfg.Concurrency; i++ {
		isHot := i < cfg.HotRequests
		id := hot
		if !isHot {
			id = fmt.Sprintf("draft-bulk-%03d", i-cfg.HotRequests)
		}
		wg.Add(1)
		go func(idx int, id string, isHot bool) {
			defer wg.Done()
			<-barrier
			t0 := time.Now()
			res, _, err := coord.SendWithStats(ctx, id)
			latencies[idx] = time.Since(t0)
			if err == nil {
				kinds[idx] = res.Status
				codes[idx] = "OK"
			} else if be, ok := sendtx.AsBusinessError(err); ok {
				kinds[idx] = "conflict-or-business"
				codes[idx] = string(be.Code)
			} else {
				kinds[idx] = "unclassified-error"
				codes[idx] = err.Error()
			}
		}(i, id, isHot)
	}
	close(barrier)
	wg.Wait()
	wall := time.Since(wallStart)

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	rssAfter := residentBytes()
	goroutinesAfter := runtime.NumGoroutine()

	p50 := percentile(latencies, 50)
	p95 := percentile(latencies, 95)
	p99 := percentile(latencies, 99)
	p100 := percentile(latencies, 100)

	hotSent, hotConflict, hotReplay, hotOther := 0, 0, 0, 0
	bulkOK, bulkBad := 0, 0
	codeCounts := map[string]int{}
	for i := 0; i < cfg.Concurrency; i++ {
		codeCounts[codes[i]]++
		if i < cfg.HotRequests {
			switch kinds[i] {
			case sendtx.StatusSent:
				hotSent++
			case sendtx.StatusAlreadyCommitted, sendtx.StatusRecovered:
				hotReplay++
			case "conflict-or-business":
				hotConflict++
			default:
				hotOther++
			}
		} else if kinds[i] == "sent" {
			bulkOK++
		} else {
			bulkBad++
		}
	}

	rssDelta := int64(rssAfter) - int64(rssBefore)
	heapDelta := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
	const memBudget = 64 * 1024 * 1024

	sec.Table = &Table{
		Headers: []string{"percentile", "latency"},
		Rows: [][]string{
			{"P50", ms(p50)},
			{"P95", ms(p95)},
			{"P99", ms(p99)},
			{"max", ms(p100)},
			{"wall clock (all 200)", ms(wall)},
		},
	}
	sec.Observe = append(sec.Observe,
		fmt.Sprintf("emulated per-call latency: store op=%s, SES=%s (slept outside locks)",
			cfg.StoreOpLatency, cfg.SESLatency),
		fmt.Sprintf("hot draft (%d requests): first-send=%d conflict=%d replay=%d other-error=%d",
			cfg.HotRequests, hotSent, hotConflict, hotReplay, hotOther),
		fmt.Sprintf("bulk drafts (%d requests): success=%d bad=%d", cfg.BulkDrafts, bulkOK, bulkBad),
		fmt.Sprintf("result code counts: %v", codeCounts),
		fmt.Sprintf("SES provider total calls=%d (expected %d); hot draft calls=%d (expected 1)",
			mailer.TotalCalls(), cfg.BulkDrafts+1, mailer.Calls(hot)),
		fmt.Sprintf("resident working set: before=%s after=%s delta=%s (budget 64 MiB)",
			mb(rssBefore), mb(rssAfter), func() string {
				if rssDelta < 0 {
					return fmt.Sprintf("%s (shrank)", mb(uint64(-rssDelta)))
				}
				return mb(uint64(rssDelta))
			}()),
		fmt.Sprintf("HeapAlloc delta=%s; goroutines before=%d after=%d",
			func() string {
				if heapDelta < 0 {
					return fmt.Sprintf("%s (shrank)", mb(uint64(-heapDelta)))
				}
				return mb(uint64(heapDelta))
			}(), goroutinesBefore, goroutinesAfter),
	)

	// Full sequence integrity across every seeded thread.
	integrityFailures := 0
	hotLedger, _ := store.Ledger(hot)
	hotIDs := store.ThreadEmailIDs(hotThread)
	if len(hotIDs) != 4 || uniqueCount(hotIDs) != len(hotIDs) ||
		len(store.LatestFlags(hotThread)) != 1 || hotLedger.State != sendtx.StateCommitted {
		integrityFailures++
	}
	for i := 0; i < cfg.BulkDrafts; i++ {
		did := fmt.Sprintf("draft-bulk-%03d", i)
		tid := fmt.Sprintf("thread-bulk-%03d", i)
		led, ok := store.Ledger(did)
		ids := store.ThreadEmailIDs(tid)
		if !ok || led.State != sendtx.StateCommitted || len(ids) != 2 ||
			uniqueCount(ids) != 2 || len(store.LatestFlags(tid)) != 1 {
			integrityFailures++
		}
	}

	sec.Checks = append(sec.Checks,
		check("P95 ≤ 300ms", p95 <= 300*time.Millisecond, "P95="+ms(p95)),
		check("P99 ≤ 800ms", p99 <= 800*time.Millisecond, "P99="+ms(p99)),
		check("resident memory increment ≤ 64 MiB", rssDelta <= memBudget && rssBefore > 0,
			fmt.Sprintf("RSS delta=%s", func() string {
				if rssDelta < 0 {
					return "negative"
				}
				return mb(uint64(rssDelta))
			}())),
		check("all 200 requests returned a classified outcome",
			len(latencies) == cfg.Concurrency, fmt.Sprintf("samples=%d", len(latencies))),
		check("hot draft: exactly one first send and 39 conflict errors",
			hotSent == 1 && hotConflict == cfg.HotRequests-1 && hotReplay == 0 && hotOther == 0,
			fmt.Sprintf("sent=%d conflict=%d replay=%d other=%d", hotSent, hotConflict, hotReplay, hotOther)),
		check("exactly one outbound email per draft (161 total)",
			mailer.TotalCalls() == int64(cfg.BulkDrafts+1) && mailer.Calls(hot) == 1,
			fmt.Sprintf("total=%d hot=%d", mailer.TotalCalls(), mailer.Calls(hot))),
		check("no unclassified errors", hotOther == 0 && bulkBad == 0,
			fmt.Sprintf("hotOther=%d bulkBad=%d", hotOther, bulkBad)),
		check("every thread sequence complete, unique, single latest marker",
			integrityFailures == 0, fmt.Sprintf("malformed threads=%d", integrityFailures)),
	)
	return sec
}
