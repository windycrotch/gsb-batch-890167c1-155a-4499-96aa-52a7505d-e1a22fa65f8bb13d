package sendtx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testThread = "thread-test"

func seedReplyScenario(t *testing.T, store *MemStore, draftID, threadID string, priorIDs ...string) {
	t.Helper()
	if len(priorIDs) == 0 {
		priorIDs = []string{"msg-1"}
	}
	for i, id := range priorIDs {
		store.SeedEmail(id, "sent", threadID, i == len(priorIDs)-1)
	}
	store.SeedThread(threadID, priorIDs, draftID)
	store.SeedDraft(&Draft{
		ID:         draftID,
		Type:       "draft",
		ThreadID:   threadID,
		InReplyTo:  "<msg-1@example>",
		References: "<msg-1@example>",
		Subject:    "re: subject",
		From:       []string{"sender@example.com"},
		To:         []string{"recipient@example.com"},
		ReplyTo:    []string{"sender@example.com"},
		Text:       "reply text",
		HTML:       "<p>reply</p>",
	})
}

// assertThreadIntegrity verifies the sequence is exactly wantIDs, unique, and
// that exactly one email carries IsThreadLatest and it is the sequence tail.
func assertThreadIntegrity(t *testing.T, store *MemStore, threadID string, wantIDs []string) {
	t.Helper()
	got := store.ThreadEmailIDs(threadID)
	assert.Equal(t, wantIDs, got, "thread sequence mismatch")

	seen := make(map[string]int, len(got))
	for _, id := range got {
		seen[id]++
	}
	for id, n := range seen {
		assert.Equal(t, 1, n, "thread id %s appears %d times", id, n)
	}

	latest := store.LatestFlags(threadID)
	require.Len(t, latest, 1, "exactly one IsThreadLatest expected, got %v", latest)
	assert.Equal(t, got[len(got)-1], latest[0], "latest marker must point at the sequence tail")
}

func fastBackoff(coords ...*Coordinator) BackoffPolicy {
	p := BackoffPolicy{
		MaxRetries: MaxConflictRetries,
		MinWait:    0,
		MaxWait:    MaxBackoff,
		Jitter:     func(int) time.Duration { return 25 * time.Millisecond },
	}
	for _, c := range coords {
		c.Backoff = p
		c.Sleep = func(context.Context, time.Duration) bool { return true } // record only
	}
	return p
}

func TestSend_HappyPathReply(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)
	fastBackoff(coord)

	seedReplyScenario(t, store, "draft-happy", testThread, "msg-1", "msg-2")

	res, err := coord.Send(context.Background(), "draft-happy")
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, StatusSent, res.Status)
	assert.False(t, res.Idempotent)
	assert.Equal(t, 1, res.CommitAttempts)
	assert.Equal(t, "ses-draft-happy-1", res.MessageID)
	assert.Equal(t, 1, mailer.Calls("draft-happy"))

	// Draft gone, sent mail present and marked latest.
	_, ok := store.Item("draft-happy")
	assert.False(t, ok, "draft must be deleted")
	sent, ok := store.Item(res.MessageID)
	require.True(t, ok)
	assert.Equal(t, "sent", sent["Type"])
	assert.Equal(t, true, sent["IsThreadLatest"])

	assertThreadIntegrity(t, store, testThread, []string{"msg-1", "msg-2", res.MessageID})
	assert.Equal(t, "", store.ThreadDraftID(testThread), "DraftID must be removed")

	ledger, ok := store.Ledger("draft-happy")
	require.True(t, ok)
	assert.Equal(t, StateCommitted, ledger.State)
	assert.Equal(t, res.MessageID, ledger.SentMessageID)

	// Re-submission is an idempotent terminal replay with no new outbound mail.
	res2, err := coord.Send(context.Background(), "draft-happy")
	require.NoError(t, err)
	assert.Equal(t, StatusAlreadyCommitted, res2.Status)
	assert.True(t, res2.Idempotent)
	assert.Equal(t, res.MessageID, res2.MessageID)
	assert.Equal(t, 1, mailer.Calls("draft-happy"))
}

// TestSend_ConcurrentSameDraft_ExactlyOneSend uses a blocking provider hook to
// hold the unique winner inside the outbound call while all 39 contenders hit
// the claim. This makes the 1-success / 39-conflict split deterministic.
func TestSend_ConcurrentSameDraft_ExactlyOneSend(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)
	fastBackoff(coord)

	const hot = "draft-hot"
	seedReplyScenario(t, store, hot, "thread-hot", "h1", "h2", "h3")

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	mailer.OnSend = func(d *Draft, _ int) {
		if d.ID != hot {
			return
		}
		once.Do(func() { close(entered) })
		<-release
	}

	const n = 40
	start := make(chan struct{})
	var wg sync.WaitGroup
	var completed atomic.Int64
	type outcome struct {
		res *Result
		err error
	}
	outcomes := make([]outcome, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			r, _, err := coord.SendWithStats(context.Background(), hot)
			outcomes[i] = outcome{r, err}
			completed.Add(1)
		}(i)
	}
	close(start)

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("winner never reached the mail provider")
	}

	// Wait for the 39 claim contenders to finish while the winner is blocked.
	deadline := time.Now().Add(5 * time.Second)
	for completed.Load() < n-1 {
		if time.Now().After(deadline) {
			t.Fatalf("contenders did not all finish: completed=%d", completed.Load())
		}
		time.Sleep(time.Millisecond)
	}

	// At this checkpoint exactly the 39 contenders have completed; the winner
	// is still blocked inside the provider hook and its outcome slot is zero.
	conflicts := 0
	pending := 0
	for _, o := range outcomes {
		switch {
		case o.err != nil:
			be, ok := AsBusinessError(o.err)
			require.True(t, ok, "expected business error, got %v", o.err)
			assert.Equal(t, CodeSendInProgress, be.Code)
			assert.True(t, be.Retryable)
			assert.Equal(t, 409, be.HTTPStatus())
			conflicts++
		case o.res != nil:
			t.Fatalf("no request may succeed while the winner is blocked")
		default:
			pending++ // the blocked winner's slot
		}
	}
	assert.Equal(t, n-1, conflicts, "all 39 contenders must be conflict errors")
	assert.Equal(t, 1, pending, "the winner must still be in flight")
	assert.Equal(t, 1, mailer.Calls(hot), "exactly one outbound email for the hot draft")

	close(release)
	wg.Wait()

	// The winner's outcome is now recorded; re-count after full completion.
	successes := 0
	conflicts = 0
	var winnerID string
	for _, o := range outcomes {
		if o.err != nil {
			conflicts++
		} else {
			successes++
			winnerID = o.res.MessageID
		}
	}
	assert.Equal(t, 1, successes)
	assert.Equal(t, n-1, conflicts)
	assert.Equal(t, 1, mailer.Calls(hot))

	assertThreadIntegrity(t, store, "thread-hot", []string{"h1", "h2", "h3", winnerID})
	ledger, _ := store.Ledger(hot)
	assert.Equal(t, StateCommitted, ledger.State)
}

func TestSend_DeterministicConcurrentAppendRetries(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)

	// Deterministic 25ms backoff, but record waits without sleeping.
	var mu sync.Mutex
	var waits []time.Duration
	coord.Backoff = BackoffPolicy{
		MaxRetries: MaxConflictRetries, MinWait: 0, MaxWait: MaxBackoff,
		Jitter: func(int) time.Duration { return 25 * time.Millisecond },
	}
	coord.Sleep = func(_ context.Context, d time.Duration) bool {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		return true
	}

	draftID := "draft-append"
	seedReplyScenario(t, store, draftID, "thread-append", "a1", "a2")
	// The first two commits each lose to a concurrent incoming append.
	store.InjectConflictAppends(draftID, []string{"recv-det-1", "recv-det-2"})

	res, stats, err := coord.SendWithStats(context.Background(), draftID)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, StatusSent, res.Status)
	assert.Equal(t, 3, res.CommitAttempts, "initial + 2 conflict retries")
	assert.Equal(t, 2, res.ConflictRetries)
	assert.Equal(t, 2, stats.ConflictRetries)
	require.Len(t, res.RetryWaits, 2)
	for _, w := range res.RetryWaits {
		assert.LessOrEqual(t, w, MaxBackoff, "backoff must not exceed 50ms")
		assert.GreaterOrEqual(t, w, time.Duration(0))
	}
	mu.Lock()
	assert.Len(t, waits, 2)
	mu.Unlock()

	want := []string{"a1", "a2", "recv-det-1", "recv-det-2", res.MessageID}
	assertThreadIntegrity(t, store, "thread-append", want)
	assert.Equal(t, 1, mailer.Calls(draftID))
}

func TestSend_RealConcurrentAppends(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer) // real bounded backoff

	draftID := "draft-race"
	threadID := "thread-race"
	seedReplyScenario(t, store, draftID, threadID, "r1")

	const appenders = 10
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var appWG sync.WaitGroup
	for i := 0; i < appenders; i++ {
		appWG.Add(1)
		id := fmt.Sprintf("recv-race-%02d", i)
		go func(id string) {
			defer appWG.Done()
			_ = store.AppendIncoming(ctx, threadID, id)
		}(id)
	}

	res, err := coord.Send(ctx, draftID)
	appWG.Wait()
	require.NoError(t, err, "send must survive concurrent appends; got %v", err)
	require.NotNil(t, res)

	got := store.ThreadEmailIDs(threadID)
	wantSet := map[string]bool{"r1": true, res.MessageID: true}
	for i := 0; i < appenders; i++ {
		wantSet[fmt.Sprintf("recv-race-%02d", i)] = true
	}
	assert.Len(t, got, len(wantSet), "sequence length must equal the union of all ids")
	seen := map[string]int{}
	for _, id := range got {
		seen[id]++
		assert.True(t, wantSet[id], "unexpected id %s", id)
	}
	for id, n := range seen {
		assert.Equal(t, 1, n, "duplicate id %s", id)
	}
	latest := store.LatestFlags(threadID)
	require.Len(t, latest, 1)
	assert.Equal(t, got[len(got)-1], latest[0])
	assert.Equal(t, 1, mailer.Calls(draftID))
}

func TestSend_PostSendCommitFailure_Recovery(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)
	fastBackoff(coord)

	draftID := "draft-recover-1"
	seedReplyScenario(t, store, draftID, "thread-rec1", "m1")

	injected := errors.New("simulated dynamodb outage")
	store.SetFault(draftID, func(attempt int) error {
		if attempt == 1 {
			return injected
		}
		return nil
	})

	_, _, err := coord.SendWithStats(context.Background(), draftID)
	require.Error(t, err)
	be, ok := AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, CodeSentButNotPersisted, be.Code)
	assert.False(t, be.Retryable, "sent-but-not-persisted must not be marked retryable")
	assert.Equal(t, 409, be.HTTPStatus())
	assert.Equal(t, "ses-draft-recover-1-1", be.SentMessageID)
	assert.ErrorIs(t, err, injected)
	assert.Equal(t, 1, mailer.Calls(draftID), "SES was called exactly once")

	ledger, ok := store.Ledger(draftID)
	require.True(t, ok)
	assert.Equal(t, StateCommitting, ledger.State)
	assert.Equal(t, "ses-draft-recover-1-1", ledger.SentMessageID)
	assert.Empty(t, ledger.CommitToken, "lease must be released after terminal failure")

	// Recovery: clear the fault and submit the same draft again.
	store.ClearFault(draftID)
	res, err := coord.Send(context.Background(), draftID)
	require.NoError(t, err)
	assert.Equal(t, StatusRecovered, res.Status)
	assert.True(t, res.Recovered)
	assert.Equal(t, "ses-draft-recover-1-1", res.MessageID, "recovery must reuse the recorded provider id")
	assert.Equal(t, 1, mailer.Calls(draftID), "recovery must not call the provider again")

	assertThreadIntegrity(t, store, "thread-rec1", []string{"m1", "ses-draft-recover-1-1"})
	_, draftExists := store.Item(draftID)
	assert.False(t, draftExists)
	ledger, _ = store.Ledger(draftID)
	assert.Equal(t, StateCommitted, ledger.State)

	// A third submission is an idempotent replay.
	res3, err := coord.Send(context.Background(), draftID)
	require.NoError(t, err)
	assert.Equal(t, StatusAlreadyCommitted, res3.Status)
	assert.Equal(t, 1, mailer.Calls(draftID))
}

func TestSend_ConflictExhaustion_ClassifiedNonRetryable_ThenRecovery(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)

	var waits []time.Duration
	coord.Backoff = BackoffPolicy{
		MaxRetries: MaxConflictRetries, MinWait: 10 * time.Millisecond, MaxWait: MaxBackoff,
		Jitter: func(int) time.Duration { return 37 * time.Millisecond },
	}
	coord.Sleep = func(_ context.Context, d time.Duration) bool {
		waits = append(waits, d)
		return true
	}

	draftID := "draft-recover-2"
	seedReplyScenario(t, store, draftID, "thread-rec2", "m1")
	store.SetFault(draftID, func(int) error { return ErrConflict })

	res, stats, err := coord.SendWithStats(context.Background(), draftID)
	require.Error(t, err)
	assert.Nil(t, res)
	be, ok := AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, CodeSentButNotPersisted, be.Code)
	assert.False(t, be.Retryable)
	assert.ErrorIs(t, err, ErrConflictExhausted)
	assert.Equal(t, "ses-draft-recover-2-1", be.SentMessageID)

	assert.Equal(t, 4, stats.CommitAttempts, "1 initial + 3 retries")
	assert.Equal(t, 3, stats.ConflictRetries)
	require.Len(t, waits, 3)
	for _, w := range waits {
		assert.LessOrEqual(t, w, MaxBackoff, "each backoff <= 50ms")
		assert.GreaterOrEqual(t, w, 10*time.Millisecond)
	}
	assert.Equal(t, 1, mailer.Calls(draftID))

	// Fault clears (contention subsides); resubmission reconciles.
	store.ClearFault(draftID)
	res, err = coord.Send(context.Background(), draftID)
	require.NoError(t, err)
	assert.Equal(t, StatusRecovered, res.Status)
	assert.Equal(t, "ses-draft-recover-2-1", res.MessageID)
	assert.Equal(t, 1, mailer.Calls(draftID))
	assertThreadIntegrity(t, store, "thread-rec2", []string{"m1", "ses-draft-recover-2-1"})
}

func TestSend_BusinessErrorsAreNot500(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)
	fastBackoff(coord)
	ctx := context.Background()

	_, err := coord.Send(ctx, "draft-does-not-exist")
	require.Error(t, err)
	be, ok := AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, CodeDraftNotFound, be.Code)
	assert.Equal(t, 404, be.HTTPStatus())

	_, err = coord.Send(ctx, "not-a-draft-id")
	require.Error(t, err)
	be, ok = AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, CodeInvalidDraftID, be.Code)
	assert.Equal(t, 400, be.HTTPStatus())

	// A stored sent item with a draft-* id is a recognizable business error.
	store.SeedDraft(&Draft{ID: "draft-already", Type: "sent"})
	_, err = coord.Send(ctx, "draft-already")
	require.Error(t, err)
	be, ok = AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, CodeAlreadySent, be.Code)
	assert.Equal(t, 409, be.HTTPStatus())
	assert.Equal(t, int64(0), mailer.TotalCalls())
}

func TestBackoff_ClampedToBudget(t *testing.T) {
	p := BackoffPolicy{
		MaxRetries: 3, MinWait: 10 * time.Millisecond, MaxWait: MaxBackoff,
		Jitter: func(int) time.Duration { return time.Hour },
	}.withDefaults()
	assert.Equal(t, MaxBackoff, p.waitFor(1))

	p2 := BackoffPolicy{
		MaxRetries: 3, MinWait: 10 * time.Millisecond, MaxWait: MaxBackoff,
		Jitter: func(int) time.Duration { return time.Nanosecond },
	}.withDefaults()
	assert.Equal(t, MinBackoff, p2.waitFor(1))

	d := BackoffPolicy{}.withDefaults()
	for i := 1; i <= 100; i++ {
		w := d.waitFor(i)
		assert.GreaterOrEqual(t, w, MinBackoff)
		assert.LessOrEqual(t, w, MaxBackoff)
	}
}

// TestSend_200ConcurrentMix_InvariantsOnly runs the exact benchmark shape
// without timing assertions (those live in cmd/acceptance) and is race-clean.
func TestSend_200ConcurrentMix_InvariantsOnly(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)
	fastBackoff(coord)

	const hot = "draft-hot-mix"
	seedReplyScenario(t, store, hot, "thread-hot-mix", "h0")

	const bulk = 160
	for i := 0; i < bulk; i++ {
		did := fmt.Sprintf("draft-bulk-%03d", i)
		tid := fmt.Sprintf("thread-bulk-%03d", i)
		seedReplyScenario(t, store, did, tid, fmt.Sprintf("b%03d-0", i))
	}

	const total = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	var success, conflict, otherErr atomic.Int64
	var errMu sync.Mutex
	var otherMsgs []string

	// hotOutcomes records the 40 competing requests for the shared draft.
	var hotMu sync.Mutex
	hotStatuses := make([]string, 0, 40)
	hotConflict := 0
	hotReplay := 0
	hotSent := 0

	for i := 0; i < total; i++ {
		isHot := i < 40
		id := hot
		if !isHot {
			id = fmt.Sprintf("draft-bulk-%03d", i-40)
		}
		wg.Add(1)
		go func(id string, isHot bool) {
			defer wg.Done()
			<-start
			res, _, err := coord.SendWithStats(context.Background(), id)
			switch {
			case err == nil:
				success.Add(1)
				if isHot {
					hotMu.Lock()
					hotStatuses = append(hotStatuses, res.Status)
					switch res.Status {
					case StatusSent:
						hotSent++
					case StatusAlreadyCommitted, StatusRecovered:
						hotReplay++
					}
					hotMu.Unlock()
				}
			case IsConflict(err):
				conflict.Add(1)
				if isHot {
					hotMu.Lock()
					hotConflict++
					hotStatuses = append(hotStatuses, "conflict:"+string(hotErrorCode(err)))
					hotMu.Unlock()
				}
			default:
				otherErr.Add(1)
				errMu.Lock()
				otherMsgs = append(otherMsgs, fmt.Sprintf("%s: %v", id, err))
				errMu.Unlock()
			}
		}(id, isHot)
	}
	close(start)
	wg.Wait()
	for _, m := range otherMsgs {
		t.Logf("OTHER ERROR: %s", m)
	}

	// Safety invariants that must hold for every scheduling interleaving.
	hotMu.Lock()
	assert.Equal(t, int64(160+hotSent+hotReplay), success.Load())
	assert.Equal(t, int64(0), otherErr.Load())
	assert.Equal(t, int64(161), mailer.TotalCalls(), "exactly one outbound send per draft")
	assert.Equal(t, 1, mailer.Calls(hot), "the hot draft is sent exactly once")
	assert.Equal(t, 40, hotSent+hotConflict+hotReplay, "all 40 hot requests accounted for")
	assert.Equal(t, 1, hotSent, "exactly one hot request performs the first send")
	assert.Equal(t, 39, hotConflict+hotReplay, "the other 39 converge as conflict or idempotent replay")
	hotMu.Unlock()
	if conflict.Load() != int64(39) {
		t.Logf("hot outcome mix (timing-dependent split): %v", hotStatuses)
	}

	// Every thread sequence is complete and duplicate-free.
	hotLedger, _ := store.Ledger(hot)
	assert.Equal(t, StateCommitted, hotLedger.State)
	hotIDs := store.ThreadEmailIDs("thread-hot-mix")
	assert.Len(t, hotIDs, 2) // h0 + hot sent
	assert.Equal(t, 1, countOccurrences(hotIDs, hotLedger.SentMessageID))
	for i := 0; i < bulk; i++ {
		tid := fmt.Sprintf("thread-bulk-%03d", i)
		did := fmt.Sprintf("draft-bulk-%03d", i)
		led, ok := store.Ledger(did)
		require.True(t, ok)
		assert.Equal(t, StateCommitted, led.State)
		ids := store.ThreadEmailIDs(tid)
		assert.Len(t, ids, 2)
		assert.Equal(t, fmt.Sprintf("b%03d-0", i), ids[0])
		assert.Equal(t, led.SentMessageID, ids[1])
		assert.Len(t, store.LatestFlags(tid), 1)
	}
}

func countOccurrences(xs []string, want string) int {
	n := 0
	for _, x := range xs {
		if x == want {
			n++
		}
	}
	return n
}

func hotErrorCode(err error) Code {
	if be, ok := AsBusinessError(err); ok {
		return be.Code
	}
	return Code("UNKNOWN")
}

func TestSend_DefiniteProviderFailure_ReleasesClaim(t *testing.T) {
	store := NewMemStore()
	mailer := NewFakeMailer()
	coord := NewCoordinator(store, mailer)
	fastBackoff(coord)

	draftID := "draft-ses-fail"
	seedReplyScenario(t, store, draftID, "thread-sesfail", "m1")
	mailer.SetFailure(draftID, errors.New("ses rejected"))

	_, err := coord.Send(context.Background(), draftID)
	require.Error(t, err)
	be, ok := AsBusinessError(err)
	require.True(t, ok)
	assert.Equal(t, CodeUpstreamSendFailed, be.Code)
	assert.True(t, be.Retryable)

	// Claim released: a retry with a healthy provider succeeds and sends once.
	mailer.SetFailure(draftID, nil) // FakeMailer keeps the key with nil error; Send checks failErr != nil
	res, err := coord.Send(context.Background(), draftID)
	require.NoError(t, err)
	assert.Equal(t, StatusSent, res.Status)
	assert.Equal(t, 2, mailer.Calls(draftID), "one failed attempt + one successful retry")
}
