package sendtx

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"time"
)

// MemStore is an in-memory implementation of Store that emulates the relevant
// DynamoDB semantics used by the send chain:
//
//   - conditional inserts (attribute_not_exists) for the claim,
//   - transactional all-or-nothing commits with optimistic thread conditions
//     (size(EmailIDs) = :count, optional DraftID check),
//   - atomic concurrent appends from incoming-mail writers,
//   - injectable commit faults and deterministic conflict interleavings.
//
// All critical sections are short; simulated RPC latency is slept outside the
// lock so concurrent requests truly run in parallel.
type MemStore struct {
	mu sync.Mutex

	// items is keyed by MessageID (email, thread or send-ledger key).
	items map[string]map[string]any

	// OpLatency emulates per-DynamoDB-call latency.
	OpLatency time.Duration

	// conflictAppends[ draftID ] is a queue of incoming message ids. Each of
	// the next Commit calls for the draft atomically applies one append (as if
	// a receive transaction committed in the read->commit gap) and returns
	// ErrConflict. This makes the retry interleaving deterministic.
	conflictAppends map[string][]string

	// faults[ draftID ] is invoked on every Commit with the per-draft attempt
	// number (1-based). A non-nil error aborts the commit; returning
	// ErrConflict drives the coordinator's retry loop.
	faults map[string]func(attempt int) error

	attempts map[string]int

	// CommitCount counts successful commits.
	CommitCount int
	// AppendCount counts successful incoming appends.
	AppendCount int
}

// NewMemStore creates an empty store.
func NewMemStore() *MemStore {
	return &MemStore{
		items:           make(map[string]map[string]any),
		conflictAppends: make(map[string][]string),
		faults:          make(map[string]func(attempt int) error),
		attempts:        make(map[string]int),
	}
}

func (s *MemStore) simWait(ctx context.Context) {
	if s.OpLatency <= 0 {
		return
	}
	t := time.NewTimer(s.OpLatency)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return
	case <-t.C:
	}
}

// SeedDraft inserts a draft email item.
func (s *MemStore) SeedDraft(d *Draft) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := draftToItem(d, d.ID, time.Now().UTC())
	if d.Type != "" {
		item["Type"] = d.Type
	} else {
		item["Type"] = "draft"
	}
	if d.Type == "draft" || d.Type == "" {
		item["TypeYearMonth"] = "draft#" + time.Now().UTC().Format("2006-01")
	}
	s.items[d.ID] = item
}

// SeedEmail inserts a minimal email item (used for prior thread messages).
func (s *MemStore) SeedEmail(id, emailType, threadID string, latest bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := map[string]any{
		"MessageID": id,
		"Type":      emailType,
		"Subject":   "seed-" + id,
	}
	if threadID != "" {
		item["ThreadID"] = threadID
	}
	if latest {
		item["IsThreadLatest"] = true
	}
	s.items[id] = item
}

// SeedThread inserts a thread item.
func (s *MemStore) SeedThread(threadID string, emailIDs []string, draftID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := append([]string(nil), emailIDs...)
	item := map[string]any{
		"MessageID":   threadID,
		"Type":        "thread",
		"EmailIDs":    ids,
		"TimeUpdated": time.Now().UTC().Format(time.RFC3339),
	}
	if draftID != "" {
		item["DraftID"] = draftID
	}
	s.items[threadID] = item
}

// InjectConflictAppends schedules deterministic conflicting appends.
func (s *MemStore) InjectConflictAppends(draftID string, incomingIDs []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conflictAppends[draftID] = append([]string(nil), incomingIDs...)
}

// SetFault installs a commit fault function for a draft.
func (s *MemStore) SetFault(draftID string, fn func(attempt int) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults[draftID] = fn
}

// ClearFault removes any commit fault for a draft.
func (s *MemStore) ClearFault(draftID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.faults, draftID)
}

// CommitAttempts returns how many Commit calls were made for a draft.
func (s *MemStore) CommitAttempts(draftID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[draftID]
}

// Item returns a shallow copy of a stored item for assertions.
func (s *MemStore) Item(id string) (map[string]any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[id]
	if !ok {
		return nil, false
	}
	cp := make(map[string]any, len(raw))
	for k, v := range raw {
		cp[k] = v
	}
	return cp, true
}

// Ledger returns the ledger record for a draft.
func (s *MemStore) Ledger(draftID string) (*LedgerRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[LedgerKey(draftID)]
	if !ok {
		return nil, false
	}
	return ledgerFromMap(draftID, raw), true
}

// ThreadEmailIDs returns the current thread sequence.
func (s *MemStore) ThreadEmailIDs(threadID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return toStringSlice(s.items[threadID]["EmailIDs"])
}

// ThreadDraftID returns the thread's current DraftID ("" if absent).
func (s *MemStore) ThreadDraftID(threadID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return asString(s.items[threadID]["DraftID"])
}

// LatestFlags returns the ids of email items in the thread that carry
// IsThreadLatest == true.
func (s *MemStore) LatestFlags(threadID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := toStringSlice(s.items[threadID]["EmailIDs"])
	var latest []string
	for _, id := range ids {
		if item, ok := s.items[id]; ok {
			if v, _ := item["IsThreadLatest"].(bool); v {
				latest = append(latest, id)
			}
		}
	}
	return latest
}

// CountItems returns the total number of stored items.
func (s *MemStore) CountItems() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.items)
}

// GetDraft implements Store.
func (s *MemStore) GetDraft(ctx context.Context, draftID string) (*Draft, error) {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[draftID]
	if !ok {
		return nil, ErrNotFound
	}
	return draftFromMap(draftID, raw), nil
}

// GetLedger implements Store.
func (s *MemStore) GetLedger(ctx context.Context, draftID string) (*LedgerRecord, error) {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[LedgerKey(draftID)]
	if !ok {
		return nil, nil
	}
	return ledgerFromMap(draftID, raw), nil
}

// InsertClaim implements Store.
func (s *MemStore) InsertClaim(ctx context.Context, rec *LedgerRecord) error {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	key := LedgerKey(rec.DraftID)
	if _, exists := s.items[key]; exists {
		return ErrClaimExists
	}
	s.items[key] = ledgerToMap(rec)
	return nil
}

// BeginCommit implements Store: claimed + matching token -> committing with
// the provider id and a commit lease granted to the claim token.
func (s *MemStore) BeginCommit(ctx context.Context, draftID, claimToken, sentMessageID string, now time.Time, leaseTTL time.Duration) error {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[LedgerKey(draftID)]
	if !ok {
		return ErrNotFound
	}
	if asString(raw["State"]) != string(StateClaimed) || asString(raw["ClaimToken"]) != claimToken {
		return ErrClaimExists
	}
	raw["State"] = string(StateCommitting)
	raw["SentMessageID"] = sentMessageID
	raw["CommitToken"] = claimToken
	raw["LeaseUntil"] = now.Add(leaseTTL)
	raw["UpdatedAt"] = now
	return nil
}

// AcquireRecoveryLease implements Store.
func (s *MemStore) AcquireRecoveryLease(ctx context.Context, draftID, token string, now time.Time, leaseTTL time.Duration) (*LedgerRecord, error) {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[LedgerKey(draftID)]
	if !ok {
		return nil, ErrNotFound
	}
	if asString(raw["State"]) != string(StateCommitting) {
		return nil, ErrClaimExists
	}
	if ct := asString(raw["CommitToken"]); ct != "" {
		if lease, ok := raw["LeaseUntil"].(time.Time); ok && lease.After(now) {
			return nil, ErrLeaseHeld
		}
	}
	raw["CommitToken"] = token
	raw["LeaseUntil"] = now.Add(leaseTTL)
	raw["UpdatedAt"] = now
	return ledgerFromMap(draftID, raw), nil
}

// ReleaseCommitLease implements Store.
func (s *MemStore) ReleaseCommitLease(ctx context.Context, draftID, token string) error {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[LedgerKey(draftID)]
	if !ok {
		return nil
	}
	if asString(raw["CommitToken"]) == token {
		raw["CommitToken"] = ""
		raw["LeaseUntil"] = time.Time{}
	}
	return nil
}

// DeleteClaim implements Store.
func (s *MemStore) DeleteClaim(ctx context.Context, draftID, claimToken string) error {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	key := LedgerKey(draftID)
	raw, ok := s.items[key]
	if !ok {
		return nil
	}
	if asString(raw["ClaimToken"]) == claimToken && asString(raw["State"]) == string(StateClaimed) {
		delete(s.items, key)
	}
	return nil
}

// GetThreadSnapshot implements Store.
func (s *MemStore) GetThreadSnapshot(ctx context.Context, threadID string) (*ThreadSnapshot, error) {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.items[threadID]
	if !ok {
		return nil, fmt.Errorf("%w: thread %s", ErrNotFound, threadID)
	}
	return &ThreadSnapshot{
		ID:       threadID,
		EmailIDs: toStringSlice(raw["EmailIDs"]),
		DraftID:  asString(raw["DraftID"]),
	}, nil
}

// Commit implements Store with atomic conditional application.
func (s *MemStore) Commit(ctx context.Context, plan CommitPlan) error {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()

	draftID := plan.Draft.ID
	attempt := s.attempts[draftID] + 1
	s.attempts[draftID] = attempt

	// Deterministic interleaving: a concurrent receive append lands in the
	// read->commit gap and invalidates the snapshot condition.
	if q := s.conflictAppends[draftID]; len(q) > 0 {
		incomingID := q[0]
		s.conflictAppends[draftID] = q[1:]
		s.appendIncomingLocked(plan.Draft.ThreadID, incomingID)
		return ErrConflict
	}

	if fn := s.faults[draftID]; fn != nil {
		if err := fn(attempt); err != nil {
			return err
		}
	}

	// Optimistic condition evaluation, mirroring the DynamoDB expressions.
	if plan.HasThread() {
		thread, ok := s.items[plan.Draft.ThreadID]
		if !ok {
			return fmt.Errorf("thread %s not found", plan.Draft.ThreadID)
		}
		currentIDs := toStringSlice(thread["EmailIDs"])
		if len(currentIDs) != len(plan.Thread.EmailIDs) {
			return ErrConflict
		}
		if plan.Thread.DraftID == draftID && asString(thread["DraftID"]) != draftID {
			return ErrConflict
		}
	}

	// ---- All conditions hold: apply the whole transaction atomically. ----

	// 1. Delete the old draft.
	delete(s.items, draftID)

	// 2. Put the new sent email.
	sentItem := draftToItem(plan.Draft, plan.SentMessageID, plan.Now)
	if plan.HasThread() {
		sentItem["IsThreadLatest"] = true
	}
	s.items[plan.SentMessageID] = sentItem

	// 3. Advance the ledger to committed (the ledger is part of the same
	//    transaction in the DynamoDB adapter).
	if ledger, ok := s.items[LedgerKey(draftID)]; ok {
		ledger["State"] = string(StateCommitted)
		ledger["SentMessageID"] = plan.SentMessageID
		ledger["CommitToken"] = ""
		ledger["LeaseUntil"] = time.Time{}
		ledger["UpdatedAt"] = plan.Now
	}

	// 4. Update the thread and move the latest marker.
	if plan.HasThread() {
		thread := s.items[plan.Draft.ThreadID]
		thread["EmailIDs"] = append(toStringSlice(thread["EmailIDs"]), plan.SentMessageID)
		thread["TimeUpdated"] = plan.Now.Format(time.RFC3339)
		if plan.Thread.DraftID == draftID {
			delete(thread, "DraftID") // REMOVE DraftID only when this draft owned it
		}
		if n := len(plan.Thread.EmailIDs); n > 0 {
			previousLatest := plan.Thread.EmailIDs[n-1]
			if prev, ok := s.items[previousLatest]; ok {
				delete(prev, "IsThreadLatest") // REMOVE IsThreadLatest
			}
		}
	}

	s.CommitCount++
	return nil
}

// AppendIncoming emulates the email-receive transaction that appends a newly
// arrived message to a thread. It retries optimistic conflicts internally,
// exactly like the production receive path. It is safe for concurrent use.
func (s *MemStore) AppendIncoming(ctx context.Context, threadID, incomingID string) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		snap, err := s.GetThreadSnapshot(ctx, threadID)
		if err != nil {
			return err
		}
		err = s.commitAppend(ctx, threadID, incomingID, snap)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrConflict) {
			return err
		}
		// Yield so competing appenders do not busy-spin on the mutex.
		runtime.Gosched()
	}
}

func (s *MemStore) commitAppend(ctx context.Context, threadID, incomingID string, snap *ThreadSnapshot) error {
	s.simWait(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	thread, ok := s.items[threadID]
	if !ok {
		return fmt.Errorf("thread %s not found", threadID)
	}
	currentIDs := toStringSlice(thread["EmailIDs"])
	for _, id := range currentIDs {
		if id == incomingID {
			return nil // idempotent append
		}
	}
	if len(currentIDs) != len(snap.EmailIDs) {
		return ErrConflict
	}
	s.appendIncomingLocked(threadID, incomingID)
	s.AppendCount++
	return nil
}

// appendIncomingLocked applies the receive-side mutation. Caller holds mu.
func (s *MemStore) appendIncomingLocked(threadID, incomingID string) {
	thread := s.items[threadID]
	ids := toStringSlice(thread["EmailIDs"])
	ids = append(ids, incomingID)
	thread["EmailIDs"] = ids
	thread["TimeUpdated"] = time.Now().UTC().Format(time.RFC3339)

	s.items[incomingID] = map[string]any{
		"MessageID":      incomingID,
		"Type":           "inbox",
		"Subject":        "incoming " + incomingID,
		"ThreadID":       threadID,
		"IsThreadLatest": true,
		"DateTime":       time.Now().UTC().Format("02-15:04:05"),
		"TypeYearMonth":  "inbox#" + time.Now().UTC().Format("2006-01"),
	}

	// Move IsThreadLatest off the previous tail.
	if n := len(ids) - 2; n >= 0 {
		if prev, ok := s.items[ids[n]]; ok {
			delete(prev, "IsThreadLatest")
		}
	}
}

func draftToItem(d *Draft, messageID string, now time.Time) map[string]any {
	item := map[string]any{
		"MessageID":     messageID,
		"Type":          "sent",
		"TypeYearMonth": "sent#" + now.Format("2006-01"),
		"DateTime":      now.Format("02-15:04:05"),
		"Subject":       d.Subject,
		"Text":          d.Text,
		"HTML":          d.HTML,
	}
	if len(d.From) > 0 {
		item["From"] = append([]string(nil), d.From...)
	}
	if len(d.To) > 0 {
		item["To"] = append([]string(nil), d.To...)
	}
	if len(d.Cc) > 0 {
		item["Cc"] = append([]string(nil), d.Cc...)
	}
	if len(d.Bcc) > 0 {
		item["Bcc"] = append([]string(nil), d.Bcc...)
	}
	if len(d.ReplyTo) > 0 {
		item["ReplyTo"] = append([]string(nil), d.ReplyTo...)
	}
	if d.InReplyTo != "" {
		item["InReplyTo"] = d.InReplyTo
	}
	if d.References != "" {
		item["References"] = d.References
	}
	if d.ThreadID != "" {
		item["ThreadID"] = d.ThreadID
	}
	return item
}

func draftFromMap(id string, raw map[string]any) *Draft {
	return &Draft{
		ID:         id,
		Type:       asString(raw["Type"]),
		ThreadID:   asString(raw["ThreadID"]),
		InReplyTo:  asString(raw["InReplyTo"]),
		References: asString(raw["References"]),
		Subject:    asString(raw["Subject"]),
		From:       toStringSlice(raw["From"]),
		To:         toStringSlice(raw["To"]),
		Cc:         toStringSlice(raw["Cc"]),
		Bcc:        toStringSlice(raw["Bcc"]),
		ReplyTo:    toStringSlice(raw["ReplyTo"]),
		Text:       asString(raw["Text"]),
		HTML:       asString(raw["HTML"]),
	}
}

func ledgerToMap(rec *LedgerRecord) map[string]any {
	return map[string]any{
		"MessageID":     LedgerKey(rec.DraftID),
		"DraftID":       rec.DraftID,
		"State":         string(rec.State),
		"ClaimToken":    rec.ClaimToken,
		"Owner":         rec.Owner,
		"SentMessageID": rec.SentMessageID,
		"CommitToken":   rec.CommitToken,
		"LeaseUntil":    rec.LeaseUntil,
		"CreatedAt":     rec.CreatedAt,
		"UpdatedAt":     rec.UpdatedAt,
	}
}

func ledgerFromMap(draftID string, raw map[string]any) *LedgerRecord {
	rec := &LedgerRecord{
		DraftID:       draftID,
		State:         LedgerState(asString(raw["State"])),
		ClaimToken:    asString(raw["ClaimToken"]),
		Owner:         asString(raw["Owner"]),
		SentMessageID: asString(raw["SentMessageID"]),
		CommitToken:   asString(raw["CommitToken"]),
	}
	if t, ok := raw["CreatedAt"].(time.Time); ok {
		rec.CreatedAt = t
	}
	if t, ok := raw["UpdatedAt"].(time.Time); ok {
		rec.UpdatedAt = t
	}
	if t, ok := raw["LeaseUntil"].(time.Time); ok {
		rec.LeaseUntil = t
	}
	return rec
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case nil:
		return ""
	case fmt.Stringer:
		return t.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

func toStringSlice(v any) []string {
	switch t := v.(type) {
	case []string:
		return append([]string(nil), t...)
	case []any:
		out := make([]string, 0, len(t))
		for _, e := range t {
			out = append(out, asString(e))
		}
		return out
	case nil:
		return nil
	default:
		// Best effort for unexpected attribute representations.
		s := asString(v)
		if s == "" {
			return nil
		}
		if strings.Contains(s, ",") {
			return strings.Split(s, ",")
		}
		return []string{s}
	}
}
