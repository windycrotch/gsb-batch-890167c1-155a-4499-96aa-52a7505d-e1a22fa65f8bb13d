package sendtx

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"strings"
	"time"
)

// MaxConflictRetries is the hard budget for thread-conflict retries: at most
// three retries after the initial attempt (four commit attempts total).
const MaxConflictRetries = 3

// MaxBackoff is the upper bound for a single conflict backoff.
const MaxBackoff = 50 * time.Millisecond

// MinBackoff keeps retries from spinning immediately.
const MinBackoff = 10 * time.Millisecond

// Store is the storage side of the state machine. The production adapter is
// backed by DynamoDB; MemStore is the deterministic local implementation.
type Store interface {
	// GetDraft loads the draft. Returns ErrNotFound when absent.
	GetDraft(ctx context.Context, draftID string) (*Draft, error)

	// GetLedger loads the send ledger record. Returns (nil, nil) when absent.
	GetLedger(ctx context.Context, draftID string) (*LedgerRecord, error)

	// InsertClaim atomically inserts a StateClaimed ledger record.
	// Returns ErrClaimExists when a record is already present.
	InsertClaim(ctx context.Context, rec *LedgerRecord) error

	// BeginCommit atomically transitions the claim owner's record from
	// StateClaimed to StateCommitting, records the provider message id and
	// grants the caller the commit lease (CommitToken = claimToken).
	// It returns ErrClaimExists when the token/state no longer matches.
	BeginCommit(ctx context.Context, draftID, claimToken, providerID string, now time.Time, leaseTTL time.Duration) error

	// AcquireRecoveryLease takes over a StateCommitting record whose lease is
	// absent or expired, granting a fresh commit lease. It returns the record
	// (including the provider message id) on success and ErrLeaseHeld when a
	// live lease exists.
	AcquireRecoveryLease(ctx context.Context, draftID, token string, now time.Time, leaseTTL time.Duration) (*LedgerRecord, error)

	// ReleaseCommitLease clears the commit lease when the holder's commit did
	// not reach StateCommitted, making the record recoverable.
	// The transition is conditional on CommitToken == token.
	ReleaseCommitLease(ctx context.Context, draftID, token string) error

	// DeleteClaim releases a claim after a definite outbound failure. Only a
	// record carrying claimToken and still in StateClaimed is removed.
	DeleteClaim(ctx context.Context, draftID, claimToken string) error

	// GetThreadSnapshot reads the thread strongly consistently.
	GetThreadSnapshot(ctx context.Context, threadID string) (*ThreadSnapshot, error)

	// Commit applies the atomic draft->sent transition described by plan and
	// marks the ledger StateCommitted. It returns ErrConflict (without
	// mutating anything) when the optimistic thread condition fails.
	Commit(ctx context.Context, plan CommitPlan) error
}

// MailSender performs the actual outbound delivery.
type MailSender interface {
	Send(ctx context.Context, draft *Draft) (providerMessageID string, err error)
}

// BackoffPolicy controls conflict retry timing. Every wait is in
// [MinWait, MaxWait]; the defaults satisfy the <=50ms budget.
type BackoffPolicy struct {
	MaxRetries int
	MinWait    time.Duration
	MaxWait    time.Duration
	// Jitter returns the wait for retry number n (1-based). When nil, a
	// uniform random duration in [MinWait, MaxWait] is used.
	Jitter func(retry int) time.Duration
}

func (b BackoffPolicy) withDefaults() BackoffPolicy {
	if b.MaxRetries <= 0 {
		b.MaxRetries = MaxConflictRetries
	}
	if b.MinWait <= 0 {
		b.MinWait = MinBackoff
	}
	if b.MaxWait <= 0 || b.MaxWait > MaxBackoff {
		b.MaxWait = MaxBackoff
	}
	if b.MinWait > b.MaxWait {
		b.MinWait = b.MaxWait
	}
	if b.Jitter == nil {
		minN, maxN := int64(b.MinWait), int64(b.MaxWait)
		b.Jitter = func(int) time.Duration {
			return time.Duration(minN + mathrand.Int64N(maxN-minN+1))
		}
	}
	return b
}

// waitFor returns the backoff for the retry-th attempt (1-based), clamped to
// the policy ceiling so an injected jitter cannot violate the budget.
func (b BackoffPolicy) waitFor(retry int) time.Duration {
	w := b.Jitter(retry)
	if w < b.MinWait {
		w = b.MinWait
	}
	if w > b.MaxWait {
		w = b.MaxWait
	}
	return w
}

// Coordinator runs the idempotent send state machine against a Store and a
// MailSender. It is safe for concurrent use: per-draft uniqueness is enforced
// by the Store's conditional claim and commit lease, not by in-process locks.
type Coordinator struct {
	Store   Store
	Mailer  MailSender
	Now     func() time.Time
	Sleep   func(ctx context.Context, d time.Duration) bool
	Backoff BackoffPolicy
	// CommitLeaseTTL is how long a commit lease is held. Defaults to
	// DefaultCommitLeaseTTL.
	CommitLeaseTTL time.Duration
	// Owner identifies this process/instance in ledger records.
	Owner string
}

// NewCoordinator builds a Coordinator with production defaults.
func NewCoordinator(store Store, mailer MailSender) *Coordinator {
	return &Coordinator{
		Store:          store,
		Mailer:         mailer,
		Now:            time.Now,
		Sleep:          defaultSleep,
		Backoff:        BackoffPolicy{}.withDefaults(),
		CommitLeaseTTL: DefaultCommitLeaseTTL,
		Owner:          newToken(),
	}
}

func defaultSleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Send executes the state machine and returns the terminal result.
func (c *Coordinator) Send(ctx context.Context, draftID string) (*Result, error) {
	result, _, err := c.SendWithStats(ctx, draftID)
	return result, err
}

// SendWithStats is Send with per-call retry instrumentation.
func (c *Coordinator) SendWithStats(ctx context.Context, draftID string) (*Result, *CallStats, error) {
	stats := &CallStats{}
	if c.Store == nil || c.Mailer == nil {
		return nil, stats, businessError(CodeStoreFailure, "coordinator is not configured", false, draftID, nil)
	}
	now := c.Now
	if now == nil {
		now = time.Now
	}
	sleep := c.Sleep
	if sleep == nil {
		sleep = defaultSleep
	}
	backoff := c.Backoff.withDefaults()
	leaseTTL := c.CommitLeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultCommitLeaseTTL
	}

	if !strings.HasPrefix(draftID, DraftIDPrefix) {
		return nil, stats, businessError(CodeInvalidDraftID,
			fmt.Sprintf("message id must start with %q", DraftIDPrefix), false, draftID, nil)
	}

	// Step 1: inspect the durable ledger. It is the source of truth for
	// terminal/recovery/in-progress states and is read before the draft itself
	// because a completed send has already deleted the draft.
	rec, err := c.Store.GetLedger(ctx, draftID)
	if err != nil {
		return nil, stats, c.storeError(draftID, err)
	}
	if rec != nil {
		return c.dispatchLedger(ctx, draftID, rec, stats, now, sleep, backoff, leaseTTL)
	}

	// Step 2: load and validate the draft.
	draft, err := c.Store.GetDraft(ctx, draftID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			// The draft may have been committed (and deleted) by a concurrent
			// winner after our step-1 ledger read returned absent. Re-check
			// the ledger so the duplicate request converges on the terminal
			// state instead of surfacing a misleading not-found error.
			if rec2, lerr := c.Store.GetLedger(ctx, draftID); lerr == nil && rec2 != nil {
				return c.dispatchLedger(ctx, draftID, rec2, stats, now, sleep, backoff, leaseTTL)
			}
			return nil, stats, businessError(CodeDraftNotFound,
				"draft does not exist or has already been sent", false, draftID, err)
		}
		return nil, stats, c.storeError(draftID, err)
	}
	if err := validateDraftType(draft, draftID); err != nil {
		return nil, stats, err
	}
	draft.ID = draftID

	// Step 3: atomic claim. This is the linearization point that guarantees a
	// single outbound send for a draft under concurrent submissions.
	token := newToken()
	claim := &LedgerRecord{
		DraftID:    draftID,
		State:      StateClaimed,
		ClaimToken: token,
		Owner:      c.Owner,
		CreatedAt:  now(),
		UpdatedAt:  now(),
	}
	if err := c.Store.InsertClaim(ctx, claim); err != nil {
		if errors.Is(err, ErrClaimExists) {
			// Re-read the winner's record to return the precise terminal state.
			existing, gerr := c.Store.GetLedger(ctx, draftID)
			if gerr == nil && existing != nil {
				return c.dispatchLedger(ctx, draftID, existing, stats, now, sleep, backoff, leaseTTL)
			}
			return nil, stats, businessError(CodeSendInProgress,
				"draft send claim already exists", true, draftID, ErrClaimExists)
		}
		return nil, stats, c.storeError(draftID, err)
	}

	// Step 4: outbound delivery. Only the claim winner reaches here.
	providerID, sendErr := c.Mailer.Send(ctx, draft)
	stats.SESCalls = 1
	if sendErr != nil {
		// An ambiguous outcome (timeout after possible acceptance) must keep
		// the claim: a retry must not send a second copy. A definite failure
		// releases the claim so the user can retry the same draft safely.
		if errors.Is(sendErr, ErrOutcomeUnknown) {
			return nil, stats, businessError(CodeUpstreamSendFailed,
				"mail provider outcome is unknown; the draft remains claimed and will be reconciled",
				false, draftID, sendErr)
		}
		_ = c.Store.DeleteClaim(ctx, draftID, token)
		return nil, stats, businessError(CodeUpstreamSendFailed,
			"mail provider rejected the draft", true, draftID, sendErr)
	}
	if providerID == "" {
		_ = c.Store.DeleteClaim(ctx, draftID, token)
		return nil, stats, businessError(CodeUpstreamSendFailed,
			"mail provider returned an empty message id", true, draftID, nil)
	}

	// Step 5: durably record acceptance and acquire the commit lease in one
	// conditional write. This marker is what makes a later re-submission
	// reconcile without re-sending.
	if err := c.Store.BeginCommit(ctx, draftID, token, providerID, now(), leaseTTL); err != nil {
		// The marker/lease write failed, but the provider accepted the mail.
		// Proceed with the commit using the claim token; the commit transaction
		// itself finalizes the ledger. If it also fails, the outcome is
		// classified as sent-but-not-persisted.
		_ = err
	}

	// Step 6: atomic draft->sent commit with bounded conflict retries.
	return c.commitWithRetries(ctx, draft, providerID, token, false, stats, now, sleep, backoff)
}

// dispatchLedger routes a pre-existing ledger record to the right outcome.
func (c *Coordinator) dispatchLedger(
	ctx context.Context,
	draftID string,
	rec *LedgerRecord,
	stats *CallStats,
	now func() time.Time,
	sleep func(context.Context, time.Duration) bool,
	backoff BackoffPolicy,
	leaseTTL time.Duration,
) (*Result, *CallStats, error) {
	switch rec.State {
	case StateCommitted:
		return &Result{
			DraftID: draftID, MessageID: rec.SentMessageID,
			Status: StatusAlreadyCommitted, Idempotent: true,
		}, stats, nil

	case StateClaimed:
		// The claim winner is still in the outbound phase (or died before the
		// marker). A concurrent submission must not send again.
		return nil, stats, businessError(CodeSendInProgress,
			"draft is already being sent by another request", true, draftID, nil)

	case StateCommitting:
		if rec.LeaseActive(now()) {
			// A live driver holds the commit lease: this is the common
			// concurrent-duplicate case and must be a conflict, not a second
			// commit (which could double-append the thread).
			return nil, stats, businessError(CodeSendInProgress,
				"draft send is being finalized by another request", true, draftID, ErrLeaseHeld).
				withSentID(rec.SentMessageID)
		}
		// Lease released/expired (the original attempt failed or died after
		// the provider accepted): take over and reconcile, reusing the id.
		return c.reconcile(ctx, draftID, rec, stats, now, sleep, backoff, leaseTTL)

	default:
		return nil, stats, businessError(CodeStoreFailure,
			"send ledger is in an unknown state "+string(rec.State), false, draftID, nil)
	}
}

// reconcile completes an attempt whose outbound mail was already accepted and
// whose committing record has no live lease. It never calls the Mailer.
func (c *Coordinator) reconcile(
	ctx context.Context,
	draftID string,
	rec *LedgerRecord,
	stats *CallStats,
	now func() time.Time,
	sleep func(context.Context, time.Duration) bool,
	backoff BackoffPolicy,
	leaseTTL time.Duration,
) (*Result, *CallStats, error) {
	if rec == nil || rec.SentMessageID == "" {
		return nil, stats, businessError(CodeSentButNotPersisted,
			"send ledger is in an incomplete state without a provider message id",
			false, draftID, nil)
	}

	leaseToken := newToken()
	held, err := c.Store.AcquireRecoveryLease(ctx, draftID, leaseToken, now(), leaseTTL)
	if err != nil {
		if errors.Is(err, ErrLeaseHeld) {
			return nil, stats, businessError(CodeSendInProgress,
				"draft send is being finalized by another recovery request", true, draftID, ErrLeaseHeld).
				withSentID(rec.SentMessageID)
		}
		return nil, stats, c.storeError(draftID, err).withSentID(rec.SentMessageID)
	}
	providerID := held.SentMessageID
	if providerID == "" {
		providerID = rec.SentMessageID
	}

	draft, err := c.Store.GetDraft(ctx, draftID)
	if err != nil {
		_ = c.Store.ReleaseCommitLease(ctx, draftID, leaseToken)
		if errors.Is(err, ErrNotFound) {
			return nil, stats, businessError(CodeSentButNotPersisted,
				"mail was sent but the draft is missing; manual reconciliation is required",
				false, draftID, err).withSentID(providerID)
		}
		return nil, stats, c.storeError(draftID, err).withSentID(providerID)
	}
	if verr := validateDraftType(draft, draftID); verr != nil {
		_ = c.Store.ReleaseCommitLease(ctx, draftID, leaseToken)
		return nil, stats, verr.withSentID(providerID)
	}
	draft.ID = draftID

	return c.commitWithRetries(ctx, draft, providerID, leaseToken, true, stats, now, sleep, backoff)
}

// commitWithRetries runs the commit transaction, re-reading the thread
// snapshot before every attempt and backing off on ErrConflict. On terminal
// failure it releases the commit lease so a later submission can reconcile.
func (c *Coordinator) commitWithRetries(
	ctx context.Context,
	draft *Draft,
	providerID string,
	leaseToken string,
	recovered bool,
	stats *CallStats,
	now func() time.Time,
	sleep func(context.Context, time.Duration) bool,
	backoff BackoffPolicy,
) (*Result, *CallStats, error) {
	var lastCommitErr error
	attempts := 0
	defer func() { stats.CommitAttempts = attempts }()

	for attempt := 0; attempt <= backoff.MaxRetries; attempt++ {
		attempts++
		if attempt > 0 {
			w := backoff.waitFor(attempt)
			stats.addWait(w)
			if !sleep(ctx, w) {
				_ = c.Store.ReleaseCommitLease(ctx, draft.ID, leaseToken)
				return nil, stats, businessError(CodeSentButNotPersisted,
					"context canceled while waiting to retry the commit",
					false, draft.ID, ctx.Err()).withSentID(providerID)
			}
		}

		plan := CommitPlan{
			Draft:         draft,
			SentMessageID: providerID,
			Now:           now(),
		}
		if draft.IsReply() {
			snap, err := c.Store.GetThreadSnapshot(ctx, draft.ThreadID)
			if err != nil {
				// A missing/unreadable thread is not an optimistic conflict;
				// retrying with backoff would not help for NotFound.
				lastCommitErr = err
				break
			}
			plan.Thread = *snap
		}

		err := c.Store.Commit(ctx, plan)
		if err == nil {
			status := StatusSent
			if recovered {
				status = StatusRecovered
			}
			return &Result{
				DraftID:         draft.ID,
				MessageID:       providerID,
				Status:          status,
				Recovered:       recovered,
				CommitAttempts:  attempts,
				ConflictRetries: stats.ConflictRetries,
				RetryWaits:      append([]time.Duration(nil), stats.RetryWaits...),
			}, stats, nil
		}
		lastCommitErr = err
		if !errors.Is(err, ErrConflict) {
			break // non-conflict failure: no retry
		}
	}

	// The mail provider already accepted the message at this point, so every
	// failure here is "sent but not persisted" and must not be auto-retried as
	// a send. Release the lease so a fresh Send on the same draft reconciles
	// via the durable committing record.
	_ = c.Store.ReleaseCommitLease(ctx, draft.ID, leaseToken)

	cause := lastCommitErr
	if stats.ConflictRetries >= backoff.MaxRetries && errors.Is(lastCommitErr, ErrConflict) {
		cause = fmt.Errorf("%w: %v", ErrConflictExhausted, lastCommitErr)
	}
	return nil, stats, businessError(CodeSentButNotPersisted,
		fmt.Sprintf("mail %s was accepted but the draft-to-sent commit failed after %d attempt(s)", providerID, attempts),
		false, draft.ID, cause).withSentID(providerID)
}

func validateDraftType(draft *Draft, draftID string) *Error {
	if draft == nil {
		return businessError(CodeDraftNotFound, "draft does not exist", false, draftID, ErrNotFound)
	}
	if draft.Type == "" || draft.Type == "draft" {
		return nil
	}
	if draft.Type == "sent" {
		return businessError(CodeAlreadySent, "message is already a sent email", false, draftID, nil)
	}
	return businessError(CodeDraftNotDraft,
		fmt.Sprintf("message type %q is not a draft", draft.Type), false, draftID, nil)
}

func (c *Coordinator) storeError(draftID string, err error) *Error {
	return businessError(CodeStoreFailure, "storage operation failed: "+err.Error(), true, draftID, err)
}

func (e *Error) withSentID(id string) *Error {
	if id != "" {
		e.SentMessageID = id
	}
	return e
}

// newToken returns a cryptographically random token used to identify a claim
// owner. It falls back to a timestamp-derived value only if the random source
// fails (which effectively never happens).
func newToken() string {
	b := make([]byte, 16)
	if _, err := cryptorand.Read(b); err != nil {
		return fmt.Sprintf("tok-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
