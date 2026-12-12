package sendtx

import "time"

// Send status values returned in Result.Status.
const (
	// StatusSent is a normal first-time send that committed.
	StatusSent = "sent"
	// StatusRecovered is a re-submission that completed a previously
	// external-sent but uncommitted attempt, reusing the provider message id.
	StatusRecovered = "recovered"
	// StatusAlreadyCommitted is an idempotent replay of a fully completed send.
	StatusAlreadyCommitted = "already_committed"
)

// LedgerState is the state of the durable send ledger record.
type LedgerState string

const (
	// StateClaimed means the draft claim exists and the winner is (or was)
	// about to call the mail provider.
	StateClaimed LedgerState = "claimed"
	// StateCommitting means the provider accepted the mail, the provider
	// message id is recorded, and a commit driver holds the commit lease.
	// A new submission either observes the live lease and gets a conflict,
	// or (after lease release/expiry) takes over and reconciles.
	StateCommitting LedgerState = "committing"
	// StateCommitted means the draft is deleted, the sent mail and thread are
	// stored, and the transition reached its single terminal state.
	StateCommitted LedgerState = "committed"
)

// DefaultCommitLeaseTTL is how long a commit driver's lease stays valid. It
// exceeds the bounded conflict-retry window (3 * 50ms plus storage calls).
const DefaultCommitLeaseTTL = 10 * time.Second

// LedgerKey returns the table key of the send ledger for a draft. The prefix
// keeps ledger items disjoint from email/thread MessageIDs and out of the
// TypeYearMonth GSIs used by mail lists.
func LedgerKey(draftID string) string {
	return "sendledger#" + draftID
}

// Draft is the storage-agnostic projection of a draft email needed to send it.
type Draft struct {
	ID         string
	Type       string // "draft", "sent", ...; empty is accepted as draft
	ThreadID   string
	InReplyTo  string
	References string
	Subject    string
	From       []string
	To         []string
	Cc         []string
	Bcc        []string
	ReplyTo    []string
	Text       string
	HTML       string
}

// IsReply reports whether the draft is a thread reply (needs thread mutation).
func (d *Draft) IsReply() bool { return d.ThreadID != "" && d.InReplyTo != "" }

// LedgerRecord is the durable idempotency record for one draft.
type LedgerRecord struct {
	DraftID       string
	State         LedgerState
	ClaimToken    string
	Owner         string
	SentMessageID string
	// CommitToken identifies the current commit-lease holder (the original
	// claim token for the first attempt, a fresh token for recovery).
	CommitToken string
	// LeaseUntil is the expiry of the commit lease. Zero means no lease held.
	LeaseUntil time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// LeaseActive reports whether a commit lease is currently held at now.
func (r *LedgerRecord) LeaseActive(now time.Time) bool {
	return r.CommitToken != "" && r.LeaseUntil.After(now)
}

// ThreadSnapshot is the strongly-consistent thread state read before a commit.
type ThreadSnapshot struct {
	ID       string
	EmailIDs []string
	DraftID  string
}

// CommitPlan is the single atomic "draft -> sent" transition. A Store
// implementation must apply all mutations atomically and return ErrConflict
// (without applying anything) when the optimistic thread condition fails.
type CommitPlan struct {
	Draft         *Draft
	SentMessageID string
	Now           time.Time
	// Thread is the snapshot read for this attempt.
	Thread ThreadSnapshot
}

// HasThread reports whether the commit must mutate the thread.
func (p CommitPlan) HasThread() bool { return p.Draft != nil && p.Draft.IsReply() }

// Result is the successful outcome of Send.
type Result struct {
	DraftID   string `json:"draftID"`
	MessageID string `json:"messageID"`
	// Status is one of StatusSent, StatusRecovered, StatusAlreadyCommitted.
	Status string `json:"status"`
	// Idempotent is true when no new outbound mail was produced by this call.
	Idempotent bool `json:"idempotent"`
	// Recovered is true when the call completed an earlier interrupted attempt.
	Recovered bool `json:"recovered"`

	// CommitAttempts is the number of commit transactions attempted (>=1).
	CommitAttempts int `json:"commitAttempts"`
	// ConflictRetries is the number of conflict-driven retries (0..MaxRetries).
	ConflictRetries int `json:"conflictRetries"`
	// RetryWaits are the backoff durations before each conflict retry.
	RetryWaits []time.Duration `json:"-"`
}

// CallStats carries retry instrumentation even when Send returns an error.
type CallStats struct {
	CommitAttempts  int
	ConflictRetries int
	RetryWaits      []time.Duration
	// SESCalls is 1 for a first attempt that reached the provider, 0 for
	// reconciliation and for claim losers.
	SESCalls int
}

func (s *CallStats) addWait(d time.Duration) {
	s.ConflictRetries++
	s.RetryWaits = append(s.RetryWaits, d)
}
