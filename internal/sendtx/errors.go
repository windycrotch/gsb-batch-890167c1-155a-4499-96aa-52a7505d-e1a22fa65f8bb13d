// Package sendtx implements the idempotent "draft -> sent" state machine.
//
// The package is storage- and transport-agnostic: the production AWS path
// provides a DynamoDB + SES adapter (see internal/email), while the repeatable
// local acceptance sample uses the in-memory, transactional store and fake
// mailer in this package. Both exercise the exact same orchestration, so the
// guarantees demonstrated by the sample are the guarantees the API runs with.
//
// The linearization points are:
//
//  1. A durable send-ledger claim, inserted with a conditional
//     "attribute_not_exists" write before any outbound mail is sent. Concurrent
//     submissions of the same draft race for the claim; exactly one wins and
//     only the winner calls the mail provider.
//  2. A durable "external_sent" marker carrying the provider message id,
//     written immediately after the provider accepts the mail and before the
//     draft-to-sent commit. If the commit then fails, a later submission
//     reconciles from this marker and reuses the recorded message id instead
//     of sending again.
//  3. A single atomic commit that deletes the draft, puts the sent email,
//     appends the new id to the thread with an optimistic size condition,
//     moves IsThreadLatest to the new mail, and marks the ledger committed.
package sendtx

import (
	"errors"
	"fmt"
)

// DraftIDPrefix is the prefix all draft message ids use (see idutil/generateDraftID).
const DraftIDPrefix = "draft-"

// Code is a stable, machine-readable business error code. The same codes are
// serialized into API error responses so clients and the acceptance harness
// can distinguish terminal outcomes from transient failures.
type Code string

const (
	// CodeInvalidDraftID means the message id does not identify a draft.
	CodeInvalidDraftID Code = "DRAFT_ID_INVALID"
	// CodeDraftNotDraft means the stored item is not a draft.
	CodeDraftNotDraft Code = "DRAFT_NOT_DRAFT"
	// CodeDraftNotFound means no draft and no send ledger exist for the id.
	CodeDraftNotFound Code = "DRAFT_NOT_FOUND"
	// CodeSendInProgress means another request currently owns the send claim.
	CodeSendInProgress Code = "DRAFT_SEND_IN_PROGRESS"
	// CodeAlreadySent means the draft was already fully committed.
	CodeAlreadySent Code = "DRAFT_ALREADY_SENT"
	// CodeSentButNotPersisted means the provider accepted the mail but the
	// local commit did not finish. It is NEVER retryable as a send; a repeated
	// submission reconciles the existing ledger record.
	CodeSentButNotPersisted Code = "SENT_BUT_NOT_PERSISTED"
	// CodeUpstreamSendFailed means the mail provider rejected/failed the send
	// before accepting it; the claim was released and the draft can be retried.
	CodeUpstreamSendFailed Code = "UPSTREAM_SEND_FAILED"
	// CodeStoreFailure means a storage operation failed before/around the commit.
	CodeStoreFailure Code = "STORE_FAILURE"
)

// Sentinel errors returned by Store implementations.
var (
	// ErrNotFound is returned when a stored item does not exist.
	ErrNotFound = errors.New("sendtx: item not found")
	// ErrClaimExists is returned by InsertClaim when a ledger record already exists.
	ErrClaimExists = errors.New("sendtx: send claim already exists")
	// ErrConflict is returned by Commit when the optimistic thread condition
	// failed because a concurrent writer changed the thread.
	ErrConflict = errors.New("sendtx: thread changed concurrently")
	// ErrConflictExhausted wraps the last conflict after all retries are used.
	ErrConflictExhausted = errors.New("sendtx: thread conflict retries exhausted")
	// ErrLeaseHeld is returned when a commit lease is already held by a live driver.
	ErrLeaseHeld = errors.New("sendtx: commit lease held by another attempt")
	// ErrOutcomeUnknown marks a provider failure whose outcome is ambiguous
	// (e.g. a timeout after the provider may have accepted the message).
	ErrOutcomeUnknown = errors.New("sendtx: mail provider outcome unknown")
)

// Error is the classified error returned by the state machine. Every value
// carries a stable Code and an explicit Retryable flag.
type Error struct {
	// Code is the stable business error code.
	Code Code `json:"code"`
	// Message is a human-readable description.
	Message string `json:"message"`
	// Retryable tells a client whether repeating the SEND is safe and useful.
	// It is false for CodeSentButNotPersisted: the mail may already be delivered.
	Retryable bool `json:"retryable"`
	// DraftID is the draft the error relates to.
	DraftID string `json:"draftID,omitempty"`
	// SentMessageID is the provider message id when the mail was accepted.
	SentMessageID string `json:"sentMessageID,omitempty"`
	// Cause is the underlying error, not serialized.
	Cause error `json:"-"`
}

func (e *Error) Error() string {
	if e.SentMessageID != "" {
		return fmt.Sprintf("%s: %s (sentMessageID=%s)", e.Code, e.Message, e.SentMessageID)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Unwrap exposes the underlying cause for errors.Is/As.
func (e *Error) Unwrap() error { return e.Cause }

// HTTPStatus maps the business code to an API Gateway HTTP status. All
// draft-state problems are identifiable 4xx responses, never a bare 500.
func (e *Error) HTTPStatus() int {
	switch e.Code {
	case CodeInvalidDraftID, CodeDraftNotDraft:
		return 400
	case CodeDraftNotFound:
		return 404
	case CodeSendInProgress, CodeAlreadySent, CodeSentButNotPersisted:
		return 409
	case CodeUpstreamSendFailed:
		return 502
	case CodeStoreFailure:
		return 503
	default:
		return 500
	}
}

// IsConflict reports whether err is a conflict-class outcome (concurrent claim
// loser or optimistic thread conflict).
func IsConflict(err error) bool {
	var be *Error
	if errors.As(err, &be) {
		switch be.Code {
		case CodeSendInProgress, CodeAlreadySent:
			return true
		case CodeSentButNotPersisted:
			return errors.Is(be.Cause, ErrConflictExhausted)
		}
	}
	return errors.Is(err, ErrConflict) || errors.Is(err, ErrClaimExists) || errors.Is(err, ErrLeaseHeld)
}

// AsBusinessError returns the *Error classification if err is one.
func AsBusinessError(err error) (*Error, bool) {
	var be *Error
	if errors.As(err, &be) {
		return be, true
	}
	return nil, false
}

// IsRetryable reports whether the error is marked retryable. A nil error is
// not retryable.
func IsRetryable(err error) bool {
	var be *Error
	if errors.As(err, &be) {
		return be.Retryable
	}
	return err != nil
}

func businessError(code Code, message string, retryable bool, draftID string, cause error) *Error {
	return &Error{
		Code:      code,
		Message:   message,
		Retryable: retryable,
		DraftID:   draftID,
		Cause:     cause,
	}
}
