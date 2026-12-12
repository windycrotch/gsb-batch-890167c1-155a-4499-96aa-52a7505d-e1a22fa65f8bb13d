package cassette

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"unicode/utf8"
)

const (
	Format   = "equal/v1"
	Redacted = "[REDACTED]"
)

// OutcomeFailure marks a record as an interrupted attempt rather than a
// completed interaction. Failure records carry no interaction number and are
// never served by replay.
const OutcomeFailure = "failure"

// Failure kinds recorded for interrupted capture attempts.
const (
	FailureUpstreamTimeout  = "upstream_timeout"
	FailureUpstreamError    = "upstream_error"
	FailureClientDisconnect = "client_disconnect"
)

type Header struct {
	Format     string   `json:"format"`
	CreatedAt  string   `json:"created_at"`
	Target     string   `json:"target"`
	Redactions []string `json:"redactions,omitempty"`
}

type Request struct {
	Method       string      `json:"method"`
	URI          string      `json:"uri"`
	Headers      http.Header `json:"headers,omitempty"`
	Body         string      `json:"body,omitempty"`
	BodyEncoding string      `json:"body_encoding,omitempty"`
}

type Response struct {
	Status       int         `json:"status"`
	Headers      http.Header `json:"headers,omitempty"`
	Body         string      `json:"body,omitempty"`
	BodyEncoding string      `json:"body_encoding,omitempty"`
}

// Failure explains why an captured attempt did not produce a replayable
// interaction. It is an audit record, not a response.
type Failure struct {
	Kind   string `json:"kind"`
	Detail string `json:"detail"`
}

// Entry is either a completed interaction (ID, Request, Response) or a failed
// attempt (FailureID, Outcome=failure, Request, Error). Success and failure
// numbering are independent: a failed attempt never consumes an interaction
// number, so successful interactions keep a contiguous sequence that can be
// resumed.
type Entry struct {
	ID         uint64   `json:"id,omitempty"`
	FailureID  uint64   `json:"failure_id,omitempty"`
	Outcome    string   `json:"outcome,omitempty"`
	Request    Request  `json:"request"`
	Response   Response `json:"response"`
	Error      *Failure `json:"error,omitempty"`
	DurationMS int64    `json:"duration_ms,omitempty"`
}

func (e Entry) IsFailure() bool { return e.Outcome == OutcomeFailure }

// OrderID returns the identifier used for stable ordering and provenance.
func (e Entry) OrderID() uint64 {
	if e.IsFailure() {
		return e.FailureID
	}
	return e.ID
}

// Interactions returns only completed, replayable interactions. Failure
// records are audit trail and never participate in replay, verification, or
// export.
func Interactions(entries []Entry) []Entry {
	interactions := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsFailure() {
			interactions = append(interactions, entry)
		}
	}
	return interactions
}

// Failures returns only the interrupted-attempt records.
func Failures(entries []Entry) []Entry {
	failures := make([]Entry, 0)
	for _, entry := range entries {
		if entry.IsFailure() {
			failures = append(failures, entry)
		}
	}
	return failures
}

// InteractionCounts reports completed interactions and failed attempts.
func InteractionCounts(entries []Entry) (interactions, failures int) {
	for _, entry := range entries {
		if entry.IsFailure() {
			failures++
		} else {
			interactions++
		}
	}
	return interactions, failures
}

// MarshalJSON omits the response object for failure records so the cassette
// never presents a fabricated status for an attempt that never completed.
func (e Entry) MarshalJSON() ([]byte, error) {
	if !e.IsFailure() {
		type plain Entry
		value := plain(e)
		value.FailureID = 0
		value.Outcome = ""
		value.Error = nil
		return json.Marshal(value)
	}
	type failureRecord struct {
		FailureID  uint64   `json:"failure_id"`
		Outcome    string   `json:"outcome"`
		Request    Request  `json:"request"`
		Error      *Failure `json:"error"`
		DurationMS int64    `json:"duration_ms,omitempty"`
	}
	return json.Marshal(failureRecord{FailureID: e.FailureID, Outcome: OutcomeFailure, Request: e.Request, Error: e.Error, DurationMS: e.DurationMS})
}

func SetBody(data []byte) (string, string) {
	if len(data) == 0 {
		return "", ""
	}
	if utf8.Valid(data) {
		return string(data), "utf8"
	}
	return base64.StdEncoding.EncodeToString(data), "base64"
}

func BodyBytes(body, encoding string) ([]byte, error) {
	switch encoding {
	case "", "utf8":
		return []byte(body), nil
	case "base64":
		data, err := base64.StdEncoding.DecodeString(body)
		if err != nil {
			return nil, fmt.Errorf("invalid base64 body: %w", err)
		}
		return data, nil
	default:
		return nil, fmt.Errorf("unknown body encoding %q", encoding)
	}
}

func (r Request) Bytes() ([]byte, error)  { return BodyBytes(r.Body, r.BodyEncoding) }
func (r Response) Bytes() ([]byte, error) { return BodyBytes(r.Body, r.BodyEncoding) }
