// Package guiserver implements the session-oriented HTTP/WebSocket control
// plane for Netiscope.
//
// Every POST /api/control/start creates an isolated diagnostic Session with a
// unique ID and a per-session ordered event stream. A Manager guarantees that
// at most one session is running at a time: starting a new session first
// cancels the previous one and waits for it to reach a terminal state. All
// WebSocket messages carry the session ID and a per-session monotonic
// sequence number so that results from different sessions can never be
// confused, even when several pages are connected at once.
package guiserver

import (
	"github.com/robert-kisteleki/netiscope/checks"
)

// Wire message types. Every WebSocket frame is a Message JSON object; the
// embedded checks.ResultItem keeps the original result fields
// (check/level/mnemonic/details/timestamp) for backward compatibility.
const (
	// MessageSessionStart marks the first event of a session.
	MessageSessionStart = "session_start"
	// MessageResult carries one check finding.
	MessageResult = "result"
	// MessageSessionEnd is the explicit terminal event of a session.
	MessageSessionEnd = "session_end"
)

// Session statuses.
const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusStopped   = "stopped"
	StatusFailed    = "failed"
)

// Terminal reasons.
const (
	ReasonUserStop    = "user_stop"
	ReasonTakeover    = "takeover"
	ReasonRunnerError = "runner_error"
)

// Message is the JSON envelope pushed to every WebSocket connection.
type Message struct {
	// Type is one of the Message* constants.
	Type string `json:"type"`
	// SessionID identifies the diagnostic session this event belongs to.
	SessionID string `json:"session_id"`
	// Seq is the per-session monotonic sequence number, starting at 1.
	Seq uint64 `json:"seq"`

	// Embedded original finding fields (promoted JSON tags).
	checks.ResultItem

	// SessionStart / SessionEnd metadata.
	Checks []string `json:"checks,omitempty"`
	Status string   `json:"status,omitempty"`
	Reason string   `json:"reason,omitempty"`
	// Counts holds per-log-level totals for the whole session.
	Counts map[string]int `json:"counts,omitempty"`
	// ResultCount is the number of findings emitted by the session.
	ResultCount int `json:"result_count,omitempty"`
	// DurationMS is the session runtime in milliseconds (end event only).
	DurationMS int64 `json:"duration_ms,omitempty"`
}

// LevelNames maps checks.LogLevelType values to their short names used in
// the Counts summary.
var LevelNames = map[checks.LogLevelType]string{
	checks.LogLevelDetail:  "detail",
	checks.LogLevelInfo:    "info",
	checks.LogLevelWarning: "warning",
	checks.LogLevelError:   "error",
	checks.LogLevelFatal:   "fatal",
	checks.LogLevelTodo:    "todo",
	checks.LogLevelAdmin:   "admin",
}
