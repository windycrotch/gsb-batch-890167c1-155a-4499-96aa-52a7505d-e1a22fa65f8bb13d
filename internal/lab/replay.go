package lab

import (
	"errors"
	"fmt"
	"net/http"
	"sync"

	"github.com/Balanov/equal/internal/cassette"
)

// Replay terminal states, distinguishable by status code and error body.
const (
	// Exhausted is returned when a request key matched recorded interactions
	// and all of them were already consumed.
	Exhausted = http.StatusTooManyRequests
	// Missing is returned when no recorded interaction matches the request.
	Missing = http.StatusNotFound
)

type replayQueue struct {
	entries []cassette.Entry
	next    int
}

// ReplayHandler serves recorded responses without contacting any upstream.
//
// Consumption is atomic: a recorded response is handed to exactly one caller,
// so concurrent requests for the same key never see the same response twice
// and never lose an available one. A key that matched but ran out reports a
// distinct terminal state (`quota_exhausted`) instead of the miss state, so
// callers can tell "this cassette has no such request" from "this cassette has
// no responses left for this request".
type ReplayHandler struct {
	header       cassette.Header
	entries      []cassette.Entry
	strict       bool
	matchHeaders []string
	maxBody      int64

	mu         sync.Mutex
	byKey      map[string]*replayQueue
	nextStrict int
}

func NewReplay(header cassette.Header, entries []cassette.Entry, strict bool, matchHeaders []string, maxBody int64) *ReplayHandler {
	if maxBody <= 0 {
		maxBody = DefaultMaxBody
	}
	handler := &ReplayHandler{header: header, strict: strict, matchHeaders: matchHeaders, maxBody: maxBody, byKey: make(map[string]*replayQueue)}
	// Failure records are audit trail, not replayable responses. They are kept
	// out of both the per-key queues and the strict global sequence.
	handler.entries = make([]cassette.Entry, 0, len(entries))
	for _, entry := range entries {
		if entry.IsFailure() {
			continue
		}
		handler.entries = append(handler.entries, entry)
		key := cassette.Key(entry.Request, matchHeaders)
		queue := handler.byKey[key]
		if queue == nil {
			queue = &replayQueue{}
			handler.byKey[key] = queue
		}
		queue.entries = append(queue.entries, entry)
	}
	return handler
}

func (h *ReplayHandler) ServeHTTP(w http.ResponseWriter, incoming *http.Request) {
	body, err := readBody(incoming.Body, h.maxBody)
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, "request_body", err)
		return
	}
	request := recordedRequest(incoming, body)
	cassette.RedactRequest(&request, h.header.Redactions)
	key := cassette.Key(request, h.matchHeaders)
	entry, terminal, err := h.consume(key, request)
	switch terminal {
	case replayServed:
	case replayExhausted:
		w.Header().Set("X-Equal-Replay-Exhausted", "1")
		writeError(w, Exhausted, "quota_exhausted", err)
		return
	case replayMissing:
		writeError(w, Missing, "no_matching_interaction", err)
		return
	case replayMismatch:
		writeError(w, http.StatusConflict, "sequence_mismatch", err)
		return
	}
	_ = writeResponse(w, entry.Response, "X-Equal-Replay", entry.ID)
}

type replayTerminal int

const (
	replayServed replayTerminal = iota
	replayMissing
	replayExhausted
	replayMismatch
)

// consume selects the next response for a request key under the handler lock.
// Strict mode advances the global sequence only when a request is actually
// served; a mismatched or exhausted request leaves it untouched.
func (h *ReplayHandler) consume(key string, request cassette.Request) (cassette.Entry, replayTerminal, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.strict {
		if h.nextStrict >= len(h.entries) {
			return cassette.Entry{}, replayExhausted, errors.New("all recorded interactions have been replayed")
		}
		entry := h.entries[h.nextStrict]
		expected := cassette.Key(entry.Request, h.matchHeaders)
		if key != expected {
			return cassette.Entry{}, replayMismatch, fmt.Errorf("expected interaction %d: %s %s", entry.ID, entry.Request.Method, entry.Request.URI)
		}
		h.nextStrict++
		return entry, replayServed, nil
	}
	queue := h.byKey[key]
	if queue == nil {
		return cassette.Entry{}, replayMissing, fmt.Errorf("no recorded response for %s %s", request.Method, request.URI)
	}
	if queue.next >= len(queue.entries) {
		return cassette.Entry{}, replayExhausted, fmt.Errorf("all %d recorded responses for %s %s were already replayed", len(queue.entries), request.Method, request.URI)
	}
	entry := queue.entries[queue.next]
	queue.next++
	return entry, replayServed, nil
}
