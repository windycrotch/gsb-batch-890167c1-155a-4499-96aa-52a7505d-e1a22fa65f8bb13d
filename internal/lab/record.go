package lab

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/Balanov/equal/internal/cassette"
)

type RecordOptions struct {
	Target     *url.URL
	Cassette   *cassette.Recorder
	Redactions []string
	Client     *http.Client
	MaxBody    int64
	// Logf receives cassette write failures that happen after the live
	// response has already been delivered and therefore cannot change it.
	Logf func(format string, args ...any)
}

// RecordHandler proxies traffic to the upstream and stores completed
// interactions. Interrupted attempts - upstream timeout, upstream error, or a
// client that goes away before the response is written - are stored as
// separate failure records. They never consume an interaction number, so a
// cassette can be resumed without gaps in the interaction sequence.
type RecordHandler struct {
	target     *url.URL
	cassette   *cassette.Recorder
	redactions []string
	client     *http.Client
	maxBody    int64
	logf       func(string, ...any)
}

func NewRecord(options RecordOptions) *RecordHandler {
	if options.Client == nil {
		options.Client = HTTPClient(30 * time.Second)
	}
	if options.MaxBody <= 0 {
		options.MaxBody = DefaultMaxBody
	}
	logf := options.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &RecordHandler{target: options.Target, cassette: options.Cassette, redactions: options.Redactions, client: options.Client, maxBody: options.MaxBody, logf: logf}
}

func (h *RecordHandler) ServeHTTP(w http.ResponseWriter, incoming *http.Request) {
	started := time.Now()
	requestBody, err := readBody(incoming.Body, h.maxBody)
	if err != nil {
		if errors.Is(err, ErrBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "request_body", err)
			return
		}
		h.writeFailure(incoming, nil, cassette.FailureClientDisconnect, fmt.Errorf("read request body: %w", err), time.Since(started))
		writeError(w, http.StatusBadRequest, "request_body", err)
		return
	}
	upstream, err := outgoingRequest(incoming, h.target, requestBody)
	if err != nil {
		writeError(w, http.StatusBadRequest, "request", err)
		return
	}
	if clientIP := clientIP(incoming); clientIP != "" {
		upstream.Header.Add("X-Forwarded-For", clientIP)
	}
	response, err := h.client.Do(upstream)
	if err != nil {
		h.writeFailure(incoming, requestBody, classifyInterruption(err, incoming.Context()), err, time.Since(started))
		writeError(w, http.StatusBadGateway, "upstream", err)
		return
	}
	responseBody, err := readBody(response.Body, h.maxBody)
	if err != nil {
		kind := classifyInterruption(err, incoming.Context())
		if errors.Is(err, ErrBodyTooLarge) {
			kind = cassette.FailureUpstreamError
		}
		h.writeFailure(incoming, requestBody, kind, fmt.Errorf("read upstream response: %w", err), time.Since(started))
		writeError(w, http.StatusBadGateway, "response_body", err)
		return
	}
	liveResponse := recordedResponse(response.StatusCode, response.Header, responseBody)

	// A 5xx answer is an upstream error status: keep it as an operator-visible
	// failure record, not as a replayable interaction. 4xx answers are ordinary
	// observed behavior and stay replayable.
	if response.StatusCode >= 500 {
		h.writeFailure(incoming, requestBody, cassette.FailureUpstreamError, fmt.Errorf("upstream returned status %d", response.StatusCode), time.Since(started))
		_ = writeResponse(w, liveResponse, "X-Equal-Record", "failure")
		return
	}
	// A caller that disappeared before the response was written out never saw
	// the exchange complete; record that as a failure instead of an interaction.
	if err := incoming.Context().Err(); err != nil {
		h.writeFailure(incoming, requestBody, cassette.FailureClientDisconnect, fmt.Errorf("client disconnected before response: %w", err), time.Since(started))
		return
	}
	// Stage the cassette copy before writing: the interaction is committed only
	// after the response has actually reached the client.
	storedRequest := recordedRequest(incoming, requestBody)
	cassette.RedactRequest(&storedRequest, h.redactions)
	storedResponse := recordedResponse(response.StatusCode, response.Header, responseBody)
	cassette.RedactResponse(&storedResponse, h.redactions)
	entry := cassette.Entry{Request: storedRequest, Response: storedResponse, DurationMS: time.Since(started).Milliseconds()}
	if err := writeResponse(w, liveResponse, "X-Equal-Record", "captured"); err != nil {
		// The client went away mid-write. The attempt is auditable as a failure
		// and does not consume an interaction number.
		h.writeFailure(incoming, requestBody, cassette.FailureClientDisconnect, fmt.Errorf("write response: %w", err), time.Since(started))
		return
	}
	// Committing last means a completed interaction number always corresponds to
	// a response the caller received.
	if _, err := h.cassette.Append(entry); err != nil {
		// The response is already on the wire, so the caller cannot be told.
		// Surface it to the operator instead of silently losing the capture.
		h.logf("equal: record interaction: %v", err)
	}
}

// writeFailure stores an audit record for an interrupted attempt. Failure and
// interaction numbering are independent, so later successes keep a contiguous
// interaction sequence.
func (h *RecordHandler) writeFailure(incoming *http.Request, body []byte, kind string, cause error, elapsed time.Duration) {
	request := recordedRequest(incoming, body)
	cassette.RedactRequest(&request, h.redactions)
	entry := cassette.Entry{
		Outcome:    cassette.OutcomeFailure,
		Request:    request,
		Error:      &cassette.Failure{Kind: kind, Detail: failureDetail(cause, h.redactions)},
		DurationMS: elapsed.Milliseconds(),
	}
	if _, err := h.cassette.AppendFailure(entry); err != nil {
		h.logf("equal: record failure %s: %v", kind, err)
	}
}

// failureDetail renders a transport error without leaking credentials. Go's
// http.Client wraps failures in *url.Error, whose message contains the full
// upstream URL including its query string; that query may carry a token. The
// URL is kept for diagnosis but queries named like credentials are masked, so
// the stored detail stays useful without becoming a secret.
func failureDetail(err error, redactions []string) string {
	if err == nil {
		return ""
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.Err != nil {
		sanitized := scrubURL(urlErr.URL, redactions)
		return fmt.Sprintf("%s %q: %s", urlErr.Op, sanitized, scrubQuerySecrets(urlErr.Err.Error(), redactions))
	}
	return scrubQuerySecrets(err.Error(), redactions)
}

func scrubURL(raw string, redactions []string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return scrubQuerySecrets(raw, redactions)
	}
	if parsed.RawQuery != "" {
		parsed.RawQuery = scrubQueryValues(parsed.RawQuery, redactions)
	}
	return parsed.String()
}

func scrubQueryValues(rawQuery string, redactions []string) string {
	set := make(map[string]bool, len(redactions))
	for _, name := range redactions {
		set[strings.ToLower(name)] = true
	}
	query, err := url.ParseQuery(rawQuery)
	if err != nil {
		return scrubQuerySecrets(rawQuery, redactions)
	}
	for key := range query {
		if set[strings.ToLower(key)] {
			query.Set(key, cassette.Redacted)
		}
	}
	return query.Encode()
}

var queryParameter = regexp.MustCompile(`([?&;])([^=&;\s]+)=([^&\s]*)`)

func scrubQuerySecrets(detail string, redactions []string) string {
	names := make(map[string]bool, len(redactions))
	for _, name := range redactions {
		names[strings.ToLower(name)] = true
	}
	if len(names) == 0 {
		return detail
	}
	return queryParameter.ReplaceAllStringFunc(detail, func(match string) string {
		parts := queryParameter.FindStringSubmatch(match)
		if len(parts) != 4 || !names[strings.ToLower(parts[2])] {
			return match
		}
		return parts[1] + parts[2] + "=" + cassette.Redacted
	})
}

// classifyInterruption maps a transport error to one of the recorded failure
// kinds. A canceled incoming request means the client disconnected; a deadline
// or other timeout means the upstream did not answer in time; everything else
// is an upstream error.
func classifyInterruption(err error, incoming context.Context) string {
	if incoming != nil && incoming.Err() != nil {
		return cassette.FailureClientDisconnect
	}
	if isTimeout(err) {
		return cassette.FailureUpstreamTimeout
	}
	return cassette.FailureUpstreamError
}

func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func Listen(address string) (net.Listener, error) {
	return net.Listen("tcp", address)
}
