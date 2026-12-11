// RTMP callback

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const JWT_EXPIRATION_TIME_SECONDS = 120

// Default time budget for a publish authorization request (start event).
// When the callback server does not answer within this budget, the publish
// request is rejected and the channel reservation is released.
const CALLBACK_DEFAULT_TIMEOUT_MS = 5000

// Hard upper bound for the authorization budget. A start request is never
// allowed to hang for longer than this, no matter how the server is configured.
const CALLBACK_MAX_TIMEOUT_MS = 5000

// Builds the HTTP client used to send callback events.
// Every request carries its own context deadline, so the client timeout
// is only a last-resort safety net against a completely stuck transport.
func createCallbackHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = CALLBACK_MAX_TIMEOUT_MS * time.Millisecond
	}

	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			// Callback events are rare control messages, and the callback
			// service may restart or flap. Reusing idle connections would make
			// the first event after a flap fail on a half-open socket, so each
			// event gets a fresh connection. The decision latency budget is
			// large enough for the extra handshake.
			DisableKeepAlives: true,
			DialContext: (&net.Dialer{
				Timeout:   3 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			ForceAttemptHTTP2:     true,
			TLSHandshakeTimeout:   3 * time.Second,
			ResponseHeaderTimeout: timeout,
			ExpectContinueTimeout: 1 * time.Second,
		},
	}
}

// Shared client used when the server does not provide one (unit tests, or
// sessions created outside of a fully initialized server).
var defaultCallbackHTTPClient = createCallbackHTTPClient(CALLBACK_MAX_TIMEOUT_MS * time.Millisecond)

// Returns the authorization timeout configured for the callback service.
// The value is read from CALLBACK_TIMEOUT_MS and clamped to the hard limit.
func getCallbackTimeoutFromEnv() time.Duration {
	timeoutMs := CALLBACK_DEFAULT_TIMEOUT_MS

	if raw := os.Getenv("CALLBACK_TIMEOUT_MS"); raw != "" {
		if n, e := strconv.Atoi(raw); e == nil && n > 0 {
			timeoutMs = n
		}
	}

	if timeoutMs > CALLBACK_MAX_TIMEOUT_MS {
		timeoutMs = CALLBACK_MAX_TIMEOUT_MS
	}

	return time.Duration(timeoutMs) * time.Millisecond
}

// Returns the timeout to apply to a single authorization request
func (s *RTMPSession) callbackBudget() time.Duration {
	if s.server != nil && s.server.callbackTimeout > 0 {
		return s.server.callbackTimeout
	}
	return getCallbackTimeoutFromEnv()
}

// Returns the HTTP client to use for callback requests
func (s *RTMPSession) callbackHTTPClient() *http.Client {
	if s.server != nil && s.server.callbackClient != nil {
		return s.server.callbackClient
	}
	return defaultCallbackHTTPClient
}

// Sends an event to the callback URL
// ctx - Request context (carries the timeout budget)
// callbackURL - Destination URL
// tokenB64 - Signed event token
// Returns the HTTP response, or an error
func (s *RTMPSession) postCallbackEvent(ctx context.Context, callbackURL string, tokenB64 string) (*http.Response, error) {
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, nil)

	if e != nil {
		return nil, e
	}

	req.Header.Set("rtmp-event", tokenB64)

	return s.callbackHTTPClient().Do(req)
}

// Reads and closes a callback response body, allowing the connection to be reused
func closeCallbackResponse(res *http.Response) {
	if res == nil || res.Body == nil {
		return
	}

	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
	_ = res.Body.Close()
}

// Sends the start event and waits for the authorization decision.
// Returns:
//   - accepted - True only if the callback returned 200 with a non-empty stream-id
//     (or if no callback is configured)
//   - streamId - The stream ID provided by the callback server
//
// The request is bounded by callbackBudget, so it can never hang forever.
func (s *RTMPSession) SendStartCallback() (bool, string) {
	CALLBACK_URL := os.Getenv("CALLBACK_URL")

	if CALLBACK_URL == "" {
		return true, "" // No callback
	}

	LogDebugSession(s.id, s.ip, "POST "+CALLBACK_URL+" | Event: START | Channel: "+s.channel)

	var subject = os.Getenv("CUSTOM_JWT_SUBJECT")

	if subject == "" {
		subject = "rtmp_event"
	}

	exp := time.Now().Unix() + JWT_EXPIRATION_TIME_SECONDS
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":       subject,
		"event":     "start",
		"channel":   s.channel,
		"key":       s.key,
		"client_ip": s.ip,
		"rtmp_host": s.server.host,
		"rtmp_port": s.server.port,
		"exp":       exp,
	})

	tokenB64, e := token.SignedString([]byte(os.Getenv("JWT_SECRET")))

	if e != nil {
		LogError(e)
		return false, ""
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.callbackBudget())
	defer cancel()

	startTime := time.Now()

	res, e := s.postCallbackEvent(ctx, CALLBACK_URL, tokenB64)

	elapsed := time.Since(startTime)

	if e != nil {
		LogErrorMessage(fmt.Sprintf("[CALLBACK] START '%s' failed after %d ms: %s", s.channel, elapsed.Milliseconds(), e.Error()))
		return false, ""
	}

	defer closeCallbackResponse(res)

	if res.StatusCode != http.StatusOK {
		LogDebugSession(s.id, s.ip, "Callback request ended with status code: "+fmt.Sprint(res.StatusCode))
		return false, ""
	}

	streamId := strings.TrimSpace(res.Header.Get("stream-id"))

	if streamId == "" {
		LogErrorMessage(fmt.Sprintf("[CALLBACK] START '%s' rejected: missing stream-id header", s.channel))
		return false, ""
	}

	LogDebugSession(s.id, s.ip, fmt.Sprintf("Stream ID: %s (authorization took %d ms)", streamId, elapsed.Milliseconds()))

	return true, streamId
}

// Sends the stop event for a publishing session.
// The event is only sent once the stream has really ended, and the caller
// sends it asynchronously so a slow callback never blocks a connection close.
// Returns true if the callback acknowledged the event.
func (s *RTMPSession) SendStopCallback(channel string, key string, streamId string) bool {
	CALLBACK_URL := os.Getenv("CALLBACK_URL")

	if CALLBACK_URL == "" {
		return true // No callback
	}

	LogDebugSession(s.id, s.ip, "POST "+CALLBACK_URL+" | Event: STOP | Channel: "+channel)

	var subject = os.Getenv("CUSTOM_JWT_SUBJECT")

	if subject == "" {
		subject = "rtmp_event"
	}

	exp := time.Now().Unix() + JWT_EXPIRATION_TIME_SECONDS
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":       subject,
		"event":     "stop",
		"channel":   channel,
		"key":       key,
		"stream_id": streamId,
		"client_ip": s.ip,
		"exp":       exp,
	})

	tokenB64, e := token.SignedString([]byte(os.Getenv("JWT_SECRET")))

	if e != nil {
		LogError(e)
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.callbackBudget())
	defer cancel()

	res, e := s.postCallbackEvent(ctx, CALLBACK_URL, tokenB64)

	if e != nil {
		LogErrorMessage(fmt.Sprintf("[CALLBACK] STOP '%s' failed: %s", channel, e.Error()))
		return false
	}

	defer closeCallbackResponse(res)

	if res.StatusCode != http.StatusOK {
		LogDebugSession(s.id, s.ip, "Callback request ended with status code: "+fmt.Sprint(res.StatusCode))
		return false
	}

	return true
}
