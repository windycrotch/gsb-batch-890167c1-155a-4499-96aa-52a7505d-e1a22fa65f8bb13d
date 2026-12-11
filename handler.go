package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
)

// AudioStreamer abstracts the transcoding backend so handlers can be tested
// without spawning real processes.
type AudioStreamer interface {
	Stream(ctx context.Context, url string) (*StreamResult, error)
}

// defaultSessionManager backs the package-level NewStreamHandler constructor
// so existing call sites keep working while gaining the concurrency limit,
// lifecycle tracking and reaping guarantees.
var defaultStreamSessions = NewSessionManager(defaultMaxStreams)

// NewStreamHandler creates an HTTP handler for streaming audio, using the
// package-default session manager and its configured concurrency limit.
func NewStreamHandler(ytdlp *YtDlp) http.HandlerFunc {
	return NewStreamHandlerWithManager(ytdlp, defaultStreamSessions)
}

// NewStreamHandlerWithManager creates a streaming handler bound to an
// explicit SessionManager, which enforces the concurrent-session limit and
// coordinates process reaping during shutdown.
func NewStreamHandlerWithManager(streamer AudioStreamer, sessions *SessionManager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Log incoming request details for debugging
		log.Printf("Request: %s %s", r.Method, r.URL.String())
		if rangeHeader := r.Header.Get("Range"); rangeHeader != "" {
			log.Printf("Range header: %s", rangeHeader)
		}

		// Allow HEAD requests for probing
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		rawURL := r.URL.Query().Get("url")
		if rawURL == "" {
			http.Error(w, "Missing 'url' query parameter", http.StatusBadRequest)
			return
		}

		// Basic URL validation
		parsedURL, err := url.Parse(rawURL)
		if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") {
			http.Error(w, "Invalid URL", http.StatusBadRequest)
			return
		}

		// Reserve a concurrency slot before any transcoding process starts.
		// Rejections are immediate: the request never queues or spawns work.
		session, err := sessions.Acquire(r.Context())
		if err != nil {
			switch {
			case errors.Is(err, ErrStreamLimitExceeded):
				w.Header().Set("Retry-After", "1")
				http.Error(w, "Too many concurrent streams, retry later", http.StatusServiceUnavailable)
			case errors.Is(err, ErrServerShuttingDown):
				http.Error(w, "Server is shutting down", http.StatusServiceUnavailable)
			default:
				http.Error(w, "Failed to start stream", http.StatusInternalServerError)
			}
			return
		}
		// Release frees the slot and, once the stream is attached, reaps its
		// processes. Safe against repeated/concurrent invocation.
		defer session.Release()

		log.Printf("Streaming: %s", rawURL)

		result, err := streamer.Stream(session.Context(), rawURL)
		if err != nil {
			log.Printf("Failed to start stream: %v", err)
			http.Error(w, "Failed to start stream", http.StatusInternalServerError)
			return
		}
		session.Attach(result)

		// Set headers for audio streaming
		w.Header().Set("Content-Type", "audio/mpeg")
		w.Header().Set("Accept-Ranges", "none")
		w.Header().Set("Cache-Control", "no-cache, no-store")

		// For HEAD requests, just return headers
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}

		// Flush headers immediately so clients do not wait for the first
		// audio bytes to learn that their request was accepted.
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}

		// Stream the audio to the response. When the client disconnects the
		// request context is cancelled; the deferred Release reaps the
		// transcoding processes within the configured timeout.
		written, err := io.Copy(w, result.Stdout)
		if err != nil {
			log.Printf("Stream interrupted after %d bytes: %v", written, err)
			return
		}

		log.Printf("Stream completed: %d bytes", written)
	}
}
