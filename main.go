package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

const (
	defaultPort       = "8080"
	defaultYtDlpPath  = "yt-dlp"
	defaultFFmpegPath = "ffmpeg"
	defaultMaxStreams = 4

	// shutdownTimeout is the total budget for stopping the whole server.
	shutdownTimeout = 5 * time.Second
	// sessionShutdownTimeout bounds termination of active streaming sessions;
	// each session's own processes are reaped within processReapTimeout.
	sessionShutdownTimeout = 2 * time.Second
)

// App wires the HTTP server and the streaming session lifecycle.
type App struct {
	server   *http.Server
	sessions *SessionManager
}

// NewApp constructs the application with the given configuration.
func NewApp(addr, ytdlpPath, ffmpegPath string, maxStreams int) *App {
	sessions := NewSessionManager(maxStreams)
	streamer := &YtDlp{Path: ytdlpPath, FFmpeg: ffmpegPath}

	mux := http.NewServeMux()
	mux.HandleFunc("/stream", NewStreamHandlerWithManager(streamer, sessions))
	mux.HandleFunc("/health", sessions.HealthHandler)

	server := &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 0, // No timeout for streaming responses
	}

	return &App{
		server:   server,
		sessions: sessions,
	}
}

// ListenAndServe starts the HTTP server. It returns http.ErrServerClosed on a
// graceful shutdown.
func (a *App) ListenAndServe() error {
	log.Printf("Starting server on %s", a.server.Addr)
	return a.server.ListenAndServe()
}

// Serve starts the HTTP server on an existing listener.
func (a *App) Serve(l net.Listener) error {
	log.Printf("Starting server on %s", l.Addr())
	return a.server.Serve(l)
}

// Shutdown stops accepting new sessions first (so /health reflects the
// shutdown immediately and in-flight requests get explicit rejections),
// terminates every active streaming session within its reap budget, then
// drains the HTTP server, all within shutdownTimeout. It is idempotent.
func (a *App) Shutdown() error {
	log.Println("Shutting down...")
	a.sessions.BeginShutdown()

	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	sessionErr := a.sessions.ShutdownAll(sessionShutdownTimeout)
	if sessionErr != nil {
		log.Printf("Warning: not all sessions stopped within %v: %v", sessionShutdownTimeout, sessionErr)
	}

	if err := a.server.Shutdown(ctx); err != nil {
		return err
	}
	log.Println("Server stopped")
	return nil
}

// HealthHandler is retained as a package-level symbol for backward
// compatibility. The production wiring uses SessionManager.HealthHandler,
// which reports 503 while shutting down; this default handler always reports
// a healthy state for a standalone, never-shutting manager.
func HealthHandler(w http.ResponseWriter, r *http.Request) {
	defaultHealth.HealthHandler(w, r)
}

var defaultHealth = NewSessionManager(0)

// HealthHandler reports readiness to accept new streaming sessions.
func (m *SessionManager) HealthHandler(w http.ResponseWriter, r *http.Request) {
	if m.IsShuttingDown() {
		w.Header().Set("Connection", "close")
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func main() {
	port := flag.String("port", getEnv("PORT", defaultPort), "Server port")
	ytdlpPath := flag.String("ytdlp", getEnv("YTDLP_PATH", defaultYtDlpPath), "Path to yt-dlp binary")
	ffmpegPath := flag.String("ffmpeg", getEnv("FFMPEG_PATH", defaultFFmpegPath), "Path to ffmpeg binary")
	maxStreams := flag.Int("max-streams", getEnvInt("MAX_CONCURRENT_STREAMS", defaultMaxStreams),
		"Maximum number of concurrent streaming sessions (0 = unlimited)")
	flag.Parse()

	app := NewApp(":"+*port, *ytdlpPath, *ffmpegPath, *maxStreams)

	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGTERM)

	serveErr := make(chan error, 1)
	go func() {
		if err := app.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	select {
	case err := <-serveErr:
		if err != nil {
			log.Fatalf("Server error: %v", err)
		}
	case sig := <-done:
		log.Printf("Received signal %v", sig)
		if err := app.Shutdown(); err != nil {
			log.Fatalf("Shutdown error: %v", err)
		}
	}
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if value, ok := os.LookupEnv(key); ok {
		if parsed, err := strconv.Atoi(value); err == nil {
			return parsed
		}
		log.Printf("Invalid integer for %s=%q, falling back to %d", key, value, fallback)
	}
	return fallback
}
