package server

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"v/internal/handlers"
	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
)

// shutdownBudget is the hard upper bound for the whole graceful shutdown
// sequence (fly.toml kill_timeout is 5s; the task requires finishing within
// 5s).
const shutdownBudget = 5 * time.Second

var (
	addr = flag.String("addr", ":"+os.Getenv("PORT"), "")
	cert = flag.String("cert", "", "")
	key  = flag.String("key", "", "")
)

// Server wraps the fiber application and the room lifecycle coordinator.
type Server struct {
	app  *fiber.App
	addr string
	cert string
	key  string

	stopDispatcher func()
}

// New constructs a server listening on listenAddr.
func New(listenAddr, certFile, keyFile string) *Server {
	return &Server{
		app:  handlers.NewApp(),
		addr: listenAddr,
		cert: certFile,
		key:  keyFile,
	}
}

// App exposes the underlying fiber app (used by tests to attach a listener on
// a random port).
func (s *Server) App() *fiber.App { return s.app }

// Listen starts serving and blocks until the server stops.
func (s *Server) Listen() error {
	s.stopDispatcher = w.StartKeyFrameDispatcher()
	if s.cert != "" {
		return s.app.ListenTLS(s.addr, s.cert, s.key)
	}
	return s.app.Listen(s.addr)
}

// ListenOn serves on an existing listener (mainly for tests on 127.0.0.1:0).
func (s *Server) ListenOn(ln net.Listener) error {
	s.stopDispatcher = w.StartKeyFrameDispatcher()
	return s.app.Listener(ln)
}

// Shutdown stops accepting new connections, notifies every connected member
// with an explicit close frame, drains in-flight broadcasts/count pushes and
// reclaims all rooms. It returns within the caller's context deadline (the
// production caller uses shutdownBudget).
func (s *Server) Shutdown(ctx context.Context) error {
	// Stop accepting new HTTP/WS connections first. app.Shutdown closes the
	// listener and asks fasthttp to stop serving.
	httpStopped := make(chan error, 1)
	go func() {
		httpStopped <- s.app.Shutdown()
	}()

	// Notify members and drain room/chat/count activity. This sends the
	// explicit 1001 close notices and waits for handler leases to unwind.
	w.ShutdownAll(ctx)

	if s.stopDispatcher != nil {
		s.stopDispatcher()
	}

	select {
	case err := <-httpStopped:
		// app.Shutdown returns nil when it ran cleanly; fasthttp may report a
		// closed listener error if the listener had already exited. Neither is
		// a failure of graceful shutdown.
		if err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, context.Canceled) && !isServerNotRunning(err) {
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// isServerNotRunning matches fiber's "shutdown: server is not running" error
// which it returns when Shutdown races with Listen's own exit.
func isServerNotRunning(err error) bool {
	return err != nil && err.Error() == "shutdown: server is not running"
}

// Run is the cmd/main entrypoint: parse flags, install signal handling and
// shut down gracefully on SIGINT/SIGTERM within shutdownBudget.
func Run() error {
	flag.Parse()

	listenAddr := *addr
	if listenAddr == ":" {
		listenAddr = ":8080"
	}

	srv := New(listenAddr, *cert, *key)

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Listen()
	}()

	select {
	case err := <-errCh:
		// Listen returned on its own (e.g. bind failure).
		return err
	case sig := <-signals:
		log.Printf("server: received signal %v, starting graceful shutdown", sig)
		ctx, cancel := context.WithTimeout(context.Background(), shutdownBudget)
		defer cancel()

		done := make(chan error, 1)
		go func() { done <- srv.Shutdown(ctx) }()

		select {
		case err := <-done:
			if err != nil {
				log.Printf("server: graceful shutdown error: %v", err)
			}
		case <-ctx.Done():
			log.Printf("server: shutdown budget exceeded, forcing exit")
		}
		log.Println("server: stopped")
		return nil
	}
}
