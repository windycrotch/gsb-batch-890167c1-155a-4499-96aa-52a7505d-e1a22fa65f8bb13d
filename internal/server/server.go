package server

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/openchami/magellan/internal/poweractions"
	"github.com/openchami/magellan/pkg/service"
	"github.com/rs/zerolog/log"
)

// DefaultRequestTimeout bounds how long a single API request may run before the
// server cancels its context. BMC operations can be slow, so it is generous.
const DefaultRequestTimeout = 120 * time.Second

// shutdownGrace bounds how long graceful shutdown waits for in-flight actions
// to converge and requests to drain.
const shutdownGrace = 15 * time.Second

// Config configures the daemon HTTP server.
type Config struct {
	// Addr is the listen address, e.g. ":8500".
	Addr string
	// TLSCert and TLSKey, when both set, enable HTTPS.
	TLSCert string
	TLSKey  string
	// AuthToken, when non-empty, requires a matching `Authorization: Bearer`
	// token on all /v1 routes. Empty disables auth (suitable behind a gateway).
	AuthToken string
	// RequestTimeout overrides DefaultRequestTimeout when > 0.
	RequestTimeout time.Duration
	// PowerActionStorePath, when non-empty, persists power-action records in a
	// SQLite database so conclusions survive process restarts. When empty,
	// records live in memory only.
	PowerActionStorePath string
}

// Server is the magellan REST daemon. It is a thin HTTP front-end over a
// service.Service; it holds no BMC logic of its own.
type Server struct {
	svc     *service.Service
	cfg     Config
	handler http.Handler
	actions *poweractions.Manager
}

// New builds a Server over the given service core.
func New(svc *service.Service, cfg Config) (*Server, error) {
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	s := &Server{svc: svc, cfg: cfg}

	// Every POST /v1/power is recorded and executed through the action manager
	// so its conclusion is queryable by a stable ID and mutually exclusive per
	// (BMC, system) target.
	store, err := s.newActionStore()
	if err != nil {
		return nil, fmt.Errorf("initialize power-action store: %w", err)
	}
	mgr, err := poweractions.NewManager(poweractions.Config{
		Store:         store,
		Executor:      newServiceExecutor(svc),
		ShutdownGrace: shutdownGrace,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize power-action manager: %w", err)
	}
	s.actions = mgr
	s.handler = s.routes()
	return s, nil
}

// Handler returns the server's HTTP handler, primarily for testing.
func (s *Server) Handler() http.Handler { return s.handler }

// Actions exposes the power-action manager, primarily for tests that need to
// drive abandonment or shutdown directly.
func (s *Server) Actions() *poweractions.Manager { return s.actions }

func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(s.requestLogger)
	r.Use(middleware.Recoverer)
	r.Use(s.requestTimeout)

	// Liveness/readiness are unauthenticated so orchestrators can probe them.
	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)

	r.Route("/v1", func(r chi.Router) {
		if s.cfg.AuthToken != "" {
			r.Use(s.requireBearer)
		}
		r.Post("/inventory", s.handleInventory)
		r.Get("/power", s.handlePowerState)
		r.Get("/power/reset-types", s.handleResetTypes)
		r.Post("/power", s.handlePowerAction)

		// Queryable power-action conclusions.
		r.Get("/power/actions", s.handlePowerActionList)
		r.Get("/power/actions/{id}", s.handlePowerActionGet)
	})

	return r
}

// newActionStore opens the configured durable store or an in-memory one.
func (s *Server) newActionStore() (poweractions.Store, error) {
	if s.cfg.PowerActionStorePath == "" {
		return poweractions.NewMemoryStore(), nil
	}
	return poweractions.NewSQLiteStore(s.cfg.PowerActionStorePath)
}

// requestTimeout bounds each request's context, like chi's middleware.Timeout,
// but it does not force a 504 onto a response the handler already finalized.
// The power-action handler returns its own distinguishable conclusion (with a
// client-timeout kind) when the deadline elapses, so a stray 504 would only
// corrupt that structured body. Unhandled routes still get a clean 504.
func (s *Server) requestTimeout(next http.Handler) http.Handler {
	timeout := s.cfg.RequestTimeout
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r.WithContext(ctx))
		if ctx.Err() == context.DeadlineExceeded && ww.Status() == 0 {
			ww.WriteHeader(http.StatusGatewayTimeout)
		}
	})
}

// ListenAndServe runs the server until ctx is cancelled, then converges
// in-flight power actions and drains HTTP requests within shutdownGrace.
func (s *Server) ListenAndServe(ctx context.Context) error {
	httpSrv := &http.Server{Addr: s.cfg.Addr, Handler: s.handler}

	errCh := make(chan error, 1)
	go func() {
		tls := s.cfg.TLSCert != "" && s.cfg.TLSKey != ""
		log.Info().Str("addr", s.cfg.Addr).Bool("tls", tls).Bool("auth", s.cfg.AuthToken != "").Msg("magellan daemon listening")
		var err error
		if tls {
			err = httpSrv.ListenAndServeTLS(s.cfg.TLSCert, s.cfg.TLSKey)
		} else {
			err = httpSrv.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		log.Info().Msg("shutting down magellan daemon")
		// Converge actions first: this unblocks any handler awaiting a
		// conclusion so the HTTP drain below stays within the grace window.
		if err := s.actions.Shutdown(); err != nil {
			log.Warn().Err(err).Msg("power-action shutdown reported an error")
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
		defer cancel()
		return httpSrv.Shutdown(shutdownCtx)
	}
}
