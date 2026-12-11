package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"time"
)

// signingShutdownTimeout bounds the whole graceful shutdown: stop admitting new
// requests, wait for in-flight handlers (and the signature they are waiting
// for) to finish, then close the card session and exit. A real card operation
// is tens of milliseconds; this is deliberately generous.
const signingShutdownTimeout = 20 * time.Second

// cardCloseTimeout bounds the wait for the queue worker after HTTP handlers
// have drained. If a card call is stuck beyond it, the card session is closed
// anyway so the process can exit.
const cardCloseTimeout = 5 * time.Second

// signingServer owns the HTTP listener and the signing queue for sign mode.
// It is split out from runSign so the signal-driven shutdown sequence can be
// exercised by tests against a real listener.
type signingServer struct {
	addr       string
	handler    http.Handler
	service    *SigningService
	tlsCert    string
	tlsKey     string
	httpServer *http.Server
	listener   net.Listener
}

func newSigningServer(addr string, handler http.Handler, service *SigningService, tlsCert, tlsKey string) *signingServer {
	return &signingServer{
		addr:    addr,
		handler: handler,
		service: service,
		tlsCert: tlsCert,
		tlsKey:  tlsKey,
		httpServer: &http.Server{
			Addr:              addr,
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
		},
	}
}

// listen binds the address. Binding separately from Serve lets tests bind
// port 0 and learn the chosen address before serving.
func (s *signingServer) listen() (net.Listener, error) {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return nil, err
	}
	s.listener = listener
	return listener, nil
}

func (s *signingServer) serve(listener net.Listener) error {
	if s.tlsCert != "" || s.tlsKey != "" {
		return s.httpServer.ServeTLS(listener, s.tlsCert, s.tlsKey)
	}
	return s.httpServer.Serve(listener)
}

func (s *signingServer) address() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

// shutdown performs the ordered teardown required by the task:
//  1. the queue stops admitting new jobs (new requests get 503);
//  2. http.Server.Shutdown closes the listener and waits for active handlers,
//     which wait for their queued signature; the single worker drains FIFO;
//  3. the queue worker is stopped (the in-progress card call is allowed to
//     finish first) and the card session is closed.
//
// If ctx expires during the HTTP drain, connections are force-closed and the
// card is still closed before returning.
func (s *signingServer) shutdown(ctx context.Context) error {
	s.service.BeginShutdown()

	httpErr := s.httpServer.Shutdown(ctx)
	if httpErr != nil && !errors.Is(httpErr, context.DeadlineExceeded) {
		log.Printf("graceful HTTP shutdown returned: %v", httpErr)
	}
	if ctx.Err() != nil {
		log.Printf("shutdown budget expired; force-closing HTTP connections")
		_ = s.httpServer.Close()
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), cardCloseTimeout)
	defer cancel()
	if err := s.service.Close(closeCtx); err != nil {
		log.Printf("close signing queue: %v", err)
	}
	return httpErr
}
