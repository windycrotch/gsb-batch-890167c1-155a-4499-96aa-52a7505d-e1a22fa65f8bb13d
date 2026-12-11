package main

import (
	"context"
	"crypto/rsa"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
)

// selectCertificate picks a certificate by index, which is the position it
// holds in the list shown by list-certificates.
func selectCertificate(certificates []tls.Certificate, index int) (tls.Certificate, error) {
	if index < 0 || index >= len(certificates) {
		return tls.Certificate{}, fmt.Errorf(
			"certificate index %d is out of range; run '%s list-certificates' to find the index",
			index, os.Args[0],
		)
	}
	return certificates[index], nil
}

// signingCardProvider is the production CardProvider. It loads the PKCS#11
// module once (at startup, with the same fail-fast behaviour as before) and
// rebuilds only the session on that module after a card failure. All methods
// run on the single queue worker except the initial Open, which runSign calls
// before the worker starts.
type signingCardProvider struct {
	opts options

	card *card
	cert tls.Certificate
}

func newSigningCardProvider(opts options) *signingCardProvider {
	return &signingCardProvider{opts: opts}
}

func (p *signingCardProvider) Open(_ context.Context) (*CardSession, error) {
	if p.card == nil {
		opened, err := openCard(p.opts.PKCS11Path, p.opts.TokenSerial, p.opts.PIN)
		if err != nil {
			return nil, err
		}
		certificates, err := opened.PairedCertificates()
		if err != nil {
			opened.Close()
			return nil, err
		}
		certificate, err := selectCertificate(certificates, p.opts.CertificateIndex)
		if err != nil {
			opened.Close()
			return nil, err
		}
		if _, isRSA := certificate.Leaf.PublicKey.(*rsa.PublicKey); !isRSA {
			opened.Close()
			return nil, fmt.Errorf("the selected certificate must use an RSA key")
		}
		p.card = opened
		p.cert = certificate
	} else if err := p.card.reopenSession(); err != nil {
		return nil, err
	}

	signer, err := p.card.Signer(p.cert)
	if err != nil {
		return nil, err
	}
	return &CardSession{Card: p.card, Certificate: p.cert, Signer: signer}, nil
}

func (p *signingCardProvider) Recover(_ context.Context, _ *CardSession) (*CardSession, error) {
	if p.card == nil {
		return p.Open(context.Background())
	}
	if err := p.card.reopenSession(); err != nil {
		// The loaded module itself may be wedged (reader/module died with the
		// card). Reload the whole PKCS#11 stack once and open fresh.
		timedLog(fmt.Sprintf("rebuilding the session on the loaded module failed: %v; reloading the PKCS#11 module", err))
		p.card.Close()
		p.card = nil
		return p.Open(context.Background())
	}
	signer, err := p.card.Signer(p.cert)
	if err != nil {
		return nil, err
	}
	return &CardSession{Card: p.card, Certificate: p.cert, Signer: signer}, nil
}

func (p *signingCardProvider) Close() {
	if p.card != nil {
		p.card.Close()
		p.card = nil
	}
}

// signingMux builds the routing table shared by the production server and the
// tests. The API handler owns the namespace paths (including its health
// route); /health is the same health handler at the conventional root path.
func signingMux(apiHandler http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle(signingAPINamespace, apiHandler)
	mux.Handle(signingAPINamespace+"/", apiHandler)
	if healthHandler, ok := apiHandler.(*signingAPIHTTPHandler); ok {
		mux.HandleFunc(signingHealthPath, healthHandler.health)
	} else {
		mux.HandleFunc(signingHealthPath, func(w http.ResponseWriter, r *http.Request) {
			http.NotFound(w, r)
		})
	}
	mux.Handle("/", http.NotFoundHandler())
	return mux
}

// runSign serves the signing API and nothing else. There is no catch-all route:
// a path this API does not define is a 404, not a request sent somewhere.
//
// Concurrency model: one SigningService worker drains a FIFO queue and is the
// only goroutine that touches the card. HTTP handlers enqueue and wait on the
// request context, so a disconnected client's queued job is skipped before
// the card. Card failures trigger an inline session rebuild with one retry;
// termination signals stop admission and drain in-flight work before the card
// session is closed.
func runSign(opts options) error {
	timedLog("Signing API is starting")

	provider := newSigningCardProvider(opts)

	// Open the card and validate the RSA certificate before serving, preserving
	// the startup checks the original implementation had.
	initial, err := provider.Open(context.Background())
	if err != nil {
		provider.Close()
		return err
	}

	service := NewSigningService(provider)
	service.Adopt(initial)
	service.Start()

	apiHandler, err := newQueuedSigningAPIHTTPHandler(initial.Certificate.Leaf, service)
	if err != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cardCloseTimeout)
		_ = service.Close(shutdownCtx)
		cancel()
		return err
	}

	var handler http.Handler = signingMux(apiHandler)
	if opts.LogRequests {
		handler = loggingHandler(handler)
	}

	address := fmt.Sprintf("%s:%d", opts.ListenAddress, opts.ListenPort)
	server := newSigningServer(
		address,
		handler,
		service,
		tlsPathOrEmpty(opts.ListenTLS, opts.ListenTLSCertificate),
		tlsPathOrEmpty(opts.ListenTLS, opts.ListenTLSPrivateKey),
	)
	listener, err := server.listen()
	if err != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cardCloseTimeout)
		_ = service.Close(shutdownCtx)
		cancel()
		return fmt.Errorf("listen on %s: %w", address, err)
	}
	if opts.ListenTLS {
		timedLog(fmt.Sprintf("Listening on %s over TLS", address))
	} else {
		timedLog(fmt.Sprintf("Listening on %s", address))
	}

	serveErrors := make(chan error, 1)
	go func() {
		serveErrors <- server.serve(listener)
	}()

	signalContext, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	select {
	case serveErr := <-serveErrors:
		if errors.Is(serveErr, http.ErrServerClosed) {
			return nil
		}
		timedLog(fmt.Sprintf("HTTP server stopped unexpectedly: %v", serveErr))
		shutdownCtx, cancel := context.WithTimeout(context.Background(), signingShutdownTimeout)
		_ = server.shutdown(shutdownCtx)
		cancel()
		return serveErr
	case <-signalContext.Done():
		timedLog("termination signal received: stopping new requests and draining in-flight signatures")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), signingShutdownTimeout)
	defer cancel()
	if shutdownErr := server.shutdown(shutdownCtx); shutdownErr != nil && !errors.Is(shutdownErr, context.DeadlineExceeded) {
		timedLog(fmt.Sprintf("graceful shutdown finished with an error: %v", shutdownErr))
	}
	timedLog("Signing API stopped")
	return nil
}

func tlsPathOrEmpty(enabled bool, path string) string {
	if enabled {
		return path
	}
	return ""
}
