// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

type fakeShutdownNotifier struct {
	called bool
	mu     sync.Mutex
}

func (f *fakeShutdownNotifier) MarkShuttingDown() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.called = true
}

func (f *fakeShutdownNotifier) wasCalled() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.called
}

func TestGracefulShutdownDrainsInFlightRequests(t *testing.T) {
	requestStarted := make(chan struct{})
	requestFinished := make(chan struct{})

	mux := http.NewServeMux()
	mux.HandleFunc("/validate-token", func(http.ResponseWriter, *http.Request) {
		close(requestStarted)
		// simulate a token review that is in progress when the termination
		// signal arrives
		time.Sleep(300 * time.Millisecond)
		close(requestFinished)
	})

	server := httptest.NewUnstartedServer(mux)
	server.Start()
	defer server.Close()

	notifier := &fakeShutdownNotifier{}

	go func() {
		resp, err := http.Get(server.URL + "/validate-token")
		if err != nil {
			return
		}
		_ = resp.Body.Close()
	}()

	<-requestStarted

	begin := time.Now()
	err := gracefulShutdown(server.Config, notifier, 10*time.Second, logr.Discard())
	elapsed := time.Since(begin)

	if err != nil {
		t.Fatalf("expected graceful shutdown to succeed, got %v", err)
	}
	if !notifier.wasCalled() {
		t.Fatal("expected MarkShuttingDown to be called before draining")
	}

	select {
	case <-requestFinished:
	default:
		t.Fatal("in-flight request was not allowed to finish")
	}

	if elapsed >= 10*time.Second {
		t.Fatalf("shutdown took too long: %v", elapsed)
	}
}

func TestGracefulShutdownHonorsTimeout(t *testing.T) {
	requestStarted := make(chan struct{})
	releaseRequest := make(chan struct{})

	mux := http.NewServeMux()
	mux.HandleFunc("/validate-token", func(http.ResponseWriter, *http.Request) {
		close(requestStarted)
		<-releaseRequest
	})

	server := httptest.NewUnstartedServer(mux)
	server.Start()
	defer func() {
		close(releaseRequest)
		server.Close()
	}()

	go func() {
		resp, err := http.Get(server.URL + "/validate-token")
		if err != nil {
			return
		}
		_ = resp.Body.Close()
	}()

	<-requestStarted

	const timeout = 200 * time.Millisecond
	begin := time.Now()
	err := gracefulShutdown(server.Config, notifierStub{}, timeout, logr.Discard())
	elapsed := time.Since(begin)

	if err == nil {
		t.Fatal("expected an error when the shutdown timeout elapses")
	}
	if elapsed < timeout {
		t.Fatalf("shutdown returned before the timeout elapsed: %v", elapsed)
	}
}

func TestGracefulShutdownTimeoutIsTenSeconds(t *testing.T) {
	if gracefulShutdownTimeout != 10*time.Second {
		t.Fatalf("expected a 10s graceful shutdown timeout, got %v", gracefulShutdownTimeout)
	}
}

type notifierStub struct{}

func (notifierStub) MarkShuttingDown() {}
