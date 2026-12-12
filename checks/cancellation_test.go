package checks

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

// sshTestConfig accepts any host key (the test server never reaches key
// exchange because it never sends its banner).
func sshTestConfig() *ssh.ClientConfig {
	return &ssh.ClientConfig{
		User:            "netiscope-test",
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	}
}

// assertReturnsBeforeCancel runs fn in a goroutine, cancels ctx after warmup,
// and asserts fn returns within the budget with a non-nil error.
func assertAbortsOnCancel(t *testing.T, ctx context.Context, cancel context.CancelFunc, warmup, budget time.Duration, fn func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	time.Sleep(warmup)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("blocking call returned nil error after cancellation")
		}
	case <-time.After(budget):
		t.Fatalf("blocking call did not exit within %v after cancel", budget)
	}
}

// TestHTTPCallCancellation verifies a request stuck on a server that never
// responds is aborted immediately when the session context is canceled.
func TestHTTPCallCancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	assertAbortsOnCancel(t, ctx, cancel, 100*time.Millisecond, 2*time.Second, func() error {
		_, err := MakeHttpGetRequestContext(ctx, srv.URL, 10000)
		return err
	})
}

// TestHTTPCallTimeoutBudget verifies the per-call timeout gives up even when
// the context is not canceled.
func TestHTTPCallTimeoutBudget(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	start := time.Now()
	_, err := MakeHttpGetRequestContext(context.Background(), srv.URL, 80)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if d := time.Since(start); d > 1500*time.Millisecond {
		t.Fatalf("call took %v, timeout budget not honored", d)
	}
}

// TestDNSQueryCancellationBlackHoleUDP starts a UDP server that reads queries
// but never replies; canceling the session context must close the socket and
// unblock the DNS exchange within the stop budget.
func TestDNSQueryCancellationBlackHoleUDP(t *testing.T) {
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	defer udp.Close()
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, _, err := udp.ReadFrom(buf); err != nil {
				return
			}
		}
	}()

	base := &netiscopeCheckBase{name: "dns-cancel-test", state: &checkState{}}
	ctx, cancel := context.WithCancel(context.Background())
	base.bindSession(ctx, func(ResultItem) {}) // discard findings

	serverAddr := udp.LocalAddr().String()
	assertAbortsOnCancel(t, ctx, cancel, 150*time.Millisecond, 2*time.Second, func() error {
		_, qerr := DNSQuery(base, "example.com", "A", serverAddr, false, true, true, false)
		return qerr
	})
}

// TestPortTargetCancellationTCP tests the port-filtering per-target path
// against a TCP server that accepts and reads but never sends a reply.
func TestPortTargetCancellationTCP(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	check := &PortFilteringCheck{netiscopeCheckBase: netiscopeCheckBase{
		name:  "port_filtering",
		state: &checkState{},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	check.bindSession(ctx, func(ResultItem) {})

	port := ln.Addr().(*net.TCPAddr).Port
	target := []string{"127.0.0.1", strconv.Itoa(port), "TCP"}

	done := make(chan struct{})
	go func() {
		check.checkPortTarget(target, "4", 5000)
		close(done)
	}()
	time.Sleep(150 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("port target check did not exit within 2s of cancel")
	}
}

// TestSSHHandshakeCancellation tests dialSSHCheck against a TCP server that
// accepts but never sends the SSH banner.
func TestSSHHandshakeCancellation(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 1024)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	cfg := sshTestConfig()
	ctx, cancel := context.WithCancel(context.Background())
	assertAbortsOnCancel(t, ctx, cancel, 150*time.Millisecond, 2*time.Second, func() error {
		return dialSSHCheck(ctx, ln.Addr().String(), cfg)
	})
}

// TestRunSessionUnknownCheck exercises RunSession directly: an unknown name
// is reported as a finding and the run returns without starting anything.
func TestRunSessionUnknownCheck(t *testing.T) {
	var mu atomic.Int32
	var got []ResultItem
	emit := func(item ResultItem) {
		got = append(got, item)
		mu.Add(1)
	}
	RunSession(context.Background(), []string{"does_not_exist"}, emit)
	if mu.Load() != 1 {
		t.Fatalf("expected 1 finding, got %d", mu.Load())
	}
	if got[0].Mnemonic != "NO_SUCH_CHECK" {
		t.Fatalf("unexpected finding %+v", got[0])
	}
}

// TestContextCloseWatcherStopsBlockingRead verifies the helper that backs all
// cancellation paths directly.
func TestContextCloseWatcherStopsBlockingRead(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	stop := watchContextClose(ctx, client)
	defer stop()

	readErr := make(chan error, 1)
	go func() {
		buf := make([]byte, 16)
		_, err := client.Read(buf)
		readErr <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-readErr:
		if err == nil {
			t.Fatal("expected read to be unblocked with error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watchContextClose did not unblock read")
	}
}
