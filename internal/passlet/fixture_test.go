//go:build !agentonly

package passlet

import (
	"bufio"
	"crypto/tls"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync/atomic"
	"testing"

	"passlet.dev/passlet/testutil/testkeys"
)

// pairedFixture wraps a listener with the synthetic fixture pairing so tests
// speak the same mutually authenticated TLS as real Agents and Approvers.
func pairedFixture(t *testing.T, server *http.Server, listener net.Listener) net.Listener {
	t.Helper()
	testkeys.Write(t, os.Getenv("HOME"))
	p, err := NewPairing(testkeys.Private("approver"), map[string]string{"test-agent": testkeys.Public("agent")})
	if err != nil {
		t.Fatal(err)
	}
	server.Handler = p.Handler(server.Handler)
	return tls.NewListener(listener, p.ServerConfig())
}

// connectProxy starts a local HTTP CONNECT proxy. When authenticated is true it
// requires basic proxy credentials; the returned URL carries them. The counter
// increments once per CONNECT tunnel the proxy establishes.
func connectProxy(t *testing.T, authenticated bool) (*url.URL, *atomic.Int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var tunnels atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go handleProxyConnect(t, conn, authenticated, &tunnels)
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })
	proxy := &url.URL{Scheme: "http", Host: listener.Addr().String()}
	if authenticated {
		proxy.User = url.UserPassword("fixture", "proxy-secret")
	}
	return proxy, &tunnels
}

func handleProxyConnect(t *testing.T, conn net.Conn, authenticated bool, tunnels *atomic.Int32) {
	defer func() { _ = conn.Close() }()
	reader := bufio.NewReader(conn)
	request, err := http.ReadRequest(reader)
	if err != nil {
		return
	}
	if authenticated {
		// CONNECT requests do not populate Request.BasicAuth; the proxy
		// credentials arrive only in the Proxy-Authorization header.
		if !proxyCredentialsValid(request.Header.Get("Proxy-Authorization")) {
			_ = responseWriter(conn, http.StatusProxyAuthRequired)
			return
		}
	}
	if request.Method != http.MethodConnect {
		_ = responseWriter(conn, http.StatusMethodNotAllowed)
		return
	}
	upstream, err := net.Dial("tcp", request.Host)
	if err != nil {
		_ = responseWriter(conn, http.StatusBadGateway)
		return
	}
	defer func() { _ = upstream.Close() }()
	if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		return
	}
	tunnels.Add(1)
	// The client may already have pipelined the TLS ClientHello into the CONNECT
	// request, so drain any buffered bytes into the upstream before copying.
	if buffered := reader.Buffered(); buffered > 0 {
		preface := make([]byte, buffered)
		if _, err := io.ReadFull(reader, preface); err != nil {
			return
		}
		if _, err := upstream.Write(preface); err != nil {
			return
		}
	}
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(upstream, conn); done <- struct{}{} }()
	go func() { _, _ = io.Copy(conn, upstream); done <- struct{}{} }()
	<-done
}

func responseWriter(conn net.Conn, status int) error {
	return (&http.Response{StatusCode: status, ProtoMajor: 1, ProtoMinor: 1, ContentLength: 0}).Write(conn)
}

// proxyCredentialsValid checks a "Basic <token>" Proxy-Authorization header
// against the fixture's synthetic proxy credentials.
func proxyCredentialsValid(header string) bool {
	const prefix = "Basic "
	if len(header) < len(prefix) || header[:len(prefix)] != prefix {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(header[len(prefix):])
	if err != nil {
		return false
	}
	return string(decoded) == "fixture:proxy-secret"
}

// useProxy routes the test process's HTTP clients through the given proxy.
// http.ProxyFromEnvironment caches the environment on first use, so the
// package-level environmentProxy hook is overridden directly for the test.
func useProxy(t *testing.T, proxy *url.URL) {
	t.Helper()
	t.Setenv("HTTPS_PROXY", proxy.String())
	t.Setenv("HTTP_PROXY", proxy.String())
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	previous := environmentProxy
	environmentProxy = func(*http.Request) (*url.URL, error) { return proxy, nil }
	t.Cleanup(func() { environmentProxy = previous })
}
