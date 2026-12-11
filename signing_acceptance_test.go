package main

// Acceptance tests for the concurrent signing API: FIFO queueing,
// cancellation-before-card, session recovery, graceful shutdown, the latency
// budget, the health endpoint and the no-double-hash contract.
//
// The simulated card (simCard) implements tokenModule and performs a real RSA
// PKCS#1 v1.5 signature over the DigestInfo it receives, so every returned
// signature can be verified against the certificate's public key exactly as
// with hardware. It also models the ~20ms per-sign latency, client-independent
// failure injection, card removal and the blocking gate used by the
// cancellation and shutdown tests.

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/miekg/pkcs11"
)

// ---------------------------------------------------------------------------
// simulated card
// ---------------------------------------------------------------------------

type simCounts struct {
	Signs         int
	MaxActive     int
	Opens         int
	CloseSessions int
	Logouts       int
	Destroys      int
	ContextLogins int
	UserLogins    int
}

// simCard is a scriptable in-process PKCS#11 token. Its object layout matches
// what card.Signer resolves: certificate object handle 40 with CKA_ID "KEYID"
// and CKA_VALUE = the test certificate DER; private key handle 30 with
// CKA_ID "KEYID" and CKA_ALWAYS_AUTHENTICATE = true (so every signature also
// presents the PIN via CKU_CONTEXT_SPECIFIC, like a qualified signing key).
type simCard struct {
	mu sync.Mutex

	key    *rsa.PrivateKey
	der    []byte
	serial string
	delay  time.Duration

	// scripted state
	removed      bool
	openFails    int
	signFailures int
	signErr      error
	loginFail    bool

	// gate: when started is non-nil every Sign signals it once; when release
	// is non-nil Sign blocks until the channel is closed.
	started chan struct{}
	release chan struct{}

	calls         []string
	events        []string
	eventSeq      int
	messages      [][]byte
	active        int
	maxActive     int
	opens         int
	closeSessions int
	logouts       int
	destroys      int
	logins        []uint
	lastFindCert  bool
	findDelivered bool
}

func newSimCard(t *testing.T, serial string, delay time.Duration) *simCard {
	t.Helper()
	der, key := newTestCertificateDER(t, "simulated-signing-card")
	return &simCard{
		key:    key,
		der:    der,
		serial: serial,
		delay:  delay,
	}
}

func (m *simCard) GetSlotList(bool) ([]uint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "GetSlotList")
	if m.removed {
		return []uint{}, nil
	}
	return []uint{0}, nil
}

func (m *simCard) GetTokenInfo(slot uint) (pkcs11.TokenInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removed {
		return pkcs11.TokenInfo{}, errors.New("simulated reader: slot has no token")
	}
	return pkcs11.TokenInfo{SerialNumber: m.serial, Label: "simulated-card"}, nil
}

func (m *simCard) OpenSession(uint, uint) (pkcs11.SessionHandle, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "OpenSession")
	m.opens++
	if m.removed || m.openFails > 0 {
		if m.openFails > 0 {
			m.openFails--
		}
		return 0, errors.New("simulated card: cannot open session, token absent")
	}
	return pkcs11.SessionHandle(100 + m.opens), nil
}

func (m *simCard) CloseSession(pkcs11.SessionHandle) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "CloseSession")
	m.closeSessions++
	m.recordEventLocked("CloseSession")
	return nil
}

func (m *simCard) Logout(pkcs11.SessionHandle) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "Logout")
	m.logouts++
	m.recordEventLocked("Logout")
	return nil
}

func (m *simCard) Destroy() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "Destroy")
	m.destroys++
	m.recordEventLocked("Destroy")
}

func (m *simCard) Login(_ pkcs11.SessionHandle, userType uint, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "Login")
	m.logins = append(m.logins, userType)
	if m.loginFail {
		return errors.New("simulated card: incorrect PIN")
	}
	return nil
}

func (m *simCard) SignInit(_ pkcs11.SessionHandle, _ []*pkcs11.Mechanism, _ pkcs11.ObjectHandle) error {
	m.mu.Lock()
	m.calls = append(m.calls, "SignInit")
	m.mu.Unlock()
	return nil
}

func (m *simCard) Sign(_ pkcs11.SessionHandle, message []byte) ([]byte, error) {
	m.mu.Lock()
	m.calls = append(m.calls, "Sign")
	m.active++
	if m.active > m.maxActive {
		m.maxActive = m.active
	}
	m.recordEventLocked("Sign:start")
	started := m.started
	release := m.release
	delay := m.delay
	removed := m.removed
	signFailures := m.signFailures
	signErr := m.signErr
	key := m.key
	m.mu.Unlock()

	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		<-release
	}
	if delay > 0 {
		time.Sleep(delay)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.active--
	m.recordEventLocked("Sign:end")
	m.messages = append(m.messages, append([]byte(nil), message...))
	if removed {
		return nil, errors.New("simulated card removed mid-operation: CKR_TOKEN_NOT_PRESENT")
	}
	if signFailures > 0 {
		m.signFailures--
		if signErr != nil {
			return nil, signErr
		}
		return nil, errors.New("simulated card: CKR_SESSION_HANDLE_INVALID")
	}
	// The message is the SHA-256 DigestInfo (prefix + 32-byte digest) that
	// cardSigner built. Signing it with hash=0 applies exactly the PKCS#1 v1.5
	// padding CKM_RSA_PKCS would apply on the card.
	return rsa.SignPKCS1v15(nil, key, crypto.Hash(0), message)
}

func (m *simCard) FindObjectsInit(_ pkcs11.SessionHandle, template []*pkcs11.Attribute) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "FindObjectsInit")
	m.findDelivered = false
	m.lastFindCert = false
	for _, attribute := range template {
		if attribute.Type == pkcs11.CKA_VALUE {
			m.lastFindCert = true
		}
	}
	return nil
}

func (m *simCard) FindObjects(_ pkcs11.SessionHandle, _ int) ([]pkcs11.ObjectHandle, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.findDelivered {
		return nil, false, nil
	}
	m.findDelivered = true
	if m.lastFindCert {
		return []pkcs11.ObjectHandle{40}, false, nil
	}
	return []pkcs11.ObjectHandle{30}, false, nil
}

func (m *simCard) FindObjectsFinal(pkcs11.SessionHandle) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, "FindObjectsFinal")
	return nil
}

func (m *simCard) GetAttributeValue(_ pkcs11.SessionHandle, object pkcs11.ObjectHandle, template []*pkcs11.Attribute) ([]*pkcs11.Attribute, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*pkcs11.Attribute
	for _, wanted := range template {
		var value []byte
		switch {
		case object == 40 && wanted.Type == pkcs11.CKA_ID:
			value = []byte("KEYID")
		case object == 40 && wanted.Type == pkcs11.CKA_VALUE:
			value = append([]byte(nil), m.der...)
		case object == 30 && wanted.Type == pkcs11.CKA_ID:
			value = []byte("KEYID")
		case object == 30 && wanted.Type == pkcs11.CKA_ALWAYS_AUTHENTICATE:
			value = []byte{1}
		default:
			return nil, fmt.Errorf("simulated card: attribute %d unavailable on object %d", wanted.Type, object)
		}
		out = append(out, &pkcs11.Attribute{Type: wanted.Type, Value: value})
	}
	return out, nil
}

func (m *simCard) recordEventLocked(kind string) {
	m.eventSeq++
	m.events = append(m.events, fmt.Sprintf("%04d:%s", m.eventSeq, kind))
}

func (m *simCard) counts() simCounts {
	m.mu.Lock()
	defer m.mu.Unlock()
	counts := simCounts{
		Signs:         len(m.messages),
		MaxActive:     m.maxActive,
		Opens:         m.opens,
		CloseSessions: m.closeSessions,
		Logouts:       m.logouts,
		Destroys:      m.destroys,
	}
	for _, userType := range m.logins {
		switch userType {
		case pkcs11.CKU_CONTEXT_SPECIFIC:
			counts.ContextLogins++
		case pkcs11.CKU_USER:
			counts.UserLogins++
		}
	}
	return counts
}

func (m *simCard) eventLog() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.events...)
}

func (m *simCard) setRemoved(removed bool) {
	m.mu.Lock()
	m.removed = removed
	m.mu.Unlock()
}

func (m *simCard) failNextSigns(n int) {
	m.mu.Lock()
	m.signFailures += n
	m.mu.Unlock()
}

func (m *simCard) digestWasSigned(digest []byte) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, message := range m.messages {
		if len(message) >= sha256.Size && bytes.Equal(message[len(message)-sha256.Size:], digest) {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// provider + HTTP stack wiring
// ---------------------------------------------------------------------------

type simCardProvider struct {
	mod  *simCard
	cert *x509.Certificate
	der  []byte
	card *card
}

func (p *simCardProvider) Open(context.Context) (*CardSession, error) {
	if p.card == nil {
		handle, err := p.mod.OpenSession(0, pkcs11.CKF_SERIAL_SESSION)
		if err != nil {
			return nil, err
		}
		if err := p.mod.Login(handle, pkcs11.CKU_USER, "1234"); err != nil {
			return nil, err
		}
		p.card = &card{module: p.mod, session: handle, pin: "1234", serial: p.mod.serial, slot: 0}
	} else if err := p.card.reopenSession(); err != nil {
		return nil, err
	}
	return p.session()
}

func (p *simCardProvider) Recover(_ context.Context, _ *CardSession) (*CardSession, error) {
	if p.card == nil {
		return p.Open(context.Background())
	}
	if err := p.card.reopenSession(); err != nil {
		return nil, err
	}
	return p.session()
}

func (p *simCardProvider) Close() {
	if p.card != nil {
		p.card.Close()
		p.card = nil
	}
}

func (p *simCardProvider) session() (*CardSession, error) {
	certificate := tls.Certificate{Leaf: p.cert, Certificate: [][]byte{p.der}}
	signer, err := p.card.Signer(certificate)
	if err != nil {
		return nil, err
	}
	return &CardSession{Card: p.card, Certificate: certificate, Signer: signer}, nil
}

type signingStack struct {
	t        *testing.T
	mod      *simCard
	provider *simCardProvider
	service  *SigningService
	server   *httptest.Server
	client   *http.Client
	base     string
	cert     *x509.Certificate
	pub      *rsa.PublicKey
}

func newSigningStack(t *testing.T, mod *simCard) *signingStack {
	t.Helper()
	cert, err := x509.ParseCertificate(mod.der)
	if err != nil {
		t.Fatalf("parse simulated certificate: %v", err)
	}
	provider := &simCardProvider{mod: mod, cert: cert, der: mod.der}
	service := NewSigningService(provider)
	initial, err := provider.Open(context.Background())
	if err != nil {
		t.Fatalf("open simulated card: %v", err)
	}
	service.Adopt(initial)
	service.Start()

	api, err := newQueuedSigningAPIHTTPHandler(cert, service)
	if err != nil {
		t.Fatalf("build signing handler: %v", err)
	}
	server := httptest.NewServer(signingMux(api))
	client := &http.Client{Timeout: 30 * time.Second}

	t.Cleanup(func() {
		server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = service.Close(ctx)
	})

	return &signingStack{
		t:        t,
		mod:      mod,
		provider: provider,
		service:  service,
		server:   server,
		client:   client,
		base:     server.URL,
		cert:     cert,
		pub:      cert.PublicKey.(*rsa.PublicKey),
	}
}

func digestOf(label string) [sha256.Size]byte {
	return sha256.Sum256([]byte(label))
}

func (s *signingStack) postDigest(ctx context.Context, digest []byte) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.base+signingAPISignDigestPath, bytes.NewReader(digest))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set(signRequestHeader, signRequestValue)
	response, err := s.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return response.StatusCode, nil, err
	}
	return response.StatusCode, body, nil
}

func verifySignature(t *testing.T, publicKey *rsa.PublicKey, digest []byte, signature []byte) {
	t.Helper()
	if err := rsa.VerifyPKCS1v15(publicKey, crypto.SHA256, digest, signature); err != nil {
		t.Fatalf("signature is not a PKCS#1 v1.5 signature of the supplied digest: %v", err)
	}
}

func waitForSignal(t *testing.T, ch <-chan struct{}, timeout time.Duration, message string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(message)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !condition() {
		t.Fatal(message)
	}
}

// ---------------------------------------------------------------------------
// A7: no double hashing through the queued HTTP path
// ---------------------------------------------------------------------------

func TestNoDoubleHash(t *testing.T) {
	stack := newSigningStack(t, newSimCard(t, "SIM-NO-DOUBLE", 0))
	digest := digestOf("the exact data the caller hashed")

	status, body, err := stack.postDigest(context.Background(), digest[:])
	if err != nil {
		t.Fatalf("sign request: %v", err)
	}
	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", status, body)
	}
	if len(body) != stack.pub.Size() {
		t.Fatalf("signature length = %d, want %d", len(body), stack.pub.Size())
	}
	verifySignature(t, stack.pub, digest[:], body)

	doubleDigest := sha256.Sum256(digest[:])
	if err := rsa.VerifyPKCS1v15(stack.pub, crypto.SHA256, doubleDigest[:], body); err == nil {
		t.Fatal("the signature verifies against a double-hashed digest")
	}
}

// ---------------------------------------------------------------------------
// A1: 16 concurrent requests all return verifiable signatures and the card
// processes exactly one signature at a time.
// ---------------------------------------------------------------------------

func TestConcurrentSigning(t *testing.T) {
	stack := newSigningStack(t, newSimCard(t, "SIM-CONCURRENT", 5*time.Millisecond))

	const n = 16
	digests := make([][sha256.Size]byte, n)
	for i := range digests {
		digests[i] = digestOf(fmt.Sprintf("concurrent-digest-%02d", i))
	}

	type result struct {
		index  int
		status int
		body   []byte
		err    error
	}
	results := make(chan result, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			status, body, err := stack.postDigest(context.Background(), digests[i][:])
			results <- result{index: i, status: status, body: body, err: err}
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)

	for r := range results {
		i := r.index
		if r.err != nil {
			t.Fatalf("request %d failed: %v", i, r.err)
		}
		if r.status != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200; body: %s", i, r.status, r.body)
		}
		verifySignature(t, stack.pub, digests[i][:], r.body)
	}

	counts := stack.mod.counts()
	if counts.Signs != n {
		t.Fatalf("card signed %d messages, want exactly %d", counts.Signs, n)
	}
	if counts.MaxActive != 1 {
		t.Fatalf("peak concurrent card Sign calls = %d, want 1", counts.MaxActive)
	}
}

// ---------------------------------------------------------------------------
// A5: 16 concurrent requests against a ~20ms simulated card must finish with
// P95 end-to-end latency <= 600ms.
// ---------------------------------------------------------------------------

func TestSigningLatencyBudget(t *testing.T) {
	mod := newSimCard(t, "SIM-BUDGET", 20*time.Millisecond)
	stack := newSigningStack(t, mod)

	// Warm-up: exercises connection setup and the first key resolution without
	// being measured against the budget.
	warmupDigest := digestOf("warmup")
	if status, _, err := stack.postDigest(context.Background(), warmupDigest[:]); err != nil || status != http.StatusOK {
		t.Fatalf("warmup request failed: status=%d err=%v", status, err)
	}

	const n = 16
	digests := make([][sha256.Size]byte, n)
	for i := range digests {
		digests[i] = digestOf(fmt.Sprintf("budget-digest-%02d", i))
	}

	latencies := make([]time.Duration, n)
	statuses := make([]int, n)
	bodies := make([][]byte, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var clockMu sync.Mutex
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			begin := time.Now()
			status, body, err := stack.postDigest(context.Background(), digests[i][:])
			elapsed := time.Since(begin)
			clockMu.Lock()
			latencies[i] = elapsed
			statuses[i] = status
			bodies[i] = body
			errs[i] = err
			clockMu.Unlock()
		}(i)
	}
	batchBegin := time.Now()
	close(start)
	wg.Wait()
	batchElapsed := time.Since(batchBegin)

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("request %d: %v", i, errs[i])
		}
		if statuses[i] != http.StatusOK {
			t.Fatalf("request %d status = %d", i, statuses[i])
		}
		verifySignature(t, stack.pub, digests[i][:], bodies[i])
	}

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := int(math.Ceil(0.95*float64(n))) - 1 // nearest-rank; n=16 -> index 15 (max)
	p95 := sorted[rank]
	t.Logf("16 concurrent signings: latencies=%v", latencies)
	t.Logf("P95=%v max=%v batchWall=%v (budget P95<=600ms)", p95, sorted[n-1], batchElapsed)
	if p95 > 600*time.Millisecond {
		t.Fatalf("P95 end-to-end latency %v exceeds the 600ms budget", p95)
	}
}

// ---------------------------------------------------------------------------
// A2: a client that disconnects while its request is queued is abandoned
// before the card is touched; every other request still gets a valid signature.
// ---------------------------------------------------------------------------

func TestCancelledQueuedRequest(t *testing.T) {
	mod := newSimCard(t, "SIM-CANCEL", 0)
	mod.started = make(chan struct{}, 1)
	mod.release = make(chan struct{})
	stack := newSigningStack(t, mod)

	digestA := digestOf("cancel-request-A") // holds the card first
	digestB := digestOf("cancel-request-B") // cancelled while queued
	digestC := digestOf("cancel-request-C")
	digestD := digestOf("cancel-request-D")

	type outcome struct {
		id     string
		status int
		body   []byte
		err    error
	}
	outcomes := make(chan outcome, 8)

	go func() {
		status, body, err := stack.postDigest(context.Background(), digestA[:])
		outcomes <- outcome{id: "A", status: status, body: body, err: err}
	}()
	waitForSignal(t, mod.started, 5*time.Second, "the first signature never reached the simulated card")

	ctxB, cancelB := context.WithCancel(context.Background())
	go func() {
		status, body, err := stack.postDigest(ctxB, digestB[:])
		outcomes <- outcome{id: "B", status: status, body: body, err: err}
	}()
	go func() {
		status, body, err := stack.postDigest(context.Background(), digestC[:])
		outcomes <- outcome{id: "C", status: status, body: body, err: err}
	}()
	go func() {
		status, body, err := stack.postDigest(context.Background(), digestD[:])
		outcomes <- outcome{id: "D", status: status, body: body, err: err}
	}()

	waitUntil(t, 5*time.Second, func() bool { return stack.service.QueueLen() == 3 },
		"the three later requests did not all enter the FIFO queue")

	seqB := uint64(0)
	wantDigestHex := hex.EncodeToString(digestB[:])
	for _, info := range stack.service.SnapshotJobs() {
		if info.Digest == wantDigestHex {
			seqB = info.Seq
		}
	}
	if seqB == 0 {
		t.Fatal("cancelled request B is not present in the queue snapshot")
	}

	cancelB()
	waitUntil(t, 5*time.Second, func() bool { return stack.service.JobContextCanceled(seqB) },
		"the server never observed the client disconnect for queued request B")

	if mod.digestWasSigned(digestB[:]) {
		t.Fatal("the cancelled queued request touched the card before it was abandoned")
	}

	// Release the in-flight first signature; the worker then skips B and
	// signs C and D in FIFO order.
	close(mod.release)

	byID := map[string]outcome{}
	for i := 0; i < 4; i++ {
		r := <-outcomes
		byID[r.id] = r
	}

	for _, id := range []string{"A", "C", "D"} {
		r := byID[id]
		if r.err != nil {
			t.Fatalf("request %s failed: %v", id, r.err)
		}
		if r.status != http.StatusOK {
			t.Fatalf("request %s status = %d, want 200; body: %s", id, r.status, r.body)
		}
		var digest [sha256.Size]byte
		switch id {
		case "A":
			digest = digestA
		case "C":
			digest = digestC
		case "D":
			digest = digestD
		}
		verifySignature(t, stack.pub, digest[:], r.body)
	}

	// The cancelled client must have seen its request fail (context/connection),
	// and the card must have signed exactly A, C and D — never B.
	if byID["B"].err == nil && byID["B"].status == http.StatusOK {
		t.Fatal("the cancelled client received a successful signature")
	}
	if mod.digestWasSigned(digestB[:]) {
		t.Fatal("the cancelled queued digest was signed by the card")
	}
	counts := mod.counts()
	if counts.Signs != 3 {
		t.Fatalf("card signed %d messages, want exactly A/C/D (3)", counts.Signs)
	}
	if counts.MaxActive != 1 {
		t.Fatalf("peak concurrent card Sign calls = %d, want 1", counts.MaxActive)
	}
}

// ---------------------------------------------------------------------------
// A3: card failure mid-operation -> session rebuilt -> retry succeeds; and
// during a total outage requests get explicit 503 responses, then service
// recovers without a restart.
// ---------------------------------------------------------------------------

func TestCardRecovery(t *testing.T) {
	t.Run("rebuilds session and retries the failed signature", func(t *testing.T) {
		mod := newSimCard(t, "SIM-RECOVER-RETRY", time.Millisecond)
		mod.failNextSigns(1) // the first Sign fails with a stale session/removal error
		stack := newSigningStack(t, mod)

		digest := digestOf("recovery-retry-digest")
		status, body, err := stack.postDigest(context.Background(), digest[:])
		if err != nil {
			t.Fatalf("request after a recoverable card failure returned transport error: %v", err)
		}
		if status != http.StatusOK {
			t.Fatalf("status = %d after rebuild+retry, want 200; body: %s", status, body)
		}
		verifySignature(t, stack.pub, digest[:], body)

		counts := mod.counts()
		if counts.Opens < 2 {
			t.Fatalf("expected the failed operation to trigger a replacement OpenSession, got %d opens", counts.Opens)
		}
		if counts.UserLogins < 2 {
			t.Fatalf("expected a fresh CKU_USER login on the rebuilt session, got %d", counts.UserLogins)
		}
		if counts.ContextLogins < 2 {
			t.Fatalf("expected the per-signature context PIN to be presented on both attempts, got %d", counts.ContextLogins)
		}
		if counts.Signs != 2 {
			t.Fatalf("expected the failed Sign plus the retried Sign, got %d", counts.Signs)
		}
	})

	t.Run("outage yields explicit failures and service returns", func(t *testing.T) {
		mod := newSimCard(t, "SIM-RECOVER-OUTAGE", 0)
		stack := newSigningStack(t, mod)

		warm := digestOf("outage-warm")
		if status, body, err := stack.postDigest(context.Background(), warm[:]); err != nil || status != http.StatusOK {
			t.Fatalf("warmup failed: status=%d err=%v body=%s", status, err, body)
		}

		mod.setRemoved(true)

		failCtx, cancelFail := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelFail()
		firstOutageDigest := digestOf("outage-first")
		status, body, err := stack.postDigest(failCtx, firstOutageDigest[:])
		if err != nil {
			t.Fatalf("outage request must get an HTTP error response, not a transport hang: %v", err)
		}
		if status != http.StatusServiceUnavailable {
			t.Fatalf("during outage status = %d, want 503; body: %s", status, body)
		}

		// Concurrent requests arriving while the card is gone must each get an
		// explicit failure and must not hang.
		const n = 3
		var wg sync.WaitGroup
		statuses := make([]int, n)
		errs := make([]error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				d := digestOf(fmt.Sprintf("outage-concurrent-%d", i))
				st, _, e := stack.postDigest(ctx, d[:])
				statuses[i] = st
				errs[i] = e
			}(i)
		}
		wg.Wait()
		for i := 0; i < n; i++ {
			if errs[i] != nil {
				t.Fatalf("outage concurrent request %d hung/transport-errored: %v", i, errs[i])
			}
			if statuses[i] != http.StatusServiceUnavailable {
				t.Fatalf("outage concurrent request %d status = %d, want 503", i, statuses[i])
			}
		}

		// Card comes back: the next request rebuilds and succeeds.
		mod.setRemoved(false)
		recoveredDigest := digestOf("outage-recovered")
		status, body, err = stack.postDigest(context.Background(), recoveredDigest[:])
		if err != nil {
			t.Fatalf("recovery request transport error: %v", err)
		}
		if status != http.StatusOK {
			t.Fatalf("status after card return = %d, want 200; body: %s", status, body)
		}
		verifySignature(t, stack.pub, recoveredDigest[:], body)

		// And a small concurrent batch after recovery is fully served.
		const m = 4
		var wg2 sync.WaitGroup
		for i := 0; i < m; i++ {
			wg2.Add(1)
			go func(i int) {
				defer wg2.Done()
				d := digestOf(fmt.Sprintf("post-recovery-%d", i))
				st, b, e := stack.postDigest(context.Background(), d[:])
				if e != nil || st != http.StatusOK {
					t.Errorf("post-recovery request %d: status=%d err=%v", i, st, e)
					return
				}
				verifySignature(t, stack.pub, d[:], b)
			}(i)
		}
		wg2.Wait()
	})
}

// ---------------------------------------------------------------------------
// A4: termination-style shutdown stops admission, lets the in-progress
// signature finish, and closes the card session only afterwards.
// ---------------------------------------------------------------------------

func TestGracefulShutdown(t *testing.T) {
	mod := newSimCard(t, "SIM-SHUTDOWN", 0)
	mod.started = make(chan struct{}, 1)
	mod.release = make(chan struct{})
	cert, err := x509.ParseCertificate(mod.der)
	if err != nil {
		t.Fatal(err)
	}

	provider := &simCardProvider{mod: mod, cert: cert, der: mod.der}
	service := NewSigningService(provider)
	initial, err := provider.Open(context.Background())
	if err != nil {
		t.Fatalf("open card: %v", err)
	}
	service.Adopt(initial)
	service.Start()

	api, err := newQueuedSigningAPIHTTPHandler(cert, service)
	if err != nil {
		t.Fatal(err)
	}
	server := newSigningServer("127.0.0.1:0", signingMux(api), service, "", "")
	listener, err := server.listen()
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.serve(listener) }()
	base := "http://" + server.address()

	digest := digestOf("shutdown-in-flight")
	type requestResult struct {
		status int
		body   []byte
		err    error
	}
	inFlight := make(chan requestResult, 1)
	go func() {
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
			base+signingAPISignDigestPath, bytes.NewReader(digest[:]))
		if err != nil {
			inFlight <- requestResult{err: err}
			return
		}
		request.Header.Set(signRequestHeader, signRequestValue)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			inFlight <- requestResult{err: err}
			return
		}
		defer response.Body.Close()
		body, _ := io.ReadAll(response.Body)
		inFlight <- requestResult{status: response.StatusCode, body: body}
	}()

	waitForSignal(t, mod.started, 5*time.Second, "in-flight signature never started on the card")

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		shutdownDone <- server.shutdown(ctx)
	}()

	waitUntil(t, 5*time.Second, service.AdmissionClosed, "shutdown did not close queue admission")

	// The signature is still blocked on the gate; the card must not be closed
	// while it is in flight.
	time.Sleep(100 * time.Millisecond)
	counts := mod.counts()
	if counts.CloseSessions != 0 || counts.Destroys != 0 || counts.Logouts != 0 {
		t.Fatalf("card was torn down while a signature was in flight: %+v", counts)
	}

	close(mod.release)

	select {
	case result := <-inFlight:
		if result.err != nil {
			t.Fatalf("in-flight signature request failed during shutdown: %v", result.err)
		}
		if result.status != http.StatusOK {
			t.Fatalf("in-flight status = %d, want 200; body: %s", result.status, result.body)
		}
		verifySignature(t, cert.PublicKey.(*rsa.PublicKey), digest[:], result.body)
	case <-time.After(5 * time.Second):
		t.Fatal("the in-flight signature did not complete after the card gate was released")
	}

	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("graceful shutdown returned an error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("graceful shutdown did not complete")
	}

	events := mod.eventLog()
	lastSignEnd := -1
	firstTeardown := len(events)
	for i, event := range events {
		switch {
		case strings.HasSuffix(event, "Sign:end"):
			lastSignEnd = i
		case strings.HasSuffix(event, "Logout"), strings.HasSuffix(event, "CloseSession"), strings.HasSuffix(event, "Destroy"):
			if i < firstTeardown {
				firstTeardown = i
			}
		}
	}
	if lastSignEnd == -1 || lastSignEnd >= firstTeardown {
		t.Fatalf("card teardown happened before the in-flight Sign finished: %v", events)
	}

	// After shutdown the listener is gone and new signing work is rejected.
	if conn, dialErr := net.DialTimeout("tcp", server.address(), time.Second); dialErr == nil {
		_ = conn.Close()
		t.Fatal("the HTTP listener is still accepting connections after shutdown")
	}
	if _, err := service.SignDigest(context.Background(), digest[:]); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("SignDigest after shutdown error = %v, want ErrShuttingDown", err)
	}

	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("the serve goroutine did not return after Shutdown")
	}
}

// ---------------------------------------------------------------------------
// A6: health reflects card availability and recovery, at both health paths.
// ---------------------------------------------------------------------------

func TestHealthReflectsCard(t *testing.T) {
	mod := newSimCard(t, "SIM-HEALTH", 0)
	stack := newSigningStack(t, mod)

	checkHealth := func(path string) int {
		t.Helper()
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, stack.base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := stack.client.Do(request)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer response.Body.Close()
		body, _ := io.ReadAll(response.Body)
		if response.StatusCode == http.StatusOK {
			var decoded struct {
				Status string `json:"status"`
			}
			if jsonErr := json.Unmarshal(body, &decoded); jsonErr != nil || decoded.Status != "ok" {
				t.Fatalf("health body %q not ok: %v", body, jsonErr)
			}
		}
		return response.StatusCode
	}

	if code := checkHealth(signingAPIHealthPath); code != http.StatusOK {
		t.Fatalf("healthy card: /api/v1/signing/health status = %d, want 200", code)
	}
	if code := checkHealth(signingHealthPath); code != http.StatusOK {
		t.Fatalf("healthy card: /health status = %d, want 200", code)
	}

	mod.setRemoved(true)
	if code := checkHealth(signingAPIHealthPath); code != http.StatusServiceUnavailable {
		t.Fatalf("removed card: health status = %d, want 503", code)
	}

	mod.setRemoved(false)
	waitUntil(t, 5*time.Second, func() bool {
		return checkHealth(signingAPIHealthPath) == http.StatusOK
	}, "health did not return 200 after the card was restored")

	if code := checkHealth(signingHealthPath); code != http.StatusOK {
		t.Fatalf("restored card: /health status = %d, want 200", code)
	}
}

// TestSigningQueuePreservesArrivalOrder pins the FIFO contract directly at the
// queue boundary: jobs are enqueued in a fixed sequence and the card must see
// their digests in exactly that sequence, one at a time.
func TestSigningQueuePreservesArrivalOrder(t *testing.T) {
	mod := newSimCard(t, "SIM-FIFO", 2*time.Millisecond)
	cert, err := x509.ParseCertificate(mod.der)
	if err != nil {
		t.Fatal(err)
	}
	provider := &simCardProvider{mod: mod, cert: cert, der: mod.der}
	service := NewSigningService(provider)
	initial, err := provider.Open(context.Background())
	if err != nil {
		t.Fatalf("open simulated card: %v", err)
	}
	service.Adopt(initial)
	service.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = service.Close(ctx)
	})

	const n = 8
	digests := make([][sha256.Size]byte, n)
	jobs := make([]*queueJob, n)
	for i := range digests {
		digests[i] = digestOf(fmt.Sprintf("fifo-arrival-%02d", i))
		job, enqueueErr := service.queue.enqueue(signJob, context.Background(), digests[i][:])
		if enqueueErr != nil {
			t.Fatalf("enqueue %d: %v", i, enqueueErr)
		}
		jobs[i] = job
	}
	service.signalWake()

	publicKey := cert.PublicKey.(*rsa.PublicKey)
	for i, job := range jobs {
		select {
		case outcome := <-job.result:
			if outcome.err != nil {
				t.Fatalf("job %d failed: %v", i, outcome.err)
			}
			verifySignature(t, publicKey, digests[i][:], outcome.signature)
		case <-time.After(10 * time.Second):
			t.Fatalf("job %d did not complete", i)
		}
	}

	mod.mu.Lock()
	messages := append([][]byte(nil), mod.messages...)
	maxActive := mod.maxActive
	mod.mu.Unlock()

	if len(messages) != n {
		t.Fatalf("the card saw %d signatures, want %d", len(messages), n)
	}
	if maxActive != 1 {
		t.Fatalf("peak concurrent card Sign calls = %d, want 1", maxActive)
	}
	for i, message := range messages {
		if len(message) < sha256.Size {
			t.Fatalf("card message %d is too short", i)
		}
		seen := message[len(message)-sha256.Size:]
		if !bytes.Equal(seen, digests[i][:]) {
			t.Fatalf("signature order at position %d does not match arrival order", i)
		}
	}
}
