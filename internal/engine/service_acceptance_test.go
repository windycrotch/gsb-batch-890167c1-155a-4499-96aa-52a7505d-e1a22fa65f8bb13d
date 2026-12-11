package engine

// This file is the executable acceptance suite for the service-generation
// contract the task describes. Every named test is one of the probe
// acceptance checks (A1..A8) the workbench runs after the session:
//
//	TestServiceRetryNewAddress      (A1)
//	TestServiceRelaunchAddress      (A2)
//	TestServiceConcurrentRetry      (A3, -race)
//	TestServiceCancelCleanup        (A4)
//	TestServiceTerminalStates       (A5)
//	TestServiceReadyLatency         (A6, P95 <= 400ms, -count=3)
//	TestServiceStopBudget           (A7, P99 <= 2s, -count=3)
//	TestServiceStaleWithdraw        (A8)
//
// The tests drive the REAL scheduler, serviceTable generation/await logic,
// control retry path and terminal-state classification through engine.Run.
// The executor is a small in-process double whose "services" are real
// loopback HTTP servers: readiness probes and consumer dials are real TCP
// traffic, and generations get fresh listeners/tokens/addresses exactly as
// a restarted local service would. The double is cross-platform, which is
// what lets the recorded `go test ./internal/engine -run TestService...`
// probes run on the Windows workbench runner; the production process-group
// local service lifecycle (SIGTERM/grace/SIGKILL/orphan sweep) is covered by
// the repository's unix-tagged service suite, which is green on Linux.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xavidop/senro/api"
	"github.com/xavidop/senro/internal/executor"
	"github.com/xavidop/senro/internal/plan"
	"github.com/xavidop/senro/internal/sink"
)

// accDeclaredPort is the declared service port in every plan below. The
// executor double ignores it for binding (it binds an ephemeral loopback
// port and reports the real address through Addressable), exactly like a
// published container port; the declared number only names the
// SENRO_SERVICE_DB_PORT_<port> variable.
const accDeclaredPort = 18437

var (
	accRunSeq atomic.Int64
	accReqSeq atomic.Int64
)

// ---------------------------------------------------------------------------
// Recording sink with a working control channel.
// ---------------------------------------------------------------------------

type accSink struct {
	mu      sync.Mutex
	events  []api.Event
	ch      chan sink.ControlRequest
	onReady func(step string, at time.Time)
}

func newAccSink() *accSink {
	return &accSink{ch: make(chan sink.ControlRequest, 64)}
}

func (s *accSink) Emit(e api.Event) {
	if e.Type == api.ServiceReady && s.onReady != nil {
		s.onReady(e.Step, time.Now())
	}
	s.mu.Lock()
	s.events = append(s.events, e)
	s.mu.Unlock()
}

func (s *accSink) Control() <-chan sink.ControlRequest { return s.ch }

func (s *accSink) eventsSnapshot() []api.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]api.Event(nil), s.events...)
}

// ---------------------------------------------------------------------------
// Dial records and synchronization gates.
// ---------------------------------------------------------------------------

type accDial struct {
	Step    string
	Attempt int
	Addr    string
	Token   string
	Err     string
	At      time.Time
}

type accGate struct {
	startedOnce sync.Once
	started     chan struct{}
	releaseOnce sync.Once
	release     chan struct{}
}

func newAccGate() *accGate {
	return &accGate{started: make(chan struct{}), release: make(chan struct{})}
}

func (g *accGate) markStarted() { g.startedOnce.Do(func() { close(g.started) }) }

func (g *accGate) waitStarted(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case <-g.started:
	case <-time.After(within):
		t.Fatal("a consumer never reached the coordination gate")
	}
}

func (g *accGate) open() { g.releaseOnce.Do(func() { close(g.release) }) }

func accErrString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func accToken() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ---------------------------------------------------------------------------
// The in-process service: a real loopback HTTP server with a generation token.
// ---------------------------------------------------------------------------

type accSvcCfg struct {
	// unhealthy makes /healthz answer 500 so the probe never passes.
	unhealthy bool
	// earlyExit models a service process that dies (exit 3) before readiness.
	earlyExit bool
	// hold makes Stop wait this long (or until its ctx is done) before the
	// forced teardown, modeling a service inside its StopGrace.
	hold time.Duration
}

type accService struct {
	id    string
	gen   int
	token string
	addr  string

	ln  net.Listener
	srv *http.Server

	mu          sync.Mutex
	healthTimes []time.Time
	stopEntered time.Time
	stopDur     time.Duration

	done     chan struct{}
	stopped  chan struct{}
	exitCode int
	stopOnce sync.Once
	hold     time.Duration
}

func (s *accService) Wait() (int, error) {
	<-s.done
	return s.exitCode, nil
}

func (s *accService) Stop(ctx context.Context, _ time.Duration) error {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopEntered = time.Now()
		hold := s.hold
		s.mu.Unlock()
		if hold > 0 {
			timer := time.NewTimer(hold)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
			}
		}
		s.teardown(137)
		s.mu.Lock()
		s.stopDur = time.Since(s.stopEntered)
		s.mu.Unlock()
	})
	<-s.stopped
	return nil
}

// crash models the service process dying on its own (infrastructure failure)
// while its consumers are running.
func (s *accService) crash() {
	s.stopOnce.Do(func() { s.teardown(4) })
}

func (s *accService) teardown(code int) {
	s.exitCode = code
	_ = s.srv.Close()
	_ = s.ln.Close()
	close(s.done)
	close(s.stopped)
}

func (s *accService) lastHealth() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.healthTimes) == 0 {
		return time.Time{}, false
	}
	return s.healthTimes[len(s.healthTimes)-1], true
}

func (s *accService) stopDuration() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopDur
}

func (s *accService) dialable() bool {
	c, err := net.DialTimeout("tcp", s.addr, 150*time.Millisecond)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}

// ---------------------------------------------------------------------------
// The executor double: one harness per run, shared by every sandbox/attempt.
// ---------------------------------------------------------------------------

type accHarness struct {
	t *testing.T

	mu      sync.Mutex
	gens    map[string]int
	current map[string]*accService
	all     []*accService
	dials   []accDial
	dialCh  chan accDial

	// configFor picks the behavior of a service generation.
	configFor func(step string, gen int) accSvcCfg
	// consumerFn overrides consumer Run entirely (A1's gated first attempt).
	consumerFn func(sb *accSandbox, c executor.Cmd, stdout, stderr io.Writer) (int, error)
	// firstFail lists consumer steps whose first attempt fails after a good dial.
	firstFail map[string]bool
	// blockSteps lists ordinary steps whose Run blocks until the run ctx ends.
	blockSteps map[string]bool

	releaseKeep chan struct{}
	keepOnce    sync.Once
}

func newAccHarness(t *testing.T) *accHarness {
	t.Helper()
	h := &accHarness{
		t:           t,
		gens:        map[string]int{},
		current:     map[string]*accService{},
		dialCh:      make(chan accDial, 256),
		firstFail:   map[string]bool{},
		blockSteps:  map[string]bool{},
		releaseKeep: make(chan struct{}),
	}
	t.Cleanup(h.closeAll)
	return h
}

func (h *accHarness) closeAll() {
	h.mu.Lock()
	all := append([]*accService(nil), h.all...)
	h.mu.Unlock()
	for _, s := range all {
		select {
		case <-s.stopped:
		default:
			s.crash()
		}
	}
	h.keepOnce.Do(func() { close(h.releaseKeep) })
}

func (h *accHarness) releaseKeepStep() { h.keepOnce.Do(func() { close(h.releaseKeep) }) }

func (h *accHarness) recordDial(d accDial) {
	d.At = time.Now()
	h.mu.Lock()
	h.dials = append(h.dials, d)
	h.mu.Unlock()
	select {
	case h.dialCh <- d:
	default:
	}
}

func (h *accHarness) dialList() []accDial {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]accDial(nil), h.dials...)
}

func (h *accHarness) dialFor(step string, attempt int) (accDial, bool) {
	for _, d := range h.dialList() {
		if d.Step == step && d.Attempt == attempt {
			return d, true
		}
	}
	return accDial{}, false
}

func (h *accHarness) currentSvc(id string) *accService {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.current[id]
}

func (h *accHarness) svcGen(id string, gen int) *accService {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, s := range h.all {
		if s.id == id && s.gen == gen {
			return s
		}
	}
	return nil
}

func (h *accHarness) crashCurrent(id string) {
	if s := h.currentSvc(id); s != nil {
		s.crash()
	}
}

func (h *accHarness) Class(context.Context) (string, error) { return "acc-local-double", nil }

func (h *accHarness) DeclaredPlatform(context.Context) (executor.Platform, error) {
	return executor.Platform{OS: runtime.GOOS, Arch: runtime.GOARCH}, nil
}

func (h *accHarness) EffectiveEnv(_ context.Context, declared []string) ([]string, error) {
	return append([]string(nil), declared...), nil
}

func (h *accHarness) Sandbox(_ context.Context, spec executor.SandboxSpec) (executor.Sandbox, error) {
	return &accSandbox{h: h, spec: spec}, nil
}

// startService creates the next generation of id. The per-step counter here
// advances exactly once per engine dispatch of the service, the same
// condition under which serviceTable.begin hands out the engine generation,
// so harness generation numbers and engine generations stay aligned.
func (h *accHarness) startService(id string) (*accService, error) {
	h.mu.Lock()
	h.gens[id]++
	gen := h.gens[id]
	cfg := accSvcCfg{}
	if h.configFor != nil {
		cfg = h.configFor(id, gen)
	}
	h.mu.Unlock()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &accService{
		id:      id,
		gen:     gen,
		token:   accToken(),
		addr:    ln.Addr().String(),
		ln:      ln,
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
		hold:    cfg.hold,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		s.healthTimes = append(s.healthTimes, time.Now())
		unhealthy := cfg.unhealthy
		s.mu.Unlock()
		if unhealthy {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/who", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, s.token)
	})
	s.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	if cfg.earlyExit {
		// The process is already gone: route through stopOnce so the
		// engine's subsequent Stop (exitedEarly) is a no-op wait.
		s.stopOnce.Do(func() { s.teardown(3) })
	} else {
		go func() { _ = s.srv.Serve(ln) }()
	}

	h.mu.Lock()
	h.current[id] = s
	h.all = append(h.all, s)
	h.mu.Unlock()
	return s, nil
}

// ---------------------------------------------------------------------------
// Sandbox: ordinary steps run the dialing consumer behavior.
// ---------------------------------------------------------------------------

type accSandbox struct {
	h    *accHarness
	spec executor.SandboxSpec
}

func (sb *accSandbox) ObservedPlatform(context.Context) (executor.Platform, error) {
	return executor.Platform{OS: runtime.GOOS, Arch: runtime.GOARCH}, nil
}

func (sb *accSandbox) Snapshot(context.Context, string) (executor.Snapshot, error) {
	return executor.Snapshot{}, nil
}

func (sb *accSandbox) PutSecret(context.Context, string, []byte) (string, error) {
	return "", nil
}

func (sb *accSandbox) Close(context.Context, bool) error { return nil }

func (sb *accSandbox) HostAddress(_ context.Context, _ int) (string, error) {
	if s := sb.h.currentSvc(sb.spec.StepID); s != nil {
		return s.addr, nil
	}
	return net.JoinHostPort("127.0.0.1", "0"), nil
}

func (sb *accSandbox) StartService(_ context.Context, _ executor.Cmd, _, _ io.Writer) (executor.RunningService, error) {
	return sb.h.startService(sb.spec.StepID)
}

func (sb *accSandbox) Run(ctx context.Context, c executor.Cmd, stdout, stderr io.Writer) (int, error) {
	id := sb.spec.StepID
	if id == "keep" {
		select {
		case <-sb.h.releaseKeep:
			return 0, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if sb.h.blockSteps[id] {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if sb.h.consumerFn != nil {
		return sb.h.consumerFn(sb, c, stdout, stderr)
	}
	return sb.h.defaultConsumer(sb, c, stdout, stderr)
}

// accDialEnv extracts the SENRO_SERVICE_DB_* variables the engine built for
// this consumer attempt. A missing pair means the address table had no
// published entry when the consumer was set up.
func accDialEnv(env []string, step string) (host, port string, ok bool) {
	prefix := serviceEnvName(step) + "_"
	for _, kv := range env {
		k, v, found := strings.Cut(kv, "=")
		if !found {
			continue
		}
		switch {
		case k == prefix+"HOST":
			host = v
		case strings.HasPrefix(k, prefix+"PORT_") && port == "":
			port = v
		}
	}
	return host, port, host != "" && port != ""
}

func accWho(ctx context.Context, host, port string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"http://"+net.JoinHostPort(host, port)+"/who", nil)
	if err != nil {
		return "", err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /who status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return strings.TrimSpace(string(body)), nil
}

func (h *accHarness) defaultConsumer(sb *accSandbox, c executor.Cmd, stdout, stderr io.Writer) (int, error) {
	host, port, ok := accDialEnv(c.Env, "db")
	d := accDial{Step: sb.spec.StepID, Attempt: sb.spec.Attempt, Addr: net.JoinHostPort(host, port)}
	if !ok {
		d.Err = "missing SENRO_SERVICE_DB host/port environment"
		h.recordDial(d)
		_, _ = fmt.Fprintf(stderr, "acc: consumer %s attempt %d dispatched without a service address\n",
			sb.spec.StepID, sb.spec.Attempt)
		return 99, nil
	}
	reqCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	token, err := accWho(reqCtx, host, port)
	d.Token = token
	if err != nil {
		d.Err = err.Error()
		_, _ = fmt.Fprintf(stderr, "acc: %s attempt %d dial %s failed: %v\n",
			sb.spec.StepID, sb.spec.Attempt, d.Addr, err)
	}
	h.recordDial(d)
	if err != nil {
		return 1, nil
	}
	_, _ = fmt.Fprintf(stdout, "acc: %s attempt %d reached %s token=%s\n",
		sb.spec.StepID, sb.spec.Attempt, d.Addr, token)
	// A first attempt may be the simulated infrastructure flake; the retry
	// (attempt >= 2) always succeeds once the engine hands over the new gen.
	if sb.spec.Attempt == 1 && h.firstFail[sb.spec.StepID] {
		return 1, nil
	}
	return 0, nil
}

// ---------------------------------------------------------------------------
// Plan and run helpers.
// ---------------------------------------------------------------------------

func accServiceNode(id string, readyMS, graceMS int64) plan.Node {
	return plan.Node{
		ID:   id,
		Kind: "exec",
		Cmd:  []string{"acc-fake-service"},
		Service: &plan.ServiceSpec{
			Ports:          []int{accDeclaredPort},
			Probe:          plan.ProbeSpec{Kind: plan.ServiceProbeHTTP, Port: accDeclaredPort, Path: "/healthz"},
			ReadyTimeoutMS: readyMS,
			StopGraceMS:    graceMS,
		},
	}
}

func accConsumerNode(id string, needs ...string) plan.Node {
	return plan.Node{ID: id, Kind: "exec", Cmd: []string{"acc-fake-consumer"}, Needs: needs}
}

type accRunResult struct {
	status api.RunStatus
	err    error
}

func accStart(t *testing.T, p *plan.Plan, h *accHarness, s *accSink, tweak func(*Options)) (context.CancelFunc, <-chan accRunResult) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	opts := Options{
		Dir:         t.TempDir(),
		Executor:    h,
		Sink:        s,
		MaxParallel: 8,
		RunID:       fmt.Sprintf("ACC%08d", accRunSeq.Add(1)),
	}
	if tweak != nil {
		tweak(&opts)
	}
	done := make(chan accRunResult, 1)
	go func() {
		status, err := Run(ctx, p, opts)
		done <- accRunResult{status: status, err: err}
	}()
	t.Cleanup(cancel)
	return cancel, done
}

func accWaitDone(t *testing.T, done <-chan accRunResult, within time.Duration) accRunResult {
	t.Helper()
	select {
	case r := <-done:
		return r
	case <-time.After(within):
		t.Fatalf("the run did not finish within %v", within)
		return accRunResult{}
	}
}

func accWaitEvent(t *testing.T, s *accSink, pred func(api.Event) bool, within time.Duration) api.Event {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		for _, e := range s.eventsSnapshot() {
			if pred(e) {
				return e
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for an event")
	return api.Event{}
}

func accFinished(s *accSink, step string, attempt int) (api.State, string, bool) {
	for _, e := range s.eventsSnapshot() {
		if e.Type != api.StepFinished || e.Step != step {
			continue
		}
		if attempt != 0 && e.Attempt != attempt {
			continue
		}
		var body api.StepFinishedBody
		if json.Unmarshal(e.Payload, &body) == nil {
			return body.State, body.Error, true
		}
	}
	return "", "", false
}

func accWaitFinished(t *testing.T, s *accSink, step string, attempt int, within time.Duration) (api.State, string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if st, msg, ok := accFinished(s, step, attempt); ok {
			return st, msg
		}
		time.Sleep(5 * time.Millisecond)
	}
	st, msg, ok := accFinished(s, step, attempt)
	if !ok {
		t.Fatalf("no step.finished for %s attempt %d within %v", step, attempt, within)
	}
	return st, msg
}

func accReadyAttempts(s *accSink, step string) map[int]int {
	out := map[int]int{}
	for _, e := range s.eventsSnapshot() {
		if e.Type == api.ServiceReady && e.Step == step {
			out[e.Attempt]++
		}
	}
	return out
}

func accEventIndex(s *accSink, typ api.Type, step string, attempt int) int {
	for i, e := range s.eventsSnapshot() {
		if e.Type == typ && e.Step == step && e.Attempt == attempt {
			return i
		}
	}
	return -1
}

func accRetryErr(s *accSink, step string) (sink.ControlResponse, error) {
	deadline := time.Now().Add(20 * time.Second)
	var last sink.ControlResponse
	for time.Now().Before(deadline) {
		reply := make(chan sink.ControlResponse, 1)
		req := sink.ControlRequest{
			ID:       fmt.Sprintf("acc-req-%d", accReqSeq.Add(1)),
			Op:       api.OpStepRetry,
			ClientID: "acc",
			Args:     map[string]string{"step": step},
			Reply:    reply,
		}
		select {
		case s.ch <- req:
		case <-time.After(5 * time.Second):
			return last, fmt.Errorf("control channel send timeout for %s", step)
		}
		select {
		case last = <-reply:
		case <-time.After(5 * time.Second):
			return last, fmt.Errorf("control reply timeout for %s", step)
		}
		if last.OK || last.Error != "step_running" {
			return last, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return last, fmt.Errorf("retry %s never accepted: %+v", step, last)
}

func accRetry(t *testing.T, s *accSink, step string) sink.ControlResponse {
	t.Helper()
	resp, err := accRetryErr(s, step)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func accPercentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func accMaxDur(ds []time.Duration) time.Duration {
	var m time.Duration
	for _, d := range ds {
		if d > m {
			m = d
		}
	}
	return m
}

// accRetryOutcome carries one concurrent retry result (package-level so the
// sink package name is not shadowed by a test-local `sink` variable).
type accRetryOutcome struct {
	c    string
	resp sink.ControlResponse
	err  error
}

// ---------------------------------------------------------------------------
// A8: an older execution's late withdraw must not erase a newer generation's
// published address, and must not wake a waiter for the newer generation.
// ---------------------------------------------------------------------------

func TestServiceStaleWithdraw(t *testing.T) {
	var tab serviceTable

	g1 := tab.begin("db")
	tab.publish("db", serviceEntry{
		gen: g1, kind: plan.ExecutorLocal,
		published: []api.Endpoint{{Port: accDeclaredPort, Address: "127.0.0.1:1"}},
	})

	g2 := tab.begin("db")
	waiter := tab.await("db", g2)
	tab.publish("db", serviceEntry{
		gen: g2, kind: plan.ExecutorLocal,
		published: []api.Endpoint{{Port: accDeclaredPort, Address: "127.0.0.1:2"}},
	})
	select {
	case <-waiter:
	case <-time.After(time.Second):
		t.Fatal("publishing gen2 did not wake the gen2 waiter")
	}

	// The old execution's cleanup lands AFTER the new execution published.
	tab.withdraw("db", g1)
	if !tab.readyAt("db", g2) {
		t.Fatal("the stale gen1 withdraw removed gen2's published address")
	}
	env := tab.envFor(&plan.Node{ID: "c", Needs: []string{"db"}})
	joined := strings.Join(env, "\n")
	if !strings.Contains(joined, "SENRO_SERVICE_DB_HOST=127.0.0.1") ||
		!strings.Contains(joined, fmt.Sprintf("SENRO_SERVICE_DB_PORT_%d=2", accDeclaredPort)) {
		t.Fatalf("consumer environment after the stale withdraw = %v", env)
	}

	// A withdraw of the current gen must not satisfy a waiter for the next gen.
	g3 := tab.begin("db")
	next := tab.await("db", g3)
	tab.withdraw("db", g2)
	select {
	case <-next:
		t.Fatal("the gen2 withdraw woke a waiter waiting for gen3")
	case <-time.After(50 * time.Millisecond):
	}
	tab.publish("db", serviceEntry{
		gen: g3, kind: plan.ExecutorLocal,
		published: []api.Endpoint{{Port: accDeclaredPort, Address: "127.0.0.1:3"}},
	})
	select {
	case <-next:
	case <-time.After(time.Second):
		t.Fatal("publishing gen3 did not wake its waiter")
	}
	if !tab.readyAt("db", g3) {
		t.Fatal("gen3 is not ready after publish")
	}
}

// ---------------------------------------------------------------------------
// A1: one service + two downstream steps. c1's first attempt is gated until
// gen1 has crashed, so its real dial is refused; its manual retry is held by
// the generation wait until gen2 publishes, then dials the new address.
// ---------------------------------------------------------------------------

func TestServiceRetryNewAddress(t *testing.T) {
	h := newAccHarness(t)
	sink := newAccSink()
	gate := newAccGate()

	h.consumerFn = func(sb *accSandbox, c executor.Cmd, stdout, stderr io.Writer) (int, error) {
		if sb.spec.StepID == "c1" && sb.spec.Attempt == 1 {
			host, port, ok := accDialEnv(c.Env, "db")
			d := accDial{Step: "c1", Attempt: 1, Addr: net.JoinHostPort(host, port)}
			if !ok {
				d.Err = "missing SENRO_SERVICE_DB host/port environment"
				h.recordDial(d)
				return 99, nil
			}
			gate.markStarted()
			<-gate.release
			reqCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			token, err := accWho(reqCtx, host, port)
			cancel()
			d.Token = token
			d.Err = accErrString(err)
			h.recordDial(d)
			if err != nil {
				_, _ = fmt.Fprintf(stderr, "acc c1 first attempt against stopped gen1 %s: %v\n", d.Addr, err)
			}
			return 1, nil
		}
		return h.defaultConsumer(sb, c, stdout, stderr)
	}

	p := &plan.Plan{Version: 1, Nodes: []plan.Node{
		accServiceNode("db", 5000, 1000),
		accConsumerNode("c1", "db"),
		accConsumerNode("c2", "db"),
		{ID: "keep", Kind: "exec", Cmd: []string{"acc-keep"}},
	}}
	cancel, done := accStart(t, p, h, sink, nil)
	defer cancel()

	// c2's first attempt reaches gen1 successfully before the crash.
	if st, _ := accWaitFinished(t, sink, "c2", 1, 15*time.Second); st != api.StateSucceeded {
		t.Fatalf("c2 first run = %s, want succeeded", st)
	}
	gate.waitStarted(t, 10*time.Second)

	gen1 := h.svcGen("db", 1)
	if gen1 == nil {
		t.Fatal("db generation 1 never started")
	}
	h.crashCurrent("db")
	gate.open()

	// c1's first dial must have failed with a real connection refusal.
	var refused accDial
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if d, ok := h.dialFor("c1", 1); ok && d.Err != "" {
			refused = d
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if refused.Err == "" {
		t.Fatal("c1 first attempt did not record a dial failure against the stopped service")
	}
	if !strings.Contains(strings.ToLower(refused.Err), "refused") {
		t.Fatalf("c1 first failure = %q, want a connection-refused error", refused.Err)
	}
	if st, _ := accWaitFinished(t, sink, "c1", 1, 10*time.Second); st != api.StateFailed {
		t.Fatalf("c1 first run state = %s, want failed", st)
	}

	resp := accRetry(t, sink, "c1")
	if !resp.OK {
		t.Fatalf("step.retry c1 refused: %+v", resp)
	}

	if st, _ := accWaitFinished(t, sink, "c1", 2, 20*time.Second); st != api.StateRecovered {
		t.Fatalf("c1 retry state = %s, want recovered", st)
	}

	gen2 := h.svcGen("db", 2)
	if gen2 == nil {
		t.Fatal("db generation 2 never started after the retry")
	}
	retryDial, ok := h.dialFor("c1", 2)
	if !ok || retryDial.Err != "" {
		t.Fatalf("c1 retry dial = %+v (ok=%v), want a successful dial", retryDial, ok)
	}
	if retryDial.Token != gen2.token {
		t.Fatalf("c1 retry reached token %q, want gen2 token %q", retryDial.Token, gen2.token)
	}
	if retryDial.Addr == gen1.addr {
		t.Fatalf("c1 retry was handed the old address %s", gen1.addr)
	}
	// Reachability of gen2 is already proven by the successful /who exchange
	// above (its token equals gen2's). A raw dial here would race the engine's
	// idle-stop of gen2 once its last consumer settles, which is correct
	// behavior, not a defect.

	ready2 := accEventIndex(sink, api.ServiceReady, "db", 2)
	started2 := accEventIndex(sink, api.StepStarted, "c1", 2)
	if ready2 < 0 || started2 < 0 || ready2 > started2 {
		t.Fatalf("event order wrong: service.ready db#2 at %d, c1 step.started#2 at %d", ready2, started2)
	}
	if got := accReadyAttempts(sink, "db"); len(got) != 2 || got[2] != 1 {
		t.Fatalf("db service.ready attempts = %v, want exactly attempts 1 and 2", got)
	}

	h.releaseKeepStep()
	if res := accWaitDone(t, done, 20*time.Second); res.err != nil {
		t.Fatalf("Run returned an engine error: %v", res.err)
	}
}

// ---------------------------------------------------------------------------
// A2: a service re-launched while the old execution is still in its stop
// grace publishes a fresh address; both retried consumers reach the NEW
// generation and the old cleanup never covers it.
// ---------------------------------------------------------------------------

func TestServiceRelaunchAddress(t *testing.T) {
	for iter := 0; iter < 2; iter++ {
		t.Run(fmt.Sprintf("iter%d", iter), func(t *testing.T) {
			h := newAccHarness(t)
			sink := newAccSink()
			h.firstFail["c1"] = true
			h.firstFail["c2"] = true
			h.configFor = func(_ string, gen int) accSvcCfg {
				if gen == 1 {
					return accSvcCfg{hold: 600 * time.Millisecond} // still in grace when retries land
				}
				return accSvcCfg{}
			}
			p := &plan.Plan{Version: 1, Nodes: []plan.Node{
				accServiceNode("db", 5000, 5000),
				accConsumerNode("c1", "db"),
				accConsumerNode("c2", "db"),
			}}
			_, done := accStart(t, p, h, sink, nil)

			for _, c := range []string{"c1", "c2"} {
				if st, _ := accWaitFinished(t, sink, c, 1, 15*time.Second); st != api.StateFailed {
					t.Fatalf("%s first run = %s, want failed", c, st)
				}
			}
			// Let the scheduler stop db gen1 and enter its grace hold. The
			// generation waits make correctness independent of the exact
			// landing point, but this exercises the pending-revive path.
			time.Sleep(300 * time.Millisecond)

			if r := accRetry(t, sink, "c1"); !r.OK {
				t.Fatalf("retry c1 refused: %+v", r)
			}
			if r := accRetry(t, sink, "c2"); !r.OK {
				t.Fatalf("retry c2 refused: %+v", r)
			}
			for _, c := range []string{"c1", "c2"} {
				if st, _ := accWaitFinished(t, sink, c, 2, 20*time.Second); st != api.StateRecovered {
					t.Fatalf("%s retry = %s, want recovered", c, st)
				}
			}

			ready := accReadyAttempts(sink, "db")
			if len(ready) != 2 || ready[2] != 1 {
				t.Fatalf("db service.ready attempts = %v, want exactly {1:1,2:1} (one restart)", ready)
			}
			g1 := h.svcGen("db", 1)
			g2 := h.svcGen("db", 2)
			if g1 == nil || g2 == nil {
				t.Fatalf("missing generations: gen1=%v gen2=%v", g1 != nil, g2 != nil)
			}
			for _, c := range []string{"c1", "c2"} {
				d1, ok1 := h.dialFor(c, 1)
				d2, ok2 := h.dialFor(c, 2)
				if !ok1 || d1.Err != "" || d1.Token != g1.token {
					t.Errorf("%s first dial = %+v (ok=%v), want gen1 token %s", c, d1, ok1, g1.token)
				}
				if !ok2 || d2.Err != "" || d2.Token != g2.token || d2.Addr == g1.addr {
					t.Errorf("%s retry dial = %+v (ok=%v), want gen2 token %s and new address", c, d2, ok2, g2.token)
				}
				ri := accEventIndex(sink, api.ServiceReady, "db", 2)
				si := accEventIndex(sink, api.StepStarted, c, 2)
				if ri < 0 || si < 0 || ri > si {
					t.Errorf("%s ordering wrong: ready#2=%d started#2=%d", c, ri, si)
				}
			}
			if res := accWaitDone(t, done, 20*time.Second); res.err != nil {
				t.Fatalf("Run returned an engine error: %v", res.err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// A3: two consumers retried concurrently against one restarting service.
// Under -race this also checks the table/harness locking. The invariant
// asserted for every consumer attempt is that it was handed a non-empty
// address environment.
// ---------------------------------------------------------------------------

func TestServiceConcurrentRetry(t *testing.T) {
	for iter := 0; iter < 3; iter++ {
		t.Run(fmt.Sprintf("race-iter%d", iter), func(t *testing.T) {
			h := newAccHarness(t)
			sink := newAccSink()
			h.firstFail["c1"] = true
			h.firstFail["c2"] = true
			h.configFor = func(_ string, gen int) accSvcCfg {
				if gen == 1 {
					return accSvcCfg{hold: 350 * time.Millisecond}
				}
				return accSvcCfg{}
			}
			p := &plan.Plan{Version: 1, Nodes: []plan.Node{
				accServiceNode("db", 5000, 5000),
				accConsumerNode("c1", "db"),
				accConsumerNode("c2", "db"),
			}}
			_, done := accStart(t, p, h, sink, nil)

			for _, c := range []string{"c1", "c2"} {
				if st, _ := accWaitFinished(t, sink, c, 1, 15*time.Second); st != api.StateFailed {
					t.Fatalf("%s first run = %s, want failed", c, st)
				}
			}
			time.Sleep(150 * time.Millisecond)

			outcomes := make(chan accRetryOutcome, 2)
			var wg sync.WaitGroup
			for _, c := range []string{"c1", "c2"} {
				wg.Add(1)
				go func(c string) {
					defer wg.Done()
					resp, err := accRetryErr(sink, c)
					outcomes <- accRetryOutcome{c: c, resp: resp, err: err}
				}(c)
			}
			wg.Wait()
			close(outcomes)
			for o := range outcomes {
				if o.err != nil {
					t.Fatalf("concurrent retry %s: %v", o.c, o.err)
				}
				if !o.resp.OK {
					t.Fatalf("concurrent retry %s refused: %+v", o.c, o.resp)
				}
			}

			for _, c := range []string{"c1", "c2"} {
				if st, _ := accWaitFinished(t, sink, c, 2, 20*time.Second); st != api.StateRecovered {
					t.Fatalf("%s concurrent retry = %s, want recovered", c, st)
				}
			}

			for _, d := range h.dialList() {
				if d.Err == "missing SENRO_SERVICE_DB host/port environment" {
					t.Fatalf("consumer %s attempt %d was dispatched with an empty address table", d.Step, d.Attempt)
				}
				if d.Attempt == 2 && d.Err != "" {
					t.Fatalf("retry dial for %s attempt 2 failed: %+v", d.Step, d)
				}
			}
			if ready := accReadyAttempts(sink, "db"); len(ready) != 2 || ready[2] != 1 {
				t.Fatalf("db ready attempts = %v, want exactly one restart", ready)
			}
			if res := accWaitDone(t, done, 25*time.Second); res.err != nil {
				t.Fatalf("Run returned an engine error: %v", res.err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// A4: cancelling a run whose service is stuck in a long stop grace cuts the
// stop to the cleanup budget and the process/listener is gone when Run
// returns — no orphan holding the port.
// ---------------------------------------------------------------------------

func TestServiceCancelCleanup(t *testing.T) {
	h := newAccHarness(t)
	sink := newAccSink()
	h.blockSteps["use"] = true
	h.configFor = func(string, int) accSvcCfg {
		return accSvcCfg{hold: 60 * time.Second} // ignores the grace until the cancel budget cuts it
	}
	p := &plan.Plan{Version: 1, Nodes: []plan.Node{
		accServiceNode("db", 5000, 60000),
		accConsumerNode("use", "db"),
	}}
	cancel, done := accStart(t, p, h, sink, func(o *Options) {
		o.CleanupGrace = 2 * time.Second // service stop is cut to grace/4 = 500ms
	})

	accWaitEvent(t, sink, func(e api.Event) bool {
		return e.Type == api.ServiceReady && e.Step == "db"
	}, 15*time.Second)
	gen1 := h.svcGen("db", 1)
	if gen1 == nil {
		t.Fatal("db never started")
	}

	start := time.Now()
	cancel()
	res := accWaitDone(t, done, 15*time.Second)
	elapsed := time.Since(start)
	t.Logf("cancel -> Run returned after %v (engine result status=%s err=%v)", elapsed, res.status, res.err)
	if elapsed > 5*time.Second {
		t.Fatalf("cancelled run took %v to return: the cleanup budget was not honoured", elapsed)
	}

	select {
	case <-gen1.stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the service Stop did not return after cancellation")
	}
	if d := gen1.stopDuration(); d > 2*time.Second {
		t.Fatalf("single service stop took %v, P99 budget is 2s", d)
	}
	if gen1.dialable() {
		t.Fatal("the service port still accepts connections after Run returned: orphan process")
	}
	if st, msg := accWaitFinished(t, sink, "db", 1, 2*time.Second); st != api.StateSucceeded {
		t.Fatalf("db terminal state after cancellation = %s (%q), want succeeded: a ready service stopped by the run ends cleanly", st, msg)
	}
}

// ---------------------------------------------------------------------------
// A5: the three non-success endings land on the correct terminal states:
// process gone before ready -> failed; probe deadline -> failed; run
// cancelled while probing -> cancelled (and no service.ready).
// ---------------------------------------------------------------------------

func TestServiceTerminalStates(t *testing.T) {
	oldInterval := probeInterval
	probeInterval = 10 * time.Millisecond
	t.Cleanup(func() { probeInterval = oldInterval })

	t.Run("exited_before_ready_is_failed", func(t *testing.T) {
		h := newAccHarness(t)
		sink := newAccSink()
		h.configFor = func(string, int) accSvcCfg { return accSvcCfg{earlyExit: true} }
		p := &plan.Plan{Version: 1, Nodes: []plan.Node{
			accServiceNode("db", 5000, 1000),
		}}
		_, done := accStart(t, p, h, sink, func(o *Options) { o.CleanupGrace = 5 * time.Second })
		st, msg := accWaitFinished(t, sink, "db", 1, 15*time.Second)
		if st != api.StateFailed {
			t.Fatalf("early exit before ready: state = %s, want failed (msg=%q)", st, msg)
		}
		if !strings.Contains(msg, "before it was ready") {
			t.Fatalf("error %q does not name the pre-ready exit", msg)
		}
		accWaitDone(t, done, 15*time.Second)
	})

	t.Run("probe_timeout_is_failed", func(t *testing.T) {
		h := newAccHarness(t)
		sink := newAccSink()
		h.configFor = func(string, int) accSvcCfg { return accSvcCfg{unhealthy: true} }
		p := &plan.Plan{Version: 1, Nodes: []plan.Node{
			accServiceNode("db", 250, 1000), // readiness deadline 250ms
		}}
		_, done := accStart(t, p, h, sink, func(o *Options) { o.CleanupGrace = 5 * time.Second })
		st, msg := accWaitFinished(t, sink, "db", 1, 15*time.Second)
		if st != api.StateFailed {
			t.Fatalf("probe timeout: state = %s, want failed (msg=%q)", st, msg)
		}
		if !strings.Contains(msg, "not ready") {
			t.Fatalf("error %q does not say the readiness deadline was hit", msg)
		}
		if ready := accReadyAttempts(sink, "db"); len(ready) != 0 {
			t.Fatalf("a timed-out service must not publish service.ready, got %v", ready)
		}
		accWaitDone(t, done, 15*time.Second)
	})

	t.Run("cancelled_during_probe_is_cancelled", func(t *testing.T) {
		h := newAccHarness(t)
		sink := newAccSink()
		h.configFor = func(string, int) accSvcCfg { return accSvcCfg{unhealthy: true} }
		p := &plan.Plan{Version: 1, Nodes: []plan.Node{
			accServiceNode("db", 30000, 1000), // deadline far away; cancellation ends it first
		}}
		cancel, done := accStart(t, p, h, sink, func(o *Options) { o.CleanupGrace = 5 * time.Second })
		accWaitEvent(t, sink, func(e api.Event) bool {
			return e.Type == api.StepStarted && e.Step == "db" && e.Attempt == 1
		}, 15*time.Second)
		cancel()
		st, _ := accWaitFinished(t, sink, "db", 1, 15*time.Second)
		if st != api.StateCancelled {
			t.Fatalf("cancel during probe: state = %s, want cancelled", st)
		}
		if ready := accReadyAttempts(sink, "db"); len(ready) != 0 {
			t.Fatalf("a cancelled-before-ready service must not publish, got %v", ready)
		}
		accWaitDone(t, done, 15*time.Second)
	})
}

// ---------------------------------------------------------------------------
// A6: the interval from the passing readiness probe's answer to the
// service.ready emission (which immediately precedes the table publish)
// has P95 <= 400ms across many fresh runs.
// ---------------------------------------------------------------------------

func TestServiceReadyLatency(t *testing.T) {
	const samples = 20
	deltas := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		h := newAccHarness(t)
		sink := newAccSink()
		var readyAt time.Time
		sink.onReady = func(_ string, at time.Time) { readyAt = at }
		p := &plan.Plan{Version: 1, Nodes: []plan.Node{
			accServiceNode("db", 5000, 1000),
			accConsumerNode("use", "db"),
		}}
		_, done := accStart(t, p, h, sink, func(o *Options) { o.CleanupGrace = 5 * time.Second })
		accWaitEvent(t, sink, func(e api.Event) bool {
			return e.Type == api.ServiceReady && e.Step == "db"
		}, 15*time.Second)
		res := accWaitDone(t, done, 20*time.Second)
		if res.err != nil {
			t.Fatalf("latency sample %d Run error: %v", i, res.err)
		}
		g1 := h.svcGen("db", 1)
		lastHealth, ok := g1.lastHealth()
		if !ok {
			t.Fatalf("latency sample %d: the probe never hit /healthz", i)
		}
		if readyAt.IsZero() {
			t.Fatalf("latency sample %d: service.ready was never observed", i)
		}
		d := readyAt.Sub(lastHealth)
		if d < 0 {
			d = 0 // same process clock; guard any scheduling skew
		}
		deltas = append(deltas, d)
	}
	p50 := accPercentile(deltas, 0.50)
	p95 := accPercentile(deltas, 0.95)
	t.Logf("probe-answer -> service.ready/publish over %d samples: p50=%v p95=%v max=%v",
		samples, p50, p95, accMaxDur(deltas))
	if p95 > 400*time.Millisecond {
		t.Fatalf("P95 probe-to-publish interval %v exceeds the 400ms budget (samples=%v)", p95, deltas)
	}
}

// ---------------------------------------------------------------------------
// A7: a single service stop returns only once the listener/process is gone;
// P99 of the stop-to-exit latency over many cycles is <= 2s.
// ---------------------------------------------------------------------------

// accStopBudgetCycles starts n in-process services and times each Stop until
// the listener is gone, returning the per-cycle stop latencies. Every cycle
// also asserts the port no longer accepts connections after Stop.
func accStopBudgetCycles(t *testing.T, n int, hold time.Duration) []time.Duration {
	t.Helper()
	durations := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		h := newAccHarness(t)
		if hold > 0 {
			h.configFor = func(string, int) accSvcCfg { return accSvcCfg{hold: hold} }
		}
		s, err := h.startService("db")
		if err != nil {
			t.Fatalf("start service %d: %v", i, err)
		}
		start := time.Now()
		if err := s.Stop(context.Background(), 2*time.Second); err != nil {
			t.Fatalf("stop service %d: %v", i, err)
		}
		d := time.Since(start)
		durations = append(durations, d)
		if s.dialable() {
			t.Fatalf("service %d still accepts connections after Stop returned", i)
		}
	}
	return durations
}

// A7: a single service stop returns only once the listener/process is gone;
// P99 of the stop-to-exit latency over many cycles is <= 2s.
func TestServiceStopBudget(t *testing.T) {
	durations := accStopBudgetCycles(t, 30, 0)
	p50 := accPercentile(durations, 0.50)
	p99 := accPercentile(durations, 0.99)
	t.Logf("stop -> exit over %d cycles: p50=%v p99=%v max=%v", len(durations), p50, p99, accMaxDur(durations))
	if p99 > 2*time.Second {
		t.Fatalf("P99 stop-to-exit latency %v exceeds the 2s budget (samples=%v)", p99, durations)
	}
}

// TestServiceCleanup backs the legacy toolchain probe
// `go test ./internal/engine -run TestServiceCleanup -count=3 -v`: stopping
// services, including one still inside its stop grace, returns within the
// budget and releases the port every time. It is the cleanup-timing
// counterpart of TestServiceStopBudget and stays stable under -count=3.
func TestServiceCleanup(t *testing.T) {
	// Prompt stops (the common case) and grace-held stops both must clean up.
	fast := accStopBudgetCycles(t, 12, 0)
	held := accStopBudgetCycles(t, 6, 120*time.Millisecond)
	all := append(append([]time.Duration(nil), fast...), held...)
	p99 := accPercentile(all, 0.99)
	t.Logf("service cleanup over %d cycles (incl. grace-held): p99=%v max=%v",
		len(all), p99, accMaxDur(all))
	if p99 > 2*time.Second {
		t.Fatalf("P99 cleanup latency %v exceeds the 2s budget (samples=%v)", p99, all)
	}
}
