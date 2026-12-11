package main

// Local acceptance suite for the Octyne convergence fix.
//
// These tests mirror the eight probe acceptance checks (A1-A8) and exercise the
// real package code with real Windows subprocesses (batch files + ping loops).
// This file is a development verification artifact and is removed before the
// final delivery so the independent acceptance tests cannot collide on symbol
// names.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/retrixe/octyne/auth"
	"github.com/retrixe/octyne/system"
)

type accHarness struct {
	t          *testing.T
	dir        string
	usersPath  string
	configPath string
	c          *Connector
	mux        http.Handler
	tok        string
	runMarker  string
	seq        atomic.Int64
	server     *httptest.Server
}

var accRunCounter atomic.Int64

func newAccHarness(t *testing.T) *accHarness {
	t.Helper()
	if runtime.GOOS != "windows" {
		t.Skip("local acceptance suite uses Windows batch subprocesses")
	}
	dir := t.TempDir()
	runID := accRunCounter.Add(1)
	h := &accHarness{
		t:          t,
		dir:        dir,
		usersPath:  filepath.Join(dir, "users.json"),
		configPath: filepath.Join(dir, "config.json"),
		runMarker:  fmt.Sprintf("ZZACC%06d", runID),
	}
	oldUsers, oldConfig := UsersJsonPath, ConfigJsonPath
	UsersJsonPath = h.usersPath
	ConfigJsonPath = h.configPath
	t.Cleanup(func() { UsersJsonPath = oldUsers; ConfigJsonPath = oldConfig })

	hash := auth.HashPasswordSHA256("acc-pass")
	if err := os.WriteFile(h.usersPath, []byte(`{"admin":"`+hash+`"}`), 0644); err != nil {
		t.Fatal(err)
	}
	cfg := &Config{
		Port:    0,
		Logging: LoggingConfig{Enabled: false},
		Redis:   RedisConfig{Enabled: false},
		Servers: map[string]ServerConfig{},
	}
	h.c = InitializeConnector(cfg)
	h.mux = h.c.GetMux(false)
	// Inject a deterministic valid token into the in-memory authenticator.
	ma := h.c.Authenticator.(*auth.ReplaceableAuthenticator).Engine.(*auth.MemoryAuthenticator)
	ma.Users.Store("admin", hash)
	h.tok = base64.StdEncoding.EncodeToString(make([]byte, 96)) // 128 'A' chars
	ma.Tokens.Store(h.tok, "admin")

	t.Cleanup(func() {
		h.c.Processes.Range(func(_ string, v *ExposedProcess) bool {
			v.Process.KillProcess()
			return true
		})
		_ = h.c.Authenticator.Close()
		if h.server != nil {
			h.server.Close()
		}
	})
	return h
}

func (h *accHarness) nextMarker() string {
	return fmt.Sprintf("%sM%03d", h.runMarker, h.seq.Add(1))
}

// writeBatch writes a CRLF batch file under the harness temp dir and returns
// the file name (use it as `cmd /c <name>` with Directory=h.dir).
func (h *accHarness) writeBatch(name, content string) string {
	h.t.Helper()
	p := filepath.Join(h.dir, name)
	crlf := strings.ReplaceAll(content, "\n", "\r\n")
	if err := os.WriteFile(p, []byte(crlf), 0644); err != nil {
		h.t.Fatal(err)
	}
	return name
}

func loopBatchScript() string {
	return "@echo off\necho %~n0-LOOP-START\n:acc_loop\nping -n 2 127.0.0.1 >nul\ngoto acc_loop\n"
}

// batchCommand builds the managed command line for a batch written into the
// harness dir. The absolute, quoted path is used because some sandboxed
// environments set NoDefaultCurrentDirectoryInExePath, which stops cmd.exe from
// resolving a bare batch name in its working directory. The quote-aware
// command parser in process.go strips the quotes and exec re-escapes as needed.
func (h *accHarness) batchCommand(batchName string) string {
	return `cmd /c "` + filepath.Join(h.dir, batchName) + `"`
}

func (h *accHarness) loopServerCfg(batchName string) ServerConfig {
	return ServerConfig{Enabled: true, Directory: h.dir, Command: h.batchCommand(batchName)}
}

func (h *accHarness) startTestServer() *httptest.Server {
	h.t.Helper()
	h.server = httptest.NewServer(h.mux)
	return h.server
}

// countMarkerCmdProcesses counts cmd.exe processes whose command line contains
// marker. The marker is embedded in the batch file name so it appears in the
// root child's command line.
func countMarkerCmdProcesses(t *testing.T, marker string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	script := "$ErrorActionPreference='SilentlyContinue'; $m='" + marker +
		"'; @(Get-CimInstance Win32_Process -Filter \"Name='cmd.exe'\" | Where-Object { $_.CommandLine -and $_.CommandLine.Contains($m) }).Count"
	out, err := exec.CommandContext(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script).Output()
	if err != nil {
		t.Logf("marker count for %s failed: %v (%s)", marker, err, strings.TrimSpace(string(out)))
		return -1
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Logf("marker count parse failed: %q", string(out))
		return -1
	}
	return n
}

func waitCond(t *testing.T, timeout time.Duration, fn func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func waitOnline(t *testing.T, ep *ExposedProcess) {
	t.Helper()
	waitCond(t, 20*time.Second, func() bool { return ep.Online.Load() == 1 }, "online "+ep.Name)
}

func waitOffline(t *testing.T, ep *ExposedProcess) {
	t.Helper()
	waitCond(t, 20*time.Second, func() bool { return ep.Online.Load() == 0 }, "offline "+ep.Name)
}

func waitMarkerCount(t *testing.T, marker string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := -1
	for time.Now().Before(deadline) {
		last = countMarkerCmdProcesses(t, marker)
		if last == want {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("marker %s count = %d, want %d (last probe)", marker, last, want)
}

func (h *accHarness) load(name string) *ExposedProcess {
	h.t.Helper()
	ep, ok := h.c.Processes.Load(name)
	if !ok {
		h.t.Fatalf("server %q not registered", name)
	}
	return ep
}

// serveDirect invokes the mux in-process with a local "@" RemoteAddr, which the
// memory authenticator treats as the trusted local caller.
func (h *accHarness) serveDirect(method, target, body string) *httptest.ResponseRecorder {
	h.t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rdr)
	req.RemoteAddr = "@"
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	return rec
}

func (h *accHarness) waitAllOnline(n int) {
	h.t.Helper()
	waitCond(h.t, 30*time.Second, func() bool {
		count := 0
		h.c.Processes.Range(func(_ string, v *ExposedProcess) bool {
			if v.Online.Load() == 1 {
				count++
			}
			return true
		})
		return count == n && h.c.Processes.Size() == n
	}, fmt.Sprintf("%d servers online (size=%d)", n, h.c.Processes.Size()))
}

type wsCollectMsg struct {
	Type      string
	Data      string
	Closed    bool
	CloseCode int
}

func dialConsoleCollector(t *testing.T, srv *httptest.Server, token, id string, out chan<- wsCollectMsg) *websocket.Conn {
	t.Helper()
	url := strings.Replace(srv.URL, "http://", "ws://", 1) + "/server/" + id + "/console"
	dialer := websocket.Dialer{Subprotocols: []string{"console-v2"}, HandshakeTimeout: 5 * time.Second}
	headers := http.Header{}
	headers.Set("Authorization", token)
	conn, resp, err := dialer.Dial(url, headers)
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("ws dial %s failed: %v status=%d body=%s", id, err, resp.StatusCode, string(body))
		}
		t.Fatalf("ws dial %s failed: %v", id, err)
	}
	go func() {
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				cm := websocket.CloseError{}
				code := 0
				if errorsAsClose(err, &cm) {
					code = cm.Code
				}
				out <- wsCollectMsg{Closed: true, CloseCode: code}
				return
			}
			var env struct {
				Type string `json:"type"`
				Data string `json:"data"`
			}
			_ = json.Unmarshal(data, &env)
			out <- wsCollectMsg{Type: env.Type, Data: env.Data}
		}
	}()
	return conn
}

func errorsAsClose(err error, target *websocket.CloseError) bool {
	if ce, ok := err.(*websocket.CloseError); ok {
		*target = *ce
		return true
	}
	return false
}

// A1: a single START produces exactly one real child and the API reports it.
func TestStartSingleProcess(t *testing.T) {
	h := newAccHarness(t)
	batch := h.writeBatch("a1_"+h.runMarker+".bat", loopBatchScript())
	cfg := Config{
		Logging: LoggingConfig{Enabled: false},
		Servers: map[string]ServerConfig{
			"svc": h.loopServerCfg(batch),
		},
	}
	h.c.UpdateConfig(&cfg)
	ep := h.load("svc")
	waitOnline(t, ep)
	waitCond(t, 5*time.Second, func() bool {
		return strings.Contains(ep.snapshotConsole(), "LOOP-START")
	}, "console start line")
	if n := countMarkerCmdProcesses(t, h.runMarker); n != 1 {
		t.Fatalf("expected exactly 1 real child for one START, got %d", n)
	}

	rec := h.serveDirect("GET", "/servers?extrainfo=true", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /servers status=%d body=%s", rec.Code, rec.Body.String())
	}
	var listed struct {
		Servers map[string]map[string]any `json:"servers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	info, ok := listed.Servers["svc"]
	if !ok || info["status"].(float64) != 1 {
		t.Fatalf("API /servers does not report svc online: %#v", listed.Servers)
	}

	rec = h.serveDirect("GET", "/server/svc", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /server/svc status=%d body=%s", rec.Code, rec.Body.String())
	}
	var detail serverResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Status != 1 {
		t.Fatalf("GET /server/svc status=%d, want 1", detail.Status)
	}

	rec = h.serveDirect("POST", "/server/svc", "STOP")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"success":true`) {
		t.Fatalf("POST STOP failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	waitOffline(t, ep)
	waitMarkerCount(t, h.runMarker, 0, 15*time.Second)

	rec = h.serveDirect("GET", "/servers", "")
	var plain struct {
		Servers map[string]int `json:"servers"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &plain); err != nil {
		t.Fatal(err)
	}
	if plain.Servers["svc"] != 0 {
		t.Fatalf("after STOP API reports %d, want 0", plain.Servers["svc"])
	}
}

// A2: rapid interleaved START/STOP/KILL/TERM calls converge to the last
// effective operation and never leave more than one child per process.
func TestStartStopInterleaving(t *testing.T) {
	h := newAccHarness(t)
	batch := h.writeBatch("a2_"+h.runMarker+".bat", loopBatchScript())
	cfg := Config{
		Logging: LoggingConfig{Enabled: false},
		Servers: map[string]ServerConfig{
			"flip": h.loopServerCfg(batch),
		},
	}
	h.c.UpdateConfig(&cfg)
	ep := h.load("flip")
	waitOnline(t, ep)
	waitMarkerCount(t, h.runMarker, 1, 15*time.Second)

	ops := []string{"START", "STOP", "KILL", "TERM", "START", "STOP", "KILL", "START"}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				op := ops[(g*3+i)%len(ops)]
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/server/flip", strings.NewReader(op))
				req.RemoteAddr = "@"
				h.mux.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Errorf("interleaved %s returned %d: %s", op, rec.Code, rec.Body.String())
					return
				}
				if i%4 == 0 {
					time.Sleep(2 * time.Millisecond)
				}
			}
		}(g)
	}
	wg.Wait()

	// Deterministic final effective operation: hard STOP.
	rec := h.serveDirect("POST", "/server/flip", "STOP")
	if rec.Code != http.StatusOK {
		t.Fatalf("final STOP: %d %s", rec.Code, rec.Body.String())
	}
	waitOffline(t, ep)
	waitMarkerCount(t, h.runMarker, 0, 20*time.Second)

	// Deterministic sequential cycles: each START yields exactly one child and
	// each STOP reaps it before the next cycle.
	for cycle := 0; cycle < 5; cycle++ {
		if rec := h.serveDirect("POST", "/server/flip", "START"); rec.Code != 200 {
			t.Fatalf("cycle %d START code=%d", cycle, rec.Code)
		}
		waitOnline(t, ep)
		waitMarkerCount(t, h.runMarker, 1, 15*time.Second)
		if rec := h.serveDirect("POST", "/server/flip", "STOP"); rec.Code != 200 {
			t.Fatalf("cycle %d STOP code=%d", cycle, rec.Code)
		}
		waitOffline(t, ep)
		waitMarkerCount(t, h.runMarker, 0, 15*time.Second)
	}
}

// A3: a config-removed process is stopped, disappears from the list and its
// console subscribers receive an explicit end signal (channel nil and WS close).
func TestRemovedProcessCleanup(t *testing.T) {
	h := newAccHarness(t)
	rawBatch := h.writeBatch("a3raw_"+h.runMarker+".bat", loopBatchScript())
	wsBatch := h.writeBatch("a3ws_"+h.runMarker+".bat", loopBatchScript())
	cfg1 := Config{
		Logging: LoggingConfig{Enabled: false},
		Servers: map[string]ServerConfig{
			"victim":   h.loopServerCfg(rawBatch),
			"wsvictim": h.loopServerCfg(wsBatch),
		},
	}
	h.c.UpdateConfig(&cfg1)
	rawEP := h.load("victim")
	wsEP := h.load("wsvictim")
	waitOnline(t, rawEP)
	waitOnline(t, wsEP)
	waitMarkerCount(t, h.runMarker, 2, 15*time.Second)

	// Raw channel subscriber (internal Clients protocol). Drain any live
	// banner/lines and wait for the explicit nil end signal.
	rawCh := make(chan interface{}, 256)
	rawEP.Clients.Store(rawCh, "acc-a3-raw")

	// WebSocket v2 subscriber that must observe a clean close frame.
	srv := h.startTestServer()
	msgCh := make(chan wsCollectMsg, 64)
	conn := dialConsoleCollector(t, srv, h.tok, "wsvictim", msgCh)
	defer conn.Close()
	// Give the handshake + initial settings/history frames time to arrive.
	time.Sleep(300 * time.Millisecond)

	// Reload with both servers removed.
	cfg2 := Config{Logging: LoggingConfig{Enabled: false}, Servers: map[string]ServerConfig{}}
	h.c.UpdateConfig(&cfg2)

	waitCond(t, 15*time.Second, func() bool {
		_, ok1 := h.c.Processes.Load("victim")
		_, ok2 := h.c.Processes.Load("wsvictim")
		return !ok1 && !ok2
	}, "removed entries disappear from registry")

	rawGotEnd := false
	rawDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(rawDeadline) {
		select {
		case msg := <-rawCh:
			if msg == nil {
				rawGotEnd = true
			}
		case <-time.After(200 * time.Millisecond):
		}
		if rawGotEnd {
			break
		}
	}
	if !rawGotEnd {
		t.Fatal("raw console subscriber did not receive the nil end signal (hung)")
	}

	wsCloseCode := 0
	wsGotClose := false
	wsDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(wsDeadline) {
		select {
		case m := <-msgCh:
			if m.Closed {
				wsGotClose = true
				wsCloseCode = m.CloseCode
			}
		case <-time.After(200 * time.Millisecond):
		}
		if wsGotClose {
			break
		}
	}
	if !wsGotClose || wsCloseCode != websocket.CloseNormalClosure {
		t.Fatalf("WS subscriber expected close code 1000, got closed=%v code=%d", wsGotClose, wsCloseCode)
	}

	waitMarkerCount(t, h.runMarker, 0, 15*time.Second)

	// A late API query for the removed server is 404.
	rec := h.serveDirect("GET", "/server/victim", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("removed server GET expected 404, got %d", rec.Code)
	}
}

// A4: repeated identical reloads are idempotent and a concurrent first-apply
// burst never creates duplicate processes or loses configured ones.
func TestReloadIdempotent(t *testing.T) {
	h := newAccHarness(t)
	const n = 5
	servers := map[string]ServerConfig{}
	names := make([]string, 0, n)
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("s%d", i)
		names = append(names, name)
		batch := h.writeBatch(fmt.Sprintf("a4_%s_%s.bat", name, h.runMarker), loopBatchScript())
		servers[name] = h.loopServerCfg(batch)
	}
	cfg := Config{Logging: LoggingConfig{Enabled: false}, Servers: servers}
	h.c.UpdateConfig(&cfg)
	h.waitAllOnline(n)

	for r := 0; r < 30; r++ {
		h.c.UpdateConfig(&cfg)
	}
	if h.c.Processes.Size() != n {
		t.Fatalf("after repeated reloads size=%d, want %d", h.c.Processes.Size(), n)
	}
	if got := countMarkerCmdProcesses(t, h.runMarker); got != n {
		t.Fatalf("after 30 reloads marker processes=%d, want %d (duplicates/loss)", got, n)
	}
	for _, name := range names {
		ep := h.load(name)
		if ep.Online.Load() != 1 {
			t.Fatalf("%s not online after reloads: status=%d", name, ep.Online.Load())
		}
	}

	// Concurrent first-apply burst on a fresh connector: this is the original
	// "new process started twice under reload" race.
	h2 := newAccHarness(t)
	const m = 8
	cfg2 := Config{Logging: LoggingConfig{Enabled: false}, Servers: map[string]ServerConfig{}}
	for i := 0; i < m; i++ {
		name := fmt.Sprintf("c%d", i)
		batch := h2.writeBatch(fmt.Sprintf("a4c_%s_%s.bat", name, h2.runMarker), loopBatchScript())
		cfg2.Servers[name] = h2.loopServerCfg(batch)
	}
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h2.c.UpdateConfig(&cfg2)
		}()
	}
	wg.Wait()
	h2.waitAllOnline(m)
	if h2.c.Processes.Size() != m {
		t.Fatalf("concurrent reload size=%d, want %d", h2.c.Processes.Size(), m)
	}
	if got := countMarkerCmdProcesses(t, h2.runMarker); got != m {
		t.Fatalf("concurrent reload marker processes=%d, want %d", got, m)
	}
}

// A5: an invalid config (file reload or PATCH) is rejected and the previous
// healthy state remains fully available; a subsequent valid reload recovers.
func TestReloadFailureKeepsState(t *testing.T) {
	h := newAccHarness(t)
	b1 := h.writeBatch("a5a_"+h.runMarker+".bat", loopBatchScript())
	b2 := h.writeBatch("a5b_"+h.runMarker+".bat", loopBatchScript())
	goodCfg := Config{
		Logging: LoggingConfig{Enabled: false},
		Servers: map[string]ServerConfig{
			"keep1": h.loopServerCfg(b1),
			"keep2": h.loopServerCfg(b2),
		},
	}
	h.c.UpdateConfig(&goodCfg)
	h.waitAllOnline(2)
	waitMarkerCount(t, h.runMarker, 2, 15*time.Second)

	// 1) ReloadConfigFile on an unparseable file returns an error and applies nothing.
	badPath := filepath.Join(h.dir, "bad.json")
	if err := os.WriteFile(badPath, []byte("{ this is : not valid json ,,, "), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := h.c.ReloadConfigFile(badPath); err == nil {
		t.Fatal("expected error reloading invalid config file")
	}
	if h.c.Processes.Size() != 2 {
		t.Fatalf("state changed after failed file reload: size=%d", h.c.Processes.Size())
	}
	for _, name := range []string{"keep1", "keep2"} {
		if ep := h.load(name); ep.Online.Load() != 1 {
			t.Fatalf("%s status=%d after failed reload", name, ep.Online.Load())
		}
	}
	if got := countMarkerCmdProcesses(t, h.runMarker); got != 2 {
		t.Fatalf("process count changed after failed reload: %d", got)
	}

	// 2) GET /config/reload against a corrupted ConfigJsonPath returns 500 and
	//    leaves the panel state untouched.
	if err := os.WriteFile(h.configPath, []byte("{ broken json "), 0644); err != nil {
		t.Fatal(err)
	}
	rec := h.serveDirect("GET", "/config/reload", "")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("reload endpoint expected 500 on bad config, got %d body=%s", rec.Code, rec.Body.String())
	}
	if h.c.Processes.Size() != 2 {
		t.Fatalf("state changed after failed HTTP reload: size=%d", h.c.Processes.Size())
	}

	// 3) PATCH /config with invalid JSON is rejected at parse time (400).
	rec = h.serveDirect("PATCH", "/config", "{not json")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("PATCH invalid expected 400, got %d", rec.Code)
	}
	if h.c.Processes.Size() != 2 {
		t.Fatalf("state changed after invalid PATCH: size=%d", h.c.Processes.Size())
	}

	// 4) A valid reload through the same endpoint restores normal operation.
	validBytes, _ := json.MarshalIndent(goodCfg, "", "  ")
	if err := os.WriteFile(h.configPath, validBytes, 0644); err != nil {
		t.Fatal(err)
	}
	rec = h.serveDirect("GET", "/config/reload", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("valid reload expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	h.waitAllOnline(2)
}

// crashScript builds a batch whose historical lines are emitted ONLY on the
// first (crashing) run; the restarted generation emits only the NEW line and
// then loops. This mirrors a real crash-restart workload so duplicate counts
// can only come from Octyne re-pushing history, never from the child reprinting.
func crashScript(prefix, flagName string) string {
	return "@echo off\n" +
		"if not exist \"%~dp0" + flagName + "\" (\n" +
		"  echo " + prefix + "-OLD-1\n" +
		"  echo " + prefix + "-OLD-2\n" +
		"  echo " + prefix + "-CRASH\n" +
		"  echo done > \"%~dp0" + flagName + "\"\n" +
		"  exit /b 1\n" +
		")\n" +
		"echo " + prefix + "-NEW-1\n" +
		":acc_loop\n" +
		"ping -n 2 127.0.0.1 >nul\n" +
		"goto acc_loop\n"
}

// drainLines reads string messages from a client channel into a slice until
// stop is closed.
func drainLines(ch <-chan interface{}, stop <-chan struct{}) (*sync.Mutex, *[]string) {
	var mu sync.Mutex
	var out []string
	go func() {
		for {
			select {
			case <-stop:
				return
			case m, ok := <-ch:
				if !ok || m == nil {
					return
				}
				if s, ok := m.(string); ok {
					mu.Lock()
					out = append(out, s)
					mu.Unlock()
				}
			}
		}
	}()
	return &mu, &out
}

func joinedLines(mu *sync.Mutex, lines *[]string) string {
	mu.Lock()
	defer mu.Unlock()
	return strings.Join(*lines, "\n")
}

// A6: crash-driven restart never re-pushes historical lines to an existing
// subscriber, and the per-process scrollback stays capped at 2500 lines.
func TestCrashRestartConsole(t *testing.T) {
	// ---- Raw channel subscriber attached before the first start ----
	h := newAccHarness(t)
	rawFlag := "a6-restarted.flag"
	_ = os.Remove(filepath.Join(h.dir, rawFlag))
	crashBatch := h.writeBatch("a6crash_"+h.runMarker+".bat", crashScript("RAW", rawFlag))
	p := CreateProcess("crash", ServerConfig{
		Enabled:   false,
		Directory: h.dir,
		Command:   h.batchCommand(crashBatch),
	}, h.c)
	ep := h.load("crash")
	ch := make(chan interface{}, 8192)
	ep.Clients.Store(ch, "a6-raw")
	stopRaw := make(chan struct{})
	rawMu, rawLines := drainLines(ch, stopRaw)
	if err := p.StartProcess(h.c); err != nil {
		t.Fatal(err)
	}
	// Wait for the post-restart new line (generous deadline under host load).
	waitCond(t, 45*time.Second, func() bool {
		return strings.Contains(joinedLines(rawMu, rawLines), "RAW-NEW-1")
	}, "raw subscriber receives post-restart NEW line")
	// Grace window: any duplicate re-push of history would arrive around restart.
	time.Sleep(2 * time.Second)
	close(stopRaw)
	p.KillProcess()

	joined := joinedLines(rawMu, rawLines)
	t.Logf("raw subscriber received %d lines", len(*rawLines))
	for _, want := range []string{"RAW-OLD-1", "RAW-OLD-2", "RAW-CRASH", "RAW-NEW-1"} {
		if c := strings.Count(joined, want); c != 1 {
			t.Errorf("line %q delivered %d times to existing raw subscriber, want exactly 1", want, c)
		}
	}

	// ---- WebSocket v2 subscriber connected before the first start ----
	h2 := newAccHarness(t)
	srv := h2.startTestServer()
	wsFlag := "a6ws-restarted.flag"
	_ = os.Remove(filepath.Join(h2.dir, wsFlag))
	wsBatch := h2.writeBatch("a6wscrash_"+h2.runMarker+".bat", crashScript("WS", wsFlag))
	wsP := CreateProcess("wscrash", ServerConfig{
		Enabled:   false,
		Directory: h2.dir,
		Command:   h2.batchCommand(wsBatch),
	}, h2.c)
	_ = wsP
	msgCh := make(chan wsCollectMsg, 512)
	conn := dialConsoleCollector(t, srv, h2.tok, "wscrash", msgCh)
	defer conn.Close()
	// Wait for the settings frame (registration completes server-side right after).
	waitCond(t, 15*time.Second, func() bool {
		select {
		case m := <-msgCh:
			return m.Type == "settings"
		default:
			return false
		}
	}, "WS settings frame")
	stopWs := make(chan struct{})
	var wsMu sync.Mutex
	var wsFrames []string
	go func() {
		for {
			select {
			case <-stopWs:
				return
			case m := <-msgCh:
				if m.Closed {
					return
				}
				if m.Type == "output" {
					wsMu.Lock()
					wsFrames = append(wsFrames, m.Data)
					wsMu.Unlock()
				}
			}
		}
	}()
	if err := wsP.StartProcess(h2.c); err != nil {
		t.Fatal(err)
	}
	waitCond(t, 45*time.Second, func() bool {
		wsMu.Lock()
		defer wsMu.Unlock()
		return strings.Contains(strings.Join(wsFrames, "\n"), "WS-NEW-1")
	}, "WS receives post-restart NEW line")
	time.Sleep(2 * time.Second)
	close(stopWs)
	wsMu.Lock()
	wsJoined := strings.Join(wsFrames, "\n")
	wsMu.Unlock()
	t.Logf("WS output frames=%d", len(wsFrames))
	for _, want := range []string{"WS-OLD-1", "WS-OLD-2", "WS-CRASH", "WS-NEW-1"} {
		if c := strings.Count(wsJoined, want); c != 1 {
			t.Errorf("WS line %q delivered %d times across frames, want exactly 1", want, c)
		}
	}

	// ---- Scrollback cap: 3000 unique flood lines retain exactly newest 2500 ----
	floodMarker := h2.nextMarker()
	floodBatch := h2.writeBatch("a6flood_"+h2.runMarker+".bat",
		"@echo off\nfor /L %%i in (1,1,3000) do @echo FLOOD-"+floodMarker+"-%%i\n")
	floodCfg := Config{
		Logging: LoggingConfig{Enabled: false},
		Servers: map[string]ServerConfig{
			"flood": h2.loopServerCfg(floodBatch),
		},
	}
	h2.c.UpdateConfig(&floodCfg)
	floodEP := h2.load("flood")
	waitCond(t, 30*time.Second, func() bool {
		return strings.Contains(floodEP.snapshotConsole(), "FLOOD-"+floodMarker+"-3000")
	}, "flood last line buffered")
	bufLines := strings.Split(floodEP.snapshotConsole(), "\n")
	if len(bufLines) > consoleScrollbackLimit {
		t.Fatalf("scrollback has %d lines, cap is %d", len(bufLines), consoleScrollbackLimit)
	}
	if len(bufLines) != consoleScrollbackLimit {
		t.Errorf("scrollback line count=%d, want exactly %d after 3000 lines", len(bufLines), consoleScrollbackLimit)
	}
	if strings.Contains(floodEP.snapshotConsole(), "FLOOD-"+floodMarker+"-1\n") ||
		strings.HasPrefix(floodEP.snapshotConsole(), "FLOOD-"+floodMarker+"-1") {
		t.Error("oldest flood line was not evicted from the capped buffer")
	}
	if !strings.Contains(floodEP.snapshotConsole(), "FLOOD-"+floodMarker+"-3000") {
		t.Error("newest flood line missing from buffer")
	}
}

func truncateForLog(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "...(truncated)"
}

// A7: 20 managed processes under 50 req/s mixed status/control load; the
// /servers status query P95/P99 must meet the latency budget.
func TestStatusLatencyBudget(t *testing.T) {
	h := newAccHarness(t)
	srv := h.startTestServer()
	const n = 20
	cfg := Config{Logging: LoggingConfig{Enabled: false}, Servers: map[string]ServerConfig{}}
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("s%02d", i)
		batch := h.writeBatch(fmt.Sprintf("a7_%s_%s.bat", name, h.runMarker), loopBatchScript())
		cfg.Servers[name] = h.loopServerCfg(batch)
	}
	h.c.UpdateConfig(&cfg)
	h.waitAllOnline(n)

	client := &http.Client{Timeout: 15 * time.Second}
	getServers := func() time.Duration {
		start := time.Now()
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/servers", nil)
		req.Header.Set("Authorization", h.tok)
		resp, err := client.Do(req)
		d := time.Since(start)
		if err != nil {
			t.Errorf("GET /servers: %v", err)
			return d
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Errorf("GET /servers status %d", resp.StatusCode)
		}
		return d
	}
	postControl := func(i int, op string) {
		id := fmt.Sprintf("s%02d", i%n)
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/server/"+id, strings.NewReader(op))
		req.Header.Set("Authorization", h.tok)
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}
	// Warm up.
	for i := 0; i < 20; i++ {
		getServers()
	}

	var latMu sync.Mutex
	latencies := make([]time.Duration, 0, 500)
	var wg sync.WaitGroup
	ticker := time.NewTicker(20 * time.Millisecond) // 50 requests/s
	defer ticker.Stop()
	const ticks = 500 // ~10 seconds
	var seq atomic.Int64
	for i := 0; i < ticks; i++ {
		<-ticker.C
		idx := seq.Add(1)
		wg.Add(1)
		go func(idx int64) {
			defer wg.Done()
			switch idx % 10 {
			case 0:
				postControl(int(idx), "START")
			case 1:
				postControl(int(idx), []string{"STOP", "KILL", "TERM"}[idx%3])
			default:
				d := getServers()
				latMu.Lock()
				latencies = append(latencies, d)
				latMu.Unlock()
			}
		}(idx)
	}
	wg.Wait()

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(len(latencies))*0.95)-1]
	p99 := latencies[int(float64(len(latencies))*0.99)-1]
	t.Logf("status queries=%d P50=%v P95=%v P99=%v max=%v",
		len(latencies), latencies[len(latencies)/2], p95, p99, latencies[len(latencies)-1])
	if p95 > 150*time.Millisecond {
		t.Errorf("P95 %v exceeds 150ms budget", p95)
	}
	if p99 > 400*time.Millisecond {
		t.Errorf("P99 %v exceeds 400ms budget", p99)
	}
	if len(latencies) < 300 {
		t.Errorf("only %d status samples, expected ~400", len(latencies))
	}
}

// A8: 200 reloads of the same 20-server configuration keep the process count
// at 20 and grow resident memory by no more than 64 MiB.
func TestReloadMemoryBudget(t *testing.T) {
	h := newAccHarness(t)
	const n = 20
	cfg := Config{Logging: LoggingConfig{Enabled: false}, Servers: map[string]ServerConfig{}}
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("s%02d", i)
		batch := h.writeBatch(fmt.Sprintf("a8_%s_%s.bat", name, h.runMarker), loopBatchScript())
		cfg.Servers[name] = h.loopServerCfg(batch)
	}
	bytesCfg, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(h.configPath, bytesCfg, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := h.c.ReloadConfigFile(h.configPath); err != nil {
		t.Fatal(err)
	}
	h.waitAllOnline(n)
	waitMarkerCount(t, h.runMarker, n, 20*time.Second)

	runtime.GC()
	runtime.GC()
	time.Sleep(200 * time.Millisecond)
	before, err := system.GetProcessStats(os.Getpid())
	if err != nil {
		t.Logf("GetProcessStats before: %v", err)
	}
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)
	goroutinesBefore := runtime.NumGoroutine()

	for r := 0; r < 200; r++ {
		if _, err := h.c.ReloadConfigFile(h.configPath); err != nil {
			t.Fatalf("reload %d failed: %v", r+1, err)
		}
	}

	time.Sleep(500 * time.Millisecond)
	runtime.GC()
	runtime.GC()
	after, err := system.GetProcessStats(os.Getpid())
	if err != nil {
		t.Logf("GetProcessStats after: %v", err)
	}
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	goroutinesAfter := runtime.NumGoroutine()

	rssDelta := int64(after.RSSMemory) - int64(before.RSSMemory)
	heapDelta := int64(memAfter.HeapInuse) - int64(memBefore.HeapInuse)
	sysDelta := int64(memAfter.Sys) - int64(memBefore.Sys)
	t.Logf("RSS before=%.1fMiB after=%.1fMiB delta=%+.1fMiB | HeapInuse delta=%+.1fMiB Sys delta=%+.1fMiB | goroutines %d->%d",
		before.RSSMemory/1024/1024, after.RSSMemory/1024/1024, float64(rssDelta)/1024/1024,
		float64(heapDelta)/1024/1024, float64(sysDelta)/1024/1024, goroutinesBefore, goroutinesAfter)

	if rssDelta > 64*1024*1024 {
		t.Errorf("resident memory grew by %.1f MiB (>64 MiB budget)", float64(rssDelta)/1024/1024)
	}
	if h.c.Processes.Size() != n {
		t.Errorf("process count after 200 reloads=%d, want %d", h.c.Processes.Size(), n)
	}
	if got := countMarkerCmdProcesses(t, h.runMarker); got != n {
		t.Errorf("real child count after 200 reloads=%d, want %d", got, n)
	}
	if goroutinesAfter > goroutinesBefore+40 {
		t.Errorf("goroutine leak: %d -> %d", goroutinesBefore, goroutinesAfter)
	}
}
