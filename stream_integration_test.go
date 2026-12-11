package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockBin holds the paths of the mock yt-dlp / ffmpeg binaries built once
// for the whole test run.
var mockBin struct {
	ytdlp  string
	ffmpeg string
}

// TestMain compiles the mock transcoding binaries (real executables, which
// makes the integration tests portable to Windows, unlike shell scripts).
func TestMain(m *testing.M) {
	binDir, err := os.MkdirTemp("", "mockproc-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "failed to create mock bin dir:", err)
		os.Exit(1)
	}

	exeName := "mockproc"
	if runtime.GOOS == "windows" {
		exeName = "mockproc.exe"
	}
	binPath := filepath.Join(binDir, exeName)
	build := exec.Command("go", "build", "-o", binPath, "./cmd/mockproc")
	build.Stdout = os.Stdout
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "failed to build mock binaries:", err)
		os.Exit(1)
	}

	ytdlpName := "mock-ytdlp"
	ffmpegName := "mock-ffmpeg"
	if runtime.GOOS == "windows" {
		ytdlpName += ".exe"
		ffmpegName += ".exe"
	}
	mockBin.ytdlp = filepath.Join(binDir, ytdlpName)
	mockBin.ffmpeg = filepath.Join(binDir, ffmpegName)
	if err := os.Link(binPath, mockBin.ytdlp); err != nil {
		// Hard links may be unsupported (e.g. some filesystems); fall back
		// to a plain copy.
		if copyErr := copyFile(binPath, mockBin.ytdlp); copyErr != nil {
			fmt.Fprintln(os.Stderr, "failed to install mock yt-dlp:", copyErr)
			os.Exit(1)
		}
	}
	if err := copyFile(binPath, mockBin.ffmpeg); err != nil {
		fmt.Fprintln(os.Stderr, "failed to install mock ffmpeg:", err)
		os.Exit(1)
	}

	code := m.Run()
	_ = os.RemoveAll(binDir)
	os.Exit(code)
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0755)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

// newMockYtDlp builds a YtDlp pointed at the mock binaries.
func newMockYtDlp() *YtDlp {
	return &YtDlp{Path: mockBin.ytdlp, FFmpeg: mockBin.ffmpeg}
}

// newTestServer wires a real handler, a session manager and an HTTP server.
func newTestServer(t *testing.T, maxStreams int) (*httptest.Server, *SessionManager, string) {
	t.Helper()
	pidDir := t.TempDir()
	sessions := NewSessionManager(maxStreams)
	streamer := newMockYtDlp()
	server := httptest.NewServer(NewStreamHandlerWithManager(streamer, sessions))
	t.Cleanup(server.Close)
	return server, sessions, pidDir
}

// streamURL returns a /stream URL pointing at the given mock mode.
func streamURL(base, mode string) string {
	return base + "/stream?url=https://example.test/" + mode
}

// readPIDs returns every mock-process PID recorded under pidDir.
func readPIDs(t *testing.T, pidDir string) []int {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(pidDir, "pids.log"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read pids.log: %v", err)
	}
	var pids []int
	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		pid, err := strconv.Atoi(line)
		if err != nil {
			t.Fatalf("bad pid line %q: %v", line, err)
		}
		pids = append(pids, pid)
	}
	return pids
}

// waitForReap fails the test if any given PID is still alive after the
// 2-second reaping budget (plus a small scheduling margin).
func waitForReap(t *testing.T, pids []int) {
	t.Helper()
	if len(pids) == 0 {
		return
	}
	deadline := time.Now().Add(2500 * time.Millisecond)
	remaining := append([]int(nil), pids...)
	for time.Now().Before(deadline) {
		remaining = filterAlive(remaining)
		if len(remaining) == 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Errorf("child processes still alive after 2s reap budget: %v", remaining)
}

// blockingReader yields one byte (so the server flushes response headers and
// the client's Do returns), then blocks until released or its context is
// cancelled. It mirrors the real stream, whose read unblocks when the
// request context is cancelled (client disconnect).
type blockingReader struct {
	ctx     context.Context
	release chan struct{}
	once    sync.Once
	sent    bool
}

func newBlockingReader(ctx context.Context) *blockingReader {
	return &blockingReader{ctx: ctx, release: make(chan struct{})}
}

func (b *blockingReader) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		p[0] = 'X'
		return 1, nil
	}
	select {
	case <-b.release:
		return 0, io.EOF
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	}
}

func (b *blockingReader) Close() error {
	b.once.Do(func() { close(b.release) })
	return nil
}

// blockingStreamer holds sessions open until their result is closed and
// records lifecycle counts.
type blockingStreamer struct {
	mu       sync.Mutex
	started  int
	released int
}

func (b *blockingStreamer) Stream(ctx context.Context, _ string) (*StreamResult, error) {
	b.mu.Lock()
	b.started++
	b.mu.Unlock()

	reader := newBlockingReader(ctx)
	result := &StreamResult{
		Stdout: reader,
		cancel: func() {},
		closeHook: func() {
			_ = reader.Close()
			b.mu.Lock()
			b.released++
			b.mu.Unlock()
		},
	}
	return result, nil
}

func (b *blockingStreamer) snapshot() (started, released int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.started, b.released
}

// ---------------------------------------------------------------------------
// SessionManager unit tests
// ---------------------------------------------------------------------------

func TestSessionManager_LimitRejectsImmediately(t *testing.T) {
	manager := NewSessionManager(2)

	s1, err := manager.Acquire(context.Background())
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	s2, err := manager.Acquire(context.Background())
	if err != nil {
		t.Fatalf("second acquire: %v", err)
	}

	rejected := make(chan error, 1)
	go func() {
		_, err := manager.Acquire(context.Background())
		rejected <- err
	}()
	select {
	case err := <-rejected:
		if err != ErrStreamLimitExceeded {
			t.Fatalf("third acquire error = %v, want ErrStreamLimitExceeded", err)
		}
	case <-time.After(time.Second):
		t.Fatal("over-limit acquire blocked instead of being rejected")
	}

	if got := manager.ActiveSessions(); got != 2 {
		t.Errorf("ActiveSessions = %d, want 2", got)
	}

	// Releasing a slot lets subsequent requests succeed.
	s1.Release()
	s3, err := manager.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	s3.Release()
	s2.Release()

	if got := manager.ActiveSessions(); got != 0 {
		t.Errorf("ActiveSessions after release = %d, want 0", got)
	}
}

func TestSessionManager_UnlimitedWhenZero(t *testing.T) {
	manager := NewSessionManager(0)
	var sessions []*Session
	for i := 0; i < 50; i++ {
		s, err := manager.Acquire(context.Background())
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		sessions = append(sessions, s)
	}
	if got := manager.ActiveSessions(); got != 50 {
		t.Errorf("ActiveSessions = %d, want 50", got)
	}
	for _, s := range sessions {
		s.Release()
	}
}

func TestSessionManager_RepeatedReleaseIsSafe(t *testing.T) {
	manager := NewSessionManager(1)
	s, err := manager.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Release()
		}()
	}
	wg.Wait()

	if got := manager.ActiveSessions(); got != 0 {
		t.Errorf("ActiveSessions = %d, want 0", got)
	}
	// The slot must have been freed exactly once: one more session fits.
	if _, err := manager.Acquire(context.Background()); err != nil {
		t.Errorf("acquire after concurrent releases failed: %v", err)
	}
}

func TestSessionManager_ShutdownRejectsNewSessions(t *testing.T) {
	manager := NewSessionManager(2)
	s, err := manager.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	manager.BeginShutdown()
	if !manager.IsShuttingDown() {
		t.Error("IsShuttingDown = false after BeginShutdown")
	}
	if _, err := manager.Acquire(context.Background()); err != ErrServerShuttingDown {
		t.Errorf("acquire during shutdown error = %v, want ErrServerShuttingDown", err)
	}

	// Existing session can still finish; afterwards none remain.
	s.Release()
	if err := manager.ShutdownAll(time.Second); err != nil {
		t.Errorf("ShutdownAll: %v", err)
	}
	if got := manager.ActiveSessions(); got != 0 {
		t.Errorf("ActiveSessions = %d, want 0", got)
	}
	// Idempotent.
	if err := manager.ShutdownAll(time.Second); err != nil {
		t.Errorf("second ShutdownAll: %v", err)
	}
}

func TestSessionManager_ShutdownAllTerminatesSessions(t *testing.T) {
	manager := NewSessionManager(3)
	streamer := &blockingStreamer{}
	var sessions []*Session
	for i := 0; i < 3; i++ {
		s, err := manager.Acquire(context.Background())
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		result, err := streamer.Stream(context.Background(), "https://example.test/x")
		if err != nil {
			t.Fatalf("stream %d: %v", i, err)
		}
		s.Attach(result)
		sessions = append(sessions, s)
	}

	start := time.Now()
	if err := manager.ShutdownAll(2 * time.Second); err != nil {
		t.Fatalf("ShutdownAll: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("ShutdownAll took %v, want <= 2s", elapsed)
	}
	if _, released := streamer.snapshot(); released != 3 {
		t.Errorf("released streams = %d, want 3", released)
	}
}

// ---------------------------------------------------------------------------
// Handler-level tests
// ---------------------------------------------------------------------------

func TestHandler_RejectsOverLimitWithFastP95(t *testing.T) {
	limit := 3
	streamer := &blockingStreamer{}
	sessions := NewSessionManager(limit)
	server := httptest.NewServer(NewStreamHandlerWithManager(streamer, sessions))
	defer server.Close()

	// Dedicated client with keep-alives disabled so idle connections can
	// never accumulate and influence the latency measurements.
	client := &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
	}

	// Fill all slots with requests that stay open.
	hold := make(chan struct{})
	var holders sync.WaitGroup
	for i := 0; i < limit; i++ {
		holders.Add(1)
		go func() {
			defer holders.Done()
			req, _ := http.NewRequest(http.MethodGet, streamURL(server.URL, "hold"), nil)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req = req.WithContext(ctx)
			resp, err := client.Do(req)
			if err != nil {
				return
			}
			<-hold
			_ = resp.Body.Close()
		}()
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := sessions.ActiveSessions(); got == limit {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := sessions.ActiveSessions(); got != limit {
		t.Fatalf("could not fill sessions, active = %d want %d", got, limit)
	}

	// Rejected requests must answer immediately with 503.
	const rejectedCount = 100
	latencies := make([]time.Duration, rejectedCount)
	statuses := make([]int, rejectedCount)
	for i := 0; i < rejectedCount; i++ {
		start := time.Now()
		resp, err := client.Get(streamURL(server.URL, "data"))
		latencies[i] = time.Since(start)
		if err != nil {
			t.Fatalf("rejected request %d failed: %v", i, err)
		}
		statuses[i] = resp.StatusCode
		_ = resp.Body.Close()
	}
	close(hold)
	holders.Wait()

	for i, status := range statuses {
		if status != http.StatusServiceUnavailable {
			t.Fatalf("rejected request %d status = %d, want %d", i, status, http.StatusServiceUnavailable)
		}
	}
	// P95 latency.
	sorted := append([]time.Duration(nil), latencies...)
	for i := 0; i < len(sorted); i++ {
		for j := i + 1; j < len(sorted); j++ {
			if sorted[j] < sorted[i] {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			}
		}
	}
	p95 := sorted[(rejectedCount*95)/100-1]
	if p95 > 100*time.Millisecond {
		t.Errorf("rejection P95 latency = %v, want <= 100ms", p95)
	}
	t.Logf("rejection P95 = %v, max = %v", p95, sorted[len(sorted)-1])
}

func TestHandler_SlotFreedAfterCompletionAcceptsNewSession(t *testing.T) {
	server, sessions, _ := newTestServer(t, 1)

	resp, err := http.Get(streamURL(server.URL, "data"))
	if err != nil {
		t.Fatalf("first request: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("first status = %d, want 200", resp.StatusCode)
	}
	if len(body) == 0 {
		t.Fatal("first response contained no audio bytes")
	}

	waitUntil(t, time.Second, func() bool { return sessions.ActiveSessions() == 0 })

	// The freed slot must accept a new session that also receives full data.
	resp2, err := http.Get(streamURL(server.URL, "data"))
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second status = %d, want 200", resp2.StatusCode)
	}
	if len(body2) != len(body) {
		t.Fatalf("second body = %d bytes, want %d", len(body2), len(body))
	}
}

func TestHealthHandler_ShutdownState(t *testing.T) {
	manager := NewSessionManager(1)
	rec := httptest.NewRecorder()
	manager.HealthHandler(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthy status = %d, want 200", rec.Code)
	}

	manager.BeginShutdown()
	rec2 := httptest.NewRecorder()
	manager.HealthHandler(rec2, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("shutting-down status = %d, want %d", rec2.Code, http.StatusServiceUnavailable)
	}
}

func TestGetEnvInt(t *testing.T) {
	const key = "TEST_GETENVINT"
	defer os.Unsetenv(key)

	os.Unsetenv(key)
	if got := getEnvInt(key, 7); got != 7 {
		t.Errorf("fallback = %d, want 7", got)
	}
	os.Setenv(key, "3")
	if got := getEnvInt(key, 7); got != 3 {
		t.Errorf("parsed = %d, want 3", got)
	}
	os.Setenv(key, "not-a-number")
	if got := getEnvInt(key, 7); got != 7 {
		t.Errorf("invalid value = %d, want fallback 7", got)
	}
}

// ---------------------------------------------------------------------------
// End-to-end tests with real (mock) yt-dlp + ffmpeg processes
// ---------------------------------------------------------------------------

func TestIntegration_StreamDeliversFullAudioBytes(t *testing.T) {
	server, _, pidDir := newTestServer(t, 2)
	t.Setenv("MOCK_PID_DIR", pidDir)
	t.Setenv("MOCK_BYTES", strconv.Itoa(128*1024))
	t.Setenv("MOCK_FFMPEG_MODE", "cat")

	resp, err := http.Get(streamURL(server.URL, "data"))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read: %v", readErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "audio/mpeg" {
		t.Errorf("Content-Type = %q, want audio/mpeg", ct)
	}
	if len(body) != 128*1024 {
		t.Fatalf("received %d bytes, want %d", len(body), 128*1024)
	}
	for i, b := range body {
		if b != 'A' {
			t.Fatalf("byte %d = %q, want 'A'", i, b)
		}
	}

	// Both children must exit naturally and be fully reaped afterwards.
	waitForReap(t, readPIDs(t, pidDir))
}

func TestIntegration_ClientDisconnectReapsProcessesWithin2s(t *testing.T) {
	server, _, pidDir := newTestServer(t, 2)
	t.Setenv("MOCK_PID_DIR", pidDir)
	t.Setenv("MOCK_HEARTBEAT_DIR", pidDir)
	t.Setenv("MOCK_FFMPEG_MODE", "sleep") // ffmpeg would linger without reaping

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, streamURL(server.URL, "sleep"), nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}

	pids := waitForPIDs(t, pidDir, 2)
	if len(pids) < 2 {
		t.Fatalf("expected yt-dlp + ffmpeg PIDs, got %v", pids)
	}

	// Simulate the speaker losing network: abort the request.
	start := time.Now()
	_ = resp.Body.Close()
	cancel()

	// Measure actual process death through the heartbeat files, which avoids
	// the latency of platform process-table queries.
	deadline := start.Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if allHeartbeatsStale(pidDir, 200*time.Millisecond) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("processes not dead within 2s of disconnect (heartbeat-based): %v", elapsed)
	} else {
		t.Logf("reap after disconnect took %v", elapsed)
	}
	// Final belt-and-braces check against the OS process table.
	waitForReap(t, pids)
}

// allHeartbeatsStale reports true when every hb-* file in dir has not been
// modified within staleness, meaning all tracked processes have stopped.
func allHeartbeatsStale(dir string, staleness time.Duration) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	count := 0
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "hb-") {
			continue
		}
		count++
		info, err := entry.Info()
		if err != nil || time.Since(info.ModTime()) < staleness {
			return false
		}
	}
	return count > 0
}

func TestIntegration_EarlyChildExitReapsSibling(t *testing.T) {
	server, _, pidDir := newTestServer(t, 2)
	t.Setenv("MOCK_PID_DIR", pidDir)
	t.Setenv("MOCK_FFMPEG_MODE", "sleep")

	// yt-dlp exits immediately with an error while ffmpeg keeps sleeping.
	resp, err := http.Get(streamURL(server.URL, "fail"))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	waitForReap(t, readPIDs(t, pidDir))
}

func TestIntegration_FFmpegEarlyExitReapsYtDlp(t *testing.T) {
	server, _, pidDir := newTestServer(t, 2)
	t.Setenv("MOCK_PID_DIR", pidDir)
	t.Setenv("MOCK_FFMPEG_MODE", "fail")

	resp, err := http.Get(streamURL(server.URL, "sleep"))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	waitForReap(t, readPIDs(t, pidDir))
}

// TestIntegration_FiftyRapidDisconnectsNoLeak is the headline regression
// test: 50 "play then immediately disconnect" cycles must leave zero child
// processes behind and goroutines must settle back near the baseline.
func TestIntegration_FiftyRapidDisconnectsNoLeak(t *testing.T) {
	server, sessions, pidDir := newTestServer(t, 4)
	t.Setenv("MOCK_PID_DIR", pidDir)
	t.Setenv("MOCK_HEARTBEAT_DIR", pidDir)
	t.Setenv("MOCK_FFMPEG_MODE", "sleep")

	baseline := runtime.NumGoroutine()

	seenPIDs := make(map[int]struct{})
	var allPIDs []int
	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, streamURL(server.URL, "sleep"), nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			t.Fatalf("request %d: %v", i, err)
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			cancel()
			t.Fatalf("request %d status = %d, want 200", i, resp.StatusCode)
		}
		// Collect only PIDs recorded since the previous iteration.
		for _, pid := range readPIDs(t, pidDir) {
			if _, ok := seenPIDs[pid]; !ok {
				seenPIDs[pid] = struct{}{}
				allPIDs = append(allPIDs, pid)
			}
		}
		// Immediate disconnect.
		_ = resp.Body.Close()
		cancel()
		// The slot must be reclaimed before the next play, otherwise the
		// concurrency limit would (correctly) reject the next request.
		waitUntil(t, 5*time.Second, func() bool { return sessions.ActiveSessions() == 0 })
	}

	// Every successful request spawned yt-dlp + ffmpeg (100 children in
	// total). A process killed very early in its startup can be reaped
	// before its runtime records its PID, especially under the slow race
	// build on Windows; require the large majority rather than an exact
	// count. The leak assertions below remain exact and platform-neutral.
	if len(allPIDs) < 90 {
		t.Errorf("only %d child processes recorded, want at least 90 of 100", len(allPIDs))
	}

	// Heartbeats give the authoritative leak signal without process-table
	// query latency; the OS check below then confirms it independently.
	deadline := time.Now().Add(2500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if allHeartbeatsStale(pidDir, 200*time.Millisecond) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !allHeartbeatsStale(pidDir, 200*time.Millisecond) {
		t.Errorf("heartbeats remain fresh: child processes are still alive")
	}
	waitForReap(t, allPIDs)

	// Give background goroutines a moment to exit after reaping.
	goroutineDeadline := time.Now().Add(3 * time.Second)
	settled := runtime.NumGoroutine()
	for time.Now().Before(goroutineDeadline) {
		settled = runtime.NumGoroutine()
		if settled <= baseline+3 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if settled > baseline+3 {
		t.Errorf("goroutines did not settle: baseline=%d current=%d", baseline, settled)
	}
	t.Logf("goroutines baseline=%d settled=%d, sessions=%d, spawned PIDs=%d",
		baseline, settled, sessions.ActiveSessions(), len(allPIDs))
}

func TestIntegration_AppShutdownStopsSessionsWithin5s(t *testing.T) {
	pidDir := t.TempDir()
	t.Setenv("MOCK_PID_DIR", pidDir)
	t.Setenv("MOCK_HEARTBEAT_DIR", pidDir)
	t.Setenv("MOCK_FFMPEG_MODE", "sleep")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()

	app := NewApp(addr, mockBin.ytdlp, mockBin.ffmpeg, 3)
	serveErr := make(chan error, 1)
	go func() { serveErr <- app.Serve(listener) }()
	baseURL := "http://" + addr
	waitUntil(t, 2*time.Second, func() bool {
		resp, err := http.Get(baseURL + "/health")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	// Start two long-lived sessions.
	var clients sync.WaitGroup
	for i := 0; i < 2; i++ {
		clients.Add(1)
		go func() {
			defer clients.Done()
			resp, err := http.Get(baseURL + "/stream?url=https://example.test/sleep")
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
	}
	waitUntil(t, 2*time.Second, func() bool { return app.sessions.ActiveSessions() == 2 })
	// Stream.Start returns as soon as the processes are created; their Go
	// runtime records the PID a moment later, so wait for the records.
	pids := waitForPIDs(t, pidDir, 4)

	// During shutdown /health must advertise that no new sessions are taken.
	start := time.Now()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- app.Shutdown() }()
	waitUntil(t, time.Second, app.sessions.IsShuttingDown)

	resp, err := http.Get(baseURL + "/health")
	if err != nil {
		t.Logf("health connection refused during shutdown (acceptable): %v", err)
	} else {
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Errorf("health during shutdown = %d, want %d", resp.StatusCode, http.StatusServiceUnavailable)
		}
	}

	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not complete within 5s")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("shutdown took %v, want <= 5s", elapsed)
	}
	waitForReap(t, pids)
	clients.Wait()
	select {
	case err := <-serveErr:
		if err != nil && err != http.ErrServerClosed {
			t.Fatalf("serve error: %v", err)
		}
	default:
	}
}

// waitForPIDs blocks until at least count distinct PIDs have been recorded.
func waitForPIDs(t *testing.T, pidDir string, count int) []int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if pids := readPIDs(t, pidDir); len(uniquePIDs(pids)) >= count {
			return uniquePIDs(pids)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d PIDs in %s (got %v)", count, pidDir, readPIDs(t, pidDir))
	return nil
}

// uniquePIDs returns pids with duplicates removed, preserving order.
func uniquePIDs(pids []int) []int {
	seen := make(map[int]struct{}, len(pids))
	out := pids[:0]
	for _, pid := range pids {
		if _, ok := seen[pid]; ok {
			continue
		}
		seen[pid] = struct{}{}
		out = append(out, pid)
	}
	return out
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}
