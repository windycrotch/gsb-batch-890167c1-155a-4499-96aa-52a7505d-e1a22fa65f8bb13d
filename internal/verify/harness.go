package verify

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"time"

	"github.com/dionysia-dev/dionysia/internal/api"
	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/dionysia-dev/dionysia/internal/queue"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// triggerResponse mirrors api.SuccessResponse with service.PackageResult.
type triggerResponse struct {
	Message string `json:"message"`
	Data    struct {
		InputID  string `json:"input_id"`
		RunID    string `json:"run_id"`
		Accepted bool   `json:"accepted"`
		Status   string `json:"status"`
		TaskID   string `json:"task_id"`
	} `json:"data"`
}

// callResult is one measured trigger HTTP call.
type callResult struct {
	status      int
	latency     time.Duration
	startOffset time.Duration
	err         error
	resp        triggerResponse
	rawBody     string
}

// Harness is one fully wired local deployment of the platform chain using
// in-memory stores and the in-process queue, fronted by the real gin router.
type Harness struct {
	opts      Options
	dir       string
	helperBin string

	InputID uuid.UUID

	Inputs  *db.MemoryInputStore
	Locks   *service.MemoryRunLock
	Origins *service.MemoryOriginRecords
	Metrics *service.PackageMetrics
	Helper  *HelperExecutor
	Queue   *queue.MemoryQueue
	Runner  *service.PackageRunner
	Cfg     *config.Config

	server *httptest.Server
	client *http.Client

	queueCtx    context.Context
	queueCancel context.CancelFunc
}

// HarnessOption overrides default harness construction (used by the boundary
// scenario to inject a gate executor).
type HarnessOption func(*harnessConfig)

type harnessConfig struct {
	executor service.PackageExecutor
	sleep    time.Duration
}

// WithExecutor injects a custom PackageExecutor instead of the helper process.
func WithExecutor(executor service.PackageExecutor) HarnessOption {
	return func(c *harnessConfig) { c.executor = executor }
}

// NewHarness builds and starts the real HTTP service + queue worker chain.
func NewHarness(ctx context.Context, opts Options, harnessOpts ...HarnessOption) (*Harness, error) {
	cfgOverrides := harnessConfig{sleep: opts.JobSleep}
	for _, opt := range harnessOpts {
		opt(&cfgOverrides)
	}

	artifactDir, err := os.MkdirTemp(opts.TempDir, "dionysia-verify-*")
	if err != nil {
		return nil, fmt.Errorf("create artifact dir: %w", err)
	}

	helperBin := ""
	var helper *HelperExecutor

	if cfgOverrides.executor == nil {
		helperBin, err = EnsureHelperBinary(opts.HelperBin, artifactDir)
		if err != nil {
			_ = os.RemoveAll(artifactDir)
			return nil, err
		}

		counterPath := filepath.Join(artifactDir, "helper-calls.log")
		helper = NewHelperExecutor(helperBin, counterPath, cfgOverrides.sleep)
	}

	inputID := uuid.New()

	inputs := db.NewMemoryInputStore().Seed(model.Input{
		ID:     inputID,
		Name:   "verify-input-" + inputID.String()[:8],
		Format: "rtmp",
		VideoProfiles: []model.VideoProfile{
			{InputID: inputID, Codec: "avc", Bitrate: 1000, MaxKeyInterval: 72, Framerate: 24, Width: 640, Height: 360},
		},
		AudioProfiles: []model.AudioProfile{
			{InputID: inputID, Codec: "aac", Bitrate: 64},
		},
	})

	locks := service.NewMemoryRunLock()
	origins := service.NewMemoryOriginRecords()
	metrics := service.NewPackageMetrics()

	cfg := &config.Config{
		APIPort:           "0",
		RedisAddr:         "in-memory",
		OriginTTL:         10,
		PlayoutPath:       filepath.Join(artifactDir, "playout"),
		SourceRTMPAddr:    "rtmp://127.0.0.1:1935",
		OriginBaseURL:     "http://127.0.0.1:0/playout", // replaced once the test server is up
		RunLockTTL:        2 * time.Second,
		OriginRecordTTL:   2 * time.Second,
		HeartbeatInterval: 50 * time.Millisecond,
	}

	executor := service.PackageExecutor(helper)
	if cfgOverrides.executor != nil {
		executor = cfgOverrides.executor
	}

	runner := service.NewPackageRunner(locks, origins, executor, cfg, metrics)
	if !opts.Verbose {
		runner = runner.WithLogger(func(string, ...any) {}) // silence; reports carry the evidence
	}

	memQueue := queue.NewMemoryQueue(4096)

	// Silence gin's per-request logger; the scenario report is the output.
	gin.DefaultWriter = io.Discard
	gin.DefaultErrorWriter = io.Discard

	notificationOpts := make([]service.NotificationOption, 0, 1)
	if !opts.Verbose {
		// Keep the repeatable report free of trigger-side log lines.
		notificationOpts = append(notificationOpts, service.WithNotificationLogger(func(string, ...any) {}))
	}

	triggerHandler := service.NewNotificationHandler(memQueue, inputs, locks, cfg, metrics, notificationOpts...)
	originHandler := service.NewOriginHandler(origins)

	engine := api.New(inputs, triggerHandler, originHandler)
	server := httptest.NewServer(engine)

	cfg.OriginBaseURL = server.URL + "/playout"

	queueCtx, queueCancel := context.WithCancel(context.Background())
	go memQueue.Run(queueCtx, opts.QueueWorkers, runner.Process)

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	h := &Harness{
		opts:        opts,
		dir:         artifactDir,
		helperBin:   helperBin,
		InputID:     inputID,
		Inputs:      inputs,
		Locks:       locks,
		Origins:     origins,
		Metrics:     metrics,
		Helper:      helper,
		Queue:       memQueue,
		Runner:      runner,
		Cfg:         cfg,
		server:      server,
		client:      client,
		queueCtx:    queueCtx,
		queueCancel: queueCancel,
	}

	_ = ctx // scenario context is used per call; the queue owns its lifecycle
	return h, nil
}

// BaseURL is the real HTTP service base URL.
func (h *Harness) BaseURL() string { return h.server.URL }

// CounterPath is the helper invocation log path.
func (h *Harness) CounterPath() string { return filepath.Join(h.dir, "helper-calls.log") }

// HelperCalls counts lines in the helper invocation log.
func (h *Harness) HelperCalls() (int, error) {
	return CountHelperCalls(h.CounterPath())
}

// Trigger performs one POST /api/v1/notifications/package call and measures
// its response latency.
func (h *Harness) Trigger(ctx context.Context, id uuid.UUID) callResult {
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	url := h.server.URL + "/api/v1/notifications/package?id=" + id.String()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, nil)
	if err != nil {
		return callResult{err: err}
	}

	start := time.Now()
	resp, err := h.client.Do(req)
	latency := time.Since(start)

	if err != nil {
		return callResult{latency: latency, err: err}
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return callResult{status: resp.StatusCode, latency: latency, err: err}
	}

	result := callResult{
		status:  resp.StatusCode,
		latency: latency,
		rawBody: string(body),
	}

	_ = json.Unmarshal(body, &result.resp)

	return result
}

// WaitProcessed waits until at least expected jobs have finished the full
// runner lifecycle (success or failure).
func (h *Harness) WaitProcessed(ctx context.Context, expected int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		snap := h.Metrics.Snapshot()
		if snap.ProcessSucceededTotal+snap.ProcessFailedTotal >= expected {
			return true
		}

		select {
		case <-ctx.Done():
			return false
		case <-time.After(2 * time.Millisecond):
		}
	}

	return false
}

// WaitDrained waits until every enqueued job has been handled by a worker.
func (h *Harness) WaitDrained(ctx context.Context, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if h.Queue.Processed() >= h.Queue.Enqueued() && h.Queue.Enqueued() > 0 {
			return true
		}

		select {
		case <-ctx.Done():
			return false
		case <-time.After(2 * time.Millisecond):
		}
	}

	return false
}

// Close stops the HTTP server and queue workers and removes artifacts unless
// KeepArtifacts is set.
func (h *Harness) Close() {
	h.server.Close()
	h.queueCancel()
	h.client.CloseIdleConnections()

	if !h.opts.KeepArtifacts {
		_ = os.RemoveAll(h.dir)
	}
}

// newCheck is a small helper for scenarios.
func check(name string, ok bool, detail string) Check {
	return Check{Name: name, OK: ok, Detail: detail}
}
