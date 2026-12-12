package service

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/db/model"
	"github.com/google/uuid"
)

// PackageResult describes the outcome of one trigger call.
//
// Accepted=true means this call claimed the per-input single-flight gate and
// enqueued a new packaging run (RunID is its fencing token). Accepted=false
// means an identical trigger arrived while a run for the same input was in
// progress; the call still succeeds (coalesced) and no second task is started.
type PackageResult struct {
	InputID  uuid.UUID `json:"input_id"`
	RunID    string    `json:"run_id,omitempty"`
	Accepted bool      `json:"accepted"`
	// Status is "accepted" for a new run or "coalesced" for a duplicate.
	Status string `json:"status"`
	TaskID string `json:"task_id,omitempty"`
}

// TaskEnqueuer abstracts the queue used to hand an accepted run to a worker.
// The production adapter wraps the asynq client; the verification harness
// uses an in-process queue that invokes the same PackageRunner.
type TaskEnqueuer interface {
	EnqueuePackage(ctx context.Context, payload StreamPayload) (taskID string, err error)
}

type NotificationHandler interface {
	PackageStream(context.Context, uuid.UUID) (PackageResult, error)
}

type notificationHandler struct {
	enqueuer TaskEnqueuer
	store    db.InputStore
	locks    RunLock
	cfg      *config.Config
	metrics  *PackageMetrics
	logf     func(format string, args ...any)
}

// NotificationOption configures a notificationHandler.
type NotificationOption func(*notificationHandler)

// WithNotificationLogger overrides the logger used for trigger-side log
// lines (the production default is the standard logger).
func WithNotificationLogger(logf func(format string, args ...any)) NotificationOption {
	return func(h *notificationHandler) {
		if logf != nil {
			h.logf = logf
		}
	}
}

// NewNotificationHandler creates the trigger service. The lock is the
// per-input single-flight gate; every accepted trigger gets a fresh RunID
// which travels with the task and fences both the origin cleanup and the
// lock release in PackageRunner.
func NewNotificationHandler(
	enqueuer TaskEnqueuer,
	store db.InputStore,
	locks RunLock,
	cfg *config.Config,
	metrics *PackageMetrics,
	opts ...NotificationOption,
) NotificationHandler {
	if metrics == nil {
		metrics = NewPackageMetrics()
	}

	h := &notificationHandler{
		enqueuer: enqueuer,
		store:    store,
		locks:    locks,
		cfg:      cfg,
		metrics:  metrics,
		logf:     log.Printf,
	}

	for _, opt := range opts {
		opt(h)
	}

	return h
}

func (h *notificationHandler) PackageStream(ctx context.Context, id uuid.UUID) (PackageResult, error) {
	h.metrics.incTriggers()

	input, err := h.store.GetInput(ctx, id)
	if err != nil {
		return PackageResult{InputID: id}, err
	}

	runID := uuid.NewString()

	// Atomic single-flight claim. The store operation is linearizable
	// (Redis SET NX PX / in-process mutex), so N concurrent triggers for the
	// same input produce exactly one acquired=true.
	acquired, err := h.locks.Acquire(ctx, id, runID, runLockTTL(h.cfg))
	if err != nil {
		return PackageResult{InputID: id, RunID: runID}, fmt.Errorf("acquire packaging lock for input %s: %w", id, err)
	}

	if !acquired {
		h.metrics.incCoalesced()
		h.logf("Package trigger for input %s coalesced: a packaging run is already in progress", id)

		// Success semantics for duplicate triggers: the caller does not need
		// to wait for the in-flight run and must not see an error.
		return PackageResult{
			InputID:  id,
			Accepted: false,
			Status:   "coalesced",
		}, nil
	}

	h.metrics.incAccepted()

	payload := StreamPayload{
		ID:            input.ID,
		RunID:         runID,
		Input:         toServiceInput(input),
		Address:       sourceRTMPAddr(h.cfg),
		OriginAddress: originBaseURL(h.cfg),
		PlayoutPath:   h.cfg.PlayoutPath,
	}

	taskID, err := h.enqueuer.EnqueuePackage(ctx, payload)
	if err != nil {
		h.metrics.incEnqueueFailure()
		// The run never reached a worker. Release the gate we claimed with
		// our token so the input is immediately triggerable again; the
		// token CAS guarantees we cannot release a newer owner's lock.
		if releaseErr := h.locks.Release(context.Background(), id, runID); releaseErr != nil {
			h.logf("Failed to release packaging lock after enqueue error for input %s: %v", id, releaseErr)
		}

		return PackageResult{InputID: id, RunID: runID, Accepted: true, Status: "accepted"},
			fmt.Errorf("enqueue packaging task for input %s: %w", id, err)
	}

	h.logf("Package Stream accepted: input=%s run=%s task=%s", id, runID, taskID)

	return PackageResult{
		InputID:  id,
		RunID:    runID,
		Accepted: true,
		Status:   "accepted",
		TaskID:   taskID,
	}, nil
}

// toServiceInput converts the persisted model (with preloaded profiles) into
// the service-layer Input consumed by the command builder.
func toServiceInput(in model.Input) Input {
	audioProfiles := make([]AudioProfile, len(in.AudioProfiles))
	for i, audio := range in.AudioProfiles { //nolint:gocritic // model value copies are intentional
		audioProfiles[i] = AudioProfile{
			InputID: in.ID,
			Codec:   audio.Codec,
			Bitrate: audio.Bitrate,
		}
	}

	videoProfiles := make([]VideoProfile, len(in.VideoProfiles))
	for i, video := range in.VideoProfiles { //nolint:gocritic // model value copies are intentional
		videoProfiles[i] = VideoProfile{
			InputID:        in.ID,
			Codec:          video.Codec,
			Bitrate:        video.Bitrate,
			MaxKeyInterval: video.MaxKeyInterval,
			Framerate:      video.Framerate,
			Width:          video.Width,
			Height:         video.Height,
		}
	}

	return Input{
		ID:            in.ID,
		Name:          in.Name,
		Format:        in.Format,
		AudioProfiles: audioProfiles,
		VideoProfiles: videoProfiles,
	}
}

func runLockTTL(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.RunLockTTL > 0 {
		return cfg.RunLockTTL
	}

	return defaultRunLockTTL
}

func sourceRTMPAddr(cfg *config.Config) string {
	if cfg != nil && cfg.SourceRTMPAddr != "" {
		return cfg.SourceRTMPAddr
	}

	return DefaultSourceRTMPAddr
}

func originBaseURL(cfg *config.Config) string {
	if cfg != nil && cfg.OriginBaseURL != "" {
		return cfg.OriginBaseURL
	}

	return DefaultOriginBaseURL
}
