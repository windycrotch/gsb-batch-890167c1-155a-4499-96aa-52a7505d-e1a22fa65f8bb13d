package service

import (
	"context"
	"fmt"
	"log"

	"encoding/json"

	"github.com/dionysia-dev/dionysia/internal/config"
	"github.com/google/uuid"
	"github.com/hibiken/asynq"
)

const (
	// TypeStreamPackage is the asynq task type for packaging one input.
	TypeStreamPackage = "stream:package"

	// DefaultSourceRTMPAddr is the media-server ingest address the packager
	// pulls the live source from when no explicit source is configured.
	DefaultSourceRTMPAddr = "rtmp://media-server:1935"

	// DefaultOriginBaseURL is the playout origin base URL written to the
	// routing store for playback side. The full playlist is
	// <OriginBaseURL>/<input-id>/index.m3u8.
	DefaultOriginBaseURL = "http://localhost:8081/playout"
)

type StreamPayload struct {
	// ID is the input ID the packaging run belongs to.
	ID uuid.UUID `json:"id"`
	// RunID uniquely identifies one accepted trigger/run. It is the fencing
	// token for both the dedup lock and the origin record ownership.
	RunID string `json:"run_id,omitempty"`
	Input Input  `json:"input"`
	// Address is the RTMP (or other) source address the packaging command
	// pulls from, e.g. rtmp://media-server:1935.
	Address string `json:"address"`
	// OriginAddress is the origin address written to the routing store for
	// the playback side while this run is active.
	OriginAddress string `json:"origin_address,omitempty"`
	PlayoutPath   string `json:"playout_path"`
}

// NewPackageTask builds the legacy packaging task shape used by the original
// notification path and unit tests. New callers use NewPackageTaskFromPayload
// so the run token and origin address travel with the task.
func NewPackageTask(id uuid.UUID, input Input, cfg *config.Config) (*asynq.Task, error) {
	payload, err := json.Marshal(StreamPayload{
		ID:            id,
		RunID:         id.String(),
		Input:         input,
		Address:       DefaultSourceRTMPAddr,
		OriginAddress: DefaultOriginBaseURL,
		PlayoutPath:   cfg.PlayoutPath,
	})
	if err != nil {
		return nil, err
	}

	return asynq.NewTask(TypeStreamPackage, payload), nil
}

// NewPackageTaskFromPayload marshals a fully populated StreamPayload into an
// asynq task. The task is enqueued with MaxRetry(0): a packaging command
// failure is terminal for that delivery and the input is re-armed by the
// runner's cleanup, so the next trigger starts a fresh run instead of
// retrying the same failed command forever.
func NewPackageTaskFromPayload(p StreamPayload) (*asynq.Task, error) {
	if p.RunID == "" {
		p.RunID = p.ID.String()
	}

	payload, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}

	return asynq.NewTask(TypeStreamPackage, payload), nil
}

// HandleStreamPackageTask is the original package handler kept for backward
// compatibility with the existing unit test and asynq mux registration. The
// production worker now registers PackageRunner.HandleAsynq, which adds the
// origin-record lifecycle, token-scoped cleanup and single-flight release.
func HandleStreamPackageTask(_ context.Context, t *asynq.Task) error {
	var p StreamPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("failed to unmarshal json: %v: %w", err, asynq.SkipRetry)
	}

	log.Printf("Packaging stream %s (run %s)", p.ID.String(), p.RunID)

	cfg := NewDefaultCommandConfig()
	builder := NewGPACCommandBuilder(cfg)
	cmd := builder.Build(p.ID.String(), p.Address, p.PlayoutPath, p.Input)

	if err := cmd.Execute(); err != nil {
		log.Printf("Failed to execute command: %v", err)

		return fmt.Errorf("failed to execute command: %v: %w", err, asynq.SkipRetry)
	}

	log.Printf("Stream %s command executed successfully\n", p.ID.String())

	return nil
}
