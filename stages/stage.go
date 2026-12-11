package stages

import (
	"context"

	"github.com/n0rdy/pippin/lifecycle"
	"github.com/n0rdy/pippin/logging"
	"github.com/n0rdy/pippin/ratelimiter"
	"github.com/n0rdy/pippin/types/statuses"
)

const (
	InitStageId = 1
)

// Stage is a struct that represents a stage in a pipeline.
// It is created either by a pipeline (the initial stage only) via the [NewInitStage] function, or by another stage via the [FromStage] function.
//
// The stage exposes:
//
// the [Stage.InterruptPipeline] function, which interrupts the pipeline.
// It is intended for internal use only.
// If you need to stop the pipeline, don't use this function, call the [pipeline.Pipeline.Interrupt] function instead;
//
// the [Stage.SetPipelineStatus] function, which sets the status of the pipeline;
// This function is for the internal use only. The terminal status is arbitrated
// by the shared [lifecycle.Lifecycle], so only the first terminal status wins;
//
// the [Stage.Context] function, which returns the context of the stage;
//
// the [Stage.Id] field, which is the id of the stage.
// This field is not used internally as of today, but it might be a part of a future features.
// It might be a good idea to use this field to identify the stage in the logs if needed;
//
// the [Stage.Chan] field, which is the read-only channel of the stage.
// The stage reads from this channel and passes the data to the next stage.
// The channel is created and closed by the previous stage or the pipeline (for the initial stage only);
//
// the [Stage.PipelineRateLimiter] field, which is the rate limiter of the pipeline.
// If present, it is used to limit the max number of goroutines that can be created by the pipeline.
// The stage passes it to the next stage;
//
// the [Stage.StageRateLimiter] field, which is the rate limiter of the stage.
// If present, it is used to limit the max number of goroutines that can be created by the stage.
// The stage passes it to the next stage, however, the next stage can create its own rate limiter and use it instead
// if the [configs.StageConfig.MaxGoroutines] option is provided for the next stage;
//
// the [Stage.Starter] field, which is the channel that is used to start the stage.
// It is used for the delayed manual pipeline start feature to start each stage.
// For a manually started pipeline it is the same broadcast channel shared by
// every stage: it is closed once by [pipeline.Pipeline.Start] to release the
// whole pipeline, and it is never closed by the stages themselves.
type Stage[T any] struct {
	Id                    int64
	Chan                  <-chan T
	PipelineRateLimiter   *ratelimiter.RateLimiter
	StageRateLimiter      *ratelimiter.RateLimiter
	Starter               chan struct{}
	Logger                logging.Logger
	stageCtx              context.Context
	stageCtxCancelFunc    context.CancelFunc
	pipelineCtxCancelFunc context.CancelFunc
	life                  *lifecycle.Lifecycle
}

// NewInitStage is a function that creates a new stage based on the provided parameters.
func NewInitStage[T any](ch <-chan T, pipelineRateLimiter *ratelimiter.RateLimiter, stageRateLimiter *ratelimiter.RateLimiter, starter chan struct{}, pipelineCtx context.Context, pipelineCtxCancelFunc context.CancelFunc, life *lifecycle.Lifecycle, logger logging.Logger) Stage[T] {
	stageCtx, stageCtxCancelFunc := context.WithCancel(pipelineCtx)

	return Stage[T]{
		Id:                    InitStageId,
		Chan:                  ch,
		PipelineRateLimiter:   pipelineRateLimiter,
		StageRateLimiter:      stageRateLimiter,
		Starter:               starter,
		Logger:                logger,
		stageCtx:              stageCtx,
		stageCtxCancelFunc:    stageCtxCancelFunc,
		pipelineCtxCancelFunc: pipelineCtxCancelFunc,
		life:                  life,
	}
}

// FromStage is a function that creates a new stage based on the provided parameters and the previous stage.
// The following arguments are reused from the previous stage:
// [Stage.PipelineRateLimiter]
// [Stage.pipelineCtxCancelFunc]
// [Stage.life]
// [Stage.Starter] (the shared manual-start broadcast channel)
//
// The new state context is created based on the previous stage context.
func FromStage[In, Out any](stage Stage[In], ch <-chan Out, starter chan struct{}) Stage[Out] {
	stageCtx, stageCtxCancelFunc := context.WithCancel(stage.stageCtx)

	return Stage[Out]{
		Id:                    stage.Id + 1,
		Chan:                  ch,
		PipelineRateLimiter:   stage.PipelineRateLimiter,
		StageRateLimiter:      ratelimiter.Copy(stage.StageRateLimiter),
		Starter:               starter,
		Logger:                stage.Logger,
		stageCtx:              stageCtx,
		stageCtxCancelFunc:    stageCtxCancelFunc,
		pipelineCtxCancelFunc: stage.pipelineCtxCancelFunc,
		life:                  stage.life,
	}
}

// InterruptPipeline is a function that interrupts the pipeline.
// It is intended for internal use only.
// If you need to interrupt the pipeline, call the [pipeline.Pipeline.Interrupt] function instead.
func (s *Stage[T]) InterruptPipeline() {
	if s.pipelineCtxCancelFunc != nil {
		s.pipelineCtxCancelFunc()
	}
}

// SetPipelineStatus is a function that sets the status of the pipeline.
// This function is for the internal use only.
// The terminal status is arbitrated by the shared Lifecycle: only the first
// terminal status wins, and all concurrent or repeated calls are safe no-ops
// that return the winning status.
func (s *Stage[T]) SetPipelineStatus(status statuses.Status) {
	if s.life != nil {
		s.life.Finish(status)
	}
}

// Lifecycle returns the shared pipeline lifecycle arbiter. It is intended for
// internal use by the aggregation stages.
func (s *Stage[T]) Lifecycle() *lifecycle.Lifecycle {
	return s.life
}

// Context is a function that returns the context of the stage.
func (s *Stage[T]) Context() context.Context {
	return s.stageCtx
}
