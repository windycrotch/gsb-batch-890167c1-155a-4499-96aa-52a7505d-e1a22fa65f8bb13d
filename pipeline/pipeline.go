package pipeline

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/n0rdy/pippin/configs"
	"github.com/n0rdy/pippin/lifecycle"
	"github.com/n0rdy/pippin/logging"
	"github.com/n0rdy/pippin/ratelimiter"
	"github.com/n0rdy/pippin/stages"
	"github.com/n0rdy/pippin/types"
	"github.com/n0rdy/pippin/types/statuses"
)

// Pipeline is a data processing pipeline.
// It is created with the [FromSlice], [FromMap] or [FromChannel] functions.
// The pipeline consists of stages, which are created with the functions from the [stages] package.
//
// The pipeline object contains only the initial stage, and there is no way to navigate the stages explicitly within the [Pipeline] object.
//
// The pipeline exposes:
// the [Pipeline.Start] method, which starts the pipeline if it was created with the delayed manual start;
// the [Pipeline.Interrupt] method, which gracefully tries to interrupt the pipeline;
// the [Pipeline.Close] method, which closes the pipeline resources;
// the [Pipeline.InitStage] field, which is the initial stage of the pipeline;
// the [Pipeline.Status] field, which is the current status of the pipeline.
//
// The terminal status is arbitrated by an internal one-shot lifecycle: normal
// completion, explicit interrupt and timeout race safely, and exactly one
// terminal status wins. The Status field is updated when the winning terminal
// transition is applied; cross-goroutine readers should poll it with a
// deadline (the status is not guaranteed to be visible at the exact instant
// the result is produced, but it converges promptly).
type Pipeline[A any] struct {
	InitStage     stages.Stage[A]
	Status        statuses.Status
	rateLimiter   *ratelimiter.RateLimiter
	starter       chan struct{}
	life          *lifecycle.Lifecycle
	ctx           context.Context
	ctxCancelFunc context.CancelFunc
	logger        logging.Logger

	// startMu serializes the manual-start transition so that Start can never
	// close the starter broadcast channel twice or release a pipeline that has
	// already reached a terminal state.
	startMu sync.Mutex

	// started is guarded by startMu and records whether the manual start
	// broadcast has been released.
	started bool

	// statusMu serializes writes to the exported Status field coming from
	// Start and from the terminal lifecycle callback. Concurrent direct reads
	// of the exported field follow the documented eventual-consistency
	// contract; callers that poll from another goroutine should use
	// StatusValue.
	statusMu sync.Mutex

	// closeOnce makes Close idempotent.
	closeOnce sync.Once
}

type parsedConfigs struct {
	starter             chan struct{}
	pipelineRateLimiter *ratelimiter.RateLimiter
	stageRateLimiter    *ratelimiter.RateLimiter
	timeout             time.Duration
	logger              logging.Logger
	initStageConfig     *parsedInitStageConfigs
}

type parsedInitStageConfigs struct {
	timeout time.Duration
	logger  logging.Logger
}

// StatusValue returns the current pipeline status through the internal
// atomic arbiter. It is safe for concurrent use and is the recommended way
// for callers that poll the status from another goroutine (the exported
// [Pipeline.Status] field follows the library's eventual-consistency
// contract and is read directly by the existing API).
func (p *Pipeline[A]) StatusValue() statuses.Status {
	return p.life.Status()
}

// Start starts the pipeline if it was created with the delayed manual start.
// It returns true if this call released the start signal, false otherwise
// (the pipeline was not created with ManualStart, was already started, or has
// already reached a terminal status such as Interrupted or TimedOut).
//
// Start is safe to call concurrently and repeatedly: it never panics and never
// blocks on the start channel.
func (p *Pipeline[A]) Start() bool {
	p.startMu.Lock()
	defer p.startMu.Unlock()

	if p.started {
		return false
	}
	// Atomically claim the Pending -> Running transition. If a terminal
	// transition (interrupt/timeout/completion) won the race first, the CAS
	// fails and Start reports that it did not release the pipeline.
	if !p.life.MarkRunningFromPending() {
		return false
	}

	p.started = true
	p.statusMu.Lock()
	p.Status = statuses.Running
	p.statusMu.Unlock()

	if p.starter != nil {
		// The starter channel is a broadcast signal: closing it releases the
		// feeder and every stage waiting on the same channel. It is closed only
		// here, exactly once, under startMu.
		close(p.starter)
	}
	return true
}

// Interrupt gracefully tries to interrupt the pipeline.
// There is no guarantee that the pipeline will be interrupted immediately:
// in-flight processing steps are allowed to finish, but the cancellation
// signal is propagated and all pipeline goroutines wind down promptly.
//
// Interrupt is safe to call concurrently and repeatedly, including after the
// pipeline has already finished (Done/TimedOut/Interrupted) or after Close:
// exactly one terminal status is chosen by the internal arbiter, so calls
// never panic or block.
func (p *Pipeline[A]) Interrupt() {
	p.life.Finish(statuses.Interrupted)
}

// Close closes the pipeline resources (notably the pipeline-wide rate limiter).
// It is idempotent and safe to call after Interrupt/TimedOut/Done, including
// concurrently with the pipeline shutdown.
func (p *Pipeline[A]) Close() error {
	p.closeOnce.Do(func() {
		ratelimiter.CloseSafely(p.rateLimiter)
	})
	return nil
}

// FromSlice creates a pipeline from a slice.
// ctx param is used to interrupt the execution if the pipeline is interrupted.
func FromSlice[T any](s []T, confs ...configs.PipelineConfig) *Pipeline[T] {
	return from(func(ch chan<- T, ctx context.Context) {
		for _, e := range s {
			if ctx.Err() != nil {
				return
			}
			ch <- e
		}
	}, confs...)
}

// FromMap creates a pipeline from a map.
// ctx param is used to interrupt the execution if the pipeline is interrupted.
func FromMap[K comparable, V any](m map[K]V, confs ...configs.PipelineConfig) *Pipeline[types.Tuple[K, V]] {
	return from(func(ch chan<- types.Tuple[K, V], ctx context.Context) {
		for k, v := range m {
			if ctx.Err() != nil {
				return
			}
			ch <- types.Tuple[K, V]{First: k, Second: v}
		}
	}, confs...)
}

// FromChannel creates a pipeline from a channel.
// The elements from the channel will be sent to the pipeline exactly once.
// The function keeps reading from the channel until it is closed.
// Since it's an external channel, make sure to close it once it is not needed anymore, as otherwise the pipeline won't be finished.
//
// ctx param is used to interrupt the execution if the pipeline is interrupted.
func FromChannel[T any](fromCh <-chan T, confs ...configs.PipelineConfig) *Pipeline[T] {
	return from(func(ch chan<- T, ctx context.Context) {
		running := true
		for running {
			select {
			case e, ok := <-fromCh:
				if ok {
					ch <- e
				} else {
					running = false
				}
			case <-ctx.Done():
				return
			}
		}
	}, confs...)
}

// from creates a pipeline from a pipeline init function.
// As a result, a [Pipeline] object is returned with the initial stage [stages.Stage] within.
// This [stages.Stage] object should be passed to the next stages like transform and/or aggregate.
//
// The [from] function accepts pipeline configs as optional parameters. Only the first config is used, the rest are ignored.
// The configs are used to configure the pipeline:
//
// The [configs.PipelineConfig.ManualStart] config can be used to delay the pipeline start until [pipeline.Pipeline.Start] is called.
//
// It is also possible to limit the number of goroutines that can be spawned:
// use [configs.PipelineConfig.MaxGoroutinesTotal] to limit the number of goroutines for the whole pipeline,
// use [configs.PipelineConfig.MaxGoroutinesPerStage] to limit the number of goroutines per stage.
// There is a possibility to change the limit for each stage individually - see [configs.StageConfig.MaxGoroutines].
// If the limit is reached, then the pipeline will wait until the number of goroutines is decreased.
//
// The [configs.PipelineConfig.Timeout] config can be used to set the timeout for the pipeline.
//
// Use [configs.PipelineConfig.Logger] to set the logger for the pipeline.
//
// The [configs.PipelineConfig.InitStageConfig] config can be used to configure the initial stage.
// See [configs.StageConfig] for more details.
func from[T any](pipelineInitFunc func(chan<- T, context.Context), confs ...configs.PipelineConfig) *Pipeline[T] {
	initChan := make(chan T)
	ctx, ctxCancelFunc := context.WithCancel(context.Background())

	pc := parseConfigs(confs...)

	starter := pc.starter
	pipelineLogger := pc.logger

	initialStatus := statuses.Status(statuses.Running)
	if starter != nil {
		initialStatus = statuses.Pending
	}

	pipelineLogger.Debug("Pipeline: initiating...")

	// The lifecycle is the single arbiter of the terminal status. Its
	// onTerminal callback applies the status to the exported field and performs
	// the shared shutdown actions exactly once, on the goroutine that wins the
	// arbitration. p is assigned before any goroutine or caller can trigger a
	// terminal transition, so the callback can safely write p.Status.
	var p *Pipeline[T]
	life := lifecycle.New(initialStatus, func(terminal statuses.Status) {
		p.statusMu.Lock()
		p.Status = terminal
		p.statusMu.Unlock()
		pipelineLogger.Info("Pipeline: finished with status " + terminal.String())
		ctxCancelFunc()
		_ = pipelineLogger.Close()
	})

	initStage := stages.NewInitStage(
		initChan, pc.pipelineRateLimiter, pc.stageRateLimiter, starter,
		ctx, ctxCancelFunc, life, pipelineLogger,
	)
	p = &Pipeline[T]{
		InitStage:     initStage,
		Status:        initialStatus,
		rateLimiter:   pc.pipelineRateLimiter,
		starter:       starter,
		life:          life,
		ctx:           ctx,
		ctxCancelFunc: ctxCancelFunc,
		logger:        pipelineLogger,
	}

	localLogger, pipelineSpecific := localLogger(pipelineLogger, confs...)
	localTimeout := localTimeout(confs...)

	var stageIdAsString string
	customStageId := customStageId(confs...)
	if customStageId != 0 {
		stageIdAsString = "stage " + strconv.FormatInt(customStageId, 10) + ": "
	} else {
		stageIdAsString = "stage " + strconv.FormatInt(stages.InitStageId, 10) + ": "
	}

	go func() {
		defer close(initChan)
		if pipelineSpecific {
			// The init-stage-specific logger is only used by this feeder
			// goroutine, so close it when the feeder finishes instead of at
			// construction time (the constructor returns immediately).
			defer func() {
				_ = localLogger.Close()
			}()
		}

		if starter != nil {
			pipelineLogger.Debug("Pipeline: waiting for the start signal...")
			localLogger.Debug(stageIdAsString + "waiting for the start signal...")

			select {
			case <-starter:
				pipelineLogger.Debug("Pipeline: start signal received")
				localLogger.Debug(stageIdAsString + "start signal received")
			case <-ctx.Done():
				pipelineLogger.Debug("Pipeline: interrupted before the start signal")
				localLogger.Debug(stageIdAsString + "context done signal received before the start signal")
				// If the pipeline is interrupted before it is started, the
				// context cancellation releases every waiting stage; the
				// starter broadcast channel is intentionally left open.
				return
			}
		}

		pipelineLogger.Info("Pipeline: started")
		localLogger.Info(stageIdAsString + "started")

		// Start the pipeline-wide timeout watcher if configured. It exits as
		// soon as the shared context is canceled (which happens on every
		// terminal transition, including normal completion).
		if pc.timeout > 0 {
			go func() {
				select {
				case <-time.After(pc.timeout):
					pipelineLogger.Info("Pipeline: timeout reached for pipeline - interrupting the pipeline")
					life.Finish(statuses.TimedOut)
				case <-ctx.Done():
				}
			}()
		}

		// Start the init-stage timeout watcher if configured.
		if localTimeout > 0 {
			go func() {
				select {
				case <-time.After(localTimeout):
					localLogger.Info(stageIdAsString + "timeout reached for stage - interrupting the pipeline")
					life.Finish(statuses.TimedOut)
				case <-ctx.Done():
				}
			}()
		}

		initFuncCtx, initFuncCancelFunc := context.WithCancel(initStage.Context())
		defer initFuncCancelFunc()

		pipelineInitFunc(initChan, initFuncCtx)

		localLogger.Info(stageIdAsString + "finished")
	}()

	return p
}

func parseConfigs(confs ...configs.PipelineConfig) *parsedConfigs {
	var starter chan struct{}
	var pipelineRateLimiter *ratelimiter.RateLimiter
	var stageRateLimiter *ratelimiter.RateLimiter
	var timeout time.Duration
	var logger logging.Logger
	var parsedInitStageConf *parsedInitStageConfigs

	if len(confs) > 0 {
		conf := confs[0]
		if conf.ManualStart {
			starter = make(chan struct{})
		}
		if conf.MaxGoroutinesTotal > 0 {
			pipelineRateLimiter = ratelimiter.NewRateLimiter(conf.MaxGoroutinesTotal)
		}
		if conf.MaxGoroutinesPerStage > 0 {
			stageRateLimiter = ratelimiter.NewRateLimiter(conf.MaxGoroutinesPerStage)
		}
		if conf.Timeout > 0 {
			timeout = conf.Timeout
		}
		if conf.Logger != nil {
			logger = conf.Logger
		}

		initStageConf := conf.InitStageConfig
		if initStageConf != nil {
			parsedInitStageConf = &parsedInitStageConfigs{}

			if initStageConf.Timeout > 0 {
				parsedInitStageConf.timeout = initStageConf.Timeout
			}
			if initStageConf.Logger != nil {
				parsedInitStageConf.logger = initStageConf.Logger
			}
		}
	}

	if logger == nil {
		logger = logging.NewNoOpsLogger()
	}

	return &parsedConfigs{
		starter:             starter,
		pipelineRateLimiter: pipelineRateLimiter,
		stageRateLimiter:    stageRateLimiter,
		timeout:             timeout,
		logger:              logger,
		initStageConfig:     parsedInitStageConf,
	}
}

func localLogger(pipelineLogger logging.Logger, confs ...configs.PipelineConfig) (logging.Logger, bool) {
	if len(confs) == 0 {
		return pipelineLogger, false
	}

	conf := confs[0].InitStageConfig
	if conf != nil && conf.Logger != nil {
		// stage configs overrides pipeline configs for logger
		return conf.Logger, true
	}
	return pipelineLogger, false
}

func localTimeout(confs ...configs.PipelineConfig) time.Duration {
	if len(confs) == 0 {
		return 0
	}

	conf := confs[0].InitStageConfig
	if conf != nil {
		// stage configs overrides pipeline configs for timeout
		return conf.Timeout
	}
	return 0
}

func customStageId(confs ...configs.PipelineConfig) int64 {
	if len(confs) == 0 {
		return 0
	}

	conf := confs[0].InitStageConfig
	if conf != nil {
		return conf.CustomId
	}
	return 0
}
