package runner

import (
	"time"

	"github.com/hugolhafner/dskit/backoff"
	"github.com/hugolhafner/go-streams/errorhandler"
	"github.com/hugolhafner/go-streams/logger"
)

// BaseConfig is shared by all runners
type BaseConfig struct {
	Logger           logger.Logger
	PollErrorBackoff backoff.Backoff

	// ErrorHandler is invoked for all errors if more specific handlers are not set
	ErrorHandler errorhandler.Handler

	// SerdeErrorHandler is invoked for serde errors.
	// nil means fall back to ErrorHandler.
	SerdeErrorHandler errorhandler.Handler

	// ProcessingErrorHandler is invoked for processing errors.
	// nil means fall back to ErrorHandler.
	ProcessingErrorHandler errorhandler.Handler

	// ProductionErrorHandler is invoked for production/sink errors.
	// nil means fall back to ErrorHandler.
	ProductionErrorHandler errorhandler.Handler
}

func defaultBaseConfig() BaseConfig {
	l := logger.NewNoopLogger()
	return BaseConfig{
		Logger:           l,
		ErrorHandler:     errorhandler.SilentFail(),
		PollErrorBackoff: backoff.NewFixed(time.Second),
	}
}

type SingleThreadedConfig struct {
	BaseConfig
}

func defaultSingleThreadedConfig() SingleThreadedConfig {
	return SingleThreadedConfig{
		BaseConfig: defaultBaseConfig(),
	}
}

type PartitionedConfig struct {
	BaseConfig
	ChannelBufferSize int
	// ResumeThreshold is the fraction of ChannelBufferSize a paused partition's
	// worker queue must drain to before the partition is resumed
	ResumeThreshold float64
	// WorkerShutdownTimeout is the maximum time a single worker will spend
	// draining its records after a drain request (shutdown or revocation).
	// Records not drained in time stay unmarked and are redelivered upstream.
	WorkerShutdownTimeout time.Duration
	// DrainTimeout is the maximum time shutdown() will wait for ALL workers
	// to finish draining. It bounds the total shutdown drain phase to the
	// service's 5s shutdown budget; workers still stuck afterwards are
	// stopped and their unprocessed records are left for upstream
	// redelivery. Should be >= WorkerShutdownTimeout.
	DrainTimeout time.Duration
	// ReconcileInterval is the maximum interval between backpressure
	// reconciliation passes. Capacity signals wake reconciliation
	// immediately; this ticker is a level-triggered backstop that guarantees
	// a coalesced or lost wake-up can never leave a paused partition stuck.
	// It must be well below the 1s resume contract.
	ReconcileInterval time.Duration
}

func defaultPartitionedConfig() PartitionedConfig {
	return PartitionedConfig{
		BaseConfig:            defaultBaseConfig(),
		ChannelBufferSize:     100,
		ResumeThreshold:       0.5,
		WorkerShutdownTimeout: 5 * time.Second,
		DrainTimeout:          5 * time.Second,
		ReconcileInterval:     50 * time.Millisecond,
	}
}
