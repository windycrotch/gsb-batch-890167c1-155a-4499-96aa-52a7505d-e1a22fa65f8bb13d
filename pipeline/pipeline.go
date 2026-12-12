package pipeline

import (
	"context"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/engine"
	"github.com/vnvo/prensio/pipeline/mysql_source"
	"github.com/vnvo/prensio/pipeline/transform"
)

// CDCPipeline wires the MySQL source, the transformer, the Kafka sink and the
// state store into a single engine. Each pipeline owns its own state store and
// therefore advances an independent position.
type CDCPipeline struct {
	name   string
	conf   *config.CDCConfig
	engine *engine.Engine
	source *mysql_source.MySQLBinlogSource

	runOnce sync.Once
	done    chan struct{}
}

// NewCDCPipeline constructs a pipeline. It performs no network I/O; connections
// are established when Run starts.
func NewCDCPipeline(name string, conf *config.CDCConfig) (*CDCPipeline, error) {
	src, err := mysql_source.NewMySQLBinlogSource(conf)
	if err != nil {
		return nil, err
	}

	trn, err := transform.NewTransform(conf)
	if err != nil {
		return nil, err
	}

	state, err := NewKafkaStateStore(name, conf)
	if err != nil {
		return nil, err
	}

	sink := NewCDCKafkaSink(&conf.KafkaSink)

	opts := engine.Options{
		Name:          name,
		Retry:         engine.DefaultRetryPolicy(),
		AttemptTimeout: 2 * time.Second,
		ShutdownGrace: 5 * time.Second,
	}

	eng := engine.New(name, src, sink, state, trn, opts)

	return &CDCPipeline{
		name:   name,
		conf:   conf,
		engine: eng,
		source: src,
		done:   make(chan struct{}),
	}, nil
}

// Run blocks until the pipeline stops. Cancelling ctx triggers a graceful drain
// bounded by the engine's shutdown grace period.
func (cdc *CDCPipeline) Run(ctx context.Context) error {
	cdc.runOnce.Do(func() { defer close(cdc.done) })
	log.Infof("[%s] starting pipeline", cdc.name)
	err := cdc.engine.Run(ctx)
	log.Infof("[%s] pipeline stopped. status=%+v", cdc.name, cdc.engine.Status())
	return err
}

// Wait blocks until the pipeline's Run has returned.
func (cdc *CDCPipeline) Wait() { <-cdc.done }

// Status reports the pipeline's observable lifecycle state.
func (cdc *CDCPipeline) Status() engine.Status { return cdc.engine.Status() }

// Query runs an arbitrary statement through the pipeline's MySQL connection,
// primarily for diagnostics and tests.
func (cdc *CDCPipeline) Query(query string) (*mysql.Result, error) {
	return cdc.source.Query(query)
}
