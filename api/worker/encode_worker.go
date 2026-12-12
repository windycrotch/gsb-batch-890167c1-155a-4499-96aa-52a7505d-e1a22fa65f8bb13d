package worker

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/alfg/openencoder/api/config"
	"github.com/alfg/openencoder/api/data"
	"github.com/alfg/openencoder/api/logging"
	"github.com/alfg/openencoder/api/types"
	"github.com/gocraft/work"
	"github.com/gomodule/redigo/redis"
)

var log = logging.Log

// StaleJobTimeout is how long an intermediate job may go without a heartbeat
// before the periodic reaper considers its owner dead. Heartbeats are written
// every CancelPollInterval while a run is alive, so this is deliberately much
// larger.
const StaleJobTimeout = 2 * time.Minute

// RecoveryInterval controls how often the periodic stale sweep runs.
const RecoveryInterval = 30 * time.Second

// Context defines the job context to be passed to the worker.
type Context struct {
	GUID        string
	Preset      string
	Source      string
	Destination string
	Attempt     int64
}

// Log worker middleware for logging job.
func (c *Context) Log(job *work.Job, next work.NextMiddlewareFunc) error {
	log.Infof("worker: starting job %s", job.Name)
	return next()
}

// FindJob worker middleware for setting job context from job arguments.
func (c *Context) FindJob(job *work.Job, next work.NextMiddlewareFunc) error {
	if _, ok := job.Args["guid"]; ok {
		c.GUID = job.ArgString("guid")
		if err := job.ArgError(); err != nil {
			return err
		}
	}
	if _, ok := job.Args["preset"]; ok {
		c.Preset = job.ArgString("preset")
		if err := job.ArgError(); err != nil {
			return err
		}
	}
	if _, ok := job.Args["source"]; ok {
		c.Source = job.ArgString("source")
		if err := job.ArgError(); err != nil {
			return err
		}
	}
	if _, ok := job.Args["destination"]; ok {
		c.Destination = job.ArgString("destination")
		if err := job.ArgError(); err != nil {
			return err
		}
	}
	if _, ok := job.Args["attempt"]; ok {
		c.Attempt = job.ArgInt64("attempt")
		if err := job.ArgError(); err != nil {
			return err
		}
	}
	return next()
}

// SendJob worker handler for running job. It always returns nil: all job
// outcomes (including failures and cancellations) are persisted by the runner,
// and returning an error would make the queue retry the message and risk a
// second execution stream.
func (c *Context) SendJob(job *work.Job) error {
	guid := job.ArgString("guid")
	preset := job.ArgString("preset")
	source := job.ArgString("source")
	destination := job.ArgString("destination")
	attempt := int64(0)
	if _, ok := job.Args["attempt"]; ok {
		attempt = job.ArgInt64("attempt")
	}

	j := types.Job{
		GUID:        guid,
		Preset:      preset,
		Source:      source,
		Destination: destination,
		Attempt:     attempt,
	}

	// Ownership claim and the full fenced pipeline happen inside runEncodeJob.
	runEncodeJob(j)
	log.Infof("worker: message handled guid=%s attempt=%d", guid, attempt)
	return nil
}

// Config defines configuration for creating a NewWorker.
type Config struct {
	Host        string
	Port        int
	Namespace   string
	JobName     string
	Concurrency uint
	MaxActive   int
	MaxIdle     int
}

// NewWorker creates a new worker instance to listen and process jobs in the queue.
func NewWorker(workerCfg Config) {
	store := dataPipelineStore{d: data.New()}
	workDir := config.Get().WorkDirectory

	// Startup recovery: jobs left in an intermediate state by the previous
	// process are moved to the restartable error state (never completed) and
	// their leftover temp directories are removed.
	recoverInterruptedJobs(store, workDir)

	// Make a redis pool.
	redisPool := &redis.Pool{
		MaxActive: workerCfg.MaxActive,
		MaxIdle:   workerCfg.MaxIdle,
		Wait:      true,
		Dial: func() (redis.Conn, error) {
			return redis.Dial("tcp",
				fmt.Sprintf("%s:%d", workerCfg.Host, workerCfg.Port))
		},
	}

	// Make a new pool.
	pool := work.NewWorkerPool(Context{},
		workerCfg.Concurrency, workerCfg.Namespace, redisPool)

	// Add middleware that will be executed for each job.
	pool.Middleware((*Context).Log)
	pool.Middleware((*Context).FindJob)

	// Map the name of jobs to handler functions.
	pool.Job(config.Get().WorkerJobName, (*Context).SendJob)

	// Start processing jobs.
	pool.Start()

	// Periodic recovery for jobs abandoned mid-flight while this worker runs
	// (for example a worker host crashed without a clean restart).
	stopRecovery := make(chan struct{})
	go func() {
		ticker := time.NewTicker(RecoveryInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopRecovery:
				return
			case <-ticker.C:
				reapStaleJobs(store, workDir)
			}
		}
	}()

	// Wait for a signal to quit.
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt, syscall.SIGTERM)
	<-signalChan

	close(stopRecovery)
	pool.Stop()
}

// recoverInterruptedJobs performs the immediate startup sweep of all
// intermediate jobs and cleans their working directories.
func recoverInterruptedJobs(store pipelineStore, workDir string) {
	reaped, err := store.ReapIntermediateJobs(
		"worker restarted while job was in an intermediate state")
	if err != nil {
		log.Error("startup recovery sweep failed: ", err)
		return
	}
	for _, r := range reaped {
		log.Infof("worker: recovered interrupted job guid=%s attempt=%d from=%s -> error",
			r.GUID, r.Attempt, r.FromStatus)
		if err := CleanupJobDir(workDir, r.GUID); err != nil {
			log.Warn("failed to clean recovered job dir: ", err)
		}
	}
}

// reapStaleJobs moves intermediate jobs without a recent heartbeat to error and
// removes their temp directories.
func reapStaleJobs(store pipelineStore, workDir string) {
	reaped, err := store.ReapStaleJobs(
		types.IntermediateJobStatuses,
		StaleJobTimeout,
		executionStoppedReason)
	if err != nil {
		log.Error("stale job sweep failed: ", err)
		return
	}
	for _, r := range reaped {
		log.Infof("worker: reaped stale job guid=%s attempt=%d from=%s -> error",
			r.GUID, r.Attempt, r.FromStatus)
		if err := CleanupJobDir(workDir, r.GUID); err != nil {
			log.Warn("failed to clean reaped job dir: ", err)
		}
	}
}

const executionStoppedReason = "execution process stopped while job was in progress"
