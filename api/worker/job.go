package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/alfg/openencoder/api/config"
	"github.com/alfg/openencoder/api/data"
	"github.com/alfg/openencoder/api/encoder"
	"github.com/alfg/openencoder/api/net"
	"github.com/alfg/openencoder/api/notify"
	"github.com/alfg/openencoder/api/types"
)

// runOutcome is the terminal result of one execution generation.
type runOutcome string

const (
	outcomeCompleted  runOutcome = "completed"
	outcomeCancelled  runOutcome = "cancelled"
	outcomeFailed     runOutcome = "failed"
	outcomeSuperseded runOutcome = "superseded"
)

// pipelineStore is the persistence surface the runner depends on. The
// production adapter is dataPipelineStore over *data.Data; tests supply an
// in-memory implementation with the same conditional semantics.
type pipelineStore interface {
	ClaimJob(guid string, attempt int64, toStatus string) (bool, error)
	GetJobByGUID(guid string) (*types.Job, error)
	TransitionJob(guid string, attempt int64, fromStatuses []string, toStatus, reason string) (bool, error)
	UpdateEncodeProbeByID(id int64, jsonString string) error
	UpdateEncodeOptionsByID(id int64, options string) error
	UpdateEncodeProgressByID(id int64, attempt int64, progress float64, speed string, fps float64) error
	TouchJob(guid string, attempt int64) error
	ReapIntermediateJobs(reason string) ([]data.ReapedJob, error)
	ReapStaleJobs(statuses []string, staleAfter time.Duration, reason string) ([]data.ReapedJob, error)
	GetPresetByName(name string) (*types.Preset, error)
	GetSetting(key string) (*types.Setting, error)
}

// dataPipelineStore adapts the concrete data layer to pipelineStore.
type dataPipelineStore struct {
	d *data.Data
}

func (s dataPipelineStore) ClaimJob(guid string, attempt int64, toStatus string) (bool, error) {
	return s.d.Jobs.ClaimJob(guid, attempt, toStatus)
}

func (s dataPipelineStore) GetJobByGUID(guid string) (*types.Job, error) {
	return s.d.Jobs.GetJobByGUID(guid)
}

func (s dataPipelineStore) TransitionJob(guid string, attempt int64, fromStatuses []string, toStatus, reason string) (bool, error) {
	return s.d.Jobs.TransitionJob(guid, attempt, fromStatuses, toStatus, reason)
}

func (s dataPipelineStore) UpdateEncodeProbeByID(id int64, jsonString string) error {
	return s.d.Jobs.UpdateEncodeProbeByID(id, jsonString)
}

func (s dataPipelineStore) UpdateEncodeOptionsByID(id int64, options string) error {
	return s.d.Jobs.UpdateEncodeOptionsByID(id, options)
}

func (s dataPipelineStore) UpdateEncodeProgressByID(id int64, attempt int64, progress float64, speed string, fps float64) error {
	return s.d.Jobs.UpdateEncodeProgressByID(id, attempt, progress, speed, fps)
}

func (s dataPipelineStore) TouchJob(guid string, attempt int64) error {
	return s.d.Jobs.TouchJob(guid, attempt)
}

func (s dataPipelineStore) ReapIntermediateJobs(reason string) ([]data.ReapedJob, error) {
	return s.d.Jobs.ReapIntermediateJobs(reason)
}

func (s dataPipelineStore) ReapStaleJobs(statuses []string, staleAfter time.Duration, reason string) ([]data.ReapedJob, error) {
	return s.d.Jobs.ReapStaleJobs(statuses, staleAfter, reason)
}

func (s dataPipelineStore) GetPresetByName(name string) (*types.Preset, error) {
	return s.d.Presets.GetPresetByName(name)
}

func (s dataPipelineStore) GetSetting(key string) (*types.Setting, error) {
	return s.d.Settings.GetSetting(key)
}

// Runner executes exactly one job generation. Each queued message that wins
// ClaimJob owns one Runner; the generation fences guarantee that no other
// stream (duplicate delivery, old attempt, restart successor) can mutate the
// same job.
type Runner struct {
	store   pipelineStore
	job     types.Job
	workDir string

	pollInterval     time.Duration
	progressInterval time.Duration

	cancelCtx   context.Context
	cancelFn    context.CancelFunc
	watcherDone chan struct{}

	cancelMu     sync.Mutex
	cancelled    bool
	cancelReason string

	encoderMu sync.Mutex
	encoder   *encoder.FFmpeg

	progress *progressReporter

	// Injectable stage hooks. Nil picks the production implementation. Tests
	// replace these to drive the pipeline without ffmpeg/S3/Redis.
	presignFn  func(job types.Job) (string, error)
	downloadFn func(ctx context.Context, job types.Job, report net.ProgressFunc) error
	probeFn    func(job types.Job) *encoder.FFProbeResponse
	encodeFn   func(r *Runner, probeData *encoder.FFProbeResponse) error
	uploadFn   func(ctx context.Context, job types.Job, report net.ProgressFunc) error
	alertFn    func(job types.Job)
}

// NewRunner creates a Runner for one claimed job generation.
func NewRunner(store pipelineStore, job types.Job, workDir string) *Runner {
	return &Runner{
		store:            store,
		job:              job,
		workDir:          workDir,
		pollInterval:     config.CancelPollInterval,
		progressInterval: ProgressInterval,
	}
}

// markCancelled records the cooperative cancellation signal and aborts any
// context-bound transfer. Idempotent.
func (r *Runner) markCancelled(reason string) {
	r.cancelMu.Lock()
	first := !r.cancelled
	r.cancelled = true
	if r.cancelReason == "" {
		r.cancelReason = reason
	}
	cancelFn := r.cancelFn
	r.cancelMu.Unlock()

	if first && cancelFn != nil {
		cancelFn()
	}
}

func (r *Runner) isCancelled() bool {
	r.cancelMu.Lock()
	defer r.cancelMu.Unlock()
	return r.cancelled
}

func (r *Runner) setEncoder(f *encoder.FFmpeg) {
	r.encoderMu.Lock()
	r.encoder = f
	r.encoderMu.Unlock()
}

func (r *Runner) stopEncoder() {
	r.encoderMu.Lock()
	f := r.encoder
	r.encoderMu.Unlock()
	if f != nil {
		f.Cancel()
	}
}

// checkCancelled returns types.ErrJobCancelled once cancellation was observed
// in-process.
func (r *Runner) checkCancelled() error {
	if r.isCancelled() {
		return types.ErrJobCancelled
	}
	return nil
}

// watchCancellation polls the durable job row. It is the cross-process cancel
// channel: the HTTP cancel endpoint only writes the database, and the worker
// observes it here, kills ffmpeg and lets the fenced stage gates stop the
// pipeline before upload/completion.
func (r *Runner) watchCancellation() {
	defer close(r.watcherDone)
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.cancelCtx.Done():
			return
		case <-ticker.C:
		}

		current, err := r.store.GetJobByGUID(r.job.GUID)
		if err != nil || current == nil {
			continue
		}

		// A restart created a newer generation: this stream is superseded.
		if current.Attempt != r.job.Attempt {
			r.markCancelled(fmt.Sprintf("superseded by attempt=%d", current.Attempt))
			r.stopEncoder()
			return
		}

		// Operator cancellation is the one terminal state the watcher acts on.
		// Other terminal states (our own error/completed writes) match this
		// attempt and must not self-trigger cancellation.
		if current.Status == types.JobCancelled {
			r.markCancelled("cancelled by operator")
			r.stopEncoder()
			return
		}

		// Heartbeat so the stale-job reaper does not reclaim a live generation.
		if err := r.store.TouchJob(r.job.GUID, r.job.Attempt); err != nil {
			log.Error("failed to heartbeat job: ", err)
		}
	}
}

// advance performs a generation-fenced stage transition. A rejected update
// (the status was changed by cancel/restart/reaper) is reported as
// types.ErrJobCancelled so the caller stops without writing a terminal state
// that belongs to another actor.
func (r *Runner) advance(to string, from ...string) error {
	if err := r.checkCancelled(); err != nil {
		return err
	}
	if len(from) == 0 {
		from = types.ActiveJobStatuses
	}
	ok, err := r.store.TransitionJob(r.job.GUID, r.job.Attempt, from, to, "stage advance")
	if err != nil {
		return err
	}
	if !ok {
		return types.ErrJobCancelled
	}
	return nil
}

// fail moves the generation to the restartable error state, but only while it
// is still active and owned by this attempt.
func (r *Runner) fail(reason string) {
	ok, err := r.store.TransitionJob(r.job.GUID, r.job.Attempt,
		types.ActiveJobStatuses, types.JobError, reason)
	if err != nil {
		log.Error("failed to record job error: ", err)
		return
	}
	if !ok {
		log.Infof("job guid=%s attempt=%d no longer active; error not overwritten",
			r.job.GUID, r.job.Attempt)
	}
}

// observeCancellation decides whether a stage error/condition means the run
// was cancelled or superseded. It re-checks the durable row to close the race
// where the stage failed just before the watcher ticked.
func (r *Runner) observeCancellation(err error) bool {
	if r.isCancelled() {
		return true
	}
	current, statusErr := r.store.GetJobByGUID(r.job.GUID)
	if statusErr == nil && current != nil {
		if current.Attempt != r.job.Attempt || current.Status == types.JobCancelled {
			r.markCancelled("durable cancellation/supersession observed")
			return true
		}
	}
	if errors.Is(err, types.ErrJobCancelled) || errors.Is(err, encoder.ErrCancelled) {
		r.markCancelled("encoder/stage cancellation")
		return true
	}
	return false
}

// Run executes the full pipeline for one claimed generation and always cleans
// its temporary directory.
func (r *Runner) Run(parent context.Context) runOutcome {
	r.cancelCtx, r.cancelFn = context.WithCancel(parent)
	defer r.cancelFn()
	r.watcherDone = make(chan struct{})
	go r.watchCancellation()
	defer func() {
		r.cancelFn()
		<-r.watcherDone
	}()

	// Start from a clean directory for this generation: removes leftovers from
	// a previous run/restart before creating src/dst.
	localSource, err := PrepareJobDir(r.workDir, r.job.GUID, r.job.Source, r.job.Attempt)
	if err != nil {
		log.Error("failed to prepare working directory: ", err)
		r.fail("failed to prepare working directory: " + err.Error())
		return outcomeFailed
	}
	r.job.LocalSource = localSource
	defer func() {
		if err := CleanupJobDirForGeneration(r.workDir, r.job.GUID, r.job.Attempt); err != nil {
			log.Error("failed to clean up working directory: ", err)
		}
		forgetProgress(r.job.GUID, r.job.Attempt)
	}()

	r.progress = newProgressReporter(r.store, r.job.GUID, r.job.Attempt, r.job.EncodeID)

	// Resolve storage configuration.
	driverSetting, err := r.store.GetSetting(types.StorageDriver)
	if err != nil || driverSetting == nil {
		log.Error("storage driver setting unavailable: ", err)
		r.fail("storage driver not configured")
		return outcomeFailed
	}
	streaming := false
	if s, err := r.store.GetSetting(types.S3Streaming); err == nil && s != nil {
		streaming = s.Value == "enabled" && driverSetting.Value == "s3"
	}

	// 1a. Streaming presigned URL (no local download), or 1b. download.
	if streaming {
		presign := r.presignFn
		if presign == nil {
			presign = defaultPresignURL
		}
		presigned, err := presign(r.job)
		if err != nil {
			if r.observeCancellation(err) {
				return outcomeCancelled
			}
			r.fail("failed to generate presigned URL: " + err.Error())
			return outcomeFailed
		}
		r.job.Source = presigned
		r.progress.pin(rangeDownloadHi)
	} else {
		if err := r.checkCancelled(); err != nil {
			return outcomeCancelled
		}
		download := r.downloadFn
		if download == nil {
			download = net.Download
		}
		err := download(r.cancelCtx, r.job, func(pct float64) {
			r.progress.reportStage(rangeDownloadLo, rangeDownloadHi, pct, "", 0)
		})
		if err != nil {
			if r.observeCancellation(err) {
				return outcomeCancelled
			}
			r.fail("download failed: " + err.Error())
			return outcomeFailed
		}
		if err := r.checkCancelled(); err != nil {
			return outcomeCancelled
		}
		r.progress.pin(rangeDownloadHi) // 15%
		r.job.Source = r.job.LocalSource
	}

	// 2. Probe.
	if err := r.advance(types.JobProbing, types.JobDownloading); err != nil {
		return r.guardOutcome(err)
	}
	probe := r.probeFn
	if probe == nil {
		probe = r.defaultProbe
	}
	probeData := probe(r.job)
	if probeData == nil {
		if r.isCancelled() {
			return outcomeCancelled
		}
		r.fail("ffprobe failed")
		return outcomeFailed
	}
	if err := r.checkCancelled(); err != nil {
		return outcomeCancelled
	}
	r.progress.pin(rangeProbeHi) // 20%

	// 3. Encode.
	if err := r.advance(types.JobEncoding, types.JobProbing); err != nil {
		return r.guardOutcome(err)
	}
	encode := r.encodeFn
	if encode == nil {
		encode = (*Runner).defaultEncode
	}
	if err := encode(r, probeData); err != nil {
		if r.observeCancellation(err) {
			return outcomeCancelled
		}
		r.fail("encode failed: " + err.Error())
		return outcomeFailed
	}
	if err := r.checkCancelled(); err != nil {
		return outcomeCancelled
	}
	r.progress.pin(rangeEncodeHi) // 90%

	// 4. Upload. This guarded transition is the hard boundary that prevents a
	// cancelled encoding job from ever entering the upload stage.
	if err := r.advance(types.JobUploading, types.JobEncoding); err != nil {
		return r.guardOutcome(err)
	}
	upload := r.uploadFn
	if upload == nil {
		upload = net.Upload
	}
	if err := upload(r.cancelCtx, r.job, func(pct float64) {
		r.progress.reportStage(rangeUploadLo, rangeUploadHi, pct, "", 0)
	}); err != nil {
		if r.observeCancellation(err) {
			return outcomeCancelled
		}
		r.fail("upload failed: " + err.Error())
		return outcomeFailed
	}

	// Reach 100 while still in the active uploading status so the fenced
	// progress write is accepted, then move to the terminal completed state.
	r.progress.pin(100)

	ok, err := r.store.TransitionJob(r.job.GUID, r.job.Attempt,
		[]string{types.JobUploading}, types.JobCompleted, "encode pipeline completed")
	if err != nil {
		log.Error("failed to mark job completed: ", err)
		r.fail("failed to mark completed: " + err.Error())
		return outcomeFailed
	}
	if !ok {
		log.Infof("job guid=%s attempt=%d was not completed (cancelled or superseded)",
			r.job.GUID, r.job.Attempt)
		return outcomeCancelled
	}

	if r.alertFn != nil {
		r.alertFn(r.job)
	} else {
		r.sendAlert()
	}
	log.Infof("job completed guid=%s attempt=%d preset=%s", r.job.GUID, r.job.Attempt, r.job.Preset)
	return outcomeCompleted
}

// guardOutcome maps a rejected stage transition to the right run outcome.
func (r *Runner) guardOutcome(err error) runOutcome {
	if errors.Is(err, types.ErrJobCancelled) {
		return outcomeCancelled
	}
	log.Error("stage transition error: ", err)
	return outcomeFailed
}

// defaultPresignURL obtains a presigned S3 URL for streaming input.
func defaultPresignURL(job types.Job) (string, error) {
	log.Info("generating a presigned URL")
	return net.GetPresignedURL(job)
}

// defaultProbe runs ffprobe and persists the JSON result.
func (r *Runner) defaultProbe(job types.Job) *encoder.FFProbeResponse {
	log.Info("running probe task")
	f := encoder.FFProbe{}
	probeData := f.Run(job.Source)
	if probeData == nil {
		return nil
	}
	b, err := json.Marshal(probeData)
	if err != nil {
		log.Error("marshal probe data: ", err)
		return probeData
	}
	if err := r.store.UpdateEncodeProbeByID(r.job.EncodeID, string(b)); err != nil {
		log.Error("store probe data: ", err)
	}
	return probeData
}

// defaultEncode resolves the preset, runs ffmpeg and reports sampled progress.
func (r *Runner) defaultEncode(probeData *encoder.FFProbeResponse) error {
	log.Info("running encode task")

	p, err := r.store.GetPresetByName(r.job.Preset)
	if err != nil {
		return err
	}
	dest := path.Dir(r.job.LocalSource) + "/dst/" + p.Output

	if err := r.store.UpdateEncodeOptionsByID(r.job.EncodeID, p.Data); err != nil {
		log.Error("store encode options: ", err)
	}

	f := &encoder.FFmpeg{}
	r.setEncoder(f)

	stopProgress := r.trackEncodeProgress(probeData, f)
	err = f.Run(r.job.Source, dest, p.Data)
	stopProgress()

	if err != nil {
		if r.isCancelled() || errors.Is(err, encoder.ErrCancelled) {
			return types.ErrJobCancelled
		}
		return err
	}
	return nil
}

// trackEncodeProgress samples ffmpeg frame progress on a ticker and maps it
// into the encode band [20,90] of the job-wide monotonic scale. It returns a
// stop function that blocks until the sampler goroutine has exited.
func (r *Runner) trackEncodeProgress(probeData *encoder.FFProbeResponse, f *encoder.FFmpeg) func() {
	done := make(chan struct{})
	stopped := make(chan struct{})

	totalFrames := 0
	if probeData != nil && len(probeData.Streams) > 0 {
		totalFrames, _ = strconv.Atoi(probeData.Streams[0].NbFrames)
	}

	go func() {
		defer close(stopped)
		ticker := time.NewTicker(r.progressInterval)
		defer ticker.Stop()

		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if r.isCancelled() {
					return
				}
				if totalFrames == 0 {
					continue
				}
				snap := f.Snapshot()
				if snap.Frame <= 0 {
					continue
				}
				stagePct := (float64(snap.Frame) / float64(totalFrames)) * 100
				r.progress.reportStage(rangeEncodeLo, rangeEncodeHi, stagePct, snap.Speed, snap.FPS)
			}
		}
	}()

	return func() {
		close(done)
		<-stopped
	}
}

// sendAlert sends the Slack completion alert when a webhook is configured.
func (r *Runner) sendAlert() {
	webhook, err := r.store.GetSetting(types.SlackWebhook)
	if err != nil || webhook == nil || webhook.Value == "" {
		return
	}
	message := fmt.Sprintf(AlertMessageFormat,
		r.job.GUID, r.job.Preset, r.job.Source, r.job.Destination)
	if err := notify.SendSlackMessage(webhook.Value, message); err != nil {
		log.Error("failed to send alert: ", err)
	}
}

// runEncodeJob is the worker entry point for one queue message.
//
// It atomically claims the message's generation; losing the claim means a
// duplicate or stale message and the call returns without any side effect.
func runEncodeJob(job types.Job) {
	store := dataPipelineStore{d: data.New()}

	claimed, err := store.ClaimJob(job.GUID, job.Attempt, types.JobDownloading)
	if err != nil {
		log.Error("failed to claim job: ", err)
		return
	}
	if !claimed {
		log.Infof("worker: ignoring message guid=%s attempt=%d (not queued, claimed, or superseded)",
			job.GUID, job.Attempt)
		return
	}

	// Load the authoritative row for this generation (encode id, identity,
	// current attempt).
	stored, err := store.GetJobByGUID(job.GUID)
	if err != nil {
		log.Error("failed to load claimed job: ", err)
		_, _ = store.TransitionJob(job.GUID, job.Attempt,
			[]string{types.JobDownloading}, types.JobError, "failed to load job record")
		return
	}
	if stored.Attempt != job.Attempt {
		log.Infof("worker: job guid=%s superseded before execution (message attempt=%d row attempt=%d)",
			job.GUID, job.Attempt, stored.Attempt)
		return
	}

	job.ID = stored.ID
	job.Preset = stored.Preset
	job.Source = stored.Source
	job.Destination = stored.Destination
	job.Encode = stored.Encode

	runner := NewRunner(store, job, config.Get().WorkDirectory)
	outcome := runner.Run(context.Background())
	log.Infof("worker: execution finished guid=%s attempt=%d outcome=%s",
		job.GUID, job.Attempt, outcome)
}
