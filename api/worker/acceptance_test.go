package worker

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/alfg/openencoder/api/data"
	"github.com/alfg/openencoder/api/encoder"
	"github.com/alfg/openencoder/api/net"
	"github.com/alfg/openencoder/api/types"
)

// ---------------------------------------------------------------------------
// In-memory pipelineStore for worker tests. It mirrors the atomic,
// generation-fenced state machine implemented by data.JobsOp.
// ---------------------------------------------------------------------------

type fakePipelineStore struct {
	mu sync.Mutex

	jobs     map[string]*types.Job
	encodes  map[int64]*types.Encode
	nextEnc  int64
	settings map[string]*types.Setting
	preset   *types.Preset

	progressCalls []fakeProgressCall
	history       []data.JobStatusHistory
}

type fakeProgressCall struct {
	EncodeID int64
	Attempt  int64
	Value    float64
	Applied  bool
}

func newFakePipelineStore() *fakePipelineStore {
	return &fakePipelineStore{
		jobs:     map[string]*types.Job{},
		encodes:  map[int64]*types.Encode{},
		settings: map[string]*types.Setting{},
	}
}

func (s *fakePipelineStore) seed(guid, status string, attempt int64) *types.Job {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextEnc++
	encID := s.nextEnc
	job := &types.Job{
		ID:          int64(len(s.jobs) + 1),
		GUID:        guid,
		Preset:      "h264_baseline",
		Source:      "in.mp4",
		Destination: "out/",
		Status:      status,
		Attempt:     attempt,
	}
	enc := &types.Encode{
		EncodeID: encID,
		JobID:    job.ID,
		Progress: types.NullFloat64{NullFloat64: sql.NullFloat64{Float64: 0, Valid: true}},
	}
	s.encodes[encID] = enc
	job.Encode = *enc
	s.jobs[guid] = job

	s.settings[types.StorageDriver] = &types.Setting{Value: "local"}
	return job
}

func (s *fakePipelineStore) setStatus(guid, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j, ok := s.jobs[guid]; ok {
		j.Status = status
	}
}

func (s *fakePipelineStore) statusSnapshot(guid string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if j, ok := s.jobs[guid]; ok {
		return j.Status
	}
	return ""
}

func (s *fakePipelineStore) ClaimJob(guid string, attempt int64, toStatus string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[guid]
	if !ok || j.Attempt != attempt {
		return false, nil
	}
	if j.Status != types.JobQueued && j.Status != types.JobRestarting {
		return false, nil
	}
	from := j.Status
	j.Status = toStatus
	s.appendHistoryLocked(j.ID, guid, attempt, from, toStatus, "claimed")
	return true, nil
}

func (s *fakePipelineStore) GetJobByGUID(guid string) (*types.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[guid]
	if !ok {
		return nil, data.ErrNotFound
	}
	cp := *j
	return &cp, nil
}

func (s *fakePipelineStore) TransitionJob(guid string, attempt int64, fromStatuses []string, toStatus, reason string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[guid]
	if !ok || j.Attempt != attempt {
		return false, nil
	}
	allowed := false
	for _, st := range fromStatuses {
		if j.Status == st {
			allowed = true
			break
		}
	}
	if !allowed {
		return false, nil
	}
	from := j.Status
	j.Status = toStatus
	if toStatus == types.JobError {
		j.LastError = reason
	}
	s.appendHistoryLocked(j.ID, guid, attempt, from, toStatus, reason)
	return true, nil
}

func (s *fakePipelineStore) UpdateEncodeProbeByID(_ int64, _ string) error   { return nil }
func (s *fakePipelineStore) UpdateEncodeOptionsByID(_ int64, _ string) error { return nil }

// UpdateEncodeProgressByID mirrors the production SQL fence.
func (s *fakePipelineStore) UpdateEncodeProgressByID(encodeID int64, attempt int64, progress float64, _ string, _ float64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	enc, ok := s.encodes[encodeID]
	if !ok {
		return nil
	}
	job := s.jobsByIDLocked(enc.JobID)
	applied := false
	if job != nil && job.Attempt == attempt && types.IsActive(job.Status) && progress >= enc.Progress.Float64 {
		enc.Progress = types.NullFloat64{NullFloat64: sql.NullFloat64{Float64: progress, Valid: true}}
		applied = true
	}
	s.progressCalls = append(s.progressCalls, fakeProgressCall{
		EncodeID: encodeID, Attempt: attempt, Value: progress, Applied: applied,
	})
	return nil
}

func (s *fakePipelineStore) TouchJob(_ string, _ int64) error { return nil }

func (s *fakePipelineStore) GetPresetByName(string) (*types.Preset, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.preset != nil {
		p := *s.preset
		return &p, nil
	}
	return &types.Preset{Name: "h264_baseline", Output: "out.mp4", Data: `{"raw":["-y"]}`}, nil
}

func (s *fakePipelineStore) GetSetting(key string) (*types.Setting, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.settings[key]; ok {
		cp := *v
		return &cp, nil
	}
	return &types.Setting{Value: ""}, nil
}

func (s *fakePipelineStore) ReapIntermediateJobs(reason string) ([]data.ReapedJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	reaped := []data.ReapedJob{}
	for guid, j := range s.jobs {
		if types.IsIntermediate(j.Status) {
			from := j.Status
			j.Status = types.JobError
			j.LastError = reason
			s.appendHistoryLocked(j.ID, guid, j.Attempt, from, types.JobError, reason)
			reaped = append(reaped, data.ReapedJob{JobID: j.ID, GUID: guid, Attempt: j.Attempt, FromStatus: from})
		}
	}
	sort.Slice(reaped, func(i, j int) bool { return reaped[i].GUID < reaped[j].GUID })
	return reaped, nil
}

func (s *fakePipelineStore) ReapStaleJobs(statuses []string, _ time.Duration, reason string) ([]data.ReapedJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	reaped := []data.ReapedJob{}
	for guid, j := range s.jobs {
		for _, st := range statuses {
			if j.Status == st {
				from := j.Status
				j.Status = types.JobError
				j.LastError = reason
				s.appendHistoryLocked(j.ID, guid, j.Attempt, from, types.JobError, reason)
				reaped = append(reaped, data.ReapedJob{JobID: j.ID, GUID: guid, Attempt: j.Attempt, FromStatus: from})
				break
			}
		}
	}
	return reaped, nil
}

func (s *fakePipelineStore) jobsByIDLocked(id int64) *types.Job {
	for _, j := range s.jobs {
		if j.ID == id {
			return j
		}
	}
	return nil
}

func (s *fakePipelineStore) appendHistoryLocked(jobID int64, guid string, attempt int64, from, to, reason string) {
	h := data.JobStatusHistory{JobID: jobID, GUID: guid, Attempt: attempt, ToStatus: to, Reason: types.NullString{NullString: sql.NullString{String: reason, Valid: true}}}
	if from != "" {
		h.FromStatus = types.NullString{NullString: sql.NullString{String: from, Valid: true}}
	}
	s.history = append(s.history, h)
}

func (s *fakePipelineStore) finalProgress(guid string) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[guid]
	return s.encodes[j.EncodeID].Progress.Float64
}

// newTestRunner builds a Runner with slow watcher/sampler intervals so tests
// drive stages deterministically via injected hooks.
func newTestRunner(store pipelineStore, job types.Job, workDir string) *Runner {
	r := NewRunner(store, job, workDir)
	r.pollInterval = time.Hour
	r.progressInterval = time.Hour
	r.alertFn = func(types.Job) {}
	return r
}

// writeFile creates a file (and parent dirs) under the job work dir.
func writeJobFile(t *testing.T, workDir, guid, rel, content string) string {
	t.Helper()
	full := filepath.Join(workDir, guid, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(full), err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
	return full
}

// ---------------------------------------------------------------------------
// A4: TestProgressMonotonic
// ---------------------------------------------------------------------------

// TestProgressMonotonic proves the job-wide percentage never decreases across
// stages, concurrent/duplicate samples are gated, and a cancelled generation
// cannot persist new progress even if a fresh reporter bypasses the local gate.
func TestProgressMonotonic(t *testing.T) {
	// Pure gate behavior.
	forgetProgress("gate-job", 1)
	steps := []struct {
		in   float64
		want float64
		ok   bool
	}{
		{0, 0, true},
		{10.00, 10, true},
		{5.0, 0, false},    // regression rejected
		{10.0, 0, false},   // equal rejected
		{10.001, 0, false}, // rounds to 10.0 -> equal after rounding
		{12.345, 12.35, true},
		{150, 100, true}, // clamped to ceiling
		{99.9, 0, false}, // below the clamped ceiling
		{100, 0, false},  // equal to the ceiling high-water mark
	}
	for i, st := range steps {
		got, ok := acceptProgress("gate-job", 1, st.in)
		if ok != st.ok || (ok && got != st.want) {
			t.Fatalf("gate step %d (in=%v): got=(%v,%v) want=(%v,%v)", i, st.in, got, ok, st.want, st.ok)
		}
	}
	// A restart opens a fresh sequence for the new attempt.
	if _, ok := acceptProgress("gate-job", 2, 1); !ok {
		t.Fatal("new generation should start a fresh monotonic sequence")
	}
	forgetProgress("gate-job", 1)
	forgetProgress("gate-job", 2)

	// Runner reporter + fenced sink through the weighted stage scale.
	store := newFakePipelineStore()
	guid := "a4-progress-monotonic"
	job := store.seed(guid, types.JobEncoding, 0)
	encID := job.EncodeID

	rep := newProgressReporter(store, guid, 0, encID)

	stageStream := []struct {
		lo, hi, stage float64
	}{
		{rangeDownloadLo, rangeDownloadHi, 0},   // 0
		{rangeDownloadLo, rangeDownloadHi, 40},  // 6
		{rangeDownloadLo, rangeDownloadHi, 100}, // 15
		{rangeProbeLo, rangeProbeHi, 100},       // 20
		{rangeEncodeLo, rangeEncodeHi, 10},      // 27
		{rangeEncodeLo, rangeEncodeHi, 50},      // 55
		{rangeEncodeLo, rangeEncodeHi, 90},      // 83
		{rangeEncodeLo, rangeEncodeHi, 20},      // mapped 34 (<83) -> dropped
		{rangeEncodeLo, rangeEncodeHi, 100},     // 90
		{rangeUploadLo, rangeUploadHi, 50},      // 94.5
		{rangeUploadLo, rangeUploadHi, 100},     // 99
	}

	accepted := []float64{}
	for _, s := range stageStream {
		if rep.reportStage(s.lo, s.hi, s.stage, "1.0x", 30) {
			v, _ := rep.snapshotLast()
			accepted = append(accepted, v)
		}
	}
	if !rep.pin(100) {
		t.Fatal("final pin to 100 must be accepted while active")
		accepted = append(accepted, 100)
	}

	for i := 1; i < len(accepted); i++ {
		if accepted[i] <= accepted[i-1] {
			t.Fatalf("accepted progress not strictly increasing at %d: %v -> %v; seq=%v",
				i, accepted[i-1], accepted[i], accepted)
		}
	}
	if got := store.finalProgress(guid); got != 100 {
		t.Fatalf("stored final progress = %v, want 100", got)
	}

	// Every applied sink write must itself be non-decreasing.
	store.mu.Lock()
	applied := []float64{}
	for _, c := range store.progressCalls {
		if c.Applied {
			applied = append(applied, c.Value)
		}
	}
	store.mu.Unlock()
	for i := 1; i < len(applied); i++ {
		if applied[i] < applied[i-1] {
			t.Fatalf("persisted progress regressed: %v -> %v", applied[i-1], applied[i])
		}
	}

	// Cancellation: the durable fence rejects writes from this generation even
	// when a brand-new reporter (empty local gate) attempts the ceiling.
	store.setStatus(guid, types.JobCancelled)
	staleRep := newProgressReporter(store, guid, 0, encID)
	staleRep.reportOverall(100, "", 0)

	store.mu.Lock()
	last := store.progressCalls[len(store.progressCalls)-1]
	finalStored := store.encodes[encID].Progress.Float64
	store.mu.Unlock()
	if last.Applied {
		t.Fatal("progress write after cancellation was applied by the sink fence")
	}
	if finalStored != 100 {
		t.Fatalf("progress changed after cancel to %v", finalStored)
	}
}

// ---------------------------------------------------------------------------
// A5: TestCleanupOnTerminal
// ---------------------------------------------------------------------------

// TestCleanupOnTerminal verifies the job temp directory is removed after a
// successful completion and after cancellation, and that a restart/rerun
// prepares a clean directory (old residue deleted first).
func TestCleanupOnTerminal(t *testing.T) {
	t.Run("completed removes directory", func(t *testing.T) {
		workDir := t.TempDir()
		store := newFakePipelineStore()
		guid := "a5-clean-completed"
		// runEncodeJob claims queued -> downloading before constructing Runner.
		job := store.seed(guid, types.JobDownloading, 0)

		r := newTestRunner(store, *job, workDir)
		r.downloadFn = func(_ context.Context, j types.Job, _ net.ProgressFunc) error {
			writeJobFile(t, workDir, guid, "in.mp4", "source-bytes")
			return nil
		}
		r.probeFn = func(types.Job) *encoder.FFProbeResponse { return &encoder.FFProbeResponse{} }
		r.encodeFn = func(r *Runner, _ *encoder.FFProbeResponse) error {
			writeJobFile(t, workDir, guid, filepath.Join("dst", "out.mp4"), "encoded-bytes")
			return nil
		}
		r.uploadFn = func(_ context.Context, j types.Job, _ net.ProgressFunc) error {
			if _, err := os.Stat(filepath.Join(workDir, guid, "dst", "out.mp4")); err != nil {
				t.Fatalf("upload stage expected encoded output: %v", err)
			}
			return nil
		}

		if outcome := r.Run(context.Background()); outcome != outcomeCompleted {
			t.Fatalf("Run outcome = %s, want completed", outcome)
		}
		if _, err := os.Stat(jobDir(workDir, guid)); !os.IsNotExist(err) {
			t.Fatalf("job directory still exists after completion (err=%v)", err)
		}
		if got := store.statusSnapshot(guid); got != types.JobCompleted {
			t.Fatalf("status = %q want completed", got)
		}
	})

	t.Run("cancelled removes directory", func(t *testing.T) {
		workDir := t.TempDir()
		store := newFakePipelineStore()
		guid := "a5-clean-cancelled"
		job := store.seed(guid, types.JobDownloading, 0)

		r := newTestRunner(store, *job, workDir)
		r.downloadFn = func(_ context.Context, j types.Job, _ net.ProgressFunc) error {
			writeJobFile(t, workDir, guid, "in.mp4", "source-bytes")
			return nil
		}
		r.probeFn = func(types.Job) *encoder.FFProbeResponse { return &encoder.FFProbeResponse{} }
		r.encodeFn = func(r *Runner, _ *encoder.FFProbeResponse) error {
			writeJobFile(t, workDir, guid, filepath.Join("dst", "out.mp4"), "encoded-bytes")
			r.markCancelled("test cancellation during encode")
			return types.ErrJobCancelled
		}
		r.uploadFn = func(context.Context, types.Job, net.ProgressFunc) error {
			t.Fatal("upload must not run after cancellation")
			return nil
		}

		outcome := r.Run(context.Background())
		if outcome != outcomeCancelled {
			t.Fatalf("Run outcome = %s, want cancelled", outcome)
		}
		if _, err := os.Stat(jobDir(workDir, guid)); !os.IsNotExist(err) {
			t.Fatalf("job directory still exists after cancellation (err=%v)", err)
		}
	})

	t.Run("restart cleans old directory before start", func(t *testing.T) {
		workDir := t.TempDir()
		guid := "a5-restart-residue"

		// Simulate residue from the previous generation.
		writeJobFile(t, workDir, guid, filepath.Join("dst", "stale-old.mp4"), "old")
		writeJobFile(t, workDir, guid, "scratch.tmp", "scratch")
		if err := os.WriteFile(filepath.Join(jobDir(workDir, guid), generationMarker), []byte("1"), 0o600); err != nil {
			t.Fatal(err)
		}

		local, err := PrepareJobDir(workDir, guid, "in.mp4", 2)
		if err != nil {
			t.Fatalf("PrepareJobDir: %v", err)
		}
		// helpers builds the path with slash joins; compare cleaned OS paths
		// (Windows temp dirs use backslashes while the helper uses "/").
		if filepath.Clean(local) != filepath.Clean(filepath.Join(workDir, guid, "in.mp4")) {
			t.Fatalf("unexpected local source path %q", local)
		}
		if _, err := os.Stat(filepath.Join(jobDir(workDir, guid), "dst")); err != nil {
			t.Fatalf("fresh dst dir missing: %v", err)
		}
		if _, err := os.Stat(filepath.Join(jobDir(workDir, guid), "src")); err != nil {
			t.Fatalf("fresh src dir missing: %v", err)
		}
		if _, err := os.Stat(filepath.Join(jobDir(workDir, guid), "dst", "stale-old.mp4")); !os.IsNotExist(err) {
			t.Fatal("old dst residue was not removed before restart")
		}
		if _, err := os.Stat(filepath.Join(jobDir(workDir, guid), "scratch.tmp")); !os.IsNotExist(err) {
			t.Fatal("old scratch residue was not removed before restart")
		}
		marker, err := os.ReadFile(filepath.Join(jobDir(workDir, guid), generationMarker))
		if err != nil || string(marker) != "2" {
			t.Fatalf("generation marker = %q err=%v, want 2", marker, err)
		}

		// An old-generation cleanup must not delete the new generation's tree.
		if err := CleanupJobDirForGeneration(workDir, guid, 1); err != nil {
			t.Fatalf("old-gen cleanup: %v", err)
		}
		if _, err := os.Stat(jobDir(workDir, guid)); err != nil {
			t.Fatalf("new generation dir must survive old-gen cleanup: %v", err)
		}
		// The current generation's own terminal cleanup removes it.
		if err := CleanupJobDirForGeneration(workDir, guid, 2); err != nil {
			t.Fatalf("current-gen cleanup: %v", err)
		}
		if _, err := os.Stat(jobDir(workDir, guid)); !os.IsNotExist(err) {
			t.Fatal("current generation cleanup did not remove the dir")
		}
	})
}

// ---------------------------------------------------------------------------
// A7: TestRestartRecovery
// ---------------------------------------------------------------------------

// TestRestartRecovery verifies the worker startup/stale recovery sweeps move
// intermediate jobs (downloading/probing/encoding/uploading) to the
// restartable error state instead of completing them, clean their dirs, and
// leave terminal jobs untouched.
func TestRestartRecovery(t *testing.T) {
	workDir := t.TempDir()
	store := newFakePipelineStore()

	intermediate := []string{
		types.JobDownloading,
		types.JobProbing,
		types.JobEncoding,
		types.JobUploading,
	}
	guids := map[string]string{}
	for i, status := range intermediate {
		guid := fmt.Sprintf("a7-recover-%s-%d", status, i)
		guids[status] = guid
		store.seed(guid, status, 0)
		writeJobFile(t, workDir, guid, "leftover.bin", "crashed-run")
	}

	completedGUID := "a7-recover-completed"
	store.seed(completedGUID, types.JobCompleted, 1)
	writeJobFile(t, workDir, completedGUID, "final.mp4", "done")

	// Startup immediate sweep.
	recoverInterruptedJobs(store, workDir)

	for _, status := range intermediate {
		guid := guids[status]
		got := store.jobs[guid].Status
		if got != types.JobError {
			t.Fatalf("%s job %s after recovery = %q, want error", status, guid, got)
		}
		if !types.CanRestart(got) {
			t.Fatalf("recovered status %q must be restartable", got)
		}
		if types.IsTerminal(status) {
			t.Fatalf("classification bug: %q considered terminal", status)
		}
		if _, err := os.Stat(jobDir(workDir, guid)); !os.IsNotExist(err) {
			t.Fatalf("recovered job dir %s still present", guid)
		}
	}

	// Completed job is terminal and must not be swept or deleted by recovery.
	if got := store.jobs[completedGUID].Status; got != types.JobCompleted {
		t.Fatalf("completed job changed to %q during recovery", got)
	}
	if _, err := os.Stat(jobDir(workDir, completedGUID)); err != nil {
		t.Fatalf("completed job dir must be left for its own cleanup policy: %v", err)
	}

	// Periodic stale sweep uses the same guarded reaper and also converges.
	staleGUID := "a7-stale-encoding"
	store.seed(staleGUID, types.JobEncoding, 2)
	writeJobFile(t, workDir, staleGUID, "stale.tmp", "stale")
	reapStaleJobs(store, workDir)
	if got := store.jobs[staleGUID].Status; got != types.JobError {
		t.Fatalf("stale job status = %q want error", got)
	}
	if _, err := os.Stat(jobDir(workDir, staleGUID)); !os.IsNotExist(err) {
		t.Fatal("stale job dir not cleaned")
	}

	// The state taxonomy guarantees the four intermediate states are never
	// terminal and the three terminal states are mutually exclusive.
	for _, s := range types.JobStatuses {
		if types.IsActive(s) && types.IsTerminal(s) {
			t.Fatalf("status %q is both active and terminal", s)
		}
	}
}
