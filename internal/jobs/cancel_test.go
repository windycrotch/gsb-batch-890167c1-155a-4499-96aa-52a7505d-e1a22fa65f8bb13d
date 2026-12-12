package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/gogrlx/grlx/v2/internal/config"
	"github.com/gogrlx/grlx/v2/internal/cook"
)

// natsMsg builds a synthetic NATS message for exercising listener callbacks
// directly, without a broker.
func natsMsg(subject string, data []byte) *nats.Msg {
	return &nats.Msg{Subject: subject, Data: data}
}

// configJobLogDir points config.JobLogDir at dir for the duration of a test
// and returns a restore function.
func configJobLogDir(t *testing.T, dir string) func() {
	t.Helper()
	orig := config.JobLogDir
	config.JobLogDir = dir
	return func() { config.JobLogDir = orig }
}

// setCancelDispatcher installs a test dispatcher and restores the previous one
// on cleanup. It returns a pointer to a counter of dispatched cancels.
func setCancelDispatcher(t *testing.T, fn func(sproutID, jid string) error) *int {
	t.Helper()
	var mu sync.Mutex
	count := 0
	prev := currentDispatcher()
	RegisterCancelDispatcher(func(sproutID, jid string) error {
		mu.Lock()
		count++
		mu.Unlock()
		if fn == nil {
			return nil
		}
		return fn(sproutID, jid)
	})
	t.Cleanup(func() { RegisterCancelDispatcher(prev) })
	return &count
}

func runningSteps(n int) []cook.StepCompletion {
	steps := make([]cook.StepCompletion, n)
	now := time.Now()
	for i := range steps {
		steps[i] = cook.StepCompletion{
			ID:               cook.StepID(fmt.Sprintf("step-%d", i)),
			CompletionStatus: cook.StepNotStarted,
			Started:          now,
		}
	}
	return steps
}

func TestCancelJob_FirstRequestConvergesAndIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-cancel", runningSteps(3))
	count := setCancelDispatcher(t, nil)

	first, err := store.CancelJob("job-cancel")
	if err != nil {
		t.Fatalf("first cancel: %v", err)
	}
	if first.Status != JobCancelled {
		t.Fatalf("status after cancel = %s, want cancelled", first.Status)
	}
	if first.CanCancel {
		t.Error("a cancelled job must report can_cancel=false")
	}

	for i := 0; i < 4; i++ {
		got, err := store.CancelJob("job-cancel")
		if err != nil {
			t.Fatalf("repeat cancel %d: %v", i, err)
		}
		if got.Status != JobCancelled {
			t.Errorf("repeat cancel %d status = %s, want cancelled", i, got.Status)
		}
		if got.Total != first.Total || got.Succeeded != first.Succeeded {
			t.Errorf("repeat cancel %d changed counters: %+v vs %+v", i, got, first)
		}
	}
	if *count != 1 {
		t.Errorf("dispatched cancels = %d, want exactly 1", *count)
	}
}

func TestCancelJob_CompletedJobRejected(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	now := time.Now()
	steps := []cook.StepCompletion{
		makeStep("s1", cook.StepCompleted, now, time.Second),
		makeStep("s2", cook.StepCompleted, now, time.Second),
	}
	writeJobFile(t, dir, "sprout-a", "job-done", steps)
	setCancelDispatcher(t, nil)

	_, err := store.CancelJob("job-done")
	if !errors.Is(err, ErrJobNotCancellable) {
		t.Fatalf("error = %v, want ErrJobNotCancellable", err)
	}
	// State must be untouched.
	summary, getErr := store.GetJob("sprout-a", "job-done")
	if getErr != nil {
		t.Fatal(getErr)
	}
	if summary.Status != JobSucceeded {
		t.Errorf("status after rejected cancel = %s, want succeeded", summary.Status)
	}
	if _, statErr := os.Stat(stateFilePath(filepath.Join(dir, "sprout-a"), "job-done")); !os.IsNotExist(statErr) {
		t.Error("rejected cancel must not write a state file")
	}
}

func TestCancelJob_DispatchFailureIsRetryable(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-flaky", runningSteps(2))

	count := 0
	prev := currentDispatcher()
	RegisterCancelDispatcher(func(sproutID, jid string) error {
		count++
		if count == 1 {
			return errors.New("bus down")
		}
		return nil
	})
	t.Cleanup(func() { RegisterCancelDispatcher(prev) })

	if _, err := store.CancelJob("job-flaky"); !errors.Is(err, ErrCancelDispatch) {
		t.Fatalf("first cancel error = %v, want ErrCancelDispatch", err)
	}
	summary, err := store.GetJob("sprout-a", "job-flaky")
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != JobCancelFailed {
		t.Fatalf("status = %s, want cancel_failed", summary.Status)
	}
	if !summary.CanCancel {
		t.Error("cancel_failed job must remain cancellable (retryable)")
	}
	if summary.CancelError == "" {
		t.Error("cancel_failed job should expose the failure reason")
	}

	// A retry must be accepted and converge to cancelled.
	retried, err := store.CancelJob("job-flaky")
	if err != nil {
		t.Fatalf("retry cancel: %v", err)
	}
	if retried.Status != JobCancelled {
		t.Errorf("status after retry = %s, want cancelled", retried.Status)
	}
}

func TestLateStepRecordsDoNotChangeCancelledJob(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-late", runningSteps(5))
	setCancelDispatcher(t, nil)

	before, err := store.CancelJob("job-late")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate five late step records arriving after the cancel.
	jobFile := filepath.Join(dir, "sprout-a", "job-late.jsonl")
	f, err := os.OpenFile(jobFile, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		step := cook.StepCompletion{
			ID:               cook.StepID(fmt.Sprintf("step-%d", i)),
			CompletionStatus: cook.StepCompleted,
			Started:          time.Now(),
		}
		b, _ := json.Marshal(step)
		f.Write(append(b, '\n'))
	}
	f.Close()

	after, err := store.GetJob("sprout-a", "job-late")
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != JobCancelled {
		t.Errorf("status = %s, want cancelled (must not revert to running)", after.Status)
	}
	if after.Succeeded != before.Succeeded || after.Failed != before.Failed || after.Total != before.Total {
		t.Errorf("counters changed after late records: before=%+v after=%+v", before, after)
	}
}

func TestCancelJob_WritesTerminalStateAndSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-restart", runningSteps(4))
	setCancelDispatcher(t, nil)

	if _, err := store.CancelJob("job-restart"); err != nil {
		t.Fatal(err)
	}

	// A brand-new store instance simulates a process restart.
	restarted := NewStoreWithDir(dir)
	summary, err := restarted.GetJob("sprout-a", "job-restart")
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != JobCancelled {
		t.Errorf("status after restart = %s, want cancelled", summary.Status)
	}
}

func TestLateCreationDoesNotResurrectCancelledJob(t *testing.T) {
	dir := t.TempDir()
	origJobLogDir := configJobLogDir(t, dir)
	defer origJobLogDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-late-create", runningSteps(2))
	setCancelDispatcher(t, nil)

	before, err := store.CancelJob("job-late-create")
	if err != nil {
		t.Fatal(err)
	}

	// Simulate the (out-of-order) creation record arriving via the listener.
	env := cook.RecipeEnvelope{JobID: "job-late-create", Steps: []cook.Step{{ID: "step-0"}, {ID: "step-1"}}}
	data, _ := json.Marshal(env)
	msg := natsMsg("grlx.sprouts.sprout-a.cook", data)
	logJobCreation(msg)

	after, err := store.GetJob("sprout-a", "job-late-create")
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != JobCancelled {
		t.Errorf("status = %s, want cancelled after late creation", after.Status)
	}
	if after.Total != before.Total {
		t.Errorf("total = %d, want frozen at %d", after.Total, before.Total)
	}
}

func TestCreationBeforeAndAfterStepsAppearOnce(t *testing.T) {
	dir := t.TempDir()
	origJobLogDir := configJobLogDir(t, dir)
	defer origJobLogDir()

	// Step records arrive first (out-of-order), then creation.
	step := cook.StepCompletion{ID: "step-a", CompletionStatus: cook.StepCompleted, Started: time.Now()}
	b, _ := json.Marshal(step)
	logJobs(natsMsg("grlx.cook.sprout-order.job-order", b))

	env := cook.RecipeEnvelope{JobID: "job-order", Steps: []cook.Step{{ID: "step-a"}, {ID: "step-b"}}}
	envB, _ := json.Marshal(env)
	logJobCreation(natsMsg("grlx.sprouts.sprout-order.cook", envB))

	store := NewStoreWithDir(dir)
	summary, err := store.GetJob("sprout-order", "job-order")
	if err != nil {
		t.Fatal(err)
	}
	if summary.Total != 2 {
		t.Errorf("total = %d, want 2 (one record per step)", summary.Total)
	}
	if summary.Succeeded != 1 {
		t.Errorf("succeeded = %d, want 1", summary.Succeeded)
	}

	// The on-disk log should have exactly two lines (step-a + placeholder
	// step-b), not three.
	raw, err := readJobFile(filepath.Join(dir, "sprout-order", "job-order.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 2 {
		t.Errorf("raw step records = %d, want 2", len(raw))
	}
}

func TestCreationIsNoOpWhenStepsAlreadyCoverAllSteps(t *testing.T) {
	dir := t.TempDir()
	origJobLogDir := configJobLogDir(t, dir)
	defer origJobLogDir()
	step := cook.StepCompletion{ID: "step-a", CompletionStatus: cook.StepCompleted, Started: time.Now()}
	b, _ := json.Marshal(step)
	logJobs(natsMsg("grlx.cook.sprout-dup.job-dup", b))

	env := cook.RecipeEnvelope{JobID: "job-dup", Steps: []cook.Step{{ID: "step-a"}}}
	envB, _ := json.Marshal(env)
	logJobCreation(natsMsg("grlx.sprouts.sprout-dup.cook", envB))

	raw, err := readJobFile(filepath.Join(dir, "sprout-dup", "job-dup.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 1 {
		t.Errorf("raw step records = %d, want 1", len(raw))
	}
}

func TestSummarizeJob_DedupesDuplicateStepRecords(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	now := time.Now()
	steps := []cook.StepCompletion{
		makeStep("s1", cook.StepNotStarted, now, 0),
		makeStep("s1", cook.StepCompleted, now, time.Second),
		makeStep("s2", cook.StepInProgress, now, 0),
	}
	writeJobFile(t, dir, "sprout-a", "job-dedupe", steps)

	summary, err := store.GetJob("sprout-a", "job-dedupe")
	if err != nil {
		t.Fatal(err)
	}
	if summary.Total != 2 {
		t.Errorf("total = %d, want 2", summary.Total)
	}
	if summary.Succeeded != 1 {
		t.Errorf("succeeded = %d, want 1", summary.Succeeded)
	}
	if summary.Status != JobRunning {
		t.Errorf("status = %s, want running", summary.Status)
	}
}

func TestSummarizeJob_DropsSyntheticMarkersFromTotals(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	now := time.Now()
	steps := []cook.StepCompletion{
		{ID: "start-j", CompletionStatus: cook.StepCompleted, Started: now},
		makeStep("real-1", cook.StepCompleted, now, time.Second),
		{ID: "completed-j", CompletionStatus: cook.StepCompleted},
	}
	writeJobFile(t, dir, "sprout-a", "j", steps)

	summary, err := store.GetJob("sprout-a", "j")
	if err != nil {
		t.Fatal(err)
	}
	if summary.Total != 1 || summary.Succeeded != 1 {
		t.Errorf("total=%d succeeded=%d, want 1/1 (synthetic markers excluded)", summary.Total, summary.Succeeded)
	}
}

func TestCancelJob_NotFound(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	setCancelDispatcher(t, nil)
	if _, err := store.CancelJob("missing"); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("error = %v, want ErrJobNotFound", err)
	}
}

func TestCancelJob_InvalidID(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	setCancelDispatcher(t, nil)
	if _, err := store.CancelJob("../escape"); !errors.Is(err, ErrInvalidJobID) {
		t.Errorf("error = %v, want ErrInvalidJobID", err)
	}
}

func TestCancelJob_NoDispatcherInstalled(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-nodispatch", runningSteps(1))
	prev := currentDispatcher()
	RegisterCancelDispatcher(nil)
	t.Cleanup(func() { RegisterCancelDispatcher(prev) })

	summary, err := store.CancelJob("job-nodispatch")
	if !errors.Is(err, ErrCancelDispatch) {
		t.Fatalf("error = %v, want ErrCancelDispatch", err)
	}
	if summary == nil || summary.Status != JobCancelFailed {
		t.Errorf("summary = %+v, want cancel_failed", summary)
	}
}

func TestSproutCancelMarkerFreezesJob(t *testing.T) {
	dir := t.TempDir()
	origJobLogDir := configJobLogDir(t, dir)
	defer origJobLogDir()

	step := cook.StepCompletion{ID: "step-a", CompletionStatus: cook.StepCompleted, Started: time.Now()}
	b, _ := json.Marshal(step)
	logJobs(natsMsg("grlx.cook.sprout-marker.job-marker", b))

	marker := cook.StepCompletion{ID: "cancelled-job-marker", CompletionStatus: cook.StepCancelled}
	mb, _ := json.Marshal(marker)
	logJobs(natsMsg("grlx.cook.sprout-marker.job-marker", mb))

	store := NewStoreWithDir(dir)
	summary, err := store.GetJob("sprout-marker", "job-marker")
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != JobCancelled {
		t.Errorf("status = %s, want cancelled", summary.Status)
	}
	if summary.Total != 1 {
		t.Errorf("total = %d, want 1", summary.Total)
	}

	// Further step records are dropped entirely.
	late := cook.StepCompletion{ID: "step-b", CompletionStatus: cook.StepCompleted, Started: time.Now()}
	lb, _ := json.Marshal(late)
	logJobs(natsMsg("grlx.cook.sprout-marker.job-marker", lb))

	raw, err := readJobFile(filepath.Join(dir, "sprout-marker", "job-marker.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 1 {
		t.Errorf("raw records after cancel = %d, want 1 (late record dropped)", len(raw))
	}
}

func TestCancelJob_ConcurrentFiveDispatchesOnce(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-race", runningSteps(4))
	count := setCancelDispatcher(t, nil)

	const workers = 5
	var wg sync.WaitGroup
	wg.Add(workers)
	errs := make(chan error, workers)
	statuses := make(chan JobStatus, workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			summary, err := store.CancelJob("job-race")
			if err != nil {
				errs <- err
				return
			}
			statuses <- summary.Status
		}()
	}
	wg.Wait()
	close(errs)
	close(statuses)

	for err := range errs {
		t.Errorf("concurrent cancel returned error: %v", err)
	}
	for st := range statuses {
		if st != JobCancelled {
			t.Errorf("status = %s, want cancelled", st)
		}
	}
	if *count != 1 {
		t.Errorf("dispatched %d cancel commands, want exactly 1", *count)
	}
}

func TestCancelDoesNotLeaveTempFiles(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-tmp", runningSteps(3))
	setCancelDispatcher(t, nil)

	for i := 0; i < 20; i++ {
		if _, err := store.CancelJob("job-tmp"); err != nil {
			t.Fatalf("cancel %d: %v", i, err)
		}
	}

	entries, err := os.ReadDir(filepath.Join(dir, "sprout-a"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "job-tmp.jsonl" && e.Name() != "job-tmp.state.json" {
			t.Errorf("unexpected leftover file: %s", e.Name())
		}
	}
}

func TestListAllJobs_ReflectsCancelledStatus(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-list", runningSteps(2))
	setCancelDispatcher(t, nil)

	if _, err := store.CancelJob("job-list"); err != nil {
		t.Fatal(err)
	}
	all, err := store.ListAllJobs(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].Status != JobCancelled {
		t.Fatalf("list = %+v, want one cancelled job", all)
	}
}

func TestDeleteJob_RemovesStateFile(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-a", "job-del", runningSteps(1))
	setCancelDispatcher(t, nil)
	if _, err := store.CancelJob("job-del"); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteJob("job-del"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stateFilePath(filepath.Join(dir, "sprout-a"), "job-del")); !os.IsNotExist(err) {
		t.Error("state file should be removed with the job")
	}
}
