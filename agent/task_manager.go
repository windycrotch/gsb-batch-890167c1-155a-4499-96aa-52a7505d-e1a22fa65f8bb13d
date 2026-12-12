package agent

import (
	"context"
	"fmt"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/joakimcarlsson/ai/types"
)

// TaskStatus represents the lifecycle state of a background task.
type TaskStatus string

// Task status values. A task observably starts in TaskRunning and reaches
// exactly one terminal status: TaskCompleted, TaskFailed, or TaskCancelled.
// Once a terminal status has been claimed it can never be rewritten.
const (
	TaskRunning   TaskStatus = "running"
	TaskCompleted TaskStatus = "completed"
	TaskFailed    TaskStatus = "failed"
	TaskCancelled TaskStatus = "cancelled"
)

// TaskCancelledMessage is the readable error attached to tasks that end in the
// cancelled terminal state.
const TaskCancelledMessage = "task was cancelled"

// BackgroundTask is an immutable point-in-time snapshot of a background task's
// state. The returned value is a copy: mutating it has no effect on the
// manager or on the tracked task.
//
// Every snapshot satisfies the following self-consistency invariants:
//
//   - TaskCompleted carries a non-empty Result and an empty Error.
//   - TaskFailed carries a non-empty Error and an empty Result.
//   - TaskCancelled carries an empty Result (it never carries a success
//     result) and the cancellation message as Error.
//   - TaskRunning carries neither a result nor an error.
type BackgroundTask struct {
	ID        string
	AgentName string
	Status    TaskStatus
	Result    string
	Error     string
	StartedAt time.Time
	EndedAt   time.Time
}

// TaskFunc is the unit of work executed by a function-backed background task
// started with TaskManager.Submit. The passed context is cancelled when the
// task is stopped or when the manager is shut down; well-behaved tasks return
// promptly once ctx is done. A panic inside fn is recovered by the manager and
// converted into the TaskFailed terminal state. On success fn must return a
// non-empty result; an empty successful result is reported as a failure because
// a completed task must always carry a result.
type TaskFunc func(ctx context.Context) (result string, err error)

// TaskOption configures a function-backed task.
type TaskOption func(*taskConfig)

type taskConfig struct {
	onDone []func(*BackgroundTask)
}

// WithTaskCompletion registers a callback invoked exactly once when the task
// reaches its terminal state (completed, failed, or cancelled). The callback
// receives an immutable snapshot of the final state. The winning terminal
// transition is unique, so the callback never fires more than once, even when
// cancellation and completion race. A panic inside a callback is contained and
// cannot affect the task or the manager.
func WithTaskCompletion(fn func(*BackgroundTask)) TaskOption {
	return func(cfg *taskConfig) {
		if fn != nil {
			cfg.onDone = append(cfg.onDone, fn)
		}
	}
}

// taskRecord is the mutable bookkeeping record retained by the manager. Its
// state is guarded by mu; settle is the only way to leave TaskRunning and only
// one caller can win that transition.
type taskRecord struct {
	mu       sync.Mutex
	snapshot BackgroundTask
	settled  bool
	done     chan struct{} // closed exactly once, by the winning settle caller
	cancel   context.CancelFunc

	seq      int64
	label    string // AgentName / display label
	taskText string // original task text used by lifecycle hooks
	branch   string
	hookCtx  context.Context

	onDone []func(*BackgroundTask)
}

// settle atomically claims the terminal transition. It returns true only for
// the single caller that performs the transition; every later call is a no-op
// returning false. The done channel is closed after the state fields are
// published, so a <-done receive always observes the final snapshot.
func (r *taskRecord) settle(
	status TaskStatus,
	result, errMsg string,
	endedAt time.Time,
) bool {
	r.mu.Lock()
	if r.settled {
		r.mu.Unlock()
		return false
	}
	r.settled = true
	r.snapshot.Status = status
	r.snapshot.Result = result
	r.snapshot.Error = errMsg
	r.snapshot.EndedAt = endedAt
	r.mu.Unlock()

	close(r.done)
	return true
}

// view returns a copy of the record's current snapshot.
func (r *taskRecord) view() BackgroundTask {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshot
}

// fireOnDone runs the per-task completion callbacks exactly once, guarded so a
// misbehaving callback cannot escape into the worker or cleanup goroutine.
func (r *taskRecord) fireOnDone() {
	snap := r.view()
	for _, fn := range r.onDone {
		if fn == nil {
			continue
		}
		func() {
			defer func() { _ = recover() }()
			fn(&snap)
		}()
	}
}

// TaskManager coordinates background tasks. It tracks each task's lifecycle,
// supports blocking and non-blocking result retrieval with optional timeouts,
// cancellation (idempotent and race-safe), atomic batch snapshots, and bulk
// cancellation with full worker reclamation for parent cleanup.
//
// Every task has exactly one observable terminal state. Terminal states are
// immutable: a late completion can never overwrite an earlier cancellation,
// and a late cancellation can never overwrite an earlier completion.
type TaskManager struct {
	mu     sync.RWMutex
	tasks  map[string]*taskRecord
	wg     sync.WaitGroup
	active atomic.Int64
	idGen  atomic.Int64
	hooks  []Hooks
}

// NewTaskManager creates an empty TaskManager ready for use.
func NewTaskManager() *TaskManager {
	return &TaskManager{tasks: make(map[string]*taskRecord)}
}

func newTaskManager() *TaskManager {
	return NewTaskManager()
}

// SetHooks appends lifecycle hooks (OnSubagentStart/OnSubagentStop) that observe
// tasks launched through this manager. It is intended for configuration before
// any task is launched.
func (tm *TaskManager) SetHooks(hooks ...Hooks) {
	tm.mu.Lock()
	tm.hooks = append(tm.hooks, hooks...)
	tm.mu.Unlock()
}

// hooksSnapshot returns the configured hooks as an immutable-for-use slice.
func (tm *TaskManager) hooksSnapshot() []Hooks {
	tm.mu.RLock()
	hooks := tm.hooks
	tm.mu.RUnlock()
	return hooks
}

// Len returns the number of tasks ever tracked by the manager (terminal records
// are retained so callers can still query and list them).
func (tm *TaskManager) Len() int {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return len(tm.tasks)
}

// ActiveCount returns the number of worker goroutines that have not fully
// exited. WaitAll (and therefore Shutdown) guarantees this is zero on return.
func (tm *TaskManager) ActiveCount() int64 {
	return tm.active.Load()
}

// register creates and stores a new running record with a cancellable context.
func (tm *TaskManager) register(
	parent context.Context,
	label, taskText string,
) (*taskRecord, context.Context, string) {
	seq := tm.idGen.Add(1)
	id := fmt.Sprintf("task-%d", seq)
	taskCtx, cancel := context.WithCancel(parent)

	r := &taskRecord{
		snapshot: BackgroundTask{
			ID:        id,
			AgentName: label,
			Status:    TaskRunning,
			StartedAt: time.Now(),
		},
		done:     make(chan struct{}),
		cancel:   cancel,
		seq:      seq,
		label:    label,
		taskText: taskText,
		hookCtx:  parent,
	}

	tm.mu.Lock()
	if tm.tasks == nil {
		tm.tasks = make(map[string]*taskRecord)
	}
	tm.tasks[id] = r
	tm.mu.Unlock()

	return r, taskCtx, id
}

// record looks up a task record by ID.
func (tm *TaskManager) record(taskID string) (*taskRecord, bool) {
	tm.mu.RLock()
	r, ok := tm.tasks[taskID]
	tm.mu.RUnlock()
	return r, ok
}

// complete performs the unique terminal transition for r and then runs the
// exactly-once completion side effects (sub-agent stop hooks and per-task
// callbacks). If another caller already claimed the terminal state, this is a
// no-op and the existing snapshot is returned.
func (tm *TaskManager) complete(
	r *taskRecord,
	status TaskStatus,
	result, errMsg string,
) BackgroundTask {
	if !r.settle(status, result, errMsg, time.Now()) {
		return r.view()
	}
	tm.emitStop(r)
	r.fireOnDone()
	return r.view()
}

// emitStop invokes the sub-agent stop hooks for the task's winning terminal
// state. It is called only by the winner of the terminal transition, so the
// completion callback fires exactly once. Panics from user hooks are contained
// and never escape into the worker or a cleanup caller.
func (tm *TaskManager) emitStop(r *taskRecord) {
	defer func() { _ = recover() }()

	snap := r.view()
	var hookErr error
	if snap.Status == TaskFailed || snap.Status == TaskCancelled {
		hookErr = fmt.Errorf("%s", snap.Error)
	}

	runSubagentStop(r.hookCtx, tm.hooksSnapshot(), SubagentEventContext{
		TaskID:    snap.ID,
		AgentName: snap.AgentName,
		Task:      r.taskText,
		Branch:    r.branch,
		Result:    snap.Result,
		Error:     hookErr,
		Duration:  snap.EndedAt.Sub(snap.StartedAt),
	})
}

// panicMessage renders a recovered panic as a readable failure message with a
// stack trace for diagnosis.
func panicMessage(recovered any) string {
	return fmt.Sprintf("panic: %v\n%s", recovered, debug.Stack())
}

// runSubagentStartSafe runs the sub-agent start hooks, converting a panic in
// user hook code into a returned value so it cannot escape Launch.
func runSubagentStartSafe(
	ctx context.Context,
	hooks []Hooks,
	sc SubagentEventContext,
) (recovered any) {
	defer func() {
		if r := recover(); r != nil {
			_ = debug.Stack()
			recovered = r
		}
	}()
	runSubagentStart(ctx, hooks, sc)
	return nil
}

// Launch starts a background task that runs the given agent with the provided
// task message. It returns a unique task ID that can be used with GetResult,
// Stop, or ListAll.
//
// The task's terminal state is claimed through a single winner guard: the
// worker's natural outcome and an external Stop/CancelAll race, and the first
// claim determines the immutable terminal state. Panics inside the execution
// are recovered and become TaskFailed.
func (tm *TaskManager) Launch(
	ctx context.Context,
	agentName string,
	a *Agent,
	task string,
	opts ...ChatOption,
) string {
	r, taskCtx, id := tm.register(ctx, agentName, task)

	_, _, branch := taskScopeFromContext(ctx)
	r.branch = branch

	if recovered := runSubagentStartSafe(ctx, tm.hooksSnapshot(), SubagentEventContext{
		TaskID:    id,
		AgentName: agentName,
		Task:      task,
		Branch:    branch,
	}); recovered != nil {
		tm.complete(
			r,
			TaskFailed,
			"",
			fmt.Sprintf("panic in subagent start hook: %v", recovered),
		)
		return id
	}

	tm.active.Add(1)
	tm.wg.Add(1)
	go tm.runLaunchWorker(r, taskCtx, id, agentName, task, branch, a, opts)

	return id
}

// runLaunchWorker executes the agent stream for a Launch task and publishes
// exactly one terminal outcome.
func (tm *TaskManager) runLaunchWorker(
	r *taskRecord,
	taskCtx context.Context,
	id, agentName, task, branch string,
	a *Agent,
	opts []ChatOption,
) {
	// Defers run LIFO: the panic guard claims the terminal state first, then
	// the derived context is released, then the active counter and WaitGroup
	// are released last. WaitAll returning therefore happens-after every state
	// write and callback for this task.
	defer tm.wg.Done()
	defer tm.active.Add(-1)
	defer func() {
		if recovered := recover(); recovered != nil {
			tm.complete(r, TaskFailed, "", panicMessage(recovered))
		}
	}()
	defer r.cancel()

	scopedCtx := withTaskScope(taskCtx, id, agentName)
	resp, err := runTaskStream(scopedCtx, a, task, opts...)

	switch {
	case err != nil:
		if taskCtx.Err() != nil {
			tm.complete(r, TaskCancelled, "", TaskCancelledMessage)
		} else {
			tm.complete(r, TaskFailed, "", err.Error())
		}
	case resp == nil:
		if taskCtx.Err() != nil {
			tm.complete(r, TaskCancelled, "", TaskCancelledMessage)
		} else {
			tm.complete(r, TaskFailed, "", "background task finished without a result")
		}
	case resp.Content == "":
		// A completed task must always carry a result; an empty output is an
		// unsuccessful execution rather than a self-inconsistent completion.
		tm.complete(r, TaskFailed, "", "background task completed without producing a result")
	default:
		tm.complete(r, TaskCompleted, resp.Content, "")
	}
}

// Submit starts a function-backed background task. It is the lightweight,
// deterministic counterpart of Launch and is useful for embedding background
// work that does not require a full Agent run. The returned ID is used with
// GetResult, Stop, ListAll, and WaitAll.
func (tm *TaskManager) Submit(
	ctx context.Context,
	label string,
	fn TaskFunc,
	opts ...TaskOption,
) string {
	cfg := &taskConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	r, taskCtx, id := tm.register(ctx, label, label)
	r.onDone = cfg.onDone

	runSubagentStartSafe(ctx, tm.hooksSnapshot(), SubagentEventContext{
		TaskID:    id,
		AgentName: label,
		Task:      label,
	})

	tm.active.Add(1)
	tm.wg.Add(1)
	go tm.runSubmitWorker(r, taskCtx, fn)

	return id
}

// runSubmitWorker executes a Submit function and publishes exactly one
// terminal outcome.
func (tm *TaskManager) runSubmitWorker(r *taskRecord, taskCtx context.Context, fn TaskFunc) {
	defer tm.wg.Done()
	defer tm.active.Add(-1)
	defer func() {
		if recovered := recover(); recovered != nil {
			tm.complete(r, TaskFailed, "", panicMessage(recovered))
		}
	}()
	defer r.cancel()

	result, err := fn(taskCtx)

	switch {
	case err != nil:
		if taskCtx.Err() != nil {
			tm.complete(r, TaskCancelled, "", TaskCancelledMessage)
		} else {
			tm.complete(r, TaskFailed, "", err.Error())
		}
	case result == "":
		if taskCtx.Err() != nil {
			tm.complete(r, TaskCancelled, "", TaskCancelledMessage)
		} else {
			tm.complete(r, TaskFailed, "", "background task completed without producing a result")
		}
	default:
		tm.complete(r, TaskCompleted, result, "")
	}
}

func runTaskStream(
	ctx context.Context,
	a *Agent,
	task string,
	opts ...ChatOption,
) (*ChatResponse, error) {
	var final *ChatResponse
	var content strings.Builder
	var streamErr error
	terminalSeen := false

	for event := range a.ChatStream(ctx, task, opts...) {
		switch event.Type {
		case types.EventContentDelta:
			content.WriteString(event.Content)
		case types.EventComplete:
			// Only the first terminal event decides the outcome; pathological
			// streams must not be able to replace it.
			if terminalSeen {
				continue
			}
			terminalSeen = true
			if event.Response != nil {
				final = event.Response
			}
		case types.EventError:
			if terminalSeen {
				continue
			}
			terminalSeen = true
			if event.Error != nil {
				streamErr = event.Error
			} else {
				streamErr = fmt.Errorf("background task stream failed")
			}
		}
	}

	if final != nil {
		return final, nil
	}
	if streamErr != nil {
		return nil, streamErr
	}

	if content.Len() > 0 {
		return &ChatResponse{Content: content.String()}, nil
	}

	return nil, fmt.Errorf("background task stream ended without completion")
}

// waitForDone blocks until the task reaches a terminal state, the wait timeout
// elapses, or the wait context is cancelled. A timeout (or wait-context
// cancellation) only ends this wait: it never cancels or fails the task.
func waitForDone(
	ctx context.Context,
	done <-chan struct{},
	timeout time.Duration,
) error {
	// A task that is already terminal is observed immediately, even if the
	// caller's context is also done, so callers always read the real state.
	select {
	case <-done:
		return nil
	default:
	}

	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case <-done:
			return nil
		case <-timer.C:
			return nil
		case <-ctx.Done():
			select {
			case <-done:
				return nil
			default:
			}
			return ctx.Err()
		}
	}

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
		}
		return ctx.Err()
	}
}

// GetResult retrieves the current state of a background task. If wait is true,
// it blocks until the task reaches a terminal state or the timeout expires. A
// zero timeout means wait indefinitely (bounded only by ctx). A timeout returns
// the task's current (possibly still running) snapshot with a nil error; it
// never marks the task failed or cancelled.
func (tm *TaskManager) GetResult(
	ctx context.Context,
	taskID string,
	wait bool,
	timeout time.Duration,
) (*BackgroundTask, error) {
	r, ok := tm.record(taskID)
	if !ok {
		return nil, fmt.Errorf("task %q not found", taskID)
	}

	if wait {
		if err := waitForDone(ctx, r.done, timeout); err != nil {
			return nil, err
		}
	}

	snap := r.view()
	return &snap, nil
}

// Stop cancels a background task by its ID. Cancelling an already terminal
// task is a safe no-op: it returns nil and leaves the existing terminal state
// (and its result/error) unchanged. Repeated calls are always safe.
func (tm *TaskManager) Stop(taskID string) error {
	r, ok := tm.record(taskID)
	if !ok {
		return fmt.Errorf("task %q not found", taskID)
	}
	tm.cancelAsCancelled(r)
	return nil
}

// cancelAsCancelled signals the task context and claims the cancelled terminal
// state if the task has not already settled. Claiming here (rather than waiting
// for the worker) guarantees the observable terminal state converges promptly
// even if the underlying work is slow to observe cancellation; the worker's
// later transition is rejected by the terminal guard, and WaitAll still waits
// for the goroutine to actually exit.
func (tm *TaskManager) cancelAsCancelled(r *taskRecord) {
	r.cancel()
	tm.complete(r, TaskCancelled, "", TaskCancelledMessage)
}

// ListAll returns a consistent snapshot of all tracked background tasks. Each
// task copy is taken under its own lock and the records are emitted in ID
// order, so the returned slice never contains a half-updated task.
func (tm *TaskManager) ListAll() []*BackgroundTask {
	tm.mu.RLock()
	records := make([]*taskRecord, 0, len(tm.tasks))
	for _, r := range tm.tasks {
		records = append(records, r)
	}
	tm.mu.RUnlock()

	sort.Slice(records, func(i, j int) bool {
		return records[i].seq < records[j].seq
	})

	result := make([]*BackgroundTask, 0, len(records))
	for _, r := range records {
		snap := r.view()
		result = append(result, &snap)
	}
	return result
}

// CancelAll cancels every tracked background task. Tasks that already reached
// a terminal state are left untouched. It does not wait for worker exit; pair
// it with WaitAll or use Shutdown for parent cleanup.
func (tm *TaskManager) CancelAll() {
	tm.mu.RLock()
	records := make([]*taskRecord, 0, len(tm.tasks))
	for _, r := range tm.tasks {
		records = append(records, r)
	}
	tm.mu.RUnlock()

	for _, r := range records {
		tm.cancelAsCancelled(r)
	}
}

// WaitAll blocks until every launched task worker has fully exited. Because
// each worker publishes its terminal state and callbacks before releasing the
// WaitGroup, a successful return guarantees no task state will change later.
func (tm *TaskManager) WaitAll() {
	tm.wg.Wait()
}

// Shutdown performs parent cleanup: it cancels every still-running task and
// waits for all task workers to end. When Shutdown returns, every tracked task
// is terminal and no further state transition or completion callback can occur.
// It is safe to call more than once.
func (tm *TaskManager) Shutdown() {
	tm.CancelAll()
	tm.WaitAll()
}

type taskManagerKey struct{}

func withTaskManager(ctx context.Context, tm *TaskManager) context.Context {
	return context.WithValue(ctx, taskManagerKey{}, tm)
}

func taskManagerFromContext(ctx context.Context) *TaskManager {
	tm, _ := ctx.Value(taskManagerKey{}).(*TaskManager)
	return tm
}
