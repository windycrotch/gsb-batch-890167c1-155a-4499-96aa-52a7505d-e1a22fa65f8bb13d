package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	llm "github.com/joakimcarlsson/ai/llm"
	"github.com/joakimcarlsson/ai/message"
	"github.com/joakimcarlsson/ai/schema"
	"github.com/joakimcarlsson/ai/tool"
	"github.com/joakimcarlsson/ai/types"
)

// fakeTaskLLM is a minimal llm.LLM used by the in-module TaskManager tests.
// When panicStream is true its StreamResponse panics synchronously inside the
// agent stream producer goroutine.
type fakeTaskLLM struct {
	content     string
	err         error
	panicStream bool
	streamCalls int
	mu          sync.Mutex
}

func (f *fakeTaskLLM) SendMessages(
	_ context.Context,
	_ []message.Message,
	_ []tool.BaseTool,
) (*llm.Response, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &llm.Response{Content: f.content}, nil
}

func (f *fakeTaskLLM) SendMessagesWithStructuredOutput(
	_ context.Context,
	_ []message.Message,
	_ []tool.BaseTool,
	_ *schema.StructuredOutputInfo,
) (*llm.Response, error) {
	return nil, nil
}

func (f *fakeTaskLLM) StreamResponse(
	_ context.Context,
	_ []message.Message,
	_ []tool.BaseTool,
) <-chan llm.Event {
	f.mu.Lock()
	f.streamCalls++
	f.mu.Unlock()

	if f.panicStream {
		panic("fakeTaskLLM stream boom")
	}

	ch := make(chan llm.Event)
	go func() {
		defer close(ch)
		if f.err != nil {
			ch <- llm.Event{Type: types.EventError, Error: f.err}
			return
		}
		if f.content != "" {
			ch <- llm.Event{Type: types.EventContentDelta, Content: f.content}
		}
		ch <- llm.Event{
			Type:     types.EventComplete,
			Response: &llm.Response{Content: f.content},
		}
	}()
	return ch
}

func (f *fakeTaskLLM) StreamResponseWithStructuredOutput(
	_ context.Context,
	_ []message.Message,
	_ []tool.BaseTool,
	_ *schema.StructuredOutputInfo,
) <-chan llm.Event {
	ch := make(chan llm.Event)
	close(ch)
	return ch
}

func (f *fakeTaskLLM) Model() llm.Model {
	return llm.Model{ID: "fake-task-llm", Provider: "test"}
}

func (f *fakeTaskLLM) SupportsStructuredOutput() bool { return false }

func waitForTask(t *testing.T, tm *TaskManager, id string) *BackgroundTask {
	t.Helper()
	bt, err := tm.GetResult(context.Background(), id, true, 5*time.Second)
	if err != nil {
		t.Fatalf("GetResult wait: %v", err)
	}
	if bt.Status == TaskRunning {
		t.Fatalf("task %s remained running", id)
	}
	return bt
}

func TestTaskManagerSubmitTerminalStates(t *testing.T) {
	tm := NewTaskManager()
	defer tm.Shutdown()

	// Successful completion carries a result.
	okID := tm.Submit(context.Background(), "ok", func(context.Context) (string, error) {
		return "done", nil
	})
	bt := waitForTask(t, tm, okID)
	if bt.Status != TaskCompleted || bt.Result != "done" {
		t.Fatalf("unexpected completed snapshot: %+v", bt)
	}

	// A returned error becomes a failed terminal state with a readable error.
	failID := tm.Submit(context.Background(), "fail", func(context.Context) (string, error) {
		return "", errors.New("something broke")
	})
	bt = waitForTask(t, tm, failID)
	if bt.Status != TaskFailed || bt.Error != "something broke" || bt.Result != "" {
		t.Fatalf("unexpected failed snapshot: %+v", bt)
	}

	// A panic is recovered into the failed terminal state.
	panicID := tm.Submit(context.Background(), "panic", func(context.Context) (string, error) {
		panic("in-module panic")
	})
	bt = waitForTask(t, tm, panicID)
	if bt.Status != TaskFailed || !strings.Contains(bt.Error, "in-module panic") {
		t.Fatalf("panic not converted to readable failure: %+v", bt)
	}

	// A cancellable task reaches cancelled; repeated Stop is a no-op.
	started := make(chan struct{})
	gate := make(chan struct{})
	cancelID := tm.Submit(context.Background(), "cancel", func(ctx context.Context) (string, error) {
		close(started)
		select {
		case <-gate:
			return "late", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	<-started
	if err := tm.Stop(cancelID); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	bt = waitForTask(t, tm, cancelID)
	if bt.Status != TaskCancelled || bt.Result != "" {
		t.Fatalf("unexpected cancelled snapshot: %+v", bt)
	}
	ended := bt.EndedAt
	for i := 0; i < 5; i++ {
		if err := tm.Stop(cancelID); err != nil {
			t.Fatalf("duplicate Stop: %v", err)
		}
	}
	bt = waitForTask(t, tm, cancelID) // already done; returns immediately
	if !bt.EndedAt.Equal(ended) || bt.Status != TaskCancelled {
		t.Fatalf("terminal state rewritten by duplicate Stop: %+v", bt)
	}
	close(gate)

	if err := tm.Stop("missing"); err == nil {
		t.Fatal("Stop on missing task expected error")
	}
}

func TestTaskManagerShutdownReclaimsWorkers(t *testing.T) {
	tm := NewTaskManager()
	const n = 100
	for i := 0; i < n; i++ {
		tm.Submit(context.Background(), "block", func(ctx context.Context) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		})
	}
	tm.Shutdown()
	if got := tm.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount after Shutdown = %d, want 0", got)
	}
	for _, bt := range tm.ListAll() {
		if bt.Status != TaskCancelled {
			t.Fatalf("task %s status %s, want cancelled", bt.ID, bt.Status)
		}
	}
	// Idempotent cleanup.
	tm.Shutdown()
}

func TestTaskManagerLaunchRealAgentChain(t *testing.T) {
	tm := NewTaskManager()
	defer tm.Shutdown()

	child := New(&fakeTaskLLM{content: "launch result"})
	id := tm.Launch(context.Background(), "worker", child, "hello")
	bt := waitForTask(t, tm, id)
	if bt.Status != TaskCompleted || bt.Result != "launch result" {
		t.Fatalf("Launch chain snapshot: %+v", bt)
	}

	panicChild := New(&fakeTaskLLM{panicStream: true})
	panicID := tm.Launch(context.Background(), "panic-worker", panicChild, "boom")
	bt = waitForTask(t, tm, panicID)
	if bt.Status != TaskFailed || !strings.Contains(bt.Error, "fakeTaskLLM stream boom") {
		t.Fatalf("Launch panic chain snapshot: %+v", bt)
	}
}

func TestTaskManagerListAllReturnsConsistentOrderedSnapshots(t *testing.T) {
	tm := NewTaskManager()
	for i := 0; i < 20; i++ {
		tm.Submit(context.Background(), "listed", func(context.Context) (string, error) {
			return "ok", nil
		})
	}
	// Wait for all to settle.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && tm.Len() == 20 {
		all := tm.ListAll()
		terminal := 0
		for _, bt := range all {
			if bt.Status == TaskCompleted && bt.Result == "ok" {
				terminal++
			}
		}
		if terminal == 20 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	all := tm.ListAll()
	if len(all) != 20 {
		t.Fatalf("ListAll len = %d, want 20", len(all))
	}
	for i, bt := range all {
		if bt.ID != fmt.Sprintf("task-%d", i+1) {
			t.Fatalf("ListAll order/id mismatch at %d: %q", i, bt.ID)
		}
		if bt.Status != TaskCompleted || bt.Result != "ok" {
			t.Fatalf("snapshot %s inconsistent: %+v", bt.ID, bt)
		}
	}
}
