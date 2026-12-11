package pipeline

import (
	"testing"
	"time"

	"github.com/n0rdy/pippin/configs"
	"github.com/n0rdy/pippin/types/statuses"
)

func waitPipelineStatus(p *Pipeline[int], want statuses.Status, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if p.StatusValue() == want {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return p.StatusValue() == want
}

// TestPipeline_ManualStart_InterruptBeforeStart_NoConsumer covers the edge
// where the pipeline is interrupted after creation but before Start and
// before any aggregation/consumer is attached. It must converge to
// Interrupted and remain panic/block-free under repeated Start/Interrupt/Close.
func TestPipeline_ManualStart_InterruptBeforeStart_NoConsumer(t *testing.T) {
	p := FromSlice([]int{1, 2, 3}, configs.PipelineConfig{ManualStart: true})

	if got := p.StatusValue(); got != statuses.Pending {
		t.Fatalf("initial status = %s, want Pending", got)
	}

	p.Interrupt()
	if !waitPipelineStatus(p, statuses.Interrupted, time.Second) {
		t.Fatalf("status = %s, want Interrupted", p.StatusValue())
	}

	if p.Start() {
		t.Fatal("Start after terminal interrupt must return false")
	}
	if p.Start() {
		t.Fatal("repeated Start must return false")
	}

	p.Interrupt()
	p.Interrupt()

	if err := p.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close must be idempotent: %v", err)
	}
}

// TestPipeline_ManualStart_StartAndDrain verifies the normal manual start path
// at the pipeline level and a later interrupt after the source is exhausted.
func TestPipeline_ManualStart_StartAndDrain(t *testing.T) {
	s := []int{1, 2, 3, 4, 5}
	p := FromSlice(s, configs.PipelineConfig{ManualStart: true})

	got := make(chan int, len(s))
	drainDone := make(chan struct{})
	go func() {
		for e := range p.InitStage.Chan {
			got <- e
		}
		close(got)
		close(drainDone)
	}()

	if !p.Start() {
		t.Fatal("first Start returned false")
	}
	if p.Start() {
		t.Fatal("second Start must return false")
	}
	if got := p.StatusValue(); got != statuses.Running {
		t.Fatalf("status after Start = %s, want Running", got)
	}

	for i := 0; i < len(s); i++ {
		select {
		case <-got:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for element %d", i)
		}
	}

	select {
	case <-drainDone:
	case <-time.After(time.Second):
		t.Fatal("init channel was not closed after the source was exhausted")
	}

	p.Interrupt()
	if !waitPipelineStatus(p, statuses.Interrupted, time.Second) {
		t.Fatalf("status = %s, want Interrupted", p.StatusValue())
	}
	_ = p.Close()
}

// TestPipeline_AutoStart_RepeatedInterruptAndClose verifies idempotent
// shutdown operations on an auto-started pipeline whose channel is drained.
func TestPipeline_AutoStart_RepeatedInterruptAndClose(t *testing.T) {
	p := FromSlice([]int{1, 2, 3})

	go func() {
		for range p.InitStage.Chan {
		}
	}()

	time.Sleep(10 * time.Millisecond)

	var done = make(chan struct{})
	go func() {
		for i := 0; i < 32; i++ {
			p.Interrupt()
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("repeated Interrupt calls blocked")
	}

	if !waitPipelineStatus(p, statuses.Interrupted, time.Second) {
		t.Fatalf("status = %s, want Interrupted", p.StatusValue())
	}

	for i := 0; i < 8; i++ {
		if err := p.Close(); err != nil {
			t.Fatalf("Close #%d: %v", i, err)
		}
	}
}
