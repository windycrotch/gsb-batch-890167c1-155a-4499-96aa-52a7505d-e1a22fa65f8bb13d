package cook

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/gogrlx/grlx/v2/internal/config"
)

// blockingCooker is a RecipeCooker whose Apply blocks until the context is
// cancelled, so a test can drive a cancellation through an in-flight step.
type blockingCooker struct {
	started chan struct{}
	once    sync.Once
}

func (b *blockingCooker) Apply(ctx context.Context) (Result, error) {
	b.once.Do(func() { close(b.started) })
	<-ctx.Done()
	return Result{Succeeded: false}, ctx.Err()
}

func (b *blockingCooker) Test(ctx context.Context) (Result, error) { return b.Apply(ctx) }

func (b *blockingCooker) Properties() (map[string]interface{}, error) { return nil, nil }

func (b *blockingCooker) Parse(id, method string, properties map[string]interface{}) (RecipeCooker, error) {
	return b, nil
}

func (b *blockingCooker) Methods() (string, []string) { return "blocking", []string{"run"} }

func (b *blockingCooker) PropertiesForMethod(method string) (map[string]string, error) {
	return nil, nil
}

func TestCancelJobSignalsRunningRecipeAndEmitsMarker(t *testing.T) {
	nc, cleanup := startCookTestNATS(t)
	defer cleanup()

	tmpDir := t.TempDir()
	oldDir := config.JobLogDir
	config.JobLogDir = tmpDir
	defer func() { config.JobLogDir = oldDir }()

	oldSprout := config.SproutID
	config.SproutID = "cancel-sprout"
	defer func() { config.SproutID = oldSprout }()

	origCooker := NewRecipeCooker
	defer func() { NewRecipeCooker = origCooker }()

	cooker := &blockingCooker{started: make(chan struct{})}
	NewRecipeCooker = func(id StepID, ingredient Ingredient, method string, params map[string]interface{}) (RecipeCooker, error) {
		return cooker, nil
	}

	markers := make(chan StepCompletion, 1)
	sub, err := nc.Subscribe("grlx.cook.cancel-sprout.cancel-job", func(msg *nats.Msg) {
		var sc StepCompletion
		if json.Unmarshal(msg.Data, &sc) == nil && string(sc.ID) == "cancelled-cancel-job" {
			select {
			case markers <- sc:
			default:
			}
		}
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()
	nc.Flush()

	envelope := RecipeEnvelope{
		JobID: "cancel-job",
		Steps: []Step{{ID: "blocked-step", Ingredient: "blocking", Method: "run"}},
	}

	done := make(chan error, 1)
	go func() { done <- CookRecipeEnvelope(envelope) }()

	select {
	case <-cooker.started:
	case <-time.After(5 * time.Second):
		t.Fatal("step never started")
	}

	if !CancelJob("cancel-job") {
		t.Fatal("CancelJob reported no running recipe")
	}

	select {
	case err := <-done:
		if !errors.Is(err, ErrCookCancelled) {
			t.Fatalf("CookRecipeEnvelope error = %v, want ErrCookCancelled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("CookRecipeEnvelope did not return after cancel")
	}

	select {
	case sc := <-markers:
		if sc.CompletionStatus != StepCancelled {
			t.Errorf("marker status = %d, want StepCancelled", sc.CompletionStatus)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation marker was not published")
	}
}

func TestCancelJobBeforeStartIsRemembered(t *testing.T) {
	_, cleanup := startCookTestNATS(t)
	defer cleanup()

	tmpDir := t.TempDir()
	oldDir := config.JobLogDir
	config.JobLogDir = tmpDir
	defer func() { config.JobLogDir = oldDir }()

	oldSprout := config.SproutID
	config.SproutID = "early-cancel-sprout"
	defer func() { config.SproutID = oldSprout }()

	origCooker := NewRecipeCooker
	defer func() { NewRecipeCooker = origCooker }()

	cooker := &blockingCooker{started: make(chan struct{})}
	NewRecipeCooker = func(id StepID, ingredient Ingredient, method string, params map[string]interface{}) (RecipeCooker, error) {
		return cooker, nil
	}

	// Cancel before the recipe registers: the request is remembered and
	// applied when the recipe starts.
	if CancelJob("early-job") {
		t.Fatal("CancelJob reported a running recipe that had not started")
	}

	envelope := RecipeEnvelope{
		JobID: "early-job",
		Steps: []Step{{ID: "blocked-step", Ingredient: "blocking", Method: "run"}},
	}

	done := make(chan error, 1)
	go func() { done <- CookRecipeEnvelope(envelope) }()

	select {
	case err := <-done:
		if !errors.Is(err, ErrCookCancelled) {
			t.Fatalf("CookRecipeEnvelope error = %v, want ErrCookCancelled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pre-registered cancel did not take effect")
	}
}

func TestCancelJobUnknownReturnsFalse(t *testing.T) {
	if CancelJob("never-seen") {
		t.Error("expected false for unknown job")
	}
	ClearPendingCancel("never-seen")
}

func TestPublishCancelMarkerWithoutConn(t *testing.T) {
	tmpDir := t.TempDir()
	oldDir := config.JobLogDir
	config.JobLogDir = tmpDir
	defer func() { config.JobLogDir = oldDir }()

	oldConn := conn
	conn = nil
	defer func() { conn = oldConn }()

	// Must not panic and should still write the local marker line.
	PublishCancelMarker("no-conn-job")
	steps, err := readLocalSteps(tmpDir, "no-conn-job")
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 1 || steps[0].CompletionStatus != StepCancelled {
		t.Errorf("local log = %+v, want one cancelled marker", steps)
	}
}

// readLocalSteps reads the sprout-side flat job log for jobID.
func readLocalSteps(dir, jobID string) ([]StepCompletion, error) {
	data, err := os.ReadFile(filepath.Join(dir, jobID+".jsonl"))
	if err != nil {
		return nil, err
	}
	var out []StepCompletion
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var sc StepCompletion
		if err := json.Unmarshal([]byte(line), &sc); err != nil {
			return nil, err
		}
		out = append(out, sc)
	}
	return out, nil
}
