package cook

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/gogrlx/grlx/v2/internal/log"
	"github.com/gogrlx/grlx/v2/internal/pki"
)

// runningCook tracks an in-flight recipe envelope so an out-of-band cancel
// request (delivered on the sprout's "cancel" subject) can stop it.
type runningCook struct {
	cancel    context.CancelFunc
	cancelled chan struct{}
	once      sync.Once
}

func (r *runningCook) markCancelled() {
	r.once.Do(func() {
		close(r.cancelled)
		r.cancel()
	})
}

var (
	runningMu    sync.Mutex
	runningCooks = map[string]*runningCook{}
)

// registerCook records a running recipe envelope for jobID. If a cancel for
// that job arrives before registration, the returned runningCook is already
// marked cancelled.
func registerCook(jobID string, cancel context.CancelFunc) *runningCook {
	r := &runningCook{cancel: cancel, cancelled: make(chan struct{})}
	runningMu.Lock()
	runningCooks[jobID] = r
	runningMu.Unlock()

	cancelMu.Lock()
	pending := pendingCancels[jobID]
	delete(pendingCancels, jobID)
	cancelMu.Unlock()
	if pending {
		r.markCancelled()
	}
	return r
}

func unregisterCook(jobID string, r *runningCook) {
	runningMu.Lock()
	if runningCooks[jobID] == r {
		delete(runningCooks, jobID)
	}
	runningMu.Unlock()
}

// pendingCancels holds cancel requests that arrived before the recipe was
// registered. Entries are consumed at registration time.
var (
	cancelMu       sync.Mutex
	pendingCancels = map[string]bool{}
)

// CancelJob cancels an in-flight recipe envelope on this sprout. It returns
// true if a running recipe was signalled. The request is remembered briefly if
// the recipe has not started yet, so a cancel that races the cook start still
// takes effect.
func CancelJob(jobID string) bool {
	if jobID == "" {
		return false
	}
	runningMu.Lock()
	r := runningCooks[jobID]
	runningMu.Unlock()

	if r != nil {
		r.markCancelled()
		return true
	}

	cancelMu.Lock()
	pendingCancels[jobID] = true
	cancelMu.Unlock()
	return false
}

// ClearPendingCancel drops a remembered cancel for jobID. Used when a recipe
// is known not to be cooking (e.g. it already finished) to bound memory.
func ClearPendingCancel(jobID string) {
	cancelMu.Lock()
	delete(pendingCancels, jobID)
	cancelMu.Unlock()
}

// publishCancelMarker tells the farmer that the job was cancelled. It is the
// sprout's authoritative signal that no further step records will be emitted
// for the job.
func publishCancelMarker(jobID string) {
	PublishCancelMarker(jobID)
}

// PublishCancelMarker emits the cancellation marker for jobID to the farmer
// and records it in the local sprout job log.
func PublishCancelMarker(jobID string) {
	if jobID == "" {
		return
	}
	completion := StepCompletion{
		ID:               StepID(fmt.Sprintf("cancelled-%s", jobID)),
		CompletionStatus: StepCancelled,
	}
	logStepResult(jobID, completion)
	if conn == nil {
		return
	}
	b, err := json.Marshal(completion)
	if err != nil {
		log.Errorf("failed to marshal cancel marker: %v", err)
		return
	}
	if err := conn.Publish("grlx.cook."+pki.GetSproutID()+"."+jobID, b); err != nil {
		log.Errorf("failed to publish cancel marker for %s: %v", jobID, err)
	}
}
