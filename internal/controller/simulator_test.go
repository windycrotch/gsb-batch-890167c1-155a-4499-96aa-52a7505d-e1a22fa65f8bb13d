package controller

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/benthosdev/benthos-captain/internal/pkg/resource"
)

// failMarker is embedded in a Benthos config to tell the simulated Deployment
// controller that the new pods of that revision never become ready. This lets
// the tests exercise the operator's failure detection without a real cluster.
const failMarker = `"simulate":"fail"`

type simulatorKey struct {
	namespace string
	name      string
}

// readyTicks is how many simulator ticks a new pod takes to become ready. It
// makes a rollout take long enough to observe intermediate phases and to prove
// that availability never drops below the desired count during the transition.
const readyTicks = 6

type simulatorState struct {
	hash        string
	oldReady    int32
	newReady    int32
	creatingFor int32 // remaining ticks before the in-flight new pod is ready
	rolling     bool
	failed      bool
	surge       int32 // the new ReplicaSet's pod count includes the in-flight pod
}

// deploymentSimulator emulates the parts of kube-controller-manager that the
// operator depends on: it advances a Deployment through a rolling update that
// honours maxSurge/maxUnavailable and reports the resulting status. It is a
// test double only; the operator itself talks to the real Deployment API.
type deploymentSimulator struct {
	mu     sync.Mutex
	states map[simulatorKey]*simulatorState
}

func newDeploymentSimulator() *deploymentSimulator {
	return &deploymentSimulator{states: map[simulatorKey]*simulatorState{}}
}

func (s *deploymentSimulator) run(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.tick(ctx)
		}
	}
}

func (s *deploymentSimulator) tick(ctx context.Context) {
	list := &appsv1.DeploymentList{}
	if err := k8sClient.List(ctx, list); err != nil {
		return
	}

	seen := map[simulatorKey]struct{}{}
	for i := range list.Items {
		deployment := &list.Items[i]
		key := simulatorKey{namespace: deployment.Namespace, name: deployment.Name}

		if !deployment.DeletionTimestamp.IsZero() {
			s.mu.Lock()
			delete(s.states, key)
			s.mu.Unlock()
			continue
		}
		hash := resource.ConfigHashOfTemplate(&deployment.Spec.Template)
		if hash == "" {
			continue
		}
		seen[key] = struct{}{}

		state, changed := s.step(ctx, deployment, key, hash)
		s.applyStatus(ctx, deployment, state, changed)
	}

	s.mu.Lock()
	for key := range s.states {
		if _, ok := seen[key]; !ok {
			delete(s.states, key)
		}
	}
	s.mu.Unlock()
}

// step advances the simulated rollout for one Deployment. It returns the new
// state and whether the state changed this tick (so status is only written when
// it actually differs).
func (s *deploymentSimulator) step(ctx context.Context, deployment *appsv1.Deployment, key simulatorKey, hash string) (simulatorState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	desired := int32(1)
	if deployment.Spec.Replicas != nil {
		desired = *deployment.Spec.Replicas
	}

	// Fail fast if the Deployment controller has already declared this revision
	// unrecoverable (progress deadline exceeded). This is what a real cluster
	// does when new pods never become ready.
	if reason := deploymentFailureReason(deployment); reason != "" {
		state := s.states[key]
		if state == nil {
			state = &simulatorState{hash: hash}
			s.states[key] = state
		}
		state.failed = true
		state.rolling = false
		state.creatingFor = 0
		state.newReady = 0
		return *state, true
	}

	state := s.states[key]
	if state == nil {
		// First sight of this Deployment: provision from zero.
		state = &simulatorState{
			hash:    hash,
			rolling: true,
			failed:  configMapHasFailMarker(ctx, deployment),
		}
		s.states[key] = state
		return *state, true
	}

	if state.hash != hash {
		// A new revision has been applied. Start a fresh rolling update from the
		// replicas currently serving. The previous state is preserved as the
		// "old" ReplicaSet.
		state.hash = hash
		state.oldReady = deployment.Status.AvailableReplicas
		state.newReady = 0
		state.creatingFor = 0
		state.rolling = true
		state.surge = 0
		state.failed = configMapHasFailMarker(ctx, deployment)
		return *state, true
	}

	if !state.rolling {
		// Already converged; keep reporting the final shape, and pick up a pure
		// replica scale of the same revision.
		changed := state.oldReady != 0 || state.newReady != desired
		state.oldReady = 0
		state.newReady = desired
		state.creatingFor = 0
		state.surge = 0
		return *state, changed
	}

	if state.failed {
		// New pods never become ready; the old replicas keep serving.
		state.newReady = 0
		state.creatingFor = 0
		state.surge = 0
		if state.oldReady < desired {
			state.oldReady = desired
		}
		return *state, false
	}

	// Advance a maxSurge=1, maxUnavailable=0 rolling update: keep at most one
	// extra (not yet ready) new pod in flight, and only retire an old pod once
	// the new one is ready. This mirrors the availability guarantee a real
	// Deployment gives with this strategy.
	if state.newReady < desired {
		if state.creatingFor == 0 {
			// Start creating the next new pod.
			state.creatingFor = readyTicks
			state.surge = 1
			return *state, true
		}
		state.creatingFor--
		if state.creatingFor == 0 {
			state.newReady++
			state.surge = 0
			if state.oldReady > 0 && state.oldReady+state.newReady >= desired+1 {
				state.oldReady--
			}
			return *state, true
		}
		return *state, false
	}

	if state.oldReady > 0 {
		state.oldReady--
		return *state, true
	}

	state.rolling = false
	state.surge = 0
	return *state, true
}

func (s *deploymentSimulator) applyStatus(ctx context.Context, deployment *appsv1.Deployment, state simulatorState, changed bool) {
	if !changed {
		return
	}
	desired := desiredFrom(deployment)

	inFlight := int32(0)
	if state.creatingFor > 0 {
		inFlight = 1
	}
	replicas := state.oldReady + state.newReady + inFlight
	updated := state.newReady + inFlight
	if state.failed {
		replicas = state.oldReady
		updated = 0
	}
	available := state.oldReady + state.newReady
	unavailable := desired - available
	if unavailable < 0 {
		unavailable = 0
	}

	progressing := corev1.ConditionTrue
	reason := "NewReplicaSetAvailable"
	if state.rolling {
		reason = "ReplicaSetUpdated"
	}

	status := appsv1.DeploymentStatus{
		ObservedGeneration:  deployment.Generation,
		Replicas:            replicas,
		UpdatedReplicas:     updated,
		ReadyReplicas:       available,
		AvailableReplicas:   available,
		UnavailableReplicas: unavailable,
		Conditions: []appsv1.DeploymentCondition{
			{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue, Reason: "MinimumReplicasAvailable"},
			{Type: appsv1.DeploymentProgressing, Status: progressing, Reason: reason},
		},
	}

	if reflect.DeepEqual(deployment.Status, status) {
		return
	}
	deployment.Status = status
	_ = k8sClient.Status().Update(ctx, deployment)
}

func desiredFrom(deployment *appsv1.Deployment) int32 {
	if deployment.Spec.Replicas == nil {
		return 1
	}
	return *deployment.Spec.Replicas
}

func configMapHasFailMarker(ctx context.Context, deployment *appsv1.Deployment) bool {
	var configMapName string
	for _, volume := range deployment.Spec.Template.Spec.Volumes {
		if volume.ConfigMap != nil {
			configMapName = volume.ConfigMap.Name
			break
		}
	}
	if configMapName == "" {
		return false
	}

	configMap := &corev1.ConfigMap{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: deployment.Namespace, Name: configMapName}, configMap); err != nil {
		return false
	}
	return strings.Contains(configMap.Data["benthos.yaml"], failMarker)
}
