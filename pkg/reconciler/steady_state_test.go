package reconciler

import (
	"context"
	"testing"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/pkg/adapter"
	"github.com/pzhenzhou/lakeflow-controller/pkg/cloudprofile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// countingArgoClient wraps fakeArgoClient and counts every mutating call so a
// test can assert the "50 no-op reconciles produce zero writes" budget.
type countingArgoClient struct {
	*fakeArgoClient
	writes int
}

func (c *countingArgoClient) Create(ctx context.Context, obj client.Object) error {
	c.writes++
	return c.fakeArgoClient.Create(ctx, obj)
}

func (c *countingArgoClient) Update(ctx context.Context, obj client.Object) error {
	c.writes++
	return c.fakeArgoClient.Update(ctx, obj)
}

func (c *countingArgoClient) Delete(ctx context.Context, name, namespace string, obj client.Object) error {
	c.writes++
	return c.fakeArgoClient.Delete(ctx, name, namespace, obj)
}

func (c *countingArgoClient) CreateOrUpdate(ctx context.Context, obj client.Object) error {
	c.writes++
	return c.fakeArgoClient.CreateOrUpdate(ctx, obj)
}

func (c *countingArgoClient) Patch(
	ctx context.Context, name, namespace string, obj client.Object, data []byte, patchType types.PatchType,
) error {
	c.writes++
	return nil
}

// fakeReadClient implements just enough of client.Client to serve the LakeFlow
// reads the reconciler performs (Get). All other methods panic if reached, so a
// test that accidentally writes through this client fails loudly.
type fakeReadClient struct {
	client.Client
	lw *v1alpha1.LakeFlow
}

func newFakeReadClient(lw *v1alpha1.LakeFlow) *fakeReadClient {
	return &fakeReadClient{lw: lw}
}

func (f *fakeReadClient) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	if out, ok := obj.(*v1alpha1.LakeFlow); ok {
		f.lw.DeepCopyInto(out)
	}
	return nil
}

func TestSteadyStateTriggerNeedsNoWrites(t *testing.T) {
	// A converged scheduled workflow is reconciled 50 times; the trigger-
	// migration path must not touch the cluster at all.
	argo := &countingArgoClient{fakeArgoClient: newFakeArgoClient()}
	argo.cronWorkflows["steady"] = newCronWorkflow("steady")
	lwf := newFakeLakeFlowClient()
	r := &reconcilerImpl{resourceManager: argo, k8Client: lwf}

	lw := scheduleLW("steady")
	lw.Status.CronWorkflow = "steady"
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "steady"
	clusterLW.Namespace = "default"
	clusterLW.Status.CronWorkflow = "steady"

	for i := 0; i < 50; i++ {
		outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
		require.NoError(t, err)
		assert.Nil(t, outcome)
	}
	assert.Zero(t, argo.writes, "50 steady-state reconciles must produce zero writes")
	assert.Zero(t, lwf.patches)
}

func TestNonScheduleSteadyStateNeedsNoWrites(t *testing.T) {
	// Same guarantee for a converged dependency workflow with no CronWorkflow.
	argo := &countingArgoClient{fakeArgoClient: newFakeArgoClient()}
	lwf := newFakeLakeFlowClient()
	r := &reconcilerImpl{resourceManager: argo, k8Client: lwf}

	lw := dependencyLW("dep")
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "dep"
	clusterLW.Namespace = "default"

	for i := 0; i < 50; i++ {
		outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
		require.NoError(t, err)
		assert.Nil(t, outcome)
	}
	assert.Zero(t, argo.writes, "a converged dependency workflow must not write to the cluster")
	assert.Zero(t, lwf.patches)
}

// TestProcessSteadyStateNoChangeIsWriteFree drives the full reconciler Process
// over an unchanged, already-reconciled LakeFlow and asserts it reports
// NoChange without mutating anything. This guards the "generation ==
// observedGeneration" fast path against accidental writes (e.g. GC, migration).
func TestProcessSteadyStateNoChangeIsWriteFree(t *testing.T) {
	argo := &countingArgoClient{fakeArgoClient: newFakeArgoClient()}
	profile, err := cloudprofile.Builtin(cloudprofile.ProviderAliyun)
	require.NoError(t, err)

	lw := dependencyLW("steady-dep")
	lw.Generation = 5
	lw.Status.ObservedGeneration = 5
	lw.Status.WorkflowTemplate = "steady-dep-template-0000000100"

	// The tracked template exists (lakeWorkflowExists → true).
	argo.templates[lw.Status.WorkflowTemplate] = &argowfv1.WorkflowTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:      lw.Status.WorkflowTemplate,
			Namespace: lw.Namespace,
			Labels: map[string]string{
				v1alpha1.WorkflowNameLabel: lw.Name,
				v1alpha1.ManagedByLabel:    v1alpha1.ManagerByValue,
			},
		},
	}

	// The reconciler reads the existing LakeFlow from the k8 client.
	k8 := newFakeReadClient(lw)
	r := &reconcilerImpl{
		resourceManager:   argo,
		workflowConverter: adapter.NewWorkflowConverter(profile),
		k8Client:          k8,
		processor:         newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator()),
	}

	for i := 0; i < 50; i++ {
		result, err := r.Process(context.Background(), lw)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.Equal(t, ReconcileActionNoChange, result.Action)
	}
	assert.Zero(t, argo.writes, "50 no-change reconciles must produce zero Argo writes")
}

// TestTriggerResourceDrift covers the "generation already observed but the
// trigger's resources are missing/stale" case that must still heal.
func TestTriggerResourceDrift(t *testing.T) {
	t.Run("schedule desired, CronWorkflow missing -> drift", func(t *testing.T) {
		argo := newFakeArgoClient()
		r := &reconcilerImpl{resourceManager: argo}
		lw := scheduleLW("s")
		drift, err := r.hasTriggerResourceDrift(context.Background(), lw, &v1alpha1.LakeFlow{})
		require.NoError(t, err)
		assert.True(t, drift, "a missing CronWorkflow while schedule is desired must trigger a recreate")
	})

	t.Run("schedule desired, CronWorkflow present -> no drift", func(t *testing.T) {
		argo := newFakeArgoClient()
		argo.cronWorkflows["s"] = newCronWorkflow("s")
		r := &reconcilerImpl{resourceManager: argo}
		lw := scheduleLW("s")
		drift, err := r.hasTriggerResourceDrift(context.Background(), lw, &v1alpha1.LakeFlow{})
		require.NoError(t, err)
		assert.False(t, drift)
	})

	t.Run("non-schedule desired, CronWorkflow present -> drift", func(t *testing.T) {
		argo := newFakeArgoClient()
		argo.cronWorkflows["d"] = newCronWorkflow("d")
		r := &reconcilerImpl{resourceManager: argo}
		lw := dependencyLW("d")
		drift, err := r.hasTriggerResourceDrift(context.Background(), lw, &v1alpha1.LakeFlow{})
		require.NoError(t, err)
		assert.True(t, drift, "a lingering CronWorkflow must be reported as drift so it is removed")
	})

	t.Run("non-schedule desired, no CronWorkflow -> no drift", func(t *testing.T) {
		argo := newFakeArgoClient()
		r := &reconcilerImpl{resourceManager: argo}
		lw := dependencyLW("d")
		drift, err := r.hasTriggerResourceDrift(context.Background(), lw, &v1alpha1.LakeFlow{})
		require.NoError(t, err)
		assert.False(t, drift)
	})
}
