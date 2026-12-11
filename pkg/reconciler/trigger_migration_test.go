package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// fakeArgoClient is a small in-memory ArgoResourceClient used to exercise the
// trigger-migration and template-GC logic without an API server.
type fakeArgoClient struct {
	mu            sync.Mutex
	cronWorkflows map[string]*argowfv1.CronWorkflow
	templates     map[string]*argowfv1.WorkflowTemplate
	workflows     []argowfv1.Workflow
	cronListErr   error
	wtListErr     error
	deleteErr     map[string]error
	patches       []string
	creates       []string
	updates       []string
	deletes       []string
}

func newFakeArgoClient() *fakeArgoClient {
	return &fakeArgoClient{
		cronWorkflows: map[string]*argowfv1.CronWorkflow{},
		templates:     map[string]*argowfv1.WorkflowTemplate{},
		deleteErr:     map[string]error{},
	}
}

func (f *fakeArgoClient) Create(_ context.Context, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates = append(f.creates, obj.GetName())
	if cw, ok := obj.(*argowfv1.CronWorkflow); ok {
		f.cronWorkflows[cw.Name] = cw.DeepCopy()
	}
	if wt, ok := obj.(*argowfv1.WorkflowTemplate); ok {
		f.templates[wt.Name] = wt.DeepCopy()
	}
	return nil
}

func (f *fakeArgoClient) Get(_ context.Context, name, _ string, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch typed := obj.(type) {
	case *argowfv1.CronWorkflow:
		cw, ok := f.cronWorkflows[name]
		if !ok {
			return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "cronworkflows"}, name)
		}
		cw.DeepCopyInto(typed)
		return nil
	case *argowfv1.WorkflowTemplate:
		wt, ok := f.templates[name]
		if !ok {
			return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "workflowtemplates"}, name)
		}
		wt.DeepCopyInto(typed)
		return nil
	default:
		return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "unknown"}, name)
	}
}

func (f *fakeArgoClient) List(_ context.Context, _ string, obj client.ObjectList, _ ...client.ListOption) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch typed := obj.(type) {
	case *argowfv1.CronWorkflowList:
		if f.cronListErr != nil {
			return f.cronListErr
		}
		for _, cw := range f.cronWorkflows {
			typed.Items = append(typed.Items, *cw.DeepCopy())
		}
		return nil
	case *argowfv1.WorkflowTemplateList:
		if f.wtListErr != nil {
			return f.wtListErr
		}
		for _, wt := range f.templates {
			typed.Items = append(typed.Items, *wt.DeepCopy())
		}
		return nil
	case *argowfv1.WorkflowList:
		typed.Items = append(typed.Items, f.workflows...)
		return nil
	default:
		return nil
	}
}

func (f *fakeArgoClient) Update(_ context.Context, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates = append(f.updates, obj.GetName())
	return nil
}

func (f *fakeArgoClient) Delete(_ context.Context, name, _ string, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.deleteErr[name]; ok {
		return err
	}
	if _, ok := obj.(*argowfv1.CronWorkflow); ok {
		if _, exists := f.cronWorkflows[name]; !exists {
			return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "cronworkflows"}, name)
		}
		delete(f.cronWorkflows, name)
	}
	if _, ok := obj.(*argowfv1.WorkflowTemplate); ok {
		if _, exists := f.templates[name]; !exists {
			return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "workflowtemplates"}, name)
		}
		delete(f.templates, name)
	}
	f.deletes = append(f.deletes, name)
	return nil
}

func (f *fakeArgoClient) CreateOrUpdate(_ context.Context, obj client.Object) error {
	return nil
}

func (f *fakeArgoClient) Patch(
	_ context.Context, name, _ string, _ client.Object, patchData []byte, _ types.PatchType,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.patches = append(f.patches, name+":"+string(patchData))
	return nil
}

func (f *fakeArgoClient) hasCron(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.cronWorkflows[name]
	return ok
}

// fakeLakeFlowClient records annotation patches written by the migration state
// machine so tests can assert the durable retry budget.
type fakeLakeFlowClient struct {
	client.Client
	mu          sync.Mutex
	annotations map[string]string
	patches     int
}

func newFakeLakeFlowClient() *fakeLakeFlowClient {
	return &fakeLakeFlowClient{annotations: map[string]string{}}
}

func (f *fakeLakeFlowClient) Patch(
	_ context.Context, obj client.Object, patch client.Patch, _ ...client.PatchOption,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.patches++
	rawBytes, err := patch.Data(obj)
	if err != nil {
		return err
	}
	raw := string(rawBytes)
	if raw == "" {
		return nil
	}
	var decoded struct {
		Metadata struct {
			Annotations map[string]*string `json:"annotations"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
		return err
	}
	for k, v := range decoded.Metadata.Annotations {
		if v == nil {
			delete(f.annotations, k)
			continue
		}
		f.annotations[k] = *v
	}
	return nil
}

func (f *fakeLakeFlowClient) migrationAnnotation() (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.annotations[v1alpha1.TriggerMigrationAnnotation]
	return v, ok
}

func scheduleLW(name string) *v1alpha1.LakeFlow {
	lw := &v1alpha1.LakeFlow{}
	lw.Name = name
	lw.Namespace = "default"
	lw.Generation = 2
	lw.Spec.WorkflowTrigger.Schedule.Cron = "0 * * * *"
	return lw
}

func dependencyLW(name string) *v1alpha1.LakeFlow {
	lw := &v1alpha1.LakeFlow{}
	lw.Name = name
	lw.Namespace = "default"
	lw.Generation = 2
	lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: "up", Namespace: "default"}}
	return lw
}

func newCronWorkflow(name string) *argowfv1.CronWorkflow {
	return &argowfv1.CronWorkflow{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			Labels: map[string]string{
				v1alpha1.WorkflowNameLabel: name,
				v1alpha1.ManagedByLabel:    v1alpha1.ManagerByValue,
			},
		},
	}
}

func TestLeaveScheduleModeDeletesCronWorkflowDiscoveredByLabel(t *testing.T) {
	argo := newFakeArgoClient()
	argo.cronWorkflows["legacy-cron"] = newCronWorkflow("legacy-cron")
	r := &reconcilerImpl{resourceManager: argo}

	lw := dependencyLW("legacy-cron")
	// Status lost the reference entirely; only label discovery can find it.
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "legacy-cron"
	clusterLW.Namespace = "default"

	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationSucceeded, outcome.Phase)
	assert.False(t, argo.hasCron("legacy-cron"), "stale CronWorkflow must be deleted even without a status ref")
	assert.Equal(t, "", lw.Status.CronWorkflow)
}

func TestLeaveScheduleModeFindsUnlabelledCronWorkflow(t *testing.T) {
	// A CronWorkflow with missing/stale labels and no status reference must still
	// be removed: the well-known name is probed as a last resort.
	argo := newFakeArgoClient()
	cw := newCronWorkflow("orphan")
	cw.Labels = nil
	argo.cronWorkflows["orphan"] = cw
	r := &reconcilerImpl{resourceManager: argo}

	lw := dependencyLW("orphan")
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "orphan"
	clusterLW.Namespace = "default"

	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationSucceeded, outcome.Phase)
	assert.False(t, argo.hasCron("orphan"), "an unlabelled orphan CronWorkflow must be removed by name probe")
}

func TestLeaveScheduleModeFailsAfterBoundedRetries(t *testing.T) {
	argo := newFakeArgoClient()
	argo.cronWorkflows["stuck-cron"] = newCronWorkflow("stuck-cron")
	argo.deleteErr["stuck-cron"] = errors.New("etcd unavailable")
	lwf := newFakeLakeFlowClient()
	r := &reconcilerImpl{resourceManager: argo, k8Client: lwf}

	lw := dependencyLW("stuck-cron")
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "stuck-cron"
	clusterLW.Namespace = "default"

	// Attempt 1 & 2: still in progress, error propagates so the controller retries.
	for attempt := 1; attempt <= maxTriggerMigrationAttempts-1; attempt++ {
		outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
		require.Error(t, err, "in-progress migration must surface an error to trigger a retry")
		require.NotNil(t, outcome)
		assert.Equal(t, MigrationInProgress, outcome.Phase)
		assert.Equal(t, attempt, outcome.Attempts)
	}

	// The annotation carries the durable counter forward.
	raw, ok := lwf.migrationAnnotation()
	require.True(t, ok)
	persisted, ok := parseMigrationState(raw)
	require.True(t, ok)
	assert.Equal(t, maxTriggerMigrationAttempts-1, persisted.attempts)

	// The controller re-reads the annotation into the object it reconciles.
	lw.Annotations = map[string]string{v1alpha1.TriggerMigrationAnnotation: raw}

	// Attempt 3: the budget is exhausted -> Failed, and NO new resources are made.
	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err, "an exhausted budget is a terminal, reported state, not a retryable error")
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationFailed, outcome.Phase)
	assert.Equal(t, maxTriggerMigrationAttempts, outcome.Attempts)
	assert.Empty(t, argo.creates, "a failed migration must not create new-mode resources")
}

func TestMigrationFailedStaysFailedUntilGenerationChanges(t *testing.T) {
	argo := newFakeArgoClient()
	argo.cronWorkflows["stuck-cron"] = newCronWorkflow("stuck-cron")
	argo.deleteErr["stuck-cron"] = errors.New("etcd unavailable")
	lwf := newFakeLakeFlowClient()
	r := &reconcilerImpl{resourceManager: argo, k8Client: lwf}

	lw := dependencyLW("stuck-cron")
	lw.Annotations = map[string]string{
		v1alpha1.TriggerMigrationAnnotation: "target=dependency,attempts=3,generation=2",
	}
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "stuck-cron"
	clusterLW.Namespace = "default"

	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationFailed, outcome.Phase)
	assert.Empty(t, argo.deletes, "no destructive action once the budget is exhausted")

	// A spec change (generation bump) resets the budget and resumes work.
	lw.Generation = 3
	outcome, err = r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.Error(t, err)
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationInProgress, outcome.Phase)
	assert.Equal(t, 1, outcome.Attempts)
}

func TestMigrationGateBlocksNewModeOnFailure(t *testing.T) {
	blocked, result, err := migrationGate(&MigrationOutcome{Phase: MigrationFailed, Message: "boom"}, nil)
	require.True(t, blocked)
	require.NoError(t, err, "a reported failure must not requeue via error")
	require.NotNil(t, result)
	assert.Equal(t, MigrationFailed, result.Migration.Phase)

	blocked, _, err = migrationGate(&MigrationOutcome{Phase: MigrationInProgress}, errors.New("still going"))
	require.True(t, blocked)
	require.Error(t, err, "in-progress must requeue via error")

	blocked, _, err = migrationGate(&MigrationOutcome{Phase: MigrationSucceeded}, nil)
	require.False(t, blocked, "succeeded migrations fall through to normal reconcile")
	require.NoError(t, err)

	blocked, _, err = migrationGate(nil, nil)
	require.False(t, blocked)
	require.NoError(t, err)
}

func TestEnterScheduleModeAdoptsExistingCronWorkflow(t *testing.T) {
	argo := newFakeArgoClient()
	cw := newCronWorkflow("myflow")
	cw.Spec.Suspend = true
	argo.cronWorkflows["myflow"] = cw
	r := &reconcilerImpl{resourceManager: argo}

	lw := scheduleLW("myflow")
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "myflow"
	clusterLW.Namespace = "default"

	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationSucceeded, outcome.Phase)
	assert.Equal(t, "myflow", lw.Status.CronWorkflow, "existing CronWorkflow must be adopted into status")
	var sawResume bool
	for _, p := range argo.patches {
		if p == `myflow:{"spec":{"suspend":false}}` {
			sawResume = true
		}
	}
	assert.True(t, sawResume, "a leftover suspend from the previous epoch must be cleared on re-entry")
}

func TestEnterScheduleModeHonorsSuspendState(t *testing.T) {
	argo := newFakeArgoClient()
	cw := newCronWorkflow("myflow")
	cw.Spec.Suspend = true
	argo.cronWorkflows["myflow"] = cw
	r := &reconcilerImpl{resourceManager: argo}

	lw := scheduleLW("myflow")
	lw.Spec.State = v1alpha1.ControlStateSuspend
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "myflow"
	clusterLW.Namespace = "default"

	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	require.NotNil(t, outcome)
	assert.Empty(t, argo.patches, "an explicit Suspend state must not be undone by migration")
}

// TestEnterScheduleModeCreatesWhenAbsent verifies that switching back to schedule
// re-establishes scheduling: the first cycle is a no-op at the migration layer
// (nothing exists yet) and the normal path is expected to create the
// CronWorkflow; success is NOT reported until the object actually exists.
func TestEnterScheduleModeCreatesWhenAbsent(t *testing.T) {
	argo := newFakeArgoClient()
	r := &reconcilerImpl{resourceManager: argo}

	lw := scheduleLW("fresh")
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "fresh"
	clusterLW.Namespace = "default"

	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	assert.Nil(t, outcome, "no success may be claimed before the CronWorkflow exists")

	// Simulate the normal reconcile path creating the CronWorkflow.
	argo.cronWorkflows["fresh"] = newCronWorkflow("fresh")
	outcome, err = r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationSucceeded, outcome.Phase)
	assert.Equal(t, "fresh", lw.Status.CronWorkflow)
}

func TestConvergedTriggerProducesNoWrites(t *testing.T) {
	argo := newFakeArgoClient()
	argo.cronWorkflows["steady"] = newCronWorkflow("steady")
	lwf := newFakeLakeFlowClient()
	r := &reconcilerImpl{resourceManager: argo, k8Client: lwf}

	lw := scheduleLW("steady")
	lw.Status.CronWorkflow = "steady"
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "steady"
	clusterLW.Namespace = "default"

	for i := 0; i < 50; i++ {
		outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
		require.NoError(t, err)
		assert.Nil(t, outcome, "a converged trigger must not produce a migration outcome")
	}
	assert.Empty(t, argo.patches)
	assert.Empty(t, argo.deletes)
	assert.Empty(t, argo.creates)
	assert.Empty(t, argo.updates)
	assert.Zero(t, lwf.patches, "steady state must not patch the LakeFlow either")
}

func TestTriggerMigrationDeletesThenCreatesOnSeparateCycles(t *testing.T) {
	// "Leave schedule" must fully remove the old CronWorkflow before the new
	// mode's resources are created, so two trigger modes never coexist.
	argo := newFakeArgoClient()
	argo.cronWorkflows["switch"] = newCronWorkflow("switch")
	r := &reconcilerImpl{resourceManager: argo}

	lw := dependencyLW("switch")
	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = "switch"
	clusterLW.Namespace = "default"
	clusterLW.Status.CronWorkflow = "switch"

	outcome, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
	require.NoError(t, err)
	require.NotNil(t, outcome)
	assert.Equal(t, MigrationSucceeded, outcome.Phase)
	assert.Empty(t, argo.creates, "new-mode resources are created by the normal path on the next step")
	assert.False(t, argo.hasCron("switch"))
}
