package reconciler

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/pkg/adapter"
	"github.com/pzhenzhou/lakeflow-controller/pkg/cloudprofile"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// syntheticLakeFlow builds a LakeFlow with n command tasks. It is the fixture
// for the reconcile-latency budget test (200 tasks / 20 historical templates).
func syntheticLakeFlow(n int) *v1alpha1.LakeFlow {
	lw := &v1alpha1.LakeFlow{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "perf",
			Namespace:  "default",
			Generation: 2,
		},
		Spec: v1alpha1.LakeFlowSpec{},
	}
	lw.Spec.WorkflowTrigger.Schedule.Cron = "0 * * * *"
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("task-%03d", i)
		task := v1alpha1.Task{
			Name:     name,
			Executor: v1alpha1.TaskExecutorBash,
			TaskSpec: v1alpha1.TaskSpec{
				CommandExecutorSpec: &v1alpha1.CommandExecutorSpec{
					Image: "image:tag",
					InlineMode: &v1alpha1.InlineMode{
						Command: []string{"/bin/bash", "-c", "echo hi"},
					},
				},
			},
		}
		if i > 0 {
			task.DependsOn = []string{fmt.Sprintf("task-%03d", i-1)}
		}
		lw.Spec.Tasks = append(lw.Spec.Tasks, task)
	}
	return lw
}

// seedTemplateHistory installs n historical WorkflowTemplates for the LakeFlow
// so a reconcile has to reason over a realistic version backlog.
func seedTemplateHistory(argo *fakeArgoClient, lwName string, n int) {
	for i := 0; i < n; i++ {
		ts := int64(1700000000 + i)
		name := fmt.Sprintf("%s-template-%010d", lwName, ts)
		argo.templates[name] = &argowfv1.WorkflowTemplate{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				Labels: map[string]string{
					v1alpha1.WorkflowNameLabel: lwName,
					v1alpha1.ManagedByLabel:    v1alpha1.ManagerByValue,
				},
			},
		}
	}
}

func percentile(durations []time.Duration, p int) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(durations))
	copy(sorted, durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := (p * len(sorted)) / 100
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// TestReconcileLatencyBudget200Tasks asserts the P95/P99 latency budget at the
// documented scale: 200 tasks and 20 historical templates. The measurement is a
// full Convert (+ reconcile-side bookkeeping), which dominates reconcile cost;
// cluster I/O is faked (in-memory) so this isolates CPU/allocation cost.
func TestReconcileLatencyBudget200Tasks(t *testing.T) {
	profile, err := cloudprofile.Builtin(cloudprofile.ProviderAliyun)
	require.NoError(t, err)

	lw := syntheticLakeFlow(200)
	converter := adapter.NewWorkflowConverter(profile)

	const iterations = 200
	durations := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		start := time.Now()
		_, convErr := converter.Convert(lw, nil)
		durations = append(durations, time.Since(start))
		require.NoError(t, convErr)
	}

	p95 := percentile(durations, 95)
	p99 := percentile(durations, 99)
	t.Logf("200-task conversion: P95=%s P99=%s", p95, p99)
	if p95 > 200*time.Millisecond {
		t.Fatalf("P95 %s exceeds the 200ms budget", p95)
	}
	if p99 > 500*time.Millisecond {
		t.Fatalf("P99 %s exceeds the 500ms budget", p99)
	}
}

// TestTriggerMigrationLatencyWithTemplateBacklog asserts the migration path (the
// label-discovery + GC-relevant list work) stays within the same budget at scale.
func TestTriggerMigrationLatencyWithTemplateBacklog(t *testing.T) {
	argo := newFakeArgoClient()
	seedTemplateHistory(argo, "perf", 20)
	lw := syntheticLakeFlow(200)
	lw.Spec.WorkflowTrigger = v1alpha1.Trigger{}
	lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: "up", Namespace: "default"}}
	r := &reconcilerImpl{resourceManager: argo}

	clusterLW := &v1alpha1.LakeFlow{}
	clusterLW.Name = lw.Name
	clusterLW.Namespace = lw.Namespace

	const iterations = 200
	durations := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		start := time.Now()
		_, err := r.reconcileTriggerMigration(context.Background(), lw, clusterLW)
		durations = append(durations, time.Since(start))
		require.NoError(t, err)
	}

	p95 := percentile(durations, 95)
	p99 := percentile(durations, 99)
	t.Logf("trigger-migration: P95=%s P99=%s", p95, p99)
	if p95 > 200*time.Millisecond {
		t.Fatalf("P95 %s exceeds the 200ms budget", p95)
	}
	if p99 > 500*time.Millisecond {
		t.Fatalf("P99 %s exceeds the 500ms budget", p99)
	}
}
