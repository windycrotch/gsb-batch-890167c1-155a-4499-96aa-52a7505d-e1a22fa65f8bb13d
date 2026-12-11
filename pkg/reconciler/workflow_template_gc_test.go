package reconciler

import (
	"context"
	"fmt"
	"testing"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// versionedTemplate builds a template with a realistic 10-digit Unix timestamp
// so adapter.GetTemplateTimestamp parses it (it rejects short numbers).
func versionedTemplate(lwName string, ts int64) *argowfv1.WorkflowTemplate {
	name := fmt.Sprintf("%s-template-%010d", lwName, ts)
	return &argowfv1.WorkflowTemplate{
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

func rerunTemplate(lwName string, ts int64, rerunLabel string) *argowfv1.WorkflowTemplate {
	wt := versionedTemplate(lwName, ts)
	wt.Labels[rerunLabel] = "true"
	return wt
}

func gcLakeFlow(name string) *v1alpha1.LakeFlow {
	return &v1alpha1.LakeFlow{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}
}

func TestWorkflowTemplateGCEvictsOldestBeyondBudget(t *testing.T) {
	argo := newFakeArgoClient()
	lw := gcLakeFlow("wf")
	for _, ts := range []int64{100, 200, 300, 400, 500} {
		wt := versionedTemplate("wf", ts)
		argo.templates[wt.Name] = wt
	}
	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())

	p.workflowTemplateGC(context.Background(), lw)

	// Newest three kept.
	assert.Contains(t, argo.templates, "wf-template-0000000500")
	assert.Contains(t, argo.templates, "wf-template-0000000400")
	assert.Contains(t, argo.templates, "wf-template-0000000300")
	assert.NotContains(t, argo.templates, "wf-template-0000000200")
	assert.NotContains(t, argo.templates, "wf-template-0000000100")
	assert.Len(t, argo.templates, maxWorkflowTemplateCount)
}

func TestWorkflowTemplateGCNeverEvictsRerunTemplates(t *testing.T) {
	argo := newFakeArgoClient()
	lw := gcLakeFlow("wf")
	for _, ts := range []int64{100, 200, 300, 400} {
		wt := versionedTemplate("wf", ts)
		argo.templates[wt.Name] = wt
	}
	// Oldest template of all, but marked as a rerun template: must survive.
	rerun := rerunTemplate("wf", 50, v1alpha1.IsRetryWorkflowLabel)
	argo.templates[rerun.Name] = rerun

	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(context.Background(), lw)

	assert.Contains(t, argo.templates, rerun.Name, "rerun templates must never be evicted")
	assert.Len(t, argo.templates, maxWorkflowTemplateCount+1)
}

func TestWorkflowTemplateGCProtectsReferencedVersion(t *testing.T) {
	argo := newFakeArgoClient()
	lw := gcLakeFlow("wf")
	for _, ts := range []int64{100, 200, 300, 400} {
		wt := versionedTemplate("wf", ts)
		argo.templates[wt.Name] = wt
	}
	// A long-running execution still references the OLDEST template version.
	argo.workflows = []argowfv1.Workflow{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "wf-run-abc",
				Labels: map[string]string{v1alpha1.WorkflowNameLabel: "wf"},
			},
			Spec: argowfv1.WorkflowSpec{
				WorkflowTemplateRef: &argowfv1.WorkflowTemplateRef{Name: "wf-template-0000000100"},
			},
		},
	}

	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(context.Background(), lw)

	assert.Contains(t, argo.templates, "wf-template-0000000100",
		"a version referenced by a live workflow must not be evicted")
	assert.Contains(t, argo.templates, "wf-template-0000000400")
	assert.Contains(t, argo.templates, "wf-template-0000000300")
	// The next-oldest unreferenced version is evicted instead, keeping the
	// retained set at the budget.
	assert.NotContains(t, argo.templates, "wf-template-0000000200")
	assert.Len(t, argo.templates, maxWorkflowTemplateCount)
}

func TestWorkflowTemplateGCSkipsWhenReferencesUnknown(t *testing.T) {
	argo := newFakeArgoClient()
	argo.wtListErr = assert.AnError // first List (the GC candidate list) fails
	lw := gcLakeFlow("wf")
	for _, ts := range []int64{100, 200, 300, 400} {
		wt := versionedTemplate("wf", ts)
		argo.templates[wt.Name] = wt
	}

	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(context.Background(), lw)

	assert.Len(t, argo.templates, 4, "no eviction may happen when the candidate list cannot be read")
}

func TestWorkflowTemplateGCProtectionLookupFailureDeletesNothing(t *testing.T) {
	argo := newFakeArgoClient()
	lw := gcLakeFlow("wf")
	for _, ts := range []int64{100, 200, 300, 400} {
		wt := versionedTemplate("wf", ts)
		argo.templates[wt.Name] = wt
	}
	// Candidate list succeeds, but the Workflow reference lookup fails.
	argo.workflows = nil
	failing := &failingReferenceClient{fakeArgoClient: argo}
	p := newResourceProcessor(failing, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(context.Background(), lw)

	assert.Len(t, argo.templates, 4, "an unresolvable reference set must block eviction entirely")
}

func TestWorkflowTemplateGCStableOrderingIsIdempotent(t *testing.T) {
	argo := newFakeArgoClient()
	lw := gcLakeFlow("wf")
	// Same timestamp for several versions forces the creation-time/name
	// tie-breakers; the retained set must not oscillate across repeated GCs.
	same := int64(300)
	for i := 0; i < 4; i++ {
		wt := versionedTemplate("wf", same)
		wt.Name = fmt.Sprintf("wf-template-%010d-%c", same, 'a'+i)
		argo.templates[wt.Name] = wt
	}
	wtOldest := versionedTemplate("wf", 100)
	argo.templates[wtOldest.Name] = wtOldest

	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(context.Background(), lw)
	first := templateNames(argo.templates)

	p.workflowTemplateGC(context.Background(), lw)
	second := templateNames(argo.templates)

	assert.Equal(t, first, second, "repeated GC passes must converge on the same retained set")
	assert.Len(t, second, maxWorkflowTemplateCount)
}

func templateNames(m map[string]*argowfv1.WorkflowTemplate) []string {
	names := make([]string, 0, len(m))
	for k := range m {
		names = append(names, k)
	}
	// deterministic order for comparison
	for i := 0; i < len(names); i++ {
		for j := i + 1; j < len(names); j++ {
			if names[j] < names[i] {
				names[i], names[j] = names[j], names[i]
			}
		}
	}
	return names
}

// failingReferenceClient fails only the Workflow list used to compute the
// protected reference set, leaving the candidate template list intact. It also
// overrides List for template candidates explicitly so the two paths diverge.
type failingReferenceClient struct {
	*fakeArgoClient
}

func (f *failingReferenceClient) List(
	ctx context.Context, namespace string, obj client.ObjectList, opts ...client.ListOption,
) error {
	if _, ok := obj.(*argowfv1.WorkflowList); ok {
		return assert.AnError
	}
	return f.fakeArgoClient.List(ctx, namespace, obj, opts...)
}

// TestWorkflowTemplateGCDoesNotProtectCompletedWorkflows ensures only running
// executions pin their template version. A completed workflow must not keep an
// old version alive forever, or the history backlog could exceed the budget.
func TestWorkflowTemplateGCDoesNotProtectCompletedWorkflows(t *testing.T) {
	argo := newFakeArgoClient()
	lw := gcLakeFlow("wf")
	for _, ts := range []int64{100, 200, 300, 400} {
		wt := versionedTemplate("wf", ts)
		argo.templates[wt.Name] = wt
	}
	// A finished execution references the OLDEST version; it must NOT be retained.
	argo.workflows = []argowfv1.Workflow{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "wf-run-done",
				Labels: map[string]string{v1alpha1.WorkflowNameLabel: "wf"},
			},
			Spec: argowfv1.WorkflowSpec{
				WorkflowTemplateRef: &argowfv1.WorkflowTemplateRef{Name: "wf-template-0000000100"},
			},
			Status: argowfv1.WorkflowStatus{Phase: argowfv1.WorkflowSucceeded},
		},
	}

	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(context.Background(), lw)

	assert.NotContains(t, argo.templates, "wf-template-0000000100",
		"a completed workflow must not pin its old template version")
	assert.Len(t, argo.templates, maxWorkflowTemplateCount)
}
