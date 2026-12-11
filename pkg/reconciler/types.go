package reconciler

import (
	"context"
	"fmt"

	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/pkg/common"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	logger                = common.GetSharedLogger().WithName("workflow-reconciler")
	systemManagedPrefixes = []string{
		"controller-uid",
		"job-name",
		"workflows.argoproj.io/",
	}
)

// ReconcileAction represents the action taken during reconciliation
type ReconcileAction string

// ResourceAction represents the action taken on a specific resource
type ResourceAction string

const (
	ResourceActionCreated ResourceAction = "Created"
	ResourceActionUpdated ResourceAction = "Updated"
)

const (
	// ReconcileActionCreated indicates resources were created
	ReconcileActionCreated ReconcileAction = "Created"
	// ReconcileActionUpdated indicates resources were updated
	ReconcileActionUpdated ReconcileAction = "Updated"
	// ReconcileActionNoChange indicates no changes were needed
	ReconcileActionNoChange ReconcileAction = "NoChange"
	// ReconcileActionError indicates an error occurred during reconciliation
	ReconcileActionError ReconcileAction = "Error"
)

// ArgoResourceProcess is a function type for processing Argo resources
type ArgoResourceProcess func(ctx context.Context, lw *v1alpha1.LakeFlow, resource client.Object) (*ReconcileResult, error)

// MigrationPhase describes the state of an in-flight trigger-type migration.
type MigrationPhase string

const (
	// MigrationInProgress means the migration is being reconciled and may retry.
	MigrationInProgress MigrationPhase = "InProgress"
	// MigrationSucceeded means the target trigger's resources are in place and
	// the previous trigger's resources are gone.
	MigrationSucceeded MigrationPhase = "Succeeded"
	// MigrationFailed means the bounded retry budget was exhausted. It is a
	// terminal state for the current spec generation: the operator reports the
	// failure instead of silently claiming success, and does not keep retrying
	// until the spec (generation) or the migration annotation changes.
	MigrationFailed MigrationPhase = "Failed"
)

// MigrationOutcome is the trigger-migration state carried out of the reconciler
// so the status manager can surface it as a condition.
type MigrationOutcome struct {
	Phase    MigrationPhase
	Target   string
	Attempts int
	Message  string
}

// ReconcileResult contains the result of a reconciliation operation
type ReconcileResult struct {
	Action        ReconcileAction
	Message       string
	ResourceNames map[string]string // resource type -> resource name
	Error         error
	Migration     *MigrationOutcome
}

// errorResult builds a ReconcileResult for a failed reconciliation. The message
// is formatted from format/args (callers keep their existing wording, including
// any "%v" of err), and err is stored verbatim in the Error field.
func errorResult(err error, format string, args ...any) *ReconcileResult {
	return &ReconcileResult{
		Action:  ReconcileActionError,
		Message: fmt.Sprintf(format, args...),
		Error:   err,
	}
}

// NewErrorResult builds a ReconcileResult for a failed reconciliation from err
// alone, using err's message. It lets callers outside this package report an
// error outcome without depending on the ReconcileResult struct layout.
func NewErrorResult(err error) *ReconcileResult {
	return errorResult(err, "%v", err)
}
