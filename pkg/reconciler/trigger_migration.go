package reconciler

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// maxTriggerMigrationAttempts bounds how many reconcile attempts a trigger-type
// migration may take before it is reported as Failed instead of being retried
// forever. A single transient error must never leave the workflow stuck in the
// old trigger mode, so the budget is small but strictly greater than one.
const maxTriggerMigrationAttempts = 3

// migrationState is the durable, annotation-backed record of an in-flight
// trigger migration. Keeping it on the LakeFlow (rather than in memory) means
// the retry budget survives controller restarts and informer cache churn.
type migrationState struct {
	// target is the trigger class being migrated to ("schedule", "dependency",
	// "immediate").
	target string
	// attempts is the number of failed migration attempts so far.
	attempts int
	// generation is the LakeFlow generation the attempts were recorded against.
	// A new generation resets the budget, so a spec change is never permanently
	// stuck behind an exhausted budget.
	generation int64
}

func (s migrationState) String() string {
	return fmt.Sprintf("target=%s,attempts=%d,generation=%d", s.target, s.attempts, s.generation)
}

// parseMigrationState decodes the operator-owned migration annotation. A
// malformed value is treated as absent so a corrupted annotation cannot wedge
// reconciliation.
func parseMigrationState(raw string) (migrationState, bool) {
	if raw == "" {
		return migrationState{}, false
	}
	var state migrationState
	for _, part := range strings.Split(raw, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			return migrationState{}, false
		}
		switch kv[0] {
		case "target":
			state.target = kv[1]
		case "attempts":
			n, err := strconv.Atoi(kv[1])
			if err != nil || n < 0 {
				return migrationState{}, false
			}
			state.attempts = n
		case "generation":
			n, err := strconv.ParseInt(kv[1], 10, 64)
			if err != nil || n < 0 {
				return migrationState{}, false
			}
			state.generation = n
		default:
			return migrationState{}, false
		}
	}
	if state.target == "" {
		return migrationState{}, false
	}
	return state, true
}

// patchMigrationState writes (state != nil) or clears (state == nil) the
// durable migration annotation. It uses a merge patch so concurrent spec/status
// writers are never clobbered, and treats the write as best-effort: losing it
// only costs an extra retry, it cannot strand the workflow. The in-memory object
// is kept in sync so repeated attempts within the same process observe the
// updated counter without waiting for an informer round-trip.
func (r *reconcilerImpl) patchMigrationState(ctx context.Context, lw *v1alpha1.LakeFlow, state *migrationState) {
	if state == nil {
		delete(lw.Annotations, v1alpha1.TriggerMigrationAnnotation)
	} else {
		if lw.Annotations == nil {
			lw.Annotations = make(map[string]string)
		}
		lw.Annotations[v1alpha1.TriggerMigrationAnnotation] = state.String()
	}
	if r.k8Client == nil {
		return
	}
	var patch string
	if state == nil {
		patch = fmt.Sprintf(`{"metadata":{"annotations":{%q:null}}}`, v1alpha1.TriggerMigrationAnnotation)
	} else {
		patch = fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`,
			v1alpha1.TriggerMigrationAnnotation, state.String())
	}
	obj := &v1alpha1.LakeFlow{}
	obj.Name = lw.Name
	obj.Namespace = lw.Namespace
	err := r.k8Client.Patch(ctx, obj, client.RawPatch(types.MergePatchType, []byte(patch)))
	if err != nil && !errors.IsNotFound(err) {
		logger.Error(err, "Failed to persist trigger migration state",
			"lakeflow", lw.Name, "namespace", lw.Namespace)
	}
}

// reconcileTriggerMigration drives the trigger-type switch to completion before
// any resource for the new trigger mode is created. Running it first guarantees
// the two trigger modes can never coexist: while a stale scheduled trigger is
// still present (or its removal is failing) the new-mode resources are not
// created, and once it is gone the new resources are built on the next cycle.
//
// It returns a non-nil outcome only when a migration was actually observed or
// is in progress, so a converged workflow produces no condition churn and no
// writes.
func (r *reconcilerImpl) reconcileTriggerMigration(
	ctx context.Context, lw *v1alpha1.LakeFlow, clusterLW *v1alpha1.LakeFlow,
) (*MigrationOutcome, error) {
	target := determineTriggerClass(lw.Spec.WorkflowTrigger)

	var state migrationState
	hasState := false
	if lw.Annotations != nil {
		state, hasState = parseMigrationState(lw.Annotations[v1alpha1.TriggerMigrationAnnotation])
	}
	if hasState && state.generation != lw.Generation {
		// The spec changed again: the previous attempt budget no longer applies.
		// Zero the counters too, otherwise a stale exhausted count would be
		// carried forward and immediately re-trip the failure threshold.
		if state.attempts >= maxTriggerMigrationAttempts {
			// Clear the exhausted record so the new generation starts clean and
			// the Failed condition is not re-derived from stale state.
			r.patchMigrationState(ctx, lw, nil)
		}
		state = migrationState{}
		hasState = false
	}
	if hasState && state.attempts >= maxTriggerMigrationAttempts {
		// Budget exhausted for this generation. Do not perform any destructive or
		// creative action, and report the failure explicitly instead of silently
		// claiming success.
		return &MigrationOutcome{
			Phase:    MigrationFailed,
			Target:   string(target),
			Attempts: state.attempts,
			Message: fmt.Sprintf("trigger migration to %q failed after %d attempts; "+
				"last target was %q. Fix the underlying error and update the spec to retry",
				target, state.attempts, state.target),
		}, nil
	}

	var outcome *MigrationOutcome
	var err error
	if target == triggerClassSchedule {
		outcome, err = r.enterScheduleMode(ctx, lw, hasState)
	} else {
		outcome, err = r.leaveScheduleMode(ctx, lw, clusterLW, hasState, target)
	}
	if err == nil {
		return outcome, nil
	}

	// A failed attempt is recorded on the object so the bounded budget is durable
	// across restarts. Both directions share this accounting.
	attempts := state.attempts + 1
	r.patchMigrationState(ctx, lw, &migrationState{
		target: string(target), attempts: attempts, generation: lw.Generation,
	})
	if attempts >= maxTriggerMigrationAttempts {
		// Terminal: report Failure without returning the error, so the controller
		// stops retrying and the failure is visible in status instead of looking
		// like an unending transient hiccup.
		return &MigrationOutcome{
			Phase:    MigrationFailed,
			Target:   string(target),
			Attempts: attempts,
			Message: fmt.Sprintf("trigger migration to %q failed after %d attempts: %v",
				target, attempts, err),
		}, nil
	}
	return &MigrationOutcome{
		Phase:    MigrationInProgress,
		Target:   string(target),
		Attempts: attempts,
		Message: fmt.Sprintf("trigger migration to %q attempt %d/%d failed: %v",
			target, attempts, maxTriggerMigrationAttempts, err),
	}, err
}

// enterScheduleMode makes sure a scheduled workflow actually schedules again.
// Beyond creating the CronWorkflow (handled by the normal reconcile path), it
// adopts an already-existing CronWorkflow into status so it becomes observable
// and controllable, and clears a stale suspend flag left over from an earlier
// epoch (unless the user explicitly asked for Suspend/Stopped/Terminated).
func (r *reconcilerImpl) enterScheduleMode(
	ctx context.Context, lw *v1alpha1.LakeFlow, migrating bool,
) (*MigrationOutcome, error) {
	cron := &argowfv1.CronWorkflow{}
	getErr := r.resourceManager.Get(ctx, lw.Name, lw.Namespace, cron)
	if getErr != nil {
		if !errors.IsNotFound(getErr) {
			return nil, fmt.Errorf("failed to inspect CronWorkflow %s during trigger migration: %w", lw.Name, getErr)
		}
		// Nothing to adopt: fall through so the normal reconcile path creates a
		// fresh CronWorkflow. Success is only reported once it actually exists and
		// is adopted (next cycle), never before creation has happened.
		if migrating {
			r.patchMigrationState(ctx, lw, nil)
		}
		return nil, nil
	}

	adopted := false
	if lw.Status.CronWorkflow != lw.Name {
		lw.Status.CronWorkflow = lw.Name
		adopted = true
	}
	if lw.Status.WorkflowName != "" {
		lw.Status.WorkflowName = ""
		adopted = true
	}

	resumed := false
	if cron.Spec.Suspend && scheduleShouldBeActive(lw) {
		patch := []byte(`{"spec":{"suspend":false}}`)
		if err := r.resourceManager.Patch(ctx, cron.Name, lw.Namespace,
			&argowfv1.CronWorkflow{}, patch, types.MergePatchType); err != nil {
			if !errors.IsNotFound(err) {
				return nil, fmt.Errorf("failed to resume CronWorkflow %s during trigger migration: %w", cron.Name, err)
			}
		} else {
			resumed = true
		}
	}

	if migrating {
		r.patchMigrationState(ctx, lw, nil)
	}
	if adopted || resumed || migrating {
		return &MigrationOutcome{
			Phase:   MigrationSucceeded,
			Target:  string(triggerClassSchedule),
			Message: fmt.Sprintf("entered schedule mode; CronWorkflow %s adopted (resumed=%t)", lw.Name, resumed),
		}, nil
	}
	return nil, nil
}

// leaveScheduleMode removes every CronWorkflow that belongs to this LakeFlow,
// whether or not status still tracks it. Discovering by label is what fixes the
// "old schedule keeps firing after switching to dependency" symptom: a lost or
// stale status reference can no longer orphan a live CronWorkflow.
func (r *reconcilerImpl) leaveScheduleMode(
	ctx context.Context, lw *v1alpha1.LakeFlow, clusterLW *v1alpha1.LakeFlow,
	hasState bool, target workflowTriggerClass,
) (*MigrationOutcome, error) {
	names := r.obsoleteCronWorkflowNames(ctx, lw, clusterLW)
	if len(names) == 0 {
		if hasState {
			r.patchMigrationState(ctx, lw, nil)
			return &MigrationOutcome{
				Phase:   MigrationSucceeded,
				Target:  string(target),
				Message: "left schedule mode; no scheduled resources remain",
			}, nil
		}
		return nil, nil
	}

	var firstErr error
	for _, name := range names {
		if err := r.deleteCronWorkflow(ctx, lw, name); err != nil {
			if errors.IsNotFound(err) {
				continue
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		logger.Info("Deleted obsolete CronWorkflow during trigger migration",
			"cronWorkflow", name, "lakeflow", lw.Name, "newTriggerClass", target)
	}

	if firstErr != nil {
		// Return the error; reconcileTriggerMigration records the attempt and
		// decides between InProgress (retry) and Failed (budget exhausted).
		return nil, fmt.Errorf("failed to remove obsolete CronWorkflow for %q: %w", target, firstErr)
	}

	// The scheduled trigger is gone; make the status reflect that immediately so
	// control-state handling never targets a deleted CronWorkflow.
	lw.Status.CronWorkflow = ""
	if hasState {
		r.patchMigrationState(ctx, lw, nil)
	}
	return &MigrationOutcome{
		Phase:   MigrationSucceeded,
		Target:  string(target),
		Message: fmt.Sprintf("left schedule mode; removed %d obsolete CronWorkflow(s)", len(names)),
	}, nil
}

// obsoleteCronWorkflowNames returns the names of all CronWorkflows owned by this
// LakeFlow, combining the status reference with a label-based discovery pass.
func (r *reconcilerImpl) obsoleteCronWorkflowNames(
	ctx context.Context, lw *v1alpha1.LakeFlow, clusterLW *v1alpha1.LakeFlow,
) []string {
	seen := make(map[string]struct{})
	var names []string
	add := func(name string) {
		if name == "" {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}

	if clusterLW != nil {
		add(clusterLW.Status.CronWorkflow)
	}
	// The reconciled object's status is the freshest view when the cluster copy
	// is unavailable (e.g. the tracked template was deleted and Process fell back
	// to the create path with no existingLW).
	add(lw.Status.CronWorkflow)

	list := &argowfv1.CronWorkflowList{}
	listErr := r.resourceManager.List(ctx, lw.Namespace, list, client.MatchingLabels{
		v1alpha1.WorkflowNameLabel: lw.Name,
		v1alpha1.ManagedByLabel:    v1alpha1.ManagerByValue,
	})
	if listErr != nil {
		// Discovery is best-effort: the status reference (if any) still applies.
		logger.V(1).Info("Failed to list CronWorkflows for trigger migration",
			"lakeflow", lw.Name, "namespace", lw.Namespace, "error", listErr.Error())
	} else {
		for i := range list.Items {
			add(list.Items[i].Name)
		}
	}

	// The CronWorkflow for a LakeFlow is always named after the LakeFlow. When
	// neither status nor label discovery surfaced it, probe that well-known name
	// so a CronWorkflow with missing/stale labels cannot be orphaned into firing
	// on the old schedule. This is a read; it only runs when nothing was found.
	if len(names) == 0 {
		probe := &argowfv1.CronWorkflow{}
		if getErr := r.resourceManager.Get(ctx, lw.Name, lw.Namespace, probe); getErr == nil {
			add(probe.Name)
		}
	}
	return names
}

// deleteCronWorkflow removes one CronWorkflow. If the delete fails, it suspends
// the CronWorkflow first so a stale schedule cannot keep spawning runs while the
// migration retries.
func (r *reconcilerImpl) deleteCronWorkflow(ctx context.Context, lw *v1alpha1.LakeFlow, name string) error {
	cron := &argowfv1.CronWorkflow{}
	if err := r.resourceManager.Delete(ctx, name, lw.Namespace, cron); err != nil {
		if errors.IsNotFound(err) {
			return err
		}
		suspend := []byte(`{"spec":{"suspend":true}}`)
		if suspendErr := r.resourceManager.Patch(ctx, name, lw.Namespace,
			&argowfv1.CronWorkflow{}, suspend, types.MergePatchType); suspendErr != nil &&
			!errors.IsNotFound(suspendErr) {
			logger.Error(suspendErr, "Failed to suspend obsolete CronWorkflow after delete failure",
				"cronWorkflow", name, "lakeflow", lw.Name)
		}
		return err
	}
	return nil
}

// scheduleShouldBeActive reports whether the desired control state permits the
// CronWorkflow to schedule. Suspend/Stopped/Terminated intentionally keep it
// suspended, so migration must not undo those.
func scheduleShouldBeActive(lw *v1alpha1.LakeFlow) bool {
	switch lw.Spec.State {
	case "", v1alpha1.ControlStateActive:
		return true
	default:
		return false
	}
}
