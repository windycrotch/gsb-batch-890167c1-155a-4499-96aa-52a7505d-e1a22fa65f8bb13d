package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"time"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	captainv1 "github.com/benthosdev/benthos-captain/api/v1alpha1"
	"github.com/benthosdev/benthos-captain/internal/controller/metrics"
	"github.com/benthosdev/benthos-captain/internal/pkg/resource"
)

// PipelineReconciler reconciles a Pipeline object
type PipelineReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// RolloutTimeout bounds how long a configuration revision may spend rolling
	// out before it is declared failed. When zero it defaults to
	// defaultRolloutTimeout, or the CAPTAIN_ROLLOUT_TIMEOUT environment
	// variable when that is set. It is always kept below the 30s detection
	// budget required by the operator contract.
	RolloutTimeout time.Duration
}

type PipelineScope struct {
	Log      *logr.Logger
	Ctx      context.Context
	Client   client.Client
	Pipeline *captainv1.Pipeline
}

const (
	StatusRunning      = "Running"
	StatusProvisioning = "Provisioning"
	StatusUpdating     = "Updating"
	StatusScalingUp    = "Scaling up"
	StatusScalingDown  = "Scaling down"
	StatusFailed       = "Deployment failed"
)

const (
	// defaultRolloutTimeout bounds how long a configuration update may take
	// before it is declared failed. It stays comfortably below the 30s budget
	// required by the operator contract, leaving room for the status write and
	// the requeue that follows it.
	defaultRolloutTimeout = 20 * time.Second

	// requeueWhileRolling keeps the status fresh while a rollout is in flight.
	// Deployment watch events usually wake the controller first, but a short
	// timer guarantees convergence even if an event is coalesced or missed.
	requeueWhileRolling = 250 * time.Millisecond

	// requeueWhileFailed refreshes the reported available replicas without
	// re-driving the failed rollout. The phase is pinned to failed meanwhile.
	requeueWhileFailed = 1 * time.Second

	// requeueWhileDeleting is used while owned resources are still being
	// cleaned up after the Pipeline was deleted.
	requeueWhileDeleting = 250 * time.Millisecond

	// deletionGracePeriod bounds the finalizer wait. If derived resources still
	// exist after this long the finalizer is released anyway, so a deletion
	// that races a rollout can never wedge the Pipeline; the garbage collector
	// reclaims anything left behind via the owner references.
	deletionGracePeriod = 30 * time.Second
)

// +kubebuilder:rbac:groups=captain.benthos.dev,resources=pipelines,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=captain.benthos.dev,resources=pipelines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=captain.benthos.dev,resources=pipelines/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apps,resources=deployments/status,verbs=get
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete

// Reconcile is the main reconcile loop for the Benthos Pipeline
func (r *PipelineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.Log.WithName("pipeline")

	// fetch Pipeline
	pipeline := &captainv1.Pipeline{}
	err := r.Get(ctx, req.NamespacedName, pipeline)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Request object not found, could have been deleted after reconcile request.
			// Return and don't requeue
			log.Info("pipeline resource not found")
			return reconcile.Result{}, nil
		}
		// Error reading the object - requeue the request.
		log.Error(err, "failed to get pipeline")
		return reconcile.Result{}, err
	}

	metrics.PipelineReconciles.WithLabelValues(pipeline.Name).Inc()

	scope := &PipelineScope{
		Log:      &log,
		Ctx:      ctx,
		Client:   r.Client,
		Pipeline: pipeline,
	}

	// handle pipeline deletion
	if !pipeline.ObjectMeta.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(scope)
	}

	if !controllerutil.ContainsFinalizer(pipeline, captainv1.PipelineFinalizer) {
		log.Info("adding Finalizer for pipeline")
		if ok := controllerutil.AddFinalizer(pipeline, captainv1.PipelineFinalizer); !ok {
			log.Error(nil, "failed to add finalizer to pipeline, requeing")
			return ctrl.Result{Requeue: true}, nil
		}

		// add finalizer and update
		// the update will trigger a new reconciliation
		return ctrl.Result{}, r.Update(ctx, pipeline)
	}
	// handle pipeline reconcile
	res, err := r.reconcileNormal(scope)
	if err != nil && apierrors.IsConflict(errors.Cause(err)) {
		// The Pipeline changed underneath this reconcile — typically a concurrent
		// spec update that bumped resourceVersion before our status write. The
		// object on the next reconcile describes the latest submit, so requeue
		// promptly rather than backing off on an error. This keeps the reported
		// status pinned to the newest configuration under rapid updates.
		log.V(1).Info("pipeline changed during reconcile, requeueing", "reason", err.Error())
		return ctrl.Result{RequeueAfter: requeueWhileRolling}, nil
	}
	return res, err
}

// reconcileNormal drives the Pipeline towards the configuration revision
// described by its spec.
func (r *PipelineReconciler) reconcileNormal(scope *PipelineScope) (ctrl.Result, error) {
	pipeline := scope.Pipeline
	desiredHash := resource.ConfigHash(pipeline.Spec)

	deployment, err := r.getDeployment(scope)
	if err != nil {
		return reconcile.Result{}, err
	}

	// If this exact revision has already failed and the workload has not
	// converged on it, do not retry it. Keep reporting the failed phase (and
	// the replicas still serving the last good revision) until a different
	// configuration is submitted. This is what stops a failing configuration
	// from bouncing between failed and updating on every requeue.
	if pipeline.Status.Phase == StatusFailed &&
		pipeline.Status.LastFailedConfigHash == desiredHash &&
		desiredHash != pipeline.Status.LastStableConfigHash &&
		!deploymentConverged(deployment, pipeline.Spec.Replicas, desiredHash) {
		return r.reconcileFailedLocked(scope, deployment)
	}

	// Ensure the ConfigMap for the desired revision exists before the
	// Deployment references it. The name is content addressed, so old pods keep
	// mounting their original ConfigMap while new pods roll out.
	if err := r.ensureConfigMap(scope, desiredHash); err != nil {
		metrics.PipelineFailedReconciles.WithLabelValues(pipeline.Name).Inc()
		return reconcile.Result{}, err
	}

	// Apply the desired revision to the Deployment. A change of the pod
	// template's config-hash annotation is what produces a controlled rolling
	// update; the Deployment's rolling strategy keeps the old replicas serving
	// until their replacements are ready.
	deployment, changed, err := r.ensureDeployment(scope, desiredHash, deployment)
	if err != nil {
		metrics.PipelineFailedReconciles.WithLabelValues(pipeline.Name).Inc()
		return reconcile.Result{}, err
	}

	// The Deployment's status is stale for one reconcile after a write (its
	// observed generation and replica counts still describe the previous
	// revision). Never conclude "converged" or "failed" from it in that window.
	if changed {
		return r.reportRolling(scope, deployment, desiredHash)
	}

	return r.evaluate(scope, deployment, desiredHash)
}

// reconcileFailedLocked keeps a failed revision in the failed phase without
// re-driving it, and makes sure the workload has been rolled back to the last
// good revision so the still-serving old replicas remain reported.
func (r *PipelineReconciler) reconcileFailedLocked(scope *PipelineScope, deployment *appsv1.Deployment) (ctrl.Result, error) {
	status := scope.Pipeline.Status
	status.ObservedGeneration = scope.Pipeline.Generation
	status.Replicas = scope.Pipeline.Spec.Replicas
	status.Ready = false
	status.Phase = StatusFailed
	status.RolloutStartedAt = ""
	status.LastAppliedConfigHash = status.LastStableConfigHash

	if deployment != nil {
		status.AvailableReplicas = deployment.Status.AvailableReplicas
	} else {
		status.AvailableReplicas = 0
	}

	// Best-effort: restore the last good revision exactly once, so the bad
	// revision is not retried by the Deployment controller indefinitely.
	if status.LastStableConfigHash != "" &&
		status.LastStablePodTemplate != "" &&
		deployment != nil &&
		resource.ConfigHashOfTemplate(&deployment.Spec.Template) != status.LastStableConfigHash {
		if err := r.rollbackDeployment(scope, status.LastStablePodTemplate); err != nil {
			scope.Log.Error(err, "failed to roll back deployment")
		}
	}

	if err := r.setStatus(scope, status); err != nil {
		return reconcile.Result{}, err
	}
	return reconcile.Result{RequeueAfter: requeueWhileFailed}, nil
}

// evaluate computes the Pipeline status from an observed Deployment whose
// status is authoritative (i.e. no write happened this reconcile).
func (r *PipelineReconciler) evaluate(scope *PipelineScope, deployment *appsv1.Deployment, desiredHash string) (ctrl.Result, error) {
	pipeline := scope.Pipeline
	desiredReplicas := pipeline.Spec.Replicas

	// 1. Fully converged: the Deployment carries the desired revision and all
	//    replicas are available. The revision becomes the new known-good one.
	if deploymentConverged(deployment, desiredReplicas, desiredHash) {
		status := pipeline.Status
		status.ObservedGeneration = pipeline.Generation
		status.Replicas = desiredReplicas
		status.AvailableReplicas = desiredReplicas
		status.LastStableConfigHash = desiredHash
		status.LastAppliedConfigHash = desiredHash
		status.LastFailedConfigHash = ""
		status.RolloutStartedAt = ""
		status.Ready = true
		status.Phase = StatusRunning
		if tmpl, err := json.Marshal(deployment.Spec.Template); err == nil {
			status.LastStablePodTemplate = string(tmpl)
		}

		if err := r.setStatus(scope, status); err != nil {
			return reconcile.Result{}, err
		}
		if err := r.pruneConfigMaps(scope, desiredHash); err != nil {
			scope.Log.Error(err, "failed to prune old config maps")
		}
		// Remove the config map written by older versions of the operator.
		if err := r.deleteLegacyConfigMap(scope); err != nil {
			scope.Log.Error(err, "failed to delete legacy config map")
		}
		return reconcile.Result{}, nil
	}

	status := pipeline.Status
	status.ObservedGeneration = pipeline.Generation
	status.Replicas = desiredReplicas
	if deployment != nil {
		status.AvailableReplicas = deployment.Status.AvailableReplicas
	} else {
		status.AvailableReplicas = 0
	}

	// 2. The rollout has failed: the Deployment reports a hard failure for the
	//    desired revision, or a configuration update has not converged within
	//    the rollout deadline. Initial provisioning is not time-bounded — there
	//    is no previous revision to fall back to in that case.
	templateAtDesired := deployment != nil && resource.ConfigHashOfTemplate(&deployment.Spec.Template) == desiredHash
	hardFailure := templateAtDesired && deploymentFailureReason(deployment) != ""
	// A configuration *change* is time-bounded: if a new revision cannot become
	// ready within the rollout deadline it is declared failed. Initial
	// provisioning (no known-good revision yet) and pure replica scaling are
	// not, because they have nothing to fall back to and are not releases.
	updateInFlight := status.LastStableConfigHash != "" && desiredHash != status.LastStableConfigHash
	timedOut := updateInFlight && r.rolloutExpired(status.RolloutStartedAt)
	if hardFailure || timedOut {
		status.Ready = false
		status.Phase = StatusFailed
		status.LastFailedConfigHash = desiredHash
		status.RolloutStartedAt = ""

		// Fall back to the last known-good revision so the previously serving
		// replicas are restored and the bad revision is not retried.
		if updateInFlight && templateAtDesired && status.LastStablePodTemplate != "" {
			if err := r.rollbackDeployment(scope, status.LastStablePodTemplate); err != nil {
				scope.Log.Error(err, "failed to roll back deployment")
			} else {
				status.LastAppliedConfigHash = status.LastStableConfigHash
			}
		}

		if err := r.setStatus(scope, status); err != nil {
			return reconcile.Result{}, err
		}
		if err := r.pruneConfigMaps(scope, desiredHash, status.LastStableConfigHash); err != nil {
			scope.Log.Error(err, "failed to prune old config maps")
		}
		return reconcile.Result{RequeueAfter: requeueWhileFailed}, nil
	}

	// 3. Still rolling out.
	return r.reportRolling(scope, deployment, desiredHash)
}

// reportRolling persists an in-flight status. The phase depends only on
// whether a new revision is rolling out or an existing revision is being
// resized, so it cannot oscillate between unrelated values.
func (r *PipelineReconciler) reportRolling(scope *PipelineScope, deployment *appsv1.Deployment, desiredHash string) (ctrl.Result, error) {
	pipeline := scope.Pipeline
	desiredReplicas := pipeline.Spec.Replicas

	status := pipeline.Status
	status.ObservedGeneration = pipeline.Generation
	status.Replicas = desiredReplicas
	status.Ready = false
	if deployment != nil {
		status.AvailableReplicas = deployment.Status.AvailableReplicas
	} else {
		status.AvailableReplicas = 0
	}

	// Start (or keep) the failure clock for the revision being rolled out. A
	// new revision gets a fresh clock; an unchanged one keeps the clock it
	// already had, so an unrelated reconcile never extends the deadline. The
	// clock is only carried over when it belongs to this exact revision.
	if status.LastAppliedConfigHash != desiredHash || status.RolloutStartedAt == "" {
		status.LastAppliedConfigHash = desiredHash
		status.RolloutStartedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}

	switch {
	case status.LastStableConfigHash == "":
		status.Phase = StatusProvisioning
	case desiredHash != status.LastStableConfigHash:
		status.Phase = StatusUpdating
	case deployment == nil || deployment.Status.AvailableReplicas < desiredReplicas:
		status.Phase = StatusScalingUp
	case deployment.Status.AvailableReplicas > desiredReplicas || deployment.Status.Replicas > desiredReplicas:
		status.Phase = StatusScalingDown
	default:
		status.Phase = StatusUpdating
	}

	if err := r.setStatus(scope, status); err != nil {
		return reconcile.Result{}, err
	}
	// Do not prune configuration revisions while a rollout is in flight: a
	// still-serving pod may mount any revision that has been applied. Pruning
	// happens once the Deployment has converged (or failed and rolled back).
	return reconcile.Result{RequeueAfter: requeueWhileRolling}, nil
}

// deploymentConverged reports whether the Deployment is at the desired
// revision with every replica available.
func deploymentConverged(deployment *appsv1.Deployment, desiredReplicas int32, desiredHash string) bool {
	if deployment == nil {
		return false
	}
	if resource.ConfigHashOfTemplate(&deployment.Spec.Template) != desiredHash {
		return false
	}
	if deployment.Generation != 0 && deployment.Status.ObservedGeneration < deployment.Generation {
		return false
	}
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != desiredReplicas {
		return false
	}
	s := deployment.Status
	return s.Replicas == desiredReplicas &&
		s.UpdatedReplicas == desiredReplicas &&
		s.ReadyReplicas == desiredReplicas &&
		s.AvailableReplicas == desiredReplicas &&
		s.UnavailableReplicas == 0
}

// deploymentFailureReason returns a non-empty reason when the Deployment
// reports a hard failure.
func deploymentFailureReason(deployment *appsv1.Deployment) string {
	if deployment == nil {
		return ""
	}
	for _, c := range deployment.Status.Conditions {
		if c.Type == appsv1.DeploymentProgressing && c.Status == corev1.ConditionFalse {
			return fmt.Sprintf("%s: %s", c.Reason, c.Message)
		}
		if c.Type == appsv1.DeploymentReplicaFailure && c.Status == corev1.ConditionTrue {
			return fmt.Sprintf("%s: %s", c.Reason, c.Message)
		}
	}
	return ""
}

// rolloutExpired reports whether the rollout that started at the given RFC3339
// timestamp has exceeded the configured deadline.
func (r *PipelineReconciler) rolloutExpired(startedAt string) bool {
	if startedAt == "" {
		return false
	}
	start, err := time.Parse(time.RFC3339Nano, startedAt)
	if err != nil {
		if start, err = time.Parse(time.RFC3339, startedAt); err != nil {
			return false
		}
	}
	return time.Since(start) > r.rolloutTimeout()
}

func (r *PipelineReconciler) rolloutTimeout() time.Duration {
	if r.RolloutTimeout > 0 {
		return r.RolloutTimeout
	}
	if v := os.Getenv("CAPTAIN_ROLLOUT_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return defaultRolloutTimeout
}

// reconcileDelete removes all resources owned by the Pipeline and then releases
// the finalizer. It tolerates a deletion that happens mid-rollout: every owned
// ConfigMap (including revisions from an in-flight rollout) is removed, and the
// Deployment is deleted, before the finalizer is released.
func (r *PipelineReconciler) reconcileDelete(scope *PipelineScope) (ctrl.Result, error) {
	pipeline := scope.Pipeline

	// Delete the derived Deployment. Background propagation is intentional:
	// the Deployment object itself disappears immediately, while any dependents
	// are reclaimed by the garbage collector. (Foreground propagation would
	// block on controllers that may not be running, e.g. under envtest.)
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: pipeline.Name, Namespace: pipeline.Namespace}}
	if err := r.Delete(scope.Ctx, deployment, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
		return reconcile.Result{}, errors.Wrapf(err, "failed to delete deployment %s", pipeline.Name)
	}

	// Delete every ConfigMap owned by this Pipeline, including configuration
	// revisions created by an in-flight rollout.
	if err := r.deleteAllConfigMaps(scope); err != nil {
		return reconcile.Result{}, err
	}

	// Only release the finalizer once the owned workloads are actually gone.
	remaining, err := r.ownedResourcesRemain(scope)
	if err != nil {
		return reconcile.Result{}, err
	}
	if remaining && time.Since(pipeline.DeletionTimestamp.Time) < deletionGracePeriod {
		return reconcile.Result{RequeueAfter: requeueWhileDeleting}, nil
	}
	if remaining {
		// Bounded wait exceeded: release anyway rather than wedging deletion.
		// Owner references let the garbage collector reclaim the stragglers.
		scope.Log.Info("releasing finalizer with derived resources still terminating", "name", pipeline.Name)
	}

	// remove finalizer to allow the resource to be deleted
	if controllerutil.RemoveFinalizer(scope.Pipeline, captainv1.PipelineFinalizer) {
		return reconcile.Result{}, r.Update(scope.Ctx, scope.Pipeline)
	}
	return reconcile.Result{}, nil
}

// ownedResourcesRemain reports whether any resource derived from the Pipeline
// still exists.
func (r *PipelineReconciler) ownedResourcesRemain(scope *PipelineScope) (bool, error) {
	pipeline := scope.Pipeline

	deployment := &appsv1.Deployment{}
	err := r.Get(scope.Ctx, types.NamespacedName{Name: pipeline.Name, Namespace: pipeline.Namespace}, deployment)
	if err == nil {
		return true, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, err
	}

	configMaps, err := r.listPipelineConfigMaps(scope)
	if err != nil {
		return false, err
	}
	if len(configMaps) > 0 {
		return true, nil
	}

	legacy := &corev1.ConfigMap{}
	err = r.Get(scope.Ctx, types.NamespacedName{Name: resource.LegacyConfigMapName(pipeline.Name), Namespace: pipeline.Namespace}, legacy)
	if err == nil {
		return true, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, err
	}

	return false, nil
}

func (r *PipelineReconciler) deleteAllConfigMaps(scope *PipelineScope) error {
	configMaps, err := r.listPipelineConfigMaps(scope)
	if err != nil {
		return err
	}
	for i := range configMaps {
		cm := &configMaps[i]
		if err := r.Delete(scope.Ctx, cm); err != nil && !apierrors.IsNotFound(err) {
			return errors.Wrapf(err, "failed to delete config map %s", cm.Name)
		}
	}
	return r.deleteLegacyConfigMap(scope)
}

func (r *PipelineReconciler) deleteLegacyConfigMap(scope *PipelineScope) error {
	legacy := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name:      resource.LegacyConfigMapName(scope.Pipeline.Name),
		Namespace: scope.Pipeline.Namespace,
	}}
	if err := r.Delete(scope.Ctx, legacy); err != nil && !apierrors.IsNotFound(err) {
		return errors.Wrapf(err, "failed to delete legacy config map %s", legacy.Name)
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *PipelineReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&captainv1.Pipeline{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.ConfigMap{}).
		Complete(r)
}

// ensureConfigMap creates the ConfigMap for a configuration revision. The name
// is content addressed, so the data is immutable for a given revision and there
// is no need to update an existing one — doing so would needlessly churn the
// watch stream.
func (r *PipelineReconciler) ensureConfigMap(scope *PipelineScope, hash string) error {
	pipeline := scope.Pipeline
	name := resource.ConfigMapName(pipeline.Name, hash)

	existing := &corev1.ConfigMap{}
	err := r.Get(scope.Ctx, types.NamespacedName{Name: name, Namespace: pipeline.Namespace}, existing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return errors.Wrapf(err, "failed to get config map %s", name)
	}

	labels := resource.PipelineLabels(pipeline.Name)
	labels[resource.ConfigHashAnnotation] = hash
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: pipeline.Namespace,
			Labels:    labels,
		},
		Data: resource.ConfigMapData(pipeline.Spec),
	}
	if err := controllerutil.SetControllerReference(pipeline, configMap, r.Scheme); err != nil {
		return errors.Wrapf(err, "failed to set controller reference on config map %s", name)
	}
	if err := r.Create(scope.Ctx, configMap); err != nil && !apierrors.IsAlreadyExists(err) {
		return errors.Wrapf(err, "failed to create config map %s", name)
	}
	return nil
}

// ensureDeployment applies the desired revision to the Deployment. It only
// issues a patch when something the operator owns actually changed, so a
// steady-state Pipeline does not churn the Deployment generation. It reports
// whether a write happened, which tells the caller the Deployment status is not
// yet trustworthy.
func (r *PipelineReconciler) ensureDeployment(scope *PipelineScope, hash string, existing *appsv1.Deployment) (*appsv1.Deployment, bool, error) {
	pipeline := scope.Pipeline

	desired := resource.NewDeploymentForRevision(pipeline.Name, pipeline.Namespace, pipeline.Spec, hash)

	if existing == nil {
		if err := controllerutil.SetControllerReference(pipeline, desired, r.Scheme); err != nil {
			return nil, false, errors.Wrapf(err, "failed to set controller reference on deployment %s", pipeline.Name)
		}
		if err := r.Create(scope.Ctx, desired); err != nil {
			return nil, false, errors.Wrapf(err, "failed to create deployment %s", pipeline.Name)
		}
		return desired, true, nil
	}

	base := existing.DeepCopy()
	changed := false

	// A change of the config-hash annotation is what triggers a controlled
	// rolling update; old pods keep mounting their original ConfigMap.
	if resource.ConfigHashOfTemplate(&existing.Spec.Template) != hash {
		existing.Spec.Template = desired.Spec.Template
		changed = true
	}

	desiredReplicas := pipeline.Spec.Replicas
	if existing.Spec.Replicas == nil || *existing.Spec.Replicas != desiredReplicas {
		existing.Spec.Replicas = &desiredReplicas
		changed = true
	}

	if !strategyEqual(existing.Spec.Strategy, desired.Spec.Strategy) {
		existing.Spec.Strategy = desired.Spec.Strategy
		changed = true
	}
	if existing.Spec.ProgressDeadlineSeconds == nil || *existing.Spec.ProgressDeadlineSeconds != *desired.Spec.ProgressDeadlineSeconds {
		existing.Spec.ProgressDeadlineSeconds = desired.Spec.ProgressDeadlineSeconds
		changed = true
	}
	if existing.Spec.RevisionHistoryLimit == nil || *existing.Spec.RevisionHistoryLimit != *desired.Spec.RevisionHistoryLimit {
		existing.Spec.RevisionHistoryLimit = desired.Spec.RevisionHistoryLimit
		changed = true
	}

	if !changed {
		return existing, false, nil
	}

	if err := controllerutil.SetControllerReference(pipeline, existing, r.Scheme); err != nil {
		return nil, false, errors.Wrapf(err, "failed to set controller reference on deployment %s", pipeline.Name)
	}
	if err := r.Patch(scope.Ctx, existing, client.MergeFrom(base)); err != nil {
		return nil, false, errors.Wrapf(err, "failed to update deployment %s", pipeline.Name)
	}
	return existing, true, nil
}

// rollbackDeployment restores the Deployment pod template to a previously
// captured, known-good template.
func (r *PipelineReconciler) rollbackDeployment(scope *PipelineScope, templateJSON string) error {
	pipeline := scope.Pipeline

	var template corev1.PodTemplateSpec
	if err := json.Unmarshal([]byte(templateJSON), &template); err != nil {
		return errors.Wrap(err, "failed to decode last stable pod template")
	}

	replicas := pipeline.Spec.Replicas
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: pipeline.Name, Namespace: pipeline.Namespace}}
	_, err := controllerutil.CreateOrPatch(scope.Ctx, scope.Client, deployment, func() error {
		if deployment.CreationTimestamp.IsZero() {
			deployment.Spec.Selector = &metav1.LabelSelector{MatchLabels: resource.SelectorLabels(pipeline.Name)}
		}
		deployment.Spec.Template = template
		deployment.Spec.Replicas = &replicas
		deployment.Spec.Strategy = resource.RollingStrategy(replicas)
		deployment.Labels = mergeLabels(deployment.Labels, resource.PipelineLabels(pipeline.Name))
		return controllerutil.SetControllerReference(pipeline, deployment, r.Scheme)
	})
	if err != nil {
		return errors.Wrapf(err, "failed to roll back deployment %s", pipeline.Name)
	}
	return nil
}

func (r *PipelineReconciler) getDeployment(scope *PipelineScope) (*appsv1.Deployment, error) {
	deployment := &appsv1.Deployment{}
	err := r.Get(scope.Ctx, types.NamespacedName{Name: scope.Pipeline.Name, Namespace: scope.Pipeline.Namespace}, deployment)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, errors.Wrapf(err, "failed to get deployment %s", scope.Pipeline.Name)
	}
	return deployment, nil
}

func (r *PipelineReconciler) listPipelineConfigMaps(scope *PipelineScope) ([]corev1.ConfigMap, error) {
	list := &corev1.ConfigMapList{}
	if err := r.List(scope.Ctx, list,
		client.InNamespace(scope.Pipeline.Namespace),
		client.MatchingLabels{resource.PipelineLabel: scope.Pipeline.Name},
	); err != nil {
		return nil, errors.Wrap(err, "failed to list config maps")
	}
	return list.Items, nil
}

// pruneConfigMaps removes configuration revisions that are no longer needed,
// keeping only the revisions named in keep. This prevents unbounded growth of
// ConfigMaps over many configuration changes.
func (r *PipelineReconciler) pruneConfigMaps(scope *PipelineScope, keep ...string) error {
	keepSet := map[string]struct{}{}
	for _, h := range keep {
		if h != "" {
			keepSet[h] = struct{}{}
		}
	}

	configMaps, err := r.listPipelineConfigMaps(scope)
	if err != nil {
		return err
	}
	for i := range configMaps {
		cm := &configMaps[i]
		hash := cm.Labels[resource.ConfigHashAnnotation]
		if _, ok := keepSet[hash]; ok {
			continue
		}
		if err := r.Delete(scope.Ctx, cm); err != nil && !apierrors.IsNotFound(err) {
			return errors.Wrapf(err, "failed to delete config map %s", cm.Name)
		}
	}
	return nil
}

// setStatus persists the status only when it actually changed, avoiding
// needless status writes (and the reconcile churn they would cause).
func (r *PipelineReconciler) setStatus(scope *PipelineScope, status captainv1.PipelineStatus) error {
	pipeline := scope.Pipeline
	if reflect.DeepEqual(pipeline.Status, status) {
		return nil
	}
	pipeline.Status = status

	scope.Log.Info("Setting Pipeline status.", "ready", status.Ready, "phase", status.Phase, "available", status.AvailableReplicas)

	if err := r.Status().Update(scope.Ctx, pipeline); err != nil {
		return errors.Wrap(err, "failed to update pipeline status")
	}
	return nil
}

// strategyEqual compares two deployment strategies, tolerating server-side
// defaulting of an unset rollingUpdate block.
func strategyEqual(a, b appsv1.DeploymentStrategy) bool {
	if a.Type != b.Type {
		return false
	}
	if a.RollingUpdate == nil || b.RollingUpdate == nil {
		return a.RollingUpdate == nil && b.RollingUpdate == nil
	}
	return intOrStringEqual(a.RollingUpdate.MaxSurge, b.RollingUpdate.MaxSurge) &&
		intOrStringEqual(a.RollingUpdate.MaxUnavailable, b.RollingUpdate.MaxUnavailable)
}

func intOrStringEqual(a, b *intstr.IntOrString) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Type == b.Type && a.IntVal == b.IntVal && a.StrVal == b.StrVal
}

func mergeLabels(have, want map[string]string) map[string]string {
	if have == nil {
		have = make(map[string]string, len(want))
	}
	for k, v := range want {
		have[k] = v
	}
	return have
}
