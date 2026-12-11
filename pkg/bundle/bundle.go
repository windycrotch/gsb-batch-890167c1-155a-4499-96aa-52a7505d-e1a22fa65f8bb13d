/*
Copyright 2021 The cert-manager Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package bundle

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	trustapi "github.com/cert-manager/trust-manager/pkg/apis/trust/v1alpha1"
	"github.com/cert-manager/trust-manager/pkg/bundle/controller"
	"github.com/cert-manager/trust-manager/pkg/bundle/internal/source"
	"github.com/cert-manager/trust-manager/pkg/bundle/internal/ssa_client"
	"github.com/cert-manager/trust-manager/pkg/bundle/internal/target"
)

// bundleFinalizer is the finalizer added to Bundle resources. It ensures that
// all target resources owned by a Bundle are explicitly cleaned up by the
// controller before the Bundle object is removed from the API. This makes
// Bundle deletion converge even when garbage collection of owner references
// is unavailable or delayed.
const bundleFinalizer = "trust.cert-manager.io/target-cleanup"

// targetApplyConcurrency bounds how many target resources are applied
// concurrently during a single reconcile. This keeps the reconcile latency
// within budget for clusters with many target namespaces.
const targetApplyConcurrency = 16

// stripedLocks is a fixed set of mutexes, selected by hashing a key. It
// provides cheap per-key mutual exclusion without unbounded memory growth.
type stripedLocks struct {
	locks [64]sync.Mutex
}

// Lock locks the mutex assigned to the given key and returns the unlock
// function.
func (s *stripedLocks) Lock(key string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	m := &s.locks[uint(h.Sum32())%uint(len(s.locks))]
	m.Lock()
	return m.Unlock
}

// bundle is a controller-runtime controller. Implements the actual controller
// logic by reconciling over Bundles.
type bundle struct {
	// a cache-backed Kubernetes client
	client client.Client

	// recorder is used for create Kubernetes Events for reconciled Bundles.
	recorder events.EventRecorder

	// clock returns time which can be overwritten for testing.
	clock clock.Clock

	// Options holds options for the Bundle controller.
	controller.Options

	bundleBuilder *source.BundleBuilder

	targetReconciler *target.Reconciler

	// reconcileLocks serializes reconciles for the same Bundle, so that
	// concurrently triggered reconciles cannot interleave reading sources and
	// writing targets. This guarantees the last reconcile to run observes the
	// latest source state, and stale source data can never overwrite newer
	// target data.
	reconcileLocks stripedLocks
}

// Reconcile is the top level function for reconciling over synced Bundles.
// Reconcile will be called whenever a Bundle event happens, or whenever any
// related resource event to that bundle occurs.
func (b *bundle) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	statusPatch, resultErr := b.reconcileBundle(ctx, req)
	if statusPatch != nil {
		con, patch, err := ssa_client.GenerateBundleStatusPatch(req.Name, statusPatch)
		if err != nil {
			err = fmt.Errorf("failed to generate bundle status patch: %w", err)
			return ctrl.Result{}, utilerrors.NewAggregate([]error{resultErr, err})
		}

		if err := b.client.Status().Patch(ctx, con, patch, ssa_client.FieldManager, client.ForceOwnership); err != nil {
			err = fmt.Errorf("failed to apply bundle status patch: %w", err)
			return ctrl.Result{}, utilerrors.NewAggregate([]error{resultErr, err})
		}
	}

	return ctrl.Result{}, resultErr
}

func (b *bundle) reconcileBundle(ctx context.Context, req ctrl.Request) (statusPatch *trustapi.BundleStatus, returnedErr error) {
	log := logf.FromContext(ctx).WithValues("bundle", req.NamespacedName.Name)
	ctx = logf.IntoContext(ctx, log)
	log.V(2).Info("syncing bundle")

	// Serialize reconciles for the same Bundle. When reconciles are triggered
	// concurrently (e.g. by a source update and a namespace update at the same
	// time), this guarantees the reconcile that writes targets last has also
	// read the latest source state, so stale source data can never overwrite
	// newer target data.
	unlock := b.reconcileLocks.Lock(req.Name)
	defer unlock()

	var bundle trustapi.Bundle
	err := b.client.Get(ctx, req.NamespacedName, &bundle)
	if apierrors.IsNotFound(err) {
		log.V(2).Info("bundle no longer exists, cleaning up any leftover targets")
		// The Bundle is gone, but target resources may still exist - e.g. when
		// the Bundle was deleted before the finalizer could be added, or when
		// the finalizer was removed externally. Best-effort cleanup of any
		// targets still carrying this Bundle's label, so no stale targets are
		// left behind. Targets of a different Bundle are never touched since
		// the label value is the Bundle name.
		if err := b.cleanupBundleTargets(ctx, req.Name, nil); err != nil {
			log.Error(err, "failed to cleanup leftover targets of deleted bundle")
			return nil, fmt.Errorf("failed to cleanup leftover targets of deleted bundle %q: %w", req.Name, err)
		}
		return nil, nil //nolint:nilnil
	}

	if err != nil {
		log.Error(err, "failed to get bundle")
		return nil, fmt.Errorf("failed to get %q: %s", req.NamespacedName, err)
	}

	// If the Bundle is being deleted, remove all of its target resources and
	// then remove the finalizer, allowing the Bundle to be deleted.
	if bundle.DeletionTimestamp != nil {
		if controllerutil.ContainsFinalizer(&bundle, bundleFinalizer) {
			if err := b.cleanupBundleTargets(ctx, bundle.Name, &bundle); err != nil {
				log.Error(err, "failed to cleanup targets of deleted bundle")
				b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, "TargetCleanupFailed", "SyncFailed", "Failed to cleanup targets of deleted Bundle: %s", err)
				return nil, fmt.Errorf("failed to cleanup targets of deleted bundle %q: %w", bundle.Name, err)
			}

			controllerutil.RemoveFinalizer(&bundle, bundleFinalizer)
			if err := b.client.Update(ctx, &bundle); err != nil {
				return nil, fmt.Errorf("failed to remove finalizer from bundle %q: %w", bundle.Name, err)
			}

			log.V(2).Info("cleaned up targets and removed finalizer for deleted bundle")
		}

		return nil, nil //nolint:nilnil
	}

	// Ensure the finalizer is present, so target resources are always cleaned
	// up when the Bundle is deleted - even when garbage collection of owner
	// references is unavailable or delayed. Only the finalizers are modified,
	// which is authorized against the bundles/finalizers subresource.
	if !controllerutil.ContainsFinalizer(&bundle, bundleFinalizer) {
		controllerutil.AddFinalizer(&bundle, bundleFinalizer)
		if err := b.client.Update(ctx, &bundle); err != nil {
			return nil, fmt.Errorf("failed to add finalizer to bundle %q: %w", bundle.Name, err)
		}
	}

	// Initialize patch with current status field values, except conditions.
	// This is done to ensure information is not lost in patch if exiting early.
	statusPatch = &trustapi.BundleStatus{
		DefaultCAPackageVersion: bundle.Status.DefaultCAPackageVersion,
	}
	resolvedBundle, err := b.bundleBuilder.BuildBundle(ctx, bundle.Spec.Sources)

	if err != nil {
		var reason, message string

		switch {
		case errors.As(err, &source.NotFoundError{}):
			reason = "SourceNotFound"
			message = "bundle source was not found"
		default:
			reason = "SourceBuildError"
			message = "failed to build bundle sources"
			returnedErr = fmt.Errorf("%s: %w", message, err)
		}

		log.Error(err, message)

		errMsg := fmt.Sprintf("%s: %s", strings.ToUpper(message[:1])+message[1:], err)
		b.setBundleCondition(
			bundle.Status.Conditions,
			&statusPatch.Conditions,
			metav1.Condition{
				Type:               trustapi.BundleConditionSynced,
				Status:             metav1.ConditionFalse,
				Reason:             reason,
				Message:            errMsg,
				ObservedGeneration: bundle.Generation,
			},
		)
		b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, reason, "SyncFailed", errMsg)

		return statusPatch, returnedErr
	}

	// Detect if we have a bundle with Secret targets but the feature is disabled.
	if !b.Options.SecretTargetsEnabled && bundle.Spec.Target.Secret != nil {

		log.Error(err, "bundle has Secret targets but the feature is disabled")
		b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, "SecretTargetsDisabled", "SyncFailed", "Bundle has Secret targets but the feature is disabled")

		b.setBundleCondition(
			bundle.Status.Conditions,
			&statusPatch.Conditions,
			metav1.Condition{
				Type:               trustapi.BundleConditionSynced,
				Status:             metav1.ConditionFalse,
				Reason:             "SecretTargetsDisabled",
				Message:            "Bundle has Secret targets but the feature is disabled",
				ObservedGeneration: bundle.Generation,
			},
		)

		return statusPatch, nil
	}

	targetResources := map[target.Resource]struct{}{}

	namespaceSelector, err := b.bundleTargetNamespaceSelector(bundle.Spec.Target)
	if err != nil {
		b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, "NamespaceSelectorError", "SyncFailed", "Failed to build namespace match labels selector: %s", err)
		return nil, fmt.Errorf("failed to build NamespaceSelector: %w", err)
	}

	// Find all desired targetResources.
	{
		var namespaceList corev1.NamespaceList
		if err := b.client.List(ctx, &namespaceList, &client.ListOptions{
			LabelSelector: namespaceSelector,
		}); err != nil {
			log.Error(err, "failed to list namespaces")
			b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, "NamespaceListError", "SyncFailed", "Failed to list namespaces: %s", err)
			return nil, fmt.Errorf("failed to list Namespaces: %w", err)
		}
		for _, namespace := range namespaceList.Items {
			namespaceLog := log.WithValues("namespace", namespace.Name)

			// Don't reconcile target for Namespaces that are being terminated.
			if namespace.Status.Phase == corev1.NamespaceTerminating {
				namespaceLog.V(2).WithValues("phase", corev1.NamespaceTerminating).Info("skipping sync for namespace as it is terminating")
				continue
			}

			// If TargetNamespaces is not empty, don't reconcile target for Namespaces that are out of this list
			if len(b.Options.TargetNamespaces) > 0 {
				if !slices.Contains(b.Options.TargetNamespaces, namespace.Name) {
					continue
				}
			}

			namespacedName := types.NamespacedName{
				Name:      bundle.Name,
				Namespace: namespace.Name,
			}

			if bundle.Spec.Target.Secret != nil {
				targetResources[target.Resource{Kind: target.KindSecret, NamespacedName: namespacedName}] = struct{}{}
			}
			if bundle.Spec.Target.ConfigMap != nil {
				targetResources[target.Resource{Kind: target.KindConfigMap, NamespacedName: namespacedName}] = struct{}{}
			}
		}
	}

	// Find all old existing target resources.
	targetKinds := []target.Kind{target.KindConfigMap}
	if b.Options.SecretTargetsEnabled {
		targetKinds = append(targetKinds, target.KindSecret)
	}

	// cleanupErrs aggregates target cleanup failures. Cleanup failures must
	// not block syncing desired targets, but they must not be silently dropped
	// either: they are surfaced at the end of the reconcile so it is retried
	// and the set of targets converges to exactly the desired one.
	var cleanupErrs []error

	for _, kind := range targetKinds {
		targetList := &metav1.PartialObjectMetadataList{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "v1",
				Kind:       string(kind),
			},
		}
		err := b.targetReconciler.Cache.List(ctx, targetList, &client.ListOptions{
			LabelSelector: labels.SelectorFromSet(map[string]string{
				trustapi.BundleLabelKey: bundle.Name,
			}),
		})
		if err != nil {
			log.Error(err, "failed to list targets", "kind", kind)
			b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, fmt.Sprintf("%sListError", kind), "SyncFailed", "Failed to list %ss: %s", strings.ToLower(string(kind)), err)
			return nil, fmt.Errorf("failed to list %ss: %w", kind, err)
		}

		for _, t := range targetList.Items {
			key := target.Resource{
				Kind: kind,
				NamespacedName: types.NamespacedName{
					Name:      t.Name,
					Namespace: t.Namespace,
				},
			}

			targetLog := log.WithValues("target", key)

			if _, ok := targetResources[key]; ok {
				// This target is still a target, so we don't need to remove it.
				continue
			}

			// Don't reconcile target for targets that are being deleted.
			if deletionTimestamp := t.GetDeletionTimestamp(); deletionTimestamp != nil {
				targetLog.V(2).WithValues("deletionTimestamp", deletionTimestamp.Time).Info("skipping sync for target as it is being deleted")
				continue
			}

			if !metav1.IsControlledBy(&t, &bundle) /* #nosec G601 -- False positive. See https://github.com/golang/go/discussions/56010 */ {
				targetLog.V(2).Info("skipping sync for target as it is not controlled by bundle")
				continue
			}

			if _, err := b.targetReconciler.CleanupTarget(ctx, key, &bundle); err != nil {
				// Failing target cleanup is not critical for syncing desired
				// targets, log the error and continue. The aggregated error is
				// returned at the end of the reconcile so cleanup is retried.
				targetLog.Error(err, "failed to cleanup bundle target")
				cleanupErrs = append(cleanupErrs, err)
			}
		}
	}

	var needsUpdate bool

	// Apply the resolved bundle data to all desired targets. Targets are
	// applied concurrently to keep the reconcile latency bounded when there
	// are many target namespaces. Targets that are already up-to-date are not
	// rewritten, keeping their resourceVersions stable.
	failedApplies := make([]targetApplyResult, 0)
	for _, result := range b.applyTargets(ctx, &bundle, resolvedBundle, targetResources) {
		if result.err != nil {
			failedApplies = append(failedApplies, result)
			continue
		}

		if result.synced {
			// We need to update if any target is synced.
			needsUpdate = true
		}
	}

	if len(failedApplies) > 0 {
		first := failedApplies[0]

		// TODO(erikgb): See if we can set related on the event too
		b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, fmt.Sprintf("Sync%sTargetFailed", first.resource.Kind), "SyncFailed", "Failed to sync target %s in Namespace %q: %s", first.resource.Kind, first.resource.Namespace, first.err)

		b.setBundleCondition(
			bundle.Status.Conditions,
			&statusPatch.Conditions,
			metav1.Condition{
				Type:               trustapi.BundleConditionSynced,
				Status:             metav1.ConditionFalse,
				Reason:             fmt.Sprintf("Sync%sTargetFailed", first.resource.Kind),
				Message:            fmt.Sprintf("Failed to sync bundle %s to namespace %q: %s", first.resource.Kind, first.resource.Namespace, first.err),
				ObservedGeneration: bundle.Generation,
			},
		)

		applyErrs := make([]error, 0, len(failedApplies))
		for _, failure := range failedApplies {
			applyErrs = append(applyErrs, failure.err)
		}

		return statusPatch, utilerrors.NewAggregate(applyErrs)
	}

	// Surface target cleanup failures, so the reconcile is retried and old
	// target resources are eventually removed instead of lingering forever.
	if err := utilerrors.NewAggregate(cleanupErrs); err != nil {
		b.recorder.Eventf(&bundle, nil, corev1.EventTypeWarning, "TargetCleanupFailed", "SyncFailed", "Failed to cleanup old target resources: %s", err)

		b.setBundleCondition(
			bundle.Status.Conditions,
			&statusPatch.Conditions,
			metav1.Condition{
				Type:               trustapi.BundleConditionSynced,
				Status:             metav1.ConditionFalse,
				Reason:             "TargetCleanupFailed",
				Message:            fmt.Sprintf("Failed to cleanup old target resources: %s", err),
				ObservedGeneration: bundle.Generation,
			},
		)

		return statusPatch, err
	}

	if b.setBundleStatusDefaultCAVersion(statusPatch, resolvedBundle.DefaultCAPackageStringID) {
		needsUpdate = true
	}

	var message string
	if len(b.Options.TargetNamespaces) > 0 {
		message = "Successfully synced Bundle to all allowed namespaces"
		if !namespaceSelector.Empty() {
			message = fmt.Sprintf("Successfully synced Bundle to allowed namespaces that match this label selector: %s", namespaceSelector)
		}
	} else {
		message = "Successfully synced Bundle to all namespaces"
		if !namespaceSelector.Empty() {
			message = fmt.Sprintf("Successfully synced Bundle to namespaces that match this label selector: %s", namespaceSelector)
		}
	}

	syncedCondition := metav1.Condition{
		Type:               trustapi.BundleConditionSynced,
		Status:             metav1.ConditionTrue,
		Reason:             "Synced",
		Message:            message,
		ObservedGeneration: bundle.Generation,
	}

	if !needsUpdate && bundleHasCondition(bundle.Status.Conditions, syncedCondition) {
		return nil, nil //nolint:nilnil
	}

	log.V(2).Info("successfully synced bundle")

	b.setBundleCondition(
		bundle.Status.Conditions,
		&statusPatch.Conditions,
		syncedCondition,
	)

	b.recorder.Eventf(&bundle, nil, corev1.EventTypeNormal, "Synced", "Synced", message)

	return statusPatch, nil
}

func (b *bundle) bundleTargetNamespaceSelector(bundleTarget trustapi.BundleTarget) (labels.Selector, error) {
	nsSelector := bundleTarget.NamespaceSelector

	// LabelSelectorAsSelector returns a Selector selecting nothing if LabelSelector is nil,
	// while our current default is to select everything. But this is subject to change.
	// See https://github.com/cert-manager/trust-manager/issues/39
	if nsSelector == nil {
		return labels.Everything(), nil
	}

	return metav1.LabelSelectorAsSelector(nsSelector)
}

// targetApplyResult holds the outcome of applying the bundle data to a single
// target resource.
type targetApplyResult struct {
	resource target.Resource
	synced   bool
	err      error
}

// applyTargets applies the resolved bundle data to all desired target
// resources. Applies run concurrently (bounded by targetApplyConcurrency) to
// keep the reconcile latency within budget when there are many target
// namespaces. The results are returned in a deterministic order.
func (b *bundle) applyTargets(
	ctx context.Context,
	bundle *trustapi.Bundle,
	resolvedBundle source.BundleData,
	targetResources map[target.Resource]struct{},
) []targetApplyResult {
	targets := slices.Collect(maps.Keys(targetResources))

	// Sort the targets so processing order - and in particular which failure
	// is reported first - is deterministic across reconciles.
	slices.SortFunc(targets, func(a, b target.Resource) int {
		if c := strings.Compare(string(a.Kind), string(b.Kind)); c != 0 {
			return c
		}
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})

	results := make([]targetApplyResult, len(targets))
	if len(targets) == 0 {
		return results
	}

	log := logf.FromContext(ctx)
	workers := min(targetApplyConcurrency, len(targets))

	var wg sync.WaitGroup
	jobs := make(chan int)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				t := targets[i]
				targetLog := log.WithValues("target", t)
				synced, err := b.targetReconciler.ApplyTarget(logf.IntoContext(ctx, targetLog), t, bundle, resolvedBundle)
				if err != nil {
					targetLog.Error(err, "failed sync bundle to target namespace")
				}
				results[i] = targetApplyResult{resource: t, synced: synced, err: err}
			}
		}()
	}
	for i := range targets {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	return results
}

// cleanupBundleTargets removes all target resources labeled for the given
// Bundle. When the Bundle object itself is still available, targets it
// controls are deleted directly and targets merely carrying its label are
// emptied of bundle data. When the Bundle object is gone (bundleObj is nil),
// all remaining labeled targets are deleted directly, since no Bundle with
// this name exists that could still own them.
func (b *bundle) cleanupBundleTargets(ctx context.Context, bundleName string, bundleObj *trustapi.Bundle) error {
	log := logf.FromContext(ctx)

	targetKinds := []target.Kind{target.KindConfigMap}
	if b.Options.SecretTargetsEnabled {
		targetKinds = append(targetKinds, target.KindSecret)
	}

	var errs []error

	for _, kind := range targetKinds {
		targetList := &metav1.PartialObjectMetadataList{
			TypeMeta: metav1.TypeMeta{
				APIVersion: "v1",
				Kind:       string(kind),
			},
		}
		if err := b.targetReconciler.Cache.List(ctx, targetList, &client.ListOptions{
			LabelSelector: labels.SelectorFromSet(map[string]string{
				trustapi.BundleLabelKey: bundleName,
			}),
		}); err != nil {
			errs = append(errs, fmt.Errorf("failed to list %ss: %w", kind, err))
			continue
		}

		for _, t := range targetList.Items {
			// Targets that are already being deleted need no further action.
			if t.GetDeletionTimestamp() != nil {
				continue
			}

			key := target.Resource{
				Kind: kind,
				NamespacedName: types.NamespacedName{
					Name:      t.Name,
					Namespace: t.Namespace,
				},
			}

			targetLog := log.WithValues("target", key)

			// When the Bundle object is gone, or this target is controlled by
			// it, delete the target resource directly. Direct deletion also
			// works for targets in terminating namespaces, where writes are
			// rejected.
			if bundleObj == nil || metav1.IsControlledBy(&t, bundleObj) { // #nosec G601 -- False positive. See https://github.com/golang/go/discussions/56010
				if err := b.targetReconciler.DeleteTarget(ctx, key); err != nil {
					targetLog.Error(err, "failed to delete bundle target")
					errs = append(errs, err)
				}
				continue
			}

			// The target is not controlled by the Bundle, so only remove the
			// bundle data from it instead of deleting the whole resource.
			if _, err := b.targetReconciler.CleanupTarget(ctx, key, bundleObj); err != nil {
				targetLog.Error(err, "failed to cleanup bundle target")
				errs = append(errs, err)
			}
		}
	}

	return utilerrors.NewAggregate(errs)
}
