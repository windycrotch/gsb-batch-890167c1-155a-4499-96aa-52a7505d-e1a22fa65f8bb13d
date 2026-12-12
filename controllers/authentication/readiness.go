// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package authentication

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	authenticationv1alpha1 "github.com/gardener/oidc-webhook-authenticator/apis/authentication/v1alpha1"
)

// readinessTracker keeps track of the initial registration load performed
// after the process starts. The /readyz endpoint must only report success once
// every OpenIDConnect object that existed at startup has been reconciled at
// least once, otherwise token reviews could be answered with unauthenticated
// responses only because the in-memory handler store is still empty.
//
// Objects created, updated or deleted later do not change readiness: the
// store remains available and serves the last known complete configuration.
type readinessTracker struct {
	mu sync.Mutex
	// cacheSyncObserved is set as soon as the informer cache finished its
	// initial list. Before that the tracker does not even know which objects
	// have to be reconciled.
	cacheSyncObserved bool
	// initialSyncDone is set once the informer cache reported the initial
	// list of objects and all of them were reconciled at least once.
	initialSyncDone bool
	// pending contains the names of objects present at startup for which no
	// reconciliation has finished yet.
	pending map[types.NamespacedName]struct{}
	// shuttingDown flips readiness to false as soon as the process receives
	// its termination signal so that load balancers stop sending new traffic.
	shuttingDown atomic.Bool
	log          logr.Logger
}

func newReadinessTracker() *readinessTracker {
	return &readinessTracker{
		pending: map[types.NamespacedName]struct{}{},
		log:     ctrl.Log.WithName("readiness-tracker"),
	}
}

// objectAdded records an object discovered before the initial cache sync
// completed. Objects added later are irrelevant for startup readiness.
func (t *readinessTracker) objectAdded(key types.NamespacedName) {
	if t == nil {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.cacheSyncObserved {
		return
	}
	t.pending[key] = struct{}{}
}

func (t *readinessTracker) objectDeleted(key types.NamespacedName) {
	if t == nil {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.pending, key)
}

// cacheSynced marks the initial informer list as observed. From this point on
// newly added objects are no longer tracked as pending.
func (t *readinessTracker) cacheSynced() {
	if t == nil {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	t.cacheSyncObserved = true
	t.evaluateLocked()
}

// reconciliationFinished marks one startup object as processed. It must be
// called for every reconciliation (including the ones that fail and requeue)
// because a failing initial reconciliation keeps being retried and must not
// keep the process not-ready forever.
func (t *readinessTracker) reconciliationFinished(key types.NamespacedName) {
	if t == nil {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	delete(t.pending, key)
	t.evaluateLocked()
}

func (t *readinessTracker) evaluateLocked() {
	if t.cacheSyncObserved && len(t.pending) == 0 && !t.initialSyncDone {
		t.initialSyncDone = true
		t.log.Info("initial OpenIDConnect registration load completed")
	}
}

// markShuttingDown flips readiness to false during graceful shutdown.
func (t *readinessTracker) markShuttingDown() {
	if t == nil {
		return
	}
	t.shuttingDown.Store(true)
}

// IsReady reports whether the process should answer readiness probes
// successfully. A nil tracker (used in unit tests that bypass the manager) is
// always ready.
func (t *readinessTracker) IsReady() (bool, error) {
	if t == nil {
		return true, nil
	}

	if t.shuttingDown.Load() {
		return false, fmt.Errorf("process is shutting down")
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.cacheSyncObserved {
		return false, fmt.Errorf("initial OpenIDConnect cache synchronization is still in progress")
	}
	if !t.initialSyncDone || len(t.pending) > 0 {
		return false, fmt.Errorf("waiting for initial reconciliation of %d OpenIDConnect object(s)", len(t.pending))
	}
	return true, nil
}

// SetupWithManager observes the OpenIDConnect informer to learn the initial
// set of objects and registers a runnable that waits for the first cache
// synchronization. It must be called before the manager is started.
func (t *readinessTracker) SetupWithManager(mgr ctrl.Manager) error {
	if t == nil {
		return nil
	}

	informer, err := mgr.GetCache().GetInformer(context.Background(), &authenticationv1alpha1.OpenIDConnect{})
	if err != nil {
		return err
	}

	// The handler is registered while the cache is still stopped, therefore
	// the full initial list is delivered through OnAdd.
	_, err = informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if key, ok := keyOf(obj); ok {
				t.objectAdded(key)
			}
		},
		DeleteFunc: func(obj interface{}) {
			if key, ok := keyOf(obj); ok {
				t.objectDeleted(key)
			}
		},
	})
	if err != nil {
		return err
	}

	return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		if !mgr.GetCache().WaitForCacheSync(ctx) {
			return fmt.Errorf("failed waiting for the OpenIDConnect informer cache to synchronize")
		}
		t.cacheSynced()
		<-ctx.Done()
		return nil
	}))
}

func keyOf(obj interface{}) (types.NamespacedName, bool) {
	key, err := cache.MetaNamespaceKeyFunc(obj)
	if err != nil {
		return types.NamespacedName{}, false
	}
	namespace, name, err := cache.SplitMetaNamespaceKey(key)
	if err != nil {
		return types.NamespacedName{}, false
	}
	return types.NamespacedName{Namespace: namespace, Name: name}, true
}
