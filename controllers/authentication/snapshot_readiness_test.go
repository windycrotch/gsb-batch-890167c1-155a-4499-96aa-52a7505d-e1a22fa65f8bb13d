// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package authentication

import (
	"context"
	"sync"
	"time"

	"github.com/go-logr/logr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	authenticationv1alpha1 "github.com/gardener/oidc-webhook-authenticator/apis/authentication/v1alpha1"
)

var _ = Describe("Immutable handler snapshots", func() {
	const (
		issuer1 = "https://issuer1.example"
		issuer2 = "https://issuer2.example"
		key1    = "oidc-1"
		key2    = "oidc-2"
	)

	newInfo := func() *authenticatorInfo {
		return &authenticatorInfo{
			Token: &mockAuthRequestHandler{isAuthenticated: true},
			name:  key1,
			uid:   types.UID(uuid.NewUUID()),
		}
	}

	It("publishes each registration as a new immutable snapshot", func() {
		handler := newUnionAuthTokenHandler()

		first := newInfo()
		handler.registerHandler(issuer1, key1, first)
		snapshotAfterFirst := handler.snapshot.Load()
		Expect(snapshotAfterFirst.issuerHandlers[issuer1][key1]).To(BeIdenticalTo(first))

		second := newInfo()
		handler.registerHandler(issuer1, key1, second)

		// the previously captured snapshot must stay untouched
		Expect(snapshotAfterFirst.issuerHandlers[issuer1][key1]).To(BeIdenticalTo(first))
		Expect(handler.snapshot.Load().issuerHandlers[issuer1][key1]).To(BeIdenticalTo(second))
	})

	It("removes an identity atomically when the issuer changes", func() {
		handler := newUnionAuthTokenHandler()

		handler.registerHandler(issuer1, key1, newInfo())
		handler.registerHandler(issuer2, key1, newInfo())

		snapshot := handler.snapshot.Load()
		Expect(snapshot.nameIssuerMapping[key1]).To(Equal(issuer2))
		Expect(snapshot.issuerHandlers).NotTo(HaveKey(issuer1))
		Expect(snapshot.issuerHandlers[issuer2]).To(HaveKey(key1))
	})

	It("never exposes a deleted identity in newly published snapshots", func() {
		handler := newUnionAuthTokenHandler()

		handler.registerHandler(issuer1, key1, newInfo())
		oldSnapshot := handler.snapshot.Load()
		handler.deleteHandler(key1)

		Expect(handler.snapshot.Load().issuerHandlers).NotTo(HaveKey(issuer1))
		Expect(handler.snapshot.Load().nameIssuerMapping).NotTo(HaveKey(key1))

		// in-flight requests that captured the old snapshot still see the
		// complete previous version instead of a partially mutated state
		Expect(oldSnapshot.issuerHandlers[issuer1]).To(HaveKey(key1))
	})

	It("keeps two issuer buckets independent when one is deleted", func() {
		handler := newUnionAuthTokenHandler()

		handler.registerHandler(issuer1, key1, newInfo())
		handler.registerHandler(issuer2, key2, newInfo())
		handler.deleteHandler(key1)

		snapshot := handler.snapshot.Load()
		Expect(snapshot.issuerHandlers).NotTo(HaveKey(issuer1))
		Expect(snapshot.issuerHandlers[issuer2]).To(HaveKey(key2))
		Expect(snapshot.nameIssuerMapping).NotTo(HaveKey(key1))
		Expect(snapshot.nameIssuerMapping[key2]).To(Equal(issuer2))
	})

	It("serializes concurrent writers without losing updates", func() {
		handler := newUnionAuthTokenHandler()

		const iterations = 200
		var wg sync.WaitGroup
		for i := 0; i < iterations; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				handler.registerHandler(issuer1, key1, &authenticatorInfo{name: key1, generation: int64(i)})
			}(i)
		}
		wg.Wait()

		snapshot := handler.snapshot.Load()
		Expect(snapshot.issuerHandlers[issuer1]).To(HaveKey(key1))
		Expect(snapshot.nameIssuerMapping).To(HaveLen(1))
		Expect(snapshot.nameIssuerMapping[key1]).To(Equal(issuer1))
	})

	It("serves a single consistent version under interleaved reads and writes", func() {
		handler := newUnionAuthTokenHandler()
		handler.registerHandler(issuer1, key1, newInfo())

		stop := make(chan struct{})
		var wg sync.WaitGroup

		// writer: continuously publishes new complete versions
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					info := &authenticatorInfo{name: key1, generation: int64(i)}
					handler.registerHandler(issuer1, key1, info)
				}
			}
		}()

		// reader: every captured snapshot must be internally consistent
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					snapshot := handler.snapshot.Load()
					issuer, ok := snapshot.nameIssuerMapping[key1]
					Expect(ok).To(BeTrue())
					Expect(issuer).To(Equal(issuer1))
					Expect(snapshot.issuerHandlers[issuer]).To(HaveKey(key1))
				}
			}
		}()

		time.Sleep(200 * time.Millisecond)
		close(stop)
		wg.Wait()
	})
})

var _ = Describe("Readiness tracker", func() {
	key := types.NamespacedName{Name: "test-oidc"}

	It("is not ready before the initial cache synchronization", func() {
		tracker := newReadinessTracker()

		ready, err := tracker.IsReady()
		Expect(ready).To(BeFalse())
		Expect(err).To(HaveOccurred())

		tracker.objectAdded(key)
		ready, _ = tracker.IsReady()
		Expect(ready).To(BeFalse())
	})

	It("becomes ready once startup objects have been reconciled", func() {
		tracker := newReadinessTracker()
		tracker.objectAdded(key)
		tracker.cacheSynced()

		ready, _ := tracker.IsReady()
		Expect(ready).To(BeFalse())

		tracker.reconciliationFinished(key)

		ready, err := tracker.IsReady()
		Expect(ready).To(BeTrue())
		Expect(err).NotTo(HaveOccurred())
	})

	It("stays ready when objects appear after the initial load", func() {
		tracker := newReadinessTracker()
		tracker.cacheSynced()

		ready, _ := tracker.IsReady()
		Expect(ready).To(BeTrue())

		// events arriving after the initial sync must not reopen the
		// not-ready window
		tracker.objectAdded(key)
		ready, _ = tracker.IsReady()
		Expect(ready).To(BeTrue())
	})

	It("flips to not ready while shutting down", func() {
		tracker := newReadinessTracker()
		tracker.cacheSynced()

		ready, _ := tracker.IsReady()
		Expect(ready).To(BeTrue())

		tracker.markShuttingDown()

		ready, err := tracker.IsReady()
		Expect(ready).To(BeFalse())
		Expect(err).To(HaveOccurred())
	})

	It("counts down as startup objects are reconciled", func() {
		tracker := newReadinessTracker()
		other := types.NamespacedName{Name: "other-oidc"}

		tracker.objectAdded(key)
		tracker.objectAdded(other)
		tracker.cacheSynced()

		tracker.reconciliationFinished(key)
		ready, _ := tracker.IsReady()
		Expect(ready).To(BeFalse())

		tracker.reconciliationFinished(other)
		ready, _ = tracker.IsReady()
		Expect(ready).To(BeTrue())
	})
})

var _ = Describe("Reconciler readiness reporting", func() {
	It("reports not ready before the initial load and ready afterwards", func() {
		reconciler := &OpenIDConnectReconciler{
			unionAuthTokenHandler: NewUnionAuthTokenHandler(),
		}

		ready, err := reconciler.IsReady()
		Expect(ready).To(BeFalse())
		Expect(err).To(HaveOccurred())

		reconciler.readiness.cacheSynced()

		ready, err = reconciler.IsReady()
		Expect(ready).To(BeTrue())
		Expect(err).NotTo(HaveOccurred())

		reconciler.MarkShuttingDown()
		ready, _ = reconciler.IsReady()
		Expect(ready).To(BeFalse())
	})

	It("marks every initial reconciliation as processed", func() {
		reconciler := &OpenIDConnectReconciler{
			unionAuthTokenHandler: NewUnionAuthTokenHandler(),
		}
		key := types.NamespacedName{Name: "startup-oidc"}
		reconciler.readiness.objectAdded(key)
		reconciler.readiness.cacheSynced()

		reconciler.reconciliationFinished(key)

		ready, err := reconciler.IsReady()
		Expect(ready).To(BeTrue())
		Expect(err).NotTo(HaveOccurred())
	})
})

var _ = Describe("Transient provider failures", func() {
	const oidcName = "startup-oidc"

	newReconciler := func() *OpenIDConnectReconciler {
		scheme := runtime.NewScheme()
		Expect(authenticationv1alpha1.AddToScheme(scheme)).To(Succeed())

		return &OpenIDConnectReconciler{
			Client:                fake.NewClientBuilder().WithScheme(scheme).Build(),
			Log:                   logr.Discard(),
			Scheme:                scheme,
			ResyncPeriod:          time.Hour,
			unionAuthTokenHandler: newUnionAuthTokenHandler(),
		}
	}

	registerRemoteHandler := func(reconciler *OpenIDConnectReconciler, issuerURL string, generation int64) {
		reconciler.registerHandler(issuerURL, oidcName, &authenticatorInfo{
			Token:        &mockAuthRequestHandler{isAuthenticated: true},
			name:         oidcName,
			uid:          types.UID(uuid.NewUUID()),
			generation:   generation,
			remoteKeySet: nil,
		})
	}

	createOIDC := func(reconciler *OpenIDConnectReconciler, issuerURL string, generation int64) {
		oidc := &authenticationv1alpha1.OpenIDConnect{
			ObjectMeta: metav1.ObjectMeta{
				Name:       oidcName,
				Generation: generation,
			},
			Spec: authenticationv1alpha1.OIDCAuthenticationSpec{
				IssuerURL:     issuerURL,
				Audiences:     []string{"test-audience"},
				UsernameClaim: ptr.To("sub"),
			},
		}
		Expect(reconciler.Client.Create(context.Background(), oidc)).To(Succeed())
	}

	It("keeps the last successful configuration when the provider is unreachable", func() {
		reconciler := newReconciler()
		// a port on localhost that refuses connections fails discovery fast
		// and deterministically without a real network dependency
		issuerURL := "https://localhost:1"
		createOIDC(reconciler, issuerURL, 1)
		registerRemoteHandler(reconciler, issuerURL, 1)

		result, err := reconciler.Reconcile(context.Background(), reconcileRequest(oidcName))
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(transientFailureRetryInterval))

		info, registeredIssuer, ok := reconciler.getHandler(oidcName)
		Expect(ok).To(BeTrue())
		Expect(registeredIssuer).To(Equal(issuerURL))
		Expect(info).NotTo(BeNil())
	})

	It("does not serve a deleted identity after a failed discovery", func() {
		reconciler := newReconciler()
		issuerURL := "https://localhost:1"
		createOIDC(reconciler, issuerURL, 1)

		result, err := reconciler.Reconcile(context.Background(), reconcileRequest(oidcName))
		Expect(err).NotTo(HaveOccurred())
		Expect(result.RequeueAfter).To(Equal(transientFailureRetryInterval))

		_, _, ok := reconciler.getHandler(oidcName)
		Expect(ok).To(BeFalse())
	})

	It("requeues within the 30 seconds recovery budget", func() {
		Expect(transientFailureRetryInterval).To(BeNumerically("<=", 10*time.Second))
		Expect(3 * transientFailureRetryInterval).To(BeNumerically("<=", 30*time.Second))
	})
})

func reconcileRequest(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}
}
