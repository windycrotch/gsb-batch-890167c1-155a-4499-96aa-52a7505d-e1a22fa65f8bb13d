package controller

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	captainv1 "github.com/benthosdev/benthos-captain/api/v1alpha1"
	"github.com/benthosdev/benthos-captain/internal/pkg/resource"
)

// These tests run against a real kube-apiserver + etcd supplied by envtest. A
// single control plane, controller manager and simulated Deployment controller
// are shared by all tests, started once in TestMain.

var (
	cfg       *rest.Config
	k8sClient client.Client
	testEnv   *envtest.Environment

	mgrCtx    context.Context
	mgrCancel context.CancelFunc
	simulator *deploymentSimulator

	testCtx = context.Background()
)

// TestMain boots the control plane and the operator once for the whole package.
// It is what makes `go test -run TestRolloutNormal` and a full `go test`
// behave identically.
func TestMain(m *testing.M) {
	os.Exit(runWithTestEnvironment(m))
}

// envtestAssetsDirectory returns the directory holding the envtest control
// plane binaries. It honours KUBEBUILDER_ASSETS, then a ./bin/envtest drop-in
// created by `make envtest-assets` (located relative to the module root), then
// the usual system default.
func envtestAssetsDirectory() string {
	if v := os.Getenv("KUBEBUILDER_ASSETS"); v != "" {
		return v
	}
	moduleRoot, ok := findModuleRoot()
	if ok {
		candidate := filepath.Join(moduleRoot, "bin", "envtest")
		if info, err := os.Stat(candidate); err == nil && info.IsDir() {
			return candidate
		}
	}
	return "/usr/local/kubebuilder/bin"
}

// findModuleRoot walks up from the working directory looking for go.mod.
func findModuleRoot() (string, bool) {
	dir, err := os.Getwd()
	if err != nil {
		return "", false
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

func runWithTestEnvironment(m *testing.M) int {
	logf.SetLogger(zap.New(zap.WriteTo(os.Stderr), zap.UseDevMode(true)))

	crdDir := filepath.Join("..", "..", "config", "crd", "bases")
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{crdDir},
		ErrorIfCRDPathMissing: true,
		BinaryAssetsDirectory: envtestAssetsDirectory(),
	}

	var err error
	cfg, err = testEnv.Start()
	if err != nil {
		// No control plane available. Run the pure unit tests (status decision
		// helpers) normally, and skip the envtest-backed acceptance tests with a
		// clear message rather than reporting a spurious failure. The acceptance
		// tests are meant to run via `make verify` / `hack/verify.sh`, which
		// guarantees the assets.
		testEnv = nil
		fmt.Fprintf(os.Stderr, "envtest unavailable, skipping integration tests: %v\n", err)
		fmt.Fprintf(os.Stderr, "  set KUBEBUILDER_ASSETS or run 'make envtest-assets' then 'make verify'\n")
		return m.Run()
	}
	defer func() {
		// envtest on Windows cannot signal the kube-apiserver/etcd child
		// processes it started (syscall "not supported by windows"), so Stop
		// reports an error even though the run itself succeeded. The
		// control-plane processes are reaped by hack/verify.sh; tolerate the
		// platform limitation here.
		if err := testEnv.Stop(); err != nil {
			fmt.Fprintf(os.Stderr, "envtest teardown reported an error (expected on Windows): %v\n", err)
		}
	}()

	if err := captainv1.AddToScheme(scheme.Scheme); err != nil {
		fmt.Fprintf(os.Stderr, "failed to register scheme: %v\n", err)
		return 1
	}

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to build client: %v\n", err)
		return 1
	}

	mgrCtx, mgrCancel = context.WithCancel(context.Background())
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme.Scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to build manager: %v\n", err)
		return 1
	}

	reconciler := &PipelineReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
		// A short deadline keeps the failure-path tests fast while exercising
		// exactly the same code path as production (which defaults to 20s and is
		// always below the 30s contract).
		RolloutTimeout: 3 * time.Second,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		fmt.Fprintf(os.Stderr, "failed to set up controller: %v\n", err)
		return 1
	}

	go func() { _ = mgr.Start(mgrCtx) }()
	if !mgr.GetCache().WaitForCacheSync(mgrCtx) {
		fmt.Fprintln(os.Stderr, "manager cache failed to sync")
		return 1
	}

	simulator = newDeploymentSimulator()
	go simulator.run(mgrCtx)

	code := m.Run()

	mgrCancel()
	return code
}

func newG(t *testing.T) *gomega.WithT {
	t.Helper()
	return gomega.NewWithT(t)
}

// requireIntegrationEnv skips a test when no control plane was started (i.e.
// envtest assets were unavailable). Pure unit tests never call it.
func requireIntegrationEnv(t *testing.T) {
	t.Helper()
	if k8sClient == nil {
		t.Skip("envtest control plane unavailable; run 'make envtest-assets && make verify' to execute this test")
	}
}

func newNamespace(t *testing.T, prefix string) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: prefix + "-"}}
	if err := k8sClient.Create(testCtx, ns); err != nil {
		t.Fatalf("failed to create namespace: %v", err)
	}
	nsName := ns.Name
	t.Cleanup(func() {
		_ = k8sClient.Delete(testCtx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: nsName}})
	})
	return nsName
}

func configFor(revision int) string {
	return fmt.Sprintf(`{"input":{"generate":{"count":%d,"interval":"1s"}},"output":{"stdout":{}}}`, revision)
}

// failingConfig produces a valid revision whose simulated pods never become
// ready, so the operator's failure path can be exercised.
func failingConfig(revision int) string {
	return fmt.Sprintf(`{"input":{"generate":{"count":%d,"interval":"1s"}},`+failMarker+`}`, revision)
}

func createPipeline(t *testing.T, ns, name string, replicas int32, config string) *captainv1.Pipeline {
	t.Helper()
	pipeline := &captainv1.Pipeline{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: captainv1.PipelineSpec{
			Replicas: replicas,
			Config:   &apiextensionsv1.JSON{Raw: []byte(config)},
		},
	}
	if err := k8sClient.Create(testCtx, pipeline); err != nil {
		t.Fatalf("failed to create pipeline: %v", err)
	}
	return pipeline
}

func getPipeline(t *testing.T, ns, name string) *captainv1.Pipeline {
	t.Helper()
	pipeline := &captainv1.Pipeline{}
	if err := k8sClient.Get(testCtx, types.NamespacedName{Namespace: ns, Name: name}, pipeline); err != nil {
		t.Fatalf("failed to get pipeline: %v", err)
	}
	return pipeline
}

func updateConfig(t *testing.T, ns, name, config string) *captainv1.Pipeline {
	t.Helper()
	pipeline := getPipeline(t, ns, name)
	pipeline.Spec.Config = &apiextensionsv1.JSON{Raw: []byte(config)}
	if err := k8sClient.Update(testCtx, pipeline); err != nil {
		t.Fatalf("failed to update pipeline: %v", err)
	}
	return pipeline
}

func getDeployment(t *testing.T, ns, name string) (*appsv1.Deployment, bool) {
	t.Helper()
	deployment := &appsv1.Deployment{}
	err := k8sClient.Get(testCtx, types.NamespacedName{Namespace: ns, Name: name}, deployment)
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("failed to get deployment: %v", err)
	}
	return deployment, true
}

func listPipelineConfigMaps(t *testing.T, ns, name string) []corev1.ConfigMap {
	t.Helper()
	list := &corev1.ConfigMapList{}
	if err := k8sClient.List(testCtx, list,
		client.InNamespace(ns),
		client.MatchingLabels{resource.PipelineLabel: name},
	); err != nil {
		t.Fatalf("failed to list config maps: %v", err)
	}
	return list.Items
}

// waitForConverged waits until the Pipeline reports Running for the revision
// currently in its spec, with every replica available and the status observing
// the latest generation.
func waitForConverged(t *testing.T, ns, name string, timeout time.Duration) *captainv1.Pipeline {
	t.Helper()
	g := newG(t)
	var last *captainv1.Pipeline
	g.Eventually(func() bool {
		last = getPipeline(t, ns, name)
		if last.Status.Phase != StatusRunning || !last.Status.Ready {
			return false
		}
		if last.Status.ObservedGeneration != last.Generation {
			return false
		}
		if last.Status.LastStableConfigHash != resource.ConfigHash(last.Spec) {
			return false
		}
		return last.Status.AvailableReplicas == last.Spec.Replicas
	}, timeout, 25*time.Millisecond).Should(gomega.BeTrue())
	return last
}

// availableSample records an observation of the Pipeline status.
type availableSample struct {
	phase     string
	available int32
}

// statusSampler periodically records Pipeline.status until stopped.
type statusSampler struct {
	mu      sync.Mutex
	samples []availableSample
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
}

func sampleAvailable(ns, name string) *statusSampler {
	s := &statusSampler{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-ticker.C:
				pipeline := &captainv1.Pipeline{}
				if err := k8sClient.Get(testCtx, types.NamespacedName{Namespace: ns, Name: name}, pipeline); err != nil {
					continue
				}
				s.mu.Lock()
				s.samples = append(s.samples, availableSample{phase: pipeline.Status.Phase, available: pipeline.Status.AvailableReplicas})
				s.mu.Unlock()
			}
		}
	}()
	return s
}

func (s *statusSampler) snapshot() []availableSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]availableSample(nil), s.samples...)
}

func (s *statusSampler) hasPhase(phase string) bool {
	for _, sample := range s.snapshot() {
		if sample.phase == phase {
			return true
		}
	}
	return false
}

func (s *statusSampler) stopAndSnapshot() []availableSample {
	s.once.Do(func() { close(s.stop) })
	<-s.done
	return s.snapshot()
}

func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// TestRolloutNormal covers A1/A7: a configuration change performs a controlled
// rolling update that never drops availability below desired-1 (or to zero) and
// converges to Running with every replica available.
func TestRolloutNormal(t *testing.T) {
	requireIntegrationEnv(t)
	t.Run("multi replica keeps availability", func(t *testing.T) {
		requireIntegrationEnv(t)
		g := newG(t)
		ns := newNamespace(t, "rollout")
		const replicas = int32(3)
		createPipeline(t, ns, "pipe", replicas, configFor(1))
		waitForConverged(t, ns, "pipe", 20*time.Second)

		oldHash := getPipeline(t, ns, "pipe").Status.LastStableConfigHash
		sampler := sampleAvailable(ns, "pipe")

		updated := updateConfig(t, ns, "pipe", configFor(2))
		newHash := resource.ConfigHash(updated.Spec)
		g.Expect(newHash).NotTo(gomega.Equal(oldHash))

		// The Deployment's pod template must switch to the new revision,
		// proving a rolling update (not a full restart) was issued.
		g.Eventually(func() string {
			deployment, ok := getDeployment(t, ns, "pipe")
			if !ok {
				return ""
			}
			return resource.ConfigHashOfTemplate(&deployment.Spec.Template)
		}, 10*time.Second, 25*time.Millisecond).Should(gomega.Equal(newHash))

		// The phase must reflect the in-flight rollout, with an accurate
		// available-replica count, at some point during the transition.
		g.Eventually(func() bool { return sampler.hasPhase(StatusUpdating) }, 10*time.Second, 25*time.Millisecond).
			Should(gomega.BeTrue())

		pipeline := waitForConverged(t, ns, "pipe", 20*time.Second)
		g.Expect(pipeline.Status.AvailableReplicas).To(gomega.Equal(replicas))
		g.Expect(pipeline.Status.LastStableConfigHash).To(gomega.Equal(newHash))
		g.Expect(pipeline.Status.Ready).To(gomega.BeTrue())

		samples := sampler.stopAndSnapshot()
		g.Expect(samples).NotTo(gomega.BeEmpty())
		for _, sample := range samples {
			g.Expect(sample.available).To(gomega.BeNumerically(">=", replicas-1), "available dropped below desired-1 during rollout")
			g.Expect(sample.available).NotTo(gomega.BeZero(), "available dropped to zero during rollout")
		}

		// After convergence the status must be stable, not oscillating.
		g.Consistently(func() string { return getPipeline(t, ns, "pipe").Status.Phase }, 1*time.Second, 100*time.Millisecond).
			Should(gomega.Equal(StatusRunning))
	})

	t.Run("single replica never drops to zero", func(t *testing.T) {
		requireIntegrationEnv(t)
		g := newG(t)
		ns := newNamespace(t, "single")
		createPipeline(t, ns, "pipe", 1, configFor(1))
		waitForConverged(t, ns, "pipe", 20*time.Second)

		sampler := sampleAvailable(ns, "pipe")
		updateConfig(t, ns, "pipe", configFor(2))
		waitForConverged(t, ns, "pipe", 20*time.Second)

		samples := sampler.stopAndSnapshot()
		g.Expect(samples).NotTo(gomega.BeEmpty())
		for _, sample := range samples {
			g.Expect(sample.available).NotTo(gomega.BeZero(), "single-replica pipeline dropped to zero availability")
		}
	})

	t.Run("initial provisioning converges", func(t *testing.T) {
		requireIntegrationEnv(t)
		g := newG(t)
		ns := newNamespace(t, "provision")
		createPipeline(t, ns, "pipe", 2, configFor(1))

		pipeline := waitForConverged(t, ns, "pipe", 20*time.Second)
		g.Expect(pipeline.Status.AvailableReplicas).To(gomega.Equal(int32(2)))
		g.Expect(pipeline.Status.LastStableConfigHash).To(gomega.Equal(resource.ConfigHash(pipeline.Spec)))

		deployment, ok := getDeployment(t, ns, "pipe")
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(deployment.Spec.Strategy.Type).To(gomega.Equal(appsv1.RollingUpdateDeploymentStrategyType))
		g.Expect(deployment.Spec.Strategy.RollingUpdate).NotTo(gomega.BeNil())
		g.Expect(deployment.Spec.Strategy.RollingUpdate.MaxSurge.IntVal).To(gomega.Equal(int32(1)))
		g.Expect(deployment.Spec.Strategy.RollingUpdate.MaxUnavailable.IntVal).To(gomega.Equal(int32(0)))
	})
}

// TestRolloutFailure covers A2/A3: a configuration revision that never becomes
// ready is declared failed within the budget, the phase stays failed while the
// same revision is requested, and the still-serving old replicas are reported.
func TestRolloutFailure(t *testing.T) {
	requireIntegrationEnv(t)
	g := newG(t)
	ns := newNamespace(t, "failure")
	createPipeline(t, ns, "pipe", 2, configFor(1))
	waitForConverged(t, ns, "pipe", 20*time.Second)
	stableHash := getPipeline(t, ns, "pipe").Status.LastStableConfigHash
	g.Expect(stableHash).NotTo(gomega.BeEmpty())

	bad := failingConfig(99)
	start := time.Now()
	updateConfig(t, ns, "pipe", bad)
	badHash := resource.ConfigHash(getPipeline(t, ns, "pipe").Spec)
	g.Expect(badHash).NotTo(gomega.Equal(stableHash))

	// Failure must be declared within the rollout deadline. The suite uses a 3s
	// deadline, comfortably inside the 30s contract.
	g.Eventually(func() string { return getPipeline(t, ns, "pipe").Status.Phase }, 15*time.Second, 25*time.Millisecond).
		Should(gomega.Equal(StatusFailed))
	g.Expect(time.Since(start)).To(gomega.BeNumerically("<=", 30*time.Second))

	pipeline := getPipeline(t, ns, "pipe")
	g.Expect(pipeline.Status.Ready).To(gomega.BeFalse())
	g.Expect(pipeline.Status.LastFailedConfigHash).To(gomega.Equal(badHash))
	g.Expect(pipeline.Status.AvailableReplicas).To(gomega.Equal(int32(2)), "must report the old replicas still serving")

	// The failed phase must be stable, not oscillate back to updating.
	g.Consistently(func() string { return getPipeline(t, ns, "pipe").Status.Phase }, 3*time.Second, 100*time.Millisecond).
		Should(gomega.Equal(StatusFailed))

	// Re-submitting the same failing configuration must not flip the phase back
	// to Updating.
	updateConfig(t, ns, "pipe", bad)
	g.Consistently(func() string { return getPipeline(t, ns, "pipe").Status.Phase }, 2*time.Second, 100*time.Millisecond).
		Should(gomega.Equal(StatusFailed))

	// A status-unrelated update (metadata only) must not restart the rollout or
	// move the phase out of failed.
	trigger := getPipeline(t, ns, "pipe")
	if trigger.Annotations == nil {
		trigger.Annotations = map[string]string{}
	}
	trigger.Annotations["test/trigger"] = time.Now().Format(time.RFC3339Nano)
	g.Expect(k8sClient.Update(testCtx, trigger)).To(gomega.Succeed())
	g.Consistently(func() string { return getPipeline(t, ns, "pipe").Status.Phase }, 2*time.Second, 100*time.Millisecond).
		Should(gomega.Equal(StatusFailed))
	g.Expect(getPipeline(t, ns, "pipe").Status.LastFailedConfigHash).To(gomega.Equal(badHash))

	// A new, valid configuration recovers the Pipeline.
	updateConfig(t, ns, "pipe", configFor(3))
	recovered := waitForConverged(t, ns, "pipe", 20*time.Second)
	g.Expect(recovered.Status.LastFailedConfigHash).To(gomega.BeEmpty())
	g.Expect(recovered.Status.AvailableReplicas).To(gomega.Equal(int32(2)))
}

// TestConcurrentUpdate covers A5: the final configuration, the derived
// workload and the reported status all correspond to the same latest submit.
func TestConcurrentUpdate(t *testing.T) {
	requireIntegrationEnv(t)
	g := newG(t)
	ns := newNamespace(t, "concurrent")
	createPipeline(t, ns, "pipe", 2, configFor(1))
	waitForConverged(t, ns, "pipe", 20*time.Second)

	for i := 2; i <= 6; i++ {
		updateConfig(t, ns, "pipe", configFor(i))
	}

	finalPipeline := getPipeline(t, ns, "pipe")
	finalHash := resource.ConfigHash(finalPipeline.Spec)
	finalGeneration := finalPipeline.Generation

	g.Eventually(func() bool {
		current := getPipeline(t, ns, "pipe")
		return current.Status.ObservedGeneration == finalGeneration &&
			current.Generation == finalGeneration &&
			current.Status.LastStableConfigHash == finalHash &&
			current.Status.Phase == StatusRunning &&
			current.Status.AvailableReplicas == current.Spec.Replicas
	}, 20*time.Second, 25*time.Millisecond).Should(gomega.BeTrue())

	current := getPipeline(t, ns, "pipe")
	g.Expect(current.Status.AvailableReplicas).To(gomega.Equal(int32(2)))
	g.Expect(current.Status.LastAppliedConfigHash).To(gomega.Equal(finalHash))

	deployment, ok := getDeployment(t, ns, "pipe")
	g.Expect(ok).To(gomega.BeTrue())
	g.Expect(resource.ConfigHashOfTemplate(&deployment.Spec.Template)).To(gomega.Equal(finalHash))

	// Only the final revision's ConfigMap should remain.
	g.Eventually(func() int { return len(listPipelineConfigMaps(t, ns, "pipe")) }, 15*time.Second, 100*time.Millisecond).
		Should(gomega.Equal(1))
	remaining := listPipelineConfigMaps(t, ns, "pipe")
	g.Expect(remaining[0].Labels[resource.ConfigHashAnnotation]).To(gomega.Equal(finalHash))
}

// TestRolloutBudget covers A6: first-status latency P95 <= 2s, convergence of 20
// sequential changes P95 <= 5s, and resident heap growth <= 64MB.
func TestRolloutBudget(t *testing.T) {
	requireIntegrationEnv(t)
	t.Run("latency and convergence", func(t *testing.T) {
		requireIntegrationEnv(t)
		g := newG(t)
		ns := newNamespace(t, "perf")
		createPipeline(t, ns, "pipe", 2, configFor(0))
		waitForConverged(t, ns, "pipe", 20*time.Second)

		before := getPipeline(t, ns, "pipe")
		targetGeneration := before.Generation + 1
		start := time.Now()
		updateConfig(t, ns, "pipe", configFor(1000))
		g.Eventually(func() bool {
			return getPipeline(t, ns, "pipe").Status.ObservedGeneration >= targetGeneration
		}, 2*time.Second, 10*time.Millisecond).Should(gomega.BeTrue())
		firstStatusLatency := time.Since(start)

		var convergence []time.Duration
		for i := 0; i < 20; i++ {
			pipeline := getPipeline(t, ns, "pipe")
			generation := pipeline.Generation + 1
			desiredHash := resource.ConfigHash(captainv1.PipelineSpec{
				Replicas: pipeline.Spec.Replicas,
				Config:   &apiextensionsv1.JSON{Raw: []byte(configFor(2000 + i))},
			})
			changeStart := time.Now()
			updateConfig(t, ns, "pipe", configFor(2000+i))
			g.Eventually(func() bool {
				current := getPipeline(t, ns, "pipe")
				return current.Generation == generation &&
					current.Status.ObservedGeneration == generation &&
					current.Status.Phase == StatusRunning &&
					current.Status.LastStableConfigHash == desiredHash &&
					current.Status.AvailableReplicas == current.Spec.Replicas
			}, 5*time.Second, 10*time.Millisecond).Should(gomega.BeTrue())
			convergence = append(convergence, time.Since(changeStart))
		}

		p95 := percentile(convergence, 0.95)
		t.Logf("first status latency: %s, convergence P95: %s", firstStatusLatency, p95)
		g.Expect(firstStatusLatency).To(gomega.BeNumerically("<=", 2*time.Second))
		g.Expect(p95).To(gomega.BeNumerically("<=", 5*time.Second))
	})

	t.Run("resident memory", func(t *testing.T) {
		requireIntegrationEnv(t)
		g := newG(t)
		ns := newNamespace(t, "memory")
		createPipeline(t, ns, "pipe", 2, configFor(0))
		waitForConverged(t, ns, "pipe", 20*time.Second)

		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		for i := 0; i < 20; i++ {
			updateConfig(t, ns, "pipe", configFor(3000+i))
			waitForConverged(t, ns, "pipe", 10*time.Second)
		}

		// Give the reconciler a moment to settle, then measure.
		g.Consistently(func() string { return getPipeline(t, ns, "pipe").Status.Phase }, 500*time.Millisecond, 100*time.Millisecond).
			Should(gomega.Equal(StatusRunning))

		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)

		var growth int64
		if after.HeapAlloc > before.HeapAlloc {
			growth = int64(after.HeapAlloc - before.HeapAlloc)
		}
		t.Logf("heap growth after 20 reconciles: %d bytes", growth)
		g.Expect(growth).To(gomega.BeNumerically("<", 64*1024*1024))
	})
}

// TestDeletionCleanup covers A4/A8: derived resources are removed on delete,
// including when the delete races an in-flight rollout, and nothing is left
// behind.
func TestDeletionCleanup(t *testing.T) {
	requireIntegrationEnv(t)
	t.Run("delete when converged", func(t *testing.T) {
		requireIntegrationEnv(t)
		g := newG(t)
		ns := newNamespace(t, "delete")
		createPipeline(t, ns, "pipe", 2, configFor(1))
		waitForConverged(t, ns, "pipe", 20*time.Second)

		_, ok := getDeployment(t, ns, "pipe")
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(listPipelineConfigMaps(t, ns, "pipe")).NotTo(gomega.BeEmpty())

		g.Expect(k8sClient.Delete(testCtx, getPipeline(t, ns, "pipe"))).To(gomega.Succeed())

		g.Eventually(func() bool {
			err := k8sClient.Get(testCtx, types.NamespacedName{Namespace: ns, Name: "pipe"}, &captainv1.Pipeline{})
			return apierrors.IsNotFound(err)
		}, 20*time.Second, 100*time.Millisecond).Should(gomega.BeTrue())

		_, ok = getDeployment(t, ns, "pipe")
		g.Expect(ok).To(gomega.BeFalse(), "deployment must be removed")
		g.Expect(listPipelineConfigMaps(t, ns, "pipe")).To(gomega.BeEmpty(), "config maps must be removed")
	})

	t.Run("delete during a rollout", func(t *testing.T) {
		requireIntegrationEnv(t)
		g := newG(t)
		ns := newNamespace(t, "delete-rollout")
		createPipeline(t, ns, "pipe", 2, configFor(1))
		waitForConverged(t, ns, "pipe", 20*time.Second)

		// Start a new rollout but delete before it completes.
		updateConfig(t, ns, "pipe", configFor(2))
		g.Eventually(func() string {
			deployment, ok := getDeployment(t, ns, "pipe")
			if !ok {
				return ""
			}
			return resource.ConfigHashOfTemplate(&deployment.Spec.Template)
		}, 10*time.Second, 25*time.Millisecond).Should(gomega.Equal(resource.ConfigHash(getPipeline(t, ns, "pipe").Spec)))

		g.Expect(k8sClient.Delete(testCtx, getPipeline(t, ns, "pipe"))).To(gomega.Succeed())

		g.Eventually(func() bool {
			err := k8sClient.Get(testCtx, types.NamespacedName{Namespace: ns, Name: "pipe"}, &captainv1.Pipeline{})
			return apierrors.IsNotFound(err)
		}, 20*time.Second, 100*time.Millisecond).Should(gomega.BeTrue())

		_, ok := getDeployment(t, ns, "pipe")
		g.Expect(ok).To(gomega.BeFalse())
		g.Expect(listPipelineConfigMaps(t, ns, "pipe")).To(gomega.BeEmpty())
	})
}
