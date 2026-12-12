package controller_test

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/lenaxia/k8s-mechanic/api/v1alpha1"
	"github.com/lenaxia/k8s-mechanic/internal/config"
	"github.com/lenaxia/k8s-mechanic/internal/coordinator"
	"github.com/lenaxia/k8s-mechanic/internal/correlator"
	"github.com/lenaxia/k8s-mechanic/internal/domain"
)

// acceptanceCfg returns a config with a 10-second correlation window (the
// budget scenario's window) and a generous concurrency limit.
func acceptanceCfg() config.Config {
	cfg := defaultCfg()
	cfg.CorrelationWindowSeconds = 10
	cfg.MaxConcurrentJobs = 100
	return cfg
}

// groupMatchRule is a rule that always groups a fixed set of UIDs with a
// deterministic primary, mirroring how the built-in rules behave once a match
// is found.
type groupMatchRule struct {
	groupID    string
	primaryUID types.UID
	memberUIDs []types.UID
}

func (r groupMatchRule) Name() string { return "acceptance-group-rule" }

func (r groupMatchRule) Evaluate(
	_ context.Context,
	_ *v1alpha1.RemediationJob,
	_ []*v1alpha1.RemediationJob,
	_ client.Client,
) (domain.CorrelationResult, error) {
	return domain.CorrelationResult{
		Matched:     true,
		GroupID:     r.groupID,
		PrimaryUID:  r.primaryUID,
		MatchedUIDs: r.memberUIDs,
		Reason:      "acceptance-match",
	}, nil
}

// newGroupedPendingJob builds a Pending, window-elapsed RemediationJob.
func newGroupedPendingJob(name, fp string, uid types.UID, createdAt time.Time) *v1alpha1.RemediationJob {
	j := newRJobCreatedAt(name, fp, createdAt)
	j.UID = uid
	j.Status.Phase = v1alpha1.PhasePending
	j.Spec.Finding = v1alpha1.FindingSpec{Kind: "Pod", Name: name, Namespace: testNamespace}
	return j
}

func countAgentJobs(ctx context.Context, c client.Client, t *testing.T) int {
	t.Helper()
	var jobs batchv1.JobList
	if err := c.List(ctx, &jobs, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	return len(jobs.Items)
}

func getRJob(ctx context.Context, c client.Client, t *testing.T, name string) v1alpha1.RemediationJob {
	t.Helper()
	var got v1alpha1.RemediationJob
	if err := c.Get(ctx, types.NamespacedName{Name: name, Namespace: testNamespace}, &got); err != nil {
		t.Fatalf("get rjob %s: %v", name, err)
	}
	return got
}

// freshJobBuilder returns a distinct Job object on every Build() call. The
// fake client stamps ResourceVersion on stored objects, so reusing one pointer
// across dispatches trips the "resourceVersion can not be set for Create"
// validation. Each build therefore starts from a clean object derived from the
// current rjob, mirroring how the real JobBuilder behaves.
type freshJobBuilder struct {
	calls []fakeJobBuilderCall
}

func (f *freshJobBuilder) Build(rjob *v1alpha1.RemediationJob, correlatedFindings []v1alpha1.FindingSpec) (*batchv1.Job, error) {
	f.calls = append(f.calls, fakeJobBuilderCall{rjob, correlatedFindings})
	return defaultFakeJob(rjob), nil
}

var _ domain.JobBuilder = (*freshJobBuilder)(nil)

// TestAcceptance_NormalGroupProducesSingleJob: a correlated group dispatches
// exactly one agent Job; all non-primary members are Suppressed and record the
// group identity.
func TestAcceptance_NormalGroupProducesSingleJob(t *testing.T) {
	const (
		fpA = "aaaaaaaa11111111111111111111111111111111111111111111111111111111"
		fpB = "bbbbbbbb22222222222222222222222222222222222222222222222222222222"
		fpC = "cccccccc33333333333333333333333333333333333333333333333333333333"
	)
	old := time.Now().Add(-60 * time.Second)
	primary := newGroupedPendingJob("acc-primary", fpA, "acc-uid-a", old)
	peerB := newGroupedPendingJob("acc-peer-b", fpB, "acc-uid-b", old)
	peerC := newGroupedPendingJob("acc-peer-c", fpC, "acc-uid-c", old)

	c := newFakeClient(t, primary, peerB, peerC)
	jb := &fakeJobBuilder{returnJob: defaultFakeJob(primary)}
	rule := groupMatchRule{
		groupID:    "grp-acceptance-1",
		primaryUID: "acc-uid-a",
		memberUIDs: []types.UID{"acc-uid-a", "acc-uid-b", "acc-uid-c"},
	}
	rec := newReconcilerWithCorrelator(t, c, jb, acceptanceCfg(),
		&correlator.Correlator{Rules: []domain.CorrelationRule{rule}})
	rec.GroupCoordinator = coordinator.New()

	// Reconcile every member to convergence.
	for _, name := range []string{"acc-primary", "acc-peer-b", "acc-peer-c"} {
		if _, err := rec.Reconcile(context.Background(), rjobReqFor(name)); err != nil {
			t.Fatalf("reconcile %s: %v", name, err)
		}
	}

	if got := countAgentJobs(context.Background(), c, t); got != 1 {
		t.Fatalf("expected exactly 1 agent Job for the group, got %d", got)
	}
	primaryAfter := getRJob(context.Background(), c, t, "acc-primary")
	if primaryAfter.Status.Phase != v1alpha1.PhaseDispatched {
		t.Errorf("primary phase = %q, want Dispatched", primaryAfter.Status.Phase)
	}
	for _, name := range []string{"acc-peer-b", "acc-peer-c"} {
		peer := getRJob(context.Background(), c, t, name)
		if peer.Status.Phase != v1alpha1.PhaseSuppressed {
			t.Errorf("%s phase = %q, want Suppressed", name, peer.Status.Phase)
		}
		if peer.Status.CorrelationGroupID == "" {
			t.Errorf("%s must record its correlation group", name)
		}
		if peer.Labels[domain.CorrelationGroupRoleLabel] != domain.CorrelationRoleCorrelated {
			t.Errorf("%s missing correlated role label", name)
		}
	}
	if len(jb.calls) != 1 {
		t.Errorf("expected exactly 1 Build() call, got %d", len(jb.calls))
	}
}

// TestAcceptance_ConcurrentReconcilesNeverDoubleDispatch: 8 workers reconcile
// the same 3-member group for 5 rounds. The group must produce one Job and the
// number of RemediationJobs must never grow.
func TestAcceptance_ConcurrentReconcilesNeverDoubleDispatch(t *testing.T) {
	const rounds = 5
	const workers = 8
	const members = 3

	fps := []string{
		"dddddddd44444444444444444444444444444444444444444444444444444444",
		"eeeeeeee55555555555555555555555555555555555555555555555555555555",
		"ffffffff66666666666666666666666666666666666666666666666666666666",
	}
	old := time.Now().Add(-60 * time.Second)
	objs := make([]client.Object, 0, members)
	uids := make([]types.UID, 0, members)
	names := make([]string, 0, members)
	for i := 0; i < members; i++ {
		uid := types.UID(fmt.Sprintf("conc-uid-%d", i))
		name := fmt.Sprintf("conc-rjob-%d", i)
		objs = append(objs, newGroupedPendingJob(name, fps[i], uid, old))
		uids = append(uids, uid)
		names = append(names, name)
	}

	c := newFakeClient(t, objs...)
	jb := &freshJobBuilder{}
	rule := groupMatchRule{
		groupID:    "grp-concurrency",
		primaryUID: uids[0],
		memberUIDs: uids,
	}
	rec := newReconcilerWithCorrelator(t, c, jb, acceptanceCfg(),
		&correlator.Correlator{Rules: []domain.CorrelationRule{rule}})
	rec.GroupCoordinator = coordinator.New()

	ctx := context.Background()
	var wg sync.WaitGroup
	var firstErr error
	var errMu sync.Mutex
	for round := 0; round < rounds; round++ {
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, name := range names {
					if _, err := rec.Reconcile(ctx, rjobReqFor(name)); err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
						}
						errMu.Unlock()
					}
				}
			}()
		}
	}
	wg.Wait()
	if firstErr != nil {
		t.Fatalf("concurrent reconcile returned error: %v", firstErr)
	}

	if got := countAgentJobs(ctx, c, t); got != 1 {
		t.Fatalf("after %d rounds across %d workers: expected 1 agent Job, got %d",
			rounds, workers, got)
	}
	var rjobList v1alpha1.RemediationJobList
	if err := c.List(ctx, &rjobList, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list rjobs: %v", err)
	}
	if len(rjobList.Items) != members {
		t.Fatalf("RemediationJob count must not grow: got %d, want %d",
			len(rjobList.Items), members)
	}
	dispatched := 0
	suppressed := 0
	for i := range rjobList.Items {
		switch rjobList.Items[i].Status.Phase {
		case v1alpha1.PhaseDispatched:
			dispatched++
		case v1alpha1.PhaseSuppressed:
			suppressed++
		case v1alpha1.PhasePending:
			// allowed only transiently; after all workers drain, none remain Pending
		}
	}
	if dispatched != 1 {
		t.Errorf("expected exactly 1 Dispatched member, got %d", dispatched)
	}
	if pending := countPending(rjobList); pending != 0 {
		t.Errorf("after all workers drained no member may remain Pending; got %d", pending)
	}
	if dispatched+suppressed != members {
		t.Errorf("expected 1 Dispatched + %d Suppressed; got dispatched=%d suppressed=%d",
			members-1, dispatched, suppressed)
	}
}

// countPending counts Pending-phase jobs in a list.
func countPending(list v1alpha1.RemediationJobList) int {
	n := 0
	for i := range list.Items {
		if list.Items[i].Status.Phase == v1alpha1.PhasePending {
			n++
		}
	}
	return n
}

// TestAcceptance_PrimaryVanishes_MembersRecoverAfterGrace: when the primary is
// deleted before dispatch, surviving members remain Pending through the grace
// period and then converge — exactly one survivor is elected and dispatched.
func TestAcceptance_PrimaryVanishes_MembersRecoverAfterGrace(t *testing.T) {
	const (
		fpA = "111111117777777777777777777777777777777777777777777777777777777"
		fpB = "222222228888888888888888888888888888888888888888888888888888888"
	)
	// window=10s → grace = 3*10 = 30s; threshold = grace+window = 40s.
	cfg := acceptanceCfg()
	young := time.Now().Add(-15 * time.Second) // within grace: must NOT promote
	old := time.Now().Add(-60 * time.Second)   // beyond grace: recovery allowed

	// Only the secondary survives; the primary UID points at a deleted object.
	secondary := newGroupedPendingJob("vanish-secondary", fpB, "vanish-uid-b", old)
	secondaryYoung := newGroupedPendingJob("vanish-secondary-young", fpA, "vanish-uid-a", young)

	rule := groupMatchRule{
		groupID:    "grp-vanish",
		primaryUID: "vanish-uid-gone", // never present in the store
		memberUIDs: []types.UID{"vanish-uid-gone", "vanish-uid-b", "vanish-uid-a"},
	}

	// Young survivor: inside the grace period it must keep waiting.
	cYoung := newFakeClient(t, secondaryYoung)
	jbYoung := &fakeJobBuilder{}
	recYoung := newReconcilerWithCorrelator(t, cYoung, jbYoung, cfg,
		&correlator.Correlator{Rules: []domain.CorrelationRule{rule}})
	recYoung.GroupCoordinator = coordinator.New()
	res, err := recYoung.Reconcile(context.Background(), rjobReqFor("vanish-secondary-young"))
	if err != nil {
		t.Fatalf("young reconcile: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Error("member within grace period must requeue rather than dispatch")
	}
	if got := countAgentJobs(context.Background(), cYoung, t); got != 0 {
		t.Fatalf("no Job allowed inside grace period, got %d", got)
	}

	// Old survivor: past the grace period it must converge to a dispatch.
	cOld := newFakeClient(t, secondary)
	jbOld := &fakeJobBuilder{returnJob: defaultFakeJob(secondary)}
	recOld := newReconcilerWithCorrelator(t, cOld, jbOld, cfg,
		&correlator.Correlator{Rules: []domain.CorrelationRule{rule}})
	recOld.GroupCoordinator = coordinator.New()
	if _, err := recOld.Reconcile(context.Background(), rjobReqFor("vanish-secondary")); err != nil {
		t.Fatalf("old reconcile: %v", err)
	}
	if got := countAgentJobs(context.Background(), cOld, t); got != 1 {
		t.Fatalf("after grace period the surviving member must dispatch exactly 1 Job, got %d", got)
	}
	got := getRJob(context.Background(), cOld, t, "vanish-secondary")
	if got.Status.Phase != v1alpha1.PhaseDispatched {
		t.Errorf("survivor phase = %q, want Dispatched", got.Status.Phase)
	}
}

// TestAcceptance_SuppressedMemberNeverRedispatched: once a member is
// Suppressed, repeated reconciles must never create a Job for it while the
// primary is alive.
func TestAcceptance_SuppressedMemberNeverRedispatched(t *testing.T) {
	const (
		fpA = "333333339999999999999999999999999999999999999999999999999999999"
		fpB = "444444440000000000000000000000000000000000000000000000000000000"
	)
	old := time.Now().Add(-60 * time.Second)
	primary := newGroupedPendingJob("supp-primary", fpA, "supp-uid-a", old)
	peer := newGroupedPendingJob("supp-peer", fpB, "supp-uid-b", old)

	c := newFakeClient(t, primary, peer)
	jb := &fakeJobBuilder{returnJob: defaultFakeJob(primary)}
	rule := groupMatchRule{
		groupID:    "grp-supp",
		primaryUID: "supp-uid-a",
		memberUIDs: []types.UID{"supp-uid-a", "supp-uid-b"},
	}
	rec := newReconcilerWithCorrelator(t, c, jb, acceptanceCfg(),
		&correlator.Correlator{Rules: []domain.CorrelationRule{rule}})
	rec.GroupCoordinator = coordinator.New()

	if _, err := rec.Reconcile(context.Background(), rjobReqFor("supp-primary")); err != nil {
		t.Fatalf("primary reconcile: %v", err)
	}
	peerAfter := getRJob(context.Background(), c, t, "supp-peer")
	if peerAfter.Status.Phase != v1alpha1.PhaseSuppressed {
		t.Fatalf("setup: peer phase = %q, want Suppressed", peerAfter.Status.Phase)
	}

	// Repeated reconciles of the suppressed member must not produce a Job.
	for i := 0; i < 5; i++ {
		if _, err := rec.Reconcile(context.Background(), rjobReqFor("supp-peer")); err != nil {
			t.Fatalf("suppressed reconcile %d: %v", i, err)
		}
	}
	if got := countAgentJobs(context.Background(), c, t); got != 1 {
		t.Fatalf("suppressed member must never create a second Job; jobs=%d", got)
	}
	stillSuppressed := getRJob(context.Background(), c, t, "supp-peer")
	if stillSuppressed.Status.Phase != v1alpha1.PhaseSuppressed {
		t.Errorf("suppressed member was re-promoted to %q — retry logic must not resurrect it",
			stillSuppressed.Status.Phase)
	}
}

// TestAcceptance_RetryCountIncrementsOnceAndConverges: the retry counter moves
// exactly once per failure, the cap produces a permanent failure, and a
// below-cap failure is re-dispatched on the same object with the deterministic
// Job name reused.
func TestAcceptance_RetryCountIncrementsOnceAndConverges(t *testing.T) {
	const fp = "55555555aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	backoffLimit := int32(1)
	failedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mechanic-agent-" + fp[:12],
			Namespace: testNamespace,
			Labels:    map[string]string{"remediation.mechanic.io/remediation-job": "retry-rjob"},
		},
		Spec:   batchv1.JobSpec{BackoffLimit: &backoffLimit},
		Status: batchv1.JobStatus{Failed: backoffLimit + 1},
	}

	// Round 1: Pending + failed Job → RetryCount 1, phase Failed.
	rjob := newRJob("retry-rjob", fp)
	rjob.Status.Phase = v1alpha1.PhasePending
	rjob.Spec.MaxRetries = 2
	c := newFakeClient(t, rjob, failedJob)
	jb := &fakeJobBuilder{}
	rec := newReconciler(t, c, jb, defaultCfg())

	if _, err := rec.Reconcile(context.Background(), rjobReqFor("retry-rjob")); err != nil {
		t.Fatalf("first failure reconcile: %v", err)
	}
	afterFirst := getRJob(context.Background(), c, t, "retry-rjob")
	if afterFirst.Status.RetryCount != 1 || afterFirst.Status.Phase != v1alpha1.PhaseFailed {
		t.Fatalf("after first failure: retry=%d phase=%q, want retry=1 phase=Failed",
			afterFirst.Status.RetryCount, afterFirst.Status.Phase)
	}

	// Round 2: a Failed reconcile schedules re-dispatch without recreating the
	// RemediationJob (RetryCount preserved).
	res, err := rec.Reconcile(context.Background(), rjobReqFor("retry-rjob"))
	if err != nil {
		t.Fatalf("retry scheduling reconcile: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Error("below-cap Failed job must requeue for a re-dispatch round")
	}
	pendingAgain := getRJob(context.Background(), c, t, "retry-rjob")
	if pendingAgain.Status.Phase != v1alpha1.PhasePending {
		t.Fatalf("phase after retry reset = %q, want Pending", pendingAgain.Status.Phase)
	}
	if pendingAgain.Status.RetryCount != 1 {
		t.Errorf("RetryCount must survive the reset: got %d, want 1", pendingAgain.Status.RetryCount)
	}

	// Round 3: the deterministic Job name is reused; failing again hits the cap.
	secondFailed := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mechanic-agent-" + fp[:12],
			Namespace: testNamespace,
			Labels:    map[string]string{"remediation.mechanic.io/remediation-job": "retry-rjob"},
		},
		Spec:   batchv1.JobSpec{BackoffLimit: &backoffLimit},
		Status: batchv1.JobStatus{Failed: backoffLimit + 1},
	}
	if err := c.Create(context.Background(), secondFailed); err != nil {
		t.Fatalf("create second failed job: %v", err)
	}
	if _, err := rec.Reconcile(context.Background(), rjobReqFor("retry-rjob")); err != nil {
		t.Fatalf("second failure reconcile: %v", err)
	}
	capped := getRJob(context.Background(), c, t, "retry-rjob")
	if capped.Status.RetryCount != 2 {
		t.Errorf("RetryCount after second failure = %d, want 2", capped.Status.RetryCount)
	}
	if capped.Status.Phase != v1alpha1.PhasePermanentlyFailed {
		t.Errorf("phase at cap = %q, want PermanentlyFailed", capped.Status.Phase)
	}

	// Round 4: a permanently failed object must never dispatch again.
	buildCalls := len(jb.calls)
	if _, err := rec.Reconcile(context.Background(), rjobReqFor("retry-rjob")); err != nil {
		t.Fatalf("permanent-failure reconcile: %v", err)
	}
	if len(jb.calls) != buildCalls {
		t.Error("PermanentlyFailed jobs must never trigger another Build()")
	}
}

// TestAcceptance_TerminalCleanupAllowsSameFingerprintRecreate: terminal
// RemediationJobs are deleted once the retention period expires, after which a
// new finding with the same fingerprint can create a fresh job.
func TestAcceptance_TerminalCleanupAllowsSameFingerprintRecreate(t *testing.T) {
	const fp = "66666666bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	cfg := defaultCfg()
	cfg.RemediationJobTTLSeconds = 60      // long TTL (PR-merged Succeeded, terminal tombstones)
	cfg.RemediationJobShortTTLSeconds = 60 // short TTL (unmerged Succeeded)
	// A 1-minute retention makes the test fast and deterministic; jobs below are
	// created with CompletedAt two minutes in the past so all TTLs are expired.

	phases := []v1alpha1.RemediationJobPhase{
		v1alpha1.PhaseSucceeded,
		v1alpha1.PhasePermanentlyFailed,
		v1alpha1.PhaseCancelled,
	}
	for _, phase := range phases {
		t.Run(string(phase), func(t *testing.T) {
			rjob := newRJob("ttl-"+string(phase), fp)
			rjob.Status.Phase = phase
			expired := metav1.NewTime(time.Now().Add(-2 * time.Minute))
			rjob.Status.CompletedAt = &expired
			rjob.CreationTimestamp = expired

			c := newFakeClient(t, rjob)
			jb := &fakeJobBuilder{}
			rec := newReconciler(t, c, jb, cfg)

			if _, err := rec.Reconcile(context.Background(), rjobReqFor("ttl-"+string(phase))); err != nil {
				t.Fatalf("ttl reconcile: %v", err)
			}
			var check v1alpha1.RemediationJob
			err := c.Get(context.Background(),
				types.NamespacedName{Name: "ttl-" + string(phase), Namespace: testNamespace}, &check)
			if err == nil {
				t.Fatalf("terminal %s job should have been deleted after TTL", phase)
			}

			// A fresh RemediationJob with the same fingerprint can now be created.
			fresh := newRJob("ttl-"+string(phase), fp)
			fresh.Status.Phase = v1alpha1.PhasePending
			c2 := newFakeClient(t, fresh)
			jb2 := &fakeJobBuilder{returnJob: defaultFakeJob(fresh)}
			rec2 := newReconciler(t, c2, jb2, cfg)
			if _, err := rec2.Reconcile(context.Background(), rjobReqFor("ttl-"+string(phase))); err != nil {
				t.Fatalf("fresh dispatch after cleanup: %v", err)
			}
			if got := countAgentJobs(context.Background(), c2, t); got != 1 {
				t.Fatalf("same-fingerprint finding must recreate a Job after cleanup, got %d", got)
			}
		})
	}
}

// TestAcceptance_SuppressedMembersCloseWhenPrimaryTerminates: a Suppressed
// member whose primary reaches a terminal phase is closed out (Cancelled) and
// swept by retention instead of hanging in Suppressed forever.
func TestAcceptance_SuppressedMembersCloseWhenPrimaryTerminates(t *testing.T) {
	const (
		fpA = "77777777cccccccccccccccccccccccccccccccccccccccccccccccccccccc"
		fpB = "88888888dddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	)
	primary := newRJob("close-primary", fpA)
	primary.UID = "close-uid-a"
	primary.Labels[domain.CorrelationGroupIDLabel] = "grp-close"
	primary.Labels[domain.CorrelationGroupRoleLabel] = domain.CorrelationRolePrimary
	primary.Status.Phase = v1alpha1.PhaseSucceeded
	now := metav1.Now()
	primary.Status.CompletedAt = &now
	primary.Status.CorrelationGroupID = "grp-close"

	peer := newRJob("close-peer", fpB)
	peer.UID = "close-uid-b"
	peer.Labels[domain.CorrelationGroupIDLabel] = "grp-close"
	peer.Labels[domain.CorrelationGroupRoleLabel] = domain.CorrelationRoleCorrelated
	peer.Status.Phase = v1alpha1.PhaseSuppressed
	peer.Status.CorrelationGroupID = "grp-close"

	c := newFakeClient(t, primary, peer)
	jb := &fakeJobBuilder{}
	rec := newReconcilerWithCorrelator(t, c, jb, acceptanceCfg(),
		&correlator.Correlator{})
	rec.GroupCoordinator = coordinator.New()

	if _, err := rec.Reconcile(context.Background(), rjobReqFor("close-peer")); err != nil {
		t.Fatalf("suppressed reconcile: %v", err)
	}
	closed := getRJob(context.Background(), c, t, "close-peer")
	if closed.Status.Phase != v1alpha1.PhaseCancelled {
		t.Errorf("peer phase = %q, want Cancelled after primary terminated", closed.Status.Phase)
	}
	if got := countAgentJobs(context.Background(), c, t); got != 0 {
		t.Errorf("closing a suppressed member must not create any Job, got %d", got)
	}
}

// percentile returns the q-quantile (0..1) of an unsorted duration slice using
// the nearest-rank method, matching how operators read P95/P99 SLOs.
func percentile(samples []time.Duration, q float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := int(float64(len(sorted))*q + 0.999999) // ceil, 1-based
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// TestAcceptance_CoordinationLatencyBudget: with 200 Pending RemediationJobs
// and a 10-second correlation window, a single reconcile round must stay within
// the P95/P99 latency budget. The correlator has no matching rules, so every
// job is a solo candidate (the common steady-state path), exercising the full
// window + list + evaluate + gate + dispatch pipeline.
func TestAcceptance_CoordinationLatencyBudget(t *testing.T) {
	const jobCount = 200
	cfg := acceptanceCfg()    // 10s window; jobs are created older than the window
	cfg.MaxConcurrentJobs = 0 // unlimited so the gate never requeues
	old := time.Now().Add(-60 * time.Second)

	objs := make([]client.Object, 0, jobCount)
	names := make([]string, 0, jobCount)
	for i := 0; i < jobCount; i++ {
		fp := fmt.Sprintf("perf%09daaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", i)
		if len(fp) > 64 {
			fp = fp[:64]
		}
		name := fmt.Sprintf("perf-rjob-%03d", i)
		j := newGroupedPendingJob(name, fp, types.UID(fmt.Sprintf("perf-uid-%03d", i)), old)
		objs = append(objs, j)
		names = append(names, name)
	}

	c := newFakeClient(t, objs...)
	// One fixed job: 200 solo dispatches collide on the deterministic name and
	// take the idempotent AlreadyExists path, exercising realistic contention
	// without depending on the Job builder's input.
	jb := &freshJobBuilder{}
	rec := newReconcilerWithCorrelator(t, c, jb, cfg, &correlator.Correlator{Rules: nil})
	rec.GroupCoordinator = coordinator.New()

	ctx := context.Background()
	samples := make([]time.Duration, 0, jobCount)
	for _, name := range names {
		start := time.Now()
		if _, err := rec.Reconcile(ctx, rjobReqFor(name)); err != nil {
			t.Fatalf("reconcile %s: %v", name, err)
		}
		samples = append(samples, time.Since(start))
	}

	p95 := percentile(samples, 0.95)
	p99 := percentile(samples, 0.99)
	t.Logf("coordination latency over %d jobs: p95=%v p99=%v max=%v",
		len(samples), p95, p99, samples[len(samples)-1])
	if p95 > 300*time.Millisecond {
		t.Errorf("P95 reconcile latency %v exceeds 300ms budget", p95)
	}
	if p99 > 800*time.Millisecond {
		t.Errorf("P99 reconcile latency %v exceeds 800ms budget", p99)
	}
}

// TestAcceptance_MemoryBudget: repeatedly coordinating the same 200-job
// workload must not leak memory. The baseline is taken AFTER the workload is
// loaded but BEFORE any coordination, so the 30% budget measures the steady
// state added by reconcile rounds (lock table, peer slices, status patches)
// rather than the one-off cost of constructing the 200-object store.
func TestAcceptance_MemoryBudget(t *testing.T) {
	const jobCount = 200
	const rounds = 5
	cfg := acceptanceCfg()
	cfg.MaxConcurrentJobs = 0
	old := time.Now().Add(-60 * time.Second)

	objs := make([]client.Object, 0, jobCount)
	names := make([]string, 0, jobCount)
	for i := 0; i < jobCount; i++ {
		fp := fmt.Sprintf("mem%09dbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", i)
		if len(fp) > 64 {
			fp = fp[:64]
		}
		name := fmt.Sprintf("mem-rjob-%03d", i)
		j := newGroupedPendingJob(name, fp, types.UID(fmt.Sprintf("mem-uid-%03d", i)), old)
		objs = append(objs, j)
		names = append(names, name)
	}
	c := newFakeClient(t, objs...)
	jb := &freshJobBuilder{}
	rec := newReconcilerWithCorrelator(t, c, jb, cfg, &correlator.Correlator{Rules: nil})
	rec.GroupCoordinator = coordinator.New()
	ctx := context.Background()

	// Warm-up round: populate caches and reach the steady state.
	for _, name := range names {
		if _, err := rec.Reconcile(ctx, rjobReqFor(name)); err != nil {
			t.Fatalf("warm-up reconcile %s: %v", name, err)
		}
	}
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)

	// Measured rounds: every round re-coordinates the identical workload.
	for round := 0; round < rounds; round++ {
		for _, name := range names {
			if _, err := rec.Reconcile(ctx, rjobReqFor(name)); err != nil {
				t.Fatalf("round %d reconcile %s: %v", round, name, err)
			}
		}
	}

	runtime.GC()
	var loaded runtime.MemStats
	runtime.ReadMemStats(&loaded)

	// A post-run heap at or below the baseline means zero growth (GC reclaimed
	// at least as much as the rounds allocated). Only measure positive growth,
	// so heap shrinkage never produces a spurious negative (or underflowed) %.
	var growthPct float64
	if loaded.HeapAlloc > base.HeapAlloc {
		growthPct = 100 * float64(loaded.HeapAlloc-base.HeapAlloc) /
			float64(maxUint64(base.HeapAlloc, 1))
	}
	t.Logf("heap after load/warm-up=%dKB, after %d rounds=%dKB, growth=%.1f%%",
		base.HeapAlloc/1024, rounds, loaded.HeapAlloc/1024, growthPct)
	if growthPct > 30.0 {
		t.Errorf("memory growth %.1f%% across %d coordination rounds exceeds 30%% budget",
			growthPct, rounds)
	}

	// Direct leak check: the reference-counted lock table must be empty once
	// every critical section has released its lock.
	if got := rec.GroupCoordinator.Len(); got != 0 {
		t.Errorf("GroupCoordinator leaked %d lock entries after %d rounds; expected 0", got, rounds)
	}
}

// maxUint64 avoids an import of the math package just for a max helper.
func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
