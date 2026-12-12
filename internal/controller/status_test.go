package controller

import (
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/benthosdev/benthos-captain/internal/pkg/resource"
)

func deploymentForHash(hash string) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Generation:  2,
			Annotations: map[string]string{},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{resource.ConfigHashAnnotation: hash},
				},
			},
		},
	}
}

func convergedStatus(replicas int32) appsv1.DeploymentStatus {
	return appsv1.DeploymentStatus{
		ObservedGeneration:  2,
		Replicas:            replicas,
		UpdatedReplicas:     replicas,
		ReadyReplicas:       replicas,
		AvailableReplicas:   replicas,
		UnavailableReplicas: 0,
	}
}

func TestDeploymentConverged(t *testing.T) {
	replicas := int32(3)
	tests := []struct {
		name      string
		mutate    func(*appsv1.Deployment)
		hash      string
		converged bool
	}{
		{
			name:      "fully available",
			mutate:    func(d *appsv1.Deployment) { d.Spec.Replicas = &replicas; d.Status = convergedStatus(replicas) },
			hash:      "abc",
			converged: true,
		},
		{
			name:      "wrong revision",
			mutate:    func(d *appsv1.Deployment) { d.Spec.Replicas = &replicas; d.Status = convergedStatus(replicas) },
			hash:      "other",
			converged: false,
		},
		{
			name: "status not observed yet",
			mutate: func(d *appsv1.Deployment) {
				d.Spec.Replicas = &replicas
				d.Status = convergedStatus(replicas)
				d.Status.ObservedGeneration = 1
			},
			hash:      "abc",
			converged: false,
		},
		{
			name: "one replica unavailable",
			mutate: func(d *appsv1.Deployment) {
				d.Spec.Replicas = &replicas
				d.Status = convergedStatus(replicas)
				d.Status.AvailableReplicas = 2
				d.Status.UnavailableReplicas = 1
			},
			hash:      "abc",
			converged: false,
		},
		{
			name: "surge still in flight",
			mutate: func(d *appsv1.Deployment) {
				d.Spec.Replicas = &replicas
				d.Status = convergedStatus(replicas)
				d.Status.Replicas = 4
				d.Status.UpdatedReplicas = 1
			},
			hash:      "abc",
			converged: false,
		},
		{
			name: "replicas differ from spec",
			mutate: func(d *appsv1.Deployment) {
				other := int32(2)
				d.Spec.Replicas = &other
				d.Status = convergedStatus(replicas)
			},
			hash:      "abc",
			converged: false,
		},
		{
			name:      "nil deployment",
			mutate:    func(d *appsv1.Deployment) {},
			hash:      "abc",
			converged: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var d *appsv1.Deployment
			if tc.name != "nil deployment" {
				d = deploymentForHash("abc")
				tc.mutate(d)
			}
			if got := deploymentConverged(d, replicas, tc.hash); got != tc.converged {
				t.Fatalf("deploymentConverged = %v, want %v", got, tc.converged)
			}
		})
	}
}

func TestDeploymentFailureReason(t *testing.T) {
	if reason := deploymentFailureReason(nil); reason != "" {
		t.Fatalf("nil deployment should not be failed, got %q", reason)
	}

	healthy := deploymentForHash("abc")
	healthy.Status.Conditions = []appsv1.DeploymentCondition{
		{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue},
		{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue},
	}
	if reason := deploymentFailureReason(healthy); reason != "" {
		t.Fatalf("healthy deployment reported failed: %q", reason)
	}

	stuck := deploymentForHash("abc")
	stuck.Status.Conditions = []appsv1.DeploymentCondition{
		{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionFalse, Reason: "ProgressDeadlineExceeded"},
	}
	if reason := deploymentFailureReason(stuck); reason == "" {
		t.Fatal("expected Progressing=False to be reported as failure")
	}

	replicaFailure := deploymentForHash("abc")
	replicaFailure.Status.Conditions = []appsv1.DeploymentCondition{
		{Type: appsv1.DeploymentReplicaFailure, Status: corev1.ConditionTrue},
	}
	if reason := deploymentFailureReason(replicaFailure); reason == "" {
		t.Fatal("expected ReplicaFailure=True to be reported as failure")
	}
}

func TestRolloutExpired(t *testing.T) {
	r := &PipelineReconciler{RolloutTimeout: time.Second}

	if r.rolloutExpired("") {
		t.Fatal("empty start time must not be considered expired")
	}
	if r.rolloutExpired(time.Now().UTC().Format(time.RFC3339Nano)) {
		t.Fatal("fresh rollout must not be considered expired")
	}
	if !r.rolloutExpired(time.Now().Add(-2 * time.Second).UTC().Format(time.RFC3339Nano)) {
		t.Fatal("old rollout must be considered expired")
	}
	if !r.rolloutExpired(time.Now().Add(-2 * time.Second).UTC().Format(time.RFC3339)) {
		t.Fatal("RFC3339 (non-nano) timestamps must also be understood")
	}
	if r.rolloutExpired("not-a-timestamp") {
		t.Fatal("unparseable timestamp must not be considered expired")
	}
}

func TestRolloutTimeoutDefault(t *testing.T) {
	r := &PipelineReconciler{}
	if got := r.rolloutTimeout(); got <= 0 || got > 30*time.Second {
		t.Fatalf("default rollout timeout %s must be within (0, 30s]", got)
	}

	r = &PipelineReconciler{RolloutTimeout: 3 * time.Second}
	if got := r.rolloutTimeout(); got != 3*time.Second {
		t.Fatalf("explicit rollout timeout ignored, got %s", got)
	}
}
