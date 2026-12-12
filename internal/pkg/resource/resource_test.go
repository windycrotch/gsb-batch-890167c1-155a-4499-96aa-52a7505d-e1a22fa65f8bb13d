package resource

import (
	"testing"

	captainv1 "github.com/benthosdev/benthos-captain/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
)

func spec(raw string) captainv1.PipelineSpec {
	return captainv1.PipelineSpec{
		Replicas: 2,
		Config:   &apiextensionsv1.JSON{Raw: []byte(raw)},
	}
}

func TestConfigHashStableAcrossKeyOrderAndWhitespace(t *testing.T) {
	a := spec(`{"input":{"generate":{"count":1}},"output":{"stdout":{}}}`)
	b := spec("{\n  \"output\": {\"stdout\": {}},\n  \"input\": {\"generate\": {\"count\": 1}}\n}")
	if ConfigHash(a) != ConfigHash(b) {
		t.Fatalf("semantically equal configs must hash identically: %s != %s", ConfigHash(a), ConfigHash(b))
	}
}

func TestConfigHashChangesWithRevision(t *testing.T) {
	a := spec(`{"input":{"generate":{"count":1}}}`)
	b := spec(`{"input":{"generate":{"count":2}}}`)
	if ConfigHash(a) == ConfigHash(b) {
		t.Fatal("different configs must hash differently")
	}
}

func TestConfigHashIgnoresReplicas(t *testing.T) {
	a := spec(`{"input":{"generate":{"count":1}}}`)
	b := a
	b.Replicas = 7
	if ConfigHash(a) != ConfigHash(b) {
		t.Fatal("a replica-only change must not create a new configuration revision")
	}
}

func TestConfigHashCoversImageAndFiles(t *testing.T) {
	base := spec(`{"input":{"generate":{"count":1}}}`)

	withImage := base
	withImage.Image = "example/benthos:1"
	if ConfigHash(base) == ConfigHash(withImage) {
		t.Fatal("image change must change the revision")
	}

	withFiles := base
	withFiles.ConfigFiles = map[string]string{"a.txt": "hello"}
	if ConfigHash(base) == ConfigHash(withFiles) {
		t.Fatal("configFiles change must change the revision")
	}

	withEnv := base
	withEnv.Env = []corev1.EnvVar{{Name: "A", Value: "b"}}
	if ConfigHash(base) == ConfigHash(withEnv) {
		t.Fatal("env change must change the revision")
	}
}

func TestConfigMapNameIsDeterministicAndValid(t *testing.T) {
	a := ConfigMapName("pipeline-sample", "deadbeef00")
	b := ConfigMapName("pipeline-sample", "deadbeef00")
	if a != b {
		t.Fatal("config map name must be deterministic")
	}
	if a == ConfigMapName("pipeline-sample", "cafebabe00") {
		t.Fatal("config map name must change with the revision")
	}
	if len(a) > 63 {
		t.Fatalf("config map name %q exceeds 63 chars", a)
	}

	long := ConfigMapName("a-really-long-pipeline-name-that-goes-on-and-on-and-on-forever", "deadbeef00")
	if len(long) > 63 {
		t.Fatalf("long config map name %q exceeds 63 chars", long)
	}
}

func TestRollingStrategyNeverTakesReplicasDown(t *testing.T) {
	for _, replicas := range []int32{1, 2, 5} {
		strategy := RollingStrategy(replicas)
		if strategy.Type != "RollingUpdate" {
			t.Fatalf("expected RollingUpdate strategy, got %s", strategy.Type)
		}
		if strategy.RollingUpdate == nil {
			t.Fatal("expected a rolling update block")
		}
		if got := strategy.RollingUpdate.MaxUnavailable.IntVal; got != 0 {
			t.Fatalf("replicas=%d: maxUnavailable must be 0, got %d", replicas, got)
		}
		if got := strategy.RollingUpdate.MaxSurge.IntVal; got != 1 {
			t.Fatalf("replicas=%d: maxSurge must be 1, got %d", replicas, got)
		}
	}
}

func TestNewDeploymentForRevisionLabelsAndMount(t *testing.T) {
	hash := ConfigHash(spec(`{"input":{"generate":{"count":1}}}`))
	dp := NewDeploymentForRevision("pipe", "ns", spec(`{"input":{"generate":{"count":1}}}`), hash)

	if got := ConfigHashOfTemplate(&dp.Spec.Template); got != hash {
		t.Fatalf("pod template must carry the revision hash, got %q", got)
	}
	if dp.Labels[PipelineLabel] != "pipe" {
		t.Fatalf("deployment must carry the pipeline label, got %v", dp.Labels)
	}
	if dp.Spec.Selector.MatchLabels["app.kubernetes.io/instance"] != "pipe" {
		t.Fatalf("unexpected selector: %v", dp.Spec.Selector.MatchLabels)
	}

	var volumeName string
	for _, v := range dp.Spec.Template.Spec.Volumes {
		if v.ConfigMap != nil {
			volumeName = v.ConfigMap.Name
		}
	}
	if volumeName != ConfigMapName("pipe", hash) {
		t.Fatalf("pod must mount the revision config map %q, got %q", ConfigMapName("pipe", hash), volumeName)
	}
}

func TestConfigMapDataIncludesConfigAndFiles(t *testing.T) {
	s := spec(`{"input":{"generate":{"count":1}}}`)
	s.ConfigFiles = map[string]string{"extra.txt": "hi"}
	data := ConfigMapData(s)
	if data["benthos.yaml"] != string(s.Config.Raw) {
		t.Fatalf("benthos.yaml mismatch: %q", data["benthos.yaml"])
	}
	if data["extra.txt"] != "hi" {
		t.Fatalf("config file missing: %v", data)
	}
}
