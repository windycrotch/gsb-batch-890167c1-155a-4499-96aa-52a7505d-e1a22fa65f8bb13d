package resource

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	captainv1 "github.com/benthosdev/benthos-captain/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

const (
	DefaultImage = "jeffail/benthos:4.27"

	// ConfigHashAnnotation records the configuration revision baked into a pod
	// template. Changing it is what triggers a controlled rolling update.
	ConfigHashAnnotation = "captain.benthos.dev/config-hash"

	// PipelineLabel selects every resource owned by a Pipeline. It is used to
	// list (and therefore clean up) derived resources.
	PipelineLabel = "captain.benthos.dev/pipeline"

	// progressDeadlineSeconds is kept at or below the operator's own rollout
	// timeout so a truly stuck Deployment is also reported by the Deployment
	// controller. The operator never relies on it alone for the failure budget.
	progressDeadlineSeconds = int32(30)

	// revisionHistoryLimit bounds the ReplicaSets kept around by the Deployment
	// controller.
	revisionHistoryLimit = int32(10)
)

// SelectorLabels are the immutable labels used to select the pods of a Pipeline
// deployment. These must never change for an existing deployment.
func SelectorLabels(name string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":     "benthos",
		"app.kubernetes.io/instance": name,
	}
}

// PipelineLabels are applied to every resource derived from a Pipeline so they
// can be listed and cleaned up together.
func PipelineLabels(name string) map[string]string {
	labels := SelectorLabels(name)
	labels[PipelineLabel] = name
	return labels
}

// ConfigHash returns a short, stable digest of everything that affects the
// workload revision: the Benthos config, mounted config files, image, pull
// secret and environment. The replica count is intentionally excluded because
// scaling must not create a new configuration revision (and therefore must not
// restart the workload).
func ConfigHash(spec captainv1.PipelineSpec) string {
	// Normalise the config JSON so that semantically equal documents (key
	// ordering / whitespace) hash identically.
	var config interface{}
	if spec.Config != nil && len(spec.Config.Raw) > 0 {
		if err := json.Unmarshal(spec.Config.Raw, &config); err != nil {
			config = string(spec.Config.Raw)
		}
	}

	payload := struct {
		Config          interface{}       `json:"config"`
		ConfigFiles     map[string]string `json:"configFiles"`
		Image           string            `json:"image"`
		ImagePullSecret string            `json:"imagePullSecret"`
		Env             []corev1.EnvVar   `json:"env"`
	}{
		Config:          config,
		ConfigFiles:     spec.ConfigFiles,
		Image:           spec.Image,
		ImagePullSecret: spec.ImagePullSecret,
		Env:             spec.Env,
	}

	encoded, err := json.Marshal(payload)
	if err != nil {
		// Marshalling a well-typed struct of JSON-friendly values should never
		// fail; fall back to a best-effort representation if it does.
		encoded = []byte(fmt.Sprintf("%#v", payload))
	}

	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])[:10]
}

// ConfigMapName derives a deterministic, ConfigMap-name-safe identifier for a
// configuration revision. The name changes whenever the config changes, which
// keeps old pods pointing at their original configuration while new pods roll
// out, and allows clean garbage collection once the rollout completes.
func ConfigMapName(pipelineName, hash string) string {
	suffix := "-" + hash
	base := "benthos-" + pipelineName

	max := 63 - len(suffix)
	if max < 1 {
		// Extremely defensive: hashes are 10 chars, so max is always >= 52.
		max = 1
	}
	if len(base) > max {
		base = base[:max]
	}
	base = strings.TrimRight(base, "-")
	if base == "" {
		base = "benthos"
	}
	return base + suffix
}

// LegacyConfigMapName is the name used by older versions of the operator. It is
// cleaned up once a Pipeline has fully converged on the current, content
// addressed ConfigMap scheme, or when the Pipeline is deleted.
func LegacyConfigMapName(pipelineName string) string {
	return "benthos-" + pipelineName
}

// RollingStrategy returns a Deployment strategy that keeps the workload
// available throughout a rollout:
//   - maxUnavailable is always 0, so a replica is never taken down before its
//     replacement is ready. Availability therefore never dips below the desired
//     replica count and can never reach zero;
//   - maxSurge is 1, so at most one extra pod exists during the transition.
func RollingStrategy(_ int32) appsv1.DeploymentStrategy {
	surge := intstr.FromInt32(1)
	unavailable := intstr.FromInt32(0)
	return appsv1.DeploymentStrategy{
		Type: appsv1.RollingUpdateDeploymentStrategyType,
		RollingUpdate: &appsv1.RollingUpdateDeployment{
			MaxSurge:       &surge,
			MaxUnavailable: &unavailable,
		},
	}
}

// NewDeployment builds the Deployment for the revision described by spec.
func NewDeployment(name string, namespace string, spec captainv1.PipelineSpec) *appsv1.Deployment {
	return NewDeploymentForRevision(name, namespace, spec, ConfigHash(spec))
}

// NewDeploymentForRevision builds the Deployment for an explicit configuration
// revision. It is used both for the desired revision and when rolling back to
// the last known-good revision.
func NewDeploymentForRevision(pipelineName string, namespace string, spec captainv1.PipelineSpec, hash string) *appsv1.Deployment {
	labels := PipelineLabels(pipelineName)

	image := DefaultImage
	if spec.Image != "" {
		image = spec.Image
	}

	replicas := spec.Replicas
	progressDeadline := progressDeadlineSeconds
	historyLimit := revisionHistoryLimit

	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Image:           image,
			ImagePullPolicy: corev1.PullAlways,
			Name:            "benthos",
			Ports: []corev1.ContainerPort{{
				ContainerPort: 4195,
				Name:          "http",
			}},
			Args: []string{
				"-c",
				"/config/benthos.yaml",
			},
			VolumeMounts: []corev1.VolumeMount{
				{
					Name:      "config",
					MountPath: "/config",
					ReadOnly:  true,
				},
			},
			Env: spec.Env,
		}},
		Volumes: []corev1.Volume{
			{
				Name: "config",
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: ConfigMapName(pipelineName, hash),
						},
					},
				},
			},
		},
	}

	if spec.ImagePullSecret != "" {
		podSpec.ImagePullSecrets = []corev1.LocalObjectReference{
			{Name: spec.ImagePullSecret},
		}
	}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pipelineName,
			Namespace: namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas:                &replicas,
			RevisionHistoryLimit:    &historyLimit,
			ProgressDeadlineSeconds: &progressDeadline,
			Strategy:                RollingStrategy(replicas),
			Selector: &metav1.LabelSelector{
				MatchLabels: SelectorLabels(pipelineName),
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
					Annotations: map[string]string{
						ConfigHashAnnotation: hash,
					},
				},
				Spec: podSpec,
			},
		},
	}
}

// ConfigMapData renders the ConfigMap contents for a Pipeline.
func ConfigMapData(spec captainv1.PipelineSpec) map[string]string {
	data := map[string]string{
		"benthos.yaml": "",
	}
	if spec.Config != nil {
		data["benthos.yaml"] = string(spec.Config.Raw)
	}
	for file, content := range spec.ConfigFiles {
		data[file] = content
	}
	return data
}

// ConfigHashOfTemplate returns the configuration revision recorded on a pod
// template, or an empty string when it carries none.
func ConfigHashOfTemplate(template *corev1.PodTemplateSpec) string {
	if template == nil || template.Annotations == nil {
		return ""
	}
	return template.Annotations[ConfigHashAnnotation]
}
