package common

import (
	corev1 "k8s.io/api/core/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

// ManagedCollectorConfig carries platform-managed collector storage configuration
// sourced from the RayHistoryServer CR (credentials, backend, bucket, endpoint).
type ManagedCollectorConfig struct {
	StorageEnv            []corev1.EnvVar
	CredentialEnvFrom     []corev1.EnvFromSource
	CollectorVolumeMounts []corev1.VolumeMount
	PodVolumes            []corev1.Volume
	DefaultImage          string
	// Disabled prevents collector injection when the namespace has not opted in.
	Disabled bool
}

// CollectorInjectionEnabled reports whether a collector should be present in a
// RayCluster pod built from the current cluster and managed configuration.
func CollectorInjectionEnabled(instance rayv1.RayCluster, managed *ManagedCollectorConfig) bool {
	if !features.Enabled(features.RayClusterHistoryServer) {
		return false
	}
	if utils.IsCollectorOptOut(instance.Labels) {
		return false
	}
	if managed != nil && managed.Disabled {
		return false
	}
	if managed != nil {
		return true
	}
	return instance.Spec.HistoryServerOptions != nil && instance.Spec.HistoryServerOptions.CollectorOptions != nil
}

func injectCollectorSidecar(
	podTemplate *corev1.PodTemplateSpec,
	instance rayv1.RayCluster,
	nodeType rayv1.RayNodeType,
	fqdnRayIP string,
	managed *ManagedCollectorConfig,
) {
	if !CollectorInjectionEnabled(instance, managed) {
		return
	}

	var userOptions *rayv1.CollectorOptions
	if instance.Spec.HistoryServerOptions != nil {
		userOptions = instance.Spec.HistoryServerOptions.CollectorOptions
	}

	collectorContainer := BuildCollectorContainer(userOptions, managed, nodeType, instance.Name, instance.Namespace, fqdnRayIP, instance.Labels)

	if utils.IsAuthEnabled(&instance.Spec) {
		SetContainerTokenAuthEnvVars(instance.Name, &collectorContainer, instance.Spec.AuthOptions)
	}

	podTemplate.Spec.Containers = append(podTemplate.Spec.Containers, collectorContainer)

	if managed != nil && len(managed.PodVolumes) > 0 {
		podTemplate.Spec.Volumes = append(podTemplate.Spec.Volumes, managed.PodVolumes...)
	}

	if podTemplate.Labels == nil {
		podTemplate.Labels = make(map[string]string)
	}
	podTemplate.Labels[utils.CollectorPodLabelKey] = utils.CollectorPodLabelValue
}

func filterNonCredentialEnv(env []corev1.EnvVar) []corev1.EnvVar {
	if len(env) == 0 {
		return nil
	}
	filtered := make([]corev1.EnvVar, 0, len(env))
	for _, e := range env {
		if utils.IsCollectorCredentialEnvName(e.Name) {
			continue
		}
		filtered = append(filtered, e)
	}
	return filtered
}

func collectorRestrictedSecurityContext() *corev1.SecurityContext {
	allowPrivilegeEscalation := false
	runAsNonRoot := true
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: &allowPrivilegeEscalation,
		RunAsNonRoot:             &runAsNonRoot,
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}
