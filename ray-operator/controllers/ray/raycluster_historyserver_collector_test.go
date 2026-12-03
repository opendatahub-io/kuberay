package ray

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	rayv1alpha1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1alpha1" //nolint:staticcheck // RayHistoryServer is intentionally introduced in the v1alpha1 API.
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

func TestBuildManagedCollectorConfigS3(t *testing.T) {
	hs := &rayv1alpha1.RayHistoryServer{
		Spec: rayv1alpha1.RayHistoryServerSpec{
			Storage: &rayv1alpha1.HistoryServerStorage{
				Type:    rayv1alpha1.HistoryServerStorageS3,
				RootDir: "sessions",
				CredentialsSecret: &corev1.SecretReference{
					Name: "ray-history-storage",
				},
				S3: &rayv1alpha1.HistoryServerS3Storage{
					Bucket:   "history",
					Region:   "eu-west-1",
					Endpoint: "https://objects.example:9443",
				},
			},
		},
	}

	cfg, err := buildManagedCollectorConfig(hs, "operator", "team-a", "quay.io/collector:latest")
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.Equal(t, "quay.io/collector:latest", cfg.DefaultImage)
	require.Len(t, cfg.CredentialEnvFrom, 1)
	require.Equal(t, "ray-history-storage", cfg.CredentialEnvFrom[0].SecretRef.Name)

	env := envMap(cfg.StorageEnv)
	require.Equal(t, "s3", env["STORAGE_BACKEND"].Value)
	require.Equal(t, "sessions", env["STORAGE_ROOT_DIR"].Value)
	require.Equal(t, "history", env["S3_BUCKET"].Value)
	require.Equal(t, "eu-west-1", env["S3_REGION"].Value)
	require.Equal(t, "true", env["S3FORCE_PATH_STYLE"].Value)
}

func TestIsCollectorOptIn(t *testing.T) {
	tests := []struct {
		name   string
		labels map[string]string
		want   bool
	}{
		{name: "missing", want: false},
		{name: "true", labels: map[string]string{utils.CollectorOptInNamespaceLabelKey: "true"}, want: true},
		{name: "case insensitive", labels: map[string]string{utils.CollectorOptInNamespaceLabelKey: " TRUE "}, want: true},
		{name: "false", labels: map[string]string{utils.CollectorOptInNamespaceLabelKey: "false"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, utils.IsCollectorOptIn(tt.labels))
		})
	}
}

func TestCollectorNamespaceWatchPredicate(t *testing.T) {
	p := collectorNamespaceWatchPredicate()
	oldNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
	newNamespace := oldNamespace.DeepCopy()
	newNamespace.Labels = map[string]string{utils.CollectorOptInNamespaceLabelKey: "true"}

	require.True(t, p.Update(event.UpdateEvent{ObjectOld: oldNamespace, ObjectNew: newNamespace}))
	require.False(t, p.Update(event.UpdateEvent{ObjectOld: newNamespace, ObjectNew: newNamespace.DeepCopy()}))
}

func TestBuildCollectorContainerManagedOverridesUserCredentials(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayClusterHistoryServer, true)

	managed := &common.ManagedCollectorConfig{
		DefaultImage: "quay.io/managed/collector:latest",
		StorageEnv: []corev1.EnvVar{
			{Name: utils.STORAGE_BACKEND, Value: "s3"},
			{Name: utils.S3_BUCKET, Value: "managed-bucket"},
		},
		CredentialEnvFrom: []corev1.EnvFromSource{{
			SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "ray-history-storage"}},
		}},
	}

	user := &rayv1.CollectorOptions{
		Env: []corev1.EnvVar{
			{Name: utils.STORAGE_BACKEND, Value: "gcs"},
			{Name: utils.GCS_BUCKET, Value: "user-bucket"},
			{Name: "AWS_ACCESS_KEY_ID", Value: "must-be-ignored"},
		},
	}

	container := common.BuildCollectorContainer(user, managed, rayv1.HeadNode, "cluster", "default", "cluster-head.default.svc", nil)
	require.Equal(t, "quay.io/managed/collector:latest", container.Image)
	require.Len(t, container.EnvFrom, 1)
	require.Equal(t, "ray-history-storage", container.EnvFrom[0].SecretRef.Name)

	env := envMap(container.Env)
	require.Equal(t, "s3", env[utils.STORAGE_BACKEND].Value)
	require.Equal(t, "managed-bucket", env[utils.S3_BUCKET].Value)
	require.NotContains(t, env, "AWS_ACCESS_KEY_ID")
	require.NotContains(t, env, utils.GCS_BUCKET)

	require.NotNil(t, container.SecurityContext)
	require.NotNil(t, container.SecurityContext.RunAsNonRoot)
	require.True(t, *container.SecurityContext.RunAsNonRoot)
	require.Len(t, container.Ports, 1)
	require.Equal(t, int32(8084), container.Ports[0].ContainerPort)
}

func TestAssertCollectorCredentialsSecretAdoptable(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(scheme))

	cluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workload",
			Namespace: "team-a",
			UID:       types.UID("cluster-uid"),
		},
	}
	cluster.SetGroupVersionKind(rayv1.SchemeGroupVersion.WithKind("RayCluster"))

	t.Run("owned by cluster", func(t *testing.T) {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "ray-history-storage", Namespace: "team-a"}}
		require.NoError(t, controllerutil.SetControllerReference(cluster, secret, scheme))
		require.NoError(t, assertCollectorCredentialsSecretAdoptable(secret, cluster))
	})

	t.Run("managed label", func(t *testing.T) {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ray-history-storage",
				Namespace: "team-a",
				Labels:    map[string]string{utils.CollectorManagedStorageLabelKey: utils.CollectorManagedStorageLabelValue},
			},
		}
		require.NoError(t, assertCollectorCredentialsSecretAdoptable(secret, cluster))
	})

	t.Run("foreign controller", func(t *testing.T) {
		other := cluster.DeepCopy()
		other.Name = "other"
		other.UID = "other-uid"
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "ray-history-storage", Namespace: "team-a"}}
		require.NoError(t, controllerutil.SetControllerReference(other, secret, scheme))
		require.ErrorContains(t, assertCollectorCredentialsSecretAdoptable(secret, cluster), "controlled by")
	})

	t.Run("unrelated secret", func(t *testing.T) {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "ray-history-storage", Namespace: "team-a"}}
		require.ErrorContains(t, assertCollectorCredentialsSecretAdoptable(secret, cluster), "not managed")
	})
}

func envMap(env []corev1.EnvVar) map[string]corev1.EnvVar {
	out := make(map[string]corev1.EnvVar, len(env))
	for _, item := range env {
		out[item.Name] = item
	}
	return out
}
