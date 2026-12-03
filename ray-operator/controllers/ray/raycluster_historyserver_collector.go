package ray

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	rayv1alpha1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1alpha1" //nolint:staticcheck // RayHistoryServer is intentionally introduced in the v1alpha1 API.
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

const rayHistoryServerSingletonName = "default"

func (r *RayClusterReconciler) resolveManagedCollectorConfig(ctx context.Context, cluster *rayv1.RayCluster) (*common.ManagedCollectorConfig, error) {
	managed, hs, err := resolveManagedCollectorConfigReader(ctx, r.APIReader, cluster, r.options.HistoryServerOperatorNamespace, r.options.HistoryServerCollectorImage)
	if err != nil || hs == nil {
		return managed, err
	}
	if err := r.ensureCollectorCredentialsSecret(ctx, cluster, hs); err != nil {
		return nil, err
	}
	return buildManagedCollectorConfig(hs, r.options.HistoryServerOperatorNamespace, cluster.Namespace, r.options.HistoryServerCollectorImage)
}

// resolveManagedCollectorConfigReader resolves managed collector configuration without
// mutating cluster namespace Secrets (for network policy and injection decisions).
func resolveManagedCollectorConfigReader(
	ctx context.Context,
	reader client.Reader,
	cluster *rayv1.RayCluster,
	operatorNamespace,
	collectorImage string,
) (*common.ManagedCollectorConfig, *rayv1alpha1.RayHistoryServer, error) {
	if !features.Enabled(features.RayClusterHistoryServer) {
		return nil, nil, nil
	}

	namespace := &corev1.Namespace{}
	if err := reader.Get(ctx, client.ObjectKey{Name: cluster.Namespace}, namespace); err != nil {
		return &common.ManagedCollectorConfig{Disabled: true}, nil, fmt.Errorf("read RayCluster namespace: %w", err)
	}
	if !utils.IsCollectorOptIn(namespace.Labels) {
		return &common.ManagedCollectorConfig{Disabled: true}, nil, nil
	}
	if operatorNamespace == "" {
		return &common.ManagedCollectorConfig{}, nil, nil
	}

	hs := &rayv1alpha1.RayHistoryServer{}
	if err := reader.Get(ctx, client.ObjectKey{Name: rayHistoryServerSingletonName}, hs); err != nil {
		if apierrors.IsNotFound(err) {
			return &common.ManagedCollectorConfig{}, nil, nil
		}
		return &common.ManagedCollectorConfig{Disabled: true}, nil, err
	}
	if !historyServerConfigurationValid(hs) {
		return nil, nil, nil
	}
	managed, err := buildManagedCollectorConfig(hs, operatorNamespace, cluster.Namespace, collectorImage)
	return managed, hs, err
}

func historyServerConfigurationValid(hs *rayv1alpha1.RayHistoryServer) bool {
	for _, condition := range hs.Status.Conditions {
		if condition.Type == string(rayv1alpha1.RayHistoryServerConfigurationValid) {
			return condition.Status == metav1.ConditionTrue
		}
	}
	return false
}

func buildManagedCollectorConfig(hs *rayv1alpha1.RayHistoryServer, operatorNamespace, clusterNamespace, collectorImage string) (*common.ManagedCollectorConfig, error) {
	storage := hs.Spec.Storage
	if storage == nil {
		return nil, fmt.Errorf("rayhistoryserver.spec.storage is required")
	}

	cfg := &common.ManagedCollectorConfig{DefaultImage: collectorImage}
	add := func(name, value string) {
		cfg.StorageEnv = append(cfg.StorageEnv, corev1.EnvVar{Name: name, Value: value})
	}

	add("STORAGE_BACKEND", strings.ToLower(string(storage.Type)))
	add("STORAGE_ROOT_DIR", storage.RootDir)

	switch storage.Type {
	case rayv1alpha1.HistoryServerStorageS3:
		if storage.S3 == nil || storage.S3.Bucket == "" || storage.S3.Region == "" {
			return nil, fmt.Errorf("rayhistoryserver storage.s3.bucket and storage.s3.region are required")
		}
		add("S3_BUCKET", storage.S3.Bucket)
		add("S3_REGION", storage.S3.Region)
		add("S3_ENDPOINT", storage.S3.Endpoint)
		add("S3DISABLE_SSL", "false")
		if storage.S3.Endpoint != "" {
			add("S3FORCE_PATH_STYLE", "true")
		}
	case rayv1alpha1.HistoryServerStorageGCS:
		if storage.GCS == nil || storage.GCS.Bucket == "" {
			return nil, fmt.Errorf("rayhistoryserver storage.gcs.bucket is required")
		}
		add("GCS_BUCKET", storage.GCS.Bucket)
		if storage.CredentialsSecret != nil && storage.CredentialsSecret.Name != "" {
			secretName := storage.CredentialsSecret.Name
			cfg.PodVolumes = append(cfg.PodVolumes, corev1.Volume{
				Name: "ray-history-collector-gcs-credentials",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName: secretName,
						Items:      []corev1.KeyToPath{{Key: "credentials.json", Path: "credentials.json"}},
					},
				},
			})
			cfg.CollectorVolumeMounts = append(cfg.CollectorVolumeMounts, corev1.VolumeMount{
				Name:      "ray-history-collector-gcs-credentials",
				MountPath: "/etc/ray-history-collector/gcs",
				ReadOnly:  true,
			})
			add("GOOGLE_APPLICATION_CREDENTIALS", "/etc/ray-history-collector/gcs/credentials.json")
		}
	case rayv1alpha1.HistoryServerStorageAzureBlob:
		if storage.AzureBlob == nil || storage.AzureBlob.Container == "" {
			return nil, fmt.Errorf("rayhistoryserver storage.azureBlob.container is required")
		}
		mode := strings.ToLower(strings.TrimSpace(storage.AzureBlob.AuthMode))
		if mode == "" {
			mode = "default"
		}
		add("AZURE_STORAGE_CONTAINER", storage.AzureBlob.Container)
		add("AZURE_STORAGE_AUTH_MODE", mode)
		if mode != "connection_string" && storage.AzureBlob.AccountURL != "" {
			add("AZURE_STORAGE_ACCOUNT_URL", storage.AzureBlob.AccountURL)
		}
	default:
		return nil, fmt.Errorf("unsupported rayhistoryserver storage backend %q", storage.Type)
	}

	if ref := storage.CredentialsSecret; ref != nil && ref.Name != "" && storage.Type != rayv1alpha1.HistoryServerStorageGCS {
		cfg.CredentialEnvFrom = append(cfg.CredentialEnvFrom, corev1.EnvFromSource{
			SecretRef: &corev1.SecretEnvSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: ref.Name},
			},
		})
		_ = clusterNamespace
		_ = operatorNamespace
	}

	return cfg, nil
}

func (r *RayClusterReconciler) ensureCollectorCredentialsSecret(ctx context.Context, cluster *rayv1.RayCluster, hs *rayv1alpha1.RayHistoryServer) error {
	storage := hs.Spec.Storage
	if storage == nil || storage.CredentialsSecret == nil || storage.CredentialsSecret.Name == "" {
		return nil
	}

	operatorNamespace := r.options.HistoryServerOperatorNamespace
	if storage.CredentialsSecret.Namespace != "" && storage.CredentialsSecret.Namespace != operatorNamespace {
		return fmt.Errorf("storage.credentialsSecret must reference a Secret in the KubeRay operator namespace %q", operatorNamespace)
	}

	source := &corev1.Secret{}
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: operatorNamespace, Name: storage.CredentialsSecret.Name}, source); err != nil {
		return fmt.Errorf("read storage.credentialsSecret: %w", err)
	}

	desired := source.DeepCopy()
	desired.Namespace = cluster.Namespace
	desired.ResourceVersion = ""
	desired.UID = ""
	desired.CreationTimestamp = metav1.Time{}
	desired.ManagedFields = nil
	if desired.Labels == nil {
		desired.Labels = make(map[string]string)
	}
	desired.Labels[utils.CollectorManagedStorageLabelKey] = utils.CollectorManagedStorageLabelValue

	if err := controllerutil.SetOwnerReference(cluster, desired, r.Scheme); err != nil {
		return err
	}

	existing := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: storage.CredentialsSecret.Name}, existing)
	if apierrors.IsNotFound(err) {
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}

	if err := assertCollectorCredentialsSecretAdoptable(existing, cluster); err != nil {
		return err
	}

	existing.Data = desired.Data
	existing.Type = desired.Type
	if existing.Labels == nil {
		existing.Labels = make(map[string]string)
	}
	existing.Labels[utils.CollectorManagedStorageLabelKey] = utils.CollectorManagedStorageLabelValue
	existing.Annotations = desired.Annotations
	if err := controllerutil.SetOwnerReference(cluster, existing, r.Scheme); err != nil {
		return err
	}
	return r.Update(ctx, existing)
}

// assertCollectorCredentialsSecretAdoptable refuses to mutate Secrets that are not owned by this
// RayCluster (or previously marked as operator-managed collector credentials).
func assertCollectorCredentialsSecretAdoptable(secret *corev1.Secret, cluster *rayv1.RayCluster) error {
	if secret == nil || cluster == nil {
		return nil
	}
	if owner := metav1.GetControllerOf(secret); owner != nil {
		if owner.APIVersion == rayv1.SchemeGroupVersion.String() && owner.Kind == "RayCluster" && owner.UID == cluster.UID {
			return nil
		}
		return fmt.Errorf("credentials secret %q is controlled by %s %q", secret.Name, owner.Kind, owner.Name)
	}
	if secret.Labels != nil && secret.Labels[utils.CollectorManagedStorageLabelKey] == utils.CollectorManagedStorageLabelValue {
		return nil
	}
	return fmt.Errorf("credentials secret %q already exists and is not managed by RayCluster %q", secret.Name, cluster.Name)
}

func (r *RayClusterReconciler) mapRayHistoryServerToRayClusters(ctx context.Context, obj client.Object) []reconcile.Request {
	if !features.Enabled(features.RayClusterHistoryServer) {
		return nil
	}
	hs, ok := obj.(*rayv1alpha1.RayHistoryServer)
	if !ok || hs.Name != rayHistoryServerSingletonName {
		return nil
	}

	var clusters rayv1.RayClusterList
	if err := r.List(ctx, &clusters); err != nil {
		return nil
	}
	requests := make([]reconcile.Request, 0, len(clusters.Items))
	for i := range clusters.Items {
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      clusters.Items[i].Name,
				Namespace: clusters.Items[i].Namespace,
			},
		})
	}
	return requests
}

func (r *RayClusterReconciler) mapNamespaceToRayClusters(ctx context.Context, obj client.Object) []reconcile.Request {
	namespace, ok := obj.(*corev1.Namespace)
	if !ok {
		return nil
	}

	var clusters rayv1.RayClusterList
	if err := r.List(ctx, &clusters, client.InNamespace(namespace.Name)); err != nil {
		return nil
	}
	requests := make([]reconcile.Request, 0, len(clusters.Items))
	for i := range clusters.Items {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{
			Name:      clusters.Items[i].Name,
			Namespace: clusters.Items[i].Namespace,
		}})
	}
	return requests
}

func collectorNamespaceWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		DeleteFunc: func(event.DeleteEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNamespace, okOld := e.ObjectOld.(*corev1.Namespace)
			newNamespace, okNew := e.ObjectNew.(*corev1.Namespace)
			if !okOld || !okNew {
				return false
			}
			return utils.IsCollectorOptIn(oldNamespace.Labels) != utils.IsCollectorOptIn(newNamespace.Labels)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func rayHistoryServerCollectorWatchPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			hs, ok := e.Object.(*rayv1alpha1.RayHistoryServer)
			return ok && hs.Name == rayHistoryServerSingletonName
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			hs, ok := e.Object.(*rayv1alpha1.RayHistoryServer)
			return ok && hs.Name == rayHistoryServerSingletonName
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldHS, okOld := e.ObjectOld.(*rayv1alpha1.RayHistoryServer)
			newHS, okNew := e.ObjectNew.(*rayv1alpha1.RayHistoryServer)
			if !okOld || !okNew || newHS.Name != rayHistoryServerSingletonName {
				return false
			}
			if oldHS.Generation != newHS.Generation {
				return true
			}
			return historyServerConfigurationValid(oldHS) != historyServerConfigurationValid(newHS)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}
