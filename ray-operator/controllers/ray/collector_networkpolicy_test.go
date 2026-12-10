package ray

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	rayv1alpha1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1alpha1" //nolint:staticcheck // RayHistoryServer is intentionally introduced in the v1alpha1 API.
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

func TestBuildCollectorEgressNetworkPolicy(t *testing.T) {
	policy := buildCollectorEgressNetworkPolicy("team-a")
	require.Equal(t, utils.CollectorEgressNetworkPolicyName, policy.Name)
	require.Equal(t, "team-a", policy.Namespace)
	require.Equal(t, utils.CollectorPodLabelValue, policy.Spec.PodSelector.MatchLabels[utils.CollectorPodLabelKey])
	require.Equal(t, []networkingv1.PolicyType{networkingv1.PolicyTypeEgress}, policy.Spec.PolicyTypes)
	require.Len(t, policy.Spec.Egress, 3)

	var hasDashboard, has443, has9000 bool
	for _, rule := range policy.Spec.Egress {
		for _, port := range rule.Ports {
			if port.Port == nil {
				continue
			}
			switch port.Port.IntVal {
			case utils.DefaultDashboardPort:
				hasDashboard = true
			case 443:
				has443 = true
			case 9000:
				has9000 = true
			}
		}
	}
	require.True(t, hasDashboard)
	require.True(t, has443)
	require.True(t, has9000)
}

func TestCollectorNetworkPolicyLifecycle(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayClusterHistoryServer, true)

	scheme := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(scheme))
	require.NoError(t, rayv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, networkingv1.AddToScheme(scheme))

	namespace := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-a",
			Labels: map[string]string{utils.CollectorOptInNamespaceLabelKey: "true"},
		},
	}
	hs := &rayv1alpha1.RayHistoryServer{
		ObjectMeta: metav1.ObjectMeta{Name: rayHistoryServerSingletonName},
		Spec: rayv1alpha1.RayHistoryServerSpec{
			Storage: &rayv1alpha1.HistoryServerStorage{
				Type: rayv1alpha1.HistoryServerStorageS3,
				S3:   &rayv1alpha1.HistoryServerS3Storage{Bucket: "b", Region: "us-east-1"},
			},
		},
		Status: rayv1alpha1.RayHistoryServerStatus{
			Conditions: []metav1.Condition{{
				Type:   string(rayv1alpha1.RayHistoryServerConfigurationValid),
				Status: metav1.ConditionTrue,
			}},
		},
	}
	cluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "team-a"},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{},
			NetworkPolicy: &rayv1.NetworkPolicyConfig{Mode: func() *rayv1.NetworkPolicyMode {
				mode := rayv1.NetworkPolicyDenyAllEgress
				return &mode
			}()},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(namespace, hs, cluster).Build()
	controller := &CollectorNetworkPolicyController{
		Client:                         c,
		APIReader:                      c,
		Scheme:                         scheme,
		HistoryServerOperatorNamespace: "redhat-ods-applications",
		CollectorImage:                 "quay.io/collector:latest",
	}

	ctx := context.Background()
	require.NoError(t, controller.reconcileNamespaceCollectorEgress(ctx, "team-a"))

	policy := &networkingv1.NetworkPolicy{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "team-a", Name: utils.CollectorEgressNetworkPolicyName}, policy))
	require.True(t, isCollectorEgressNetworkPolicyManaged(policy))

	cluster.Labels = map[string]string{utils.CollectorOptOutLabelKey: "true"}
	require.NoError(t, c.Update(ctx, cluster))
	require.NoError(t, controller.reconcileNamespaceCollectorEgress(ctx, "team-a"))
	require.Error(t, c.Get(ctx, client.ObjectKey{Namespace: "team-a", Name: utils.CollectorEgressNetworkPolicyName}, policy))
}

func TestNamespaceRequiresCollectorEgressNetworkPolicyManaged(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayClusterHistoryServer, true)

	scheme := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(scheme))
	require.NoError(t, rayv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-b",
			Labels: map[string]string{utils.CollectorOptInNamespaceLabelKey: "true"},
		},
	}
	hs := &rayv1alpha1.RayHistoryServer{
		ObjectMeta: metav1.ObjectMeta{Name: rayHistoryServerSingletonName},
		Spec: rayv1alpha1.RayHistoryServerSpec{
			Storage: &rayv1alpha1.HistoryServerStorage{
				Type: rayv1alpha1.HistoryServerStorageS3,
				S3:   &rayv1alpha1.HistoryServerS3Storage{Bucket: "b", Region: "us-east-1"},
			},
		},
		Status: rayv1alpha1.RayHistoryServerStatus{
			Conditions: []metav1.Condition{{
				Type:   string(rayv1alpha1.RayHistoryServerConfigurationValid),
				Status: metav1.ConditionTrue,
			}},
		},
	}
	cluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "managed", Namespace: "team-b"},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{},
			NetworkPolicy: &rayv1.NetworkPolicyConfig{Mode: func() *rayv1.NetworkPolicyMode {
				mode := rayv1.NetworkPolicyDenyAll
				return &mode
			}()},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ns, hs, cluster).Build()

	needed, err := namespaceRequiresCollectorEgressNetworkPolicy(context.Background(), c, "team-b", "redhat-ods-applications", "quay.io/collector:latest")
	require.NoError(t, err)
	require.True(t, needed)
}
