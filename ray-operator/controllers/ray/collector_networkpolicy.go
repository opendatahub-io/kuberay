package ray

import (
	"context"
	"fmt"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

func buildCollectorEgressNetworkPolicy(namespace string) *networkingv1.NetworkPolicy {
	egressPort := func(port int32, protocol corev1.Protocol) networkingv1.NetworkPolicyPort {
		return networkingv1.NetworkPolicyPort{
			Protocol: &protocol,
			Port:     new(intstr.FromInt32(port)),
		}
	}
	dnsPorts := []networkingv1.NetworkPolicyPort{
		egressPort(53, corev1.ProtocolUDP),
		egressPort(53, corev1.ProtocolTCP),
		egressPort(5353, corev1.ProtocolUDP),
		egressPort(5353, corev1.ProtocolTCP),
	}

	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      utils.CollectorEgressNetworkPolicyName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by":       "kuberay-operator",
				utils.CollectorNetworkPolicyLabelKey: utils.CollectorNetworkPolicyLabelValue,
			},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					utils.CollectorPodLabelKey: utils.CollectorPodLabelValue,
				},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress: []networkingv1.NetworkPolicyEgressRule{
				{Ports: dnsPorts},
				{Ports: []networkingv1.NetworkPolicyPort{egressPort(utils.DefaultDashboardPort, corev1.ProtocolTCP)}},
				{Ports: []networkingv1.NetworkPolicyPort{
					egressPort(443, corev1.ProtocolTCP),
					egressPort(9000, corev1.ProtocolTCP),
				}},
			},
		},
	}
}

func isCollectorEgressNetworkPolicyManaged(policy *networkingv1.NetworkPolicy) bool {
	return policy != nil && policy.Labels != nil &&
		policy.Labels[utils.CollectorNetworkPolicyLabelKey] == utils.CollectorNetworkPolicyLabelValue
}

func clusterRestrictsEgress(cluster *rayv1.RayCluster) bool {
	if cluster.Spec.NetworkPolicy == nil {
		return false
	}
	mode := rayv1.NetworkPolicyDenyAll
	if cluster.Spec.NetworkPolicy.Mode != nil {
		mode = *cluster.Spec.NetworkPolicy.Mode
	}
	return mode == rayv1.NetworkPolicyDenyAll || mode == rayv1.NetworkPolicyDenyAllEgress
}

func collectorInjectionDesiredForCluster(
	ctx context.Context,
	reader client.Reader,
	cluster *rayv1.RayCluster,
	operatorNamespace,
	collectorImage string,
) (bool, error) {
	managed, _, err := resolveManagedCollectorConfigReader(ctx, reader, cluster, operatorNamespace, collectorImage)
	if err != nil {
		return false, err
	}
	return common.CollectorInjectionEnabled(*cluster, managed), nil
}

// namespaceRequiresCollectorEgressNetworkPolicy reports whether the namespace needs a
// collector egress policy. The policy is created only when at least one collector-enabled
// RayCluster also enables egress restriction, so managed OpenShift profiles that keep
// egress permissive (DenyAllIngress) are unaffected.
func namespaceRequiresCollectorEgressNetworkPolicy(
	ctx context.Context,
	c client.Client,
	namespace,
	operatorNamespace,
	collectorImage string,
) (bool, error) {
	if !features.Enabled(features.RayClusterHistoryServer) {
		return false, nil
	}

	clusters := &rayv1.RayClusterList{}
	if err := c.List(ctx, clusters, client.InNamespace(namespace)); err != nil {
		return false, err
	}
	for i := range clusters.Items {
		cluster := &clusters.Items[i]
		if cluster.DeletionTimestamp != nil {
			continue
		}
		if manager := utils.ManagedByExternalController(cluster.Spec.ManagedBy); manager != nil {
			continue
		}
		desired, err := collectorInjectionDesiredForCluster(ctx, c, cluster, operatorNamespace, collectorImage)
		if err != nil {
			return false, err
		}
		if desired && clusterRestrictsEgress(cluster) {
			return true, nil
		}
	}
	return false, nil
}

func (r *CollectorNetworkPolicyController) reconcileNamespaceCollectorEgress(ctx context.Context, namespace string) error {
	needed, err := namespaceRequiresCollectorEgressNetworkPolicy(ctx, r.Client, namespace, r.HistoryServerOperatorNamespace, r.CollectorImage)
	if err != nil {
		return err
	}

	key := client.ObjectKey{Namespace: namespace, Name: utils.CollectorEgressNetworkPolicyName}
	existing := &networkingv1.NetworkPolicy{}
	getErr := r.Get(ctx, key, existing)

	if !needed {
		if apierrors.IsNotFound(getErr) {
			return nil
		}
		if getErr != nil {
			return getErr
		}
		if !isCollectorEgressNetworkPolicyManaged(existing) {
			return nil
		}
		return client.IgnoreNotFound(r.Delete(ctx, existing))
	}

	desired := buildCollectorEgressNetworkPolicy(namespace)
	normalizeNetworkPolicyPorts(&desired.Spec)

	if apierrors.IsNotFound(getErr) {
		return r.Create(ctx, desired)
	}
	if getErr != nil {
		return getErr
	}
	if !isCollectorEgressNetworkPolicyManaged(existing) {
		return fmt.Errorf("NetworkPolicy %s/%s already exists and is not managed by the collector egress controller", namespace, desired.Name)
	}
	if reflect.DeepEqual(existing.Spec, desired.Spec) && reflect.DeepEqual(existing.Labels, desired.Labels) {
		return nil
	}
	existing.Spec = desired.Spec
	existing.Labels = desired.Labels
	return r.Update(ctx, existing)
}
