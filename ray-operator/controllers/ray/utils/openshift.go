// TODO: This file is a transitional shim for OpenShift-specific Route creation. Once Gateway API
// support is mature and the Route-based backward compatibility window closes, this file and all
// associated OpenShift-specific code paths should be removed. See the roadmap summary at:
// https://github.com/ray-project/kuberay/pull/4365#issuecomment-4143407845

package utils

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

const (
	DefaultRHOAIMonitoringNamespace          = "redhat-ods-monitoring"
	RHOAIMonitoringNamespaceEnv              = "RHOAI_MONITORING_NAMESPACE"
	DefaultRHOAIMonitoringCollectorComponent = "opentelemetry-collector"
	RHOAIMonitoringCollectorComponentEnv     = "RHOAI_MONITORING_COLLECTOR_COMPONENT"
	DefaultRHOAIMonitoringCollectorInstance  = "redhat-ods-monitoring.data-science-collector"
	RHOAIMonitoringCollectorInstanceEnv      = "RHOAI_MONITORING_COLLECTOR_INSTANCE"
)

// GetRHOAIMonitoringNamespace returns the namespace used by RHOAI monitoring.
// Deployments may override the standard namespace through the operator environment.
func GetRHOAIMonitoringNamespace() string {
	if namespace := strings.TrimSpace(os.Getenv(RHOAIMonitoringNamespaceEnv)); namespace != "" {
		return namespace
	}
	return DefaultRHOAIMonitoringNamespace
}

func GetRHOAIMonitoringCollectorLabels() map[string]string {
	component := strings.TrimSpace(os.Getenv(RHOAIMonitoringCollectorComponentEnv))
	if component == "" {
		component = DefaultRHOAIMonitoringCollectorComponent
	}
	instance := strings.TrimSpace(os.Getenv(RHOAIMonitoringCollectorInstanceEnv))
	if instance == "" {
		instance = DefaultRHOAIMonitoringCollectorInstance
	}
	return map[string]string{
		"app.kubernetes.io/component": component,
		"app.kubernetes.io/instance":  instance,
	}
}

// openShiftAPIGroups lists the API groups used to detect an OpenShift cluster.
// We check for specific well-known groups rather than using a broad suffix match
// (e.g. strings.HasSuffix(".openshift.io")) to avoid false positives from custom
// CRDs that happen to use the openshift.io domain but don't indicate a real
// OpenShift installation. Any one of these groups being present is sufficient.
var openShiftAPIGroups = []string{
	"route.openshift.io",
	"security.openshift.io",
	"config.openshift.io",
}

// IsOpenShiftCluster detects if the cluster is OpenShift by checking for OpenShift-specific API groups.
// This function is called once at operator startup and the result is stored in reconciler options.
// Returns an error if cluster type cannot be determined, since downstream behavior (e.g. Route
// vs Ingress creation) depends on this check being accurate.
func IsOpenShiftCluster(config *rest.Config) (bool, error) {
	if config == nil {
		return false, fmt.Errorf("REST config is nil")
	}
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(config)
	if err != nil {
		return false, fmt.Errorf("failed to create discovery client: %w", err)
	}
	apiGroups, err := discoveryClient.ServerGroups()
	if err != nil {
		return false, fmt.Errorf("failed to retrieve server API groups: %w", err)
	}
	for _, group := range apiGroups.Groups {
		if slices.Contains(openShiftAPIGroups, group.Name) {
			return true, nil
		}
	}
	return false, nil
}

// EnsureOpenShiftRayClusterSecurity applies the OpenShift security contract to
// a RayCluster. It is idempotent and preserves explicit native fields.
func EnsureOpenShiftRayClusterSecurity(cluster *rayv1.RayCluster) {
	if cluster.Annotations == nil {
		cluster.Annotations = map[string]string{}
	}
	cluster.Annotations[EnableSecureTrustedNetworkAnnotationKey] = "true"
	EnsureOpenShiftRayClusterMTLS(cluster)
	EnsureOpenShiftRayClusterNetworkPolicy(cluster)
	if cluster.Spec.HeadGroupSpec.EnableIngress == nil {
		disabled := false
		cluster.Spec.HeadGroupSpec.EnableIngress = &disabled
	}
}

// EnsureOpenShiftRayClusterMTLS enables mTLS by default without overriding an
// explicit TLSOptions value.
func EnsureOpenShiftRayClusterMTLS(cluster *rayv1.RayCluster) {
	if cluster.Spec.TLSOptions == nil {
		enabled := true
		cluster.Spec.TLSOptions = &rayv1.TLSOptions{Enabled: &enabled}
	}
}

// EnsureOpenShiftRayClusterNetworkPolicy adds platform defaults without
// overriding an explicit NetworkPolicy configuration.
func EnsureOpenShiftRayClusterNetworkPolicy(cluster *rayv1.RayCluster) {
	if cluster.Spec.NetworkPolicy == nil {
		ensureOpenShiftNetworkPolicy(&cluster.Spec)
	}
}

func ensureOpenShiftNetworkPolicy(spec *rayv1.RayClusterSpec) {
	mode := rayv1.NetworkPolicyDenyAllIngress
	spec.NetworkPolicy = &rayv1.NetworkPolicyConfig{Mode: &mode, Head: &rayv1.NetworkPolicyRules{}}
	tcp := corev1.ProtocolTCP
	dashboardPort := EffectiveRayStartParamPort(spec.HeadGroupSpec.RayStartParams, "dashboard-port", DefaultDashboardPort)
	port := func(value int32) networkingv1.NetworkPolicyPort {
		p := intstr.FromInt32(value)
		return networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &p}
	}
	appendIngress := func(rules []networkingv1.NetworkPolicyIngressRule, rule networkingv1.NetworkPolicyIngressRule) []networkingv1.NetworkPolicyIngressRule {
		for _, existing := range rules {
			if reflect.DeepEqual(existing, rule) {
				return rules
			}
		}
		return append(rules, rule)
	}
	// TODO(ODH NetworkPolicy): ODH workbench Pods have stable controller-owned
	// labels (opendatahub.io/workbenches=true and
	// opendatahub.io/odh-managed=true), but this rule remains broad for now.
	// Removing the empty selector would tighten workbench access while breaking
	// supported clusterSelector RayJob submitters that do not receive the Ray
	// origin label. Cross-namespace workbench access is not supported.
	// DefaultClientPort is fixed: KubeRay exposes the Ray client service on
	// 10001, and users cannot configure this port through RayStartParams.
	spec.NetworkPolicy.Head.IngressRules = appendIngress(spec.NetworkPolicy.Head.IngressRules, networkingv1.NetworkPolicyIngressRule{
		From:  []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{}}},
		Ports: []networkingv1.NetworkPolicyPort{port(dashboardPort), port(DefaultClientPort)},
	})
	spec.NetworkPolicy.Head.IngressRules = appendIngress(spec.NetworkPolicy.Head.IngressRules, networkingv1.NetworkPolicyIngressRule{
		From: []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{
			MatchLabels: map[string]string{
				RayOriginatedFromCRDLabelKey: RayOriginatedFromCRDLabelValue(RayJobCRD),
			},
		}}},
		Ports: []networkingv1.NetworkPolicyPort{port(dashboardPort)},
	})
	spec.NetworkPolicy.Head.IngressRules = appendIngress(spec.NetworkPolicy.Head.IngressRules, networkingv1.NetworkPolicyIngressRule{
		// TODO(ODH NetworkPolicy): The Ray head kube-rbac-proxy caller for 8443
		// is not established. The Gateway data path targets the dashboard
		// Service/port, not this Ray head port, so retain this compatibility rule
		// until direct 8443 callers are ruled out in a deployed environment.
		Ports: []networkingv1.NetworkPolicyPort{port(8443)},
	})
	namespaces := []string{}
	appendNamespace := func(namespace string) {
		if namespace != "" && !slices.Contains(namespaces, namespace) {
			namespaces = append(namespaces, namespace)
		}
	}
	appendNamespace(os.Getenv("APPLICATION_NAMESPACE"))
	appendNamespace(os.Getenv("POD_NAMESPACE"))
	if len(namespaces) == 0 {
		namespaces = []string{"redhat-ods-applications", "opendatahub"}
	}
	operatorPeer := networkingv1.NetworkPolicyPeer{
		PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{KubernetesApplicationNameLabelKey: ApplicationName}},
		NamespaceSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key: corev1.LabelMetadataName, Operator: metav1.LabelSelectorOpIn, Values: namespaces,
		}}},
	}
	spec.NetworkPolicy.Head.IngressRules = appendIngress(spec.NetworkPolicy.Head.IngressRules, networkingv1.NetworkPolicyIngressRule{
		From: []networkingv1.NetworkPolicyPeer{operatorPeer}, Ports: []networkingv1.NetworkPolicyPort{port(dashboardPort), port(DefaultClientPort)},
	})
	gatewayNamespace := GetGatewayNamespace()
	gatewayName := GetGatewayName()
	gatewayPeer := networkingv1.NetworkPolicyPeer{
		NamespaceSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
			Key: corev1.LabelMetadataName, Operator: metav1.LabelSelectorOpIn, Values: []string{gatewayNamespace},
		}}},
		PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
			"gateway.networking.k8s.io/gateway-name": gatewayName,
		}},
	}
	spec.NetworkPolicy.Head.IngressRules = appendIngress(spec.NetworkPolicy.Head.IngressRules, networkingv1.NetworkPolicyIngressRule{
		From:  []networkingv1.NetworkPolicyPeer{gatewayPeer},
		Ports: []networkingv1.NetworkPolicyPort{port(dashboardPort)},
	})
}

// ShouldUseIngressOnOpenShift determines if Ingress should be used instead of Route on OpenShift.
func ShouldUseIngressOnOpenShift() bool {
	return strings.ToLower(os.Getenv(USE_INGRESS_ON_OPENSHIFT)) == "true"
}
