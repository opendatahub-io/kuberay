package ray

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	rayv1alpha1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1alpha1" //nolint:staticcheck // RayHistoryServer is intentionally introduced in the v1alpha1 API.
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

// CollectorNetworkPolicyController maintains one egress NetworkPolicy per namespace for
// Ray history collector sidecars (ray.io/collector=true).
type CollectorNetworkPolicyController struct {
	client.Client
	APIReader                      client.Reader
	Scheme                         *runtime.Scheme
	HistoryServerOperatorNamespace string
	CollectorImage                 string
}

func NewCollectorNetworkPolicyController(
	mgr ctrl.Manager,
	operatorNamespace,
	collectorImage string,
) *CollectorNetworkPolicyController {
	return &CollectorNetworkPolicyController{
		Client:                         mgr.GetClient(),
		APIReader:                      mgr.GetAPIReader(),
		Scheme:                         mgr.GetScheme(),
		HistoryServerOperatorNamespace: operatorNamespace,
		CollectorImage:                 collectorImage,
	}
}

// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=ray.io,resources=rayclusters,verbs=get;list;watch
// +kubebuilder:rbac:groups=ray.io,resources=rayhistoryservers,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=namespaces,verbs=get;list;watch

func (r *CollectorNetworkPolicyController) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cluster := &rayv1.RayCluster{}
	if err := r.Get(ctx, req.NamespacedName, cluster); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.reconcileNamespaceCollectorEgress(ctx, req.Namespace)
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.reconcileNamespaceCollectorEgress(ctx, cluster.Namespace)
}

func (r *CollectorNetworkPolicyController) mapNamespaceToRayClusters(ctx context.Context, obj client.Object) []reconcile.Request {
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

func (r *CollectorNetworkPolicyController) mapRayHistoryServerToRayClusters(ctx context.Context, _ client.Object) []reconcile.Request {
	var clusters rayv1.RayClusterList
	if err := r.List(ctx, &clusters); err != nil {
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

func collectorNetworkPolicyClusterPredicate() predicate.Predicate {
	return predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.LabelChangedPredicate{},
	)
}

func (r *CollectorNetworkPolicyController) SetupWithManager(mgr ctrl.Manager, reconcileConcurrency int) error {
	if !features.Enabled(features.RayClusterHistoryServer) {
		return nil
	}
	b := ctrl.NewControllerManagedBy(mgr).
		Named("collector-network-policy").
		For(&rayv1.RayCluster{}, builder.WithPredicates(
			collectorNetworkPolicyClusterPredicate(),
		))
	b = b.Watches(
		&corev1.Namespace{},
		handler.EnqueueRequestsFromMapFunc(r.mapNamespaceToRayClusters),
		builder.WithPredicates(collectorNamespaceWatchPredicate()),
	)
	if r.HistoryServerOperatorNamespace != "" {
		b = b.Watches(
			&rayv1alpha1.RayHistoryServer{},
			handler.EnqueueRequestsFromMapFunc(r.mapRayHistoryServerToRayClusters),
			builder.WithPredicates(rayHistoryServerCollectorWatchPredicate()),
		)
	}
	return b.WithOptions(controller.Options{MaxConcurrentReconciles: reconcileConcurrency}).Complete(r)
}
