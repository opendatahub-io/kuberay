package e2erayjob

import (
	"testing"

	. "github.com/onsi/gomega"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	rayv1ac "github.com/ray-project/kuberay/ray-operator/pkg/client/applyconfiguration/ray/v1"
	. "github.com/ray-project/kuberay/ray-operator/test/support"
)

// TestRayJobRHOAIPodOriginLabels covers RHOAI-specific head/worker labels (CARRY: RHAI-59112).
func TestRayJobRHOAIPodOriginLabels(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	clusterSpec := NewRayClusterSpec()
	clusterSpec.WorkerGroupSpecs[0].WithReplicas(1).WithMinReplicas(1).WithMaxReplicas(1)
	rayJobAC := rayv1ac.RayJob("pod-origin-labels", namespace.Name).
		WithSpec(rayv1ac.RayJobSpec().
			WithSubmissionMode(rayv1.InteractiveMode).
			WithRayClusterSpec(clusterSpec))
	rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	LogWithTimestamp(t, "Created RayJob %s/%s", rayJob.Namespace, rayJob.Name)

	g.Eventually(RayJob(test, namespace.Name, rayJob.Name), TestTimeoutMedium).
		Should(WithTransform(RayJobClusterName, Not(BeEmpty())))
	rayJob, err = GetRayJob(test, namespace.Name, rayJob.Name)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayCluster(test, namespace.Name, rayJob.Status.RayClusterName), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))
	rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
	g.Expect(err).NotTo(HaveOccurred())

	g.Eventually(func(g Gomega) {
		head, err := GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(head).NotTo(BeNil())
		workers, err := GetWorkerPods(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(workers).To(HaveLen(1))
		for _, pod := range append(workers, *head) {
			g.Expect(IsPodRunningAndReady(&pod)).To(BeTrue())
			g.Expect(pod.Labels).To(HaveKeyWithValue("ray.opendatahub.io/originated-from-cr-name", rayJob.Name))
			g.Expect(pod.Labels).To(HaveKeyWithValue("ray.opendatahub.io/originated-from-crd", "RayJob"))
		}
	}, TestTimeoutMedium).Should(Succeed())
}
