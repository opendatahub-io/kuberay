package ray

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/events"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/dashboardclient"
	utiltypes "github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/types"
	"github.com/ray-project/kuberay/ray-operator/pkg/client/clientset/versioned/scheme"
)

// TestConstructRayClusterForRayJobPodOriginLabels covers RHOAI-specific pod labels (CARRY: RHAI-59112).
func TestConstructRayClusterForRayJobPodOriginLabels(t *testing.T) {
	for _, tc := range []struct {
		name        string
		labels      map[string]string
		groupLabels map[string]string
		want        map[string]string
	}{
		{name: "nil labels", want: map[string]string{utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "empty labels", labels: map[string]string{}, want: map[string]string{utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "unrelated label", labels: map[string]string{"app": "training"}, want: map[string]string{"app": "training", utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "upstream labels kept separate", labels: map[string]string{utils.RayOriginatedFromCRNameLabelKey: "upstream-name", utils.RayOriginatedFromCRDLabelKey: "UpstreamKind"}, want: map[string]string{utils.RayOriginatedFromCRNameLabelKey: "upstream-name", utils.RayOriginatedFromCRDLabelKey: "UpstreamKind", utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "custom origin name", labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "custom-job"}, want: map[string]string{utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "custom origin kind", labels: map[string]string{utils.RayJobPodOriginCRDLabelKey: "CustomKind"}, want: map[string]string{utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "explicit empty values", labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "", utils.RayJobPodOriginCRDLabelKey: ""}, want: map[string]string{utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "conflicting group labels", labels: map[string]string{"app": "template"}, groupLabels: map[string]string{"app": "group", utils.RayJobPodOriginNameLabelKey: "other-job", utils.RayJobPodOriginCRDLabelKey: "OtherKind"}, want: map[string]string{"app": "template", utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
		{name: "empty group origins", groupLabels: map[string]string{utils.RayJobPodOriginNameLabelKey: "", utils.RayJobPodOriginCRDLabelKey: ""}, want: map[string]string{utils.RayJobPodOriginNameLabelKey: "test-rayjob", utils.RayJobPodOriginCRDLabelKey: "RayJob"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			template := corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: tc.labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Image: "rayproject/ray:latest"}}},
			}
			job := &rayv1.RayJob{
				ObjectMeta: metav1.ObjectMeta{Name: "test-rayjob", Namespace: "default", UID: "test-uid", Labels: map[string]string{"job-only": "not-a-pod-label"}},
				Spec: rayv1.RayJobSpec{RayClusterSpec: &rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{Template: template, Labels: tc.groupLabels, RayStartParams: map[string]string{}},
					WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
						{GroupName: "first", Template: template, Labels: tc.groupLabels, RayStartParams: map[string]string{}},
						{GroupName: "second", Template: template, Labels: tc.groupLabels, RayStartParams: map[string]string{}},
					},
				}},
			}
			original := job.DeepCopy()
			reconciler := &RayJobReconciler{Scheme: scheme.Scheme}
			cluster, err := reconciler.constructRayClusterForRayJob(job, "test-raycluster")
			require.NoError(t, err)
			assert.Equal(t, original, job, "constructing a cluster must not mutate the RayJob")
			assert.Equal(t, "test-rayjob", cluster.Labels[utils.RayOriginatedFromCRNameLabelKey])
			assert.Equal(t, "RayJob", cluster.Labels[utils.RayOriginatedFromCRDLabelKey])
			assert.NotContains(t, cluster.Labels, utils.RayJobPodOriginNameLabelKey)
			assert.NotContains(t, cluster.Labels, utils.RayJobPodOriginCRDLabelKey)
			assert.Equal(t, tc.want, cluster.Spec.HeadGroupSpec.Template.Labels)

			wantGroup := maps.Clone(tc.groupLabels)
			delete(wantGroup, utils.RayJobPodOriginNameLabelKey)
			delete(wantGroup, utils.RayJobPodOriginCRDLabelKey)
			assert.Equal(t, wantGroup, cluster.Spec.HeadGroupSpec.Labels)
			wantPod := maps.Clone(tc.want)
			maps.Copy(wantPod, wantGroup)
			head := common.DefaultHeadPodTemplate(context.Background(), *cluster, cluster.Spec.HeadGroupSpec, "head", "6379", nil)
			for key, value := range wantPod {
				assert.Contains(t, head.Labels, key)
				assert.Equal(t, value, head.Labels[key])
			}
			assert.NotContains(t, head.Labels, "job-only")
			for _, group := range cluster.Spec.WorkerGroupSpecs {
				assert.Equal(t, tc.want, group.Template.Labels)
				assert.Equal(t, wantGroup, group.Labels)
				worker := common.DefaultWorkerPodTemplate(context.Background(), *cluster, group, "worker", "head", "6379", "", 0, 1, nil)
				for key, value := range wantPod {
					assert.Contains(t, worker.Labels, key)
					assert.Equal(t, value, worker.Labels[key])
				}
				assert.NotContains(t, worker.Labels, "job-only")
			}
		})
	}
}

// TestPlainRayClusterPodsHaveNoRayJobOriginLabels keeps RHOAI-specific labels off standalone pods.
func TestPlainRayClusterPodsHaveNoRayJobOriginLabels(t *testing.T) {
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Image: "rayproject/ray:latest"}}}}
	cluster := rayv1.RayCluster{ObjectMeta: metav1.ObjectMeta{Name: "standalone", Namespace: "default"}}
	head := common.DefaultHeadPodTemplate(context.Background(), cluster, rayv1.HeadGroupSpec{Template: template, RayStartParams: map[string]string{}}, "head", "6379", nil)
	worker := common.DefaultWorkerPodTemplate(context.Background(), cluster, rayv1.WorkerGroupSpec{GroupName: "workers", Template: template, RayStartParams: map[string]string{}}, "worker", "head", "6379", "", 0, 1, nil)
	for _, pod := range []corev1.PodTemplateSpec{head, worker} {
		assert.NotContains(t, pod.Labels, utils.RayJobPodOriginNameLabelKey)
		assert.NotContains(t, pod.Labels, utils.RayJobPodOriginCRDLabelKey)
	}
}

// TestValidateRayJobPodOriginLabels rejects reserved RHOAI keys in every user label location.
func TestValidateRayJobPodOriginLabels(t *testing.T) {
	for _, key := range []string{utils.RayJobPodOriginNameLabelKey, utils.RayJobPodOriginCRDLabelKey} {
		matching := "test-rayjob"
		if key == utils.RayJobPodOriginCRDLabelKey {
			matching = "RayJob"
		}
		for _, value := range []string{"", "custom", matching} {
			for i, path := range []string{
				"spec.rayClusterSpec.headGroupSpec.labels",
				"spec.rayClusterSpec.headGroupSpec.template.metadata.labels",
				"spec.rayClusterSpec.workerGroupSpecs[1].labels",
				"spec.rayClusterSpec.workerGroupSpecs[1].template.metadata.labels",
			} {
				t.Run(path+"/"+key+"/"+value, func(t *testing.T) {
					spec := &rayv1.RayClusterSpec{WorkerGroupSpecs: make([]rayv1.WorkerGroupSpec, 2)}
					locations := []*map[string]string{
						&spec.HeadGroupSpec.Labels, &spec.HeadGroupSpec.Template.Labels,
						&spec.WorkerGroupSpecs[1].Labels, &spec.WorkerGroupSpecs[1].Template.Labels,
					}
					*locations[i] = map[string]string{key: value}
					job := &rayv1.RayJob{ObjectMeta: metav1.ObjectMeta{Name: "test-rayjob"}, Spec: rayv1.RayJobSpec{RayClusterSpec: spec}}
					original := job.DeepCopy()
					errs := utils.ValidateRayJobPodOriginLabels(job, nil)
					require.Len(t, errs, 1)
					assert.Equal(t, field.ErrorTypeForbidden, errs[0].Type)
					assert.Equal(t, path+"["+key+"]", errs[0].Field)
					assert.Equal(t, original, job)
				})
			}
		}
	}
	job := &rayv1.RayJob{Spec: rayv1.RayJobSpec{ClusterSelector: map[string]string{utils.RayClusterLabelKey: "shared"}}}
	assert.Empty(t, utils.ValidateRayJobPodOriginLabels(job, nil))
	require.NoError(t, utils.ValidateRayJobSpec(job))
	job.Spec.RayClusterSpec = &rayv1.RayClusterSpec{HeadGroupSpec: rayv1.HeadGroupSpec{
		Labels: map[string]string{"app": "training", utils.RayOriginatedFromCRNameLabelKey: "upstream"},
	}}
	assert.Empty(t, utils.ValidateRayJobPodOriginLabels(job, nil))
}

func TestValidateRayJobPodOriginLabelsMatchesLegacyWorkerGroupsByName(t *testing.T) {
	legacy := &rayv1.RayJob{Spec: rayv1.RayJobSpec{RayClusterSpec: &rayv1.RayClusterSpec{
		WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
			{GroupName: "group-a", Labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "legacy"}},
			{GroupName: "group-b"},
		},
	}}}
	for _, tc := range []struct {
		name    string
		groups  []rayv1.WorkerGroupSpec
		wantErr bool
	}{
		{name: "reordered", groups: []rayv1.WorkerGroupSpec{{GroupName: "group-b"}, {GroupName: "group-a", Labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "legacy"}}}},
		{name: "preceding group removed", groups: []rayv1.WorkerGroupSpec{{GroupName: "group-a", Labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "legacy"}}}},
		{name: "replacement group cannot inherit legacy label", groups: []rayv1.WorkerGroupSpec{{GroupName: "group-c", Labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "legacy"}}}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			updated := legacy.DeepCopy()
			updated.Spec.RayClusterSpec.WorkerGroupSpecs = tc.groups
			errs := utils.ValidateRayJobPodOriginLabels(updated, legacy)
			if tc.wantErr {
				assert.NotEmpty(t, errs)
			} else {
				assert.Empty(t, errs)
			}
		})
	}
}

// TestRayJobRHOAILegacyLifecycle preserves completion and TTL cleanup across an operator upgrade.
func TestRayJobRHOAILegacyLifecycle(t *testing.T) {
	t.Setenv(utils.DELETE_RAYJOB_CR_AFTER_JOB_FINISHES, "false")
	ctx := context.Background()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, rayv1.AddToScheme(s))
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Image: "rayproject/ray:latest"}}}}
	job := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-job", Namespace: "default", UID: "job-uid", Finalizers: []string{utils.RayJobStopJobFinalizer}},
		Spec: rayv1.RayJobSpec{
			SubmissionMode: rayv1.HTTPMode, Entrypoint: "echo done", ShutdownAfterJobFinishes: true,
			RayClusterSpec: &rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{Template: template, RayStartParams: map[string]string{}},
				WorkerGroupSpecs: []rayv1.WorkerGroupSpec{{
					GroupName: "workers", Template: template,
					MinReplicas: new(int32(1)), MaxReplicas: new(int32(1)), RayStartParams: map[string]string{},
				}},
			},
		},
		Status: rayv1.RayJobStatus{
			JobDeploymentStatus: rayv1.JobDeploymentStatusRunning, JobStatus: rayv1.JobStatusRunning,
			RayClusterName: "legacy-cluster", DashboardURL: "http://dashboard", JobId: "legacy-id",
			StartTime: &metav1.Time{Time: time.Now().Add(-time.Minute)},
		},
	}
	for _, labels := range []*map[string]string{
		&job.Spec.RayClusterSpec.HeadGroupSpec.Labels,
		&job.Spec.RayClusterSpec.HeadGroupSpec.Template.Labels, &job.Spec.RayClusterSpec.WorkerGroupSpecs[0].Labels,
		&job.Spec.RayClusterSpec.WorkerGroupSpecs[0].Template.Labels,
	} {
		*labels = map[string]string{utils.RayJobPodOriginNameLabelKey: "legacy-value", utils.RayJobPodOriginCRDLabelKey: ""}
	}
	cluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{Name: job.Status.RayClusterName, Namespace: job.Namespace},
		Spec:       *job.Spec.RayClusterSpec.DeepCopy(), Status: rayv1.RayClusterStatus{State: rayv1.Ready},
	}
	originalJob, originalCluster := job.DeepCopy(), cluster.DeepCopy()
	client := clientFake.NewClientBuilder().WithScheme(s).WithObjects(job, cluster).WithStatusSubresource(job).Build()
	dashboard := &utils.FakeRayDashboardClient{}
	succeeded := func(context.Context, string) (*utiltypes.RayJobInfo, error) { //nolint:unparam // Mock signature matches GetJobInfo.
		return &utiltypes.RayJobInfo{JobStatus: rayv1.JobStatusSucceeded}, nil
	}
	dashboard.GetJobInfoMock.Store(&succeeded)
	r := &RayJobReconciler{
		Client: client, Scheme: s, Recorder: events.NewFakeRecorder(20),
		dashboardClientFunc: func(*rayv1.RayCluster, string) (dashboardclient.RayDashboardClientInterface, error) {
			return dashboard, nil
		},
	}
	request := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: job.Namespace, Name: job.Name}}
	_, err := r.Reconcile(ctx, request)
	require.NoError(t, err)
	require.NoError(t, client.Get(ctx, request.NamespacedName, job))
	assert.Equal(t, rayv1.JobDeploymentStatusComplete, job.Status.JobDeploymentStatus)
	assert.Equal(t, rayv1.JobStatusSucceeded, job.Status.JobStatus)
	require.NotNil(t, job.Status.EndTime)
	assert.Equal(t, originalJob.Spec, job.Spec)
	clusterKey := types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}
	require.NoError(t, client.Get(ctx, clusterKey, cluster))
	assert.Equal(t, originalCluster.Spec, cluster.Spec)
	_, err = r.Reconcile(ctx, request)
	require.NoError(t, err)
	assert.True(t, apierrors.IsNotFound(client.Get(ctx, clusterKey, &rayv1.RayCluster{})), "TTL cleanup must still delete the cluster")
}

func TestRayJobRHOAILegacyLabelsAllowRetryAndResume(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, rayv1.AddToScheme(s))
	job := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-job", Namespace: "default"},
		Spec: rayv1.RayJobSpec{RayClusterSpec: &rayv1.RayClusterSpec{HeadGroupSpec: rayv1.HeadGroupSpec{
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "legacy-value"}}},
		}}},
		Status: rayv1.RayJobStatus{RayClusterName: "legacy-cluster"},
	}
	cluster := &rayv1.RayCluster{ObjectMeta: metav1.ObjectMeta{Name: "legacy-cluster", Namespace: job.Namespace}}
	client := clientFake.NewClientBuilder().WithScheme(s).WithObjects(job, cluster).Build()
	r := &RayJobReconciler{Client: client, Scheme: s, Recorder: events.NewFakeRecorder(10)}

	_, err := r.getOrCreateRayClusterInstance(ctx, job)
	require.NoError(t, err)
	assert.True(t, utils.HasLegacyRayJobPodOriginLabels(job))
	require.NoError(t, client.Delete(ctx, cluster))

	_, err = r.getOrCreateRayClusterInstance(ctx, job)
	require.NoError(t, err, "legacy labels must not block retry or resume after cluster cleanup")
	recreated := &rayv1.RayCluster{}
	require.NoError(t, client.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Status.RayClusterName}, recreated))
	assert.Equal(t, job.Name, recreated.Spec.HeadGroupSpec.Template.Labels[utils.RayJobPodOriginNameLabelKey])
	assert.NotContains(t, recreated.Annotations, utils.RayJobPodOriginLegacyAnnotationKey)
}

func TestFailRayJobValidationRecordsStatus(t *testing.T) {
	ctx := context.Background()
	s := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(s))
	job := &rayv1.RayJob{ObjectMeta: metav1.ObjectMeta{Name: "invalid-job", Namespace: "default"}, Status: rayv1.RayJobStatus{
		JobDeploymentStatus: rayv1.JobDeploymentStatusInitializing,
	}}
	client := clientFake.NewClientBuilder().WithScheme(s).WithObjects(job).WithStatusSubresource(job).Build()
	r := &RayJobReconciler{Client: client, Scheme: s, Recorder: events.NewFakeRecorder(10)}
	original := job.DeepCopy()
	errList := field.ErrorList{field.Forbidden(field.NewPath("spec", "rayClusterSpec"), "invalid")}
	_, err := r.failRayJobValidation(ctx, original, job, apierrors.NewInvalid(rayv1.GroupVersion.WithKind("RayJob").GroupKind(), job.Name, errList))
	require.NoError(t, err)
	updated := &rayv1.RayJob{}
	require.NoError(t, client.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Name}, updated))
	assert.Equal(t, rayv1.JobDeploymentStatusValidationFailed, updated.Status.JobDeploymentStatus)
	assert.Equal(t, rayv1.ValidationFailed, updated.Status.Reason)
	assert.Contains(t, updated.Status.Message, "invalid")
}

// TestRayJobRHOAIOriginLabelsBeforeProvisioning rejects reserved keys before creating a new cluster.
func TestRayJobRHOAIOriginLabelsBeforeProvisioning(t *testing.T) {
	ctx := context.Background()
	client := clientFake.NewClientBuilder().WithScheme(scheme.Scheme).Build()
	r := &RayJobReconciler{Client: client, Scheme: scheme.Scheme, Recorder: events.NewFakeRecorder(10)}
	job := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{Name: "new-job", Namespace: "default"},
		Spec: rayv1.RayJobSpec{RayClusterSpec: &rayv1.RayClusterSpec{HeadGroupSpec: rayv1.HeadGroupSpec{
			Labels: map[string]string{utils.RayJobPodOriginNameLabelKey: "custom"},
		}}}, Status: rayv1.RayJobStatus{RayClusterName: "not-created-yet"},
	}
	_, err := r.getOrCreateRayClusterInstance(ctx, job)
	require.True(t, apierrors.IsInvalid(err), "%v", err)
	clusters := &rayv1.RayClusterList{}
	require.NoError(t, client.List(ctx, clusters))
	assert.Empty(t, clusters.Items)
}
