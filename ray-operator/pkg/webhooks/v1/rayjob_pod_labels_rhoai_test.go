package v1

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
)

// TestRayJobRHOAIOriginLabelAdmission rejects reserved labels on create and update.
func TestRayJobRHOAIOriginLabelAdmission(t *testing.T) {
	valid := &rayv1.RayJob{ObjectMeta: metav1.ObjectMeta{Name: "test-rayjob"}, Spec: rayv1.RayJobSpec{
		RayClusterSpec: &rayv1.RayClusterSpec{WorkerGroupSpecs: make([]rayv1.WorkerGroupSpec, 1)},
	}}
	invalid := valid.DeepCopy()
	spec := invalid.Spec.RayClusterSpec
	for _, labels := range []*map[string]string{
		&spec.HeadGroupSpec.Labels, &spec.HeadGroupSpec.Template.Labels,
		&spec.WorkerGroupSpecs[0].Labels, &spec.WorkerGroupSpecs[0].Template.Labels,
	} {
		*labels = map[string]string{utils.RayJobPodOriginNameLabelKey: "", utils.RayJobPodOriginCRDLabelKey: "RayJob"}
	}
	webhook := &RayJobWebhook{}
	for _, operation := range []string{"create", "update"} {
		t.Run(operation, func(t *testing.T) {
			for _, job := range []*rayv1.RayJob{valid, invalid} {
				var err error
				if operation == "create" {
					_, err = webhook.ValidateCreate(context.Background(), job)
				} else {
					_, err = webhook.ValidateUpdate(context.Background(), valid, job)
				}
				if job == valid {
					require.NoError(t, err)
					continue
				}
				require.True(t, apierrors.IsInvalid(err), "%v", err)
				var status *apierrors.StatusError
				require.ErrorAs(t, err, &status)
				causes := status.ErrStatus.Details.Causes
				require.Len(t, causes, 8)
				for i, labelError := range utils.ValidateRayJobPodOriginLabels(invalid, nil) {
					assert.Equal(t, labelError.Field, causes[i].Field)
				}
			}
		})
	}
}

// TestRayJobRHOAILegacyLabelUpdates allows legacy lifecycle updates without admitting new overrides.
func TestRayJobRHOAILegacyLabelUpdates(t *testing.T) {
	legacy := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-job", Finalizers: []string{utils.RayJobStopJobFinalizer}},
		Spec: rayv1.RayJobSpec{RayClusterSpec: &rayv1.RayClusterSpec{WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
			{GroupName: "worker-1"}, {GroupName: "worker-2"},
		}}},
	}
	labelSets := func(job *rayv1.RayJob) []*map[string]string {
		spec := job.Spec.RayClusterSpec
		return []*map[string]string{
			&spec.HeadGroupSpec.Labels, &spec.HeadGroupSpec.Template.Labels,
			&spec.WorkerGroupSpecs[1].Labels, &spec.WorkerGroupSpecs[1].Template.Labels,
		}
	}
	for _, labels := range labelSets(legacy) {
		*labels = map[string]string{utils.RayJobPodOriginNameLabelKey: "", utils.RayJobPodOriginCRDLabelKey: "RayJob"}
	}
	webhook := &RayJobWebhook{}
	updated := legacy.DeepCopy()
	updated.Finalizers = nil
	updated.Spec.TTLSecondsAfterFinished = 10
	_, err := webhook.ValidateUpdate(context.Background(), legacy, updated)
	require.NoError(t, err, "unchanged legacy keys must not block lifecycle updates")
	for _, labels := range labelSets(updated) {
		delete(*labels, utils.RayJobPodOriginNameLabelKey)
		delete(*labels, utils.RayJobPodOriginCRDLabelKey)
	}
	_, err = webhook.ValidateUpdate(context.Background(), legacy, updated)
	require.NoError(t, err, "removing legacy keys must be allowed")
	for i := range labelSets(legacy) {
		for _, key := range []string{utils.RayJobPodOriginNameLabelKey, utils.RayJobPodOriginCRDLabelKey} {
			changed := legacy.DeepCopy()
			(*labelSets(changed)[i])[key] = "modified"
			_, err = webhook.ValidateUpdate(context.Background(), legacy, changed)
			require.True(t, apierrors.IsInvalid(err), "changing %s at location %d must fail: %v", key, i, err)
		}
	}
	addedGroup := legacy.DeepCopy()
	addedGroup.Spec.RayClusterSpec.WorkerGroupSpecs = append(addedGroup.Spec.RayClusterSpec.WorkerGroupSpecs,
		rayv1.WorkerGroupSpec{GroupName: "worker-3", Labels: map[string]string{utils.RayJobPodOriginNameLabelKey: ""}})
	_, err = webhook.ValidateUpdate(context.Background(), legacy, addedGroup)
	require.True(t, apierrors.IsInvalid(err), "new worker groups cannot introduce reserved keys: %v", err)
}
