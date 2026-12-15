package utils

import (
	"k8s.io/apimachinery/pkg/util/validation/field"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

// RHOAI-specific (CARRY: RHAI-59112): these pod identity labels are controller-managed.
const (
	RayJobPodOriginNameLabelKey        = "ray.opendatahub.io/originated-from-cr-name"
	RayJobPodOriginCRDLabelKey         = "ray.opendatahub.io/originated-from-crd"
	RayJobPodOriginLegacyAnnotationKey = "ray.opendatahub.io/legacy-pod-origin-labels"
)

// HasRayJobPodOriginLabels reports whether the RayJob spec contains either reserved pod label.
func HasRayJobPodOriginLabels(job *rayv1.RayJob) bool {
	if job.Spec.RayClusterSpec == nil {
		return false
	}
	hasLabel := func(labels map[string]string) bool {
		_, hasName := labels[RayJobPodOriginNameLabelKey]
		_, hasCRD := labels[RayJobPodOriginCRDLabelKey]
		return hasName || hasCRD
	}
	spec := job.Spec.RayClusterSpec
	if hasLabel(spec.HeadGroupSpec.Labels) || hasLabel(spec.HeadGroupSpec.Template.Labels) {
		return true
	}
	for _, group := range spec.WorkerGroupSpecs {
		if hasLabel(group.Labels) || hasLabel(group.Template.Labels) {
			return true
		}
	}
	return false
}

// HasLegacyRayJobPodOriginLabels reports whether the controller recorded the reserved labels on an existing RayJob.
func HasLegacyRayJobPodOriginLabels(job *rayv1.RayJob) bool {
	return job.Annotations[RayJobPodOriginLegacyAnnotationKey] == "true"
}

// ValidateRayJobPodOriginLabels rejects new or changed RHOAI origin keys in pod and group labels.
func ValidateRayJobPodOriginLabels(job, oldJob *rayv1.RayJob) field.ErrorList {
	spec := job.Spec.RayClusterSpec
	if spec == nil {
		return nil
	}
	oldSpec := &rayv1.RayClusterSpec{}
	if oldJob != nil && oldJob.Spec.RayClusterSpec != nil {
		oldSpec = oldJob.Spec.RayClusterSpec
	}
	var errs field.ErrorList
	check := func(labels, oldLabels map[string]string, path *field.Path) {
		for _, key := range []string{RayJobPodOriginNameLabelKey, RayJobPodOriginCRDLabelKey} {
			if value, provided := labels[key]; provided {
				// Unchanged legacy keys must not block metadata updates or finalizer removal.
				if oldValue, existed := oldLabels[key]; existed && oldValue == value {
					continue
				}
				errs = append(errs, field.Forbidden(path.Key(key), "reserved for controller-managed RayJob origin"))
			}
		}
	}
	root := field.NewPath("spec", "rayClusterSpec")
	head := root.Child("headGroupSpec")
	check(spec.HeadGroupSpec.Labels, oldSpec.HeadGroupSpec.Labels, head.Child("labels"))
	check(spec.HeadGroupSpec.Template.Labels, oldSpec.HeadGroupSpec.Template.Labels, head.Child("template", "metadata", "labels"))
	oldGroupsByName := make(map[string]rayv1.WorkerGroupSpec, len(oldSpec.WorkerGroupSpecs))
	for _, oldGroup := range oldSpec.WorkerGroupSpecs {
		oldGroupsByName[oldGroup.GroupName] = oldGroup
	}
	for i, group := range spec.WorkerGroupSpecs {
		worker := root.Child("workerGroupSpecs").Index(i)
		oldGroup := oldGroupsByName[group.GroupName]
		check(group.Labels, oldGroup.Labels, worker.Child("labels"))
		check(group.Template.Labels, oldGroup.Template.Labels, worker.Child("template", "metadata", "labels"))
	}
	return errs
}
