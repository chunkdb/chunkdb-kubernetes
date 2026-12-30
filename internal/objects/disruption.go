package objects

import (
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

// DisruptionBudget keeps this many voters during a drain. It is nil for zero, because one voter gets no budget: it would
// block every drain.
func DisruptionBudget(group *v1beta1.ChunkdbGroup, available int) *policyv1.PodDisruptionBudget {
	if available <= 0 {
		return nil
	}
	object := &policyv1.PodDisruptionBudget{
		ObjectMeta: owned(group, group.Name),
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: ptr.To(intstr.FromInt32(int32(available))),
			Selector:     &metav1.LabelSelector{MatchLabels: with(GroupSelector(group), VoterLabel, labelTrue)},
		},
	}
	object.SetGroupVersionKind(policyv1.SchemeGroupVersion.WithKind("PodDisruptionBudget"))
	return object
}
