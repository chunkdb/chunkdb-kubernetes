package objects

import (
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

// Quorum is what the budget needs to know about the present group.
type Quorum struct {
	// Voters in the committed list of the group.
	Voters int32
	// FailuresTolerated as the leader reports it, or 0 while no leader does.
	FailuresTolerated int32
	// Operating is true while an operation runs.
	Operating bool
}

// DisruptionBudget limits how many voters a drain may stop. It is nil for one voter, because a budget would block every drain.
func DisruptionBudget(group *v1beta1.ChunkdbGroup, quorum Quorum) *policyv1.PodDisruptionBudget {
	if quorum.Voters <= 1 {
		return nil
	}
	available := quorum.Voters - 1
	if quorum.FailuresTolerated <= 0 || quorum.Operating {
		available = quorum.Voters
	}
	object := &policyv1.PodDisruptionBudget{
		ObjectMeta: owned(group, group.Name),
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: ptr.To(intstr.FromInt32(available)),
			Selector:     &metav1.LabelSelector{MatchLabels: with(GroupSelector(group), VoterLabel, labelTrue)},
		},
	}
	object.SetGroupVersionKind(policyv1.SchemeGroupVersion.WithKind("PodDisruptionBudget"))
	return object
}
