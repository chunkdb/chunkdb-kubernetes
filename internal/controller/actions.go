package controller

import (
	"context"
	"errors"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	appsv1 "k8s.io/api/apps/v1"
	policyv1 "k8s.io/api/policy/v1"

	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

// action carries out one kind of step. It uses the objects and answers of the look that the planner decided with. It
// returns nil if the step is done, errStale if the objects are other ones by now, or a problem.
type action func(ctx context.Context, w *work, l *look, s plan.Step) error

// actions has every step that the operator can carry out. A step that is not here is reported and never forgotten:
// see carryOut. To build one, add its action here.
//
// StepWriteRecord is not here, because report writes the record together with the rest of the status.
var actions = map[plan.StepKind]action{
	plan.StepApplyShared:     func(ctx context.Context, w *work, l *look, _ plan.Step) error { return applyShared(ctx, w, l) },
	plan.StepCreateClaim:     createClaim,
	plan.StepLabelClaim:      labelClaim,
	plan.StepApplySet:        applySet,
	plan.StepSetBudget:       setBudget,
	plan.StepCreateUsers:     createUsers,
	plan.StepOpenServices:    openServices,
	plan.StepAddMember:       changeMembers,
	plan.StepRemoveMember:    changeMembers,
	plan.StepReplaceMember:   changeMembers,
	plan.StepTransfer:        changeMembers,
	plan.StepDeletePod:       deletePod,
	plan.StepResizeClaim:     resizeClaim,
	plan.StepStopSet:         stopSet,
	plan.StepDeleteSet:       deleteSet,
	plan.StepDeleteClaim:     deleteClaim,
	plan.StepRemoveFinalizer: removeFinalizer,
}

// unbuilt says for people what a step does that has no action yet.
var unbuilt = map[plan.StepKind]string{
	plan.StepRunRestore: "restore a backup",
}

// carryOut runs the step of a decision.
func (w *work) carryOut(ctx context.Context, l *look, d plan.Decision) error {
	s := d.Step
	if s.Kind == plan.StepWriteRecord {
		if b := s.Record.Bootstrap; b != nil && b.Mode == plan.BootstrapRestore && l.seen.Record.Bootstrap == nil {
			return trouble(reasonNotBuilt, "this version of the operator cannot %s, so it does not begin", unbuilt[plan.StepRunRestore])
		}
		return nil
	}
	run, ok := actions[s.Kind]
	if !ok {
		what := unbuilt[s.Kind]
		if what == "" {
			what = "carry out the step " + string(s.Kind)
		}
		return trouble(reasonNotBuilt, "this version of the operator cannot %s: %s", what, d.Message)
	}
	return run(ctx, w, l, s)
}

func createClaim(ctx context.Context, w *work, l *look, s plan.Step) error {
	claim := objects.Claim(l.group, s.Member, ownerOf(s.Claim.Labels))
	if s.Claim.Size != l.want.StorageSize {
		claim.Spec.Resources.Requests[corev1.ResourceStorage] = *resource.NewQuantity(s.Claim.Size, resource.BinarySI)
	}
	return w.create(ctx, claim)
}

func ownerOf(l plan.Labels) objects.ClaimOwner {
	return objects.ClaimOwner{GroupID: l.GroupID, Identity: l.Identity, NextMember: l.NextMember, RestoredFrom: l.RestoredFrom, RetiredAt: l.RetiredAt}
}

// claim is the claim of a step, if it is still the one that the planner saw.
func (l *look) claim(s plan.Step) (*corev1.PersistentVolumeClaim, error) {
	claim := l.claims[s.Member]
	if claim == nil || string(claim.UID) != s.UID {
		return nil, errStale
	}
	return claim.DeepCopy(), nil
}

func labelClaim(ctx context.Context, w *work, l *look, s plan.Step) error {
	claim, err := l.claim(s)
	if err != nil {
		return err
	}
	ownerOf(*s.Labels).Annotate(claim)
	return failure("change", claim, w.Client.Update(ctx, claim))
}

// resizeClaim raises the size of a volume. Some storage cannot do that, and a quota can stand against it. Then the
// operator remembers the answer for this size and goes on with other work. The planner names the volume in a warning.
func resizeClaim(ctx context.Context, w *work, l *look, s plan.Step) error {
	claim, err := l.claim(s)
	if err != nil {
		return err
	}
	return w.resize(ctx, l, claim)
}

func (w *work) resize(ctx context.Context, l *look, claim *corev1.PersistentVolumeClaim) error {
	claim.Spec.Resources.Requests[corev1.ResourceStorage] = l.group.Spec.Storage.Size
	err := w.Client.Update(ctx, claim)
	if err != nil && !errors.Is(failure("resize", claim, err), errStale) && apierrors.ReasonForError(err) != "" {
		// Any refusal, also one of a webhook that is broken. No other work waits for it.
		text := err.Error()
		w.memory.sizes[claim.UID] = refusedSize{size: l.want.StorageSize, at: l.seen.Now, why: short(text),
			// This is the answer of Kubernetes for a storage class without allowVolumeExpansion.
			never: strings.Contains(text, "must support resize")}
		return nil
	}
	delete(w.memory.sizes, claim.UID)
	return failure("resize", claim, err)
}

func deleteClaim(ctx context.Context, w *work, l *look, s plan.Step) error {
	claim, err := l.claim(s)
	if err != nil {
		return err
	}
	return w.delete(ctx, claim)
}

// applySet makes the StatefulSet of a member or changes it. The settings come from the spec, from the set of another
// member, or from the set itself if only its start flags change.
func applySet(ctx context.Context, w *work, l *look, s plan.Step) error {
	present := l.sets[s.Member]
	member := objects.Member{
		Name: s.Member, Image: s.Template.Image, Voter: !s.Template.Start.Learner, Create: s.Template.Start.Create, GroupID: s.Template.Start.GroupID,
	}
	for _, name := range s.Template.Start.Peers {
		// The endpoint of a foreign server is not known. The founder never has one in its list.
		if l.numbered(name) {
			member.Peers = append(member.Peers, objects.Endpoint(l.group, name))
		}
	}
	var wanted *appsv1.StatefulSet
	switch {
	case s.Like != "":
		other := l.sets[s.Like]
		if other == nil {
			return errStale
		}
		wanted = objects.Like(l.group, other, member)
	case s.Template.Revision == l.want.Revision:
		wanted = objects.StatefulSet(l.group, member)
	case present != nil:
		wanted = objects.Rebind(present, member)
	default:
		return errStale
	}
	if got := wanted.Spec.Template.Annotations[objects.TemplateHashAnnotation]; got != s.Template.Revision {
		return errStale // The set to copy from has changed since the planner saw it.
	}
	if present == nil {
		return w.create(ctx, wanted)
	}
	if !metav1.IsControlledBy(present, l.group) {
		return errStale
	}
	changed := present.DeepCopy()
	changed.Labels, changed.Spec.Template, changed.Spec.Replicas = wanted.Labels, wanted.Spec.Template, wanted.Spec.Replicas
	if made := wanted.Annotations[objects.TemplateAnnotation]; made != "" {
		if changed.Annotations == nil {
			changed.Annotations = map[string]string{}
		}
		changed.Annotations[objects.TemplateAnnotation] = made
	}
	return failure("change", changed, w.Client.Update(ctx, changed))
}

func stopSet(ctx context.Context, w *work, l *look, s plan.Step) error {
	set := l.sets[s.Member]
	if set == nil {
		return errStale
	}
	set = set.DeepCopy()
	none := int32(0)
	set.Spec.Replicas = &none
	return failure("stop", set, w.Client.Update(ctx, set))
}

func deleteSet(ctx context.Context, w *work, l *look, s plan.Step) error {
	set := l.sets[s.Member]
	if set == nil {
		return errStale
	}
	return w.delete(ctx, set)
}

// deletePod lets the StatefulSet start a member with its present template. Only a kubelet ends the pod, so it stays
// while its node does not report. The operator never forces it, because the server may still run.
func deletePod(ctx context.Context, w *work, l *look, s plan.Step) error {
	pod := l.pods[s.Member]
	if pod == nil || string(pod.UID) != s.UID {
		return errStale
	}
	return w.delete(ctx, pod)
}

func setBudget(ctx context.Context, w *work, l *look, s plan.Step) error {
	wanted := objects.DisruptionBudget(l.group, s.MinAvailable)
	if wanted != nil {
		return w.ensure(ctx, l.group, wanted)
	}
	budget := &policyv1.PodDisruptionBudget{}
	if err := w.Direct.Get(ctx, w.key, budget); err != nil {
		return failure("read", budget, err)
	}
	if p := w.owner(l.group, budget); p != nil {
		return p
	}
	return w.delete(ctx, budget)
}

func openServices(ctx context.Context, w *work, l *look, _ plan.Step) error {
	for _, service := range objects.Services(l.group) {
		if err := w.ensure(ctx, l.group, service); err != nil {
			return err
		}
	}
	return nil
}

func createUsers(ctx context.Context, w *work, l *look, s plan.Step) error {
	leader, ok := l.readings[s.Leader]
	if !ok {
		return errStale
	}
	if l.shared.passwords[objects.AdminLogin] == "" {
		name := objects.LoginSecretName(l.group, objects.AdminLogin)
		if l.group.Spec.AdminSecretName != "" {
			return ask(reasonSecretMissing, "the Secret %s with the password of the user %s does not exist", name, objects.AdminLogin.User)
		}
		// Nobody has used the first one yet.
		w.memory.shared = nil
		text, err := w.secretText()
		if err != nil {
			return err
		}
		if err := w.create(ctx, objects.LoginSecret(l.group, objects.AdminLogin, text)); err != nil {
			return err
		}
		return errStale
	}
	return w.settle(s, w.memory.servers.CreateUsers(ctx, leader, l.shared.userPasswords()))
}

// changeMembers runs every statement that changes the members or the leader.
func changeMembers(ctx context.Context, w *work, l *look, s plan.Step) error {
	leader, ok := l.readings[s.Leader]
	if !ok {
		return errStale
	}
	return w.settle(s, w.memory.servers.Change(ctx, leader, s))
}

// settle keeps the refusal of a statement for the planner. After an unknown outcome the next look finds out.
func (w *work) settle(s plan.Step, r server.Result) error {
	w.memory.refusal = r.Refusal(s)
	switch {
	case r.Outcome == server.Done:
		return nil
	case r.Outcome == server.Refused && r.Reason.Stale():
		return errStale
	case r.Outcome == server.Unknown:
		return trouble(reasonStatement, "the outcome of %s on %s is not known", s.Kind, s.Leader)
	}
	return refusal(reasonStatement, "%s on %s was refused: %s", s.Kind, s.Leader, r.Reason)
}

func removeFinalizer(ctx context.Context, w *work, l *look, _ plan.Step) error {
	group := l.group.DeepCopy()
	if !controllerutil.RemoveFinalizer(group, Finalizer) {
		return nil
	}
	return failure("release", group, w.Client.Update(ctx, group))
}
