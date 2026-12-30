package controller

import (
	"cmp"
	"context"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

// usersAnnotation is on the claims of a group that began with a backup, once its users have been made anew. Its value is
// the ID of the group. It outlives the resource, because a second reset would undo what people did to their user since.
const usersAnnotation = "chunkdb.eventvoid.dev/users-reset"

// restoring is true for a resource whose group does not exist yet and begins with a backup.
func restoring(group *v1beta1.ChunkdbGroup) bool {
	return group.Spec.RestoreFrom != nil && group.Status.GroupID == ""
}

// markSecret notes on a new Secret that it was made for a restore.
func markSecret(group *v1beta1.ChunkdbGroup, secret *corev1.Secret) *corev1.Secret {
	if restoring(group) {
		secret.Annotations = map[string]string{objects.RestoredFromAnnotation: group.Spec.RestoreFrom.Name}
	}
	return secret
}

// checkAge finds the Secrets of an earlier group with this name. The backup has the users of that group with these
// passwords, so nobody could tell whether the users were made anew, and whoever knew the old group would know the new one.
// A Secret that was made for a restore of this same backup is younger than the backup, so it is right.
func checkAge(group *v1beta1.ChunkdbGroup, secret *corev1.Secret, s *shared) {
	if restoring(group) && secret.Annotations[objects.RestoredFromAnnotation] != group.Spec.RestoreFrom.Name {
		s.old = append(s.old, secret.Name)
	}
}

// refuseOld asks a person to delete them.
func (s *shared) refuseOld() {
	if len(s.old) > 0 {
		s.refuse(ask(reasonOldSecrets, "a restore makes new passwords, but these Secrets of an earlier group exist: %s; delete them, "+
			"or give the new group another name", strings.Join(s.old, ", ")))
	}
}

// restored is true if the group began with a backup.
func (l *look) restored() bool {
	for _, claim := range l.claims {
		if claim.Annotations[objects.RestoredFromAnnotation] != "" {
			return true
		}
	}
	return false
}

// hasOldUsers is true while the group still has the users that its backup brought along. Once clients can reach the group,
// nothing resets the users any more.
func (l *look) hasOldUsers() bool {
	if !l.restored() || l.seen.Services {
		return false
	}
	for _, claim := range l.claims {
		if id := claim.Annotations[usersAnnotation]; id != "" && id == l.seen.Record.GroupID {
			return false
		}
	}
	return true
}

// hasReset asks whether the users have been made anew. A wrong password counts on the server, so it asks once, and once
// more after each reset.
func (w *work) hasReset(ctx context.Context, l *look, leader server.Target) bool {
	if w.memory.askedReset {
		return false
	}
	has, err := w.memory.servers.HasReset(ctx, leader, server.NewPassword(l.shared.passwords[objects.BackupLogin]))
	w.memory.askedReset = err == nil
	return err == nil && has
}

// readRestore looks at the restore job, also at one of an earlier resource. A job that somebody deleted still counts while
// its pod can write.
func (w *work) readRestore(ctx context.Context, from client.Reader, l *look) error {
	if l.group.Status.GroupID != "" || l.group.Spec.RestoreFrom == nil && !l.restored() {
		return nil
	}
	job := &batchv1.Job{}
	err := from.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: objects.RestoreName(w.key.Name)}, job)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return err
	case err == nil && w.owner(l.group, job) == nil:
		l.restore = job
	}
	pods := &corev1.PodList{}
	if err := w.Direct.List(ctx, pods, client.InNamespace(w.key.Namespace), client.MatchingLabels(objects.RestorePodLabels(w.key.Name))); err != nil {
		return err
	}
	l.restorePods = pods.Items

	of := func(object client.Object, state plan.JobState) plan.Job {
		notes := object.GetAnnotations()
		return plan.Job{State: state, ClaimUID: notes[objects.ClaimAnnotation], Backup: notes[objects.RestoredFromAnnotation]}
	}
	for i := range pods.Items {
		// Anybody who may create pods can give them this label.
		if owner := metav1.GetControllerOf(&pods.Items[i]); owner == nil || owner.Kind != "Job" || owner.Name != objects.RestoreName(w.key.Name) {
			continue
		}
		if pod := &pods.Items[i]; pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
			l.seen.Restore = of(pod, plan.JobRunning)
			return nil
		}
	}
	if l.restore == nil {
		return nil
	}
	state := plan.JobRunning
	for _, c := range l.restore.Status.Conditions {
		// Only the last conditions. Those before them come while a pod still runs.
		switch {
		case c.Status != corev1.ConditionTrue:
		case c.Type == batchv1.JobComplete:
			state = plan.JobDone
		case c.Type == batchv1.JobFailed:
			state = plan.JobFailed
		}
	}
	l.seen.Restore = of(l.restore, state)
	return nil
}

// runRestore starts the job for the founder's claim. A finished one of another claim or backup goes first.
func runRestore(ctx context.Context, w *work, l *look, s plan.Step) error {
	claim, err := l.claim(s)
	if err != nil {
		return err
	}
	if l.group.Spec.RestoreFrom == nil {
		return errStale
	}
	if w.Operator.Image == "" {
		return trouble(reasonNoImage, "the operator does not know its own image, which the restore needs; set --image")
	}
	if l.restore != nil {
		if err := w.deleteJob(ctx, l.restore); err != nil {
			return err
		}
		return errStale
	}
	return w.create(ctx, objects.RestoreJob(l.group, w.Operator, s.Member, claim))
}

// deleteJob deletes a job with its pods, which Kubernetes does not do by itself.
func (w *work) deleteJob(ctx context.Context, job *batchv1.Job) error {
	return w.delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
}

// freeClaim deletes the restore job that uses a claim, or the claim would wait for its end.
func (w *work) freeClaim(ctx context.Context, claim *corev1.PersistentVolumeClaim) error {
	if claim.Annotations[objects.RestoredFromAnnotation] == "" {
		return nil
	}
	job := &batchv1.Job{}
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: objects.RestoreName(w.key.Name)}, job)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if job.Annotations[objects.ClaimAnnotation] != string(claim.UID) || w.owner(w.known, job) != nil || !job.DeletionTimestamp.IsZero() {
		return nil
	}
	return w.deleteJob(ctx, job)
}

// endRestore tidies up when the group exists: it notes that the users are new, and deletes the job.
func (w *work) endRestore(ctx context.Context, l *look) error {
	if l.seen.Record.GroupID == "" || l.seen.Record.Bootstrap != nil || !l.seen.Users || !l.restored() {
		return nil
	}
	for _, claim := range l.claims {
		if claim.Annotations[objects.RestoredFromAnnotation] == "" || claim.Annotations[usersAnnotation] == l.seen.Record.GroupID || !claim.DeletionTimestamp.IsZero() {
			continue
		}
		changed := claim.DeepCopy()
		changed.Annotations[usersAnnotation] = l.seen.Record.GroupID
		if err := w.Client.Update(ctx, changed); err != nil {
			return failure("change", claim, err)
		}
	}
	job := &batchv1.Job{}
	err := w.Client.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: objects.RestoreName(w.key.Name)}, job)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if over, _, _ := outcome(job); !over || w.owner(l.group, job) != nil || !job.DeletionTimestamp.IsZero() {
		return nil
	}
	return w.deleteJob(ctx, job)
}

// explain adds to a decision of the planner what the restore job itself says.
func (l *look) explain(d plan.Decision) plan.Decision {
	text := ""
	switch d.Reason {
	case plan.ReasonRestoreFailed:
		if l.restore != nil {
			_, _, text = outcome(l.restore)
		}
		if last := lastWords(l.restorePods); last != "" {
			text = last
		}
	case plan.ReasonRestoring:
		text = holdup(l.restorePods)
	}
	if text != "" {
		d.Message += ": " + text
	}
	return d
}

// holdup says why a pod does not start.
func holdup(pods []corev1.Pod) string {
	for _, pod := range pods {
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
				return "its pod finds no node: " + c.Message
			}
		}
		for _, status := range append(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses...) {
			if s := status.State.Waiting; s != nil && s.Reason != "" && s.Reason != "PodInitializing" && s.Reason != "ContainerCreating" {
				return "its pod waits: " + strings.TrimSpace(s.Reason+" "+cmp.Or(s.Message, ""))
			}
		}
	}
	return ""
}
