package plan_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

const backupName = "group-3a78d434c7124ad8a8baa1b094e8b041/20261230T030000Z-t4-i18211-9f3a2b1c8d7e6f50"

// restoreRig is what the rig knows of a restore.
type restoreRig struct {
	// fails is what the next job says before it fails.
	fails string
	// resets and wrong count the resets of the users, and the questions with a password that nobody has.
	resets, wrong int
	// changed is true if a person gave the user for the backups another password.
	changed bool
}

func fromBackup(members int32) v1beta1.ChunkdbGroupSpec {
	spec := minimal(members)
	spec.RestoreFrom = &v1beta1.RestoreFrom{Name: backupName, Source: v1beta1.BackupStore{ClaimName: "backups"}}
	return spec
}

func (r *rig) theJob() *batchv1.Job {
	job := &batchv1.Job{}
	err := r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-restore"}, job)
	if apierrors.IsNotFound(err) {
		return nil
	}
	r.must(err)
	return job
}

func (r *rig) restorePods() []corev1.Pod {
	pods := &corev1.PodList{}
	r.must(r.api.List(context.Background(), pods, client.InNamespace("maps"), client.MatchingLabels(objects.RestorePodLabels("world"))))
	return pods.Items
}

// restoreJob is the job for the simulation. A pod that lost its job still writes.
func (r *rig) restoreJob() plan.Job {
	of := func(o client.Object, state plan.JobState) plan.Job {
		return plan.Job{State: state, ClaimUID: o.GetAnnotations()[objects.ClaimAnnotation], Backup: o.GetAnnotations()[objects.RestoredFromAnnotation]}
	}
	job := r.theJob()
	if job == nil {
		for _, pod := range r.restorePods() {
			if pod.Status.Phase == corev1.PodRunning {
				return of(&pod, plan.JobRunning)
			}
		}
		return plan.Job{}
	}
	state := plan.JobRunning
	for _, c := range job.Status.Conditions {
		switch c.Type {
		case batchv1.JobComplete:
			state = plan.JobDone
		case batchv1.JobFailed:
			state = plan.JobFailed
		}
	}
	return of(job, state)
}

// playRestore is the work of the kubelet and of Kubernetes on the job.
func (r *rig) playRestore() {
	ctx := context.Background()
	job := r.theJob()
	for _, pod := range r.restorePods() {
		if job == nil || pod.OwnerReferences[0].UID != job.UID {
			if pod.Status.Phase == corev1.PodRunning && r.sim.Restore().State == plan.JobRunning {
				continue // It takes its time to stop.
			}
			r.must(r.api.Delete(ctx, &pod))
		}
	}
	if job == nil || len(job.Status.Conditions) > 0 {
		return
	}
	pods := r.restorePods()
	if len(pods) == 0 {
		yes := true
		pod := &corev1.Pod{ObjectMeta: *job.Spec.Template.ObjectMeta.DeepCopy(), Spec: *job.Spec.Template.Spec.DeepCopy()}
		pod.Name, pod.Namespace = "world-restore-x", "maps"
		pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: &yes}}
		pod.Status.Phase = corev1.PodRunning
		r.must(r.api.Create(ctx, pod))
		return
	}
	pod, condition := &pods[0], batchv1.JobComplete
	switch {
	case r.restore.fails != "":
		condition = batchv1.JobFailed
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: objects.RestoreContainer,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2, Message: r.restore.fails}}}}
		pod.Status.Phase, r.restore.fails = corev1.PodFailed, ""
	case r.sim.Restore().State != plan.JobDone:
		return
	default:
		pod.Status.Phase = corev1.PodSucceeded
	}
	r.must(r.api.Status().Update(ctx, pod))
	job.Status.Conditions = []batchv1.JobCondition{{Type: condition, Status: corev1.ConditionTrue}}
	r.must(r.api.Status().Update(ctx, job))
}

// isRestored is true for a group that began with a backup.
func (r *rig) isRestored() bool {
	claims := &corev1.PersistentVolumeClaimList{}
	r.must(r.api.List(context.Background(), claims))
	return slices.ContainsFunc(claims.Items, func(c corev1.PersistentVolumeClaim) bool { return c.Annotations[objects.RestoredFromAnnotation] != "" })
}

func (s *simServers) HasReset(_ context.Context, _ server.Target, _ server.Password) (has bool, err error) {
	err = s.r.call("ask for the reset", func() error {
		if has = s.r.sim.HasUsers() && !s.r.restore.changed; !has {
			s.r.restore.wrong++
		}
		return nil
	})
	return has, err
}

func (s *simServers) ResetUsers(_ context.Context, leader server.Reading, _ server.Passwords) server.Result {
	if !s.r.isRestored() {
		s.r.t.Error("the users of a group that did not begin with a backup are made anew")
	}
	if s.r.api.Get(context.Background(), s.r.key, &corev1.Service{}) == nil {
		s.r.t.Error("the users are made anew after the group was open for clients")
	}
	result := s.statement(plan.Step{Kind: plan.StepCreateUsers, Leader: leader.Target.Member})
	if result.Outcome == server.Done {
		s.r.restore.resets++
	}
	return result
}

// restored checks a group that came from the backup.
func (r *rig) restored(members int) {
	r.t.Helper()
	r.until("a healthy group", 160, func() bool { return r.healthy() && r.theJob() == nil && len(r.restorePods()) == 0 })
	r.settled(members)
	if !r.sim.HasUsers() {
		r.fatal("the group still has the users of the backup")
	}
	resets := r.restore.resets
	r.restart()
	for range 5 {
		r.turns()
		r.round()
	}
	if r.restore.resets != resets {
		r.fatal("a new operator resets the users again")
	}
	if r.theJob() != nil {
		r.fatal("the job came back")
	}
}

func TestControllerRestores(t *testing.T) {
	for _, members := range []int32{1, 3} {
		t.Run(fmt.Sprint(members), func(t *testing.T) {
			t.Parallel()
			probe := newRig(t, 1, fromBackup(members))
			probe.until("the job", 20, func() bool { return probe.theJob() != nil })
			job, claim := probe.theJob(), probe.claim("world-0")
			pod := job.Spec.Template.Spec
			if args := strings.Join(pod.Containers[0].Args, " "); pod.Hostname != "world-0-0" || !strings.Contains(args, "--require-host world-0-0") ||
				!strings.Contains(args, "--name "+backupName) || !strings.Contains(args, "--admin-user chunkdb_operator") || job.Annotations[objects.ClaimAnnotation] != string(claim.UID) {
				t.Errorf("host name %s, %v, arguments %s", pod.Hostname, job.Annotations, args)
			}
			if len(job.OwnerReferences) != 0 || job.Spec.Template.Labels[objects.GroupLabel] != "" {
				t.Errorf("owners %v, labels %v", job.OwnerReferences, job.Spec.Template.Labels)
			}
			probe.until("a healthy group", 100, probe.healthy)
			// The volume of the founder can belong to a node, where no other member may be.
			for i, write := range probe.writes {
				if strings.HasPrefix(write, "create statefulsets ") {
					if write != "create statefulsets world-0" {
						t.Errorf("the first server is %q, write %d", write, i)
					}
					break
				}
			}
			total := probe.calls
			probe.restored(int(members))
			// One question before the reset, and never one in a loop.
			if probe.restore.resets != 1 || probe.restore.wrong > 1 {
				t.Errorf("%d resets, %d wrong passwords", probe.restore.resets, probe.restore.wrong)
			}

			step := 61
			if *thorough {
				step = 1
			}
			for _, late := range []bool{false, true} {
				for n := 1; n <= total; n += step {
					t.Run(fmt.Sprintf("dies at %d late=%v", n, late), func(t *testing.T) {
						t.Parallel()
						r := newRig(t, 1, fromBackup(members))
						r.late, r.dies = late, n
						r.restored(int(members))
					})
					t.Run(fmt.Sprintf("made again at %d late=%v", n, late), func(t *testing.T) {
						t.Parallel()
						r := newRig(t, 1, fromBackup(members))
						r.late, r.dies = late, n
						for !r.dead && r.calls < n && !r.healthy() {
							r.turns()
							r.round()
						}
						r.restart()
						r.must(r.api.Delete(context.Background(), r.group()))
						r.until("the resource is gone", 60, func() bool { return r.group() == nil })
						r.create()
						r.restored(int(members))
					})
				}
			}
		})
	}
}

// A job that failed waits for a person, who sees why. The status names what the program said.
func TestControllerRestoreFails(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, fromBackup(3))
	r.restore.fails = "chunkdb-restore: downloading\nchunkdb-restore: wrong settings: no such bucket"
	r.until("a question", 40, func() bool { return r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionTrue) })
	c := r.condition(v1beta1.ConditionNeedsDecision)
	if c.Reason != string(plan.ReasonRestoreFailed) || !strings.Contains(c.Message, "wrong settings: no such bucket") || strings.Contains(c.Message, "downloading") {
		t.Errorf("%+v", c)
	}
	uid := r.theJob().UID
	for range 5 {
		r.turns()
		r.round()
	}
	if r.theJob().UID != uid {
		t.Error("the operator tries again without the person")
	}
	r.must(r.api.Delete(context.Background(), r.theJob()))
	r.restored(3)
}

// A person deletes the job while its pod still writes. No second job works on the volume beside it.
func TestControllerWaitsForThePodOfADeletedJob(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, fromBackup(1))
	r.until("a pod", 40, func() bool { return len(r.restorePods()) == 1 })
	pod := r.restorePods()[0]
	r.must(r.api.Delete(context.Background(), r.theJob()))
	for range 3 {
		r.turns()
		if r.theJob() != nil && len(r.restorePods()) > 0 {
			t.Fatal("two restores at the same time")
		}
	}
	r.must(r.api.Delete(context.Background(), &pod))
	r.restored(1)
}

// The volumes and the Secrets of another group with this name stay until a person deletes them.
func TestControllerRestoresOnlyIntoANewGroup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	old, password := r.group().Status.GroupID, r.secret("world-backup")
	r.must(r.api.Delete(ctx, r.group()))
	r.until("the resource is gone", 60, func() bool { return r.group() == nil })
	r.spec = fromBackup(3)
	r.create()
	asks := func(reason string) string {
		t.Helper()
		r.until("the question "+reason, 60, func() bool { return r.condition(v1beta1.ConditionNeedsDecision).Reason == reason })
		return r.condition(v1beta1.ConditionNeedsDecision).Message
	}
	asks(string(plan.ReasonVolumesExist))
	if r.theJob() != nil {
		t.Fatal("a restore over another group")
	}
	claims := &corev1.PersistentVolumeClaimList{}
	r.must(r.api.List(ctx, claims))
	for _, claim := range claims.Items {
		r.must(r.api.Delete(ctx, &claim))
	}
	text := asks("OldSecrets")
	for _, login := range []string{"operator", "admin", "probe", "monitor", "backup", "peer"} {
		name := "world-" + login
		if !strings.Contains(text, name) {
			t.Errorf("%q does not name %s", text, name)
		}
		r.must(r.api.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "maps"}}))
	}
	r.restored(3)
	if got := r.group().Status.GroupID; got == old {
		t.Error("the new group has the ID of the old one")
	}
	if bytes.Equal(password, r.secret("world-backup")) {
		t.Error("the password is the old one")
	}
}

// With volumes.onDelete: Delete, a running restore does not hold the deletion up.
func TestControllerDeletesDuringARestore(t *testing.T) {
	t.Parallel()
	spec := fromBackup(3)
	spec.Volumes.OnDelete = v1beta1.DeleteVolumes
	r := newRig(t, 1, spec)
	r.until("the job", 20, func() bool { return r.theJob() != nil })
	r.must(r.api.Delete(context.Background(), r.group()))
	r.until("the resource is gone", 60, func() bool { return r.group() == nil })
	if r.theJob() != nil {
		t.Error("the job stays")
	}
	if claim := r.claim("world-0"); claim != nil && claim.DeletionTimestamp == nil {
		t.Error("the volume stays")
	}
}

// After the group is open, its users belong to the people, also if the resource is made again without restoreFrom.
func TestControllerNeverResetsUsersOfAnOpenGroup(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, fromBackup(3))
	r.restored(3)
	id, resets := r.group().Status.GroupID, r.restore.resets
	// The password says nothing any more. The note on the claims does, also after the resource is made again.
	r.restore.changed = true
	for _, spec := range []v1beta1.ChunkdbGroupSpec{fromBackup(3), minimal(3)} {
		r.must(r.api.Delete(context.Background(), r.group()))
		r.until("the resource is gone", 60, func() bool { return r.group() == nil })
		r.spec = spec
		r.create()
		r.until("a healthy group", 120, r.healthy)
		if got := r.group().Status.GroupID; got != id || r.restore.resets != resets {
			t.Errorf("group %s became %s, %d resets", id, got, r.restore.resets-resets)
		}
	}
	// Without the notes, the Services tell that the group is open.
	claims := &corev1.PersistentVolumeClaimList{}
	r.must(r.api.List(context.Background(), claims))
	for _, claim := range claims.Items {
		delete(claim.Annotations, "chunkdb.eventvoid.dev/users-reset")
		r.must(r.api.Update(context.Background(), &claim))
	}
	r.restart()
	r.turns()
	r.round()
	// A user that somebody dropped comes back, and the others stay as they are.
	r.sim.DropUser()
	r.restart()
	r.until("the users", 20, r.sim.HasUsers)
	if r.restore.resets != resets {
		t.Error("the users of an open group are made anew")
	}
}
