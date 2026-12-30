package plan_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/backup"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
)

// withBackups is a group that wants a backup each hour.
func withBackups() v1beta1.ChunkdbGroupSpec {
	spec := minimal(3)
	spec.Backup = &v1beta1.Backup{Schedule: "0 * * * *", Destination: v1beta1.BackupStore{ClaimName: "backups"}, Retention: v1beta1.Retention{Keep: 3},
		Timeout: &metav1.Duration{Duration: 10 * time.Minute}}
	return spec
}

func (r *rig) cronJob() *batchv1.CronJob {
	job := &batchv1.CronJob{}
	err := r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-backup"}, job)
	if apierrors.IsNotFound(err) {
		return nil
	}
	r.must(err)
	return job
}

// finish is a job that is over, with the end of its pod. A person can have made it.
func (r *rig) finish(name string, exit int32, message string) {
	ctx := context.Background()
	r.sim.Pass(time.Second)
	owner := r.cronJob()
	condition := batchv1.JobComplete
	if exit != 0 {
		condition = batchv1.JobFailureTarget
	}
	template := owner.Spec.JobTemplate
	r.must(r.api.Create(ctx, &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "maps", Labels: template.Labels, CreationTimestamp: metav1.NewTime(r.sim.Now()),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "CronJob", Name: owner.Name, UID: owner.UID}}},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: condition, Status: corev1.ConditionTrue, Reason: "PodFailurePolicy"}}},
	}))
	labels := map[string]string{batchv1.JobNameLabel: name}
	for key, value := range template.Spec.Template.Labels {
		labels[key] = value
	}
	r.must(r.api.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-x", Namespace: "maps", Labels: labels},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: objects.BackupContainer,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exit, Message: message}}}}},
	}))
}

// record is what the program says about a complete backup.
func (r *rig) record(group string, made time.Time, problem string) string {
	data, err := json.Marshal(backup.Result{Problem: problem, Record: backup.Record{Format: 1, SizeBytes: 77, CreatedAt: made,
		Name: "group-" + group + "/" + made.UTC().Format("20060102T150405Z") + "-t4-i7-0123456789abcdef", Origin: backup.Origin{Kind: "group", ID: group, Term: 4, Index: 7}}})
	r.must(err)
	return string(data)
}

func (r *rig) wait(d time.Duration) {
	for end := r.sim.Now().Add(d); r.sim.Now().Before(end); {
		r.sim.Pass(min(5*time.Minute, end.Sub(r.sim.Now())))
		r.turns()
	}
}

func TestControllerBackups(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, withBackups())
	r.turns()
	if r.cronJob() != nil {
		t.Error("the CronJob is there before the user that it needs")
	}
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	job := r.cronJob()
	if job == nil {
		t.Fatal("no CronJob")
	}
	if args := strings.Join(job.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Args, " "); !strings.Contains(args,
		"chunks://chunkdb_backup@world-0-0.world-members.maps.svc:4242,world-1-0.world-members.maps.svc:4242,world-2-0.world-members.maps.svc:4242,world.maps.svc:4242/") {
		t.Errorf("arguments %s", args)
	}
	condition := func(status metav1.ConditionStatus, text string) {
		t.Helper()
		r.turns()
		if c := r.condition(v1beta1.ConditionBackupRecent); c.Status != status || !strings.Contains(c.Message, text) {
			t.Errorf("%s %s: %q, want %s with %q", c.Status, c.Reason, c.Message, status, text)
		}
	}
	warned := func(text string, times int) {
		t.Helper()
		count := 0
		for _, e := range r.events.texts {
			if strings.HasPrefix(e, "Warning ") && strings.Contains(e, text) {
				count++
			}
		}
		if count != times {
			t.Errorf("%d warnings with %q, want %d", count, text, times)
		}
	}
	condition(metav1.ConditionUnknown, "the first backup is due at")

	// Nothing comes. After the time for a job, that is too long.
	r.wait(85 * time.Minute)
	condition(metav1.ConditionFalse, "there is no backup yet")
	warned("there is no backup yet", 1)

	group := r.group().Status.GroupID
	made := r.sim.Now()
	r.finish("one", 0, r.record(group, made, ""))
	condition(metav1.ConditionTrue, "the newest backup is from")
	last := r.group().Status.LastBackup
	if last == nil || !strings.HasPrefix(last.Name, "group-"+group+"/") || !last.Time.Time.Equal(made.Truncate(time.Second)) || last.SizeBytes != 77 {
		t.Fatalf("%+v", last)
	}

	// A job that failed before the next one is due is a warning only. A failed scheduled one says it at once.
	r.finish("two", 1, "chunkdb-backup: copying from world-1\nchunkdb-backup: no backup was made: AUTH_FAILED\n")
	condition(metav1.ConditionTrue, "the job two failed: chunkdb-backup: no backup was made: AUTH_FAILED")
	warned("the job two failed", 1)
	r.wait(time.Hour)
	r.finish("three", 2, "wrong settings")
	condition(metav1.ConditionFalse, "the job three failed: wrong settings")

	// The record of another group, an empty message and a foreign job say nothing about this one.
	r.finish("four", 0, r.record(strings.Repeat("0", 32), r.sim.Now(), ""))
	r.finish("five", 0, "")
	r.turns()
	if got := r.group().Status.LastBackup; *got != *last {
		t.Errorf("%+v", got)
	}

	// Complete, although the old ones stay.
	r.finish("six", 3, r.record(group, r.sim.Now(), "the deletion failed: AccessDenied"))
	condition(metav1.ConditionTrue, "the job six made a backup, but: the deletion failed: AccessDenied")
	if got := r.group().Status.LastBackup; got.Time.Equal(&last.Time) {
		t.Error("the backup of a job with the exit code 3 does not count")
	}

	// A new operator says the same.
	before := r.condition(v1beta1.ConditionBackupRecent)
	r.restart()
	r.turns()
	if after := r.condition(v1beta1.ConditionBackupRecent); after.Message != before.Message {
		t.Errorf("%q, and before the restart %q", after.Message, before.Message)
	}
	wrote := len(r.writes)
	for range 10 {
		r.turns()
		r.sim.Pass(2 * time.Second)
	}
	if len(r.writes) != wrote {
		t.Errorf("writes without a reason: %v", r.writes[wrote:])
	}

	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Backup = nil })
	r.turns()
	if r.cronJob() != nil || r.condition(v1beta1.ConditionBackupRecent).Type != "" || r.group().Status.LastBackup == nil {
		t.Error("the CronJob or its condition stays, or the last backup is forgotten")
	}
}

// The write of the status can fail after the operator has read a job.
func TestControllerKeepsABackupThatItCouldNotWrite(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, withBackups())
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	r.finish("one", 0, r.record(r.group().Status.GroupID, r.sim.Now(), ""))
	r.refused = "update chunkdbgroups/status"
	_, _ = r.reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: r.key})
	r.refused = ""
	r.sim.Pass(time.Minute)
	r.turns()
	if r.group().Status.LastBackup == nil {
		t.Error("the backup is not in the status")
	}
}

// A new image that nobody runs yet must not stop the backups.
func TestControllerBacksUpWithTheImageThatRuns(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, withBackups())
	r.until("a healthy group", 60, r.healthy)
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "example/chunkdb:9.9.9" })
	r.turns()
	if image := r.cronJob().Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image; image != "v1" {
		t.Errorf("image %s", image)
	}
}

// A CronJob of somebody else with this name stays.
func TestControllerLeavesAForeignCronJob(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, withBackups())
	foreign := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: "world-backup", Namespace: "maps"}}
	r.must(r.api.Create(context.Background(), foreign))
	r.until("a problem", 60, func() bool {
		return strings.Contains(r.condition(v1beta1.ConditionNeedsDecision).Message, "CronJob world-backup exists")
	})
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Backup = nil })
	r.turns()
	if err := r.api.Get(context.Background(), client.ObjectKeyFromObject(foreign), foreign); err != nil {
		t.Errorf("the foreign CronJob: %v", err)
	}
	if slices.ContainsFunc(r.writes, func(w string) bool { return strings.HasPrefix(w, "delete cronjobs") }) {
		t.Error("the operator wanted to delete it")
	}
}

// The job asks the members of the present, and never only one that has left.
func TestControllerBacksUpTheMembersOfThePresent(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		members int32
		change  func(*rig)
		want    []string
	}{
		"replace the only member": {1, func(r *rig) { r.annotate("world-0", objects.ReplaceAnnotation, "true") }, []string{"world-1"}},
		"shrink":                  {3, func(r *rig) { r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Members = 1 }) }, nil},
	} {
		t.Run(name, func(t *testing.T) {
			spec := withBackups()
			spec.Members = test.members
			r := newRig(t, 1, spec)
			r.until("a healthy group", 80, r.healthy)
			r.turns()
			asked := func() (names []string) {
				uri := r.cronJob().Spec.JobTemplate.Spec.Template.Spec.Containers[0].Args[1]
				for _, address := range strings.Split(uri, ",") {
					if name, _, found := strings.Cut(address, "-0.world-members."); found {
						names = append(names, name[strings.LastIndex(name, "@")+1:])
					}
				}
				return names
			}
			before := asked()
			test.change(r)
			voters := func() (names []string) {
				for _, m := range r.group().Status.Members {
					if m.Voter {
						names = append(names, m.Name)
					}
				}
				return names
			}
			r.until("other voters", 200, func() bool { return r.healthy() && !slices.Equal(voters(), before) && len(voters()) == 1 })
			r.turns()
			if got := asked(); !slices.Equal(got, voters()) || test.want != nil && !slices.Equal(got, test.want) {
				t.Errorf("the job asks %v, the voters are %v", got, voters())
			}
		})
	}
}
