package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
)

// The reasons of the condition BackupRecent.
const (
	reasonBackupRecent  = "Recent"
	reasonBackupMissing = "BackupMissing"
	reasonBackupFirst   = "WaitingForTheFirst"
	reasonBackupFailed  = "BackupFailed"
	reasonNoImage       = "ImageUnknown"
)

// exitRetention is the exit code of a backup that is complete although old ones could not be deleted.
const exitRetention = 3

// clockSlack is how far a time from a server may be in the future.
const clockSlack = 15 * time.Minute

// backupMemory is what the finished jobs said. A new operator reads them again.
type backupMemory struct {
	read map[types.UID]bool
	// last is the newest backup in them. It waits here too, because the write of a status can fail.
	last *v1beta1.BackupStatus
	// failure is the last job that failed, or empty if a later one did not. began is when it did.
	failure string
	began   time.Time
}

// backupResult is what the program writes as the termination message of its container. The fields are those of
// backup.Result. That package would bring the client of the bucket into the operator.
type backupResult struct {
	Name      string    `json:"name"`
	SizeBytes int64     `json:"sizeBytes"`
	CreatedAt time.Time `json:"createdAt"`
	Problem   string    `json:"problem"`
}

// scheduleBackups keeps the CronJob of the group.
func (w *work) scheduleBackups(ctx context.Context, l *look) error {
	if l.group.Spec.Backup == nil {
		job := &batchv1.CronJob{}
		if err := w.Client.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: objects.BackupName(w.key.Name)}, job); err != nil {
			return client.IgnoreNotFound(err)
		}
		if w.owner(l.group, job) != nil {
			return nil
		}
		return w.delete(ctx, job)
	}
	if l.seen.Record.GroupID == "" || l.seen.Record.Bootstrap != nil || !l.seen.Users {
		return nil // The user for the backups does not exist yet.
	}
	if w.Operator.Image == "" {
		return trouble(reasonNoImage, "the operator does not know its own image, which the backups need; set --image")
	}
	var members []string
	for _, name := range slices.SortedFunc(maps.Keys(l.seen.Record.Members), byNumber) {
		if l.seen.Record.Members[name].Voter && l.numbered(name) {
			members = append(members, name)
		}
	}
	if len(members) == 0 {
		return nil
	}
	_, err := w.ensure(ctx, l.group, objects.BackupCronJob(l.group, w.Operator, members, l.backupImage(members)))
	return err
}

// backupImage is an image that runs in the group. The one in the spec can be new and wrong.
func (l *look) backupImage(members []string) string {
	image := ""
	for _, name := range members {
		m := l.seen.Members[name]
		if m.Pod == nil || !m.Pod.Started {
			continue
		}
		if m.Pod.Template.Image == l.want.Image {
			return l.want.Image
		}
		image = cmp.Or(image, m.Pod.Template.Image)
	}
	return cmp.Or(image, l.want.Image)
}

// reportBackups writes the last backup and the condition BackupRecent.
func (w *work) reportBackups(ctx context.Context, l *look, s *v1beta1.ChunkdbGroupStatus) {
	if l.group.Spec.Backup == nil {
		meta.RemoveStatusCondition(&s.Conditions, v1beta1.ConditionBackupRecent)
		return
	}
	if l.want.Deleted {
		return
	}
	job := &batchv1.CronJob{}
	err := w.Client.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: objects.BackupName(w.key.Name)}, job)
	if client.IgnoreNotFound(err) != nil {
		return // The status keeps what it says.
	}
	set := func(status metav1.ConditionStatus, reason, message string) {
		meta.SetStatusCondition(&s.Conditions, metav1.Condition{Type: v1beta1.ConditionBackupRecent, Status: status, Reason: reason,
			Message: short(message), ObservedGeneration: l.group.Generation, LastTransitionTime: metav1.NewTime(l.seen.Now)})
		if status == metav1.ConditionFalse {
			w.tell(l, "backup-missing", reason, message)
		} else {
			w.memory.told["backup-missing"] = ""
		}
	}
	if err != nil || !metav1.IsControlledBy(job, l.group) {
		set(metav1.ConditionUnknown, reasonBackupFirst, "the backups begin when the group works")
		return
	}
	if err := w.readBackupJobs(ctx, l, job, s); err != nil {
		return
	}
	schedule, err := cron.ParseStandard(l.group.Spec.Backup.Schedule)
	if err != nil {
		set(metav1.ConditionFalse, reasonBackupMissing, "the schedule is not valid: "+err.Error())
		return
	}

	const layout = "2006-01-02 15:04 UTC"
	last, from := time.Time{}, job.CreationTimestamp.Time
	if b := s.LastBackup; b != nil && strings.HasPrefix(b.Name, backupFolder(l)) {
		last = b.Time.Time
	}
	// The operator can have missed a job that is gone since. The CronJob remembers its time.
	if done := job.Status.LastSuccessfulTime; done != nil && done.After(last) {
		last = done.Time
	}
	if !last.IsZero() {
		from = last
	}
	due := schedule.Next(from.UTC())
	failure := w.memory.backups.failure
	suffix := ""
	if failure != "" {
		suffix = "; " + failure
		w.tell(l, "backup", reasonBackupFailed, failure)
	}
	late := l.seen.Now.After(due.Add(objects.BackupTimeout(l.group))) || failure != "" && !w.memory.backups.began.Before(due)
	switch {
	case due.IsZero():
		set(metav1.ConditionFalse, reasonBackupMissing, "the schedule names no time that ever comes")
	case late && last.IsZero():
		set(metav1.ConditionFalse, reasonBackupMissing, "there is no backup yet, and the first one was due at "+due.Format(layout)+suffix)
	case late:
		set(metav1.ConditionFalse, reasonBackupMissing, "the newest backup is from "+last.UTC().Format(layout)+", and the next one was due at "+due.Format(layout)+suffix)
	case last.IsZero():
		set(metav1.ConditionUnknown, reasonBackupFirst, "the first backup is due at "+due.Format(layout)+suffix)
	default:
		set(metav1.ConditionTrue, reasonBackupRecent, "the newest backup is from "+last.UTC().Format(layout)+suffix)
	}
}

// tell sends a warning, once for the same text in a row.
func (w *work) tell(l *look, topic, reason, text string) {
	if w.memory.told[topic] == text {
		return
	}
	w.memory.told[topic] = text
	w.Events.Eventf(l.group, nil, corev1.EventTypeWarning, reason, "BackUp", "%s", short(text))
}

// backupFolder is where the backups of this group are, whatever the program says.
func backupFolder(l *look) string { return "group-" + l.seen.Record.GroupID + "/" }

// readBackupJobs reads each finished job once, the oldest first. A job that a person made from the CronJob counts too.
func (w *work) readBackupJobs(ctx context.Context, l *look, owner *batchv1.CronJob, s *v1beta1.ChunkdbGroupStatus) error {
	list := &batchv1.JobList{}
	if err := w.Client.List(ctx, list, w.ofGroup()...); err != nil {
		return err
	}
	slices.SortFunc(list.Items, func(a, b batchv1.Job) int {
		return cmp.Or(a.CreationTimestamp.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name))
	})
	known := &w.memory.backups
	present := map[types.UID]bool{}
	for i := range list.Items {
		job := &list.Items[i]
		if !slices.ContainsFunc(job.OwnerReferences, func(o metav1.OwnerReference) bool { return o.UID == owner.UID }) {
			continue
		}
		over, failed, text := outcome(job)
		if !over {
			continue
		}
		present[job.UID] = true
		if known.read[job.UID] {
			continue
		}
		result, reason, err := w.readBackupPods(ctx, l, job)
		if err != nil {
			return err
		}
		if known.read == nil {
			known.read = map[types.UID]bool{}
		}
		known.read[job.UID] = true
		if result != nil {
			made := &v1beta1.BackupStatus{Name: result.Name, SizeBytes: result.SizeBytes, Time: metav1.NewTime(result.CreatedAt.UTC().Truncate(time.Second))}
			if newerBackup(l, made, known.last) {
				known.last = made
			}
		}
		switch {
		case !failed:
			known.failure, known.began = "", time.Time{}
		case result != nil:
			known.failure, known.began = fmt.Sprintf("the job %s made a backup, but: %s", job.Name, cmp.Or(result.Problem, "old backups could not be deleted")), time.Time{}
		default:
			known.failure, known.began = fmt.Sprintf("the job %s failed: %s", job.Name, cmp.Or(reason, text)), job.CreationTimestamp.Time
		}
	}
	if known.last != nil && newerBackup(l, known.last, s.LastBackup) {
		s.LastBackup = known.last.DeepCopy()
	}
	for uid := range known.read {
		if !present[uid] {
			delete(known.read, uid)
		}
	}
	return nil
}

// newerBackup compares two backups. One with a time in the future is from a clock that was wrong, so it does not win for ever.
func newerBackup(l *look, a, b *v1beta1.BackupStatus) bool {
	return b == nil || !strings.HasPrefix(b.Name, backupFolder(l)) || a.Time.After(b.Time.Time) ||
		b.Time.After(l.seen.Now.Add(clockSlack)) && !a.Time.After(l.seen.Now.Add(clockSlack))
}

// outcome tells whether a job is over. The first condition of a failure is there while a pod on a lost node still blocks
// the last one.
func outcome(job *batchv1.Job) (over, failed bool, text string) {
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete, batchv1.JobSuccessCriteriaMet:
			over = true
		case batchv1.JobFailed, batchv1.JobFailureTarget:
			over, failed, text = true, true, strings.TrimSpace(c.Reason+" "+c.Message)
		}
	}
	return over, failed, text
}

// readBackupPods reads what the pods of a job said at their end: the record of a complete backup, or the last line of the
// log. The program takes all secrets out of both.
func (w *work) readBackupPods(ctx context.Context, l *look, job *batchv1.Job) (*backupResult, string, error) {
	pods := &corev1.PodList{}
	labels := client.MatchingLabels(maps.Clone(objects.BackupPodLabels(l.group)))
	labels[batchv1.JobNameLabel] = job.Name
	if err := w.Direct.List(ctx, pods, client.InNamespace(w.key.Namespace), labels); err != nil {
		return nil, "", err
	}
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return a.CreationTimestamp.Compare(b.CreationTimestamp.Time) })
	var result *backupResult
	reason := ""
	for _, pod := range pods.Items {
		for _, status := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
			end := status.State.Terminated
			if end == nil {
				continue
			}
			r := &backupResult{}
			if status.Name == objects.BackupContainer && (end.ExitCode == 0 || end.ExitCode == exitRetention) &&
				json.Unmarshal([]byte(end.Message), r) == nil && strings.HasPrefix(r.Name, backupFolder(l)) && len(r.Name) <= 512 && r.SizeBytes > 0 {
				result = r
				continue
			}
			if end.ExitCode != 0 {
				lines := strings.Split(strings.TrimSpace(end.Message), "\n")
				reason = cmp.Or(strings.TrimSpace(lines[len(lines)-1]), fmt.Sprintf("the container %s ended with %d %s", status.Name, end.ExitCode, end.Reason))
			}
		}
	}
	return result, reason, nil
}
