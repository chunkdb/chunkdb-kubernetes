package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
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
	wanted := objects.BackupCronJob(l.group, w.Operator, members, l.backupImage(members))
	present := &batchv1.CronJob{}
	err := w.Client.Get(ctx, client.ObjectKeyFromObject(wanted), present)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return err
	case err != nil: // Its own age says since when.
	case present.Spec.Schedule != wanted.Spec.Schedule:
		wanted.Annotations = map[string]string{scheduleAnnotation: l.seen.Now.Format(time.RFC3339)}
	case present.Annotations[scheduleAnnotation] != "":
		wanted.Annotations = map[string]string{scheduleAnnotation: present.Annotations[scheduleAnnotation]}
	}
	return w.ensure(ctx, l.group, wanted)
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
	if job.Spec.Schedule != l.group.Spec.Backup.Schedule {
		return // The cache does not have the new schedule yet, and so not since when it is.
	}
	limit := objects.BackupTimeout(l.group)
	schedule, err := cron.ParseStandard(l.group.Spec.Backup.Schedule)
	if err != nil {
		set(metav1.ConditionFalse, reasonBackupMissing, "the schedule is not valid: "+err.Error())
		return
	}

	const layout = "2006-01-02 15:04 UTC"
	last, newest := time.Time{}, ""
	if b := s.LastBackup; b != nil && strings.HasPrefix(b.Name, backupFolder(l)) {
		last, newest = b.Time.Time, "the newest backup is from "+b.Time.UTC().Format(layout)
	}
	// The CronJob remembers the end of its last good job. If that was not the job of this backup, the operator has missed one
	// that is gone since.
	if done := job.Status.LastSuccessfulTime; done != nil && done.After(last.Add(limit)) {
		last, newest = done.Time, "the job of the newest backup ended at "+done.UTC().Format(layout)
	}
	// Nobody can expect a backup from the time before this schedule.
	from := last
	for _, since := range []time.Time{job.CreationTimestamp.Time, scheduledSince(job)} {
		if since.After(from) {
			from = since
		}
	}
	due := schedule.Next(from.UTC())
	failure := w.memory.backups.failure
	suffix := ""
	if failure != "" {
		suffix = "; " + failure
		w.tell(l, "backup", reasonBackupFailed, failure)
	}
	late := l.seen.Now.After(due.Add(limit)) || failure != "" && !w.memory.backups.began.Before(due)
	switch {
	case due.IsZero():
		set(metav1.ConditionFalse, reasonBackupMissing, "the schedule names no time that ever comes")
	case late && last.IsZero():
		set(metav1.ConditionFalse, reasonBackupMissing, "there is no backup yet, and the first one was due at "+due.Format(layout)+suffix)
	case late:
		set(metav1.ConditionFalse, reasonBackupMissing, newest+", and the next one was due at "+due.Format(layout)+suffix)
	case last.IsZero():
		set(metav1.ConditionUnknown, reasonBackupFirst, "the first backup is due at "+due.Format(layout)+suffix)
	case l.seen.Now.After(schedule.Next(last.UTC()).Add(limit)):
		// The newest one is from before this schedule and older than it allows.
		set(metav1.ConditionUnknown, reasonBackupFirst, newest+", and the first one of the present schedule is due at "+due.Format(layout)+suffix)
	default:
		set(metav1.ConditionTrue, reasonBackupRecent, newest+suffix)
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

// scheduleAnnotation is on the CronJob: the time since when it has its present schedule.
const scheduleAnnotation = "chunkdb.eventvoid.dev/scheduled-since"

func scheduledSince(job *batchv1.CronJob) time.Time {
	since, err := time.Parse(time.RFC3339, job.Annotations[scheduleAnnotation])
	if err != nil {
		return time.Time{}
	}
	return since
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
		// kubectl create job --from makes the CronJob the controller too.
		if !metav1.IsControlledBy(job, owner) {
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
			made := &v1beta1.BackupStatus{Name: result.Name, SizeBytes: result.SizeBytes, Time: metav1.NewTime(timeOf(result, job, l.seen.Now))}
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

// timeOf is the time of a backup by the clock of the server, but never outside of the time of its job. With a server whose
// clock is ahead, the backup would look recent long after the last one.
func timeOf(result *backupResult, job *batchv1.Job, now time.Time) time.Time {
	end := now
	if job.Status.CompletionTime != nil {
		end = job.Status.CompletionTime.Time
	} else {
		for _, c := range job.Status.Conditions {
			if c.Status == corev1.ConditionTrue && !c.LastTransitionTime.IsZero() && c.LastTransitionTime.Time.Before(end) {
				end = c.LastTransitionTime.Time
			}
		}
	}
	made := result.CreatedAt
	if made.After(end) {
		made = end
	}
	if made.Before(job.CreationTimestamp.Time) {
		made = job.CreationTimestamp.Time
	}
	return made.UTC().Truncate(time.Second)
}

func newerBackup(l *look, a, b *v1beta1.BackupStatus) bool {
	return b == nil || !strings.HasPrefix(b.Name, backupFolder(l)) || a.Time.After(b.Time.Time)
}

// isBackupOf is true for a whole name that the program gives to a backup of this group.
func (l *look) isBackupOf(name string) bool {
	rest, found := strings.CutPrefix(name, backupFolder(l))
	return found && backupName.MatchString(rest)
}

var backupName = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z-t[0-9]{1,20}-i[0-9]{1,20}-[0-9a-f]{16}$`)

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
	// Anybody who may create pods can give them these labels, but only the job is their controller.
	pods.Items = slices.DeleteFunc(pods.Items, func(pod corev1.Pod) bool { return !metav1.IsControlledBy(&pod, job) })
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return a.CreationTimestamp.Compare(b.CreationTimestamp.Time) })
	var result *backupResult
	for _, pod := range pods.Items {
		for _, status := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
			end := status.State.Terminated
			if end == nil {
				continue
			}
			r := &backupResult{}
			if status.Name == objects.BackupContainer && (end.ExitCode == 0 || end.ExitCode == exitRetention) &&
				json.Unmarshal([]byte(end.Message), r) == nil && l.isBackupOf(r.Name) && r.SizeBytes > 0 {
				result = r
			}
		}
	}
	return result, lastWords(pods.Items), nil
}

// lastWords is the last line that a failed container of the last pod wrote. The pods are in the order of their creation.
func lastWords(pods []corev1.Pod) string {
	reason := ""
	for _, pod := range pods {
		for _, status := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
			if end := status.State.Terminated; end != nil && end.ExitCode != 0 && (status.Name != objects.BackupContainer || end.ExitCode != exitRetention) {
				lines := strings.Split(strings.TrimSpace(end.Message), "\n")
				reason = cmp.Or(strings.TrimSpace(lines[len(lines)-1]), fmt.Sprintf("the container %s ended with %d %s", status.Name, end.ExitCode, end.Reason))
			}
		}
	}
	return reason
}
