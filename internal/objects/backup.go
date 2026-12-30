package objects

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

const (
	// BackupContainer is the name of the container that makes a backup.
	BackupContainer = "backup"

	// backupLeeway is the time that a job has beyond one try, for its start and its repeats.
	backupLeeway = 10 * time.Minute

	defaultBackupTimeout = 6 * time.Hour
	defaultKeep          = 7
)

// BackupName is the name of the CronJob.
func BackupName(group string) string { return group + "-backup" }

// BackupTimeout is the time in which a scheduled backup is there, or its job has failed.
func BackupTimeout(group *v1beta1.ChunkdbGroup) time.Duration {
	return backupTry(group) + backupLeeway
}

func backupTry(group *v1beta1.ChunkdbGroup) time.Duration {
	if timeout := group.Spec.Backup.Timeout; timeout != nil && timeout.Duration > 0 {
		return timeout.Duration
	}
	return defaultBackupTimeout
}

// BackupCronJob makes the backups of a group. It is nil if the group wants none. members are those that the job asks
// first, and it finds the others itself. It takes the copy from a healthy follower. image is the one of the servers,
// because the version that made a backup also checks it.
//
// The program has its own rules for two runs at the same time and for old backups, so nothing here depends on the operator
// once the CronJob exists.
func BackupCronJob(group *v1beta1.ChunkdbGroup, operator Operator, members []string, image string) *batchv1.CronJob {
	backup := group.Spec.Backup
	if backup == nil {
		return nil
	}
	var addresses []string
	for _, member := range members {
		addresses = append(addresses, fmt.Sprintf("%s:%d", host(group, member), ServerPort))
	}
	// Every member behind the Service names the others, so the job also finds a group whose members changed without the operator.
	addresses = append(addresses, fmt.Sprintf("%s.%s.svc:%d", group.Name, group.Namespace, ServerPort))
	try := int64(backupTry(group) / time.Second)
	args := []string{
		"--uri", fmt.Sprintf("chunks://%s@%s/", BackupLogin.User, strings.Join(addresses, ",")),
		"--password-file", secretsMount + "backup/" + PasswordKey,
		"--ca-file", secretsMount + "ca/" + CAKey,
		"--staging-dir", "/staging",
		"--keep", strconv.Itoa(int(cmp.Or(backup.Retention.Keep, defaultKeep))),
		"--days", strconv.Itoa(int(backup.Retention.Days)),
		"--timeout", fmt.Sprintf("%ds", try),
		"--result-file", corev1.TerminationMessagePathDefault,
	}
	storeArgs, storeVolume, storeMount := backupStore(backup.Destination)
	args = append(args, storeArgs...)

	size := group.Spec.Storage.Size
	if backup.Staging.Size != nil {
		size = *backup.Staging.Size
	}
	class := group.Spec.Storage.ClassName
	if backup.Staging.ClassName != nil {
		class = backup.Staging.ClassName
	}
	// The user, the group and the profile of the servers.
	server := podTemplate(group, Member{Name: MemberName(group.Name, 0), Image: image}).Spec
	pod := corev1.PodSpec{
		RestartPolicy:                corev1.RestartPolicyNever,
		AutomountServiceAccountToken: ptr.To(false),
		EnableServiceLinks:           ptr.To(false),
		ImagePullSecrets:             server.ImagePullSecrets,
		SecurityContext:              server.SecurityContext,
		NodeSelector:                 server.NodeSelector,
		Tolerations:                  server.Tolerations,
		InitContainers: []corev1.Container{{
			Name: "install", Image: operator.Image, Command: []string{"/chunkdb-backup", "install", "/tools/chunkdb-backup"},
			SecurityContext: restricted(), VolumeMounts: []corev1.VolumeMount{{Name: "tools", MountPath: "/tools"}},
			Resources: requests("10m", "32Mi"),
		}},
		Containers: []corev1.Container{{
			Name: BackupContainer, Image: image, Command: []string{"/tools/chunkdb-backup", "run"}, Args: args,
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          restricted(),
			Resources:                requests("100m", "256Mi"),
			VolumeMounts: []corev1.VolumeMount{
				{Name: "tools", MountPath: "/tools", ReadOnly: true}, {Name: "staging", MountPath: "/staging"}, storeMount, mount("backup"), mount("ca"),
			},
		}},
		Volumes: []corev1.Volume{
			{Name: "tools", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			stagingVolume(class, size),
			storeVolume,
			secretVolume("backup", LoginSecretName(group, BackupLogin)),
			{Name: "chunkdb-ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: CAConfigMap(group.Name)},
			}}},
		},
	}
	object := &batchv1.CronJob{
		ObjectMeta: owned(group, BackupName(group.Name)),
		Spec: batchv1.CronJobSpec{
			Schedule: backup.Schedule,
			TimeZone: ptr.To("Etc/UTC"),
			// A job is not finished while one of its pods is on a node that does not answer. Forbid would then stop all
			// later backups. Two jobs at the same time do no harm.
			ConcurrencyPolicy:          batchv1.AllowConcurrent,
			StartingDeadlineSeconds:    ptr.To(int64(3600)),
			SuccessfulJobsHistoryLimit: ptr.To(int32(1)),
			FailedJobsHistoryLimit:     ptr.To(int32(1)),
			JobTemplate: batchv1.JobTemplateSpec{
				// The operator finds the jobs by these labels, also one that a person made from the CronJob.
				ObjectMeta: metav1.ObjectMeta{Labels: labels(group)},
				Spec: batchv1.JobSpec{
					BackoffLimit: ptr.To(int32(2)),
					// The program ends earlier by itself, because Kubernetes deletes the pod and its log here.
					ActiveDeadlineSeconds: ptr.To(try + int64(backupLeeway/time.Second)),
					// The staging volume goes with the job.
					TTLSecondsAfterFinished: ptr.To(int32(24 * 60 * 60)),
					PodFailurePolicy: &batchv1.PodFailurePolicy{Rules: []batchv1.PodFailurePolicyRule{{
						// 2: wrong settings. 3: the backup is complete, but old ones could not be deleted. A repeat helps with neither.
						Action: batchv1.PodFailurePolicyActionFailJob,
						OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
							ContainerName: ptr.To(BackupContainer), Operator: batchv1.PodFailurePolicyOnExitCodesOpIn, Values: []int32{2, 3},
						},
					}}},
					Template: corev1.PodTemplateSpec{
						// Not the labels of the group, or the Services and the budget would take the pod for a member.
						ObjectMeta: metav1.ObjectMeta{Labels: BackupPodLabels(group)},
						Spec:       pod,
					},
				},
			},
		},
	}
	object.SetGroupVersionKind(batchv1.SchemeGroupVersion.WithKind("CronJob"))
	return object
}

// requests are what a container needs at least. A quota of the namespace refuses a pod without them.
func requests(cpu, memory string) corev1.ResourceRequirements {
	return corev1.ResourceRequirements{Requests: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory),
	}}
}

// stagingVolume is a volume that goes with its pod.
func stagingVolume(class *string, size resource.Quantity) corev1.Volume {
	return corev1.Volume{Name: "staging", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{
		VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, StorageClassName: class,
			Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: size}},
		}},
	}}}
}

// backupStore gives the flags, the volume and the mount for a place of backups.
func backupStore(store v1beta1.BackupStore) ([]string, corev1.Volume, corev1.VolumeMount) {
	if store.S3 == nil {
		return []string{"--dir", "/backups"},
			corev1.Volume{Name: "backups", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: store.ClaimName},
			}},
			corev1.VolumeMount{Name: "backups", MountPath: "/backups"}
	}
	s3 := store.S3
	args := []string{"--s3-endpoint", s3.Endpoint, "--s3-bucket", s3.Bucket, "--s3-credentials-dir", secretsMount + "s3"}
	if s3.AllowHTTP {
		args = append(args, "--s3-allow-http")
	}
	if s3.Prefix != "" {
		args = append(args, "--s3-prefix", s3.Prefix)
	}
	if s3.Region != "" {
		args = append(args, "--s3-region", s3.Region)
	}
	return args, secretVolume("s3", s3.CredentialsSecretName), mount("s3")
}
