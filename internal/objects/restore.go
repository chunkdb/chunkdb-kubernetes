package objects

import (
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

const (
	// RestoreContainer is the name of the container that restores a backup.
	RestoreContainer = "restore"
	// ClaimAnnotation is the UID of the claim that a restore job fills. The backup is in RestoredFromAnnotation.
	ClaimAnnotation = "chunkdb.eventvoid.dev/claim-uid"

	restoreTry = 24 * time.Hour
)

// RestoreName is the name of the restore job. A group has one at most.
func RestoreName(group string) string { return group + "-restore" }

// RestorePodLabels are the labels of the pod that restores a backup. It is no pod of the group itself.
func RestorePodLabels(group string) map[string]string {
	return map[string]string{"chunkdb.eventvoid.dev/restore-of": group}
}

// RestoreJob fills the empty volume of the founder with a backup. No server has ever started there.
//
// The job has no owner, so it survives a resource that is deleted and made again meanwhile, and the restore goes on. The
// operator deletes it when the group exists. The pod has the host name of the pod of the founder, because a server
// refuses a directory that another host wrote.
func RestoreJob(group *v1beta1.ChunkdbGroup, operator Operator, member string, claim *corev1.PersistentVolumeClaim) *batchv1.Job {
	from := group.Spec.RestoreFrom
	storeArgs, storeVolume, storeMount := backupStore(from.Source)
	args := append([]string{
		"--name", from.Name,
		"--data-dir", dataMount + "/data",
		"--staging-dir", "/staging",
		"--require-host", PodName(member),
		"--admin-user", OperatorLogin.User,
		"--admin-password-file", secretsMount + "operator/" + PasswordKey,
		"--timeout", fmt.Sprintf("%ds", int64(restoreTry/time.Second)),
	}, storeArgs...)

	server := podTemplate(group, Member{Name: member, Image: group.Spec.Image}).Spec
	notes := map[string]string{ClaimAnnotation: string(claim.UID), RestoredFromAnnotation: from.Name}
	meta := kept(group, RestoreName(group.Name))
	meta.Annotations = notes
	object := &batchv1.Job{
		ObjectMeta: meta,
		Spec: batchv1.JobSpec{
			BackoffLimit: ptr.To(int32(5)),
			// A pod that cannot start for so long is a failure that a person has to see.
			ActiveDeadlineSeconds: ptr.To(int64(2 * restoreTry / time.Second)),
			// Only for a job whose resource never came back.
			TTLSecondsAfterFinished: ptr.To(int32(7 * 24 * 60 * 60)),
			PodFailurePolicy: &batchv1.PodFailurePolicy{Rules: []batchv1.PodFailurePolicyRule{{
				// Wrong settings, or a volume with other data. A repeat does not help.
				Action: batchv1.PodFailurePolicyActionFailJob,
				OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
					ContainerName: ptr.To(RestoreContainer), Operator: batchv1.PodFailurePolicyOnExitCodesOpIn, Values: []int32{2},
				},
			}}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: RestorePodLabels(group.Name), Annotations: notes},
				Spec: corev1.PodSpec{
					RestartPolicy:                corev1.RestartPolicyNever,
					Hostname:                     PodName(member),
					AutomountServiceAccountToken: ptr.To(false),
					EnableServiceLinks:           ptr.To(false),
					PriorityClassName:            server.PriorityClassName,
					ImagePullSecrets:             server.ImagePullSecrets,
					SecurityContext:              server.SecurityContext,
					NodeSelector:                 server.NodeSelector,
					Tolerations:                  server.Tolerations,
					InitContainers: []corev1.Container{{
						Name: "install", Image: operator.Image, Command: []string{"/chunkdb-restore", "install", "/tools/chunkdb-restore"},
						SecurityContext: restricted(), VolumeMounts: []corev1.VolumeMount{{Name: "tools", MountPath: "/tools"}},
						Resources: requests("10m", "32Mi"),
					}},
					Containers: []corev1.Container{{
						Name: RestoreContainer, Image: group.Spec.Image, Command: []string{"/tools/chunkdb-restore", "run"}, Args: args,
						TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
						SecurityContext:          restricted(),
						Resources:                requests("100m", "256Mi"),
						VolumeMounts: []corev1.VolumeMount{
							{Name: "tools", MountPath: "/tools", ReadOnly: true}, {Name: "staging", MountPath: "/staging"},
							{Name: "chunkdb-data", MountPath: dataMount}, storeMount, mount("operator"),
						},
					}},
					Volumes: []corev1.Volume{
						{Name: "tools", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
						// The downloaded file. The volume of the founder has to hold two more copies of it for a while.
						stagingVolume(group.Spec.Storage.ClassName, group.Spec.Storage.Size),
						{Name: "chunkdb-data", VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name},
						}},
						storeVolume,
						secretVolume("operator", LoginSecretName(group, OperatorLogin)),
					},
				},
			},
		},
	}
	object.SetGroupVersionKind(batchv1.SchemeGroupVersion.WithKind("Job"))
	return object
}
