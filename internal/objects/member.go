package objects

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

// Member is what the pod of a member needs to know beyond the spec.
type Member struct {
	Name string
	// Image of this member. It differs from the spec until an upgrade reaches the member.
	Image string
	// Voter members have a vote or ask for one. The others stay learners.
	Voter bool
	// Create lets the server make a new group. It has no effect together with GroupID.
	Create bool
	// GroupID is the only group that the server may join. It is empty while the group is new.
	GroupID string
	// Peers are the endpoints where a server without a group looks for one.
	Peers []string
	// Stopped keeps the member without a pod.
	Stopped bool
}

// ClaimOwner is what a claim records about its member. The fields are empty until the group gives them.
type ClaimOwner struct {
	GroupID  string
	Identity string
}

const (
	dataMount    = "/var/lib/chunkdb"
	secretsMount = "/run/chunkdb/"

	// The image runs as this user and group.
	imageID = 999
)

// Claim is the volume of a member. It has no owner, so it survives its group.
func Claim(group *v1beta1.ChunkdbGroup, member string, owner ClaimOwner) *corev1.PersistentVolumeClaim {
	meta := kept(group, ClaimName(member))
	meta.Labels[MemberLabel] = member
	meta.Annotations = map[string]string{EndpointAnnotation: Endpoint(group, member)}
	if owner.GroupID != "" {
		meta.Annotations[GroupIDAnnotation] = owner.GroupID
	}
	if owner.Identity != "" {
		meta.Annotations[IdentityAnnotation] = owner.Identity
	}
	mode := group.Spec.Storage.AccessMode
	if mode == "" {
		mode = corev1.ReadWriteOnce
	}
	object := &corev1.PersistentVolumeClaim{
		ObjectMeta: meta,
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{mode},
			StorageClassName: group.Spec.Storage.ClassName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: group.Spec.Storage.Size},
			},
		},
	}
	object.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("PersistentVolumeClaim"))
	return object
}

// StatefulSet runs the one pod of a member. A pod gets a changed template only after somebody deletes it.
//
// The annotation with the hash of the template tells whether a pod has to restart. The hash leaves out everything that
// a server ignores once it is a member: the peers, the group, and whether it creates or how it joins. A change of
// these never restarts a pod.
func StatefulSet(group *v1beta1.ChunkdbGroup, member Member) *appsv1.StatefulSet {
	template := podTemplate(group, member)
	template.Annotations[TemplateHashAnnotation] = hash(podTemplate(group, Member{Name: member.Name, Image: member.Image}))
	replicas := int32(1)
	if member.Stopped {
		replicas = 0
	}
	meta := owned(group, member.Name)
	meta.Labels[MemberLabel] = member.Name
	object := &appsv1.StatefulSet{
		ObjectMeta: meta,
		Spec: appsv1.StatefulSetSpec{
			Replicas:             &replicas,
			ServiceName:          MembersService(group.Name),
			Selector:             &metav1.LabelSelector{MatchLabels: with(GroupSelector(group), MemberLabel, member.Name)},
			UpdateStrategy:       appsv1.StatefulSetUpdateStrategy{Type: appsv1.OnDeleteStatefulSetStrategyType},
			RevisionHistoryLimit: ptr.To(int32(2)),
			Template:             template,
		},
	}
	object.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("StatefulSet"))
	return object
}

func hash(template corev1.PodTemplateSpec) string {
	data, err := json.Marshal(template)
	if err != nil {
		panic(fmt.Sprintf("a pod template has no JSON form: %v", err))
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8])
}

func podTemplate(group *v1beta1.ChunkdbGroup, member Member) corev1.PodTemplateSpec {
	extra := group.Spec.PodTemplate
	podLabels := map[string]string{}
	maps.Copy(podLabels, extra.Labels)
	maps.Copy(podLabels, with(labels(group), MemberLabel, member.Name))
	if member.Voter {
		podLabels[VoterLabel] = labelTrue
	}
	annotations := map[string]string{}
	maps.Copy(annotations, extra.Annotations)

	containers := []corev1.Container{server(group, member)}
	volumes := []corev1.Volume{
		{Name: "chunkdb-data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: ClaimName(member.Name)},
		}},
		{Name: "chunkdb-tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		secretVolume("tls", TLSSecret(group)),
		secretVolume("peer", PeerSecretName(group.Name)),
		secretVolume("operator", LoginSecretName(group, OperatorLogin)),
		secretVolume("probe", LoginSecretName(group, ProbeLogin)),
		{Name: "chunkdb-ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: CAConfigMap(group.Name)},
		}}},
	}
	if group.Spec.Monitoring.Exporter {
		containers = append(containers, exporter(group, member))
		volumes = append(volumes, secretVolume("monitor", LoginSecretName(group, MonitorLogin)))
	}
	for _, volume := range extra.Volumes {
		volumes = append(volumes, corev1.Volume{Name: volume.Name, VolumeSource: corev1.VolumeSource{
			Secret: volume.Secret, ConfigMap: volume.ConfigMap, EmptyDir: volume.EmptyDir,
		}})
	}

	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: podLabels, Annotations: annotations},
		Spec: corev1.PodSpec{
			AutomountServiceAccountToken:  ptr.To(false),
			EnableServiceLinks:            ptr.To(false),
			TerminationGracePeriodSeconds: ptr.To(int64(120)),
			PriorityClassName:             extra.PriorityClassName,
			ImagePullSecrets:              extra.ImagePullSecrets,
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: ptr.To(true),
				RunAsUser:    ptr.To(int64(imageID)),
				RunAsGroup:   ptr.To(int64(imageID)),
				// Root owns the files of a Secret, and the server reads them through this group.
				FSGroup: ptr.To(int64(imageID)),
				// Without this each start would walk through all files of the volume.
				FSGroupChangePolicy: ptr.To(corev1.FSGroupChangeOnRootMismatch),
				SeccompProfile:      &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Affinity:                  hosts(group),
			TopologySpreadConstraints: zones(group),
			NodeSelector:              group.Spec.Placement.NodeSelector,
			Tolerations:               group.Spec.Placement.Tolerations,
			Containers:                containers,
			Volumes:                   volumes,
		},
	}
}

func hosts(group *v1beta1.ChunkdbGroup) *corev1.Affinity {
	term := corev1.PodAffinityTerm{
		TopologyKey:   corev1.LabelHostname,
		LabelSelector: &metav1.LabelSelector{MatchLabels: GroupSelector(group)},
	}
	rule := &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term}}
	if group.Spec.Placement.Hosts == v1beta1.Prefer {
		rule = &corev1.PodAntiAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
			{Weight: 100, PodAffinityTerm: term},
		}}
	}
	return &corev1.Affinity{PodAntiAffinity: rule}
}

func zones(group *v1beta1.ChunkdbGroup) []corev1.TopologySpreadConstraint {
	unsatisfiable := corev1.ScheduleAnyway
	if group.Spec.Placement.Zones == v1beta1.Require {
		unsatisfiable = corev1.DoNotSchedule
	}
	return []corev1.TopologySpreadConstraint{{
		MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: unsatisfiable,
		LabelSelector: &metav1.LabelSelector{MatchLabels: GroupSelector(group)},
	}}
}

func server(group *v1beta1.ChunkdbGroup, member Member) corev1.Container {
	args := []string{
		"--listen-uri", fmt.Sprintf("chunks://0.0.0.0:%d/", ServerPort),
		"--data-dir", dataMount + "/data",
		"--tls-cert", secretsMount + "tls/" + corev1.TLSCertKey,
		"--tls-key", secretsMount + "tls/" + corev1.TLSPrivateKeyKey,
		"--admin-user", OperatorLogin.User,
		"--admin-password-file", secretsMount + "operator/" + PasswordKey,
		"--replication-member", member.Name,
		"--replication-endpoint", Endpoint(group, member.Name),
		"--replication-peer-secret-file", secretsMount + "peer/" + PeerSecretKey,
		"--replication-peer-ca-file", secretsMount + "ca/" + CAKey,
	}
	if len(member.Peers) > 0 {
		args = append(args, "--replication-peers", strings.Join(member.Peers, ","))
	}
	joinAs := "learner"
	if member.Voter {
		joinAs = "voter"
	}
	args = append(args, "--replication-join-as", joinAs)
	switch {
	case member.GroupID != "":
		args = append(args, "--replication-group", member.GroupID)
	case member.Create:
		args = append(args, "--replication-create")
	}
	for _, name := range slices.Sorted(maps.Keys(group.Spec.Flags)) {
		args = append(args, "--"+name)
		if value := group.Spec.Flags[name]; value != "" {
			args = append(args, string(value))
		}
	}

	return corev1.Container{
		Name:  "chunkdb",
		Image: member.Image,
		Args:  args,
		// The readiness probe logs in under the name in the certificate.
		Env: []corev1.EnvVar{
			{Name: "CHUNKDB_HEALTH_URI", Value: loginURI(group, member, ProbeLogin)},
			{Name: "CHUNKDB_HEALTH_PASSWORD_FILE", Value: secretsMount + "probe/" + PasswordKey},
			{Name: "CHUNKDB_HEALTH_CA_FILE", Value: secretsMount + "ca/" + CAKey},
		},
		Ports:     []corev1.ContainerPort{{Name: serverPortName, ContainerPort: ServerPort, Protocol: corev1.ProtocolTCP}},
		Resources: group.Spec.Resources,
		// A new member copies all data, and a founder converts it, before it has started. A stop in between makes it start again.
		StartupProbe:  probe("started", 10, 24*60*60/10),
		LivenessProbe: probe("live", 10, 6),
		// Not "write", which followers never pass.
		ReadinessProbe:  probe("read", 5, 3),
		SecurityContext: restricted(),
		VolumeMounts: append([]corev1.VolumeMount{
			{Name: "chunkdb-data", MountPath: dataMount},
			// Recovery keeps scratch files here.
			{Name: "chunkdb-tmp", MountPath: "/tmp"},
			mount("tls"), mount("peer"), mount("operator"), mount("probe"), mount("ca"),
		}, group.Spec.PodTemplate.VolumeMounts...),
	}
}

func exporter(group *v1beta1.ChunkdbGroup, member Member) corev1.Container {
	return corev1.Container{
		Name:    "exporter",
		Image:   member.Image,
		Command: []string{"chunkdb_exporter"},
		Args: []string{
			"--uri", loginURI(group, member, MonitorLogin),
			"--password-file", secretsMount + "monitor/" + PasswordKey,
			"--tls-ca-file", secretsMount + "ca/" + CAKey,
			"--listen", fmt.Sprintf("0.0.0.0:%d", MetricsPort),
			"--allow-remote",
		},
		Ports: []corev1.ContainerPort{{Name: metricsPortName, ContainerPort: MetricsPort, Protocol: corev1.ProtocolTCP}},
		Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("32Mi"),
		}},
		SecurityContext: restricted(),
		VolumeMounts:    []corev1.VolumeMount{mount("monitor"), mount("ca")},
	}
}

// loginURI names the pod by its address inside the cluster, which is always in the certificate.
func loginURI(group *v1beta1.ChunkdbGroup, member Member, login Login) string {
	return fmt.Sprintf("chunks://%s@%s:%d/", login.User, host(group, member.Name), ServerPort)
}

func probe(check string, period, failures int32) *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:  corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"chunkdb-healthcheck", check}}},
		PeriodSeconds: period,
		// The check itself can take two seconds.
		TimeoutSeconds:   5,
		FailureThreshold: failures,
	}
}

func restricted() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
	}
}

// secretVolume mounts a whole Secret, because a mount of one file never gets updates.
// The server refuses a secret that others than root and its group can read.
func secretVolume(name, secret string) corev1.Volume {
	return corev1.Volume{Name: "chunkdb-" + name, VolumeSource: corev1.VolumeSource{
		Secret: &corev1.SecretVolumeSource{SecretName: secret, DefaultMode: ptr.To(int32(0o440))},
	}}
}

func mount(name string) corev1.VolumeMount {
	return corev1.VolumeMount{Name: "chunkdb-" + name, MountPath: secretsMount + name, ReadOnly: true}
}
