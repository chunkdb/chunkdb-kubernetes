package objects

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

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

// ClaimOwner is what a claim records about its member. It outlives the resource. The fields are empty until they are known.
type ClaimOwner struct {
	GroupID  string
	Identity string
	// NextMember is the lowest number that no member had so far.
	NextMember int
	// RestoredFrom is the backup that the group began with.
	RestoredFrom string
	// RetiredAt is the time when the member was seen to have left. It has whole seconds.
	RetiredAt time.Time
}

// Annotate writes the owner to a claim. Empty fields go away.
func (o ClaimOwner) Annotate(claim *corev1.PersistentVolumeClaim) {
	next, retired := "", ""
	if o.NextMember > 0 {
		next = strconv.Itoa(o.NextMember)
	}
	if !o.RetiredAt.IsZero() {
		retired = o.RetiredAt.UTC().Format(time.RFC3339)
	}
	for key, value := range map[string]string{
		GroupIDAnnotation: o.GroupID, IdentityAnnotation: o.Identity, NextMemberAnnotation: next,
		RestoredFromAnnotation: o.RestoredFrom, RetiredAtAnnotation: retired,
	} {
		if value == "" {
			delete(claim.Annotations, key)
			continue
		}
		if claim.Annotations == nil {
			claim.Annotations = map[string]string{}
		}
		claim.Annotations[key] = value
	}
}

// OwnerOf reads the owner from a claim. It fails if a person changed an annotation to something that means nothing.
func OwnerOf(claim *corev1.PersistentVolumeClaim) (ClaimOwner, error) {
	notes := claim.Annotations
	o := ClaimOwner{GroupID: notes[GroupIDAnnotation], Identity: notes[IdentityAnnotation], RestoredFrom: notes[RestoredFromAnnotation]}
	var err error
	if text := notes[NextMemberAnnotation]; text != "" {
		if o.NextMember, err = strconv.Atoi(text); err != nil || o.NextMember < 0 {
			return o, fmt.Errorf("the annotation %s of the claim %s is no number", NextMemberAnnotation, claim.Name)
		}
	}
	if text := notes[RetiredAtAnnotation]; text != "" {
		if o.RetiredAt, err = time.Parse(time.RFC3339, text); err != nil || o.RetiredAt.IsZero() {
			return o, fmt.Errorf("the annotation %s of the claim %s is no time", RetiredAtAnnotation, claim.Name)
		}
	}
	return o, nil
}

const (
	dataMount    = "/var/lib/chunkdb"
	secretsMount = "/run/chunkdb/"

	// The image runs as this user and group.
	imageID = 999

	// ServerContainer is the name of the container with the server.
	ServerContainer   = "chunkdb"
	exporterContainer = "exporter"
	healthURI         = "CHUNKDB_HEALTH_URI"

	// The flags that a server ignores once it is a member.
	createFlag  = "--replication-create"
	groupFlag   = "--replication-group"
	joinFlag    = "--replication-join-as"
	peersFlag   = "--replication-peers"
	joinLearner = "learner"
)

// Claim is the volume of a member. It has no owner, so it survives its group.
func Claim(group *v1beta1.ChunkdbGroup, member string, owner ClaimOwner) *corev1.PersistentVolumeClaim {
	meta := kept(group, ClaimName(member))
	meta.Labels[MemberLabel] = member
	meta.Annotations = map[string]string{EndpointAnnotation: Endpoint(group, member)}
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
	owner.Annotate(object)
	object.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("PersistentVolumeClaim"))
	return object
}

// StatefulSet runs the one pod of a member. A pod gets a changed template only after somebody deletes it.
//
// The annotation with the revision tells whether a pod has to restart. See Revision.
func StatefulSet(group *v1beta1.ChunkdbGroup, member Member) *appsv1.StatefulSet {
	template := podTemplate(group, member)
	template.Annotations[TemplateHashAnnotation] = Revision(group, member.Image)
	template.Annotations[ImageAnnotation] = member.Image
	set := statefulSet(group, member, template)
	set.Annotations = map[string]string{TemplateAnnotation: templateOf(group, member)}
	return set
}

// templateVersion is a part of every revision. Raise it only for a change of the template that has to reach the servers
// that run already, because it restarts all members of all groups, one after another, when people update the operator.
// Without it, the operator only writes a changed template to the StatefulSets, and each member gets it when its pod
// starts the next time, for whatever reason. A test names each change of the template.
const templateVersion = 1

// Revision is what people decided about the pods of a group with this image. All members with equal settings have the
// same one. A pod with another revision has to restart. It leaves out what a server ignores once it is a member: the
// peers, the group, and whether it creates or how it joins. A new field of the spec stays out of the revision while it
// has its default, or an update of the operator would restart all groups.
func Revision(group *v1beta1.ChunkdbGroup, image string) string {
	spec := group.Spec
	return hash(struct {
		Version     int
		Image       string
		Endpoint    string
		TLS         string
		Exporter    bool
		Flags       map[string]v1beta1.FlagValue
		Resources   corev1.ResourceRequirements
		Placement   v1beta1.Placement
		PodTemplate v1beta1.PodTemplate
	}{templateVersion, image, spec.EndpointTemplate, TLSSecret(group), spec.Monitoring.Exporter, spec.Flags, spec.Resources, spec.Placement, spec.PodTemplate})
}

// templateOf is the hash of the whole template without what counts only until the server is a member.
func templateOf(group *v1beta1.ChunkdbGroup, member Member) string {
	return hash(podTemplate(group, Member{Name: member.Name, Image: member.Image}))
}

// Refresh is the StatefulSet with the template as this version of the operator makes it, or nil if it has that already
// or if its settings are not the wanted ones. The pod goes on with the old one.
func Refresh(group *v1beta1.ChunkdbGroup, set *appsv1.StatefulSet) *appsv1.StatefulSet {
	if set.Spec.Template.Annotations[TemplateHashAnnotation] != Revision(group, group.Spec.Image) {
		return nil
	}
	member := StartOf(set.Spec.Template.Spec)
	member.Name, member.Image = set.Name, group.Spec.Image
	if set.Annotations[TemplateAnnotation] == templateOf(group, member) {
		return nil
	}
	wanted := StatefulSet(group, member)
	set = set.DeepCopy()
	set.Spec.Template = wanted.Spec.Template
	if set.Annotations == nil {
		set.Annotations = map[string]string{}
	}
	set.Annotations[TemplateAnnotation] = wanted.Annotations[TemplateAnnotation]
	return set
}

// Like is the StatefulSet of a member with the settings of another one, which can be older than the spec.
func Like(group *v1beta1.ChunkdbGroup, other *appsv1.StatefulSet, member Member) *appsv1.StatefulSet {
	template := *other.Spec.Template.DeepCopy()
	template.Labels[MemberLabel] = member.Name
	for i := range template.Spec.Volumes {
		if claim := template.Spec.Volumes[i].PersistentVolumeClaim; claim != nil && template.Spec.Volumes[i].Name == "chunkdb-data" {
			claim.ClaimName = ClaimName(member.Name)
		}
	}
	for i := range template.Spec.Containers {
		c := &template.Spec.Containers[i]
		switch c.Name {
		case ServerContainer:
			setValue(c.Args, "--replication-member", member.Name)
			setValue(c.Args, "--replication-endpoint", Endpoint(group, member.Name))
			for j := range c.Env {
				if c.Env[j].Name == healthURI {
					c.Env[j].Value = loginURI(group, member, ProbeLogin)
				}
			}
		case exporterContainer:
			setValue(c.Args, "--uri", loginURI(group, member, MonitorLogin))
		}
	}
	set := statefulSet(group, member, begin(template, member))
	if made := other.Annotations[TemplateAnnotation]; made != "" {
		set.Annotations = map[string]string{TemplateAnnotation: made}
	}
	return set
}

// Rebind is the StatefulSet with other start flags. Everything else stays, so no pod has to restart.
func Rebind(set *appsv1.StatefulSet, member Member) *appsv1.StatefulSet {
	set = set.DeepCopy()
	set.Spec.Template = begin(set.Spec.Template, member)
	set.Spec.Replicas = replicas(member)
	return set
}

// begin sets the flags of a template that count only until the server is a member.
func begin(template corev1.PodTemplateSpec, member Member) corev1.PodTemplateSpec {
	delete(template.Labels, VoterLabel)
	if member.Voter {
		template.Labels[VoterLabel] = labelTrue
	}
	for i := range template.Spec.Containers {
		if c := &template.Spec.Containers[i]; c.Name == ServerContainer {
			c.Args = withStart(c.Args, member)
		}
	}
	return template
}

// StartOf reads the flags of a pod template back that count only until the server is a member. Voter, Create, GroupID
// and Peers of the result are set, and Image.
func StartOf(template corev1.PodSpec) Member {
	m := Member{Voter: true}
	for _, c := range template.Containers {
		if c.Name != ServerContainer {
			continue
		}
		m.Image = c.Image
		for i, arg := range c.Args {
			value := ""
			if i+1 < len(c.Args) {
				value = c.Args[i+1]
			}
			switch arg {
			case createFlag:
				m.Create = true
			case groupFlag:
				m.GroupID = value
			case joinFlag:
				m.Voter = value != joinLearner
			case peersFlag:
				m.Peers = strings.Split(value, ",")
			}
		}
	}
	return m
}

func replicas(member Member) *int32 {
	if member.Stopped {
		return ptr.To(int32(0))
	}
	return ptr.To(int32(1))
}

func statefulSet(group *v1beta1.ChunkdbGroup, member Member, template corev1.PodTemplateSpec) *appsv1.StatefulSet {
	meta := owned(group, member.Name)
	meta.Labels[MemberLabel] = member.Name
	object := &appsv1.StatefulSet{
		ObjectMeta: meta,
		Spec: appsv1.StatefulSetSpec{
			Replicas:             replicas(member),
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

func hash(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		panic(fmt.Sprintf("%T has no JSON form: %v", value, err))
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
	args = append(args, startArgs(member)...)
	for _, name := range slices.Sorted(maps.Keys(group.Spec.Flags)) {
		args = append(args, "--"+name)
		if value := group.Spec.Flags[name]; value != "" {
			args = append(args, string(value))
		}
	}

	return corev1.Container{
		Name:  ServerContainer,
		Image: member.Image,
		Args:  args,
		// The readiness probe logs in under the name in the certificate.
		Env: []corev1.EnvVar{
			{Name: healthURI, Value: loginURI(group, member, ProbeLogin)},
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

// startArgs are the flags that a server ignores once it is a member.
func startArgs(member Member) []string {
	var args []string
	if len(member.Peers) > 0 {
		args = append(args, peersFlag, strings.Join(member.Peers, ","))
	}
	if member.Voter {
		args = append(args, joinFlag, "voter")
	} else {
		args = append(args, joinFlag, joinLearner)
	}
	switch {
	case member.GroupID != "":
		args = append(args, groupFlag, member.GroupID)
	case member.Create:
		args = append(args, createFlag)
	}
	return args
}

// withStart puts the start flags of a member in the place of those that are there.
func withStart(args []string, member Member) []string {
	var out []string
	at := -1
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case createFlag, groupFlag, joinFlag, peersFlag:
			if at < 0 {
				at = len(out)
			}
			if args[i] != createFlag {
				i++ // its value
			}
		default:
			out = append(out, args[i])
		}
	}
	if at < 0 {
		at = len(out)
	}
	return slices.Insert(out, at, startArgs(member)...)
}

// setValue changes the value after a flag.
func setValue(args []string, flag, value string) {
	if i := slices.Index(args, flag); i >= 0 && i+1 < len(args) {
		args[i+1] = value
	}
}

func exporter(group *v1beta1.ChunkdbGroup, member Member) corev1.Container {
	return corev1.Container{
		Name:    exporterContainer,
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
