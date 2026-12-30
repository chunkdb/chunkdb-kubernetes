package v1beta1

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ChunkdbGroup is one chunkdb replication group.
//
// The limits of the name leave room for the names of members, pods and Services.
// The endings would give one Service to two groups.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=cdbg,categories=all
// +kubebuilder:metadata:annotations="helm.sh/resource-policy=keep"
// +kubebuilder:printcolumn:name="Members",type=integer,JSONPath=`.spec.members`
// +kubebuilder:printcolumn:name="Available",type=string,JSONPath=`.status.conditions[?(@.type=="Available")].status`
// +kubebuilder:printcolumn:name="Tolerates",type=integer,JSONPath=`.status.failuresTolerated`,description="Voters that may fail before the group stops taking writes"
// +kubebuilder:printcolumn:name="Leader",type=string,JSONPath=`.status.leader`
// +kubebuilder:printcolumn:name="Operation",type=string,JSONPath=`.status.operation.kind`
// +kubebuilder:printcolumn:name="Backup",type=date,JSONPath=`.status.lastBackup.time`,priority=1
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.spec.image`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 40 && self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="the name of a group starts with a letter, has at most 40 characters and holds only a-z, 0-9 and -"
// +kubebuilder:validation:XValidation:rule="!self.metadata.name.matches('-(leader|readers|members)$')",message="the name of a group cannot end in -leader, -readers or -members, which are names of Services"
type ChunkdbGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +required
	Spec ChunkdbGroupSpec `json:"spec"`
	// +optional
	Status ChunkdbGroupStatus `json:"status,omitempty"`
}

// ChunkdbGroupList is a list of ChunkdbGroup.
//
// +kubebuilder:object:root=true
type ChunkdbGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ChunkdbGroup `json:"items"`
}

// ChunkdbGroupSpec is the wanted state of a group.
//
// +kubebuilder:validation:XValidation:rule="has(self.endpointTemplate) == has(oldSelf.endpointTemplate) && (!has(self.endpointTemplate) || self.endpointTemplate == oldSelf.endpointTemplate)",message="endpointTemplate cannot change, because the endpoint of a member is fixed"
// +kubebuilder:validation:XValidation:rule="has(self.restoreFrom) == has(oldSelf.restoreFrom) && (!has(self.restoreFrom) || self.restoreFrom == oldSelf.restoreFrom)",message="restoreFrom cannot change, because it applies only to a new group"
// +kubebuilder:validation:XValidation:rule="!has(self.endpointTemplate) || (has(self.networkPolicy) && ((has(self.networkPolicy.enabled) && !self.networkPolicy.enabled) || has(self.networkPolicy.clients)))",message="with endpointTemplate, set networkPolicy.clients to the addresses that connections from outside come from, or set networkPolicy.enabled to false"
type ChunkdbGroupSpec struct {
	// Members is the number of voters. An even number tolerates no more failures than the odd one below it.
	// +kubebuilder:validation:Enum=1;3;5;7
	// +kubebuilder:default=3
	// +optional
	Members int32 `json:"members,omitempty"`

	// Image is the server image with a tag or a digest. A change is an upgrade, one member at a time.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +required
	Image string `json:"image"`

	// Storage is the volume of each member.
	// +required
	Storage Storage `json:"storage"`

	// Volumes says what happens to the volumes when the group is deleted.
	// +kubebuilder:default={}
	// +optional
	Volumes Volumes `json:"volumes,omitempty"`

	// TLS says where the server certificate comes from. Without it the operator makes its own CA.
	// +optional
	TLS *TLS `json:"tls,omitempty"`

	// EndpointTemplate is the address of each member for clients outside the cluster, for example
	// {member}.world.example.com:4242. The other members use the same address.
	// Without it the address is the name inside the cluster.
	// +kubebuilder:validation:MaxLength=200
	// +kubebuilder:validation:Pattern=`^\{member\}(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)+(:[1-9][0-9]{0,4})?$`
	// +kubebuilder:validation:XValidation:rule="!self.contains(':') || int(self.split(':')[1]) <= 65535",message="the port is at most 65535"
	// +optional
	EndpointTemplate string `json:"endpointTemplate,omitempty"`

	// Flags are server flags by name, without the dashes. An empty value gives a flag that takes none.
	// The operator sets the flags for the address, TLS, the first administrator and the group itself.
	// +kubebuilder:validation:MaxProperties=64
	// +kubebuilder:validation:XValidation:rule="self.all(name, name.size() <= 64 && name.matches('^[a-z][a-z0-9]*(-[a-z0-9]+)*$'))",message="the name of a flag has no dashes in front, at most 64 characters and holds only a-z, 0-9 and -"
	// +kubebuilder:validation:XValidation:rule="self.all(name, !(name in ['host', 'port', 'listen-uri', 'data-dir', 'backup-dir', 'auth', 'admin-user', 'admin-password-file', 'tls-cert', 'tls-key', 'proxy-protocol', 'read-only', 'archive-dir', 'archive-command', 'print-replication-genesis', 'convert-shared-durability-log', 'help', 'version']))",message="the operator sets this flag, or a member of a group cannot use it"
	// +kubebuilder:validation:XValidation:rule="self.all(name, !name.startsWith('replication-') || name in ['replication-quorum-timeout-ms', 'replication-log-retain-bytes'])",message="only replication-quorum-timeout-ms and replication-log-retain-bytes can be set, the operator sets the other flags of the group"
	// +optional
	Flags map[string]FlagValue `json:"flags,omitempty"`

	// Resources are the CPU and the memory of each server.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// Placement says on which nodes the members run.
	// +kubebuilder:default={}
	// +optional
	Placement Placement `json:"placement,omitempty"`

	// PodTemplate adds labels, annotations and volumes to the pods.
	// +optional
	PodTemplate PodTemplate `json:"podTemplate,omitempty"`

	// AdminSecretName names a Secret with the first password of the user admin under the key password.
	// Without it the operator makes one.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	AdminSecretName string `json:"adminSecretName,omitempty"`

	// NetworkPolicy limits the connections of the members.
	// +kubebuilder:default={}
	// +optional
	NetworkPolicy NetworkPolicy `json:"networkPolicy,omitempty"`

	// Monitoring exports metrics to Prometheus.
	// +kubebuilder:default={}
	// +optional
	Monitoring Monitoring `json:"monitoring,omitempty"`

	// Backup makes backups on a schedule.
	// +optional
	Backup *Backup `json:"backup,omitempty"`

	// RestoreFrom is the backup that a new group starts with.
	// +optional
	RestoreFrom *RestoreFrom `json:"restoreFrom,omitempty"`

	// Update controls upgrades and restarts.
	// +kubebuilder:default={}
	// +optional
	Update Update `json:"update,omitempty"`

	// Paused stops all changes. The operator only reports.
	// +optional
	Paused bool `json:"paused,omitempty"`
}

// FlagValue is the value of a server flag.
//
// +kubebuilder:validation:MaxLength=1024
type FlagValue string

// Storage is the volume of a member.
//
// +kubebuilder:validation:XValidation:rule="quantity(string(self.size)).compareTo(quantity(string(oldSelf.size))) >= 0",message="a volume can grow but not shrink"
type Storage struct {
	// Size of each volume. It can only grow. Plan for more than twice the size of the data.
	// +kubebuilder:validation:XValidation:rule="isQuantity(string(self)) && quantity(string(self)).isGreaterThan(quantity('0'))",message="the size is a quantity above zero, such as 20Gi"
	// +required
	Size resource.Quantity `json:"size"`

	// ClassName is the storage class. Without it the cluster uses its default.
	// A change replaces the members one at a time.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ClassName *string `json:"className,omitempty"`

	// AccessMode of the volume. ReadWriteOncePod is stricter and needs a CSI driver.
	// +kubebuilder:validation:Enum=ReadWriteOnce;ReadWriteOncePod
	// +kubebuilder:default=ReadWriteOnce
	// +optional
	AccessMode corev1.PersistentVolumeAccessMode `json:"accessMode,omitempty"`
}

// DeletePolicy says what happens to volumes when their group is deleted.
//
// +kubebuilder:validation:Enum=Retain;Delete
type DeletePolicy string

const (
	// RetainVolumes keeps the volumes.
	RetainVolumes DeletePolicy = "Retain"
	// DeleteVolumes deletes the volumes and all data in them.
	DeleteVolumes DeletePolicy = "Delete"
)

// Volumes says what happens to the volumes of a group.
type Volumes struct {
	// OnDelete is Retain, which keeps the volumes when the group is deleted, or Delete.
	// +kubebuilder:default=Retain
	// +optional
	OnDelete DeletePolicy `json:"onDelete,omitempty"`
}

// TLS says where the server certificate comes from.
//
// +kubebuilder:validation:XValidation:rule="!(has(self.issuerRef) && has(self.secretName))",message="set issuerRef or secretName, not both"
type TLS struct {
	// IssuerRef names an issuer of cert-manager.
	// +optional
	IssuerRef *IssuerRef `json:"issuerRef,omitempty"`

	// SecretName names a Secret with tls.crt, tls.key and ca.crt.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	SecretName string `json:"secretName,omitempty"`

	// DNSNames are more names in a certificate that the operator or cert-manager makes.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=set
	// +optional
	DNSNames []string `json:"dnsNames,omitempty"`
}

// IssuerRef names an issuer of cert-manager.
type IssuerRef struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Name string `json:"name"`
	// Kind is Issuer, ClusterIssuer or the kind of an external issuer.
	// +kubebuilder:default=Issuer
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Kind string `json:"kind,omitempty"`
	// +kubebuilder:default=cert-manager.io
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Group string `json:"group,omitempty"`
}

// Preference says whether a placement rule can be broken.
//
// +kubebuilder:validation:Enum=Require;Prefer
type Preference string

const (
	// Require keeps a pod unscheduled rather than break the rule.
	Require Preference = "Require"
	// Prefer breaks the rule rather than keep a pod unscheduled.
	Prefer Preference = "Prefer"
)

// Placement says on which nodes the members run.
type Placement struct {
	// Hosts says whether two members can share a node. Prefer is for test clusters.
	// +kubebuilder:default=Require
	// +optional
	Hosts Preference `json:"hosts,omitempty"`

	// Zones says whether the members must be spread evenly over the zones.
	// +kubebuilder:default=Prefer
	// +optional
	Zones Preference `json:"zones,omitempty"`

	// NodeSelector chooses nodes by their labels.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations let the pods run on tainted nodes.
	// +listType=atomic
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// PodTemplate adds to the pods of the members.
type PodTemplate struct {
	// Labels of the pods. The labels of the operator win.
	// +kubebuilder:validation:MaxProperties=64
	// +optional
	Labels map[string]string `json:"labels,omitempty"`

	// Annotations of the pods.
	// +kubebuilder:validation:MaxProperties=64
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`

	// PriorityClassName of the pods.
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// ImagePullSecrets for the server image.
	// +listType=atomic
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// Volumes are more volumes of the pods. A name cannot start with chunkdb-.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(volume, !volume.name.startsWith('chunkdb-'))",message="the name of a volume cannot start with chunkdb-, because the operator uses these names"
	// +listType=map
	// +listMapKey=name
	// +optional
	Volumes []Volume `json:"volumes,omitempty"`

	// VolumeMounts are more mounts of the server.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	VolumeMounts []corev1.VolumeMount `json:"volumeMounts,omitempty"`
}

// Volume is one more volume of the pods. Exactly one source is set.
//
// +kubebuilder:validation:XValidation:rule="[has(self.secret), has(self.configMap), has(self.emptyDir)].exists_one(source, source)",message="set exactly one of secret, configMap and emptyDir"
type Volume struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Name string `json:"name"`
	// +optional
	Secret *corev1.SecretVolumeSource `json:"secret,omitempty"`
	// +optional
	ConfigMap *corev1.ConfigMapVolumeSource `json:"configMap,omitempty"`
	// +optional
	EmptyDir *corev1.EmptyDirVolumeSource `json:"emptyDir,omitempty"`
}

// NetworkPolicy limits the connections of the members. The network of the cluster has to enforce policies.
type NetworkPolicy struct {
	// Enabled creates the policy.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// Clients can connect to the servers. Without it all pods of the namespace can. An empty list allows none.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Clients []networkingv1.NetworkPolicyPeer `json:"clients,omitzero"`

	// Monitoring can read the metrics. Without it all pods of the namespace can. An empty list allows none.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Monitoring []networkingv1.NetworkPolicyPeer `json:"monitoring,omitzero"`
}

// Monitoring exports metrics to Prometheus.
//
// +kubebuilder:validation:XValidation:rule="!(has(self.podMonitor) && self.podMonitor) || (has(self.exporter) && self.exporter)",message="podMonitor needs exporter"
type Monitoring struct {
	// Exporter runs chunkdb_exporter beside each server on port 14242.
	// +optional
	Exporter bool `json:"exporter,omitempty"`

	// PodMonitor creates a PodMonitor of the Prometheus operator.
	// +optional
	PodMonitor bool `json:"podMonitor,omitempty"`

	// PodMonitorLabels are more labels of the PodMonitor, by which Prometheus can choose it.
	// +kubebuilder:validation:MaxProperties=64
	// +optional
	PodMonitorLabels map[string]string `json:"podMonitorLabels,omitempty"`
}

// BackupStore is the place of backups. Exactly one field is set.
//
// +kubebuilder:validation:XValidation:rule="has(self.s3) != has(self.claimName)",message="set exactly one of s3 and claimName"
type BackupStore struct {
	// S3 is a bucket with the S3 interface.
	// +optional
	S3 *S3Store `json:"s3,omitempty"`

	// ClaimName names a volume claim in the namespace of the group.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ClaimName string `json:"claimName,omitempty"`
}

// S3Store is a bucket with the S3 interface.
// +kubebuilder:validation:XValidation:rule="!self.endpoint.startsWith('http://') || (has(self.allowHTTP) && self.allowHTTP)",message="endpoint has no TLS; use https://, or set allowHTTP to send the backups without encryption"
type S3Store struct {
	// Endpoint is the URL of the service, for example https://s3.eu-central-1.amazonaws.com.
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^https?://`
	// +required
	Endpoint string `json:"endpoint"`

	// AllowHTTP accepts an http:// URL, which sends the backups without encryption.
	// +optional
	AllowHTTP bool `json:"allowHTTP,omitempty"`

	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=63
	// +required
	Bucket string `json:"bucket"`

	// Prefix of all names in the bucket.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Prefix string `json:"prefix,omitempty"`

	// +kubebuilder:validation:MaxLength=63
	// +optional
	Region string `json:"region,omitempty"`

	// CredentialsSecretName names a Secret with the keys accessKeyID and secretAccessKey.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	CredentialsSecretName string `json:"credentialsSecretName"`
}

// Backup makes backups on a schedule.
type Backup struct {
	// Schedule in the format of cron, in UTC.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +required
	Schedule string `json:"schedule"`

	// Destination of the backups.
	// +required
	Destination BackupStore `json:"destination"`

	// Retention of old backups.
	// +kubebuilder:default={}
	// +optional
	Retention Retention `json:"retention,omitempty"`

	// Timeout limits one try. The job with its repeats has 10 minutes more.
	// +kubebuilder:default="6h"
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('168h')",message="timeout is at least one minute and at most 168 hours"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ms|s|m|h))+$`
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Staging is the volume that holds a backup while it is made. It goes with the pod of the job.
	// +kubebuilder:default={}
	// +optional
	Staging Staging `json:"staging,omitempty"`
}

// Staging is a temporary volume.
type Staging struct {
	// Size needs more than twice the size of a backup. Default: the size of the volume of a member.
	// +kubebuilder:validation:XValidation:rule="isQuantity(string(self)) && quantity(string(self)).isGreaterThan(quantity('0'))",message="the size is a quantity above zero, such as 20Gi"
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`

	// ClassName is the storage class. Default: the one of the members.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ClassName *string `json:"className,omitempty"`
}

// Retention keeps a backup that either rule keeps.
type Retention struct {
	// Keep is the number of the newest backups to keep.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=7
	// +optional
	Keep int32 `json:"keep,omitempty"`

	// Days keeps all backups that are younger.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Days int32 `json:"days,omitempty"`
}

// RestoreFrom names a backup.
type RestoreFrom struct {
	// Source is the place of the backup.
	// +required
	Source BackupStore `json:"source"`

	// Name of the backup, as status.lastBackup.name of its group shows it.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +required
	Name string `json:"name"`
}

// Update controls upgrades and restarts.
type Update struct {
	// Soak is the pause before the last member of an upgrade, while the old version can still return.
	// +kubebuilder:default="10m"
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('0s')",message="soak cannot be negative"
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Pattern=`^([0-9]+(\.[0-9]+)?(ms|s|m|h))+$`
	// +optional
	Soak *metav1.Duration `json:"soak,omitempty"`
}

// Condition types of a group.
const (
	// ConditionAvailable is true while the group takes writes.
	ConditionAvailable = "Available"
	// ConditionHealthy is true while all members follow.
	ConditionHealthy = "Healthy"
	// ConditionProgressing is true while an operation makes progress.
	ConditionProgressing = "Progressing"
	// ConditionBackupRecent is true while the newest backup is as young as the schedule asks.
	ConditionBackupRecent = "BackupRecent"
	// ConditionCertificateValid is false if the certificate of the servers ends soon, or if something is wrong with it.
	ConditionCertificateValid = "CertificateValid"
	// ConditionNeedsDecision is true while the operator waits for a person.
	ConditionNeedsDecision = "NeedsDecision"
)

// ChunkdbGroupStatus is the observed state of a group.
type ChunkdbGroupStatus struct {
	// ObservedGeneration is the generation of the spec that this status describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// GroupID is the ID that the first member gave the group. It never changes.
	// +optional
	GroupID string `json:"groupID,omitempty"`

	// ConfigurationIndex is the log index of the present list of members.
	// +optional
	ConfigurationIndex int64 `json:"configurationIndex,omitempty"`

	// Leader is the name of the member that leads.
	// +optional
	Leader string `json:"leader,omitempty"`

	// Term of the leader.
	// +optional
	Term int64 `json:"term,omitempty"`

	// FailuresTolerated is the number of voters that may fail before the group stops taking writes.
	// It is absent while no leader reports it.
	// +optional
	FailuresTolerated *int32 `json:"failuresTolerated,omitempty"`

	// +listType=map
	// +listMapKey=name
	// +optional
	Members []MemberStatus `json:"members,omitempty"`

	// NextMember is the number of the next new member. A number is never used twice.
	// +optional
	NextMember int32 `json:"nextMember,omitempty"`

	// LogVersion is the newest version of a log entry that the group uses. A server that does not know it cannot start.
	// +optional
	LogVersion int64 `json:"logVersion,omitempty"`

	// Release is the newest server version that the voters ran.
	// +optional
	Release string `json:"release,omitempty"`

	// +optional
	Bootstrap *BootstrapStatus `json:"bootstrap,omitempty"`

	// +optional
	Operation *OperationStatus `json:"operation,omitempty"`

	// +optional
	Update *UpdateStatus `json:"update,omitempty"`

	// +optional
	LastBackup *BackupStatus `json:"lastBackup,omitempty"`

	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// ClaimReference names one volume claim.
type ClaimReference struct {
	Name string `json:"name"`
	// UID tells a claim from another one that got the same name later.
	UID types.UID `json:"uid"`
}

// MemberStatus is the observed state of a member.
type MemberStatus struct {
	Name string `json:"name"`
	// Identity that the group gave the member.
	// +optional
	Identity string `json:"identity,omitempty"`
	// Joined is true once the group had the member in its list.
	// +optional
	Joined bool `json:"joined,omitempty"`
	// Voter is true while the member has a vote.
	// +optional
	Voter bool `json:"voter,omitempty"`
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// Role as the server reports it, or "left" after the member has left the group. Its volume stays for seven days then.
	// +optional
	Role string `json:"role,omitempty"`
	// +optional
	Claim *ClaimReference `json:"claim,omitempty"`
	// +optional
	Image string `json:"image,omitempty"`
	// Lag is the number of entries that the member is behind the leader. It is absent while the member keeps up, and a rough number
	// while it does not.
	// +optional
	Lag *int64 `json:"lag,omitempty"`
}

// BootstrapStatus records how the group is created.
type BootstrapStatus struct {
	// Phase is Create, Restore, or Adopt for volumes that existed before the resource.
	Phase string `json:"phase"`
	// Founder is the member that creates the group.
	// +optional
	Founder string `json:"founder,omitempty"`
	// FounderClaimUID is the only volume on which the group may be created.
	// +optional
	FounderClaimUID types.UID `json:"founderClaimUID,omitempty"`
	// +listType=set
	// +optional
	Members []string `json:"members,omitempty"`
	// Restored is true once the backup is on the volume of the founder.
	// +optional
	Restored bool `json:"restored,omitempty"`
}

// OperationStatus is the one operation that runs.
type OperationStatus struct {
	Kind string `json:"kind"`
	// +optional
	Target string `json:"target,omitempty"`
	// Successor takes the vote of the target in a replacement.
	// +optional
	Successor string `json:"successor,omitempty"`
	// PodUID is a pod that has to go although its settings are right.
	// +optional
	PodUID types.UID `json:"podUID,omitempty"`
	// Step is what the operator does now.
	// +optional
	Step  string      `json:"step,omitempty"`
	Since metav1.Time `json:"since"`
	// Waiting says what the operation waits for.
	// +optional
	Waiting string `json:"waiting,omitempty"`
}

// UpdateStatus is the state of an upgrade.
type UpdateStatus struct {
	From string `json:"from"`
	To   string `json:"to"`
	// Done are the members that run the new version.
	// +listType=set
	// +optional
	Done []string `json:"done,omitempty"`
	// +optional
	RollbackPossible bool `json:"rollbackPossible,omitempty"`
	// Reads is the newest version of a log entry that the old version can read.
	// +optional
	Reads int64 `json:"reads,omitempty"`
	// Soak has the updated pods. The pause before the last member counts from here.
	// +listType=map
	// +listMapKey=member
	// +optional
	Soak []SoakStatus `json:"soak,omitempty"`
}

// SoakStatus notes when the operator first saw an updated pod ready.
type SoakStatus struct {
	Member string    `json:"member"`
	PodUID types.UID `json:"podUID"`
	// ReadySince is the time of the pod, by the clock of its node.
	// +optional
	ReadySince *metav1.Time `json:"readySince,omitempty"`
	// SeenAt is the time of the operator.
	SeenAt metav1.Time `json:"seenAt"`
}

// BackupStatus is the newest complete backup.
type BackupStatus struct {
	Name string      `json:"name"`
	Time metav1.Time `json:"time"`
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`
}
