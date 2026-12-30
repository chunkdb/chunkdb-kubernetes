// Package objects describes a ChunkdbGroup as Kubernetes objects.
//
// Its functions are pure: equal arguments give equal objects. They read no clock, no random source and no cluster.
// What a function needs beyond the spec, such as the members of the present, is an argument.
package objects

import (
	"maps"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

const (
	// ServerPort is the port of the server in each pod and Service.
	ServerPort = 4242
	// MetricsPort is the port of the exporter.
	MetricsPort = 14242

	serverPortName  = "chunkdb"
	metricsPortName = "metrics"
	managedBy       = "chunkdb-operator"
)

// Labels and annotations of the operator.
const (
	GroupLabel  = "chunkdb.eventvoid.dev/group"
	MemberLabel = "chunkdb.eventvoid.dev/member"
	// VoterLabel marks the pods that the disruption budget counts.
	VoterLabel = "chunkdb.eventvoid.dev/voter"
	// LeaderLabel and ReaderLabel choose the pods of two Services. Only the operator sets them, on living pods, so a new pod starts without them.
	LeaderLabel = "chunkdb.eventvoid.dev/leader"
	ReaderLabel = "chunkdb.eventvoid.dev/reader"

	// TemplateHashAnnotation tells whether a pod runs its present template. See Member.
	TemplateHashAnnotation = "chunkdb.eventvoid.dev/template-hash"

	// The annotations of a claim let the operator find the group again after its resource was deleted.
	GroupIDAnnotation  = "chunkdb.eventvoid.dev/group-id"
	IdentityAnnotation = "chunkdb.eventvoid.dev/identity"
	EndpointAnnotation = "chunkdb.eventvoid.dev/endpoint"
	// ImageAnnotation is on a pod and its template beside the hash. It has the image that the resource asked for, because
	// something in the cluster can rewrite the one of the container, for example to a mirror.
	ImageAnnotation = "chunkdb.eventvoid.dev/image"
	// TemplateAnnotation is on a StatefulSet. It is the hash of the template as this version of the operator makes it.
	TemplateAnnotation = "chunkdb.eventvoid.dev/template"
	// RenewedAnnotation is on a claim. For each kind of cause it has the last one that made the operator start the member
	// again although its settings were right, and the pod that had to go. So no cause takes a member twice.
	RenewedAnnotation = "chunkdb.eventvoid.dev/renewed"
	// NextMemberAnnotation is the lowest number that no member had so far, so no name comes twice if the status is lost.
	NextMemberAnnotation = "chunkdb.eventvoid.dev/next-member"
	// RestoredFromAnnotation is the name of the backup that the group began with.
	RestoredFromAnnotation = "chunkdb.eventvoid.dev/restored-from"
	// RetiredAtAnnotation is the time when the operator saw that the member has left its group.
	RetiredAtAnnotation = "chunkdb.eventvoid.dev/retired-at"

	// ReadySinceAnnotation is on a pod that was ready once. It is the last time when the pod became ready, which its
	// conditions forget when it is not ready any more.
	ReadySinceAnnotation = "chunkdb.eventvoid.dev/ready-since"

	// ReplaceAnnotation with the value true asks for a successor of a member. A person sets it on the pod, the StatefulSet
	// or the claim of the member.
	ReplaceAnnotation = "chunkdb.eventvoid.dev/replace"

	labelTrue = "true"
)

// Operator is what the objects of a group need to know about the operator and the cluster.
type Operator struct {
	// Namespace and PodLabels choose the pods of the operator, which connect to the members.
	Namespace string
	PodLabels map[string]string
	// ClusterDomain is the domain of the cluster, such as cluster.local.
	ClusterDomain string
}

// GroupSelector chooses all pods of a group.
func GroupSelector(group *v1beta1.ChunkdbGroup) map[string]string {
	return map[string]string{GroupLabel: group.Name}
}

func labels(group *v1beta1.ChunkdbGroup) map[string]string {
	return map[string]string{
		GroupLabel:                     group.Name,
		"app.kubernetes.io/name":       "chunkdb",
		"app.kubernetes.io/instance":   group.Name,
		"app.kubernetes.io/managed-by": managedBy,
	}
}

func with(labels map[string]string, more ...string) map[string]string {
	labels = maps.Clone(labels)
	for i := 0; i < len(more); i += 2 {
		labels[more[i]] = more[i+1]
	}
	return labels
}

// OwnerReference makes Kubernetes delete an object together with the group.
func OwnerReference(group *v1beta1.ChunkdbGroup) metav1.OwnerReference {
	return *metav1.NewControllerRef(group, v1beta1.GroupVersion.WithKind("ChunkdbGroup"))
}

// owned is the metadata of an object that goes when the group is deleted.
func owned(group *v1beta1.ChunkdbGroup, name string) metav1.ObjectMeta {
	meta := kept(group, name)
	meta.OwnerReferences = []metav1.OwnerReference{OwnerReference(group)}
	return meta
}

// kept is the metadata of an object that outlives the group. Volumes and Secrets do, because a volume is of no use without its passwords.
func kept(group *v1beta1.ChunkdbGroup, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: group.Namespace, Labels: labels(group)}
}
