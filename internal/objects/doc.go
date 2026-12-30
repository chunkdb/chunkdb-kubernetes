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

// owned is the metadata of an object that goes when the group is deleted.
func owned(group *v1beta1.ChunkdbGroup, name string) metav1.ObjectMeta {
	meta := kept(group, name)
	meta.OwnerReferences = []metav1.OwnerReference{
		*metav1.NewControllerRef(group, v1beta1.GroupVersion.WithKind("ChunkdbGroup")),
	}
	return meta
}

// kept is the metadata of an object that outlives the group. Volumes and Secrets do, because a volume is of no use without its passwords.
func kept(group *v1beta1.ChunkdbGroup, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: group.Namespace, Labels: labels(group)}
}
