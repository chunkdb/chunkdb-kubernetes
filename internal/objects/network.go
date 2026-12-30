package objects

import (
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

// Services are the four Services of a group.
func Services(group *v1beta1.ChunkdbGroup) []*corev1.Service {
	members := service(group, MembersService(group.Name), nil)
	members.Spec.ClusterIP = corev1.ClusterIPNone
	// Members have to meet before they are ready.
	members.Spec.PublishNotReadyAddresses = true
	return []*corev1.Service{
		service(group, group.Name, nil),
		service(group, LeaderService(group.Name), []string{LeaderLabel, labelTrue}),
		service(group, ReadersService(group.Name), []string{ReaderLabel, labelTrue}),
		members,
	}
}

func service(group *v1beta1.ChunkdbGroup, name string, selector []string) *corev1.Service {
	object := &corev1.Service{
		ObjectMeta: owned(group, name),
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: with(GroupSelector(group), selector...),
			Ports: []corev1.ServicePort{{
				Name: serverPortName, Port: ServerPort, Protocol: corev1.ProtocolTCP, TargetPort: intstr.FromString(serverPortName),
			}},
		},
	}
	object.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Service"))
	return object
}

// NetworkPolicy limits the connections of the members. It is nil if the group wants none.
func NetworkPolicy(group *v1beta1.ChunkdbGroup, operator Operator) *networkingv1.NetworkPolicy {
	wanted := group.Spec.NetworkPolicy
	if !ptr.Deref(wanted.Enabled, true) {
		return nil
	}
	members := networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{MatchLabels: GroupSelector(group)}}
	backup := networkingv1.NetworkPolicyPeer{PodSelector: &metav1.LabelSelector{MatchLabels: BackupPodLabels(group)}}
	manager := networkingv1.NetworkPolicyPeer{
		NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: operator.Namespace}},
		PodSelector:       &metav1.LabelSelector{MatchLabels: operator.PodLabels},
	}
	ingress := []networkingv1.NetworkPolicyIngressRule{{
		From:  append([]networkingv1.NetworkPolicyPeer{members, backup, manager}, orNamespace(wanted.Clients)...),
		Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolTCP, ServerPort)},
	}}
	// A rule without sources would allow everybody.
	if sources := orNamespace(wanted.Monitoring); group.Spec.Monitoring.Exporter && len(sources) > 0 {
		ingress = append(ingress, networkingv1.NetworkPolicyIngressRule{
			From: sources, Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolTCP, MetricsPort)},
		})
	}
	egress := []networkingv1.NetworkPolicyEgressRule{
		{Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolUDP, 53), port(corev1.ProtocolTCP, 53)}},
		{To: []networkingv1.NetworkPolicyPeer{members}, Ports: []networkingv1.NetworkPolicyPort{port(corev1.ProtocolTCP, ServerPort)}},
	}
	if group.Spec.EndpointTemplate != "" {
		_, outside := address(group, "")
		// Members reach each other through the addresses for clients outside, which are not addresses of pods.
		egress = append(egress, networkingv1.NetworkPolicyEgressRule{
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: ptr.To(corev1.ProtocolTCP), Port: &outside}},
		})
	}
	object := &networkingv1.NetworkPolicy{
		ObjectMeta: owned(group, group.Name),
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: GroupSelector(group)},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress},
			Ingress:     ingress,
			Egress:      egress,
		},
	}
	object.SetGroupVersionKind(networkingv1.SchemeGroupVersion.WithKind("NetworkPolicy"))
	return object
}

// BackupPodLabels are the labels of the pods that make backups. They are no pods of the group itself.
func BackupPodLabels(group *v1beta1.ChunkdbGroup) map[string]string {
	return map[string]string{"chunkdb.eventvoid.dev/backup-of": group.Name}
}

// orNamespace is the default for an absent list: all pods of the namespace. An empty list stays empty.
func orNamespace(peers []networkingv1.NetworkPolicyPeer) []networkingv1.NetworkPolicyPeer {
	if peers == nil {
		return []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{}}}
	}
	return peers
}

func port(protocol corev1.Protocol, number int32) networkingv1.NetworkPolicyPort {
	return networkingv1.NetworkPolicyPort{Protocol: &protocol, Port: ptr.To(intstr.FromInt32(number))}
}
