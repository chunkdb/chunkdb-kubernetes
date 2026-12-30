package objects

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

// MemberName is the name of a member and of its StatefulSet. A number is never used twice.
func MemberName(group string, number int32) string {
	return fmt.Sprintf("%s-%d", group, number)
}

// PodName is the name of the one pod of a member.
func PodName(member string) string { return member + "-0" }

// ClaimName is the name of the volume claim of a member. It differs from the names that a StatefulSet gives,
// so a volume of the chart chunkdb is never taken for the volume of a member.
func ClaimName(member string) string { return member + "-data" }

// MembersService is the name of the headless Service that gives each pod its own name.
func MembersService(group string) string { return group + "-members" }

// LeaderService is the name of the Service of the leader.
func LeaderService(group string) string { return group + "-leader" }

// ReadersService is the name of the Service for reads.
func ReadersService(group string) string { return group + "-readers" }

// CAConfigMap is the name of the ConfigMap with the certificates that verify the group, under the key ca.crt.
func CAConfigMap(group string) string { return group + "-ca" }

// TLSSecret is the name of the Secret with the server certificate.
func TLSSecret(group *v1beta1.ChunkdbGroup) string {
	if group.Spec.TLS != nil && group.Spec.TLS.SecretName != "" {
		return group.Spec.TLS.SecretName
	}
	return group.Name + "-tls"
}

// MountedTLSSecret is the name of the Secret with the certificate that the pods of a template use.
func MountedTLSSecret(template corev1.PodSpec) string {
	for _, volume := range template.Volumes {
		if volume.Name == "chunkdb-tls" && volume.Secret != nil {
			return volume.Secret.SecretName
		}
	}
	return ""
}

// host is the name of the pod of a member inside the cluster.
func host(group *v1beta1.ChunkdbGroup, member string) string {
	return fmt.Sprintf("%s.%s.%s.svc", PodName(member), MembersService(group.Name), group.Namespace)
}

// address is the host and the port in the endpoint of a member.
func address(group *v1beta1.ChunkdbGroup, member string) (string, intstr.IntOrString) {
	template := group.Spec.EndpointTemplate
	if template == "" {
		return host(group, member), intstr.FromInt32(ServerPort)
	}
	name, port, found := strings.Cut(strings.Replace(template, "{member}", member, 1), ":")
	if !found {
		return name, intstr.FromInt32(ServerPort)
	}
	return name, intstr.Parse(port)
}

// Endpoint is the fixed URI at which the other members and clients reach a member.
func Endpoint(group *v1beta1.ChunkdbGroup, member string) string {
	host, port := address(group, member)
	return fmt.Sprintf("chunks://%s:%s/", host, port.String())
}

// CertificateNames are the DNS names in the server certificate. All members share it. The name localhost is for people
// who forward a port.
func CertificateNames(group *v1beta1.ChunkdbGroup, clusterDomain string) []string {
	var names []string
	for _, service := range []string{group.Name, LeaderService(group.Name), ReadersService(group.Name), "*." + MembersService(group.Name)} {
		name := service + "." + group.Namespace + ".svc"
		names = append(names, name, name+"."+clusterDomain)
	}
	if group.Spec.EndpointTemplate != "" {
		name, _ := address(group, "*")
		names = append(names, name)
	}
	if group.Spec.TLS != nil {
		names = append(names, group.Spec.TLS.DNSNames...)
	}
	return append(names, "localhost")
}

// MemberOf is the member with this endpoint. For an endpoint that no member of the operator can have it returns the
// endpoint itself, which is no name of a member.
func MemberOf(group *v1beta1.ChunkdbGroup, endpoint string) string {
	// An asterisk stands for the member, because no name has one.
	before, after, _ := strings.Cut(Endpoint(group, "*"), "*")
	member := strings.TrimSuffix(strings.TrimPrefix(endpoint, before), after)
	if Endpoint(group, member) == endpoint {
		return member
	}
	return endpoint
}

// MemberHosts are the names that the certificate must have for the members themselves.
func MemberHosts(group *v1beta1.ChunkdbGroup) []string {
	member := MemberName(group.Name, 0)
	inside, outside := host(group, member), ""
	if outside, _ = address(group, member); outside == inside {
		return []string{inside}
	}
	return []string{inside, outside}
}
