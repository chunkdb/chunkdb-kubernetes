package objects

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

// Login is a user that the operator creates in the group, and the ending of the name of its Secret.
type Login struct {
	User   string
	Suffix string
}

// The users of a group.
var (
	// OperatorLogin is the first administrator of every server, so the operator can read one that waits for its group.
	OperatorLogin = Login{"chunkdb_operator", "operator"}
	// AdminLogin is for people.
	AdminLogin = Login{"admin", "admin"}
	// ProbeLogin has no rights. The readiness probe uses it.
	ProbeLogin = Login{"chunkdb_probe", "probe"}
	// MonitorLogin has the right MONITOR. The exporter uses it.
	MonitorLogin = Login{"chunkdb_monitor", "monitor"}
	// BackupLogin has the rights BACKUP and MONITOR. The backup job uses it.
	BackupLogin = Login{"chunkdb_backup", "backup"}
)

const (
	// PasswordKey is the key of the password in the Secret of a login.
	PasswordKey = "password"
	// PeerSecretKey is the key of the peer secret in its Secret.
	PeerSecretKey = "secret"
	// CAKey is the key of the certificates in the ConfigMap and in the Secret of the certificate.
	CAKey = "ca.crt"
)

// LoginSecretName is the name of the Secret with the password of a login.
func LoginSecretName(group *v1beta1.ChunkdbGroup, login Login) string {
	if login == AdminLogin && group.Spec.AdminSecretName != "" {
		return group.Spec.AdminSecretName
	}
	return group.Name + "-" + login.Suffix
}

// PeerSecretName is the name of the Secret that admits a server to the group.
func PeerSecretName(group string) string { return group + "-peer" }

// AuthoritySecretName is the name of the Secret with the key of the CA that the operator made for a group. Pods never mount it.
func AuthoritySecretName(group string) string { return group + "-ca-key" }

// AuthoritySecret holds the CA of the operator with its key.
func AuthoritySecret(group *v1beta1.ChunkdbGroup, certificate, key []byte) *corev1.Secret {
	return secret(group, AuthoritySecretName(group.Name), corev1.SecretTypeTLS, map[string][]byte{
		corev1.TLSCertKey: certificate, corev1.TLSPrivateKeyKey: key,
	})
}

// LoginSecret holds the password of a login that the operator made.
func LoginSecret(group *v1beta1.ChunkdbGroup, login Login, password []byte) *corev1.Secret {
	return secret(group, LoginSecretName(group, login), corev1.SecretTypeOpaque, map[string][]byte{
		"username": []byte(login.User), PasswordKey: password,
	})
}

// PeerSecret holds the peer secret. A second line is accepted too while the secret changes.
func PeerSecret(group *v1beta1.ChunkdbGroup, lines []byte) *corev1.Secret {
	return secret(group, PeerSecretName(group.Name), corev1.SecretTypeOpaque, map[string][]byte{PeerSecretKey: lines})
}

// CertificateSecret holds a server certificate that the CA of the operator signed.
func CertificateSecret(group *v1beta1.ChunkdbGroup, certificate, key, ca []byte) *corev1.Secret {
	return secret(group, TLSSecret(group), corev1.SecretTypeTLS, map[string][]byte{
		corev1.TLSCertKey: certificate, corev1.TLSPrivateKeyKey: key, CAKey: ca,
	})
}

func secret(group *v1beta1.ChunkdbGroup, name string, kind corev1.SecretType, data map[string][]byte) *corev1.Secret {
	object := &corev1.Secret{ObjectMeta: kept(group, name), Type: kind, Data: data}
	object.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	return object
}

// CABundle publishes the certificates that verify the group, for members and clients.
func CABundle(group *v1beta1.ChunkdbGroup, certificates string) *corev1.ConfigMap {
	object := &corev1.ConfigMap{ObjectMeta: owned(group, CAConfigMap(group.Name)), Data: map[string]string{CAKey: certificates}}
	object.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMap"))
	return object
}

// Certificate asks cert-manager for the server certificate. It is nil if the group uses no issuer.
func Certificate(group *v1beta1.ChunkdbGroup, operator Operator) *unstructured.Unstructured {
	if group.Spec.TLS == nil || group.Spec.TLS.IssuerRef == nil {
		return nil
	}
	issuer := group.Spec.TLS.IssuerRef
	names := []any{}
	for _, name := range CertificateNames(group, operator.ClusterDomain) {
		names = append(names, name)
	}
	object := custom(CertificateKind.GroupVersion().String(), CertificateKind.Kind, map[string]any{
		"secretName":  TLSSecret(group),
		"duration":    "2160h",
		"renewBefore": "720h",
		"issuerRef":   map[string]any{"name": issuer.Name, "kind": issuer.Kind, "group": issuer.Group},
		"privateKey":  map[string]any{"algorithm": "ECDSA", "size": int64(256), "rotationPolicy": "Always"},
		"usages":      []any{"digital signature", "server auth"},
		"dnsNames":    names,
	})
	setMeta(object, owned(group, group.Name))
	return object
}
