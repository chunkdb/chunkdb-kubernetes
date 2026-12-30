package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"io"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

const (
	// certificateFor is how long the operator trusts what it read of the certificate. The servers take a new one about ten
	// seconds after it is in their pods, and by then world-ca should have its CA.
	certificateFor = 5 * time.Second
	// sharedFor is how long the operator trusts what it read of the Secrets. A server that refuses its login makes it
	// read them at once.
	sharedFor = time.Minute
	// secretBytes is the length of a password and of the peer secret before their encoding.
	secretBytes = 32
	// peerSecretLimit is the shortest peer secret that a server takes.
	peerSecretLimit = 16
)

// logins are the users whose passwords the operator keeps in Secrets.
var logins = []objects.Login{objects.OperatorLogin, objects.AdminLogin, objects.ProbeLogin, objects.MonitorLogin, objects.BackupLogin}

// shared is what all members of a group use: passwords, the peer secret, the certificate and the Service with their
// names. Its fields never go to a log or a status.
type shared struct {
	// missing are the names of the parts that do not exist.
	missing []string
	// problem is set if a person has to correct a part, or if the operator waits for one.
	problem *problem

	passwords map[objects.Login]string
	// tls is the server certificate with the bundle that verifies it.
	tls    pair
	bundle []byte
	// ca is the part of the bundle that comes with the present certificate.
	ca []byte
	// old are the Secrets of an earlier group, which a restore must not use.
	old []string
	// ends is the end of the certificate, and leaf the certificate itself.
	ends time.Time
	leaf *x509.Certificate
}

func (s *shared) ready() bool { return len(s.missing) == 0 && s.problem == nil }

func (s *shared) lack(name string) { s.missing = append(s.missing, name) }

func (s *shared) refuse(p *problem) {
	if s.problem == nil {
		s.problem = p
	}
}

func (s *shared) userPasswords() server.Passwords {
	password := func(l objects.Login) server.Password { return server.NewPassword(s.passwords[l]) }
	return server.Passwords{Admin: password(objects.AdminLogin), Probe: password(objects.ProbeLogin),
		Monitor: password(objects.MonitorLogin), Backup: password(objects.BackupLogin)}
}

// checkShared reads the shared parts, always directly, and connects to the servers with them.
func (w *work) checkShared(ctx context.Context, group *v1beta1.ChunkdbGroup) (*shared, error) {
	m := w.memory
	now := w.Clock.Now()
	if m.shared != nil && m.shared.ready() && now.Sub(m.sharedAt) < sharedFor && !now.Before(m.sharedAt) {
		if changed, err := w.newCertificate(ctx, group, now); err != nil || !changed {
			return m.shared, err
		}
	}
	s := &shared{passwords: map[objects.Login]string{}}
	for _, login := range logins {
		if err := w.checkPassword(ctx, group, login, s); err != nil {
			return nil, err
		}
	}
	if err := w.checkPeerSecret(ctx, group, s); err != nil {
		return nil, err
	}
	s.refuseOld()
	if err := w.checkTLS(ctx, group, s, now); err != nil {
		return nil, err
	}
	service := &corev1.Service{}
	if found, err := w.part(ctx, group, objects.MembersService(group.Name), service, s); err != nil {
		return nil, err
	} else if !found {
		s.lack(objects.MembersService(group.Name))
	}

	if m.shared == nil || m.servers == nil || !bytes.Equal(m.shared.bundle, s.bundle) ||
		m.shared.passwords[objects.OperatorLogin] != s.passwords[objects.OperatorLogin] {
		m.servers = nil
		if password := s.passwords[objects.OperatorLogin]; password != "" && len(s.bundle) > 0 {
			servers, err := w.Connect(server.Config{User: objects.OperatorLogin.User, Password: server.NewPassword(password), CA: s.bundle})
			if err != nil {
				s.refuse(trouble(reasonSecretInvalid, "cannot use the login and the CA of the group: %s", err))
			}
			m.servers = servers
		}
	}
	m.shared, m.sharedAt, m.certificateAt = s, now, now
	return s, nil
}

// newCertificate is true if the Secret has another certificate or CA than the operator remembers.
func (w *work) newCertificate(ctx context.Context, group *v1beta1.ChunkdbGroup, now time.Time) (bool, error) {
	m := w.memory
	if now.Sub(m.certificateAt) < certificateFor {
		return false, nil
	}
	secret := &corev1.Secret{}
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: objects.TLSSecret(group)}, secret)
	if client.IgnoreNotFound(err) != nil {
		return false, err
	}
	m.certificateAt = now
	return err != nil || !bytes.Equal(secret.Data[corev1.TLSCertKey], m.shared.tls.certificate) || !bytes.Equal(secret.Data[objects.CAKey], m.shared.ca), nil
}

// part reads one object. It is a problem if somebody else made an object with this name.
func (w *work) part(ctx context.Context, group *v1beta1.ChunkdbGroup, name string, object client.Object, s *shared) (bool, error) {
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: name}, object)
	if err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if p := w.owner(group, object); p != nil {
		s.refuse(p)
	}
	return true, nil
}

func (w *work) checkPassword(ctx context.Context, group *v1beta1.ChunkdbGroup, login objects.Login, s *shared) error {
	name := objects.LoginSecretName(group, login)
	own := login == objects.AdminLogin && group.Spec.AdminSecretName != ""
	secret := &corev1.Secret{}
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: name}, secret)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return err
	case err != nil && login == objects.AdminLogin && group.Status.GroupID != "":
		// It is only the first password of this user, and no pod mounts it. createUsers asks for it if it is needed.
		return nil
	case err != nil && own:
		s.refuse(ask(reasonSecretMissing, "the Secret %s with the password of the user %s does not exist", name, login.User))
		return nil
	case err != nil:
		s.lack(name)
		return nil
	}
	if p := w.owner(group, secret); p != nil && !own {
		s.refuse(p)
		return nil
	}
	if !own {
		checkAge(group, secret, s)
	}
	// A server takes the first line of a password file.
	password, _, _ := strings.Cut(string(secret.Data[objects.PasswordKey]), "\n")
	if password = strings.TrimSuffix(password, "\r"); password == "" {
		s.refuse(ask(reasonSecretInvalid, "the Secret %s has no password under the key %s", name, objects.PasswordKey))
	}
	s.passwords[login] = password
	return nil
}

func (w *work) checkPeerSecret(ctx context.Context, group *v1beta1.ChunkdbGroup, s *shared) error {
	name := objects.PeerSecretName(group.Name)
	secret := &corev1.Secret{}
	found, err := w.part(ctx, group, name, secret, s)
	switch {
	case err != nil:
		return err
	case !found:
		s.lack(name)
	default:
		checkAge(group, secret, s)
		line, _, _ := bytes.Cut(secret.Data[objects.PeerSecretKey], []byte("\n"))
		if len(line) < peerSecretLimit {
			s.refuse(ask(reasonSecretInvalid, "the Secret %s has no peer secret of at least %d bytes under the key %s", name, peerSecretLimit, objects.PeerSecretKey))
		}
	}
	return nil
}

// checkTLS reads the certificate, wherever it comes from, and the bundle that members and clients use.
func (w *work) checkTLS(ctx context.Context, group *v1beta1.ChunkdbGroup, s *shared, now time.Time) error {
	name := objects.TLSSecret(group)
	own := group.Spec.TLS != nil && group.Spec.TLS.SecretName != ""
	issued := group.Spec.TLS != nil && group.Spec.TLS.IssuerRef != nil
	secret := &corev1.Secret{}
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: name}, secret)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return err
	case err != nil && own:
		s.refuse(ask(reasonSecretMissing, "the Secret %s with the certificate does not exist", name))
		return nil
	case err != nil:
		s.lack(name)
		return nil
	}
	if p := w.owner(group, secret); p != nil && !own && !issued {
		if group.Status.GroupID != "" {
			p = ask(reasonOtherSecret, "the members use the certificate in the Secret %s, which the operator did not make; "+
				"set spec.tls back, or set tls.secretName to %s and renew it yourself", name, name)
		}
		s.refuse(p)
		return nil
	}
	s.tls = pair{secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey]}
	if own, err := tls.X509KeyPair(s.tls.certificate, s.tls.key); err == nil {
		s.leaf = own.Leaf
	}
	s.ca = secret.Data[objects.CAKey]
	if err := w.checkBundle(ctx, group, s, s.ca); err != nil {
		return err
	}
	if s.ends, err = checkCertificate(s.tls, s.bundle, objects.MemberHosts(group), now); err != nil {
		s.refuse(ask(reasonCertificate, "the Secret %s cannot be used: %s; %s", name, err, wayOut(group)))
	}
	return nil
}

// wayOut says how people get another certificate.
func wayOut(group *v1beta1.ChunkdbGroup) string {
	switch tls := group.Spec.TLS; {
	case tls != nil && tls.IssuerRef != nil:
		return "see the Certificate " + group.Name + " of cert-manager"
	case tls != nil && tls.SecretName != "":
		return "put a new certificate into this Secret"
	}
	return "delete the Secret " + objects.TLSSecret(group) + ", and the operator makes a new certificate with the same CA"
}

// checkBundle decides which certificates verify the group. The ConfigMap has those that members and clients trust now.
// The CA of the certificate can change, but nobody may lose the old one at once: while some servers show the old
// certificate and others the new one, all sides need both. So the operator only adds to the ConfigMap. People take an old
// CA out: they delete the ConfigMap, and the operator makes it with the present CA alone.
//
// Running servers take a new certificate from the Secret that they mount by themselves. For that case the new CA joins
// the old one at once. Another Secret reaches them only with a restart, so there nothing changes and a person decides.
func (w *work) checkBundle(ctx context.Context, group *v1beta1.ChunkdbGroup, s *shared, ca []byte) error {
	s.bundle = ca
	name := objects.CAConfigMap(group.Name)
	config := &corev1.ConfigMap{}
	found, err := w.part(ctx, group, name, config, s)
	if err != nil {
		return err
	}
	present := []byte(config.Data[objects.CAKey])
	switch {
	case !found || len(certificatesOf(present)) == 0 || len(certificatesOf(ca)) == 0:
		if !found || len(certificatesOf(present)) == 0 {
			s.lack(name)
		} else {
			s.bundle = present
		}
		return nil
	case covers(present, ca):
		s.bundle = present
		return nil
	}
	s.bundle = join(present, ca)
	sets := &appsv1.StatefulSetList{}
	if err := w.Direct.List(ctx, sets, w.ofGroup()...); err != nil {
		return err
	}
	for _, set := range sets.Items {
		if mounted := objects.MountedTLSSecret(set.Spec.Template.Spec); !covers(ca, present) && mounted != "" && mounted != objects.TLSSecret(group) {
			s.bundle = present
			s.refuse(ask(reasonOtherSecret, "the members use the certificate of the Secret %s, and the one in the Secret %s has another CA; "+
				"set spec.tls back, or add the CA of the present certificate to ca.crt of the new Secret", mounted, objects.TLSSecret(group)))
			return nil
		}
	}
	s.lack(name)
	return nil
}

// applyShared makes the missing parts. It can stop after each of them and go on later, because it never writes over
// one that exists.
func applyShared(ctx context.Context, w *work, l *look) error {
	if l.shared.problem != nil {
		return l.shared.problem
	}
	// The next look has to read everything again, also if this ends in the middle.
	w.memory.shared = nil
	group := l.group
	lacks := func(name string) bool { return slices.Contains(l.shared.missing, name) }
	if l.hasGroup() {
		// The members know the old passwords and the old CA. New ones would lock the operator and the members out.
		for _, name := range l.shared.missing {
			if name == objects.PeerSecretName(group.Name) || slices.ContainsFunc(logins, func(login objects.Login) bool {
				return name == objects.LoginSecretName(group, login)
			}) {
				return ask(reasonSecretMissing, "the group exists, but its Secret %s is gone; restore it from a copy", name)
			}
		}
	}
	for _, login := range logins {
		if name := objects.LoginSecretName(group, login); lacks(name) {
			text, err := w.secretText()
			if err != nil {
				return err
			}
			if err := w.create(ctx, markSecret(group, objects.LoginSecret(group, login, text))); err != nil {
				return err
			}
		}
	}
	if lacks(objects.PeerSecretName(group.Name)) {
		text, err := w.secretText()
		if err != nil {
			return err
		}
		if err := w.create(ctx, markSecret(group, objects.PeerSecret(group, text))); err != nil {
			return err
		}
	}
	if lacks(objects.TLSSecret(group)) {
		// The next look decides which certificates verify it.
		return w.makeCertificate(ctx, l)
	}
	if err := w.ensure(ctx, group, objects.CABundle(group, string(l.shared.bundle))); err != nil {
		return err
	}
	if policy := objects.NetworkPolicy(group, w.Operator); policy != nil {
		if err := w.ensure(ctx, group, policy); err != nil {
			return err
		}
	}
	for _, service := range objects.Services(group) {
		if service.Name == objects.MembersService(group.Name) {
			if err := w.ensure(ctx, group, service); err != nil {
				return err
			}
		}
	}
	return nil
}

// makeCertificate asks cert-manager for a certificate, or makes one with the CA of the operator.
func (w *work) makeCertificate(ctx context.Context, l *look) error {
	group := l.group
	if group.Spec.TLS != nil && group.Spec.TLS.IssuerRef != nil {
		if err := w.request(ctx, l); err != nil {
			return err
		}
		return trouble(reasonNoCertificate, "cert-manager has not made the Secret %s yet; see the Certificate %s", objects.TLSSecret(group), group.Name)
	}

	secret := &corev1.Secret{}
	name := objects.AuthoritySecretName(group.Name)
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: name}, secret)
	var authority pair
	switch {
	case client.IgnoreNotFound(err) != nil:
		return err
	case err == nil:
		if p := w.owner(group, secret); p != nil {
			return p
		}
		authority = pair{secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey]}
	case l.hasGroup():
		return ask(reasonSecretMissing, "the group exists, but its Secrets %s and %s are gone; restore them from a copy", objects.TLSSecret(group), name)
	default:
		if authority, err = newAuthority(w.Random, l.seen.Now, group.Name); err != nil {
			return err
		}
		if err := w.create(ctx, objects.AuthoritySecret(group, authority.certificate, authority.key)); err != nil {
			return err
		}
	}
	made, err := newCertificate(w.Random, l.seen.Now, authority, objects.CertificateNames(group, w.Operator.ClusterDomain))
	if err != nil {
		return ask(reasonSecretInvalid, "the Secret %s cannot be used: %s", name, err)
	}
	return w.create(ctx, objects.CertificateSecret(group, made.certificate, made.key, authority.certificate))
}

// request keeps the Certificate of cert-manager like every other object, so that a new issuer or name has an effect and
// somebody renews the certificate. Without an issuer in the spec there is none.
func (w *work) request(ctx context.Context, l *look) error {
	return w.memory.attempt("certificate", l.seen.Now, func() error {
		wanted := objects.Certificate(l.group, w.Operator)
		if wanted == nil {
			return w.none(ctx, l, objects.CertificateKind)
		}
		delete(w.memory.none, objects.CertificateKind)
		err := w.ensure(ctx, l.group, wanted)
		if p, ok := err.(*problem); ok && p.reason == reasonKindMissing {
			p = ask(reasonCertManager, "tls.issuerRef needs cert-manager, which this cluster does not have")
			p.refused, err = true, p
		}
		return err
	})
}

func (w *work) secretText() ([]byte, error) {
	raw := make([]byte, secretBytes)
	if _, err := io.ReadFull(w.Random, raw); err != nil {
		return nil, err
	}
	return []byte(base64.RawURLEncoding.EncodeToString(raw)), nil
}

// hasGroup is true if a group exists or may exist on the volumes.
func (l *look) hasGroup() bool {
	if l.seen.Record.GroupID != "" {
		return true
	}
	for _, m := range l.seen.Members {
		if m.Claim != nil && m.Claim.Labels.GroupID != "" || m.Server != nil && m.Server.GroupID != "" {
			return true
		}
	}
	return false
}
