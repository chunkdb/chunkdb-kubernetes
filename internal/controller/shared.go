package controller

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

const (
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
	// ends is the end of the certificate.
	ends time.Time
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
		return m.shared, nil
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
	m.shared, m.sharedAt = s, now
	return s, nil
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
		s.refuse(p)
		return nil
	}
	s.tls = pair{secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey]}
	s.bundle = secret.Data[objects.CAKey]
	if s.ends, err = checkCertificate(s.tls, s.bundle, objects.MemberHosts(group), now); err != nil {
		p := ask(reasonCertificate, "the Secret %s cannot be used: %s", name, err)
		p.person = own
		s.refuse(p)
	}
	bundle := &corev1.ConfigMap{}
	found, err := w.part(ctx, group, objects.CAConfigMap(group.Name), bundle, s)
	if err == nil && (!found || bundle.Data[objects.CAKey] != string(s.bundle)) {
		s.lack(objects.CAConfigMap(group.Name))
	}
	return err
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
			if err := w.create(ctx, objects.LoginSecret(group, login, text)); err != nil {
				return err
			}
		}
	}
	if lacks(objects.PeerSecretName(group.Name)) {
		text, err := w.secretText()
		if err != nil {
			return err
		}
		if err := w.create(ctx, objects.PeerSecret(group, text)); err != nil {
			return err
		}
	}
	bundle := l.shared.bundle
	if lacks(objects.TLSSecret(group)) {
		var err error
		if bundle, err = w.makeCertificate(ctx, l); err != nil {
			return err
		}
	}
	if _, err := w.ensure(ctx, group, objects.CABundle(group, string(bundle))); err != nil {
		return err
	}
	if policy := objects.NetworkPolicy(group, w.Operator); policy != nil {
		if _, err := w.ensure(ctx, group, policy); err != nil {
			return err
		}
	}
	for _, service := range objects.Services(group) {
		if service.Name == objects.MembersService(group.Name) {
			if _, err := w.ensure(ctx, group, service); err != nil {
				return err
			}
		}
	}
	return nil
}

// makeCertificate asks cert-manager for a certificate, or makes one with the CA of the operator. It returns the bundle.
func (w *work) makeCertificate(ctx context.Context, l *look) ([]byte, error) {
	group := l.group
	if request := objects.Certificate(group, w.Operator); request != nil {
		if _, err := w.ensure(ctx, group, request); err != nil {
			if p, ok := err.(*problem); ok && p.reason == reasonKindMissing {
				p = ask(reasonCertManager, "tls.issuerRef needs cert-manager, which this cluster does not have")
				p.refused, err = true, p
			}
			return nil, err
		}
		return nil, trouble(reasonNoCertificate, "cert-manager has not made the Secret %s yet; see the Certificate %s", objects.TLSSecret(group), group.Name)
	}

	secret := &corev1.Secret{}
	name := objects.AuthoritySecretName(group.Name)
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: name}, secret)
	var authority pair
	switch {
	case client.IgnoreNotFound(err) != nil:
		return nil, err
	case err == nil:
		if p := w.owner(group, secret); p != nil {
			return nil, p
		}
		authority = pair{secret.Data[corev1.TLSCertKey], secret.Data[corev1.TLSPrivateKeyKey]}
	case l.hasGroup():
		return nil, ask(reasonSecretMissing, "the group exists, but its Secrets %s and %s are gone; restore them from a copy", objects.TLSSecret(group), name)
	default:
		if authority, err = newAuthority(w.Random, l.seen.Now, group.Name); err != nil {
			return nil, err
		}
		if err := w.create(ctx, objects.AuthoritySecret(group, authority.certificate, authority.key)); err != nil {
			return nil, err
		}
	}
	made, err := newCertificate(w.Random, l.seen.Now, authority, objects.CertificateNames(group, w.Operator.ClusterDomain))
	if err != nil {
		return nil, ask(reasonSecretInvalid, "the Secret %s cannot be used: %s", name, err)
	}
	return authority.certificate, w.create(ctx, objects.CertificateSecret(group, made.certificate, made.key, authority.certificate))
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
