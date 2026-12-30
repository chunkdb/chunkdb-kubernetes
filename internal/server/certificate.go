package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"slices"
	"strconv"

	"github.com/chunkdb/chunkdb-go/v2"
)

// ReloadTLS makes one member read its certificate again. The new file can reach the pod late, so Done says only that
// the server has read what is there. Certificate shows the result. A repeat is harmless.
func (c *Client) ReloadTLS(ctx context.Context, member Reading) Result {
	if member.Server == nil || member.Server.Identity == "" {
		return refused(ReasonNotSent, "%s was not read as a member of a group", member.Target.Member)
	}
	on := session{target: member.Target, group: member.Server.GroupID, identity: member.Server.Identity}
	return c.run(ctx, on, func(ctx context.Context, db *chunkdb.Client) error { return db.ReloadTLS(ctx) })
}

// Certificate returns the certificate that a new connection shows. It needs no login. With the failure BadCertificate
// it returns the certificate too, so the caller can say what is wrong with it.
func (c *Client) Certificate(ctx context.Context, t Target) (*x509.Certificate, error) {
	ctx, cancel := c.limited(ctx, t.Member, readLimit)
	defer cancel()
	host, port, name, err := t.dial()
	if err != nil {
		return nil, &Error{Member: t.Member, Failure: Misconfigured, Text: err.Error(), cause: err}
	}
	dialer := tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: c.roots, ServerName: name}}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		var rejected *tls.CertificateVerificationError
		if errors.As(err, &rejected) && len(rejected.UnverifiedCertificates) > 0 {
			return rejected.UnverifiedCertificates[0], failed(t.Member, err)
		}
		return nil, failed(t.Member, err)
	}
	defer func() { _ = conn.Close() }()
	return conn.(*tls.Conn).ConnectionState().PeerCertificates[0], nil
}

// SecretStep says how the digests of the peer secret differ from earlier ones.
type SecretStep string

const (
	SecretSame    SecretStep = "Same"
	SecretAdded   SecretStep = "Added"
	SecretSwapped SecretStep = "Swapped"
	SecretRemoved SecretStep = "Removed"
	// SecretOther is no step of a rotation.
	SecretOther SecretStep = "Other"
)

// SharedSecrets returns the digests of the peer secret if all these members show the same ones. A member that did not
// answer or does not show its digests makes it false. Give it every member of the group.
func SharedSecrets(readings []Reading) ([]string, bool) {
	if len(readings) == 0 {
		return nil, false
	}
	first := readings[0].Secrets
	for _, r := range readings {
		if r.Err != nil || len(r.Secrets) == 0 || !slices.Equal(r.Secrets, first) {
			return nil, false
		}
	}
	return slices.Clone(first), true
}

// CompareSecrets names the step of a rotation between two results of SharedSecrets. The operator cannot compute a
// digest itself, so it notes the digests before each step and waits until all members show the step.
func CompareSecrets(before, now []string) SecretStep {
	switch {
	case slices.Equal(before, now):
		return SecretSame
	case len(before) == 1 && len(now) == 2 && now[0] == before[0] && now[1] != before[0]:
		return SecretAdded
	case len(before) == 2 && len(now) == 2 && now[0] == before[1] && now[1] == before[0]:
		return SecretSwapped
	case len(before) == 2 && len(now) == 1 && now[0] == before[0]:
		return SecretRemoved
	}
	return SecretOther
}
