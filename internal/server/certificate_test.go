package server

import (
	"net"
	"slices"
	"testing"
)

func TestRenewACertificate(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	f := start(t, ca, follower(1))
	member := c.Read(t.Context(), f.target(1))
	first, err := c.Certificate(t.Context(), f.target(1))
	if err != nil || !first.Equal(f.certificate.Leaf) {
		t.Fatal(first, err)
	}
	next := ca.issue(memberNames)
	f.set(func() {
		f.answer = func(_ net.Conn, statement string) string {
			f.set(func() { f.certificate = next })
			return replyOK
		}
	})
	if got := c.ReloadTLS(t.Context(), member); got.Outcome != Done || !slices.Equal(f.ran(), []string{"RELOAD TLS"}) {
		t.Fatalf("%+v %v", got, f.ran())
	}
	if shown, err := c.Certificate(t.Context(), f.target(1)); err != nil || !shown.Equal(next.Leaf) || shown.Equal(first) {
		t.Fatal(shown, err)
	}

	// A certificate that nobody accepts can still be looked at.
	foreign := newAuthority(t).issue(memberNames)
	f.set(func() { f.certificate = foreign })
	if shown, err := c.Certificate(t.Context(), f.target(1)); !hasFailure(err, BadCertificate) || shown == nil || !shown.Equal(foreign.Leaf) {
		t.Fatal(shown, err)
	}
}

func TestReloadTLSResults(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	f := start(t, ca, follower(1))
	member := c.Read(t.Context(), f.target(1))
	for reply, want := range map[string]Outcome{
		"": Unknown, "-ERR INVALID_ARGUMENT reason=invalid_argument the key does not match\r\n": Refused,
	} {
		f.set(func() { f.answer = func(net.Conn, string) string { return reply } })
		if got := c.ReloadTLS(t.Context(), member); got.Outcome != want {
			t.Errorf("%q gives %+v", reply, got)
		}
	}
	// An election in between does not matter, but a new disk does.
	f.set(func() { f.answer, f.group = nil, f.group.with("term", number(8)) })
	if got := c.ReloadTLS(t.Context(), member); got.Outcome != Done {
		t.Errorf("%+v", got)
	}
	f.set(func() { f.group = f.group.with("identity", bulk(identity(5))) })
	if got := c.ReloadTLS(t.Context(), member); got.Reason != ReasonOtherServer {
		t.Errorf("%+v", got)
	}
	if got := c.ReloadTLS(t.Context(), Reading{}); got.Reason != ReasonNotSent {
		t.Errorf("%+v", got)
	}
}

func TestSecretsOfAllMembers(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	digests := func(lines ...string) string {
		var out []string
		for _, line := range lines {
			out = append(out, bulk(line))
		}
		return list(out...)
	}
	servers := []*fake{start(t, ca, leader()), start(t, ca, follower(1)), start(t, ca, follower(2))}
	shared := func(change func(n int, f fields) fields) ([]string, bool) {
		var readings []Reading
		for n, f := range servers {
			f.set(func() { f.group = change(n, f.group) })
			readings = append(readings, c.Read(t.Context(), f.target(n)))
		}
		return SharedSecrets(readings)
	}
	all := func(lines ...string) func(int, fields) fields {
		return func(_ int, f fields) fields { return f.with("peer_secret_digests", digests(lines...)) }
	}
	now := []string{"old"}
	for _, step := range []struct {
		lines []string
		want  SecretStep
	}{{[]string{"old"}, SecretSame}, {[]string{"old", "new"}, SecretAdded}, {[]string{"new", "old"}, SecretSwapped}, {[]string{"new"}, SecretRemoved}, {[]string{"third"}, SecretOther}} {
		got, ok := shared(all(step.lines...))
		if !ok || CompareSecrets(now, got) != step.want {
			t.Fatalf("%v after %v is %s", got, now, CompareSecrets(now, got))
		}
		now = got
	}
	for name, change := range map[string]func(int, fields) fields{
		"one is late": func(n int, f fields) fields { return all([]string{"new", "old"}[:1+n/2]...)(n, f) },
		"no file":     all(),
		"not shown":   func(_ int, f fields) fields { return f.without("peer_secret_digests") },
		"no answer":   func(_ int, _ fields) fields { return fields{"state", bulk("standalone")} },
	} {
		if got, ok := shared(change); ok {
			t.Errorf("%s gives %v", name, got)
		}
	}
	if _, ok := SharedSecrets(nil); ok {
		t.Error("nobody shares a secret")
	}
}
