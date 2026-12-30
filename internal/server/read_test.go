package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

var noon = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

func peer(n int) plan.Peer { return plan.Peer{Name: node(n), Identity: identity(n)} }

// member is what the planner has to get from follower.
func member(n int) plan.Server {
	return plan.Server{State: plan.ServerMember, GroupID: groupID, Identity: identity(n), Term: 7, Leader: node(0), Fenced: true,
		Configuration: 1841, Voters: []plan.Peer{peer(0), peer(1), peer(2)}, Release: plan.Release{Major: 2}, EntryVersion: 1, LogVersion: 1,
		KnownFeatures: 255, LogFeatures: 127}
}

func leads() plan.Server {
	s := member(0)
	s.Leads, s.Fenced, s.Tolerated = true, false, 1
	s.Progress = []plan.Progress{
		{Name: node(1), Identity: identity(1), Connected: true, Matched: 5000},
		{Name: node(2), Identity: identity(2), Connected: true, Matched: 4990, Lag: 10},
	}
	return s
}

func TestEveryStateOfAServer(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	change := func(s plan.Server, f func(*plan.Server)) *plan.Server { f(&s); return &s }
	stranger := entry(3, "replaces", bulk(identity(2)))
	for name, test := range map[string]struct {
		member   int
		reply    fields
		want     *plan.Server
		failure  Failure
		role     string
		changing bool
	}{
		"standalone": {reply: fields{"state", bulk("standalone")}, failure: Standalone},
		"waiting": {member: 1, reply: waiting(1, "waiting", "peer_unreachable", endpoint(2)+" does not answer"),
			want: &plan.Server{State: plan.ServerWaiting, Reason: "peer_unreachable", Detail: endpoint(2) + " does not answer", Release: plan.Release{Major: 2}}},
		"asks for a place": {member: 3, reply: waiting(3, "joining", "admission_pending", "the leader adds this server"),
			want: &plan.Server{State: plan.ServerJoining, Reason: "admission_pending", Detail: "the leader adds this server", Release: plan.Release{Major: 2}}},
		"copies its first directory": {member: 3, role: "joining",
			reply: follower(3).with("role", bulk("joining"), "learners", list(learner(3, true))).without("peer_secret_digests"),
			want: change(member(3), func(s *plan.Server) {
				s.State, s.Leader, s.Learners = plan.ServerJoining, "", []plan.Peer{peer(3)}
				s.Reason, s.Detail = "copying", "the server copies the directory of the leader"
			})},
		"learner": {member: 3, role: "learner", reply: follower(3).with("role", bulk("learner"), "learners", list(learner(3, false))),
			want: change(member(3), func(s *plan.Server) { s.Learners = []plan.Peer{peer(3)} })},
		"follower": {member: 1, role: "follower", reply: follower(1), want: change(member(1), func(*plan.Server) {})},
		"candidate": {member: 1, role: "candidate", reply: follower(1).with("role", bulk("candidate"), "term", number(8), "leader_id", bulk(""), "leader_endpoint", bulk("")),
			want: change(member(1), func(s *plan.Server) { s.Term, s.Leader = 8, "" })},
		"leader": {role: "leader", reply: leader(), want: change(leads(), func(*plan.Server) {})},
		"leader without a quorum": {role: "leader", reply: leader().with("writes_fenced", flag(true), "failures_tolerated", number(0),
			"progress", list(progressOf(1, false, 0, false), progressOf(2, false, 3000, true))),
			want: change(leads(), func(s *plan.Server) {
				s.Fenced, s.Tolerated = true, 0
				s.Progress = []plan.Progress{{Name: node(1), Identity: identity(1), Lag: 5000},
					{Name: node(2), Identity: identity(2), Matched: 3000, Lag: 2000, NeedsSnapshot: true}}
			})},
		"leader that begins a change": {role: "leader", changing: true, reply: leader().with("pending_changes", list(pending("remove", "proposed", 2, number(1841)))),
			want: change(leads(), func(*plan.Server) {})},
		"leader that does not tell its changes": {role: "leader", changing: true, reply: leader().without("pending_changes"),
			want: change(leads(), func(*plan.Server) {})},
		"leader in a joint change": {role: "leader", changing: true,
			reply: leader().with("incoming_voters", list(entry(0), entry(1), stranger), "pending_changes",
				list(pending("replace", "joint", 2, number(1841), "successor_id", bulk(node(3)), "successor_identity", bulk(identity(3))))),
			want: change(leads(), func(s *plan.Server) { s.Incoming = []plan.Peer{peer(0), peer(1), peer(3)} })},
		"leader whose new member still copies": {role: "leader", reply: leader().with("learners", list(learner(3, true, "replaces", bulk(identity(2)))), "pending_changes",
			list(pending("replace", "waiting", 2, null, "successor_id", bulk(node(3)), "successor_identity", bulk(identity(3))))),
			want: change(leads(), func(s *plan.Server) { s.Learners = []plan.Peer{peer(3)} })},
		"leader with a change of a later version": {role: "leader", changing: true, reply: leader().with("pending_changes", list(pending("split", "later", 2, null))),
			want: change(leads(), func(*plan.Server) {})},
		"failed": {member: 1, role: "fenced", reply: follower(1).with("role", bulk("fenced"), "durable_index", number(0), "applied_durable_index", number(0)),
			want: change(member(1), func(s *plan.Server) {
				s.Leader, s.Reason, s.Detail = "", "fenced", "the member has failed and needs a restart"
			})},
		"removed": {member: 3, role: "removed", reply: follower(3).with("role", bulk("removed")),
			want: change(member(3), func(s *plan.Server) { s.State, s.Leader = plan.ServerRemoved, "" })},
		"another group": {member: 1, role: "follower", reply: follower(1).with("group_id", bulk(strings.Repeat("7", 32))),
			want: change(member(1), func(s *plan.Server) { s.GroupID = strings.Repeat("7", 32) })},
		"another member":         {member: 1, reply: follower(2), failure: WrongMember},
		"another server waiting": {member: 1, reply: waiting(2, "waiting", "no_group", ""), failure: WrongMember},
		"without the versions": {member: 1, role: "follower", reply: follower(1).without("entry_version", "known_features", "log_entry_version", "log_features", "peer_secret_digests"),
			want: change(member(1), func(s *plan.Server) { s.EntryVersion, s.LogVersion, s.KnownFeatures, s.LogFeatures = 0, 0, 0, 0 })},
		"unknown state":           {member: 1, reply: waiting(1, "resting", "", ""), failure: NotUnderstood},
		"unknown role":            {member: 1, reply: follower(1).with("role", bulk("observer")), failure: NotUnderstood},
		"leader without a commit": {reply: leader().without("commit_term", "commit_index"), failure: NotUnderstood},
		"leader that waits with something else than a replacement": {role: "leader", changing: true,
			reply: leader().with("pending_changes", list(pending("add", "waiting", 2, null))), want: change(leads(), func(*plan.Server) {})},
		"half a reply map": {member: 1, reply: follower(1).without("voters"), failure: NotUnderstood},
	} {
		t.Run(name, func(t *testing.T) {
			r := c.Read(t.Context(), start(t, ca, test.reply).target(test.member))
			if test.failure != "" {
				if r.Err == nil || r.Err.Failure != test.failure || r.Server != nil {
					t.Fatalf("got %v and %+v, want %s", r.Err, r.Server, test.failure)
				}
				return
			}
			if r.Changing() != test.changing {
				t.Fatalf("changing is %v", r.Changing())
			}
			if r.Server != nil {
				r.Server.Changes = nil // TestPendingChanges has them.
			}
			if r.Err != nil || !reflect.DeepEqual(r.Server, test.want) {
				t.Fatalf("got  %+v (%v)\nwant %+v", r.Server, r.Err, test.want)
			}
			if r.Role != test.role {
				t.Fatalf("role %q", r.Role)
			}
			if member := test.role != "" && test.role != "joining" && name != "without the versions"; member != (len(r.Secrets) == 1) || test.role != "" && r.Applied != 4999 {
				t.Fatalf("secrets %v, applied %d", r.Secrets, r.Applied)
			}
		})
	}
}

func TestPendingChanges(t *testing.T) {
	ca := newAuthority(t)
	f := start(t, ca, leader().with("pending_changes", list(
		pending("replace", "waiting", 2, number(1841), "successor_id", bulk(node(3)), "successor_identity", bulk(identity(3))),
		pending("remove", "proposed", 1, null))))
	want := []plan.Change{{Kind: "replace", State: "waiting", Member: peer(2), Successor: peer(3), From: 1841}, {Kind: "remove", State: "proposed", Member: peer(1)}}
	if r := client(t, ca).Read(t.Context(), f.target(0)); r.Err != nil || !reflect.DeepEqual(r.Server.Changes, want) {
		t.Fatalf("%+v %v", r.Server, r.Err)
	}
}

func TestRelease(t *testing.T) {
	for text, want := range map[string]plan.Release{
		"2.0.0": {Major: 2}, "2.1.13-rc.1": {Major: 2, Minor: 1, Patch: 13}, "v3.4.5+build": {Major: 3, Minor: 4, Patch: 5},
		"": {}, "test": {}, "2.0": {}, "2.0.0.1": {}, "99999999999999999999.0.0": {},
	} {
		if got := release(text); got != want {
			t.Errorf("%q gives %v", text, got)
		}
	}
}

func TestWhyAMemberGivesNoAnswer(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	reply := func(text string) func(*fake) {
		return func(f *fake) { f.answer = func(net.Conn, string) string { return text } }
	}
	login := func(text string) func(*fake) { return func(f *fake) { f.login = text } }
	for name, test := range map[string]struct {
		prepare func(*fake)
		want    Failure
	}{
		"wrong password":                  {func(f *fake) { f.users[operatorUser] = verifier(t, NewPassword("another one")) }, Denied},
		"no such user":                    {func(f *fake) { clear(f.users) }, Denied},
		"banned address":                  {login("-ERR RATE_LIMITED reason=auth_ban retry_after_ms=1000 too many failed logins\r\n"), Banned},
		"last wrong login":                {login("-ERR AUTH_FAILED reason=auth_failure_limit login_reason=auth_failed invalid user or password\r\n"), Denied},
		"no users yet":                    {login("-ERR AUTH_FAILED reason=no_group_users this server has no users of the group yet; use another member\r\n"), NoGroupUsers},
		"no users yet, last try":          {login("-ERR AUTH_FAILED reason=auth_failure_limit login_reason=no_group_users no users yet\r\n"), NoGroupUsers},
		"user changed meanwhile":          {login("-ERR AUTH_FAILED reason=stale_login log in again\r\n"), Busy},
		"TLS ends in between":             {login("-ERR AUTH_FAILED reason=channel_binding the binding does not match\r\n"), NotUnderstood},
		"no right to look":                {reply("-ERR PERMISSION_DENIED reason=permission_denied right=MONITOR%20or%20ADMIN table=* denied\r\n"), Denied},
		"too many connections":            {login("-ERR RATE_LIMITED reason=max_connections retry_after_ms=1000 the user has too many\r\n"), Busy},
		"no room for a login":             {login("-ERR BUSY reason=handshake_limit too many logins\r\n"), Busy},
		"certificate of another CA":       {func(f *fake) { f.certificate = newAuthority(t).issue(memberNames) }, BadCertificate},
		"certificate of another name":     {func(f *fake) { f.certificate = ca.issue("*.tiles-members.games.svc") }, BadCertificate},
		"closed after the login":          {reply(""), NoAnswer},
		"unknown statement":               {reply("-ERR UNKNOWN_COMMAND reason=unknown_command unknown statement\r\n"), NotUnderstood},
		"another type of reply":           {reply("+PONG\r\n"), NotUnderstood},
		"no protocol at all":              {reply("HTTP/1.1 400 Bad Request\r\n"), NotUnderstood},
		"a server that knows no password": {func(f *fake) { f.forged = true }, NotUnderstood},
		"another protocol":                {login(fields{"protocol", number(4)}.encode()), NotUnderstood},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, ca, follower(1))
			f.set(func() { test.prepare(f) })
			r := c.Read(t.Context(), f.target(1))
			if r.Err == nil || r.Err.Failure != test.want || r.Server != nil {
				t.Fatalf("got %v, want %s", r.Err, test.want)
			}
			if text := r.Err.Error(); !strings.HasPrefix(text, "world-1: ") || strings.Contains(text, operatorText) {
				t.Fatal(text)
			}
		})
	}
}

func TestWhyAnAddressGivesNoAnswer(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	closed := listen(t, func(conn net.Conn) { _ = conn.Close() })
	gone, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = gone.Close()
	plain := listen(t, func(conn net.Conn) {
		_, _ = io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\n\r\n")
		_, _ = io.Copy(io.Discard, conn)
		_ = conn.Close()
	})
	for name, test := range map[string]struct {
		target Target
		want   Failure
	}{
		"nobody listens":          {Target{Endpoint: endpoint(1), Address: gone.Addr().String()}, NoAnswer},
		"closed at once":          {Target{Endpoint: endpoint(1), Address: closed}, NoAnswer},
		"no TLS":                  {Target{Endpoint: endpoint(1), Address: plain}, NotUnderstood},
		"an endpoint without TLS": {Target{Endpoint: "chunk://a.example:4242/"}, Misconfigured},
		"two addresses":           {Target{Endpoint: "chunks://a.example:4242,b.example:4242/"}, Misconfigured},
		"a login in the endpoint": {Target{Endpoint: "chunks://admin:hunter2-operator@a.example:4242/"}, Misconfigured},
		"no endpoint":             {Target{}, Misconfigured},
		"a bad address":           {Target{Endpoint: endpoint(1), Address: "10.0.0.1"}, Misconfigured},
	} {
		t.Run(name, func(t *testing.T) {
			r := c.Read(t.Context(), test.target)
			if r.Err == nil || r.Err.Failure != test.want || strings.Contains(r.Err.Error(), "hunter2") {
				t.Fatalf("got %v, want %s", r.Err, test.want)
			}
			if _, err := c.Certificate(t.Context(), test.target); !hasFailure(err, test.want) {
				t.Fatalf("the certificate gives %v, want %s", err, test.want)
			}
		})
	}
}

func hasFailure(err error, want Failure) bool {
	var typed *Error
	return errors.As(err, &typed) && typed.Failure == want
}

// A server that stops in the middle of its reply does not keep the operator from the others.
func TestReadAllDoesNotWaitForOneServer(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	servers := []*fake{start(t, ca, leader()), start(t, ca, follower(1)), start(t, ca, follower(2))}
	hangs := make(chan struct{})
	servers[1].set(func() {
		servers[1].answer = func(conn net.Conn, _ string) string {
			text := follower(1).encode()
			_, _ = io.WriteString(conn, text[:len(text)/2])
			close(hangs)
			<-t.Context().Done() // The end of the test.
			return ""
		}
	})
	answered := make(chan string, len(servers))
	limits := make(chan context.CancelFunc, 1)
	c.limited = func(ctx context.Context, name string, limit time.Duration) (context.Context, context.CancelFunc) {
		if limit != readLimit {
			t.Errorf("%s has the limit %s", name, limit)
		}
		ctx, cancel := context.WithCancel(ctx)
		if name == node(1) {
			limits <- cancel
			return ctx, cancel
		}
		return ctx, func() { cancel(); answered <- name }
	}
	done := make(chan map[string]Reading)
	go func() {
		done <- c.ReadAll(t.Context(), []Target{servers[0].target(0), servers[1].target(1), servers[2].target(2)})
	}()
	// The others are ready while this one hangs. Only then its own time ends.
	<-hangs
	<-answered
	<-answered
	(<-limits)()
	got := <-done
	if len(got) != 3 || got[node(0)].Err != nil || !got[node(0)].Server.Leads || got[node(2)].Err != nil {
		t.Fatalf("%+v", got)
	}
	if err := got[node(1)].Err; !hasFailure(err, NoAnswer) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// A pod that starts again under the same name is a new server for every call.
func TestRestartedPodIsReadAnew(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	f := start(t, ca, leader())
	before := c.Read(t.Context(), f.target(0))
	f.set(func() { f.group, f.version = waiting(0, "waiting", "name_in_use", ""), "2.1.0" })
	after := c.Read(t.Context(), f.target(0))
	if before.Server == nil || !before.Server.Leads || after.Server == nil || after.Server.State != plan.ServerWaiting || after.Server.Release.Minor != 1 {
		t.Fatalf("%+v %+v", before, after)
	}
	step := plan.Step{Kind: plan.StepRemoveMember, Member: node(2), Leader: node(0), Configuration: 1841}
	ch, err := before.Change(step)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Apply(t.Context(), ch); got.Outcome != Refused || got.Reason != ReasonOtherServer || len(f.ran()) != 0 {
		t.Fatalf("%+v %v", got, f.ran())
	}
}

func TestNothingPrintsThePassword(t *testing.T) {
	ca := newAuthority(t)
	config := Config{User: operatorUser, Password: operatorPassword, CA: ca.pem}
	// The package fmt does not ask an unexported field how to print itself.
	inside := struct {
		password Password
		config   Config
		all      []Password
	}{operatorPassword, config, []Password{operatorPassword}}
	values := []any{operatorPassword, &operatorPassword, config, inside, &inside, client(t, ca), *client(t, ca), Passwords{Admin: operatorPassword},
		accounts(Passwords{Admin: operatorPassword})}
	var printed []string
	for _, v := range values {
		printed = append(printed, fmt.Sprintf("%v %+v %#v %s %q %x", v, v, v, v, v, v))
	}
	text, err := json.Marshal(map[string]any{"password": operatorPassword, "config": config})
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range append(printed, string(text)) {
		if strings.Contains(text, operatorText) || strings.Contains(text, fmt.Sprintf("%x", operatorText)) {
			t.Error(text)
		}
	}
	if got := operatorPassword.String(); got != hidden {
		t.Error(got)
	}
	for _, bad := range []Config{{Password: operatorPassword, CA: ca.pem}, {User: operatorUser, CA: ca.pem},
		{User: operatorUser, Password: NewPassword(""), CA: ca.pem}, {User: operatorUser, Password: operatorPassword, CA: []byte("none")}} {
		if _, err := New(bad); err == nil || strings.Contains(err.Error(), operatorText) {
			t.Error(err)
		}
	}
}

// Every call has a time limit and closes its connection.
func TestEveryCallHasALimitAndCloses(t *testing.T) {
	ca := newAuthority(t)
	c, err := New(Config{User: operatorUser, Password: operatorPassword, CA: ca.pem})
	if err != nil {
		t.Fatal(err)
	}
	limited := c.limited
	var limits []time.Duration
	c.limited = func(ctx context.Context, member string, limit time.Duration) (context.Context, context.CancelFunc) {
		limits = append(limits, limit)
		ctx, cancel := limited(ctx, member, limit)
		if end, ok := ctx.Deadline(); !ok || time.Until(end) > limit {
			t.Errorf("the context of %s does not end after %s", member, limit)
		}
		return context.WithoutCancel(ctx), cancel // A slow machine must not fail this test.
	}
	f := start(t, ca, grown())
	r := c.Read(t.Context(), f.target(0))
	if r.Err != nil {
		t.Fatal(r.Err)
	}
	ch, err := r.Change(changes[0].step)
	if err != nil {
		t.Fatal(err)
	}
	closed := func(name string) {
		t.Helper()
		// Only a connection that stays open makes this wait long.
		select {
		case <-f.ended:
		case <-time.After(time.Minute):
			t.Fatalf("%s left its connection open", name)
		}
	}
	closed("Read")
	for name, test := range map[string]struct {
		limit time.Duration
		call  func()
	}{
		"Read":        {readLimit, func() { c.Read(t.Context(), f.target(0)) }},
		"HasUsers":    {readLimit, func() { _, _ = c.HasUsers(t.Context(), f.target(0)) }},
		"CheckLogin":  {readLimit, func() { _ = c.CheckLogin(t.Context(), f.target(0), operatorUser, operatorPassword) }},
		"Certificate": {readLimit, func() { _, _ = c.Certificate(t.Context(), f.target(0)) }},
		"Apply":       {changeLimit, func() { c.Apply(t.Context(), ch) }},
		"CreateUsers": {changeLimit, func() { c.CreateUsers(t.Context(), r, passwords) }},
		"ResetUsers":  {changeLimit, func() { c.ResetUsers(t.Context(), r, passwords) }},
		"SetPassword": {changeLimit, func() { c.SetPassword(t.Context(), r, "admin", passwords.Admin) }},
		"ReloadTLS":   {changeLimit, func() { c.ReloadTLS(t.Context(), r) }},
	} {
		limits = nil
		test.call()
		if !slices.Equal(limits, []time.Duration{test.limit}) {
			t.Errorf("%s has the limits %v", name, limits)
		}
		closed(name)
	}
	// A handover takes up to 9 seconds with the limits of the server, and a change of the members waits for a majority.
	if changeLimit < 15*time.Second || readLimit >= changeLimit {
		t.Errorf("the limits are %s and %s", readLimit, changeLimit)
	}
}

// The planner has to understand what this package makes of the replies.
func TestPlannerUnderstandsTheReadings(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	servers, targets, seen := scene(t, ca)
	next := func(members int) (plan.Decision, map[string]Reading) {
		readings := c.ReadAll(t.Context(), targets)
		return decide(members, &seen, readings), readings
	}
	if d, _ := next(3); d.Reason != plan.ReasonSettled {
		t.Fatalf("%+v", d)
	}

	// A step for the leader goes back through this package.
	servers[2].set(func() { servers[2].users = nil })
	servers[0].set(func() {
		servers[0].group = leader().with("progress", list(progressOf(1, true, 5000, false), progressOf(2, false, 3000, false)), "failures_tolerated", number(0))
	})
	seen.Record.Operation = &plan.Operation{Kind: plan.OperationShrink, Target: node(2), Since: noon}
	var d plan.Decision
	var readings map[string]Reading
	for range 5 { // The planner notes things, raises the budget and stops the pod first.
		d, readings = next(1)
		switch d.Step.Kind {
		case plan.StepWriteRecord:
			seen.Record = *d.Step.Record
		case plan.StepSetBudget:
			seen.Budget = d.Step.MinAvailable
		case plan.StepStopSet:
			m := seen.Members[d.Step.Member]
			m.Set, m.Pod = &plan.Set{Template: m.Set.Template, Stopped: true}, nil
			seen.Members[d.Step.Member] = m
		}
	}
	ch, err := readings[d.Step.Leader].Change(d.Step)
	if err != nil {
		t.Fatalf("%v for %+v", err, d)
	}
	if got := c.Apply(t.Context(), ch); got.Outcome != Done {
		t.Fatalf("%+v", got)
	}
	if ran := servers[0].ran(); len(ran) != 1 || ran[0] != "ALTER REPLICATION GROUP REMOVE MEMBER 'world-2' AT CONFIGURATION 1841" {
		t.Fatal(ran)
	}
}

// scene is a settled group of three with its objects.
func scene(t *testing.T, ca *authority) ([]*fake, []Target, plan.Observed) {
	template := plan.Template{Image: "v2", Revision: "r1", Start: plan.Start{GroupID: groupID, Peers: []string{node(0), node(1), node(2)}}}
	seen := plan.Observed{Now: noon, Lease: true, Direct: true, Shared: true, Users: true, Services: true, Budget: 2, Members: map[string]plan.Member{},
		Record: plan.Record{GroupID: groupID, Configuration: 1841, LogVersion: 1, LogFeatures: 127, Release: plan.Release{Major: 2}, NextMember: 3, Members: map[string]plan.MemberRecord{}}}
	var targets []Target
	servers := []*fake{start(t, ca, leader()), start(t, ca, follower(1)), start(t, ca, follower(2))}
	for n, f := range servers {
		targets = append(targets, f.target(n))
		seen.Record.Members[node(n)] = plan.MemberRecord{ClaimUID: "claim", Identity: identity(n), Listed: true, Voter: true}
		seen.Members[node(n)] = plan.Member{
			Claim: &plan.Claim{UID: "claim", Size: 10, Labels: plan.Labels{GroupID: groupID, Identity: identity(n), NextMember: 3}},
			Set:   &plan.Set{Template: template},
			Pod: &plan.Pod{UID: "pod", Template: template, Process: plan.ProcessRunning, Started: true, Ready: true,
				ReadySince: noon.Add(-time.Hour), ProgressAt: noon.Add(-time.Hour)},
		}
	}
	return servers, targets, seen
}

// decide asks the planner what to do after these readings.
func decide(members int, seen *plan.Observed, readings map[string]Reading) plan.Decision {
	for name, r := range readings {
		m := seen.Members[name]
		m.Server = r.Server
		seen.Members[name] = m
	}
	return plan.Next(plan.Desired{Group: "world", Members: members, Image: "v2", Release: plan.Release{Major: 2}, Revision: "r1", StorageSize: 10}, *seen)
}

// The planner stops nothing while the leader changes the members, so it has to see every change on its way.
func TestPlannerSeesTheChangesOnTheirWay(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	servers, targets, seen := scene(t, ca)
	successor := []string{"successor_id", bulk(node(3)), "successor_identity", bulk(identity(3))}
	for name, test := range map[string]struct {
		leader fields
		want   plan.Reason
	}{
		"nothing on its way":          {leader(), plan.ReasonSettled},
		"a removal":                   {leader().with("pending_changes", list(pending("remove", "proposed", 2, number(1841)))), plan.ReasonJointChange},
		"a server that joins":         {leader().with("pending_changes", list(pending("join", "proposed", 3, number(1841)))), plan.ReasonJointChange},
		"a replacement begins":        {leader().with("pending_changes", list(pending("replace", "proposed", 2, number(1841), successor...))), plan.ReasonJointChange},
		"another kind waits":          {leader().with("pending_changes", list(pending("add", "waiting", 2, null))), plan.ReasonJointChange},
		"a leader that does not tell": {leader().without("pending_changes"), plan.ReasonJointChange},
	} {
		servers[0].set(func() { servers[0].group = test.leader })
		// During a change the planner first keeps every voter during a drain.
		if seen.Budget = 2; test.want == plan.ReasonJointChange {
			seen.Budget = 3
		}
		readings := c.ReadAll(t.Context(), targets)
		if d := decide(3, &seen, readings); d.Reason != test.want {
			t.Errorf("%s: the planner says %s (%s), want %s", name, d.Reason, d.Message, test.want)
		}
		if r := readings[node(0)]; r.Changing() != (test.want == plan.ReasonJointChange) {
			t.Errorf("%s: Changing is %v", name, r.Changing())
		}
	}
	waits := leader().with("learners", list(learner(3, false)), "pending_changes", list(pending("replace", "waiting", 2, null, successor...)))
	servers[0].set(func() { servers[0].group = waits })
	seen.Budget = 2
	if d := decide(3, &seen, c.ReadAll(t.Context(), targets)); d.Reason == plan.ReasonJointChange {
		t.Errorf("a replacement that still copies blocks the planner: %s", d.Message)
	}
}

// The progress of a copy comes from the member itself, and from the leader about each other member.
func TestReadsTheProgressOfACopy(t *testing.T) {
	copying := fields{"state", bulk("copying"), "bytes", number(50), "total_bytes", number(200), "files", number(1), "total_files", number(4),
		"failed_tries", number(2), "idle_ms", number(1500)}.encode()
	member := func(n int) string {
		return append(fields{"member_id", bulk(node(n)), "identity", bulk(identity(n)), "connected", flag(true), "matched_index", number(0),
			"applied_index", number(0), "needs_snapshot", flag(true), "entry_version", null, "known_features", null}, "copy", copying).encode()
	}
	ca := newAuthority(t)
	c := client(t, ca)
	for name, reply := range map[string]fields{
		"member": follower(0).with("role", bulk("joining"), "copy", copying),
		"leader": leader().with("progress", list(progressOf(1, true, 5000, false), member(2))),
	} {
		r := c.Read(t.Context(), start(t, ca, reply).target(0))
		if r.Err != nil {
			t.Fatalf("%s: %v", name, r.Err)
		}
		got := r.Copy
		if name == "leader" {
			if got != nil || len(r.Copies) != 1 {
				t.Errorf("the leader copies %+v and tells of %v", got, r.Copies)
			}
			got = r.Copies[node(2)]
		}
		if got == nil || got.State != "copying" || got.Bytes != 50 || *got.TotalBytes != 200 || got.FailedTries != 2 || got.Idle != 1500*time.Millisecond {
			t.Errorf("%s: %+v", name, got)
		}
	}
}
