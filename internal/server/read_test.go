package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

func peer(n int) plan.Peer { return plan.Peer{Name: node(n), Identity: identity(n)} }

// member is what the planner has to get from follower.
func member(n int) plan.Server {
	return plan.Server{State: plan.ServerMember, GroupID: groupID, Identity: identity(n), Term: 7, Leader: node(0), Fenced: true,
		Configuration: 1841, Voters: []plan.Peer{peer(0), peer(1), peer(2)}, Release: plan.Release{Major: 2}, EntryVersion: 1, LogVersion: 1}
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
			want: change(member(1), func(s *plan.Server) { s.EntryVersion, s.LogVersion = 0, 0 })},
		"unknown state":    {member: 1, reply: waiting(1, "resting", "", ""), failure: NotUnderstood},
		"unknown role":     {member: 1, reply: follower(1).with("role", bulk("observer")), failure: NotUnderstood},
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
			if r.Err != nil || !reflect.DeepEqual(r.Server, test.want) {
				t.Fatalf("got  %+v (%v)\nwant %+v", r.Server, r.Err, test.want)
			}
			if r.Role != test.role || r.Changing() != test.changing {
				t.Fatalf("role %q, changing %v", r.Role, r.Changing())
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
	want := []Pending{{Kind: "replace", State: "waiting", Member: peer(2), Successor: peer(3), From: 1841}, {Kind: "remove", State: "proposed", Member: peer(1)}}
	if r := client(t, ca).Read(t.Context(), f.target(0)); !reflect.DeepEqual(r.Changes, want) {
		t.Fatalf("%+v %v", r.Changes, r.Err)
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
		"wrong password":                  {func(f *fake) { f.users[operatorUser] = verifier(t, "another one") }, Denied},
		"no such user":                    {func(f *fake) { clear(f.users) }, Denied},
		"banned address":                  {login("-ERR RATE_LIMITED reason=auth_ban retry_after_ms=1000 too many failed logins\r\n"), Denied},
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
			if text := r.Err.Error(); !strings.HasPrefix(text, "world-1: ") || strings.Contains(text, string(operatorPassword)) {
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
	c := client(t, ca)
	config := Config{User: operatorUser, Password: operatorPassword}
	text, err := operatorPassword.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	for _, printed := range []string{fmt.Sprintf("%v %+v %#v %s %q %x", config, config, config, config.Password, config.Password, config.Password),
		fmt.Sprintf("%v %+v %#v %s", c, c, c, c), fmt.Sprintf("%+v", Passwords{Admin: operatorPassword}), string(text)} {
		if strings.Contains(printed, string(operatorPassword)) || strings.Contains(printed, fmt.Sprintf("%x", string(operatorPassword))) {
			t.Error(printed)
		}
	}
	for _, bad := range []Config{{Password: operatorPassword, CA: ca.pem}, {User: operatorUser, CA: ca.pem}, {User: operatorUser, Password: operatorPassword, CA: []byte("none")}} {
		if _, err := New(bad); err == nil || strings.Contains(err.Error(), string(operatorPassword)) {
			t.Error(err)
		}
	}
}

// The planner has to understand what this package makes of the replies.
func TestPlannerUnderstandsTheReadings(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	noon := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	template := plan.Template{Image: "v2", Revision: "r1", Start: plan.Start{GroupID: groupID, Peers: []string{node(0), node(1), node(2)}}}
	seen := plan.Observed{Now: noon, Lease: true, Direct: true, Shared: true, Users: true, Services: true, Budget: 2, Members: map[string]plan.Member{},
		Record: plan.Record{GroupID: groupID, Configuration: 1841, LogVersion: 1, Release: plan.Release{Major: 2}, NextMember: 3, Members: map[string]plan.MemberRecord{}}}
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
	next := func(members int) (plan.Decision, map[string]Reading) {
		readings := c.ReadAll(t.Context(), targets)
		for name, r := range readings {
			m := seen.Members[name]
			m.Server = r.Server
			seen.Members[name] = m
		}
		return plan.Next(plan.Desired{Group: "world", Members: members, Image: "v2", Release: plan.Release{Major: 2}, Revision: "r1", StorageSize: 10}, seen), readings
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
			m.Set, m.Pod = &plan.Set{Template: template, Stopped: true}, nil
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
