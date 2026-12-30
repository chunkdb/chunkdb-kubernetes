package server

import (
	"context"
	"io"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// grown is the reply of a leader with a learner.
func grown() fields { return leader().with("learners", list(learner(3, false))) }

func step(kind plan.StepKind, member, to string) plan.Step {
	return plan.Step{Kind: kind, Member: member, To: to, Leader: node(0), Configuration: 1841}
}

// prepare reads a leader and makes a change of the step.
func prepare(t *testing.T, c *Client, f *fake, s plan.Step) Change {
	t.Helper()
	r := c.Read(t.Context(), f.target(0))
	if r.Err != nil {
		t.Fatal(r.Err)
	}
	ch, err := r.Change(s)
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

const moved = "%3\r\n$9\r\nleader_id\r\n$7\r\nworld-1\r\n$15\r\nleader_endpoint\r\n$0\r\n\r\n$4\r\nterm\r\n:8\r\n"

var changes = []struct {
	step      plan.Step
	statement string
	reply     string
}{
	{step(plan.StepAddMember, node(3), ""), "ALTER REPLICATION GROUP ADD MEMBER 'world-3' AT CONFIGURATION 1841", replyOK},
	{step(plan.StepRemoveMember, node(2), ""), "ALTER REPLICATION GROUP REMOVE MEMBER 'world-2' AT CONFIGURATION 1841", replyOK},
	{step(plan.StepReplaceMember, node(2), node(3)), "ALTER REPLICATION GROUP REPLACE MEMBER 'world-2' WITH 'world-3' AT CONFIGURATION 1841", replyOK},
	{step(plan.StepTransfer, node(0), node(1)), "ALTER REPLICATION GROUP TRANSFER LEADERSHIP TO 'world-1'", moved},
}

func TestChangeIsSentOnce(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	for _, test := range changes {
		t.Run(string(test.step.Kind), func(t *testing.T) {
			f := start(t, ca, grown())
			ch := prepare(t, c, f, test.step)
			f.set(func() { f.answer = func(net.Conn, string) string { return test.reply } })
			if got := c.Apply(t.Context(), ch); got != (Result{Outcome: Done}) || got.Refusal(test.step) != (plan.Refusal{}) {
				t.Fatalf("%+v", got)
			}
			if ran := f.ran(); !slices.Equal(ran, []string{test.statement}) {
				t.Fatal(ran)
			}
		})
	}
}

func TestEveryRefusal(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	f := start(t, ca, grown())
	s := step(plan.StepRemoveMember, node(2), "")
	ch := prepare(t, c, f, s)
	// ReasonNotLeader also ends a transfer that made another voter the leader, so the caller has to look.
	stale := []Reason{ReasonNotLeader, ReasonStaleTerm, ReasonConfigurationChanged}
	for _, reason := range append([]Reason{ReasonNoQuorum, ReasonMembershipPending, ReasonWouldLoseQuorum, ReasonLearnerBehind, ReasonMemberAlive,
		ReasonNoReplacement, ReasonAmbiguousReplacement, ReasonTransferFailed, ReasonUnknownMember, ReasonInvalidMembership, ReasonLeaderRemoval,
		ReasonEndpointInUse, ReasonGroupFull, ReasonMemberFeature, ReasonFenced, ReasonLogExhausted, "of_a_later_version"}, stale...) {
		f.set(func() {
			f.answer = func(net.Conn, string) string {
				return "-ERR INVALID_ARGUMENT reason=" + string(reason) + " membership change refused\r\n"
			}
		})
		got := c.Apply(t.Context(), ch)
		if got.Outcome != Refused || got.Reason != reason || !strings.Contains(got.Text, "membership change refused") {
			t.Errorf("%s gives %+v", reason, got)
		}
		refusal := got.Refusal(s)
		if known := refusal.Kind == s.Kind && refusal.Member == node(2) && strings.HasPrefix(refusal.Text, string(reason)); known == slices.Contains(stale, reason) {
			t.Errorf("%s tells the planner %+v", reason, refusal)
		}
	}
	for reply, want := range map[string]Reason{
		"-ERR PERMISSION_DENIED reason=permission_denied right=ADMIN table=* denied\r\n": ReasonPermissionDenied,
		"-ERR SYNTAX expected the end of the statement\r\n":                              "syntax",
		"-ERR TIMEOUT reason=timeout applied=false stopped\r\n":                          "timeout",
	} {
		f.set(func() { f.answer = func(net.Conn, string) string { return reply } })
		if got := c.Apply(t.Context(), ch); got.Outcome != Refused || got.Reason != want {
			t.Errorf("%q gives %+v", reply, got)
		}
	}
}

func TestUnknownOutcomes(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	for _, test := range changes {
		for name, reply := range map[string]string{
			"said by the server": outcomeUnknownPrefix + "replication_membership check the committed group membership\r\n",
			"transfer":           outcomeUnknownPrefix + "replication_transfer another member was asked to lead\r\n",
			"lost reply":         "",
			"failed server":      "-ERR INTERNAL reason=internal the disk failed\r\n",
			"another reply":      ":1\r\n",
			"no protocol":        "HTTP/1.1 400 Bad Request\r\n",
		} {
			t.Run(string(test.step.Kind)+"/"+name, func(t *testing.T) {
				f := start(t, ca, grown())
				ch := prepare(t, c, f, test.step)
				f.set(func() { f.answer = func(net.Conn, string) string { return reply } })
				got := c.Apply(t.Context(), ch)
				if got.Outcome != Unknown || got.Text == "" || got.Refusal(test.step) != (plan.Refusal{}) {
					t.Fatalf("%+v", got)
				}
				if ran := f.ran(); !slices.Equal(ran, []string{test.statement}) {
					t.Fatalf("the statement was repeated: %v", ran)
				}
			})
		}
	}
}

func TestServerHangsInsideTheReplyToAChange(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	f := start(t, ca, grown())
	ch := prepare(t, c, f, changes[0].step)
	ctx, cancel := context.WithCancel(t.Context())
	f.set(func() {
		f.answer = func(conn net.Conn, _ string) string {
			_, _ = io.WriteString(conn, "+O")
			cancel()
			<-t.Context().Done()
			return ""
		}
	})
	if got := c.Apply(ctx, ch); got.Outcome != Unknown || len(f.ran()) != 1 {
		t.Fatalf("%+v", got)
	}
}

// Nothing is sent if the server is not the one that the caller has read.
func TestChangeNeedsTheSameSession(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	for name, test := range map[string]struct {
		change func(*fake)
		want   Reason
	}{
		"later term":     {func(f *fake) { f.group = f.group.with("term", number(8)) }, ReasonStaleTerm},
		"follower now":   {func(f *fake) { f.group = f.group.with("role", bulk("follower"), "writes_fenced", flag(true)) }, ReasonNotLeader},
		"new disk":       {func(f *fake) { f.group = f.group.with("identity", bulk(identity(5))) }, ReasonOtherServer},
		"another group":  {func(f *fake) { f.group = f.group.with("group_id", bulk(identity(5))) }, ReasonOtherServer},
		"another member": {func(f *fake) { f.group = follower(1) }, ReasonOtherServer},
		"no group":       {func(f *fake) { f.group = fields{"state", bulk("standalone")} }, ReasonOtherServer},
		"wrong password": {func(f *fake) { f.users = nil }, ReasonNotSent},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, ca, grown())
			ch := prepare(t, c, f, changes[1].step)
			f.set(func() { test.change(f) })
			got := c.Apply(t.Context(), ch)
			if got.Outcome != Refused || got.Reason != test.want || len(f.ran()) != 0 {
				t.Fatalf("%+v after %v", got, f.ran())
			}
			if got.Refusal(changes[1].step) != (plan.Refusal{}) {
				t.Fatal("the planner hears of a refusal that no server gave")
			}
		})
	}
	if got := c.Apply(t.Context(), Change{}); got.Outcome != Refused || got.Reason != ReasonNotSent {
		t.Fatalf("%+v", got)
	}
}

// The connection breaks after the login, and another server is there for the next one. No statement may reach it.
func TestNothingRunsOnAServerThatNobodyChecked(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	stranger := grown().with("identity", bulk(identity(5)), "group_id", bulk(strings.Repeat("7", 32)), "term", number(9))
	for name, test := range map[string]struct {
		// after is the statement after whose reply the connection breaks.
		after string
		run   func(Reading) Result
	}{
		"change": {"AUTH $1", func(r Reading) Result {
			ch, err := r.Change(changes[0].step)
			if err != nil {
				t.Fatal(err)
			}
			return c.Apply(t.Context(), ch)
		}},
		"password":              {"AUTH $1", func(r Reading) Result { return c.SetPassword(t.Context(), r, "admin", passwords.Admin) }},
		"certificate":           {"AUTH $1", func(r Reading) Result { return c.ReloadTLS(t.Context(), r) }},
		"first user":            {"SHOW USERS", func(r Reading) Result { return c.CreateUsers(t.Context(), r, passwords) }},
		"rights of a user":      {createAdmin, func(r Reading) Result { return c.CreateUsers(t.Context(), r, passwords) }},
		"users after a restore": {"SHOW USERS", func(r Reading) Result { return c.ResetUsers(t.Context(), r, passwords) }},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, ca, grown())
			r := c.Read(t.Context(), f.target(0))
			if r.Err != nil {
				t.Fatal(r.Err)
			}
			f.set(func() {
				f.statements, f.answer = nil, func(_ net.Conn, statement string) string {
					if statement == "SHOW USERS" {
						return list(shownOperator)
					}
					return replyOK
				}
				f.replied = func(conn net.Conn, statement string) {
					if statement == test.after {
						_ = conn.Close()
						f.group, f.replied, f.statements = stranger, nil, nil
					}
				}
			})
			got := test.run(r)
			if got.Outcome == Done || got.Outcome == Refused && got.Reason != ReasonNotSent {
				t.Errorf("%+v", got)
			}
			if ran := f.ran(); len(ran) != 0 || f.logins() != 2 {
				t.Errorf("%q ran on another server after %d logins", ran, f.logins())
			}
		})
	}
}

func TestChangeNeedsTheReadingOfTheStep(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	r := c.Read(t.Context(), start(t, ca, grown()).target(0))
	bad := map[string]plan.Step{
		"other leader":        {Kind: plan.StepRemoveMember, Member: node(2), Leader: node(1), Configuration: 1841},
		"other configuration": {Kind: plan.StepRemoveMember, Member: node(2), Leader: node(0), Configuration: 1840},
		"no such member":      step(plan.StepRemoveMember, node(5), ""),
		"vote for a voter":    step(plan.StepAddMember, node(1), ""),
		"voter as successor":  step(plan.StepReplaceMember, node(2), node(1)),
		"learner replaced":    step(plan.StepReplaceMember, node(3), node(3)),
		"learner as leader":   step(plan.StepTransfer, node(0), node(3)),
		"another kind":        step(plan.StepDeletePod, node(2), ""),
	}
	for name, s := range bad {
		if _, err := r.Change(s); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	follows := c.Read(t.Context(), start(t, ca, follower(1)).target(1))
	for _, r := range []Reading{follows, {}} {
		if _, err := r.Change(step(plan.StepRemoveMember, node(2), "")); err == nil {
			t.Error("a reading of no leader was accepted")
		}
	}
}

func TestEffectComparesIdentities(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	sameName := fields{"member_id", bulk(node(2)), "identity", bulk(identity(4)), "endpoint", bulk(endpoint(2))}.encode()
	sameLearner := fields{"member_id", bulk(node(2)), "identity", bulk(identity(4)), "endpoint", bulk(endpoint(2)), "replaces", bulk(identity(2)), "wants_vote", flag(true)}.encode()
	later := func(f fields) fields { return f.with("configuration_index", number(1850)) }
	add, remove, replace, transfer := changes[0].step, changes[1].step, changes[2].step, changes[3].step
	nextLeader := follower(1).with("writes_fenced", flag(false), "role", bulk("leader"), "leader_id", bulk(node(1)), "term", number(8),
		"failures_tolerated", number(1), "joining", list(), "pending_changes", list())
	for name, test := range map[string]struct {
		before fields
		step   plan.Step
		member int
		after  fields
		want   Effect
	}{
		"no change yet":        {grown(), add, 0, grown(), EffectMissing},
		"vote given":           {grown(), add, 0, later(leader().with("voters", list(entry(0), entry(1), entry(2), entry(3)))), EffectMade},
		"vote on its way":      {grown(), add, 0, grown().with("pending_changes", list(pending("add", "proposed", 3, number(1841)))), EffectOpen},
		"learner gone instead": {grown(), add, 0, later(leader()), EffectMissing},
		"removed":              {grown(), remove, 0, later(grown().with("voters", list(entry(0), entry(1)))), EffectMade},
		"removed, seen by the next leader": {grown(), remove, 1,
			later(nextLeader.with("voters", list(entry(0), entry(1)))), EffectMade},
		"removed, and a new server has the name": {grown(), remove, 0, later(grown().with("voters", list(entry(0), entry(1), sameName))), EffectMade},
		"joint":                                  {grown(), remove, 0, grown().with("incoming_voters", list(entry(0), entry(1))), EffectOpen},
		"learner under the name of a voter taken out": {leader().with("learners", list(sameLearner)), remove, 0, later(leader()), EffectMade},
		"learner under the name of a voter still there": {leader().with("learners", list(sameLearner)), remove, 0,
			leader().with("learners", list(sameLearner)), EffectMissing},
		"replaced":                  {grown(), replace, 0, later(leader().with("voters", list(entry(0), entry(1), entry(3)))), EffectMade},
		"old member only removed":   {grown(), replace, 0, later(grown().with("voters", list(entry(0), entry(1)))), EffectMissing},
		"replaced by another one":   {grown(), replace, 0, later(grown().with("voters", list(entry(0), entry(1), sameName))), EffectMissing},
		"new leader":                {grown(), transfer, 1, nextLeader, EffectMade},
		"new leader with no quorum": {grown(), transfer, 1, nextLeader.with("writes_fenced", flag(true)), EffectOpen},
		"old leader still":          {grown(), transfer, 0, grown(), EffectMissing},
		"a member that follows":     {grown(), transfer, 1, follower(1), EffectOpen},
		"an older leader":           {grown(), remove, 0, grown().with("term", number(6)), EffectOpen},
		"an older list":             {grown(), remove, 0, grown().with("configuration_index", number(1800)), EffectOpen},
		"another group":             {grown(), remove, 0, grown().with("group_id", bulk(identity(5))), EffectOpen},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, ca, test.before)
			ch := prepare(t, c, f, test.step)
			// The reply gets lost, so only the next reading can tell.
			f.set(func() { f.answer = func(net.Conn, string) string { return "" } })
			if got := c.Apply(t.Context(), ch); got.Outcome != Unknown {
				t.Fatalf("%+v", got)
			}
			f.set(func() { f.answer, f.group = nil, test.after })
			r := c.Read(t.Context(), f.target(test.member))
			if r.Err != nil {
				t.Fatal(r.Err)
			}
			if got := ch.Effect(r); got != test.want {
				t.Fatalf("got %s, want %s", got, test.want)
			}
		})
	}
	if got := (Change{}).Effect(Reading{}); got != EffectOpen {
		t.Fatal(got)
	}
}
