package plan

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

var noon = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

const group = "0123456789abcdef0123456789abcdef"

// scene is an observation that a test case changes.
type scene struct {
	want Desired
	seen Observed
	// fixed keeps the number that the leader tolerates as it is.
	fixed bool
}

func wanted(members int) Desired {
	return Desired{Group: "world", Members: members, Image: "v1", Release: Release{2, 0, 0}, Revision: "r1",
		Soak: 10 * minute, StorageSize: 10}
}

func empty(members int) *scene {
	return &scene{want: wanted(members), seen: Observed{Now: noon, Lease: true, Direct: true, Members: map[string]Member{}}}
}

func node(n int) string { return fmt.Sprintf("world-%d", n) }

// whole is a settled group with the voters 0 to n-1, and 0 leads.
func whole(n int) *scene {
	s := empty(n)
	s.seen.Shared, s.seen.Users, s.seen.Services = true, true, true
	s.seen.Record = Record{GroupID: group, Configuration: 5, LogVersion: 1, Release: Release{2, 0, 0}, NextMember: n, Members: map[string]MemberRecord{}}
	if n > 1 {
		s.seen.Budget = n - 1
	}
	if n < 3 {
		s.seen.Budget = n - n%2
	}
	var voters []Peer
	for i := range n {
		voters = append(voters, Peer{node(i), "id-" + node(i)})
	}
	for i := range n {
		s.add(node(i))
		s.seen.Record.Members[node(i)] = MemberRecord{ClaimUID: "claim-" + node(i), Identity: "id-" + node(i), Listed: true, Voter: true}
	}
	s.elect(node(0), 3, voters)
	return s
}

// add makes the objects of one member.
func (s *scene) add(name string) {
	start := Start{GroupID: group, Peers: []string{node(0), node(1), node(2)}}
	s.seen.Members[name] = Member{
		Claim: &Claim{UID: "claim-" + name, Size: 10, Labels: Labels{GroupID: group, Identity: "id-" + name, NextMember: s.seen.Record.NextMember}},
		Set:   &Set{Template: Template{Image: "v1", Revision: "r1", Start: start}},
		Pod: &Pod{UID: "pod-" + name, Template: Template{Image: "v1", Revision: "r1", Start: start}, Process: ProcessRunning,
			Started: true, Ready: true, ReadySince: noon.Add(-time.Hour), ProgressAt: noon.Add(-time.Hour)},
	}
}

// elect gives every voter the answer that it follows the leader.
func (s *scene) elect(leader string, term uint64, voters []Peer, learners ...Peer) {
	for _, p := range append(slices.Clone(voters), learners...) {
		m, ok := s.seen.Members[p.Name]
		if !ok {
			continue
		}
		m.Server = &Server{State: ServerMember, GroupID: group, Identity: p.Identity, Term: term, Leader: leader, Fenced: true,
			Configuration: 5, Voters: voters, Learners: learners, Release: Release{2, 0, 0}, EntryVersion: 1, LogVersion: 1}
		if p.Name == leader {
			m.Server.Leads, m.Server.Fenced = true, false
			for _, o := range append(slices.Clone(voters), learners...) {
				if o.Name != leader {
					m.Server.Progress = append(m.Server.Progress, Progress{Name: o.Name, Identity: o.Identity, Connected: true, Matched: 100, Lag: 1})
				}
			}
		}
		s.seen.Members[p.Name] = m
	}
}

// count fills in failures_tolerated as each leader counts it.
func (s *scene) count() {
	if s.fixed {
		return
	}
	for name, m := range s.seen.Members {
		if m.Server == nil || !m.Server.Leads {
			continue
		}
		n := 0
		for _, v := range m.Server.Voters {
			if v.Name == name {
				n++
			}
			for _, o := range m.Server.Progress {
				if o == (Progress{Name: v.Name, Identity: v.Identity, Connected: true, Matched: o.Matched, Lag: o.Lag}) && o.Matched > 0 && o.Lag <= maxLag {
					n++
				}
			}
		}
		m.Server.Tolerated = max(0, n-majority(len(m.Server.Voters)))
	}
}

// stopped is a container that waits for its next start.
func (s *scene) stopped(name string) {
	s.away(name)
	s.member(name, func(m *Member) {
		m.Pod.Process, m.Pod.Started, m.Pod.ProgressAt = ProcessStopped, false, noon
	})
}

// broken is a pod that never was ready and has not moved for long.
func (s *scene) broken(name string) {
	s.stopped(name)
	s.member(name, func(m *Member) { m.Pod.ReadySince, m.Pod.ProgressAt = time.Time{}, noon.Add(-time.Hour) })
}

// soaked notes that the operator saw updated pods at a time.
func (s *scene) soaked(at time.Time, names ...string) {
	u := &Update{From: "v1", To: s.want.Image, Reads: 1, Soak: map[string]Soak{}}
	for _, name := range names {
		p := s.seen.Members[name].Pod
		u.Soak[name] = Soak{PodUID: p.UID, ReadySince: p.ReadySince, SeenAt: at}
	}
	s.seen.Record.Update = u
}

// former adds the old volume of a member that left long ago.
func (s *scene) former(name, identity string) {
	s.seen.Record.Members[name] = MemberRecord{ClaimUID: "claim-" + name, Listed: true}
	s.seen.Record.NextMember = 4
	s.seen.Members[name] = Member{Claim: &Claim{UID: "claim-" + name,
		Labels: Labels{GroupID: group, Identity: identity, RetiredAt: noon.Add(-8 * 24 * time.Hour)}}}
	for i := range 3 {
		s.seen.Members[node(i)].Claim.Labels.NextMember = 4
	}
}

// adopted is the record right after the resource was made again.
func (s *scene) adopted() {
	members := map[string]MemberRecord{}
	for name, m := range s.seen.Record.Members {
		members[name] = MemberRecord{ClaimUID: m.ClaimUID}
	}
	s.seen.Record = Record{GroupID: group, NextMember: s.seen.Record.NextMember, Members: members}
}

// changes is what the leader reports as on its way.
func (s *scene) changes(changes ...Change) { s.seen.Members["world-0"].Server.Changes = changes }

// silence is a kubelet that does not report, while the server works.
func (s *scene) silence(name string) {
	s.member(name, func(m *Member) { m.Pod.Process, m.Pod.Ready = ProcessUnknown, false })
}

// bare takes everything but the claim away.
func (s *scene) bare() {
	for name := range s.seen.Members {
		s.member(name, func(m *Member) { m.Set, m.Pod, m.Server = nil, nil, nil })
	}
}

func (s *scene) peers(names ...string) []Peer {

	var out []Peer
	for _, name := range names {
		out = append(out, Peer{name, "id-" + name})
	}
	return out
}

// away takes a member out of the leader's sight.
func (s *scene) away(name string) {
	m := s.seen.Members[name]
	m.Server = nil
	if m.Pod != nil {
		pod := *m.Pod
		pod.Process, pod.Ready = ProcessUnknown, false
		m.Pod = &pod
	}
	s.seen.Members[name] = m
	for _, o := range s.seen.Members {
		if o.Server != nil {
			for i := range o.Server.Progress {
				if o.Server.Progress[i].Name == name {
					o.Server.Progress[i].Connected = false
				}
			}
		}
	}
}

func (s *scene) member(name string, change func(*Member)) {
	m := s.seen.Members[name]
	if m.Claim != nil {
		c := *m.Claim
		m.Claim = &c
	}
	if m.Set != nil {
		c := *m.Set
		m.Set = &c
	}
	if m.Pod != nil {
		c := *m.Pod
		m.Pod = &c
	}
	change(&m)
	s.seen.Members[name] = m
}

func (s *scene) work(op Operation) {
	op.Since = noon.Add(-minute)
	s.seen.Record.Operation = &op
	s.seen.Budget = len(s.seen.Record.Members)
}

func (s *scene) image(name, revision string, release Release) {
	s.want.Image, s.want.Revision, s.want.Release = name, revision, release
}

// updated puts members on the wanted settings.
func (s *scene) updated(names ...string) {
	for _, name := range names {
		s.member(name, func(m *Member) {
			m.Set.Template.Image, m.Set.Template.Revision = s.want.Image, s.want.Revision
			m.Pod.Template = m.Set.Template
		})
	}
}

// joined adds world-n as a learner that has caught up.
func (s *scene) joined(name string, voters int) {
	s.add(name)
	s.seen.Record.Members[name] = MemberRecord{ClaimUID: "claim-" + name, Identity: "id-" + name, Listed: true}
	s.seen.Record.NextMember++
	var names []string
	for i := range voters {
		names = append(names, node(i))
	}
	s.elect(node(0), 3, s.peers(names...), s.peers(name)...)
	for n := range s.seen.Members {
		s.member(n, func(m *Member) { m.Claim.Labels.NextMember = s.seen.Record.NextMember })
	}
}

// founding is a group of three before the first server has answered.
func founding(claims, sets bool) *scene {
	s := empty(3)
	s.seen.Shared = true
	s.seen.Record = Record{NextMember: 3, Members: map[string]MemberRecord{},
		Bootstrap: &Bootstrap{Mode: BootstrapCreate, Founder: "world-0", Members: []string{"world-0", "world-1", "world-2"}}}
	for i := range 3 {
		name := node(i)
		s.seen.Record.Members[name] = MemberRecord{}
		if !claims {
			continue
		}
		s.seen.Record.Members[name] = MemberRecord{ClaimUID: "claim-" + name}
		m := Member{Claim: &Claim{UID: "claim-" + name, Size: 10}}
		if sets {
			t := Template{Image: "v1", Revision: "r1", Start: Start{Create: i == 0, Peers: []string{"world-0", "world-1", "world-2"}}}
			m.Set = &Set{Template: t}
			m.Pod = &Pod{UID: "pod-" + name, Template: t, Process: ProcessRunning, ProgressAt: noon}
			m.Server = &Server{State: ServerWaiting}
		}
		s.seen.Members[name] = m
	}
	return s
}

type expect struct {
	kind   StepKind
	member string
	to     string
	reason Reason
	decide bool
	stall  bool
	also   func(*testing.T, Decision)
}

// TestRows has the cases of each row of the design.
func TestRows(t *testing.T) {
	record := func(check func(Record) bool) func(*testing.T, Decision) {
		return func(t *testing.T, d Decision) {
			if d.Step.Record == nil || !check(*d.Step.Record) {
				t.Errorf("wrong record: %+v", d.Step.Record)
			}
		}
	}
	operation := func(kind OperationKind, target, successor string) func(*testing.T, Decision) {
		return record(func(r Record) bool {
			op := r.Operation
			return op != nil && op.Kind == kind && op.Target == target && op.Successor == successor && op.Since.Equal(noon)
		})
	}
	cleared := record(func(r Record) bool { return r.Operation == nil })
	flag := func(create bool) func(*testing.T, Decision) {
		return func(t *testing.T, d Decision) {
			if d.Step.Template == nil || d.Step.Template.Start.Create != create {
				t.Errorf("wrong create flag in %+v", d.Step.Template)
			}
		}
	}
	upgrade := func(s *scene) { s.image("v2", "r2", Release{2, 1, 0}) }

	rows := []struct {
		row, name string
		scene     *scene
		change    func(*scene)
		want      expect
	}{
		{"Create", "the plan comes first", empty(3), nil, expect{kind: StepWriteRecord, also: record(func(r Record) bool {
			return r.NextMember == 3 && r.Bootstrap.Mode == BootstrapCreate && r.Bootstrap.Founder == "world-0" && len(r.Bootstrap.Members) == 3
		})}},
		{"Create", "then the secrets", founding(false, false), func(s *scene) { s.seen.Shared = false }, expect{kind: StepApplyShared}},
		{"Create", "then the claims", founding(false, false), nil, expect{kind: StepCreateClaim, member: "world-0"}},
		{"Create", "their UIDs before any set", founding(true, false), func(s *scene) {
			s.seen.Record.Members = map[string]MemberRecord{}
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Members["world-2"].ClaimUID == "claim-world-2" })}},
		{"Create", "the others start first, without the create flag", founding(true, false), nil, expect{kind: StepApplySet, member: "world-1", also: flag(false)}},
		{"Create", "the founder gets it when they have answered", founding(true, true), func(s *scene) {
			s.member("world-0", func(m *Member) { m.Set, m.Pod, m.Server = nil, nil, nil })
		}, expect{kind: StepApplySet, member: "world-0", also: flag(true)}},
		{"Create", "not while one is silent", founding(true, true), func(s *scene) {
			s.member("world-0", func(m *Member) { m.Set, m.Pod, m.Server = nil, nil, nil })
			s.member("world-2", func(m *Member) { m.Server = nil })
		}, expect{kind: StepWait, reason: ReasonStarting}},
		{"Create", "wait for the first answer", founding(true, true), nil, expect{kind: StepWait, reason: ReasonStarting}},
		{"Create", "the founder has another claim, so the others are asked", founding(true, false), func(s *scene) {
			s.member("world-0", func(m *Member) { m.Claim.UID = "other" })
		}, expect{kind: StepApplySet, member: "world-1", also: flag(false)}},
		{"Create", "the founder is lost and nobody knows a group", founding(true, true), func(s *scene) {
			s.member("world-0", func(m *Member) { m.Claim.UID = "other" })
		}, expect{kind: StepWait, reason: ReasonFounderLost, decide: true}},
		{"Create", "a claim already has a group", founding(true, false), func(s *scene) {
			s.member("world-1", func(m *Member) { m.Claim.Labels.GroupID = group })
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.GroupID == group })}},
		{"Create", "note the group ID", founding(true, true), func(s *scene) {
			s.member("world-0", func(m *Member) { m.Server = &Server{State: ServerMember, GroupID: group} })
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.GroupID == group && r.Bootstrap != nil })}},
		{"Create", "take the create flag away", founding(true, true), func(s *scene) { s.seen.Record.GroupID = group },
			expect{kind: StepApplySet, member: "world-0", also: flag(false)}},
		{"Create", "ask for the votes", whole(3), func(s *scene) {
			s.seen.Budget = 1
			s.elect("world-0", 3, s.peers("world-0"), s.peers("world-1", "world-2")...)
			s.seen.Budget = 0
			s.seen.Record.Bootstrap = &Bootstrap{Mode: BootstrapCreate, Founder: "world-0", Members: []string{"world-0", "world-1", "world-2"}}
			for _, name := range []string{"world-1", "world-2"} {
				m := s.seen.Record.Members[name]
				m.Voter = false
				s.seen.Record.Members[name] = m
			}
		}, expect{kind: StepAddMember, member: "world-1"}},
		{"Create", "then the users", whole(3), func(s *scene) { s.seen.Users = false }, expect{kind: StepCreateUsers}},
		{"Create", "then the Services", whole(3), func(s *scene) { s.seen.Services = false }, expect{kind: StepOpenServices}},

		{"Resource created again", "find the group on the claims", whole(3), func(s *scene) { s.seen.Record = Record{} },
			expect{kind: StepWriteRecord, also: record(func(r Record) bool {
				return r.GroupID == group && r.Bootstrap == nil && r.NextMember == 3 && r.Members["world-1"].ClaimUID == "claim-world-1"
			})}},
		{"Resource created again", "start without the create flag", whole(3), func(s *scene) {
			for i := range 3 {
				s.member(node(i), func(m *Member) { m.Set, m.Pod, m.Server = nil, nil, nil })
			}
		}, expect{kind: StepApplySet, member: "world-0", also: flag(false)}},
		{"Resource created again", "claims without a group ID", founding(true, false), func(s *scene) { s.seen.Record = Record{} },
			expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Bootstrap.Mode == BootstrapAdopt })}},
		{"Resource created again", "these start without the flag too", founding(true, false), func(s *scene) {
			s.seen.Record.Bootstrap.Mode = BootstrapAdopt
		}, expect{kind: StepApplySet, member: "world-0", also: flag(false)}},
		{"Resource created again", "nobody has a group", founding(true, true), func(s *scene) {
			s.seen.Record.Bootstrap.Mode = BootstrapAdopt
			s.member("world-0", func(m *Member) {
				m.Set.Template.Start.Create = false
				m.Pod.Template.Start.Create = false
			})
		}, expect{kind: StepWait, reason: ReasonNoGroup, decide: true}},
		{"Resource created again", "a retired member keeps its number", whole(3), func(s *scene) {
			s.seen.Record = Record{}
			s.seen.Members["world-1"] = Member{Claim: s.seen.Members["world-1"].Claim}
			s.member("world-1", func(m *Member) { m.Claim.Labels.RetiredAt, m.Claim.Labels.NextMember = noon, 8 })
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.NextMember == 8 && r.Members["world-1"].ClaimUID == "claim-world-1" })}},

		{"Grow", "reserve the name first", whole(3), func(s *scene) { s.want.Members = 5 },
			expect{kind: StepWriteRecord, also: func(t *testing.T, d Decision) {
				operation(OperationGrow, "world-3", "")(t, d)
				record(func(r Record) bool { return r.NextMember == 4 })(t, d)
			}}},
		{"Grow", "then the claim", whole(3), func(s *scene) {
			s.want.Members = 5
			s.work(Operation{Kind: OperationGrow, Target: "world-3"})
			s.seen.Record.NextMember = 4
		}, expect{kind: StepCreateClaim, member: "world-3"}},
		{"Grow", "a voter ends it", whole(3), func(s *scene) {
			s.want.Members = 5
			s.work(Operation{Kind: OperationGrow, Target: "world-2"})
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Grow", "a name is not used again", whole(3), func(s *scene) {
			s.want.Members = 5
			s.seen.Record.NextMember = 9
		}, expect{kind: StepWriteRecord, also: operation(OperationGrow, "world-9", "")}},

		{"Grow", "a member that left is no candidate", whole(3), func(s *scene) {
			s.want.Members = 5
			s.joined("world-3", 3)
			s.member("world-3", func(m *Member) { m.Claim.Labels.RetiredAt = noon })
		}, expect{kind: StepRemoveMember, member: "world-3"}},
		{"Grow", "a number that a person used is taken", whole(3), func(s *scene) {
			s.want.Members = 5
			s.elect("world-0", 3, s.peers("world-0", "world-1", "world-2", "world-7"))
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.NextMember == 8 && r.Members["world-7"].Voter })}},

		{"Shrink", "the highest number leaves", whole(5), func(s *scene) { s.want.Members = 3 },
			expect{kind: StepWriteRecord, also: operation(OperationShrink, "world-4", "")}},
		{"Shrink", "one that is down leaves first", whole(5), func(s *scene) {
			s.want.Members = 3
			s.away("world-1")
		}, expect{kind: StepWriteRecord, also: operation(OperationShrink, "world-1", "")}},
		{"Shrink", "a leader hands over", whole(5), func(s *scene) {
			s.want.Members = 3
			s.work(Operation{Kind: OperationShrink, Target: "world-0"})
		}, expect{kind: StepTransfer, member: "world-0", to: "world-1"}},
		{"Shrink", "remove", whole(5), func(s *scene) {
			s.want.Members = 3
			s.work(Operation{Kind: OperationShrink, Target: "world-4"})
		}, expect{kind: StepRemoveMember, member: "world-4", also: func(t *testing.T, d Decision) {
			if d.Step.Leader != "world-0" || d.Step.Configuration != 5 {
				t.Errorf("the statement does not say what it was decided on: %+v", d.Step)
			}
		}}},
		{"Shrink", "an unlisted member stops", whole(4), func(s *scene) {
			s.want.Members = 3
			s.elect("world-0", 3, s.peers("world-0", "world-1", "world-2"))
			m := s.seen.Record.Members["world-3"]
			m.Voter = false
			s.seen.Record.Members["world-3"] = m
			s.work(Operation{Kind: OperationShrink, Target: "world-3"})
			s.seen.Budget = 3
			s.member("world-3", func(m *Member) { m.Server, m.Claim.Labels.RetiredAt = nil, noon })
		}, expect{kind: StepStopSet, member: "world-3"}},
		{"Shrink", "one voter lags and the rest is still a majority", whole(4), func(s *scene) {
			s.want.Members = 3
			s.seen.Members["world-1"].Server.Term = 2
			s.seen.Budget = 4
		}, expect{kind: StepWriteRecord, also: operation(OperationShrink, "world-3", "")}},
		{"Shrink", "a voter that lags leaves if the group needs the others", whole(5), func(s *scene) {
			s.want.Members = 3
			s.seen.Members["world-1"].Server.Term, s.seen.Members["world-2"].Server.Term = 2, 2
			s.seen.Budget = 5
		}, expect{kind: StepWriteRecord, also: operation(OperationShrink, "world-2", "")}},

		{"Replace a lost member", "the claim is missing", whole(3), func(s *scene) {
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-1", "world-3")}},
		{"Replace a lost member", "the claim is lost", whole(3), func(s *scene) {
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim.Lost = true })
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-1", "world-3")}},
		{"Replace a lost member", "a volume of somebody else has the name", whole(3), func(s *scene) {
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim.UID = "other" })
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-1", "world-3")}},
		{"Replace a lost member", "the successor joins as learner", whole(3), func(s *scene) {
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Record.NextMember = 4
			s.seen.Record.Members["world-3"] = MemberRecord{ClaimUID: "claim-world-3"}
			s.seen.Members["world-3"] = Member{Claim: &Claim{UID: "claim-world-3"}}
			s.seen.Budget = 3
		}, expect{kind: StepApplySet, member: "world-3", also: func(t *testing.T, d Decision) {
			if s := d.Step.Template.Start; !s.Learner || s.Create || s.GroupID != group {
				t.Errorf("wrong start flags %+v", s)
			}
		}}},
		{"Replace a lost member", "swap in one step", whole(3), func(s *scene) {
			s.joined("world-3", 3)
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim, m.Set.Stopped = nil, true })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Budget = 3
		}, expect{kind: StepReplaceMember, member: "world-1", to: "world-3"}},
		{"Replace a lost member", "not while the others lag", whole(5), func(s *scene) {
			s.joined("world-5", 5)
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			for _, i := range []int{1, 2, 3} {
				s.seen.Members["world-0"].Server.Progress[i].Lag = maxLag + 1
			}
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-5"})
			s.seen.Budget = 5
		}, expect{kind: StepWait, reason: ReasonQuorumAtRisk}},
		{"Replace a lost member", "an empty server stops first, or it joins again", whole(3), func(s *scene) {
			s.joined("world-3", 3)
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Replace, m.Server = true, &Server{State: ServerWaiting} })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Budget = 3
		}, expect{kind: StepStopSet, member: "world-1"}},
		{"Replace a lost member", "another successor if this one is lost too", whole(3), func(s *scene) {
			s.joined("world-3", 3)
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.member("world-3", func(m *Member) { m.Claim.Lost = true })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-1", "world-4")}},
		{"Replace a lost member", "the only member votes together with its successor", whole(1), func(s *scene) {
			s.joined("world-3", 1)
			s.seen.Record.NextMember = 4
			s.member("world-0", func(m *Member) { m.Replace = true })
			s.work(Operation{Kind: OperationReplace, Target: "world-0", Successor: "world-3"})
			s.seen.Budget = 0
		}, expect{kind: StepAddMember, member: "world-3"}},

		{"Node is dead", "only a report", whole(3), func(s *scene) {
			s.away("world-1")
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonMemberAway, also: func(t *testing.T, d Decision) {
			if len(d.Warnings) != 1 || d.Warnings[0].Reason != ReasonNodeUnknown || d.Warnings[0].Member != "world-1" {
				t.Errorf("wrong warnings %+v", d.Warnings)
			}
		}}},
		{"Node is dead", "a person asks", whole(3), func(s *scene) {
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Replace = true })
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-1", "world-3")}},

		{"All volumes of a group lost", "nothing is created", whole(3), func(s *scene) { s.seen.Members = map[string]Member{} },
			expect{kind: StepWait, reason: ReasonMajorityLost, decide: true}},
		{"All volumes of a group lost", "two of three", whole(3), func(s *scene) {
			for i := range 3 {
				s.away(node(i))
			}
			s.member("world-0", func(m *Member) { m.Claim = nil })
			s.member("world-1", func(m *Member) { m.Claim.Lost = true })
		}, expect{kind: StepWait, reason: ReasonMajorityLost, decide: true}},

		{"Upgrade, configuration", "followers first", whole(3), upgrade,
			expect{kind: StepWriteRecord, also: func(t *testing.T, d Decision) {
				operation(OperationRestart, "world-2", "")(t, d)
				record(func(r Record) bool { return r.Update.From == "v1" && r.Update.To == "v2" && r.Update.Reads == 1 })(t, d)
			}}},
		{"Upgrade, configuration", "the budget is full before the stop", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.seen.Budget = 2
		}, expect{kind: StepSetBudget}},
		{"Upgrade, configuration", "write the template", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
		}, expect{kind: StepApplySet, member: "world-2"}},
		{"Upgrade, configuration", "delete the pod", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.member("world-2", func(m *Member) { m.Set.Template.Image, m.Set.Template.Revision = "v2", "r2" })
		}, expect{kind: StepDeletePod, member: "world-2"}},
		{"Upgrade, configuration", "not while another voter is away", whole(3), func(s *scene) {
			upgrade(s)
			s.away("world-1")
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonQuorumAtRisk}},
		{"Upgrade, configuration", "not with a volume that is being deleted", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.member("world-2", func(m *Member) { m.Claim.Deleting = true })
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Upgrade, configuration", "the pause begins when the operator sees the pods", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool {
			n := r.Update.Soak["world-1"]
			return r.Operation == nil && len(r.Update.Soak) == 2 && n.PodUID == "pod-world-1" && n.SeenAt.Equal(noon)
		})}},
		{"Upgrade, configuration", "soak before the last", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
			s.soaked(noon.Add(-9*minute), "world-1", "world-2")
		}, expect{kind: StepWait, reason: ReasonSoak}},
		{"Upgrade, configuration", "an updated pod that starts again begins the pause anew", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
			s.soaked(noon.Add(-time.Hour), "world-1", "world-2")
			s.seen.Members["world-1"].Pod.UID = "pod-new"
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool {
			return r.Operation == nil && r.Update.Soak["world-1"].SeenAt.Equal(noon) && r.Update.Soak["world-2"].SeenAt.Equal(noon.Add(-time.Hour))
		})}},
		{"Upgrade, configuration", "also when the restart of the last has begun", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
			s.soaked(noon.Add(-time.Hour), "world-1", "world-2")
			s.seen.Members["world-1"].Pod.ReadySince = noon.Add(-minute)
			s.work(Operation{Kind: OperationRestart, Target: "world-0"})
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Upgrade, configuration", "the clock of a node does not matter", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
			s.seen.Members["world-1"].Pod.ReadySince = noon.Add(400 * 24 * time.Hour)
			s.seen.Members["world-2"].Pod.ReadySince = noon.Add(-11 * minute)
			s.soaked(noon.Add(-10*minute), "world-1", "world-2")
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-0", "")}},
		{"Upgrade, configuration", "the leader goes last", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
			s.soaked(noon.Add(-time.Hour), "world-1", "world-2")
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-0", "")}},
		{"Upgrade, configuration", "the leader hands over", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
			s.work(Operation{Kind: OperationRestart, Target: "world-0"})
			s.seen.Members["world-0"].Server.Progress[0].Lag = maxLag + 1
			s.seen.Members["world-1"].Pod.Ready = false
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Upgrade, configuration", "only a healthy voter takes over", whole(5), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2", "world-3", "world-4")
			s.soaked(noon.Add(-time.Hour), "world-1", "world-2", "world-3", "world-4")
			s.work(Operation{Kind: OperationRestart, Target: "world-0"})
			s.seen.Members["world-0"].Server.Progress[0].Lag = maxLag + 1
		}, expect{kind: StepTransfer, member: "world-0", to: "world-2"}},
		{"Upgrade, configuration", "the only member just restarts", whole(1), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-0"})
			s.seen.Budget = 0
		}, expect{kind: StepApplySet, member: "world-0"}},
		{"Upgrade, configuration", "a difference in the peers restarts nobody", whole(3), func(s *scene) {
			s.member("world-1", func(m *Member) { m.Set.Template.Start.Peers = []string{"world-1", "world-7"} })
		}, expect{kind: StepNone, reason: ReasonSettled}},

		{"Rollback", "the broken member goes first", whole(3), func(s *scene) {
			s.image("v2", "r2", Release{2, 1, 0})
			s.updated("world-1")
			s.stopped("world-1")
			s.image("v1", "r3", Release{2, 0, 0})
			s.seen.Record.Update = &Update{From: "v1", To: "v2", Reads: 1}
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-1", "")}},
		{"Rollback", "possible while the log has nothing new", whole(3), func(s *scene) {
			s.image("v2", "r2", Release{2, 1, 0})
			s.updated("world-0", "world-1", "world-2")
			s.image("v1", "r3", Release{2, 0, 0})
			s.seen.Record.Update = &Update{From: "v1", To: "v2", Reads: 1}
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-2", "")}},
		{"Rollback", "refused after that", whole(3), func(s *scene) {
			s.image("v2", "r2", Release{2, 1, 0})
			s.updated("world-0", "world-1", "world-2")
			s.image("v1", "r3", Release{2, 0, 0})
			s.seen.Record.Update = &Update{From: "v1", To: "v2", Reads: 1}
			s.seen.Record.LogVersion = 2
		}, expect{kind: StepWait, reason: ReasonRollbackRefused, decide: true}},
		{"Rollback", "refused for a feature that the old image does not know", whole(3), func(s *scene) {
			s.image("v2", "r2", Release{2, 1, 0})
			s.updated("world-0", "world-1", "world-2")
			s.image("v1", "r3", Release{2, 0, 0})
			s.seen.Record.Update = &Update{From: "v1", To: "v2", Reads: 1, Knows: 127}
			s.seen.Record.LogFeatures = 255
		}, expect{kind: StepWait, reason: ReasonRollbackRefused, decide: true}},
		{"Rollback", "refused although a voter runs the old image", whole(3), func(s *scene) {
			// The log got a feature while that voter was stopped, so it cannot start again.
			s.image("v2", "r2", Release{2, 1, 0})
			s.updated("world-0", "world-1")
			s.image("v1", "r1", Release{2, 0, 0})
			s.seen.Record.Update = &Update{From: "v1", To: "v2", Reads: 1, Knows: 1}
			s.seen.Record.LogFeatures = 3
			s.seen.Members["world-2"].Server.KnownFeatures = 1
		}, expect{kind: StepWait, reason: ReasonRollbackRefused, decide: true}},
		{"Rollback", "no pause before the last member", whole(3), func(s *scene) {
			s.image("v2", "r2", Release{2, 1, 0})
			s.updated("world-0")
			s.image("v1", "r1", Release{2, 0, 0})
			s.seen.Record.Update = &Update{From: "v1", To: "v2", Reads: 1}
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-0", "")}},
		{"Rollback", "an older version that nobody ran", whole(3), func(s *scene) { s.image("v0", "r0", Release{1, 9, 0}) },
			expect{kind: StepWait, reason: ReasonDowngradeRefused, decide: true}},

		{"Failed upgrade", "stop after half an hour", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-2")
			s.away("world-2")
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.seen.Record.Operation.Since = noon.Add(-time.Hour)
		}, expect{kind: StepWait, reason: ReasonStalled, stall: true}},
		{"Failed upgrade", "not while its phase moves", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-2")
			s.away("world-2")
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.seen.Record.Operation.Since = noon.Add(-time.Hour)
			s.seen.Members["world-2"].Pod.ProgressAt = noon.Add(-minute)
		}, expect{kind: StepWait, reason: ReasonStarting}},
		{"Failed upgrade", "another image starts from the present state", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-2")
			s.stopped("world-2")
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.image("v3", "r3", Release{2, 1, 1})
		}, expect{kind: StepApplySet, member: "world-2"}},

		{"Failed upgrade", "a silent member may still vote", whole(3), func(s *scene) {
			upgrade(s)
			for i := range 3 {
				s.away(node(i))
			}
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Failed upgrade", "without a leader a stopped container keeps its image", whole(3), func(s *scene) {
			upgrade(s)
			for i := range 3 {
				s.stopped(node(i))
			}
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Failed upgrade", "a bad image does not spread when the leader is lost", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-2")
			s.broken("world-2")
			s.stopped("world-1")
			s.member("world-1", func(m *Member) { m.Pod.ProgressAt = noon.Add(-time.Hour) })
			s.elect("world-0", 3, s.peers("world-0", "world-1", "world-2"))
			s.away("world-1")
			s.away("world-2")
			s.member("world-1", func(m *Member) { m.Pod.Process = ProcessStopped })
			s.member("world-2", func(m *Member) { m.Pod.Process = ProcessStopped })
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Failed upgrade", "without a leader the noted target changes", whole(3), func(s *scene) {
			upgrade(s)
			for i := range 3 {
				s.stopped(node(i))
			}
			s.work(Operation{Kind: OperationRestart, Target: "world-1"})
		}, expect{kind: StepApplySet, member: "world-1"}},
		{"Failed upgrade", "not the only voter that is silent for a moment", whole(1), func(s *scene) {
			upgrade(s)
			s.away("world-0")
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Failed upgrade", "the only voter that is down for good, as an operation", whole(1), func(s *scene) {
			upgrade(s)
			s.stopped("world-0")
			s.seen.Members["world-0"].Pod.ProgressAt = noon.Add(-time.Hour)
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-0", "")}},
		{"Failed upgrade", "and then its settings", whole(1), func(s *scene) {
			upgrade(s)
			s.stopped("world-0")
			s.work(Operation{Kind: OperationRestart, Target: "world-0"})
		}, expect{kind: StepApplySet, member: "world-0"}},
		{"Failed upgrade", "and a member that never worked", whole(3), func(s *scene) {
			upgrade(s)
			for i := range 3 {
				s.stopped(node(i))
			}
			s.broken("world-1")
		}, expect{kind: StepApplySet, member: "world-1"}},
		{"Failed upgrade", "but one after another", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-0")
			for i := range 3 {
				s.broken(node(i))
			}
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Failed upgrade", "a server that hangs is repaired after half an hour", whole(3), func(s *scene) {
			upgrade(s)
			for i := range 3 {
				s.away(node(i))
			}
			s.broken("world-1")
			s.member("world-1", func(m *Member) { m.Pod.Process = ProcessRunning })
		}, expect{kind: StepApplySet, member: "world-1"}},
		{"Failed upgrade", "not while another member follows a leader", whole(3), func(s *scene) {
			upgrade(s)
			s.away("world-0")
			s.broken("world-1")
			s.member("world-1", func(m *Member) { m.Pod.Process = ProcessRunning })
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Failed upgrade", "nobody changes beside an updated member that is down", whole(5), func(s *scene) {
			upgrade(s)
			s.updated("world-4")
			s.stopped("world-4")
			s.seen.Budget = 4
		}, expect{kind: StepWait, reason: ReasonMemberAway}},
		{"Failed upgrade", "a set that is being deleted does not end the restart", whole(5), func(s *scene) {
			upgrade(s)
			s.updated("world-4")
			s.stopped("world-4")
			s.work(Operation{Kind: OperationRestart, Target: "world-4"})
			s.member("world-4", func(m *Member) { m.Set.Deleting = true })
		}, expect{kind: StepWait, reason: ReasonStopping}},
		{"Failed upgrade", "a lost volume ends a restart that stands still", whole(5), func(s *scene) {
			upgrade(s)
			s.updated("world-1")
			s.away("world-1")
			s.work(Operation{Kind: OperationRestart, Target: "world-1"})
			s.seen.Record.Operation.Since = noon.Add(-time.Hour)
			s.member("world-1", func(m *Member) { m.Pod.Deleting = true })
			s.member("world-2", func(m *Member) { m.Claim.Lost = true })
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Failed upgrade", "a new member gets settings that work", whole(5), func(s *scene) {
			upgrade(s)
			s.updated("world-4")
			s.stopped("world-4")
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-5"})
			s.seen.Record.NextMember = 6
			s.seen.Record.Members["world-5"] = MemberRecord{ClaimUID: "claim-world-5"}
			s.seen.Members["world-5"] = Member{Claim: &Claim{UID: "claim-world-5"}}
			s.seen.Budget = 5
		}, expect{kind: StepApplySet, member: "world-5", also: func(t *testing.T, d Decision) {
			if d.Step.Template.Image != "v1" || d.Step.Template.Revision != "r1" || d.Step.Like != "world-0" {
				t.Errorf("wrong template %+v like %q", d.Step.Template, d.Step.Like)
			}
		}}},

		// The backup job does the work of the next two rows. A settled group
		// gets no step, whatever its backups are.
		{"Scheduled backup", "no step", whole(3), nil, expect{kind: StepNone, reason: ReasonSettled}},
		{"Retention", "no step", whole(1), nil, expect{kind: StepNone, reason: ReasonSettled}},

		{"Restore into a new group", "the plan says so", empty(3), func(s *scene) { s.want.RestoreFrom = "b" },
			expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Bootstrap.Mode == BootstrapRestore })}},
		{"Restore into a new group", "never over other volumes", whole(3), func(s *scene) {
			s.want.RestoreFrom = "b"
			s.seen.Record = Record{}
		}, expect{kind: StepWait, reason: ReasonVolumesExist, decide: true}},
		{"Restore into a new group", "the job runs before any server", founding(true, false), func(s *scene) {
			s.want.RestoreFrom = "b"
			s.seen.Record.Bootstrap.Mode = BootstrapRestore
		}, expect{kind: StepRunRestore, member: "world-0"}},
		{"Restore into a new group", "wait for the job", founding(true, false), func(s *scene) {
			s.want.RestoreFrom, s.seen.Restore = "b", Job{JobRunning, "claim-world-0", "b"}
			s.seen.Record.Bootstrap.Mode = BootstrapRestore
		}, expect{kind: StepWait, reason: ReasonRestoring}},
		{"Restore into a new group", "the job failed", founding(true, false), func(s *scene) {
			s.want.RestoreFrom, s.seen.Restore = "b", Job{JobFailed, "claim-world-0", "b"}
			s.seen.Record.Bootstrap.Mode = BootstrapRestore
		}, expect{kind: StepWait, reason: ReasonRestoreFailed, decide: true}},
		{"Restore into a new group", "note that it is done", founding(true, false), func(s *scene) {
			s.want.RestoreFrom, s.seen.Restore = "b", Job{JobDone, "claim-world-0", "b"}
			s.seen.Record.Bootstrap.Mode = BootstrapRestore
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Bootstrap.Restored })}},
		{"Restore into a new group", "then create as usual", founding(true, false), func(s *scene) {
			s.want.RestoreFrom = "b"
			s.seen.Record.Bootstrap.Mode, s.seen.Record.Bootstrap.Restored = BootstrapRestore, true
		}, expect{kind: StepApplySet, member: "world-1", also: flag(false)}},

		{"Operator down", "go on with the noted work", whole(3), func(s *scene) {
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"API server down", "no step without a lease", whole(3), func(s *scene) {
			upgrade(s)
			s.seen.Lease = false
		}, expect{kind: StepWait, reason: ReasonNoLease}},
		{"API server down", "no step from a cache", whole(3), func(s *scene) {
			upgrade(s)
			s.seen.Direct = false
		}, expect{kind: StepRefresh}},

		{"Volumes", "a drain that hangs on an unready pod", whole(3), func(s *scene) {
			s.stopped("world-1")
			s.seen.Members["world-1"].Pod.Evict = true
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Operation.PodUID == "pod-world-1" })}},
		{"Volumes", "a pod that has to start again", whole(3), func(s *scene) {
			s.seen.Members["world-1"].Pod.Renew = true
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Operation.PodUID == "pod-world-1" })}},
		{"Volumes", "a member that is down for the cause of its restart", whole(3), func(s *scene) {
			s.stopped("world-1")
			s.seen.Members["world-1"].Pod.Renew = true
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Operation != nil && r.Operation.PodUID == "pod-world-1" })}},
		{"Volumes", "a larger size while a restart waits", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-2")
			s.stopped("world-2")
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.want.StorageSize = 20
		}, expect{kind: StepResizeClaim, member: "world-0"}},
		{"Volumes", "a quota stands against the size", whole(3), func(s *scene) {
			upgrade(s)
			s.want.StorageSize = 20
			for i := range 3 {
				s.seen.Members[node(i)].Claim.Refused = "exceeded quota"
			}
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-2", "")}},
		{"Volumes", "a successor gets the size that the quota allows", whole(3), func(s *scene) {
			s.want.StorageSize = 20
			for i := range 3 {
				s.seen.Members[node(i)].Claim.Refused = "exceeded quota"
			}
			s.member("world-1", func(m *Member) { m.Replace = true })
			s.seen.Record.NextMember = 4
			s.seen.Record.Members["world-3"] = MemberRecord{}
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Budget = 3
		}, expect{kind: StepCreateClaim, member: "world-3", also: func(t *testing.T, d Decision) {
			if d.Step.Claim.Size != 10 {
				t.Errorf("size %d", d.Step.Claim.Size)
			}
		}}},
		{"Volumes", "raise the size", whole(3), func(s *scene) { s.want.StorageSize = 20 },
			expect{kind: StepResizeClaim, member: "world-0"}},
		{"Volumes", "the storage cannot grow", whole(1), func(s *scene) {
			s.want.StorageSize = 20
			s.seen.Members["world-0"].Claim.Fixed = true
		}, expect{kind: StepNone, reason: ReasonSettled, also: func(t *testing.T, d Decision) {
			if len(d.Warnings) != 1 || d.Warnings[0].Reason != ReasonVolumeFixed {
				t.Errorf("wrong warnings %+v", d.Warnings)
			}
		}}},
		{"Volumes", "another class needs new members", whole(3), func(s *scene) { s.want.StorageClass = "fast" },
			expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-0", "world-3")}},
		{"Volumes", "a former member keeps its volume for seven days", whole(3), func(s *scene) {
			s.seen.Record.Members["world-3"] = MemberRecord{ClaimUID: "claim-world-3", Listed: true}
			s.seen.Record.NextMember = 4
			s.seen.Members["world-3"] = Member{Claim: &Claim{UID: "claim-world-3", Labels: Labels{GroupID: group, RetiredAt: noon.Add(-6 * 24 * time.Hour)}}}
			for i := range 3 {
				s.seen.Members[node(i)].Claim.Labels.NextMember = 4
			}
		}, expect{kind: StepNone, reason: ReasonSettled}},
		{"Volumes", "and loses it then", whole(3), func(s *scene) {
			s.seen.Record.Members["world-3"] = MemberRecord{ClaimUID: "claim-world-3", Listed: true}
			s.seen.Record.NextMember = 4
			s.seen.Members["world-3"] = Member{Claim: &Claim{UID: "claim-world-3", Labels: Labels{GroupID: group, RetiredAt: noon.Add(-7 * 24 * time.Hour)}}}
			for i := range 3 {
				s.seen.Members[node(i)].Claim.Labels.NextMember = 4
			}
		}, expect{kind: StepDeleteClaim, member: "world-3"}},

		{"Stop", "a pod that is being deleted does not count", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.member("world-2", func(m *Member) { m.Set.Template.Image, m.Set.Template.Revision = "v2", "r2" })
			s.member("world-1", func(m *Member) { m.Pod.Deleting = true })
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Stop", "a leader that nobody stops hands over", whole(3), func(s *scene) {
			s.silence("world-0")
			s.member("world-0", func(m *Member) { m.Pod.Deleting, m.Pod.ProgressAt = true, noon })
		}, expect{kind: StepTransfer, member: "world-0", to: "world-1"}},
		{"Stop", "or says that it cannot", whole(3), func(s *scene) {
			s.silence("world-0")
			s.member("world-0", func(m *Member) { m.Pod.Deleting, m.Pod.ProgressAt = true, noon })
			s.away("world-1")
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonQuorumAtRisk, stall: true}},
		{"Stop", "but a lost voter gets its successor meanwhile", whole(3), func(s *scene) {
			s.silence("world-0")
			s.member("world-0", func(m *Member) { m.Pod.Deleting = true })
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-1", "world-3")}},
		{"Stop", "the same if its pod is gone", whole(3), func(s *scene) {
			s.member("world-0", func(m *Member) { m.Pod = nil })
		}, expect{kind: StepTransfer, member: "world-0", to: "world-1"}},
		{"Foreign member", "no advice that the server would refuse", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"))
			delete(s.seen.Members, "world-2")
			delete(s.seen.Record.Members, "world-2")
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
			s.away("world-1")
			s.member("world-0", func(m *Member) { m.Replace = true })
			s.seen.Budget = 2
		}, expect{kind: StepWait, reason: ReasonMemberAway}},
		{"Foreign member", "not for an upgrade of the leader either", whole(1), func(s *scene) {
			s.want.Members = 3
			s.image("v2", "r2", Release{2, 1, 0})
			s.elect("world-0", 3, s.peers("world-0", "laptop", "desk"))
			for _, name := range []string{"laptop", "desk"} {
				s.seen.Record.Members[name] = MemberRecord{Identity: "id-" + name, Listed: true, Voter: true}
			}
			s.seen.Members["world-0"].Server.Progress[1].Connected = false
			s.seen.Budget = 1
		}, expect{kind: StepWait, reason: ReasonQuorumAtRisk, also: func(t *testing.T, d Decision) {
			if strings.Contains(d.Message, "take") && !strings.Contains(d.Message, "replacement: desk") {
				t.Errorf("the message is %q", d.Message)
			}
		}}},
		{"Stop", "nothing begins while the leader itself stops", whole(3), func(s *scene) {
			upgrade(s)
			s.member("world-0", func(m *Member) { m.Pod.Deleting = true })
		}, expect{kind: StepWait, reason: ReasonStopping}},
		{"Replace a lost member", "not while the present voters have no majority", whole(2), func(s *scene) {
			s.joined("world-3", 2)
			s.seen.Record.NextMember = 4
			s.elect("world-1", 3, s.peers("world-0", "world-1"), s.peers("world-3")...)
			s.member("world-0", func(m *Member) { m.Replace, m.Pod.Deleting = true, true })
			s.work(Operation{Kind: OperationReplace, Target: "world-0", Successor: "world-3"})
			s.seen.Budget = 2
		}, expect{kind: StepWait, reason: ReasonQuorumAtRisk}},
		{"Stop", "nor a server whose pod is gone", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.member("world-1", func(m *Member) { m.Pod = nil })
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Stop", "nor one whose pod is new", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.member("world-1", func(m *Member) { m.Pod.UID, m.Pod.Started, m.Pod.Ready = "pod-new", false, false })
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Stop", "not on a node that does not report", whole(3), func(s *scene) {
			upgrade(s)
			s.silence("world-2")
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-1", "")}},
		{"Stop", "also when the node is silent since the operation began", whole(3), func(s *scene) {
			upgrade(s)
			s.silence("world-2")
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Grow", "too few voters are healthy for one more", whole(3), func(s *scene) {
			s.want.Members = 5
			s.joined("world-3", 3)
			s.seen.Members["world-0"].Server.Progress[0].Lag = maxLag + 1
			s.seen.Members["world-0"].Server.Progress[1].Lag = maxLag + 1
			s.work(Operation{Kind: OperationGrow, Target: "world-3"})
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonQuorumAtRisk}},
		{"Volumes", "an old volume stays while the group tolerates no failure", whole(3), func(s *scene) {
			s.former("world-3", "id-world-3")
			s.away("world-1")
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonMemberAway}},
		{"Volumes", "and while its notes name a voter", whole(3), func(s *scene) {
			s.former("world-3", "id-world-1")
		}, expect{kind: StepNone, reason: ReasonSettled}},
		{"Volumes", "otherwise it goes", whole(3), func(s *scene) {
			s.former("world-3", "id-world-3")
		}, expect{kind: StepDeleteClaim, member: "world-3"}},
		{"Foreign member", "it confirms the leader when another voter is away", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"))
			delete(s.seen.Members, "world-2")
			delete(s.seen.Record.Members, "world-2")
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.seen.Budget = 2
		}, expect{kind: StepWriteRecord, also: operation(OperationReplace, "world-1", "world-3")}},
		{"Foreign member", "it never gets the leadership", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"))
			delete(s.seen.Members, "world-2")
			delete(s.seen.Record.Members, "world-2")
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
			s.joined("world-3", 0)
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"), s.peers("world-3")...)
			s.seen.Members["world-1"].Pod.Started = false
			s.member("world-0", func(m *Member) { m.Replace = true })
			s.work(Operation{Kind: OperationReplace, Target: "world-0", Successor: "world-3"})
			s.seen.Budget = 2
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Replace a lost member", "a leader keeps its place while another voter needs a successor more", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"))
			delete(s.seen.Members, "world-2")
			delete(s.seen.Record.Members, "world-2")
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
			s.joined("world-3", 0)
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"), s.peers("world-3")...)
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.member("world-0", func(m *Member) { m.Replace = true })
			s.work(Operation{Kind: OperationReplace, Target: "world-0", Successor: "world-3"})
			s.seen.Budget = 2
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"All volumes of a group lost", "nor one whose new voter came back empty", whole(2), func(s *scene) {
			s.adopted()
			s.member("world-0", func(m *Member) {
				m.Server.Leads, m.Server.Leader = false, ""
				m.Server.Voters, m.Server.Incoming = s.peers("world-0"), s.peers("world-0", "world-1")
			})
			s.member("world-1", func(m *Member) { m.Server = &Server{State: ServerWaiting} })
		}, expect{kind: StepWait, reason: ReasonMajorityLost, decide: true}},
		{"All volumes of a group lost", "a change of the members that cannot end", whole(1), func(s *scene) {
			s.adopted()
			s.member("world-0", func(m *Member) {
				m.Server.Leads, m.Server.Leader = false, ""
				m.Server.Incoming = s.peers("world-0", "world-1")
			})
		}, expect{kind: StepWait, reason: ReasonMajorityLost, decide: true}},
		{"Foreign member", "a person decides if nobody else could lead", whole(1), func(s *scene) {
			s.want.Members = 3
			s.elect("world-0", 3, s.peers("world-0", "laptop", "desk"))
			for _, name := range []string{"laptop", "desk"} {
				s.seen.Record.Members[name] = MemberRecord{Identity: "id-" + name, Listed: true, Voter: true}
			}
			s.member("world-0", func(m *Member) { m.Replace = true })
			s.seen.Budget = 0
		}, expect{kind: StepWait, reason: ReasonForeignMember, decide: true}},
		{"Stop", "a member that has just come back may be needed", whole(3), func(s *scene) {
			upgrade(s)
			s.member("world-1", func(m *Member) { m.Pod.Deleting = true })
			s.away("world-2")
			s.member("world-2", func(m *Member) { m.Pod.Process = ProcessRunning })
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Foreign member", "but not against a newer term", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"))
			delete(s.seen.Members, "world-2")
			delete(s.seen.Record.Members, "world-2")
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
			s.seen.Members["world-1"].Server.Term = 4
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"All volumes of a group lost", "the survivor lists the voters after the resource was made again", whole(3), func(s *scene) {
			s.adopted()
			s.member("world-0", func(m *Member) { m.Server.Leads, m.Server.Leader, m.Server.Progress = false, "", nil })
			delete(s.seen.Members, "world-1")
			delete(s.seen.Members, "world-2")
		}, expect{kind: StepWait, reason: ReasonMajorityLost, decide: true}},
		{"All volumes of a group lost", "not while a member with a volume is silent", whole(5), func(s *scene) {
			s.adopted()
			s.member("world-0", func(m *Member) { m.Server.Leads, m.Server.Leader, m.Server.Progress = false, "", nil })
			s.away("world-1")
			for _, name := range []string{"world-2", "world-3", "world-4"} {
				delete(s.seen.Members, name)
			}
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Replace a lost member", "the successor gets what a healthy voter runs with", whole(3), func(s *scene) {
			s.image("crash", "r2", Release{2, 1, 0})
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Record.NextMember = 4
			s.seen.Record.Members["world-3"] = MemberRecord{ClaimUID: "claim-world-3"}
			s.seen.Members["world-3"] = Member{Claim: &Claim{UID: "claim-world-3"}}
			s.seen.Budget = 3
		}, expect{kind: StepApplySet, member: "world-3", also: func(t *testing.T, d Decision) {
			if d.Step.Template.Image != "v1" || d.Step.Like != "world-0" {
				t.Errorf("wrong template %+v like %q", d.Step.Template, d.Step.Like)
			}
		}}},
		{"Stop", "and gets no leadership", whole(5), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2", "world-3", "world-4")
			s.soaked(noon.Add(-time.Hour), "world-1", "world-2", "world-3", "world-4")
			s.work(Operation{Kind: OperationRestart, Target: "world-0"})
			s.member("world-1", func(m *Member) { m.Pod.Deleting = true })
		}, expect{kind: StepTransfer, member: "world-0", to: "world-2"}},
		{"Stop", "a member that has confirmed nothing does not count", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.fixed, s.seen.Members["world-0"].Server.Tolerated = true, 1
			s.seen.Members["world-0"].Server.Progress[0].Matched = 0
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Stop", "nor one that needs a copy", whole(3), func(s *scene) {
			upgrade(s)
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.fixed, s.seen.Members["world-0"].Server.Tolerated = true, 1
			s.seen.Members["world-0"].Server.Progress[0].NeedsSnapshot = true
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Stop", "the leader tolerates no failure", whole(3), func(s *scene) {
			upgrade(s)
			s.fixed = true
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
		}, expect{kind: StepWriteRecord, also: cleared}},
		{"Upgrade, configuration", "a node that does not report comes last", whole(5), func(s *scene) {
			upgrade(s)
			s.away("world-1")
			s.seen.Budget = 4
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-4", "")}},
		{"Upgrade, configuration", "and waits for the node", whole(5), func(s *scene) {
			upgrade(s)
			s.updated("world-0", "world-2", "world-3", "world-4")
			s.away("world-1")
			s.seen.Budget = 4
		}, expect{kind: StepWait, reason: ReasonMemberAway}},
		{"Upgrade, configuration", "a member that is away comes before the pause", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-1", "world-2")
			s.away("world-1")
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonMemberAway}},
		{"Upgrade, configuration", "a voter without a set keeps the old settings until its turn", whole(3), func(s *scene) {
			upgrade(s)
			s.away("world-2")
			s.member("world-2", func(m *Member) { m.Set, m.Pod = nil, nil })
		}, expect{kind: StepApplySet, member: "world-2", also: func(t *testing.T, d Decision) {
			if d.Step.Template.Image != "v1" || d.Step.Like != "world-0" {
				t.Errorf("wrong template %+v like %q", d.Step.Template, d.Step.Like)
			}
		}}},
		{"Rollback", "a refused image does not block a missing set", whole(3), func(s *scene) {
			s.image("v0", "r0", Release{1, 9, 0})
			s.away("world-2")
			s.member("world-2", func(m *Member) { m.Set, m.Pod = nil, nil })
		}, expect{kind: StepApplySet, member: "world-2"}},
		{"Rollback", "nor the replacement of a lost volume", whole(3), func(s *scene) {
			s.image("v0", "r0", Release{1, 9, 0})
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim.Lost = true })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Record.NextMember = 4
			s.seen.Record.Members["world-3"] = MemberRecord{ClaimUID: "claim-world-3"}
			s.seen.Members["world-3"] = Member{Claim: &Claim{UID: "claim-world-3"}}
			s.seen.Budget = 3
		}, expect{kind: StepApplySet, member: "world-3", also: func(t *testing.T, d Decision) {
			if d.Step.Template.Image != "v1" {
				t.Errorf("wrong template %+v", d.Step.Template)
			}
		}}},
		{"Rollback", "a broken member goes back to the old image", whole(3), func(s *scene) {
			upgrade(s)
			s.updated("world-2")
			s.broken("world-2")
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.image("v0", "r0", Release{1, 9, 0})
		}, expect{kind: StepApplySet, member: "world-2", also: func(t *testing.T, d Decision) {
			if d.Step.Template.Image != "v1" {
				t.Errorf("wrong template %+v", d.Step.Template)
			}
		}}},
		{"Rollback", "an older version does not pass in an outage", whole(1), func(s *scene) {
			s.image("v0", "r0", Release{1, 9, 0})
			s.stopped("world-0")
			s.seen.Members["world-0"].Pod.ProgressAt = noon.Add(-time.Hour)
			s.seen.Record.Release = Release{2, 0, 0}
		}, expect{kind: StepWait, reason: ReasonDowngradeRefused, decide: true}},
		{"Rollback", "the newest version is noted", whole(3), func(s *scene) {
			s.seen.Members["world-1"].Server.Release = Release{2, 3, 0}
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Release == Release{2, 3, 0} })}},

		{"Foreign member", "it leaves first", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "world-2", "laptop"))
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
		}, expect{kind: StepWriteRecord, also: operation(OperationShrink, "laptop", "")}},
		{"Foreign member", "it counts by the word of the leader", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"))
			delete(s.seen.Members, "world-2")
			delete(s.seen.Record.Members, "world-2")
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
			upgrade(s)
			s.seen.Budget = 1
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-1", "")}},
		{"Foreign member", "a person decides about its vote", whole(3), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "laptop"))
			delete(s.seen.Members, "world-2")
			delete(s.seen.Record.Members, "world-2")
			s.seen.Record.Members["laptop"] = MemberRecord{Identity: "id-laptop", Listed: true, Voter: true}
			s.seen.Budget = 1
		}, expect{kind: StepWait, reason: ReasonForeignMember, decide: true}},
		{"Foreign member", "a leader that the operator cannot ask", whole(3), func(s *scene) {
			s.elect("laptop", 3, s.peers("world-0", "world-1", "world-2", "laptop"))
		}, expect{kind: StepWait, reason: ReasonForeignMember, decide: true}},

		{"Replace a lost member", "a learner of the old name goes first", whole(3), func(s *scene) {
			s.joined("world-3", 3)
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Replace, m.Pod, m.Set.Stopped = true, nil, true })
			for i := range 4 {
				if m := s.seen.Members[node(i)].Server; m != nil {
					m.Learners = append(slices.Clone(m.Learners), Peer{"world-1", "id-new"})
				}
			}
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Budget = 3
		}, expect{kind: StepRemoveMember, member: "world-1"}},
		{"Replace a lost member", "the message has the last refusal", whole(3), func(s *scene) {
			s.joined("world-3", 3)
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim, m.Set.Stopped = nil, true })
			s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
			s.seen.Budget = 3
			s.seen.Refusal = Refusal{StepReplaceMember, "world-1", "member_feature"}
		}, expect{kind: StepReplaceMember, also: func(t *testing.T, d Decision) {
			if !strings.Contains(d.Message, "member_feature") {
				t.Errorf("the message is %q", d.Message)
			}
		}}},
		{"Create", "a member out of the plan stops before the founder starts", founding(true, true), func(s *scene) {
			s.want.Members = 2
			s.seen.Record.Bootstrap.Members = []string{"world-0", "world-1"}
		}, expect{kind: StepStopSet, member: "world-2"}},
		{"Grow", "the leader counts a learner that the operator does not reach", whole(3), func(s *scene) {
			s.want.Members = 5
			s.joined("world-3", 3)
			s.member("world-3", func(m *Member) { m.Server, m.Pod.Template.Revision = nil, "r0" })
			s.work(Operation{Kind: OperationGrow, Target: "world-3"})
			s.seen.Budget = 3
			s.seen.Record.Operation.Since = noon.Add(-time.Hour)
		}, expect{kind: StepWait, reason: ReasonJoining, stall: true}},
		{"Volumes", "a voter that came back with another identity has lost its data", whole(3), func(s *scene) {
			s.stopped("world-1")
			s.member("world-1", func(m *Member) { m.Server = &Server{State: ServerRemoved, GroupID: group, Identity: "id-new"} })
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonMemberAway, also: func(t *testing.T, d Decision) {
			if len(d.Warnings) != 1 || d.Warnings[0].Reason != ReasonVolumeEmpty {
				t.Errorf("wrong warnings %+v", d.Warnings)
			}
		}}},
		{"Create", "a claim that is being deleted protects its pod", founding(true, true), func(s *scene) {
			s.image("v2", "r2", Release{2, 1, 0})
			s.updated("world-1", "world-2")
			s.member("world-0", func(m *Member) { m.Claim = nil })
			s.member("world-1", func(m *Member) { m.Pod.Template.Revision, m.Claim.Deleting = "r1", true })
		}, expect{kind: StepWait, reason: ReasonFounderLost, decide: true}},
		{"Shrink", "it starts again if the leader is lost meanwhile", whole(5), func(s *scene) {
			s.want.Members = 3
			for i := range 5 {
				s.away(node(i))
			}
			s.member("world-1", func(m *Member) { m.Set.Stopped, m.Pod = true, nil })
			s.work(Operation{Kind: OperationShrink, Target: "world-1"})
		}, expect{kind: StepApplySet, member: "world-1"}},
		{"Shrink", "a silent server stops before it leaves", whole(5), func(s *scene) {
			s.want.Members = 3
			s.stopped("world-1")
			s.work(Operation{Kind: OperationShrink, Target: "world-1"})
		}, expect{kind: StepStopSet, member: "world-1"}},
		{"Create", "a lost voter ends the bootstrap", whole(5), func(s *scene) {
			s.elect("world-0", 3, s.peers("world-0", "world-1", "world-2"), s.peers("world-3", "world-4")...)
			s.seen.Record.Bootstrap = &Bootstrap{Mode: BootstrapCreate, Founder: "world-0", Members: []string{"world-0", "world-1", "world-2", "world-3", "world-4"}}
			for _, name := range []string{"world-3", "world-4"} {
				m := s.seen.Record.Members[name]
				m.Voter = false
				s.seen.Record.Members[name] = m
			}
			s.away("world-1")
			s.member("world-1", func(m *Member) { m.Claim.Lost = true })
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.Bootstrap == nil })}},
		{"Create", "say why the servers wait", founding(true, true), func(s *scene) {
			for i := range 3 {
				s.member(node(i), func(m *Member) {
					m.Pod.ProgressAt = noon.Add(-time.Hour)
					m.Server = &Server{State: ServerWaiting, Reason: "peer_list_differs", Detail: "world-9"}
				})
			}
		}, expect{kind: StepWait, reason: ReasonStarting, stall: true, also: func(t *testing.T, d Decision) {
			if !strings.Contains(d.Message, "world-1 waits: peer_list_differs (world-9)") {
				t.Errorf("the message is %q", d.Message)
			}
		}}},
		{"Restore into a new group", "a job for another claim does not count", founding(true, false), func(s *scene) {
			s.want.RestoreFrom, s.seen.Restore = "b", Job{JobDone, "claim-old", "b"}
			s.seen.Record.Bootstrap.Mode = BootstrapRestore
		}, expect{kind: StepRunRestore, member: "world-0"}},
		{"Restore into a new group", "nor one for another backup", founding(true, false), func(s *scene) {
			s.want.RestoreFrom, s.seen.Restore = "b", Job{JobDone, "claim-world-0", "a"}
			s.seen.Record.Bootstrap.Mode = BootstrapRestore
		}, expect{kind: StepRunRestore, member: "world-0"}},
		{"Restore into a new group", "an earlier job still runs", empty(3), func(s *scene) {
			s.seen.Restore = Job{JobRunning, "claim-old", "b"}
		}, expect{kind: StepWait, reason: ReasonOldObjects}},
		{"Restore into a new group", "the resource was made again during the job", empty(3), func(s *scene) {
			s.want.RestoreFrom, s.seen.Restore = "b", Job{JobRunning, "claim-world-0", "b"}
			s.seen.Members["world-0"] = Member{Claim: &Claim{UID: "claim-world-0", Labels: Labels{NextMember: 3, RestoredFrom: "b"}}}
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool {
			b := r.Bootstrap
			return b != nil && b.Mode == BootstrapRestore && !b.Restored && b.Founder == "world-0" && len(b.Members) == 3 && r.NextMember == 5
		})}},
		{"Restore into a new group", "go on with the group that began with this backup", whole(3), func(s *scene) {
			s.want.RestoreFrom = "b"
			s.seen.Record = Record{}
			s.bare()
			for i := range 3 {
				s.seen.Members[node(i)].Claim.Labels.RestoredFrom = "b"
			}
		}, expect{kind: StepWriteRecord, also: record(func(r Record) bool { return r.GroupID == group && r.Bootstrap == nil })}},
		{"All volumes of a group lost", "ask the API server before a person", whole(3), func(s *scene) {
			s.seen.Direct, s.seen.Members = false, map[string]Member{}
		}, expect{kind: StepRefresh}},
		{"All volumes of a group lost", "name the survivor", whole(3), func(s *scene) {
			for i := range 3 {
				s.away(node(i))
			}
			s.member("world-1", func(m *Member) { m.Claim = nil })
			s.member("world-2", func(m *Member) { m.Claim = nil })
		}, expect{kind: StepWait, reason: ReasonMajorityLost, decide: true, also: func(t *testing.T, d Decision) {
			if !strings.Contains(d.Message, "still have the data: world-0; run the backup job") {
				t.Errorf("the message is %q", d.Message)
			}
		}}},
		{"Delete", "a claim that is not in the record stays", whole(3), func(s *scene) {
			s.want.Deleted, s.want.DeleteVolumes = true, true
			s.seen.Record = Record{}
			s.bare()
		}, expect{kind: StepRemoveFinalizer, also: func(t *testing.T, d Decision) {
			if !strings.Contains(d.Message, "world-0, world-1, world-2") || len(d.Warnings) != 3 {
				t.Errorf("the message is %q with %d warnings", d.Message, len(d.Warnings))
			}
		}}},
		{"Delete", "nor one of another group", whole(1), func(s *scene) {
			s.want.Deleted, s.want.DeleteVolumes = true, true
			s.bare()
			s.member("world-0", func(m *Member) { m.Claim.Labels.GroupID = "another" })
		}, expect{kind: StepRemoveFinalizer}},
		{"Delete", "its own claims go", whole(1), func(s *scene) {
			s.want.Deleted, s.want.DeleteVolumes = true, true
			s.bare()
		}, expect{kind: StepDeleteClaim, member: "world-0"}},
		{"Delete", "the volumes stay by default", whole(3), func(s *scene) { s.want.Deleted = true }, expect{kind: StepRemoveFinalizer}},
		{"Delete", "they get their notes first", whole(3), func(s *scene) {
			s.want.Deleted = true
			s.seen.Members["world-2"].Claim.Labels = Labels{}
		}, expect{kind: StepLabelClaim, member: "world-2"}},
		{"Delete", "servers stop before volumes go", whole(3), func(s *scene) { s.want.Deleted, s.want.DeleteVolumes = true, true },
			expect{kind: StepStopSet, member: "world-0"}},

		{"Contradiction", "two leaders in different terms", whole(3), func(s *scene) {
			upgrade(s)
			// world-2 leads the newer term with the vote of world-1. The old
			// leader does not know it yet.
			for _, name := range []string{"world-1", "world-2"} {
				s.seen.Members[name].Server.Term, s.seen.Members[name].Server.Leader = 4, "world-2"
			}
			new := s.seen.Members["world-2"].Server
			new.Leads, new.Fenced = true, false
			new.Progress = []Progress{{Name: "world-1", Identity: "id-world-1", Connected: true, Matched: 100}, {Name: "world-0", Identity: "id-world-0"}}
			s.seen.Budget = 3
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-0", "")}},
		{"Contradiction", "a leader that nobody confirms", whole(3), func(s *scene) {
			upgrade(s)
			s.seen.Members["world-1"].Server.Term, s.seen.Members["world-2"].Server.Term = 4, 4
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Contradiction", "a member list that is older than the record", whole(3), func(s *scene) {
			upgrade(s)
			s.seen.Record.Configuration = 6
		}, expect{kind: StepWait, reason: ReasonNoLeader}},
		{"Contradiction", "volumes of two groups", whole(3), func(s *scene) {
			s.seen.Members["world-2"].Claim.Labels.GroupID = "another"
		}, expect{kind: StepWait, reason: ReasonTwoGroups, decide: true}},
		{"Change on its way", "no pod stops while somebody removes a voter", whole(3), func(s *scene) {
			upgrade(s)
			s.updated()
			s.work(Operation{Kind: OperationRestart, Target: "world-2"})
			s.member("world-2", func(m *Member) { m.Set.Template.Image, m.Set.Template.Revision = "v2", "r2" })
			s.changes(Change{Kind: "remove", State: ChangeProposed, Member: Peer{"world-1", "id-world-1"}, From: 5})
		}, expect{kind: StepWait, reason: ReasonJointChange, also: func(t *testing.T, d Decision) {
			if !strings.Contains(d.Message, "remove world-1 (proposed)") {
				t.Errorf("the message is %q", d.Message)
			}
		}}},
		{"Change on its way", "no change begins", whole(5), func(s *scene) {
			s.want.Members = 3
			s.work(Operation{Kind: OperationShrink, Target: "world-4"})
			s.changes(Change{Kind: "join", State: ChangeProposed, Member: Peer{"laptop", "id-laptop"}})
		}, expect{kind: StepWait, reason: ReasonJointChange}},
		{"Change on its way", "the budget is full meanwhile", whole(3), func(s *scene) {
			s.changes(Change{Kind: "remove", State: ChangeJoint, Member: Peer{"world-1", "id-world-1"}})
		}, expect{kind: StepSetBudget}},
		{"Change on its way", "an unknown state blocks", whole(3), func(s *scene) {
			s.changes(Change{Kind: "replace", State: "parked", Member: Peer{"world-1", "id-world-1"}})
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonJointChange}},
		{"Change on its way", "an unknown kind blocks", whole(3), func(s *scene) {
			s.changes(Change{Kind: "merge", State: ChangeWaiting, Member: Peer{"world-1", "id-world-1"}})
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonJointChange}},
		{"Change on its way", "so does a leader that does not send the field", whole(3), func(s *scene) {
			s.changes(Change{})
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonJointChange}},
		{"Change on its way", "a replacement that waits blocks nothing", whole(3), func(s *scene) {
			upgrade(s)
			s.changes(Change{Kind: "replace", State: ChangeWaiting, Member: Peer{"world-1", "id-world-1"}, Successor: Peer{"world-1", "id-new"}})
		}, expect{kind: StepWriteRecord, also: operation(OperationRestart, "world-2", "")}},
		{"Change on its way", "a voter with a second one on its way is not the only one", whole(1), func(s *scene) {
			s.adopted()
			upgrade(s)
			s.member("world-0", func(m *Member) {
				m.Server.Leads, m.Server.Leader = false, ""
				m.Server.Incoming = s.peers("world-0", "world-1")
			})
		}, expect{kind: StepWait, reason: ReasonMajorityLost, decide: true}},
		{"Change on its way", "the set of a next voter comes back", whole(3), func(s *scene) {
			s.joined("world-3", 3)
			s.seen.Record.NextMember = 4
			s.member("world-3", func(m *Member) { m.Set, m.Pod, m.Server = nil, nil, nil })
			s.changes(Change{Kind: "replace", State: ChangeJoint, Member: Peer{"world-1", "id-world-1"}, Successor: Peer{"world-3", "id-world-3"}})
			s.seen.Members["world-0"].Server.Incoming = s.peers("world-0", "world-2", "world-3")
		}, expect{kind: StepApplySet, member: "world-3"}},
		{"Contradiction", "the members change", whole(3), func(s *scene) {
			upgrade(s)
			s.seen.Members["world-0"].Server.Incoming = s.peers("world-0", "world-1")
			s.seen.Budget = 3
		}, expect{kind: StepWait, reason: ReasonJointChange}},
	}
	for _, row := range rows {
		t.Run(row.row+"/"+row.name, func(t *testing.T) {
			if row.change != nil {
				row.change(row.scene)
			}
			row.scene.count()
			before := fmt.Sprintf("%#v", row.scene.seen.Record)
			d := Next(row.scene.want, row.scene.seen)
			if after := fmt.Sprintf("%#v", row.scene.seen.Record); after != before {
				t.Errorf("Next changed its argument\n%s\n%s", before, after)
			}
			w := row.want
			if d.Step.Kind != w.kind || w.member != "" && d.Step.Member != w.member || w.to != "" && d.Step.To != w.to ||
				w.reason != "" && d.Reason != w.reason || d.NeedsDecision != w.decide || d.Stalled != w.stall {
				t.Fatalf("got %s %s %s, reason %s (%s), decision %v, stalled %v",
					d.Step.Kind, d.Step.Member, d.Step.To, d.Reason, d.Message, d.NeedsDecision, d.Stalled)
			}
			if w.also != nil {
				w.also(t, d)
			}
			if again := Next(row.scene.want, row.scene.seen); !reflect.DeepEqual(again, d) {
				t.Errorf("the same observation gives another step: %+v", again.Step)
			}
		})
	}
}

// A vote for the successor of the only voter takes nothing away, also if that voter stops at this moment. History 9093
// had this case.
func TestAddedVote(t *testing.T) {
	yes := func(names ...string) map[string]bool {
		m := map[string]bool{}
		for _, name := range names {
			m[name] = true
		}
		return m
	}
	for name, test := range map[string]struct {
		voters []string
		works  map[string]bool
		wrong  bool
	}{
		"the only voter stops":              {[]string{"world-0"}, yes("world-3"), false},
		"the only voter works":              {[]string{"world-0"}, yes("world-0", "world-3"), false},
		"one of three works":                {[]string{"world-0", "world-1", "world-2"}, yes("world-0", "world-3"), true},
		"two of three work":                 {[]string{"world-0", "world-1", "world-2"}, yes("world-0", "world-1"), true},
		"two of three and the new one work": {[]string{"world-0", "world-1", "world-2"}, yes("world-0", "world-1", "world-3"), false},
	} {
		f := facts{voters: test.voters, works: test.works, identity: map[string]string{"world-3": "m3"}}
		if _, wrong := f.check(Step{Kind: StepAddMember, Member: "world-3"})["quorum"]; wrong != test.wrong {
			t.Errorf("%s: wrong is %v", name, wrong)
		}
	}
}

// A successor that never came up gets the wanted settings, although another voter runs with its present ones. History
// 8422 stood still here.
func TestStuckSuccessor(t *testing.T) {
	s := whole(3)
	s.image("v2", "r2", Release{2, 1, 0})
	s.updated("world-0")
	s.add("world-3")
	s.seen.Record.Members["world-3"] = MemberRecord{ClaimUID: "claim-world-3"}
	s.seen.Record.NextMember = 4
	s.member("world-1", func(m *Member) { m.Replace = true })
	s.member("world-3", func(m *Member) {
		m.Server, m.Set.Template.Revision, m.Set.Template.Image = nil, "r1", "v1"
		m.Pod.Template, m.Pod.Ready, m.Pod.Started, m.Pod.Process = m.Set.Template, false, false, ProcessStopped
		m.Pod.ReadySince = time.Time{}
	})
	s.work(Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3"})
	s.count()
	for _, test := range []struct {
		since time.Duration
		want  StepKind
	}{{time.Minute, StepWait}, {time.Hour, StepApplySet}} {
		s.member("world-3", func(m *Member) { m.Pod.ProgressAt = noon.Add(-test.since) })
		d := Next(s.want, s.seen)
		for d.Step.Kind == StepSetBudget {
			s.seen.Budget = d.Step.MinAvailable
			d = Next(s.want, s.seen)
		}
		if d.Step.Kind != test.want || test.want == StepApplySet && d.Step.Template.Revision != "r2" {
			t.Errorf("after %s: %s %s (%s)", test.since, d.Step.Kind, d.Step.Member, d.Message)
		}
	}
}

// People correct the settings of a successor that no node took. Its waiting pod has the old ones, so it has to go.
func TestCorrectedSuccessorWithoutANode(t *testing.T) {
	for _, test := range []struct {
		set  string
		want StepKind
	}{{"r2", StepApplySet}, {"r1", StepDeletePod}} {
		s := whole(3)
		s.joined("world-3", 3)
		s.seen.Record.Members["world-3"] = MemberRecord{ClaimUID: "claim-world-3"}
		s.elect(node(0), 3, s.peers("world-0", "world-1", "world-2"))
		s.away("world-1")
		s.member("world-1", func(m *Member) { m.Replace = true })
		s.member("world-3", func(m *Member) {
			m.Server, m.Set.Template.Revision, m.Pod.Template.Revision = nil, test.set, "r2"
			m.Pod.Process, m.Pod.Started, m.Pod.Ready, m.Pod.ReadySince = ProcessStopped, false, false, time.Time{}
			m.Pod.NoNode = "insufficient cpu"
		})
		s.seen.Record.Operation = &Operation{Kind: OperationReplace, Target: "world-1", Successor: "world-3", Since: noon.Add(-48 * time.Hour)}
		s.count()
		d := Next(s.want, s.seen)
		for range 5 {
			switch {
			case d.Step.Kind == StepSetBudget:
				s.seen.Budget = d.Step.MinAvailable
			case d.Step.Kind == StepWriteRecord:
				s.seen.Record = *d.Step.Record
			}
			d = Next(s.want, s.seen)
		}
		if d.Step.Kind != test.want || d.Step.Member != "world-3" {
			t.Errorf("the set has %s: %s %s (%s)", test.set, d.Step.Kind, d.Step.Member, d.Message)
		}
	}
}
