package plan

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// planted is a planner with one broken rule. It changes what the planner sees
// or what it answers, so the planner itself has no switches for tests.
type planted struct {
	name string
	// check is the rule of the model that has to find the fault.
	check string
	next  func(Desired, Observed) Decision
	// shape makes the histories frequent that show the fault.
	shape func(*world)
}

func restoring(w *world) { w.want.RestoreFrom, w.keepJob = "backup", 100 }

func fresh(w *world) { w.want.RestoreFrom = "" }

func badImages(w *world) { w.want.Members, w.images = 5, []string{"crash"} }

func foreign(w *world) { w.want.Members, w.guests, w.hidden = 3, 30, true }

func silent(w *world) { w.want.Members, w.silent = 5, true }

func former(w *world) { w.want.Members, w.jumps = 5, 20 }

func slowClocks(w *world) {
	w.want.Members, w.want.Soak = 3, 2*time.Hour
	for i := range w.skew {
		w.skew[i] = -3 * time.Hour
	}
}

func wiping(w *world) { w.want.Members, w.wipes = 5, 20 }

func deleting(w *world) { w.want.DeleteVolumes = true }

// change copies one member before it is changed.
func change(o Observed, edit func(name string, m *Member)) Observed {
	members := map[string]Member{}
	for name, m := range o.Members {
		edit(name, &m)
		members[name] = m
	}
	o.Members = members
	return o
}

var faults = []planted{
	{"counts voters that are away", "quorum", func(want Desired, seen Observed) Decision {
		// Every voter that has a pod counts as healthy.
		var leader *Server
		for _, m := range seen.Members {
			if s := m.Server; s != nil && s.Leads && !s.Fenced && (leader == nil || s.Term > leader.Term) {
				leader = s
			}
		}
		if leader == nil {
			return Next(want, seen)
		}
		return Next(want, change(seen, func(name string, m *Member) {
			for _, p := range leader.Voters {
				if p.Name != name || p.Name == leader.Leader {
					continue
				}
				m.Server = &Server{State: ServerMember, GroupID: leader.GroupID, Identity: p.Identity, Term: leader.Term, Leader: leader.Leader}
			}
			if m.Server != nil && m.Server.Leads {
				s := *m.Server
				s.Progress, s.Tolerated = nil, len(s.Voters)
				for _, p := range s.Voters {
					s.Progress = append(s.Progress, Progress{Name: p.Name, Identity: p.Identity, Connected: true, Matched: 1})
				}
				for _, p := range leader.Progress {
					if !(&config{voters: s.Voters}).votes(p.Identity) {
						s.Progress = append(s.Progress, p)
					}
				}
				m.Server = &s
			}
		}))
	}, nil},
	{"stops a leader without a hand-over", "leader", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if op := seen.Record.Operation; d.Step.Kind == StepTransfer && op.Kind == OperationRestart {
			d.Step = Step{Kind: StepDeletePod, Member: d.Step.Member, UID: seen.Members[d.Step.Member].Pod.UID}
		}
		return d
	}, nil},
	{"does not see that a volume is being deleted", "last-copy", func(want Desired, seen Observed) Decision {
		return Next(want, change(seen, func(_ string, m *Member) {
			if m.Claim != nil && m.Claim.Deleting {
				c := *m.Claim
				c.Deleting = false
				m.Claim = &c
			}
		}))
	}, nil},
	{"deletes the volume of a voter that is away", "last-copy", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Reason == ReasonMemberAway && seen.Direct {
			for _, w := range d.Warnings {
				if c := seen.Members[w.Member].Claim; w.Reason == ReasonNodeUnknown && c != nil {
					d.Step = Step{Kind: StepDeleteClaim, Member: w.Member, UID: c.UID}
				}
			}
		} else if d.Reason == ReasonMemberAway {
			d.Step.Kind = StepRefresh
		}
		return d
	}, nil},
	{"forgets the group and starts again", "one-group", func(want Desired, seen Observed) Decision {
		// Without a leader it takes the founder's set for a new one.
		d := Next(want, seen)
		if d.Reason == ReasonFounderLost || d.Reason == ReasonMajorityLost {
			d.NeedsDecision = false
			d.Step.Kind = StepRefresh
			if seen.Direct {
				d.Step = Step{Kind: StepApplySet, Member: "world-1", Template: &Template{Image: want.Image, Revision: want.Revision,
					Start: Start{Create: true, Peers: []string{"world-1"}}}}
			}
		}
		return d
	}, nil},
	{"keeps the create flag", "one-group", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Step.Kind == StepApplySet && !want.Paused {
			t := *d.Step.Template
			t.Start.Create = true
			d.Step.Template = &t
		}
		return d
	}, fresh},
	{"uses the lowest free name", "name", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		r := d.Step.Record
		if r == nil || r.Operation == nil || r.NextMember == seen.Record.NextMember {
			return d
		}
		for n := range r.NextMember {
			name := fmt.Sprintf("%s-%d", want.Group, n)
			if has(seen.Members, name) || has(r.Members, name) {
				continue
			}
			op := *r.Operation
			delete(r.Members, fmt.Sprintf("%s-%d", want.Group, r.NextMember-1))
			if op.Kind == OperationReplace {
				op.Successor = name
			} else {
				op.Target = name
			}
			r.Operation, r.Members[name] = &op, MemberRecord{}
			break
		}
		return d
	}, nil},
	{"starts the next restart at once", "one-disruption", func(want Desired, seen Observed) Decision {
		// With five voters the majority stays, so only this check can see it.
		d := Next(want, seen)
		op := seen.Record.Operation
		if op == nil || op.Kind != OperationRestart || d.Reason != ReasonStarting && d.Reason != ReasonStopping {
			return d
		}
		p := &planner{want: want, seen: seen, rec: seen.Record}
		if p.view = p.lead(); p.view == nil || len(p.view.voters) < 5 {
			return d
		}
		for _, name := range p.voters(op.Target, p.view.leader) {
			if !p.safe(name) || !p.healthy(name) || p.seen.Members[name].Pod == nil {
				continue
			}
			d.Step = Step{Kind: StepRefresh}
			if seen.Direct {
				d.Step = Step{Kind: StepDeletePod, Member: name, UID: seen.Members[name].Pod.UID}
			}
		}
		return d
	}, nil},
	{"leaves the budget as it is", "budget", func(want Desired, seen Observed) Decision {
		right := seen
		for _, n := range []int{0, 1, 2, 3, 4, 5, 6, 7, 8} {
			right.Budget = n
			if d := Next(want, right); d.Step.Kind != StepSetBudget {
				return d
			}
		}
		return Next(want, seen)
	}, nil},
	{"trusts a cache", "told", func(want Desired, seen Observed) Decision {
		seen.Direct = true
		return Next(want, seen)
	}, nil},
	{"does not say why it waits", "told", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Reason == ReasonQuorumAtRisk || d.Reason == ReasonMemberAway {
			d.Reason = ""
		}
		return d
	}, nil},
	{"never gives a lost member a successor", "progress", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if r := d.Step.Record; r != nil && r.Operation != nil && r.Operation.Kind == OperationReplace {
			return wait(ReasonMemberAway, "a member is away")
		}
		return d
	}, nil},
	{"begins and drops the same work for ever", "progress", func(want Desired, seen Observed) Decision {
		if op := seen.Record.Operation; op != nil && op.Kind == OperationRestart {
			if !seen.Direct {
				return Decision{Step: Step{Kind: StepRefresh}, Reason: ReasonStep, Message: "look again"}
			}
			r := seen.Record
			r.Operation = nil
			return act(Step{Kind: StepWriteRecord, Record: &r}, "not now")
		}
		return Next(want, seen)
	}, nil},
	{"starts the founder before the restore is done", "restore", func(want Desired, seen Observed) Decision {
		if seen.Restore.State == JobRunning {
			seen.Restore.State = JobDone
		}
		return Next(want, seen)
	}, restoring},
	{"takes the restore job of an earlier resource for its own", "restore", func(want Desired, seen Observed) Decision {
		if b := seen.Record.Bootstrap; b != nil && seen.Restore.State != JobNone {
			seen.Restore.ClaimUID = seen.Record.Members[b.Founder].ClaimUID
		}
		return Next(want, seen)
	}, restoring},
	{"reads the pods before it asks the servers", "quorum", Next, func(w *world) { w.podsFirst = true }},
	{"counts a server whose pod is gone or new", "quorum", func(want Desired, seen Observed) Decision {
		return Next(want, change(seen, func(name string, m *Member) {
			if m.Server == nil {
				return
			}
			p := Pod{UID: "old", Process: ProcessRunning, Template: Template{Revision: want.Revision}}
			if m.Pod != nil {
				p = *m.Pod
			}
			if !p.Deleting {
				p.Started = true
			}
			m.Pod = &p
		}))
	}, nil},
	{"does not take the leader's word about a foreign voter", "progress", func(want Desired, seen Observed) Decision {
		p := &planner{want: want, seen: seen, rec: seen.Record}
		if d := Next(want, seen); seen.Record.GroupID == "" || p.sure() {
			return d
		}
		return wait(ReasonNoLeader, "no majority confirms a leader")
	}, foreign},
	{"does not read the voters from an answer", "told", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Reason == ReasonMajorityLost && len((&planner{want: want, seen: seen, rec: seen.Record}).noted()) == 0 {
			return wait(ReasonNoLeader, "no majority confirms a leader")
		}
		return d
	}, nil},
	{"restarts a member whose node is silent", "silent-node", func(want Desired, seen Observed) Decision {
		return Next(want, change(seen, func(_ string, m *Member) {
			if m.Pod != nil && m.Pod.Process == ProcessUnknown {
				p := *m.Pod
				p.Process = ProcessRunning
				m.Pod = &p
			}
		}))
	}, silent},
	{"believes the clock of a node", "soak", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		r := d.Step.Record
		if r == nil || r.Update == nil {
			return d
		}
		notes := map[string]Soak{}
		for name, s := range r.Update.Soak {
			s.SeenAt = s.ReadySince
			if s.SeenAt.After(seen.Now) {
				s.SeenAt = seen.Now
			}
			notes[name] = s
		}
		u := *r.Update
		u.Soak = notes
		r.Update = &u
		return d
	}, slowClocks},
	{"deletes an old volume while the group tolerates nothing", "last-copy", func(want Desired, seen Observed) Decision {
		return early(want, seen, func(p *planner, _ string) bool { return p.tolerated() < 1 })
	}, former},
	{"deletes a volume whose notes name a voter", "last-copy", func(want Desired, seen Observed) Decision {
		return early(want, seen, func(p *planner, identity string) bool { return p.listed(identity) })
	}, former},
	{"gives a vote although too few voters are healthy", "quorum", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		p := &planner{want: want, seen: seen, rec: seen.Record}
		if p.view = p.lead(); d.Reason != ReasonQuorumAtRisk || p.view == nil || len(p.view.changes) > 0 || p.canGrow() {
			return d
		}
		for _, name := range sorted(p.view.learn) {
			d.Step = Step{Kind: StepRefresh}
			if seen.Direct {
				d.Step = p.statement(StepAddMember, name, "")
			}
		}
		return d
	}, func(w *world) { w.slow = 40 }},
	{"does not see a change on its way", "changing", func(want Desired, seen Observed) Decision {
		return Next(want, change(seen, func(_ string, m *Member) {
			if m.Server != nil {
				s := *m.Server
				s.Changes, s.Incoming = nil, nil
				m.Server = &s
			}
		}))
	}, nil},
	{"waits for ever for a leader that nobody stops", "progress", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Step.Kind == StepTransfer && seen.Members[d.Step.Member].Pod != nil && seen.Members[d.Step.Member].Pod.Deleting {
			d.Step, d.Stalled = Step{Kind: StepWait}, true
		}
		return d
	}, func(w *world) { w.want.Members, w.trap = 3, true }},
	{"does not say that a node is away", "told", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		d.Warnings, d.Stalled = nil, false
		return d
	}, nil},
	{"counts a pod that is being deleted", "quorum", func(want Desired, seen Observed) Decision {
		op := seen.Record.Operation
		return Next(want, change(seen, func(name string, m *Member) {
			if m.Pod != nil && m.Pod.Deleting && (op == nil || op.Target != name) {
				p := *m.Pod
				p.Deleting = false
				m.Pod = &p
			}
		}))
	}, nil},
	{"upgrades the only member as soon as it is silent", "unannounced", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		m := seen.Members["world-0"]
		if d.Reason != ReasonNoLeader || m.Set == nil || m.Pod == nil || m.Set.Template.Revision == want.Revision {
			return d
		}
		t := m.Set.Template
		t.Image, t.Revision = want.Image, want.Revision
		return act(Step{Kind: StepApplySet, Member: "world-0", Template: &t}, "write the new settings")
	}, func(w *world) { w.want.Members, w.want.RestoreFrom, w.mild = 1, "", false }},
	{"gives the new image to a stopped member without a leader", "spread", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		return spread(want, seen, d, ReasonNoLeader)
	}, badImages},
	{"goes on beside an updated member that is down", "spread", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if seen.Record.Operation != nil {
			d = spread(want, seen, d, ReasonStalled)
		}
		return spread(want, seen, d, ReasonMemberAway)
	}, badImages},
	{"deletes every claim together with the resource", "not-ours", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if !want.Deleted || !want.DeleteVolumes || d.Step.Kind != StepRemoveFinalizer {
			return d
		}
		for name, m := range seen.Members {
			if m.Claim != nil && !m.Claim.Deleting {
				d.Step = Step{Kind: StepDeleteClaim, Member: name, UID: m.Claim.UID}
			}
		}
		return d
	}, deleting},
	{"leaves the last vote to the server", "progress", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Step.Kind == StepAddMember {
			return wait(ReasonJoining, "it gets its vote")
		}
		return d
	}, nil},
	{"does not see the learner of the old name", "progress", func(want Desired, seen Observed) Decision {
		return Next(want, change(seen, func(_ string, m *Member) {
			if m.Server == nil {
				return
			}
			s := *m.Server
			s.Learners = slices.DeleteFunc(slices.Clone(s.Learners), func(l Peer) bool {
				return slices.ContainsFunc(s.Voters, func(v Peer) bool { return v.Name == l.Name })
			})
			m.Server = &s
		}))
	}, wiping},
}

// sure is true if a majority of the voters confirms a leader itself.
func (p *planner) sure() bool {
	v := p.lead()
	n := 0
	if v == nil {
		return false
	}
	for name, identity := range v.voters {
		if p.follows(v, name, identity) {
			n++
		}
	}
	return n >= majority(len(v.voters))
}

// noted returns the voters in the record.
func (p *planner) noted() []string {
	var out []string
	for name, m := range p.rec.Members {
		if m.Voter {
			out = append(out, name)
		}
	}
	return out
}

// early deletes the volume of a former member in a case that has to wait.
func early(want Desired, seen Observed, in func(*planner, string) bool) Decision {
	d := Next(want, seen)
	p := &planner{want: want, seen: seen, rec: seen.Record}
	if p.view = p.lead(); p.view == nil || want.Deleted || d.Step.Kind.acts() {
		return d
	}
	for name, m := range seen.Members {
		if m.Claim != nil && !m.Claim.Deleting && p.expired(m.Claim) && m.Set == nil && !p.voter(name) && in(p, m.Claim.Labels.Identity) {
			d.Step = Step{Kind: StepRefresh}
			if seen.Direct {
				d.Step = Step{Kind: StepDeleteClaim, Member: name, UID: m.Claim.UID}
			}
		}
	}
	return d
}

// spread gives the wanted settings to one more voter instead of waiting.
func spread(want Desired, seen Observed, d Decision, reason Reason) Decision {
	if d.Reason != reason || d.Step.Kind != StepWait && d.Step.Kind != StepRefresh {
		return d
	}
	for name, m := range seen.Record.Members {
		set := seen.Members[name].Set
		if !m.Voter || set == nil || set.Template.Revision == want.Revision || set.Deleting {
			continue
		}
		d.Step = Step{Kind: StepRefresh}
		if seen.Direct {
			t := set.Template
			t.Image, t.Revision = want.Image, want.Revision
			d.Step = Step{Kind: StepApplySet, Member: name, Template: &t}
		}
		return d
	}
	return d
}

// TestPlantedFaults proves that each check of the model finds the fault that
// it is there for. A history ends with its first wrong step, so no other
// check of a step may answer. A planner with a fault can also fail to reach
// the wanted state in another history, which is no proof of anything here.
func TestPlantedFaults(t *testing.T) {
	for _, fault := range faults {
		t.Run(fault.name, func(t *testing.T) {
			found, first := 0, uint64(0)
			other := map[string]string{}
			forSeeds(1, 3000, fault.next, fault.shape, func(seed uint64, w *world) bool {
				for _, v := range w.violations {
					switch v.check {
					case fault.check:
						if found == 0 || seed < first {
							first = seed
						}
						found++
					case "progress", "told":
					case "unannounced":
						// Bad settings that spread come without a record too.
						if fault.check != "spread" {
							other[v.check] = fmt.Sprintf("seed %d: %s", seed, v.text)
						}
					default:
						other[v.check] = fmt.Sprintf("seed %d: %s", seed, v.text)
					}
				}
				return found > 0
			})
			if found == 0 {
				t.Fatalf("the check %s found nothing", fault.check)
			}
			if len(other) > 0 {
				t.Errorf("other checks answered too: %v", other)
			}
			t.Logf("%s found it in history %d", fault.check, first)
		})
	}
}
