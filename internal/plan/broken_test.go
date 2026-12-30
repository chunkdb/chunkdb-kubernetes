package plan

import (
	"fmt"
	"testing"
)

// planted is a planner with one broken rule. It changes what the planner sees
// or what it answers, so the planner itself has no switches for tests.
type planted struct {
	name string
	// check is the rule of the model that has to find the fault.
	check string
	next  func(Desired, Observed) Decision
}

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
				s.Progress = nil
				for _, p := range s.Voters {
					s.Progress = append(s.Progress, Progress{Name: p.Name, Identity: p.Identity, Connected: true})
				}
				for _, p := range leader.Progress {
					if !(&config{voters: s.Voters}).votes(p.Identity) {
						s.Progress = append(s.Progress, p)
					}
				}
				m.Server = &s
			}
		}))
	}},
	{"stops a leader without a hand-over", "leader", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if op := seen.Record.Operation; d.Step.Kind == StepTransfer && op.Kind == OperationRestart {
			d.Step = Step{Kind: StepDeletePod, Member: d.Step.Member, UID: seen.Members[d.Step.Member].Pod.UID}
		}
		return d
	}},
	{"does not see that a volume is being deleted", "last-copy", func(want Desired, seen Observed) Decision {
		return Next(want, change(seen, func(_ string, m *Member) {
			if m.Claim != nil && m.Claim.Deleting {
				c := *m.Claim
				c.Deleting = false
				m.Claim = &c
			}
		}))
	}},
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
	}},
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
	}},
	{"keeps the create flag", "one-group", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Step.Kind == StepApplySet && !want.Paused {
			t := *d.Step.Template
			t.Start.Create = true
			d.Step.Template = &t
		}
		return d
	}},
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
	}},
	{"starts the next restart at once", "one-disruption", func(want Desired, seen Observed) Decision {
		// It takes the member that it just stopped for a healthy one, and
		// counts correctly otherwise.
		op := seen.Record.Operation
		if op == nil || op.Kind != OperationRestart {
			return Next(want, seen)
		}
		if m := seen.Members[op.Target]; m.Pod == nil || m.Pod.Template.Revision == want.Revision && !m.Pod.Ready {
			d := Next(want, seen)
			if d.Step.Kind == StepWait && len(seen.Record.Members) >= 5 {
				d.Step.Kind = StepRefresh
				if seen.Direct {
					r := seen.Record
					r.Operation = nil
					d.Step = Step{Kind: StepWriteRecord, Record: &r}
				}
			}
			return d
		}
		return Next(want, seen)
	}},
	{"leaves the budget as it is", "budget", func(want Desired, seen Observed) Decision {
		right := seen
		for _, n := range []int{0, 1, 2, 3, 4, 5, 6, 7, 8} {
			right.Budget = n
			if d := Next(want, right); d.Step.Kind != StepSetBudget {
				return d
			}
		}
		return Next(want, seen)
	}},
	{"trusts a cache", "told", func(want Desired, seen Observed) Decision {
		seen.Direct = true
		return Next(want, seen)
	}},
	{"does not say why it waits", "told", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if d.Reason == ReasonQuorumAtRisk || d.Reason == ReasonMemberAway {
			d.Reason = ""
		}
		return d
	}},
	{"never gives a lost member a successor", "progress", func(want Desired, seen Observed) Decision {
		d := Next(want, seen)
		if r := d.Step.Record; r != nil && r.Operation != nil && r.Operation.Kind == OperationReplace {
			return wait(ReasonMemberAway, "a member is away")
		}
		return d
	}},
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
	}},
	{"starts the founder before the restore is done", "restore", func(want Desired, seen Observed) Decision {
		if b := seen.Record.Bootstrap; b != nil && b.Mode == BootstrapRestore && !b.Restored && seen.Restore == JobRunning {
			c := *b
			c.Restored = true
			seen.Record.Bootstrap = &c
		}
		return Next(want, seen)
	}},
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
			forSeeds(1, 3000, fault.next, func(seed uint64, w *world) bool {
				for _, v := range w.violations {
					switch v.check {
					case fault.check:
						if found == 0 || seed < first {
							first = seed
						}
						found++
					case "progress", "told":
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
