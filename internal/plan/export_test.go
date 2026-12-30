package plan

import (
	"maps"
	"slices"
	"time"
)

// Simulation is the simulated group and cluster of the model test, without its operator and without its people. The
// test of the controller runs a real controller against it: see controller_test.go. The objects are elsewhere, so
// every round begins with Load, and Pods and Claims tell what the kubelets and the volumes made of them.
type Simulation struct{ w *world }

// SimulatedPod is a pod as the API server shows it.
type SimulatedPod struct {
	UID, Member, ClaimUID string
	Node                  int
	Process               Process
	Started, Ready        bool
	ReadySince            time.Time
}

// Objects are the objects that the simulation works with.
type Objects struct {
	Want     Desired
	Record   Record
	Claims   map[string]Claim
	Sets     map[string]Set
	Deleting map[string]bool // members whose pod is being deleted
	Budget   int
	Services bool
}

// NewSimulation starts with an empty cluster of so many nodes.
func NewSimulation(seed uint64, nodes int) *Simulation {
	w := newWorld(seed, Next)
	w.nodes, w.shared, w.long, w.hidden = make([]nodeState, nodes), true, false, false
	w.want.RestoreFrom = ""
	return &Simulation{w}
}

// Now is the time of the simulation.
func (s *Simulation) Now() time.Time { return s.w.now }

// Pass lets time pass without a round.
func (s *Simulation) Pass(d time.Duration) { s.w.now, s.w.passed = s.w.now.Add(d), s.w.passed+d }

// Load takes the present objects.
func (s *Simulation) Load(o Objects) {
	w := s.w
	w.want, w.rec, w.budget, w.services = o.Want, o.Record, o.Budget, o.Services
	for name, c := range o.Claims {
		if old := w.claims[name]; old == nil || old.UID != c.UID {
			w.disks[c.UID] = &disk{}
			if uid := w.served[name]; uid != "" && len(w.disks) > 1 {
				w.fail("name", "%s had a server on %s and gets another volume", name, uid)
			}
		}
		w.claims[name] = &c
	}
	for name, c := range w.claims {
		if _, ok := o.Claims[name]; !ok {
			delete(w.claims, name)
			delete(w.disks, c.UID)
		}
	}
	w.sets = map[string]*Set{}
	for name, set := range o.Sets {
		w.sets[name] = &set
	}
	for name := range o.Deleting {
		if p := w.pods[name]; p != nil {
			w.stop(p)
		}
	}
}

// Round is one round of the kubelets, the servers and the probes.
func (s *Simulation) Round() {
	s.w.exists = true
	s.w.tick(true)
}

// Pods are the present pods.
func (s *Simulation) Pods() []SimulatedPod {
	var out []SimulatedPod
	for _, name := range sorted(s.w.pods) {
		p := s.w.pods[name]
		pod := SimulatedPod{UID: p.uid, Member: name, ClaimUID: p.claim, Node: p.node, Process: ProcessStopped,
			Started: p.started, Ready: p.ready, ReadySince: p.readySince}
		switch {
		case p.node >= 0 && s.w.nodes[p.node] != nodeUp:
			pod.Process = ProcessUnknown
		case p.proc != nil || p.hung:
			pod.Process = ProcessRunning
		}
		out = append(out, pod)
	}
	return out
}

// HasClaim is true while a volume exists.
func (s *Simulation) HasClaim(member string) bool { return s.w.claims[member] != nil }

// Answer is what the server of this very pod says, or nil if it does not answer.
func (s *Simulation) Answer(uid string) *Server {
	for _, p := range s.w.pods {
		if p.uid == uid && s.w.answers(p) {
			return p.proc.answer()
		}
	}
	return nil
}

// Run runs a statement on a leader.
func (s *Simulation) Run(step Step) error { return s.w.statement(step) }

// HasUsers is true if the users of the operator exist in the group.
func (s *Simulation) HasUsers() bool { return s.w.users }

// Judge compares a step with the truth at the moment when it is carried out.
func (s *Simulation) Judge(step Step) {
	f := s.w.facts()
	if step.Kind == StepDeletePod && slices.Contains(f.voters, step.Member) {
		defer func() { s.w.hurt[step.Member] = true }()
	}
	for check, why := range f.check(step) {
		s.w.fail(check, "%s %s: %s", step.Kind, step.Member, why)
	}
}

// Break takes the node of a member away: "cut", "dead" or "silent".
func (s *Simulation) Break(member, how string) {
	if p := s.w.pods[member]; p != nil && p.node >= 0 {
		s.w.nodes[p.node] = map[string]nodeState{"cut": nodeCut, "dead": nodeDead, "silent": nodeSilent}[how]
	}
}

// Heal brings all nodes back.
func (s *Simulation) Heal() { clear(s.w.nodes) }

// Whole is true if every voter takes part.
func (s *Simulation) Whole() bool {
	f := s.w.facts()
	for _, name := range f.voters {
		if !f.healthy[name] {
			return false
		}
	}
	return len(f.incoming) == 0 && len(s.w.hurt) == 0
}

// Voters are the members with a vote, in the order of their numbers.
func (s *Simulation) Voters() []string { return slices.Sorted(slices.Values(s.w.facts().voters)) }

// Leader is the member that leads, or empty.
func (s *Simulation) Leader() string {
	if l := s.w.leader(); l != nil {
		return l.name
	}
	return ""
}

// Groups are the groups that have a volume.
func (s *Simulation) Groups() []string {
	ids := map[string]bool{}
	for _, d := range s.w.disks {
		if d.group != "" {
			ids[d.group] = true
		}
	}
	return slices.Sorted(maps.Keys(ids))
}

// Entries is the number of acknowledged log entries.
func (s *Simulation) Entries() uint64 { return s.w.acked.at() }

// Missing says what is not as wanted, or nothing.
func (s *Simulation) Missing() string { return s.w.missing() }

// Violations are the broken rules so far.
func (s *Simulation) Violations() []string {
	var out []string
	for _, v := range s.w.violations {
		out = append(out, v.check+": "+v.text)
	}
	return out
}

// Trace tells what happened.
func (s *Simulation) Trace() string { return s.w.dump() }

// Hang lets the server of a member stand still until its pod is replaced.
func (s *Simulation) Hang(member string) {
	if p := s.w.pods[member]; p != nil {
		p.proc, p.hung = nil, true
	}
}

// UseNewLog lets the group write something that only newer images can read: a new kind of entry, or a feature.
func (s *Simulation) UseNewLog(feature bool) {
	l := s.w.leader()
	version := l.disk.last.version
	if !feature {
		version++
	}
	s.w.append(l, l.disk.last.cfg, version)
	if feature {
		l.disk.last.features |= 1
	}
	s.w.settle(l)
}
