package plan

import (
	"maps"
	"slices"
	"time"
)

// keep moves a group with a known ID towards the wanted state.
func (p *planner) keep() Decision {
	if !p.seen.Shared {
		return act(Step{Kind: StepApplyShared}, "make the secrets and the certificate")
	}
	// The create flag goes first. From then on no start can make a group.
	for _, name := range p.names {
		set := p.seen.Members[name].Set
		if set == nil || set.Deleting || set.Stopped || !set.Template.Start.Create && set.Template.Start.GroupID == p.rec.GroupID {
			continue
		}
		t := set.Template
		t.Start.Create, t.Start.GroupID = false, p.rec.GroupID
		return act(Step{Kind: StepApplySet, Member: name, Template: &t}, "bind %s to its group", name)
	}
	if p.view == nil {
		return p.leaderless()
	}
	if p.sync() {
		return p.write("note the members of the group")
	}
	if p.view.joint {
		d := wait(ReasonJointChange, "the group changes its members")
		if op := p.rec.Operation; op != nil {
			d.Stalled = p.overdue(op.Since)
		}
		return d
	}
	for _, name := range p.names {
		if p.voter(name) || p.learner(name) {
			if c := p.seen.Members[name].Claim; c != nil && (c.Labels.GroupID == "" || !c.Labels.RetiredAt.IsZero()) {
				if d, ok := p.label(name); ok {
					return d
				}
			}
		}
	}
	if d, ok := p.revive(); ok {
		return d
	}
	if n := p.budget(); n != p.seen.Budget {
		return act(Step{Kind: StepSetBudget, MinAvailable: n}, "keep %d voters during a drain", n)
	}
	if p.rec.Bootstrap != nil {
		return p.raise()
	}
	if !p.seen.Users {
		return act(Step{Kind: StepCreateUsers, Leader: p.view.leader}, "create the users")
	}
	if !p.seen.Services {
		return act(Step{Kind: StepOpenServices}, "open the group for clients")
	}
	if p.rec.Operation != nil {
		return p.operate()
	}
	return p.choose()
}

// sync brings the record up to the view and reports a difference.
func (p *planner) sync() bool {
	v, old := p.view, p.rec
	rec := old
	rec.LogVersion = max(rec.LogVersion, v.answer.LogVersion)
	rec.Members = maps.Clone(rec.Members)
	if rec.Members == nil {
		rec.Members = map[string]MemberRecord{}
	}
	if !v.joint {
		rec.Configuration = v.answer.Configuration
		for name, m := range rec.Members {
			m.Voter = has(v.voters, name)
			rec.Members[name] = m
		}
		for _, peers := range []map[string]string{v.voters, v.learn} {
			for name, identity := range peers {
				m := rec.Members[name]
				m.Listed, m.Voter, m.Identity = true, has(v.voters, name), identity
				c := p.seen.Members[name].Claim
				if m.ClaimUID == "" && c != nil && (c.Labels.Identity == identity || p.healthy(name)) {
					m.ClaimUID = c.UID
				}
				rec.Members[name] = m
			}
		}
	}
	for name := range rec.Members {
		rec.NextMember = max(rec.NextMember, p.number(name)+1)
	}
	for _, name := range p.names {
		rec.NextMember = max(rec.NextMember, p.number(name)+1)
	}
	// Forget members that left nothing behind.
	for name := range rec.Members {
		m := p.seen.Members[name]
		if !p.voter(name) && !p.learner(name) && !p.busy(name) && !v.joint &&
			m.Claim == nil && m.Set == nil && m.Pod == nil {
			delete(rec.Members, name)
		}
	}
	p.rec = rec
	return rec.Configuration != old.Configuration || rec.LogVersion != old.LogVersion ||
		rec.NextMember != old.NextMember || !maps.Equal(rec.Members, old.Members)
}

// busy is true if the work in progress needs a member.
func (p *planner) busy(name string) bool {
	if b := p.rec.Bootstrap; b != nil && slices.Contains(b.Members, name) {
		return true
	}
	op := p.rec.Operation
	return op != nil && (op.Target == name || op.Successor == name)
}

// label writes the notes that find a group again without its resource.
func (p *planner) label(name string) (Decision, bool) {
	c := p.seen.Members[name].Claim
	if c == nil || c.Deleting || p.rec.GroupID == "" || !c.Labels.RetiredAt.IsZero() && !p.voter(name) ||
		p.rec.Members[name].ClaimUID != c.UID {
		return Decision{}, false
	}
	old := c.Labels
	if old.RetiredAt.IsZero() {
		old.RetiredAt = time.Time{} // Two zero times can differ in their zone.
	}
	l := old
	l.GroupID, l.RetiredAt = p.rec.GroupID, time.Time{}
	if id := p.rec.Members[name].Identity; id != "" {
		l.Identity = id
	}
	l.NextMember = max(l.NextMember, p.rec.NextMember)
	if l == old {
		return Decision{}, false
	}
	return act(Step{Kind: StepLabelClaim, Member: name, UID: c.UID, Labels: &l}, "note the group on the volume of %s", name), true
}

// revive makes a missing set of a listed member again.
func (p *planner) revive() (Decision, bool) {
	for _, name := range p.names {
		m := p.seen.Members[name]
		listed := p.voter(name)
		if p.view == nil {
			listed = !p.left(name)
		}
		op := p.rec.Operation
		// A set that was stopped before the removal of its member stays so.
		leaves := m.Set != nil && op != nil && op.Target == name && (op.Kind == OperationReplace || op.Kind == OperationShrink)
		if !listed || leaves || !p.intact(name) || m.Set != nil && !m.Set.Stopped {
			continue
		}
		if d, ok := p.reads(); !ok {
			return d, true
		}
		return p.apply(name, false, "start %s again", name), true
	}
	return Decision{}, false
}

// apply writes the wanted template of one member.
func (p *planner) apply(name string, learner bool, format string, a ...any) Decision {
	t := p.template(Start{GroupID: p.rec.GroupID, Learner: learner, Peers: p.peers(name)})
	return act(Step{Kind: StepApplySet, Member: name, Template: &t}, format, a...)
}

// peers lists the members that a server can ask for the group.
func (p *planner) peers(name string) []string {
	out := p.voters()
	if p.view == nil {
		out = nil
		for other := range p.rec.Members {
			if !p.left(other) {
				out = append(out, other)
			}
		}
	}
	if !slices.Contains(out, name) {
		out = append(out, name)
	}
	p.order(out)
	return out
}

// budget is the number of voters that a drain must leave alone.
func (p *planner) budget() int {
	n := len(p.view.voters)
	switch {
	case n == 1:
		return 0
	case p.rec.Operation != nil || p.rec.Bootstrap != nil || p.tolerated() == 0:
		return n
	}
	return n - 1
}

// leaderless does what is safe without a confirmed leader: it starts what is
// missing and repairs what does not run.
func (p *planner) leaderless() Decision {
	if d, ok := p.revive(); ok {
		return d
	}
	if d, ok := p.repair(); ok {
		return d
	}
	voters := p.members()
	var gone []string
	for _, name := range voters {
		if p.lost(name) || p.empty(name) || p.vanished(name) {
			gone = append(gone, name)
		}
	}
	if len(voters) > 0 && len(voters)-len(gone) < majority(len(voters)) {
		return decide(ReasonMajorityLost, "most voters lost their volume: %s; restore a backup into a new group", list(gone))
	}
	if b := p.rec.Bootstrap; b != nil && len(voters) == 0 && p.lost(b.Founder) {
		return decide(ReasonFounderLost, "the founder %s lost its volume before another member had a vote", b.Founder)
	}
	if len(voters) == 0 && !slices.ContainsFunc(p.names, p.intact) {
		return decide(ReasonMajorityLost, "no volume of the group is left; restore a backup into a new group")
	}
	if len(voters) == 0 && p.hollow() {
		return decide(ReasonMajorityLost, "every server answers, and none has the data of the group; restore a backup into a new group")
	}
	return p.noLeader()
}

// hollow is true if every member with a volume answers that it has no data.
func (p *planner) hollow() bool {
	n := 0
	for _, name := range p.names {
		if !p.intact(name) || p.left(name) {
			continue
		}
		n++
		if s := p.seen.Members[name].Server; s == nil || s.State != ServerWaiting && s.State != ServerJoining {
			return false
		}
	}
	return n > 0
}

// repair gives the wanted settings to servers that do nothing for the group. It
// is no operation, because nothing stops that was running.
func (p *planner) repair() (Decision, bool) {
	for _, name := range p.names {
		m := p.seen.Members[name]
		if m.Set == nil || m.Set.Deleting || m.Set.Stopped || !p.intact(name) || p.left(name) ||
			!p.outdated(name) || !p.down(name) && !p.sole(name) {
			continue
		}
		if d, ok := p.reads(); !ok {
			return d, true
		}
		if m.Set.Template.Revision != p.want.Revision {
			op := p.rec.Operation
			return p.apply(name, op != nil && op.Successor == name, "write the new settings of %s", name), true
		}
		if m.Pod != nil && !m.Pod.Deleting && m.Pod.Template.Revision != p.want.Revision {
			return act(Step{Kind: StepDeletePod, Member: name, UID: m.Pod.UID}, "start %s with its new settings", name), true
		}
	}
	return Decision{}, false
}

// noLeader says why no majority confirms a leader.
func (p *planner) noLeader() Decision {
	var silent, empty []string
	for _, name := range p.members() {
		switch {
		case p.seen.Members[name].Server == nil:
			silent = append(silent, name)
		case p.empty(name):
			empty = append(empty, name)
		}
	}
	d := wait(ReasonNoLeader, "the members answer, but no majority confirms a leader")
	if len(silent)+len(empty) > 0 {
		d = wait(ReasonNoLeader, "no majority confirms a leader; no answer from: %s; empty volume: %s", list(silent), list(empty))
	}
	if op := p.rec.Operation; op != nil {
		d.Stalled = p.overdue(op.Since)
	}
	return d
}

// outdated is true if the pod or the set of a member has old settings.
func (p *planner) outdated(name string) bool {
	m := p.seen.Members[name]
	return m.Set != nil && m.Set.Template.Revision != p.want.Revision ||
		m.Pod != nil && m.Pod.Template.Revision != p.want.Revision
}

// start notes an operation before its first action.
func (p *planner) start(op Operation) Decision {
	if op.Kind == OperationRestart {
		p.noteUpdate(op.Target)
	}
	p.operation(&op)
	return p.write("begin %s of %s", op.Kind, op.Target)
}

// finish ends an operation. The next observation decides what comes then.
func (p *planner) finish(format string, a ...any) Decision {
	p.operation(nil)
	return p.write(format, a...)
}

// noteUpdate remembers the old image, so that the way back can be checked.
func (p *planner) noteUpdate(target string) {
	u := p.rec.Update
	m := p.seen.Members[target]
	if m.Pod == nil || m.Pod.Template.Image == p.want.Image ||
		u != nil && (u.To == p.want.Image || u.From == p.want.Image) {
		return
	}
	next := Update{From: m.Pod.Template.Image, To: p.want.Image}
	for _, name := range p.members() {
		m := p.seen.Members[name]
		if m.Pod == nil || m.Server == nil || m.Server.EntryVersion == 0 {
			continue
		}
		// The oldest image that still runs is the one to go back to.
		if next.Reads == 0 || m.Server.EntryVersion < next.Reads {
			next.From, next.Reads = m.Pod.Template.Image, m.Server.EntryVersion
		}
	}
	p.rec.Update = &next
}

// bring makes a member that has no vote yet and waits until it has caught up.
func (p *planner) bring(name string, learner bool) (d Decision, ready bool) {
	if d, ok := p.claim(name); ok {
		return d, false
	}
	m := p.seen.Members[name]
	if m.Set != nil && m.Set.Deleting {
		return wait(ReasonStopping, "the old set of %s is being deleted", name), false
	}
	if p.healthy(name) {
		// It can get its vote at any moment, so it is no longer touched.
		return Decision{}, true
	}
	if m.Set == nil || m.Set.Stopped || m.Set.Template.Revision != p.want.Revision || !p.reaches(name, m.Set.Template.Start) {
		if d, ok := p.reads(); !ok {
			return d, false
		}
		return p.apply(name, learner, "start %s", name), false
	}
	switch {
	case m.Pod == nil:
		d = wait(ReasonStarting, "%s has no pod yet", name)
	case m.Pod.Deleting:
		d = wait(ReasonStopping, "the old pod of %s stops", name)
	case m.Pod.Template.Revision != p.want.Revision || !p.reaches(name, m.Pod.Template.Start):
		return act(Step{Kind: StepDeletePod, Member: name, UID: m.Pod.UID}, "start %s with its new settings", name), false
	case p.learner(name):
		d = wait(ReasonJoining, "%s copies the data", name)
	case m.Server != nil:
		d = wait(ReasonJoining, "%s asks the group for a place", name)
	default:
		d = wait(ReasonStarting, "%s does not answer yet", name)
	}
	d.Stalled = m.Pod == nil || p.overdue(m.Pod.ProgressAt)
	if op := p.rec.Operation; op != nil {
		d.Stalled = d.Stalled && p.overdue(op.Since)
	}
	return d, false
}

// reaches is true if a joining server knows at least one present voter.
func (p *planner) reaches(name string, s Start) bool {
	return p.learner(name) || slices.ContainsFunc(s.Peers, p.voter)
}
