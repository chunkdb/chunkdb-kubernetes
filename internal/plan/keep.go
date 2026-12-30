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
	if n := p.budget(); len(p.view.changes) > 0 && n != p.seen.Budget {
		return act(Step{Kind: StepSetBudget, MinAvailable: n}, "keep %d voters while the members change", n)
	}
	if len(p.view.changes) > 0 {
		d := wait(ReasonJointChange, "the group changes its members: %s", list(p.view.changes))
		if op := p.rec.Operation; op != nil {
			d.Stalled = p.overdue(op.Since)
		}
		return d
	}
	if d, ok := p.ending(); ok && !d.Stalled {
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
	if d, ok := p.enlarge(); ok {
		return d
	}
	if p.rec.Operation != nil {
		return p.operate()
	}
	return p.choose()
}

// ending is for a leader that stops. If its pod is gone or cannot stop, because
// its node does not report, the server can lead for ever, and it can also be
// gone at any moment. So another voter leads if the rest is a majority. If not,
// the answer is stalled, and work that makes the group stronger goes on.
func (p *planner) ending() (Decision, bool) {
	l := p.view.leader
	if p.healthy(l) {
		return Decision{}, false
	}
	if !p.held(l) {
		return wait(ReasonStopping, "the leader %s stops or has just started", l), true
	}
	if best, _ := p.heir(l); best != "" && p.able(p.voters(l)) >= majority(len(p.view.voters)) {
		return act(p.statement(StepTransfer, l, best), "hand the leadership from %s to %s, because nobody stops its server", l, best), true
	}
	if p.seen.Members[l].Pod == nil {
		return wait(ReasonStopping, "the leader %s has no pod any more", l), true
	}
	d := wait(ReasonQuorumAtRisk, "nobody stops the server of the leader %s, and too few healthy voters could go on without it", l)
	d.Stalled = true
	return d, true
}

// sync brings the record up to the view and reports a difference.
func (p *planner) sync() bool {
	v, old := p.view, p.rec
	rec := old
	rec.LogVersion = max(rec.LogVersion, v.answer.LogVersion)
	rec.LogFeatures |= v.answer.LogFeatures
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
				if identity != p.identity(name) {
					continue // A learner that takes the vote of the same name.
				}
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
	// The newest release can go down only when every voter says so.
	newest, all := Release{}, true
	for name := range v.voters {
		if s := p.seen.Members[name].Server; s != nil && p.healthy(name) {
			if newest.older(s.Release) {
				newest = s.Release
			}
		} else {
			all = false
		}
	}
	if all || rec.Release.older(newest) {
		rec.Release = newest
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
	return rec.Configuration != old.Configuration || rec.LogVersion != old.LogVersion || rec.LogFeatures != old.LogFeatures ||
		rec.Release != old.Release ||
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
		} else if p.view.joint {
			// The change cannot end without the next voters.
			listed = listed || has(identities(p.view.answer.Incoming), name)
		}
		op := p.rec.Operation
		// A set that was stopped before the removal of its member stays so.
		// Without a leader its vote can be needed again.
		leaves := p.view != nil && m.Set != nil && op != nil && op.Target == name && (op.Kind == OperationReplace || op.Kind == OperationShrink)
		if !listed || leaves || !p.intact(name) || m.Set != nil && !m.Set.Stopped {
			continue
		}
		use, no, ok := p.settings(name)
		if !ok {
			return no, true
		}
		return p.apply(name, use, false, "start %s again", name), true
	}
	return Decision{}, false
}

// settings is what one member runs with: the image and the revision, and the
// member whose set has them if they are not the wanted ones.
type settings struct{ image, revision, like string }

func (p *planner) wanted() settings {
	return settings{image: p.want.Image, revision: p.want.Revision}
}

// settings chooses for a member that has no set or no vote. A voter whose set
// is gone keeps the old settings until its turn. A new member gets the wanted
// settings only if a healthy voter runs with them and none fails, so that a bad
// image cannot stop a replacement. If the image is refused and nothing else is
// known, it returns the refusal.
func (p *planner) settings(name string) (use settings, no Decision, ok bool) {
	no, ok = p.reads()
	m, op := p.seen.Members[name], p.rec.Operation
	turn := op != nil && op.Kind == OperationRestart && op.Target == name ||
		m.Pod != nil && m.Pod.Template.Revision == p.want.Revision
	votes := p.voter(name) || p.view == nil && has(p.known, name)
	if ok && (votes && turn || !votes && p.runs(p.want.Revision) && p.failing("") == "") {
		return p.wanted(), no, true
	}
	if use, found := p.source(name); found {
		return use, no, true
	}
	return p.wanted(), no, ok
}

// runs is true if a healthy voter runs with a revision.
func (p *planner) runs(revision string) bool {
	return slices.ContainsFunc(p.voters(), func(name string) bool {
		pod := p.seen.Members[name].Pod
		return pod != nil && pod.Template.Revision == revision && p.healthy(name)
	})
}

// source finds older settings that another voter has run with. A healthy
// voter is the best proof.
func (p *planner) source(name string) (settings, bool) {
	best, found := settings{}, false
	for _, other := range p.members() {
		m := p.seen.Members[other]
		if other == name || m.Set == nil || m.Set.Deleting || m.Pod == nil || m.Pod.ReadySince.IsZero() ||
			m.Set.Template.Revision == p.want.Revision || m.Set.Template.Revision != m.Pod.Template.Revision {
			continue
		}
		healthy := p.view != nil && p.healthy(other)
		if !found || healthy {
			best, found = settings{m.Set.Template.Image, m.Set.Template.Revision, other}, true
		}
		if healthy {
			break
		}
	}
	return best, found
}

// failing names a voter that has the wanted settings and does not work with
// them. Until it is back, nobody else gets them. Without a leader nobody is
// healthy, so there it is a voter that never was ready and does not answer.
func (p *planner) failing(except string) string {
	names := p.voters()
	if p.view == nil {
		names = p.names // Some of them can have a vote that nobody noted.
	}
	for _, name := range names {
		m := p.seen.Members[name]
		if name == except || m.Set == nil || p.lost(name) {
			continue
		}
		if p.view != nil {
			revision := m.Set.Template.Revision
			if m.Pod != nil {
				revision = m.Pod.Template.Revision
			}
			if revision == p.want.Revision && !p.healthy(name) {
				return name
			}
		} else if m.Set.Template.Revision == p.want.Revision && m.Server == nil &&
			(m.Pod == nil || m.Pod.Template.Revision == p.want.Revision && m.Pod.ReadySince.IsZero() && m.Pod.Process != ProcessUnknown) {
			return name
		}
	}
	return ""
}

// apply writes the template of one member.
func (p *planner) apply(name string, use settings, learner bool, format string, a ...any) Decision {
	t := Template{Image: use.image, Revision: use.revision,
		Start: Start{GroupID: p.rec.GroupID, Learner: learner, Peers: p.peers(name)}}
	return act(Step{Kind: StepApplySet, Member: name, Template: &t, Like: use.like}, format, a...)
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

// budget is the number of voters that a drain must leave alone. It counts only
// pods, so foreign voters are not in it. While the members change, the larger
// one of both sets counts.
func (p *planner) budget() int {
	n := 0
	next := identities(p.view.answer.Incoming)
	for _, voters := range []map[string]string{p.view.voters, next} {
		managed := 0
		for name := range voters {
			if p.number(name) >= 0 {
				managed++
			}
		}
		n = max(n, managed)
	}
	switch {
	case max(len(p.view.voters), len(next)) == 1:
		return 0
	case p.rec.Operation != nil || p.rec.Bootstrap != nil || len(p.view.changes) > 0 || p.tolerated() == 0:
		return n
	}
	return n - 1
}

// leaderless does what is safe without a confirmed leader: it starts what is
// missing and repairs what does not run.
func (p *planner) leaderless() Decision {
	if d, ok := p.enlarge(); ok {
		return d // Full volumes can be the reason.
	}
	if d, ok := p.revive(); ok {
		return d
	}
	if d, ok := p.repair(); ok {
		return d
	}
	voters := p.members()
	var gone, alive []string
	for _, name := range slices.Sorted(maps.Keys(p.known)) {
		if p.dead(name) {
			gone = append(gone, name)
		} else {
			alive = append(alive, name)
		}
	}
	broken := false
	for _, set := range []map[string]string{p.known, p.next} {
		n := 0
		for name := range set {
			if !p.dead(name) {
				n++
			} else if !slices.Contains(gone, name) {
				gone = append(gone, name)
			}
		}
		broken = broken || len(set) > 0 && n < majority(len(set))
	}
	if broken && (!p.told || p.heard()) {
		if len(alive) > 0 {
			return decide(ReasonMajorityLost, "most voters lost their volume: %s; these still have the data: %s; "+
				"run the backup job on one of them first, then restore that backup into a new group with another name", list(gone), list(alive))
		}
		return decide(ReasonMajorityLost, "all voters lost their volume: %s; restore the last backup into a new group with another name", list(gone))
	}
	if b := p.rec.Bootstrap; b != nil && len(voters) == 0 && p.lost(b.Founder) {
		return decide(ReasonFounderLost, "the founder %s lost its volume before another member had a vote", b.Founder)
	}
	if len(voters) == 0 && !slices.ContainsFunc(p.names, func(name string) bool { return p.intact(name) && !p.left(name) }) {
		return decide(ReasonMajorityLost, "no volume of the group is left; restore a backup into a new group with another name")
	}
	if len(voters) == 0 && p.hollow() {
		return decide(ReasonMajorityLost, "every server answers, and none has the data of the group; restore a backup into a new group with another name")
	}
	return p.noLeader()
}

// dead is true if a voter has lost its data.
func (p *planner) dead(name string) bool {
	return p.lost(name) || p.empty(name) || p.vanished(name)
}

// heard is true if every member with a volume has answered. One that is silent
// could know a newer list.
func (p *planner) heard() bool {
	return !slices.ContainsFunc(p.names, func(name string) bool {
		return p.intact(name) && !p.left(name) && p.seen.Members[name].Server == nil
	})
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

// repair gives the wanted settings to a server that does nothing for the
// group. A container that stopped for a moment comes back by itself, and the
// wanted image can be worse than the old one. So only two kinds of members
// change: the target of a restart in progress, and one whose pod never was
// ready and has not moved for a long time. The last kind is no operation,
// because nothing stops that has worked. It changes one after another, and not
// while another member fails with the wanted settings. The only voter can have
// worked before and be down for good, for example with an image that the new
// one shall repair. Nobody else confirms a leader then, so its restart begins
// here, as an operation like every other one.
func (p *planner) repair() (Decision, bool) {
	for _, name := range p.names {
		m, op := p.seen.Members[name], p.rec.Operation
		if m.Set == nil || m.Set.Deleting || m.Set.Stopped || !p.intact(name) || p.left(name) ||
			!p.outdated(name) || p.unreachable(name) {
			continue
		}
		turn := op != nil && op.Kind == OperationRestart && op.Target == name
		worked := m.Pod != nil && !m.Pod.ReadySince.IsZero()
		if p.sole(name) && worked && !turn {
			if op != nil || m.Server != nil || !p.overdue(m.Pod.ProgressAt) {
				continue
			}
			if d, ok := p.reads(); !ok {
				return d, true
			}
			return p.start(Operation{Kind: OperationRestart, Target: name}), true
		}
		if !p.down(name) && !(turn && p.sole(name)) {
			continue
		}
		if !turn &&
			(m.Pod == nil || worked || !p.overdue(m.Pod.ProgressAt) || p.failing(name) != "") {
			continue
		}
		if d, ok := p.reads(); !ok {
			return d, true
		}
		if m.Set.Template.Revision != p.want.Revision {
			return p.apply(name, p.wanted(), op != nil && op.Successor == name, "write the new settings of %s", name), true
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
		if s := p.seen.Members[name].Server; s != nil && s.State == ServerMember && s.Leader != "" && p.number(s.Leader) < 0 {
			return decide(ReasonForeignMember, "%s follows %s, which the operator cannot ask; hand the leadership to a member of the operator, or take %s out",
				name, s.Leader, s.Leader)
		}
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
	op := p.rec.Operation
	d.Stalled = op != nil && p.overdue(op.Since)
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
	if op.Kind == OperationRestart && p.sole(op.Target) {
		return p.write("begin %s of %s; it is the only member, so nobody can read or write until it is back", op.Kind, op.Target)
	}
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
			next.From, next.Reads, next.Knows = m.Pod.Template.Image, m.Server.EntryVersion, m.Server.KnownFeatures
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
		return Decision{}, true
	}
	if p.learner(name) && p.counted(name) && m.Pod != nil && !m.Pod.Deleting && m.Pod.Started {
		// The leader can give it a vote at any moment, so it is no longer
		// touched. But the operator asks for no vote on an old word.
		d := wait(ReasonJoining, "the leader counts %s, but it does not answer the operator", name)
		op := p.rec.Operation
		d.Stalled = p.overdue(m.Pod.ProgressAt) && (op == nil || p.overdue(op.Since))
		return d, false
	}
	use, no, ok := p.settings(name)
	if !ok {
		return no, false
	}
	// Settings that work for a voter do not have to work here: the log can have
	// moved on since that voter started.
	stuck := m.Pod != nil && m.Pod.ReadySince.IsZero() && m.Server == nil && p.overdue(m.Pod.ProgressAt) && m.Set != nil && m.Set.Template.Revision != use.revision
	if m.Set == nil || m.Set.Stopped || stuck || !p.proven(m.Set.Template.Revision, use) || !p.reaches(name, m.Set.Template.Start) {
		return p.apply(name, use, learner, "start %s", name), false
	}
	switch {
	case m.Pod == nil:
		d = wait(ReasonStarting, "%s has no pod yet", name)
	case m.Pod.Deleting:
		d = wait(ReasonStopping, "the old pod of %s stops", name)
	case m.Pod.Template.Revision != m.Set.Template.Revision || !p.reaches(name, m.Pod.Template.Start):
		return act(Step{Kind: StepDeletePod, Member: name, UID: m.Pod.UID}, "start %s with its new settings", name), false
	case m.Pod.NoNode != "":
		d = wait(ReasonNoNode, "no node takes the pod of %s: %s", name, m.Pod.NoNode)
	case p.learner(name):
		d = wait(ReasonJoining, "%s copies the data", name)
		if m.Pod.Copy != "" {
			d.Message += ": " + m.Pod.Copy
		}
	case m.Server != nil:
		d = wait(ReasonJoining, "%s asks the group for a place: %s", name, m.Server.why())
	default:
		d = wait(ReasonStarting, "%s does not answer yet", name)
	}
	d.Stalled = m.Pod == nil || p.overdue(m.Pod.ProgressAt)
	if op := p.rec.Operation; op != nil {
		d.Stalled = d.Stalled && p.overdue(op.Since)
	}
	return d, false
}

// proven is true if a new member can stay with its settings: they are the
// chosen ones, or a healthy voter runs with them.
func (p *planner) proven(revision string, use settings) bool {
	return revision == use.revision || p.runs(revision)
}

// reaches is true if a joining server knows at least one present voter.
func (p *planner) reaches(name string, s Start) bool {
	return p.learner(name) || slices.ContainsFunc(s.Peers, p.voter)
}
