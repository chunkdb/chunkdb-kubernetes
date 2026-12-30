package plan

import (
	"slices"
	"time"
)

// choose picks the next work when none is in progress.
func (p *planner) choose() Decision {
	if d, ok := p.sweep(); ok {
		return d
	}
	n := len(p.view.voters)
	if n > p.want.Members {
		return p.shrink()
	}
	worst, stays := "", ""
	for _, name := range p.voters() {
		if p.unfit(name) && p.bound(name) {
			stays = name
			continue
		}
		if p.unfit(name) && (worst == "" || p.down(name) && !p.down(worst)) {
			worst = name
		}
	}
	if worst != "" {
		return p.replaceWith(Operation{Kind: OperationReplace, Target: worst})
	}
	if n < p.want.Members {
		if !p.canGrow() {
			return p.risk("the group cannot take another voter now")
		}
		if names := p.pending(); len(names) > 0 {
			return p.start(Operation{Kind: OperationGrow, Target: names[0]})
		}
		name := p.take()
		p.member(name, func(*MemberRecord) {})
		return p.start(Operation{Kind: OperationGrow, Target: name})
	}
	d, blocked := p.renew()
	if blocked && d.Step.Kind.acts() {
		return d
	}
	if d, ok := p.tidy(); ok {
		return d
	}
	if d, ok := p.ending(); ok {
		return d
	}
	if blocked {
		return d
	}
	for _, name := range p.voters() {
		if !p.healthy(name) {
			return wait(ReasonMemberAway, "%s does not take part", name)
		}
	}
	if stays != "" {
		return p.noHeir(stays)
	}
	for _, name := range p.voters() {
		if p.number(name) < 0 {
			return decide(ReasonForeignMember, "%s has a vote, and the operator does not manage it; "+
				"take it out, and the operator adds a member of its own", name)
		}
	}
	return Decision{Step: Step{Kind: StepNone}, Reason: ReasonSettled, Message: "the group is as wanted"}
}

func (p *planner) risk(format string, a ...any) Decision {
	return wait(ReasonQuorumAtRisk, format+"; too few healthy voters", a...)
}

// operate goes on with the work in progress.
func (p *planner) operate() Decision {
	op := *p.rec.Operation
	switch op.Kind {
	case OperationGrow:
		return p.grow(op)
	case OperationShrink:
		return p.leave(op)
	case OperationReplace:
		return p.replace(op)
	case OperationRestart:
		return p.restart(op)
	}
	return p.finish("drop the unknown operation %s", op.Kind)
}

// unfit is true if a voter needs a successor. A node that does not answer is
// no reason, because its server may still run.
func (p *planner) unfit(name string) bool {
	m := p.seen.Members[name]
	if p.number(name) < 0 {
		return false
	}
	return p.lost(name) || m.Replace || p.vanished(name) && p.down(name) ||
		m.Claim != nil && (m.Claim.Deleting || p.want.StorageClass != "" && m.Claim.Class != p.want.StorageClass)
}

// pending returns the members that were started and have no vote yet.
func (p *planner) pending() []string {
	var out []string
	for _, name := range p.names {
		_, known := p.rec.Members[name]
		if known && p.intact(name) && !p.voter(name) && !p.left(name) && !p.gone(name) &&
			p.seen.Members[name].Claim.Labels.RetiredAt.IsZero() {
			out = append(out, name)
		}
	}
	return out
}

// canGrow is true if the group can take one more healthy voter. A majority of
// the present voters and the new one are a majority of the next voters.
func (p *planner) canGrow() bool { return p.working(p.voters()) }

// sweep takes away members that the group does not list and nobody needs.
func (p *planner) sweep() (Decision, bool) {
	need := max(0, p.want.Members-len(p.view.voters))
	for _, name := range p.voters() {
		if p.unfit(name) {
			need++
		}
	}
	keep := p.pending()
	keep = keep[:min(need, len(keep))]
	names := slices.Clone(p.names)
	for name := range p.view.learn {
		if p.number(name) >= 0 && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	p.order(names)
	for _, name := range names {
		if slices.Contains(keep, name) || p.voter(name) {
			continue
		}
		if p.learner(name) {
			return act(p.statement(StepRemoveMember, name, ""), "take the unused learner %s out", name), true
		}
		if d, ok := p.discard(name); ok {
			return d, true
		}
	}
	return Decision{}, false
}

// discard notes the time on the claim of a member that has left and deletes
// its set. The claim itself stays for a while.
func (p *planner) discard(name string) (Decision, bool) {
	if c := p.seen.Members[name].Claim; c != nil && !c.Deleting && c.Labels.RetiredAt.IsZero() {
		l := c.Labels
		l.GroupID = p.rec.GroupID
		if id := p.rec.Members[name].Identity; id != "" {
			l.Identity = id
		}
		l.RetiredAt = p.seen.Now
		return act(Step{Kind: StepLabelClaim, Member: name, UID: c.UID, Labels: &l}, "note that %s has left", name), true
	}
	return p.dismiss(name)
}

// dismiss stops a server and deletes its set.
func (p *planner) dismiss(name string) (Decision, bool) {
	set := p.seen.Members[name].Set
	switch {
	case set == nil || set.Deleting:
		return Decision{}, false
	case !set.Stopped:
		return act(Step{Kind: StepStopSet, Member: name}, "stop %s", name), true
	}
	return act(Step{Kind: StepDeleteSet, Member: name}, "delete the set of %s", name), true
}

// statement fills in the leader and the configuration that was seen.
func (p *planner) statement(kind StepKind, name, to string) Step {
	return Step{Kind: kind, Member: name, To: to, Leader: p.view.leader, Configuration: p.view.answer.Configuration}
}

func (p *planner) grow(op Operation) Decision {
	name := op.Target
	switch {
	case p.voter(name):
		return p.finish("%s has its vote", name)
	case p.gone(name) || p.left(name):
		return p.finish("%s cannot join any more", name)
	case len(p.view.voters) >= p.want.Members:
		return p.finish("%s is not needed any more", name)
	}
	d, ready := p.bring(name, false)
	switch {
	case !ready:
		return d
	case !p.canGrow():
		return p.risk("%s gets no vote now", name)
	}
	d = act(p.statement(StepAddMember, name, ""), "give %s its vote", name)
	d.Stalled = p.overdue(op.Since)
	return d
}

// shrink chooses the voter that leaves: one that the operator does not manage,
// then one that needs a successor, then one that is down, then the highest
// number that does not lead.
func (p *planner) shrink() Decision {
	names := p.voters()
	slices.Reverse(names)
	rank := func(name string) int {
		switch {
		case p.number(name) < 0:
			return 0
		case p.unfit(name):
			return 1
		case p.down(name) || p.held(name):
			return 2
		case name != p.view.leader:
			return 3
		}
		return 4
	}
	slices.SortStableFunc(names, func(a, b string) int { return rank(a) - rank(b) })
	for _, name := range names {
		if p.allows(name, p.voters(name)) && !p.bound(name) {
			return p.start(Operation{Kind: OperationShrink, Target: name})
		}
	}
	return p.risk("no voter can leave now")
}

func (p *planner) leave(op Operation) Decision {
	name := op.Target
	if !p.voter(name) {
		if d, ok := p.discard(name); ok {
			return d
		}
		return p.finish("%s has left", name)
	}
	if len(p.view.voters) <= p.want.Members {
		return p.finish("%s stays", name)
	}
	if !p.allows(name, p.voters(name)) {
		return p.finish("%s cannot leave now", name)
	}
	return p.takeOut(op)
}

// takeOut removes a voter. A leader hands over first.
func (p *planner) takeOut(op Operation) Decision {
	if op.Target == p.view.leader {
		return p.handOver(op)
	}
	if d, ok := p.silence(op.Target); ok {
		return d
	}
	d := act(p.statement(StepRemoveMember, op.Target, ""), "take %s out", op.Target)
	d.Stalled = p.overdue(op.Since)
	return d
}

// silence stops the server of a voter that does nothing for the group before
// the voter goes. If it came back without its data, it would join again under
// its old name as soon as that name is free. A volume that goes away with the
// pod stays until the voter has left.
func (p *planner) silence(name string) (Decision, bool) {
	if !p.empty(name) && !(p.down(name) && p.intact(name)) {
		return Decision{}, false
	}
	if d, ok := p.dismiss(name); ok && d.Step.Kind == StepStopSet {
		return d, true
	}
	if pod := p.seen.Members[name].Pod; p.empty(name) || pod != nil && pod.Process == ProcessRunning {
		d := wait(ReasonStopping, "the server of %s stops", name)
		if p.held(name) {
			d = wait(ReasonStopping, "nobody can stop the empty server of %s, because its node does not report; it would join again under its old name", name)
			d.Stalled = true
		}
		return d, true
	}
	return Decision{}, false
}

// heir chooses who can lead instead of a member. It prefers a healthy voter
// that already has the wanted settings. A foreign member never gets the
// leadership, because the operator can lose the way to the group behind it.
func (p *planner) heir(name string) (best, foreign string) {
	better := func(a, b string) bool {
		if x, y := p.unfit(a), p.unfit(b); x != y {
			return y
		}
		if x, y := p.outdated(a), p.outdated(b); x != y {
			return y
		}
		x, _ := p.connected(a)
		y, _ := p.connected(b)
		return x.Lag < y.Lag
	}
	for _, other := range p.voters(name) {
		switch {
		case !p.healthy(other):
		case p.number(other) < 0:
			foreign = other
		case best == "" || better(other, best):
			best = other
		}
	}
	return best, foreign
}

// bound is true if a member leads and nobody can lead instead. Other work can
// change that, so nothing begins that needs a hand-over.
func (p *planner) bound(name string) bool {
	best, _ := p.heir(name)
	return name == p.view.leader && !p.sole(name) && best == ""
}

// noHeir says why a leader has to stay. The advice to take a foreign member
// out comes only if the server would do it.
func (p *planner) noHeir(name string) Decision {
	_, foreign := p.heir(name)
	if foreign == "" {
		return p.risk("%s leads and nobody can take over", name)
	}
	if p.allows(foreign, p.voters(foreign)) {
		return decide(ReasonForeignMember, "%s leads and only %s could take over, which the operator does not manage; take %s out",
			name, foreign, foreign)
	}
	var away []string
	for _, other := range p.voters(name) {
		if !p.healthy(other) {
			away = append(away, other)
		}
	}
	return p.risk("%s leads and only %s could take over, which the operator does not manage; "+
		"wait for these members or ask for their replacement: %s", name, foreign, list(away))
}

// handOver moves the leadership away from the target.
func (p *planner) handOver(op Operation) Decision {
	best, _ := p.heir(op.Target)
	if best == "" {
		return p.finish("nobody can take over from %s now", op.Target)
	}
	d := act(p.statement(StepTransfer, op.Target, best), "hand the leadership from %s to %s", op.Target, best)
	d.Stalled = p.overdue(op.Since)
	return d
}

// replaceWith notes a replacement with its successor.
func (p *planner) replaceWith(op Operation) Decision {
	op.Successor = ""
	for _, name := range p.pending() {
		op.Successor = name
		break
	}
	if op.Successor == "" {
		op.Successor = p.take()
		p.member(op.Successor, func(*MemberRecord) {})
	}
	p.operation(&op)
	return p.write("begin to replace %s with %s", op.Target, op.Successor)
}

func (p *planner) replace(op Operation) Decision {
	old, name := op.Target, op.Successor
	if !p.voter(old) {
		if d, ok := p.discard(old); ok {
			return d
		}
		return p.finish("%s is replaced", old)
	}
	if p.learner(old) {
		// A learner of the same name has the promise of this vote, and the
		// server refuses the successor. The statement takes only the learner.
		if d, ok := p.silence(old); ok {
			return d
		}
		return act(p.statement(StepRemoveMember, old, ""), "take the learner out that has the name of %s", old)
	}
	if p.voter(name) {
		// The successor has a vote of its own, so the old one just leaves.
		if !p.allows(old, p.voters(old)) {
			// Another voter has failed meanwhile, and it may need a successor first.
			return p.finish("%s cannot leave now", old)
		}
		return p.takeOut(op)
	}
	if !p.unfit(old) {
		return p.finish("%s does not need a successor any more", old)
	}
	if p.gone(name) || p.left(name) {
		return p.replaceWith(op)
	}
	d, ready := p.bring(name, true)
	switch {
	case !ready:
		return d
	case p.sole(old):
		// Nobody else can lead, so both vote for a moment.
		return act(p.statement(StepAddMember, name, ""), "give %s its vote", name)
	case !p.allows(old, append(p.voters(old), name)):
		return p.risk("%s cannot take over from %s now", name, old)
	case old == p.view.leader:
		return p.handOver(op)
	}
	if d, ok := p.silence(old); ok {
		return d
	}
	d = act(p.statement(StepReplaceMember, old, name), "replace %s with %s", old, name)
	d.Stalled = p.overdue(op.Since)
	return d
}

// renew finds a voter that needs a restart. It changes nobody while a voter
// that already has the wanted settings does not work.
func (p *planner) renew() (Decision, bool) {
	var names []string
	for _, name := range p.voters() {
		m := p.seen.Members[name]
		if m.Set == nil || m.Set.Deleting || !p.intact(name) {
			continue
		}
		if m.Pod != nil && m.Pod.Evict && !m.Pod.Ready && !m.Pod.Deleting && !p.outdated(name) && !p.unreachable(name) && p.mayStop(name) {
			return p.start(Operation{Kind: OperationRestart, Target: name, PodUID: m.Pod.UID}), true
		}
		if p.outdated(name) || p.renews(name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return Decision{}, false
	}
	if d, ok := p.reads(); !ok {
		return d, true
	}
	if bad := p.failing(""); bad != "" && p.renews(bad) {
		names = []string{bad} // Its own restart is what it waits for.
	} else if bad != "" {
		return wait(ReasonMemberAway, "%s has the new settings and does not take part, so nobody else changes", bad), true
	}
	// A pod on a node that does not report cannot stop, so its turn comes when
	// the node is back.
	away := slices.DeleteFunc(slices.Clone(names), func(name string) bool { return !p.unreachable(name) })
	names = slices.DeleteFunc(names, p.unreachable)
	if len(names) == 0 {
		return wait(ReasonMemberAway, "these members change when their node is back: %s", list(away)), true
	}
	// Broken members go first and the leader goes last.
	slices.Reverse(names)
	rank := func(name string) int {
		switch {
		case p.down(name):
			return 0
		case name != p.view.leader:
			return 1
		}
		return 2
	}
	slices.SortStableFunc(names, func(a, b string) int { return rank(a) - rank(b) })
	if d, ok := p.soak(names[0]); ok {
		return d, true
	}
	for _, name := range names {
		if p.mayStop(name) && !p.bound(name) {
			op := Operation{Kind: OperationRestart, Target: name}
			if !p.outdated(name) {
				op.PodUID = p.seen.Members[name].Pod.UID
			}
			return p.start(op), true
		}
	}
	if l := p.view.leader; p.bound(l) && len(names) == 1 && names[0] == l {
		return p.noHeir(l), true
	}
	return p.risk("no member can restart now"), true
}

// renews is true if the pod of a member has to start again although its
// settings are right.
func (p *planner) renews(name string) bool {
	pod := p.seen.Members[name].Pod
	return pod != nil && pod.Renew && !pod.Deleting
}

// unreachable is true if the node of a member does not report. Its server can
// still be healthy, but nobody can stop the pod and start it again.
func (p *planner) unreachable(name string) bool {
	pod := p.seen.Members[name].Pod
	return pod != nil && pod.Process == ProcessUnknown
}

// soak holds a member back for a while if it is the last one of an upgrade and
// still works. The pause counts from the moment when the operator first saw the
// updated pods as they are now, by its own clock. A pod that starts again
// begins it anew.
func (p *planner) soak(last string) (Decision, bool) {
	pod := p.seen.Members[last].Pod
	if pod == nil || pod.Template.Image == p.want.Image || p.want.Soak <= 0 || p.down(last) {
		return Decision{}, false
	}
	if u := p.rec.Update; u != nil && u.From == p.want.Image {
		return Decision{}, false // The way back to an image that the others know well needs no trial.
	}
	next := Update{From: pod.Template.Image, To: p.want.Image}
	if p.rec.Update != nil {
		next = *p.rec.Update
	}
	seen := map[string]Soak{}
	var newest time.Time
	noted := true
	for _, name := range p.voters(last) {
		pod := p.seen.Members[name].Pod
		switch {
		case pod == nil || pod.Template.Image != p.want.Image && p.unreachable(name):
			continue
		case pod.Template.Image != p.want.Image:
			return Decision{}, false // It is not the last one.
		}
		s, ok := next.Soak[name]
		if !ok || s.PodUID != pod.UID || !s.ReadySince.Equal(pod.ReadySince) || s.SeenAt.After(p.seen.Now) {
			s, noted = Soak{PodUID: pod.UID, ReadySince: pod.ReadySince, SeenAt: p.seen.Now}, false
		}
		seen[name] = s
		if s.SeenAt.After(newest) {
			newest = s.SeenAt
		}
	}
	switch {
	case len(seen) == 0:
		return Decision{}, false
	case !noted:
		next.Soak = seen
		p.rec.Update = &next
		return p.write("the pause before %s begins", last), true
	case p.seen.Now.Sub(newest) < p.want.Soak:
		return wait(ReasonSoak, "%s changes last, after a pause of %s", last, p.want.Soak), true
	}
	return Decision{}, false
}

// mayStop is the check before every stop of a voter. One that is down may stop
// if the others are a majority, or if its process does not run at all. A server
// that has just come back can be the one that the others need.
func (p *planner) mayStop(name string) bool {
	if !p.intact(name) {
		return false
	}
	pod := p.seen.Members[name].Pod
	idle := pod == nil || pod.Process == ProcessStopped || p.able(p.voters(name)) >= majority(len(p.view.voters))
	return p.down(name) && idle || p.safe(name) || p.sole(name)
}

func (p *planner) restart(op Operation) Decision {
	name := op.Target
	m := p.seen.Members[name]
	if !p.voter(name) {
		return p.finish("%s has no vote any more", name)
	}
	if !p.intact(name) || m.Replace {
		return p.finish("%s cannot go on with its volume", name)
	}
	if m.Set == nil || m.Set.Deleting {
		d := wait(ReasonStopping, "the old set of %s is being deleted", name)
		d.Stalled = p.overdue(op.Since)
		return d
	}
	use := p.wanted()
	if no, ok := p.reads(); !ok {
		if p.healthy(name) || p.othersUnfit(name) {
			return p.finish("%s keeps its image", name)
		}
		// The wanted image is refused, but the old one can still repair it.
		old, found := p.source(name)
		if !found {
			return no
		}
		use = old
	}
	stop := m.Pod != nil && !m.Pod.Deleting &&
		(m.Pod.Template.Revision != use.revision || m.Pod.UID == op.PodUID)
	if stop {
		if !p.mayStop(name) || p.unreachable(name) {
			return p.finish("%s cannot restart now", name)
		}
		if _, pause := p.soak(name); pause {
			p.rec.Update = p.seen.Record.Update
			return p.finish("the pause before %s begins again", name)
		}
		if name == p.view.leader && !p.sole(name) {
			return p.handOver(op)
		}
	}
	if m.Set.Template.Revision != use.revision {
		return p.apply(name, use, false, "write the new settings of %s", name)
	}
	if stop {
		return act(Step{Kind: StepDeletePod, Member: name, UID: m.Pod.UID}, "restart %s", name)
	}
	if m.Pod != nil && !m.Pod.Deleting && p.healthy(name) && m.Pod.Started && m.Pod.Ready {
		return p.finish("%s runs with its settings", name)
	}
	d := wait(ReasonStarting, "%s does not take part yet", name)
	switch {
	case m.Pod == nil:
		d.Stalled = p.overdue(op.Since)
	case m.Pod.NoNode != "":
		d = wait(ReasonNoNode, "no node takes the pod of %s: %s", name, m.Pod.NoNode)
		d.Stalled = p.overdue(op.Since) && p.overdue(m.Pod.ProgressAt)
	case m.Pod.Deleting:
		d = wait(ReasonStopping, "the old pod of %s stops", name)
		d.Stalled = p.overdue(op.Since)
	default:
		d.Stalled = p.overdue(op.Since) && p.overdue(m.Pod.ProgressAt)
	}
	if d.Stalled {
		if p.othersUnfit(name) {
			return p.finish("%s does not come back, and another voter needs a successor", name)
		}
		d.Reason = ReasonStalled
	}
	return d
}

// othersUnfit is true if another voter needs a successor.
func (p *planner) othersUnfit(name string) bool {
	return slices.ContainsFunc(p.voters(name), p.unfit)
}

// enlarge raises the size of a volume. It disturbs nobody and comes before every
// other work, because a full volume can be what that work waits for.
func (p *planner) enlarge() (Decision, bool) {
	for _, name := range p.names {
		c := p.seen.Members[name].Claim
		// A successor got the size that it can have, and grows as soon as it has a vote.
		votes := p.voter(name) || p.view == nil && has(p.known, name)
		if c != nil && votes && p.intact(name) && c.Size < p.want.StorageSize && !c.Fixed && c.Refused == "" {
			return act(Step{Kind: StepResizeClaim, Member: name, UID: c.UID, Claim: &Claim{Size: p.want.StorageSize}},
				"raise the volume size of %s", name), true
		}
	}
	return Decision{}, false
}

// tidy does small work that disturbs nobody.
func (p *planner) tidy() (Decision, bool) {
	for _, name := range p.names {
		if d, ok := p.label(name); ok {
			return d, true
		}
	}
	for _, name := range p.names {
		m := p.seen.Members[name]
		if m.Claim == nil || m.Claim.Deleting || !p.expired(m.Claim) || p.tolerated() < 1 ||
			m.Claim.Labels.GroupID != p.rec.GroupID ||
			m.Set != nil || p.voter(name) || p.learner(name) || p.listed(m.Claim.Labels.Identity) {
			continue
		}
		return act(Step{Kind: StepDeleteClaim, Member: name, UID: m.Claim.UID},
			"%s left more than seven days ago", name), true
	}
	return Decision{}, false
}

// listed is true if the group still has a member with this identity.
func (p *planner) listed(identity string) bool {
	for _, peers := range []map[string]string{p.view.voters, p.view.learn} {
		for _, id := range peers {
			if id == identity {
				return true
			}
		}
	}
	return false
}
