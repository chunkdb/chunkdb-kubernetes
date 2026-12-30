package plan

import (
	"slices"
)

// begin decides how a resource without a group and without a record starts.
func (p *planner) begin() Decision {
	var claims, alive []string
	restored, gone := false, true
	next := 0
	for _, name := range p.names {
		m := p.seen.Members[name]
		next = max(next, p.number(name)+1)
		if m.Claim == nil {
			continue
		}
		claims = append(claims, name)
		next = max(next, m.Claim.Labels.NextMember)
		if m.Claim.Deleting {
			continue
		}
		gone = false
		restored = restored || m.Claim.Labels.RestoredFrom == p.want.RestoreFrom
		if m.Claim.Labels.RetiredAt.IsZero() {
			alive = append(alive, name)
		}
	}
	if len(claims) == 0 {
		if len(p.names) > 0 {
			return wait(ReasonOldObjects, "objects of an earlier group still exist: %s", list(p.names))
		}
		mode := BootstrapCreate
		if p.want.RestoreFrom != "" {
			mode = BootstrapRestore
		}
		b := &Bootstrap{Mode: mode, Founder: p.name(0)}
		for n := range p.want.Members {
			b.Members = append(b.Members, p.name(n))
			p.member(p.name(n), func(*MemberRecord) {})
		}
		p.rec.Bootstrap, p.rec.NextMember = b, p.want.Members
		return p.write("plan a new group with %s as founder", b.Founder)
	}
	if len(alive) == 0 {
		if gone {
			return wait(ReasonOldObjects, "volumes of an earlier group are being deleted: %s", list(claims))
		}
		return decide(ReasonMajorityLost, "only volumes of former members are left: %s", list(claims))
	}
	if p.want.RestoreFrom != "" && !restored {
		return decide(ReasonVolumesExist, "a restore needs a new group, but volumes exist: %s", list(claims))
	}
	for _, name := range alive {
		c := p.seen.Members[name].Claim
		p.member(name, func(m *MemberRecord) { m.ClaimUID = c.UID })
	}
	p.rec.NextMember = next
	if ids := p.groups(); len(ids) == 1 {
		p.rec.GroupID = ids[0]
	} else {
		p.rec.Bootstrap = &Bootstrap{Mode: BootstrapAdopt, Members: alive}
	}
	return p.write("take over the volumes of %s", list(alive))
}

// found brings a planned group to life. No group ID is known yet.
func (p *planner) found() Decision {
	b := *p.rec.Bootstrap
	if ids := p.groups(); len(ids) == 1 {
		p.rec.GroupID = ids[0]
		if b.Mode == BootstrapAdopt {
			p.rec.Bootstrap = nil
		}
		return p.write("the group has the ID %s", ids[0])
	}
	if !p.seen.Shared {
		return act(Step{Kind: StepApplyShared}, "make the secrets and the certificate")
	}
	if b.Mode == BootstrapAdopt {
		return p.search(b, decide(ReasonNoGroup, "volumes exist, but none of %s belongs to a group", list(b.Members)))
	}
	if p.lost(b.Founder) {
		// It may have made the group before, so the others are asked first.
		return p.search(b, decide(ReasonFounderLost, "the volume of the founder %s is gone, and nobody else knows a group", b.Founder))
	}
	if d, ok := p.trim(b); ok {
		return d
	}
	if b.Mode == BootstrapRestore && !b.Restored {
		if d, ok := p.claims([]string{b.Founder}); ok {
			return d
		}
		return p.restore(b)
	}
	if d, ok := p.claims(b.Members); ok {
		return d
	}
	return p.launch(b.Members, b.Founder)
}

// trim takes members out of the plan that cannot take part any more.
func (p *planner) trim(b Bootstrap) (Decision, bool) {
	for i := len(b.Members) - 1; i >= 0; i-- {
		name := b.Members[i]
		if name == b.Founder && p.rec.GroupID == "" || p.voter(name) ||
			!p.gone(name) && !p.left(name) && len(b.Members) <= p.want.Members {
			continue
		}
		b.Members = slices.Delete(slices.Clone(b.Members), i, i+1)
		p.rec.Bootstrap = &b
		return p.write("go on without %s", name), true
	}
	return Decision{}, false
}

// gone is true if a member without a vote cannot be used.
func (p *planner) gone(name string) bool {
	c := p.seen.Members[name].Claim
	return p.lost(name) || c != nil && c.Deleting || p.seen.Members[name].Replace
}

// claims creates the claims and notes their UIDs before any server starts.
func (p *planner) claims(names []string) (Decision, bool) {
	write := false
	for _, name := range names {
		if p.rec.Members[name].ClaimUID != "" {
			continue
		}
		d, ok := p.claim(name)
		if ok && d.Step.Kind != StepWriteRecord {
			return d, true
		}
		write = write || ok
	}
	if write {
		return p.write("note the volumes of %s", list(names)), true
	}
	return Decision{}, false
}

// claim creates the claim of one member or notes its UID.
func (p *planner) claim(name string) (Decision, bool) {
	c := p.seen.Members[name].Claim
	switch {
	case p.rec.Members[name].ClaimUID != "":
		return Decision{}, false
	case c == nil:
		return act(Step{Kind: StepCreateClaim, Member: name, Claim: &Claim{
			Class: p.want.StorageClass, Size: p.want.StorageSize,
			Labels: Labels{NextMember: p.rec.NextMember, RestoredFrom: p.want.RestoreFrom},
		}}, "make the volume of %s", name), true
	case c.Deleting:
		return wait(ReasonOldObjects, "the volume of %s is being deleted", name), true
	}
	p.member(name, func(m *MemberRecord) { m.ClaimUID = c.UID })
	return p.write("note the volume of %s", name), true
}

// restore fills the founder's volume. No server has ever started on it.
func (p *planner) restore(b Bootstrap) Decision {
	m := p.seen.Members[b.Founder]
	switch {
	case m.Set != nil || m.Pod != nil:
		return decide(ReasonOldObjects, "a server exists on the volume of %s before the restore", b.Founder)
	case p.seen.Restore == JobDone:
		b.Restored = true
		p.rec.Bootstrap = &b
		return p.write("the backup is restored")
	case p.seen.Restore == JobRunning:
		return wait(ReasonRestoring, "the restore job runs")
	case p.seen.Restore == JobFailed:
		return decide(ReasonRestoreFailed, "the restore job failed; delete it to try again")
	}
	return act(Step{Kind: StepRunRestore, Member: b.Founder, UID: m.Claim.UID}, "restore the backup on %s", b.Founder)
}

// launch starts servers of a group that nobody has seen yet. Only the founder
// may create it, and only on the claim that was noted for it. The others
// start first. The founder gets its flag when all of them have answered that
// they know no group, which is also what the founder itself waits for.
func (p *planner) launch(names []string, founder string) Decision {
	for _, name := range names {
		if name == founder || !p.hasClaim(name) {
			continue
		}
		if d, ok := p.launchOne(name, Start{Peers: names}); ok {
			return d
		}
	}
	if founder == "" {
		return p.starting(names)
	}
	for _, name := range names {
		s := p.seen.Members[name].Server
		if name != founder && (s == nil || s.State != ServerWaiting) {
			return p.starting(names)
		}
	}
	if d, ok := p.launchOne(founder, Start{Create: true, Peers: names}); ok {
		return d
	}
	return p.starting(names)
}

func (p *planner) launchOne(name string, start Start) (Decision, bool) {
	m, t := p.seen.Members[name], p.template(start)
	switch {
	case m.Set != nil && m.Set.Deleting:
		return wait(ReasonStopping, "the old set of %s is being deleted", name), true
	case m.Set == nil || m.Set.Stopped || !same(m.Set.Template, t):
		return act(Step{Kind: StepApplySet, Member: name, Template: &t}, "start %s", name), true
	case m.Pod == nil || m.Pod.Deleting || same(m.Pod.Template, t):
		return Decision{}, false
	}
	// A server that waits belongs to no group, so its stop costs nothing.
	if m.Server != nil && m.Server.State == ServerWaiting || p.down(name) {
		return act(Step{Kind: StepDeletePod, Member: name, UID: m.Pod.UID}, "start %s with its new settings", name), true
	}
	return Decision{}, false
}

// starting says which servers do not answer yet.
func (p *planner) starting(names []string) Decision {
	var silent []string
	stalled := false
	for _, name := range names {
		m := p.seen.Members[name]
		if m.Server == nil {
			silent = append(silent, name)
			stalled = stalled || m.Pod != nil && p.overdue(m.Pod.ProgressAt)
		}
	}
	d := wait(ReasonStarting, "the servers look for each other")
	if len(silent) > 0 {
		d = wait(ReasonStarting, "no answer yet from %s", list(silent))
	}
	d.Stalled = stalled
	return d
}

func (p *planner) template(s Start) Template {
	return Template{Image: p.want.Image, Revision: p.want.Revision, Start: s}
}

func same(a, b Template) bool {
	return a.Revision == b.Revision && a.Start.Create == b.Start.Create &&
		a.Start.GroupID == b.Start.GroupID && a.Start.Learner == b.Start.Learner &&
		slices.Equal(a.Start.Peers, b.Start.Peers)
}

// search starts the servers on the volumes that are there and asks them for a
// group. It never lets them create one. If nobody has a group, it returns none.
func (p *planner) search(b Bootstrap, none Decision) Decision {
	d := p.launch(b.Members, "")
	if d.Step.Kind != StepWait {
		return d
	}
	for _, name := range b.Members {
		s := p.seen.Members[name].Server
		if !p.hasClaim(name) {
			continue
		}
		if s == nil || s.State != ServerWaiting {
			return d
		}
	}
	return none
}

// hasClaim is true if the noted claim of a member is there.
func (p *planner) hasClaim(name string) bool {
	return p.rec.Members[name].ClaimUID != "" && !p.lost(name)
}

// raise waits until every planned member of a new group has its vote.
func (p *planner) raise() Decision {
	b := *p.rec.Bootstrap
	if d, ok := p.trim(b); ok {
		return d
	}
	for _, name := range b.Members {
		if p.voter(name) {
			continue
		}
		if d, ready := p.bring(name, false); !ready {
			return d
		}
		return wait(ReasonJoining, "%s has caught up and gets its vote", name)
	}
	p.rec.Bootstrap = nil
	return p.write("the group is complete")
}

// remove takes everything away that the deleted resource does not keep.
func (p *planner) remove() Decision {
	if !p.want.DeleteVolumes {
		for _, name := range p.names {
			if d, ok := p.label(name); ok {
				return d
			}
		}
		return act(Step{Kind: StepRemoveFinalizer}, "the volumes stay")
	}
	for _, name := range p.names {
		if d, ok := p.dismiss(name); ok {
			return d
		}
	}
	var claims []string
	for _, name := range p.names {
		m := p.seen.Members[name]
		if m.Pod != nil {
			return wait(ReasonStopping, "the pod of %s still exists", name)
		}
		if m.Claim == nil {
			continue
		}
		claims = append(claims, name)
		if !m.Claim.Deleting {
			return act(Step{Kind: StepDeleteClaim, Member: name, UID: m.Claim.UID}, "delete the volume of %s", name)
		}
	}
	if len(claims) > 0 {
		return wait(ReasonStopping, "the volumes of %s are being deleted", list(claims))
	}
	return act(Step{Kind: StepRemoveFinalizer}, "nothing is left")
}
