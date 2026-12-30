package plan

import (
	"slices"
	"strings"
)

// begin decides how a resource without a group and without a record starts.
func (p *planner) begin() Decision {
	job := p.seen.Restore
	if job.State == JobRunning && (p.want.RestoreFrom == "" || job.Backup != p.want.RestoreFrom || p.claimed(job.ClaimUID) == "") {
		return wait(ReasonOldObjects, "a restore job of an earlier resource still runs")
	}
	var claims, alive, grouped []string
	gone, same := true, true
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
		if m.Claim.Labels.GroupID != "" {
			grouped = append(grouped, name)
			same = same && m.Claim.Labels.RestoredFrom == p.want.RestoreFrom
		}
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
	if gone {
		return wait(ReasonOldObjects, "volumes of an earlier group are being deleted: %s", list(claims))
	}
	if p.want.RestoreFrom != "" && len(grouped) > 0 && !same {
		// Claims of a group that began with this backup are the result of this
		// restore, so the planner goes on with them.
		return decide(ReasonVolumesExist, "a restore makes a new group, but these claims belong to another one: %s; "+
			"use another name or delete these claims for the restore, or make the resource again without restoreFrom to go on with that group", list(grouped))
	}
	if len(alive) == 0 {
		return decide(ReasonMajorityLost, "only volumes of former members are left; use another name or delete these claims: %s", list(claims))
	}
	for _, name := range p.names {
		if c := p.seen.Members[name].Claim; c != nil && !c.Deleting {
			p.member(name, func(m *MemberRecord) { m.ClaimUID = c.UID })
		}
	}
	p.rec.NextMember = next
	founder := ""
	if job.State != JobNone && job.Backup == p.want.RestoreFrom {
		// The job names its claim.
		founder = p.claimed(job.ClaimUID)
	}
	done := founder != "" && job.State == JobDone
	if founder == "" && len(alive) == 1 && p.seen.Members[alive[0]].Claim.Labels.RestoredFrom == p.want.RestoreFrom {
		// The other volumes come after the restore, so this is the one of the
		// founder, and its job is missing. A repeat changes nothing if the
		// backup is there already.
		founder = alive[0]
	}
	switch ids := p.groups(); {
	case len(ids) == 1:
		p.rec.GroupID = ids[0]
	case p.want.RestoreFrom != "" && slices.Contains(alive, founder):
		// The restore goes on where it was.
		b := &Bootstrap{Mode: BootstrapRestore, Founder: founder, Members: alive, Restored: done}
		for len(b.Members) < p.want.Members {
			name := p.take()
			p.member(name, func(*MemberRecord) {})
			b.Members = append(b.Members, name)
		}
		p.rec.Bootstrap = b
		return p.write("go on with the restore on %s", founder)
	default:
		p.rec.Bootstrap = &Bootstrap{Mode: BootstrapAdopt, Members: alive}
	}
	return p.write("take over the volumes of %s", list(alive))
}

// claimed returns the member whose claim has this UID.
func (p *planner) claimed(uid string) string {
	for _, name := range p.names {
		if c := p.seen.Members[name].Claim; c != nil && uid != "" && c.UID == uid {
			return name
		}
	}
	return ""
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
		return p.search(b, decide(ReasonNoGroup, "claims exist, but none of them has a group: %s; "+
			"use another name or delete these claims", list(b.Members)))
	}
	if p.lost(b.Founder) {
		// It may have made the group before, so the others are asked first.
		return p.search(b, decide(ReasonFounderLost, "the volume of the founder %s is gone, and nobody else knows a group; "+
			"use another name or delete these claims: %s", b.Founder, list(p.owners())))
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
	for _, name := range p.names {
		// A member that is out of the plan would still join, and the founder
		// would not know it.
		if !slices.Contains(b.Members, name) {
			if d, ok := p.dismiss(name); ok {
				return d
			}
		}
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

// restore fills the founder's volume. No server has ever started on it. Only
// a job for this claim and this backup counts.
func (p *planner) restore(b Bootstrap) Decision {
	m, job := p.seen.Members[b.Founder], p.seen.Restore
	mine := job.ClaimUID == m.Claim.UID && job.Backup == p.want.RestoreFrom
	switch {
	case m.Set != nil || m.Pod != nil:
		return decide(ReasonOldObjects, "a server exists on the volume of %s before the restore; delete its set", b.Founder)
	case mine && job.State == JobDone:
		b.Restored = true
		p.rec.Bootstrap = &b
		return p.write("the backup is restored")
	case mine && job.State == JobRunning:
		return wait(ReasonRestoring, "the restore job runs")
	case mine && job.State == JobFailed:
		return decide(ReasonRestoreFailed, "the restore job failed; delete it to try again")
	case job.State == JobRunning:
		return wait(ReasonOldObjects, "a restore job of another claim or backup still runs")
	}
	return act(Step{Kind: StepRunRestore, Member: b.Founder, UID: m.Claim.UID}, "restore the backup on %s", b.Founder)
}

// owners lists the members whose claims exist.
func (p *planner) owners() []string {
	var out []string
	for _, name := range p.names {
		if p.seen.Members[name].Claim != nil {
			out = append(out, name)
		}
	}
	return out
}

// launch starts servers of a group that nobody has seen yet. Only the founder
// may create it, and only on the claim that was noted for it. The others
// start first. The founder gets its flag when all of them have answered that
// they know no group, which is also what the founder itself waits for.
//
// After a restore the founder comes first, without the flag. Its volume can
// belong to one node, and another member could take the place there.
func (p *planner) launch(names []string, founder string) Decision {
	if m := p.seen.Members[founder]; founder != "" && p.rec.Bootstrap.Mode == BootstrapRestore && (m.Set == nil || !m.Set.Template.Start.Create) {
		if d, ok := p.launchOne(founder, Start{Peers: names}); ok {
			return d
		}
		if m.Server == nil {
			return p.starting(names)
		}
	}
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
	case m.Pod == nil || m.Pod.Deleting || !p.intact(name) || same(m.Pod.Template, t):
		return Decision{}, false
	}
	// A server that waits belongs to no group, so its stop costs nothing.
	if m.Server != nil && m.Server.State == ServerWaiting || p.down(name) {
		return act(Step{Kind: StepDeletePod, Member: name, UID: m.Pod.UID}, "start %s with its new settings", name), true
	}
	return Decision{}, false
}

// starting says what the servers wait for.
func (p *planner) starting(names []string) Decision {
	var silent, waits []string
	stalled := false
	for _, name := range names {
		m := p.seen.Members[name]
		switch s := m.Server; {
		case s == nil:
			silent = append(silent, name)
		case s.State == ServerWaiting || s.State == ServerJoining:
			waits = append(waits, name+" waits: "+s.why())
		default:
			continue
		}
		stalled = stalled || m.Pod != nil && p.overdue(m.Pod.ProgressAt)
	}
	text := "the servers look for each other"
	if len(silent) > 0 {
		text = "no answer yet from " + list(silent)
	}
	if len(waits) > 0 {
		text += "; " + strings.Join(waits, "; ")
	}
	d := wait(ReasonStarting, "%s", text)
	d.Stalled = stalled
	return d
}

// why is what a server without a group says about itself.
func (s *Server) why() string {
	switch {
	case s.Reason == "":
		return "it gives no reason"
	case s.Detail == "":
		return s.Reason
	}
	return s.Reason + " (" + s.Detail + ")"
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

// raise gives every planned member of a new group its vote. The server gives
// votes by itself too, but it holds back a vote that makes an even number
// while a voter is away. A voter that needs a successor ends the bootstrap,
// because only the usual work replaces it.
func (p *planner) raise() Decision {
	b := *p.rec.Bootstrap
	if i := slices.IndexFunc(p.voters(), p.unfit); i >= 0 {
		p.rec.Bootstrap = nil
		return p.write("%s needs a successor before the group is complete", p.voters()[i])
	}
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
		if !p.canGrow() {
			return p.risk("%s gets no vote now", name)
		}
		return act(p.statement(StepAddMember, name, ""), "give %s its vote", name)
	}
	p.rec.Bootstrap = nil
	return p.write("the group is complete")
}

// remove takes everything away that the deleted resource does not keep. A
// claim that is not in the record belongs to somebody else and stays.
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
	var claims, foreign []string
	for _, name := range p.names {
		m := p.seen.Members[name]
		if m.Claim != nil && !p.owns(name) {
			foreign = append(foreign, name)
			continue
		}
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
	return act(Step{Kind: StepRemoveFinalizer}, "no volume of this group is left; claims that are not of this group: %s", list(foreign))
}

// owns is true if the claim of a member is the one in the record and has no
// other group on it.
func (p *planner) owns(name string) bool {
	c, uid := p.seen.Members[name].Claim, p.rec.Members[name].ClaimUID
	return c != nil && uid != "" && c.UID == uid && (c.Labels.GroupID == "" || c.Labels.GroupID == p.rec.GroupID)
}
