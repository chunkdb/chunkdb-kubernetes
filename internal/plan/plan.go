package plan

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const (
	// patience is how long work may stand still before it counts as stalled.
	patience = 30 * time.Minute
	// keepRetired is how long the claim of a member that left stays.
	keepRetired = 7 * 24 * time.Hour
)

type planner struct {
	want  Desired
	seen  Observed
	rec   Record
	names []string // every seen name that belongs to the operator
	view  *view
	// known are the last known voters if there is no view, and next are those
	// that a change of the members makes. told is true if they come from a
	// member and not from the record.
	known, next map[string]string
	told        bool
}

// Next names the next step for one observation. It does not change its
// arguments. The caller runs the step, observes again and calls Next again.
//
// The caller keeps three rules that a pure function cannot keep.
//   - It asks the servers first and reads the objects after that, never the
//     other way round. A server still answers while its pod is being deleted,
//     so an older look at the pods would count a voter that is about to stop.
//     It looks once more in this order right before StepDeletePod, StepStopSet,
//     StepTransfer and each change of the members, and runs the step only if
//     Next names the same one.
//   - Every change of an object carries the version that was observed.
//   - Observed.Now does not jump. The caller compares it with the clock of the
//     API server and with its own steady clock. If they differ by more than
//     some minutes, it does not call Next. A clock that is days ahead would
//     delete the volume of a former member too early.
func Next(want Desired, seen Observed) Decision {
	p := &planner{want: want, seen: seen, rec: seen.Record}
	for name := range seen.Members {
		if p.number(name) >= 0 {
			p.names = append(p.names, name)
		}
	}
	p.order(p.names)
	if p.view = p.lead(); p.view == nil {
		p.known, p.next, p.told = p.recall()
	}

	d := p.decide()
	d.Warnings = p.warnings()
	if r := seen.Refusal; r.Text != "" && r.Kind == d.Step.Kind && r.Member == d.Step.Member {
		d.Message += "; the server refused the last attempt: " + r.Text
	}
	if (d.Step.Kind.acts() || d.NeedsDecision) && !seen.Direct {
		// A cache can be old. No step and no question may come from it.
		d.NeedsDecision = false
		d.Step = Step{Kind: StepRefresh}
	}
	return d
}

func (p *planner) decide() Decision {
	switch {
	case !p.seen.Lease:
		return wait(ReasonNoLease, "the operator holds no fresh lease")
	case p.want.Paused:
		return wait(ReasonPaused, "the resource is paused")
	case p.want.Deleted:
		return p.remove()
	case p.want.Members < 1 || p.want.Group == "" || p.want.Revision == "":
		return wait(ReasonInvalid, "the resource needs a name, a revision and at least one member")
	}
	if ids := p.groups(); len(ids) > 1 {
		return decide(ReasonTwoGroups, "volumes or servers belong to different groups: %s; delete the claims of the wrong group", list(ids))
	}
	if p.rec.GroupID != "" {
		return p.keep()
	}
	if p.rec.Bootstrap == nil {
		return p.begin()
	}
	return p.found()
}

// groups returns every group ID in sight.
func (p *planner) groups() []string {
	ids := map[string]bool{}
	if p.rec.GroupID != "" {
		ids[p.rec.GroupID] = true
	}
	for _, name := range p.names {
		m := p.seen.Members[name]
		if m.Claim != nil && m.Claim.Labels.GroupID != "" {
			ids[m.Claim.Labels.GroupID] = true
		}
		if m.Server != nil && m.Server.State != ServerWaiting && m.Server.GroupID != "" {
			ids[m.Server.GroupID] = true
		}
	}
	return slices.Sorted(maps.Keys(ids))
}

func wait(r Reason, format string, a ...any) Decision {
	return Decision{Step: Step{Kind: StepWait}, Reason: r, Message: fmt.Sprintf(format, a...)}
}

func decide(r Reason, format string, a ...any) Decision {
	d := wait(r, format, a...)
	d.NeedsDecision = true
	return d
}

func act(s Step, format string, a ...any) Decision {
	return Decision{Step: s, Reason: ReasonStep, Message: fmt.Sprintf(format, a...)}
}

func list(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, ", ")
}

// overdue is true if nothing has moved since t for too long.
func (p *planner) overdue(t time.Time) bool { return p.seen.Now.Sub(t) >= patience }

// write stores a changed record.
func (p *planner) write(format string, a ...any) Decision {
	rec := p.rec
	return act(Step{Kind: StepWriteRecord, Record: &rec}, format, a...)
}

// member changes the note about one member in a copy of the record.
func (p *planner) member(name string, change func(*MemberRecord)) {
	p.rec.Members = maps.Clone(p.rec.Members)
	if p.rec.Members == nil {
		p.rec.Members = map[string]MemberRecord{}
	}
	m := p.rec.Members[name]
	change(&m)
	p.rec.Members[name] = m
}

// operation replaces the work in progress.
func (p *planner) operation(op *Operation) {
	if op != nil {
		c := *op
		c.Since = p.seen.Now
		op = &c
	}
	p.rec.Operation = op
}

// take reserves the next member name. A name is never used twice.
func (p *planner) take() string {
	name := p.name(p.rec.NextMember)
	p.rec.NextMember++
	return name
}

// able is what an image can read: the newest version of a log entry and the
// feature bits. It is false if nobody knows. A server that runs the image tells
// it, and the record remembers it of the old image of an upgrade.
func able(o Observed, image string) (reads, knows uint64, known bool) {
	for _, m := range o.Members {
		if m.Pod != nil && m.Pod.Template.Image == image && m.Server != nil && m.Server.EntryVersion != 0 {
			return m.Server.EntryVersion, m.Server.KnownFeatures, true
		}
	}
	if u := o.Record.Update; u != nil && u.From == image && u.Reads != 0 {
		return u.Reads, u.Knows, true
	}
	return 0, 0, false
}

// uses is what the log and the directories of the group need. The version is
// zero if no server ever told it.
func uses(o Observed) (version, features uint64) {
	version, features = o.Record.LogVersion, o.Record.LogFeatures
	for _, m := range o.Members {
		if m.Server != nil {
			version, features = max(version, m.Server.LogVersion), features|m.Server.LogFeatures
		}
	}
	return version, features
}

// ran is true if a voter runs an image or was ready with it.
func ran(o Observed, image string, voter func(string) bool) bool {
	for name, m := range o.Members {
		if m.Pod != nil && m.Pod.Template.Image == image && (m.Server != nil || !m.Pod.ReadySince.IsZero()) && voter(name) {
			return true
		}
	}
	return false
}

// reads is true if servers with the wanted image can open the log. If not,
// the decision says why. What the servers report counts first. A voter with this
// image proves nothing beside it: the log can have got something new while that
// voter was stopped, and then it cannot start again.
func (p *planner) reads() (Decision, bool) {
	image := p.want.Image
	version, features := uses(p.seen)
	if reads, knows, known := able(p.seen, image); known && version != 0 {
		if version <= reads && features&^knows == 0 {
			return Decision{}, true
		}
		return decide(ReasonRollbackRefused, "the log uses entries or features that %s does not know; set a newer image", image), false
	}
	if ran(p.seen, image, func(name string) bool { return p.voter(name) || p.view == nil && has(p.known, name) }) {
		return Decision{}, true
	}
	if u := p.rec.Update; u != nil && u.From == image {
		return decide(ReasonRollbackRefused, "no voter runs %s any more, and nobody knows whether it can read the log; set a newer image", image), false
	}
	newest := p.rec.Release
	for _, m := range p.seen.Members {
		if m.Server != nil && newest.older(m.Server.Release) {
			newest = m.Server.Release
		}
	}
	if p.want.Release != (Release{}) && p.want.Release.older(newest) {
		return decide(ReasonDowngradeRefused, "the group runs %d.%d, and %d.%d is older; set a newer image",
			newest.Major, newest.Minor, p.want.Release.Major, p.want.Release.Minor), false
	}
	return Decision{}, true
}

// CanReturn is true if an upgrade can still go back to its old image. What the
// servers report counts. Only if they tell nothing, a voter that still runs the
// old image does.
func CanReturn(o Observed) bool {
	u := o.Record.Update
	if u == nil {
		return false
	}
	version, features := uses(o)
	if reads, knows, known := able(o, u.From); known && version != 0 {
		return version <= reads && features&^knows == 0
	}
	return ran(o, u.From, func(name string) bool { return o.Record.Members[name].Voter })
}

// older compares the major and the minor number.
func (r Release) older(than Release) bool {
	return r.Major < than.Major || r.Major == than.Major && r.Minor < than.Minor
}

func (p *planner) warnings() []Warning {
	var out []Warning
	add := func(r Reason, name, format string, a ...any) {
		out = append(out, Warning{Reason: r, Member: name, Message: fmt.Sprintf(format, a...)})
	}
	for _, name := range p.names {
		m := p.seen.Members[name]
		if p.unreachable(name) && p.left(name) {
			add(ReasonPodKept, name, "the member has left, but its pod stays until its node reports; delete the node if it does not come back")
		} else if p.unreachable(name) {
			text := "the node does not report; ask for a replacement if it does not come back"
			if m.Pod.Deleting {
				text = "the node does not report, so nobody stops the pod; ask for a replacement if it does not come back"
			}
			add(ReasonNodeUnknown, name, "%s", text)
		}
		if c := m.Claim; c != nil {
			if c.Size < p.want.StorageSize && c.Labels.RetiredAt.IsZero() {
				switch {
				case c.Fixed:
					add(ReasonVolumeFixed, name, "the storage cannot grow, so the volume keeps its size")
				case c.Refused != "":
					add(ReasonVolumeFixed, name, "the volume keeps its size for now: %s", c.Refused)
				}
			}
			if p.want.Deleted && p.want.DeleteVolumes && !p.owns(name) {
				add(ReasonVolumeKept, name, "the claim is not of this group, so it stays; delete it by hand if nobody needs it")
			}
			if p.view != nil && p.expired(c) && p.tolerated() < 1 {
				add(ReasonVolumeKept, name, "the volume of this former member stays, because the group tolerates no failure")
			}
		}
	}
	names := p.members()
	if len(names) == 0 && p.rec.GroupID != "" {
		names = slices.DeleteFunc(slices.Clone(p.names), p.left) // Nobody knows the voters.
	}
	for _, name := range names {
		m := p.seen.Members[name]
		switch {
		case p.number(name) < 0:
			add(ReasonForeignMember, name, "the operator did not make this member and does not manage it")
		case p.lost(name):
			add(ReasonVolumeLost, name, "the volume is lost")
		case m.Claim != nil && m.Claim.Deleting:
			add(ReasonVolumeLost, name, "somebody deleted the claim, so the volume goes away with the pod")
		case p.healthy(name):
		case p.empty(name):
			add(ReasonVolumeEmpty, name, "the server runs on an empty volume; ask for a replacement if the old one is lost")
		case p.unreachable(name):
			// It is in the list already.
		case m.Pod != nil && m.Pod.NoNode != "":
			add(ReasonMemberAway, name, "no node takes its pod: %s", m.Pod.NoNode)
		default:
			add(ReasonMemberAway, name, "the member does not take part")
		}
	}
	return out
}

// members returns the listed voters, or the last known ones.
func (p *planner) members() []string {
	if p.view != nil {
		return p.voters()
	}
	var out []string
	for name := range p.known {
		out = append(out, name)
	}
	p.order(out)
	return out
}

func (p *planner) expired(c *Claim) bool {
	return !c.Labels.RetiredAt.IsZero() && p.seen.Now.Sub(c.Labels.RetiredAt) >= keepRetired
}
