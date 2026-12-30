package plan

import (
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// maxLag is how far a healthy member may be behind. The server uses the same
// number for failures_tolerated.
const maxLag = 1024

// view is the state of the group as its leader sees it. It exists only if a
// majority of the voters confirms the leader with their own answers. A leader
// that lost its group without noticing gets no view.
type view struct {
	leader string
	term   uint64
	answer *Server
	voters map[string]string // name to identity
	learn  map[string]string
	joint  bool
	// changes are the changes of the members that are on their way. While there
	// is one, no pod stops and no other change begins.
	changes []string
}

func identities(peers []Peer) map[string]string {
	m := make(map[string]string, len(peers))
	for _, p := range peers {
		m[p.Name] = p.Identity
	}
	return m
}

// moving describes each change that blocks. Only a kind and a state that the
// planner knows to be harmless do not block.
func moving(s *Server) []string {
	var out []string
	for _, c := range s.Changes {
		if c.Kind == "replace" && c.State == ChangeWaiting {
			continue
		}
		if c.Kind == "" || c.State == "" {
			out = append(out, "one that the leader does not explain")
			continue
		}
		text := c.Kind + " " + c.Member.Name
		if c.Successor.Name != "" {
			text += " with " + c.Successor.Name
		}
		out = append(out, text+" ("+string(c.State)+")")
	}
	if len(out) == 0 && len(s.Incoming) > 0 {
		out = append(out, "new voters")
	}
	return out
}

func majority(n int) int { return n/2 + 1 }

// lead finds the confirmed leader.
func (p *planner) lead() *view {
	if p.rec.GroupID == "" {
		return nil
	}
	var best *view
	for _, name := range slices.Sorted(maps.Keys(p.seen.Members)) {
		s := p.seen.Members[name].Server
		if s == nil || s.State != ServerMember || !s.Leads || s.Fenced ||
			s.GroupID != p.rec.GroupID || s.Configuration < p.rec.Configuration {
			continue
		}
		v := &view{
			leader: name, term: s.Term, answer: s,
			voters: identities(s.Voters), learn: identities(s.Learners),
			joint: len(s.Incoming) > 0, changes: moving(s),
		}
		if !p.confirmed(v, v.voters) || v.joint && !p.confirmed(v, identities(s.Incoming)) {
			continue
		}
		if best == nil || v.term > best.term {
			best = v
		}
	}
	return best
}

// confirmed is true if a majority of the voters belongs to this leader. The
// operator may have no way to a foreign voter, so the leader's word counts for
// it, unless a voter has seen a newer term.
func (p *planner) confirmed(v *view, voters map[string]string) bool {
	n, words := 0, 0
	for name, identity := range voters {
		s := p.seen.Members[name].Server
		switch {
		case p.follows(v, name, identity):
			n++
		case s != nil && s.State == ServerMember && s.GroupID == p.rec.GroupID && s.Identity == identity && s.Term > v.term:
			words = -len(voters)
		case s == nil && p.number(name) < 0 && counts(v.answer.Progress, name, identity):
			words++
		}
	}
	return len(voters) > 0 && n+max(0, words) >= majority(len(voters))
}

// counts is true if the leader counts a member for failures_tolerated. The
// connection alone is not enough.
func counts(progress []Progress, name, identity string) bool {
	return slices.ContainsFunc(progress, func(m Progress) bool {
		return m.Name == name && m.Identity == identity && m.Connected && m.Matched > 0 && m.Lag <= maxLag && !m.NeedsSnapshot
	})
}

// follows is true if the member itself says that it belongs to this leader.
func (p *planner) follows(v *view, name, identity string) bool {
	s := p.seen.Members[name].Server
	return s != nil && s.State == ServerMember && s.GroupID == p.rec.GroupID &&
		s.Identity == identity && s.Term == v.term && s.Leader == v.leader
}

func (p *planner) voter(name string) bool {
	return p.view != nil && has(p.view.voters, name)
}

func (p *planner) learner(name string) bool {
	return p.view != nil && has(p.view.learn, name)
}

func has[V any](m map[string]V, name string) bool {
	_, ok := m[name]
	return ok
}

// identity is the identity of a listed member.
func (p *planner) identity(name string) string {
	if p.view == nil {
		return ""
	}
	if id, ok := p.view.voters[name]; ok {
		return id
	}
	return p.view.learn[name]
}

// connected is the leader's word about a member.
func (p *planner) connected(name string) (m Progress, ok bool) {
	if name == p.view.leader {
		return Progress{Name: name, Connected: true}, true
	}
	for _, m := range p.view.answer.Progress {
		if m.Name == name && m.Identity == p.identity(name) {
			return m, m.Connected
		}
	}
	return Progress{}, false
}

// counted is counts for the confirmed leader.
func (p *planner) counted(name string) bool {
	return name == p.view.leader || counts(p.view.answer.Progress, name, p.identity(name))
}

// healthy is true if the leader and the member agree that the member can
// confirm writes, now and in a moment. The pod is read after the answer, so it
// tells more: a pod that is gone, that stops or that has not started since says
// that the answer came from a server that ends. Only the leader's word counts
// for a foreign member, because the operator may have no way to it.
func (p *planner) healthy(name string) bool {
	if !p.voter(name) && !p.learner(name) || !p.counted(name) {
		return false
	}
	if p.number(name) < 0 {
		return true
	}
	pod := p.seen.Members[name].Pod
	return pod != nil && !pod.Deleting && pod.Started && p.follows(p.view, name, p.identity(name))
}

// able counts the healthy members.
func (p *planner) able(names []string) int {
	n := 0
	for _, name := range names {
		if p.healthy(name) {
			n++
		}
	}
	return n
}

// quorumWith is true if the healthy members among voters are a majority.
func (p *planner) quorumWith(voters []string) bool {
	return len(voters) > 0 && p.able(voters) >= majority(len(voters))
}

// works is true if a member confirms writes now, also if its pod has to go and
// waits for a node that does not report. Nobody knows for how long. So it
// counts when a change makes the group stronger, and never before a stop. A
// pod that is gone does not count: the server can have stopped after its answer.
func (p *planner) works(name string) bool {
	return p.healthy(name) || p.held(name) && p.seen.Members[name].Pod != nil && p.counted(name) && p.follows(p.view, name, p.identity(name))
}

// held is true if nobody stops the server of a member although its pod is
// gone or has to go.
func (p *planner) held(name string) bool {
	pod := p.seen.Members[name].Pod
	return p.number(name) >= 0 && (pod == nil || pod.Deleting && p.unreachable(name))
}

// working is true if a majority of the voters confirms writes now.
func (p *planner) working(voters []string) bool {
	n := 0
	for _, name := range voters {
		if p.works(name) {
			n++
		}
	}
	return len(voters) > 0 && n >= majority(len(voters))
}

// allows is true if the group can take a change to these voters that takes
// one of them out. The change itself needs a majority of the present voters
// too. If a voter goes that can stay, only healthy ones count.
func (p *planner) allows(out string, next []string) bool {
	if p.counted(out) && !p.held(out) {
		return p.quorumWith(p.voters()) && p.quorumWith(next)
	}
	return p.working(p.voters()) && p.working(next)
}

// voters returns the voters without some names, in a fixed order.
func (p *planner) voters(without ...string) []string {
	if p.view == nil {
		return nil
	}
	var out []string
	for name := range p.view.voters {
		if !slices.Contains(without, name) {
			out = append(out, name)
		}
	}
	p.order(out)
	return out
}

// tolerated is the number of voters that can still fail, by the lower count of
// the leader and the operator.
func (p *planner) tolerated() int {
	n := p.able(p.voters()) - majority(len(p.view.voters))
	return max(0, min(n, p.view.answer.Tolerated))
}

// safe is true if the group keeps its majority while name is away. The count
// of the leader must allow it too.
func (p *planner) safe(name string) bool {
	if p.view == nil || len(p.view.changes) > 0 || p.counted(name) && p.view.answer.Tolerated < 1 {
		return false
	}
	return p.able(p.voters(name)) >= majority(len(p.view.voters))
}

// down is true if a member does nothing for the group now, so that its
// restart costs nothing. The word of a confirmed leader decides. Without a
// leader only two cases count. No process runs, or the process has not started
// properly for a long time, does not answer, and no other member follows a
// leader.
func (p *planner) down(name string) bool {
	m := p.seen.Members[name]
	if p.view != nil {
		if !p.voter(name) {
			return !p.learner(name)
		}
		_, ok := p.connected(name)
		return !ok && !p.follows(p.view, name, p.identity(name))
	}
	if m.Pod == nil {
		return true
	}
	if m.Server != nil {
		return false
	}
	if m.Pod.Process == ProcessStopped {
		return true
	}
	for _, other := range p.names {
		if s := p.seen.Members[other].Server; s != nil && s.Leader != "" {
			return false
		}
	}
	return m.Pod.Process == ProcessRunning && !m.Pod.Started && p.overdue(m.Pod.ProgressAt)
}

// sole is true if name is the only voter. Its stop is a short outage that
// nothing can avoid. Without a leader the last known list decides, and only if
// no other member can have a vote that nobody noted yet.
func (p *planner) sole(name string) bool {
	if p.view != nil {
		return p.voter(name) && len(p.view.voters) == 1 && len(p.view.changes) == 0
	}
	for other := range p.rec.Members {
		if other != name && !p.left(other) {
			return false
		}
	}
	return len(p.known) == 1 && has(p.known, name) && len(p.next) == 0
}

// lost is true if the only claim of a member is gone or has no volume.
func (p *planner) lost(name string) bool {
	uid := p.rec.Members[name].ClaimUID
	c := p.seen.Members[name].Claim
	return uid != "" && (c == nil || c.UID != uid || c.Lost)
}

// vanished is true if a member has no claim at all and nobody noted one. Its
// volume went away while no resource existed.
func (p *planner) vanished(name string) bool {
	m := p.seen.Members[name]
	return p.number(name) >= 0 && p.rec.Members[name].ClaimUID == "" && m.Claim == nil && m.Pod == nil
}

// intact is true if the member has its own claim and nobody deleted it. A
// pod with a claim that is being deleted takes the volume with it.
func (p *planner) intact(name string) bool {
	c := p.seen.Members[name].Claim
	return c != nil && !p.lost(name) && !c.Deleting && p.rec.Members[name].ClaimUID != ""
}

// left is true if the group had this member and took it out. Its server can
// never come back.
func (p *planner) left(name string) bool {
	if p.voter(name) || p.learner(name) {
		return false
	}
	m := p.seen.Members[name]
	return p.rec.Members[name].Listed && p.view != nil ||
		m.Server != nil && m.Server.State == ServerRemoved ||
		m.Claim != nil && !m.Claim.Labels.RetiredAt.IsZero()
}

// number returns the number in a member name, or -1 for a foreign name.
func (p *planner) number(name string) int {
	digits, ok := strings.CutPrefix(name, p.want.Group+"-")
	if !ok {
		return -1
	}
	n, err := strconv.Atoi(digits)
	if err != nil || n < 0 || strconv.Itoa(n) != digits {
		return -1
	}
	return n
}

func (p *planner) name(n int) string { return p.want.Group + "-" + strconv.Itoa(n) }

// order sorts names by their number. Foreign names come first.
func (p *planner) order(names []string) {
	sort.Slice(names, func(i, j int) bool {
		a, b := p.number(names[i]), p.number(names[j])
		if a != b {
			return a < b
		}
		return names[i] < names[j]
	})
}

// empty is true if the server of a voter runs without the data of the voter:
// it has no group yet, or it came back with another identity.
func (p *planner) empty(name string) bool {
	s, identity, votes := p.seen.Members[name].Server, p.identity(name), p.voter(name)
	if p.view == nil {
		if identity, votes = p.known[name]; !votes {
			identity, votes = p.next[name]
		}
	}
	return s != nil && votes &&
		(s.State == ServerWaiting || s.State == ServerJoining || s.Identity != "" && identity != "" && s.Identity != identity)
}

// recall returns the last known voters when nobody is confirmed as leader.
// After the resource was made again the record knows none, but every member
// has the list on its disk. The newest list counts.
// During a change of the members the next voters count too.
func (p *planner) recall() (voters, next map[string]string, told bool) {
	voters = map[string]string{}
	for name, m := range p.rec.Members {
		if m.Voter {
			voters[name] = m.Identity
		}
	}
	newest := p.rec.Configuration
	for _, name := range p.names {
		s := p.seen.Members[name].Server
		if s != nil && s.State == ServerMember && s.GroupID == p.rec.GroupID && s.Configuration > newest && len(s.Voters) > 0 {
			voters, next, newest, told = identities(s.Voters), identities(s.Incoming), s.Configuration, true
		}
	}
	return voters, next, told
}
