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
}

func identities(peers []Peer) map[string]string {
	m := make(map[string]string, len(peers))
	for _, p := range peers {
		m[p.Name] = p.Identity
	}
	return m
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
			joint: len(s.Incoming) > 0,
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

func (p *planner) confirmed(v *view, voters map[string]string) bool {
	n := 0
	for name, identity := range voters {
		if p.follows(v, name, identity) {
			n++
		}
	}
	return len(voters) > 0 && n >= majority(len(voters))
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

// counted is true if the leader counts a member for failures_tolerated. The
// connection alone is not enough.
func (p *planner) counted(name string) bool {
	m, ok := p.connected(name)
	return ok && (name == p.view.leader || m.Matched > 0 && m.Lag <= maxLag && !m.NeedsSnapshot)
}

// healthy is true if the leader and the member agree that the member can
// confirm writes, now and in a moment. A pod that stops still answers for a
// while, but it does not count. The operator may have no way to a foreign
// member, so only the leader's word counts there.
func (p *planner) healthy(name string) bool {
	if !p.voter(name) && !p.learner(name) || !p.counted(name) {
		return false
	}
	if p.number(name) < 0 {
		return true
	}
	pod := p.seen.Members[name].Pod
	return (pod == nil || !pod.Deleting) && p.follows(p.view, name, p.identity(name))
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
	if p.view == nil || p.view.joint || p.counted(name) && p.view.answer.Tolerated < 1 {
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
// nothing can avoid. Without a leader the record decides, and only if no other
// member can have a vote that nobody noted yet.
func (p *planner) sole(name string) bool {
	if p.view != nil {
		return p.voter(name) && len(p.view.voters) == 1 && !p.view.joint
	}
	for other := range p.rec.Members {
		if other != name && !p.left(other) {
			return false
		}
	}
	return p.rec.Members[name].Voter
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
	s, identity := p.seen.Members[name].Server, p.identity(name)
	if p.view == nil {
		identity = p.rec.Members[name].Identity
	}
	return s != nil && (p.voter(name) || p.view == nil && p.rec.Members[name].Voter) &&
		(s.State == ServerWaiting || s.State == ServerJoining || s.Identity != "" && identity != "" && s.Identity != identity)
}
