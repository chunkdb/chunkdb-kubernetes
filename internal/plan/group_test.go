package plan

import (
	"fmt"
	"maps"
	"slices"
	"time"
)

// This file simulates the servers of a group. Each member has a log on its
// disk, a term, and the member list of its newest entry. Leaders win with the
// votes of a majority, and a change of the voters needs both majorities. One
// round of messages is one call of talk.

type config struct {
	index                      uint64
	voters, incoming, learners []Peer
	// wants holds the learners that get a vote by themselves.
	wants map[string]bool
	// replaces holds the voter whose vote a learner of the same name takes.
	replaces map[string]string
}

func (c *config) clone() *config {
	n := &config{index: c.index, voters: slices.Clone(c.voters), incoming: slices.Clone(c.incoming),
		learners: slices.Clone(c.learners), wants: map[string]bool{}, replaces: maps.Clone(c.replaces)}
	for id, w := range c.wants {
		n.wants[id] = w
	}
	return n
}

func (c *config) quorum(count func(Peer) bool) bool {
	for _, set := range [][]Peer{c.voters, c.incoming} {
		n := 0
		for _, p := range set {
			if count(p) {
				n++
			}
		}
		if len(set) > 0 && n < majority(len(set)) {
			return false
		}
	}
	return true
}

func (c *config) votes(id string) bool {
	same := func(p Peer) bool { return p.Identity == id }
	return slices.ContainsFunc(c.voters, same) || slices.ContainsFunc(c.incoming, same)
}

func (c *config) lists(id string) bool {
	return c.votes(id) || slices.ContainsFunc(c.learners, func(p Peer) bool { return p.Identity == id })
}

func (c *config) everyone() []Peer {
	out := slices.Clone(c.voters)
	for _, p := range append(slices.Clone(c.incoming), c.learners...) {
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out
}

// with is the next set of voters when learners get their votes.
func (c *config) with(in ...Peer) []Peer {
	next := slices.Clone(c.voters)
	for _, p := range in {
		if old := c.replaces[p.Identity]; old != "" {
			next = slices.DeleteFunc(next, func(v Peer) bool { return v.Identity == old })
		}
	}
	return append(next, in...)
}

func drop(peers []Peer, name string) []Peer {
	return slices.DeleteFunc(slices.Clone(peers), func(p Peer) bool { return p.Name == name })
}

// entry is a log entry. A log is the chain that ends in its last entry, so
// two logs share their common part.
type entry struct {
	prev        *entry
	index, term uint64
	cfg         *config
	version     uint64
	features    uint64
}

// uses has the feature bits up to this entry.
func (e *entry) uses() uint64 {
	if e == nil {
		return 0
	}
	return e.features
}

func (e *entry) at() uint64 {
	if e == nil {
		return 0
	}
	return e.index
}

func (e *entry) contains(o *entry) bool {
	for e.at() > o.at() {
		e = e.prev
	}
	return e == o
}

// disk is the content of a volume. It is empty until group is set.
type disk struct {
	group, id    string
	term         uint64
	last, commit *entry
	admitted     uint64
	copying      int
	removed      bool
	// restored is true after the restore job. A disk that was wiped later has
	// lost its backup without any fault of the planner.
	restored, wiped bool
}

func (d *disk) member() bool { return d.group != "" && d.last != nil && d.copying == 0 }

type contact struct {
	ok           bool
	lag, matched uint64
}

// follows is what the leader counts as a healthy member.
func (c contact) follows() bool { return c.ok && c.matched > 0 && c.lag <= maxLag }

// proc is a running server process.
type proc struct {
	name   string
	pod    *simPod
	disk   *disk
	leads  bool
	leader string
	conn   map[string]contact
}

// entriesPerRound makes a member that misses two rounds unhealthy.
const entriesPerRound = 600

func (w *world) procs() []*proc {
	var out []*proc
	for _, name := range sorted(w.pods) {
		if p := w.pods[name]; p.proc != nil {
			out = append(out, p.proc)
		}
	}
	return out
}

func (w *world) byID(id string) *proc {
	for _, p := range w.procs() {
		if p.disk.id == id && p.disk.group != "" {
			return p
		}
	}
	return nil
}

func (w *world) reach(a, b *proc) bool {
	return a == b || w.talks(a.pod.node) && w.talks(b.pod.node)
}

// inTouch counts the members that a leader can reach in its term.
func (w *world) inTouch(l *proc) func(Peer) bool {
	return func(p Peer) bool {
		o := w.byID(p.Identity)
		return o != nil && w.reach(l, o) && o.disk.term <= l.disk.term && o.disk.member()
	}
}

// leader returns the one server that leads and still has its majority.
func (w *world) leader() *proc {
	var best *proc
	for _, p := range w.procs() {
		if p.leads && p.disk.last.cfg.quorum(w.inTouch(p)) && (best == nil || p.disk.term > best.disk.term) {
			best = p
		}
	}
	return best
}

func (w *world) elect(c *proc) bool {
	d := c.disk
	if !d.member() || d.removed || !d.last.cfg.votes(d.id) {
		return false
	}
	term := d.term
	for _, p := range w.procs() {
		if w.reach(c, p) && p.disk.group == d.group && d.last.cfg.lists(p.disk.id) {
			term = max(term, p.disk.term)
		}
	}
	term++
	var voted []*proc
	won := d.last.cfg.quorum(func(peer Peer) bool {
		p := w.byID(peer.Identity)
		if p == nil || !w.reach(c, p) || !p.disk.member() {
			return false
		}
		v := p.disk
		if !v.last.cfg.lists(d.id) && !v.commit.cfg.lists(d.id) && v.commit.at() >= d.admitted {
			d.removed = true
			return false
		}
		if v.last.term > d.last.term || v.last.term == d.last.term && v.last.index > d.last.index {
			return false
		}
		voted = append(voted, p)
		return true
	})
	if !won || d.removed {
		return false
	}
	if !d.last.contains(w.acked) {
		w.fail("acked", "%s leads without an acknowledged entry", c.name)
	}
	for _, p := range voted {
		p.disk.term, p.leads, p.leader = term, false, ""
	}
	c.leads, c.leader, c.conn = true, c.name, map[string]contact{}
	w.append(c, d.last.cfg, d.last.version)
	return true
}

func (w *world) append(l *proc, cfg *config, version uint64) {
	d := l.disk
	d.last = &entry{prev: d.last, index: d.last.at() + 1, term: d.term, cfg: cfg, version: version, features: d.last.uses()}
	if cfg.index == 0 {
		cfg.index = d.last.index
	}
}

// change appends an entry with a new member list.
func (w *world) change(l *proc, edit func(*config)) {
	cfg := l.disk.last.cfg.clone()
	cfg.index = 0
	edit(cfg)
	w.append(l, cfg, l.disk.last.version)
	w.settle(l)
}

// steady is true if the leader can take a change of the members.
func (w *world) steady(l *proc) bool {
	return l.disk.commit != nil && l.disk.commit.cfg == l.disk.last.cfg && len(l.disk.last.cfg.incoming) == 0
}

// settle sends the log to everybody in reach until nothing changes.
func (w *world) settle(l *proc) {
	if w.long && w.chance(40) {
		w.replicate(l, nil) // The change is on its way for a while.
		return
	}
	for range 4 {
		w.replicate(l, nil)
		w.advance(l)
		if len(l.disk.last.cfg.incoming) == 0 || l.disk.commit.cfg != l.disk.last.cfg {
			return
		}
		w.append(l, final(l.disk.last.cfg), l.disk.last.version)
	}
}

func final(c *config) *config {
	n := c.clone()
	n.index = 0
	n.voters, n.incoming = n.incoming, nil
	n.learners = slices.DeleteFunc(n.learners, func(p Peer) bool { return slices.Contains(n.voters, p) })
	return n
}

func (w *world) replicate(l *proc, slow func(*proc) bool) {
	conn := map[string]contact{}
	for _, peer := range l.disk.last.cfg.everyone() {
		p := w.byID(peer.Identity)
		if p == l {
			continue
		}
		if p == nil || !w.reach(l, p) || p.disk.term > l.disk.term {
			conn[peer.Identity] = contact{}
			continue
		}
		d := p.disk
		d.term, p.leads, p.leader = l.disk.term, false, l.name
		if d.copying == 0 && (slow == nil || !slow(p)) {
			d.last = l.disk.last
		}
		lag := l.disk.last.index * entriesPerRound
		matched := uint64(0)
		if d.copying == 0 {
			matched = d.last.at()
			lag = (l.disk.last.index - min(d.last.at(), l.disk.last.index)) * entriesPerRound
		}
		conn[peer.Identity] = contact{ok: true, lag: lag, matched: matched}
	}
	l.conn = conn
}

func (w *world) advance(l *proc) {
	for e := l.disk.last; e != nil && e.term == l.disk.term && e.index > l.disk.commit.at(); e = e.prev {
		if !l.disk.last.cfg.quorum(func(peer Peer) bool {
			p := w.byID(peer.Identity)
			return p != nil && w.reach(l, p) && p.disk.copying == 0 && p.disk.last.contains(e)
		}) {
			continue
		}
		l.disk.commit = e
		if !e.contains(w.acked) {
			w.fail("acked", "%s commits another history", l.name)
		}
		w.acked = e
		break
	}
	for _, peer := range l.disk.last.cfg.everyone() {
		if p := w.byID(peer.Identity); p != nil && w.reach(l, p) && p.disk.last.contains(l.disk.commit) {
			p.disk.commit = l.disk.commit
		}
	}
}

// talk is one round of messages. In a calm world nobody is slow.
func (w *world) talk(calm bool) {
	w.meet()
	for _, p := range w.procs() {
		if !p.leads {
			l := w.pods[p.leader]
			if p.leader != "" && (l == nil || l.proc == nil || !l.proc.leads || !w.reach(p, l.proc)) && (calm || w.chance(50)) {
				p.leader = ""
			}
			continue
		}
		higher := false
		for _, o := range w.procs() {
			higher = higher || w.reach(p, o) && o.disk.group == p.disk.group && o.disk.term > p.disk.term && !o.disk.removed
		}
		alone := !p.disk.last.cfg.quorum(w.inTouch(p))
		if higher || !p.disk.last.cfg.votes(p.disk.id) || alone && (calm || w.chance(50)) {
			p.leads, p.leader = false, ""
		}
	}
	l := w.leader()
	if l == nil {
		candidates := w.procs()
		w.rnd.Shuffle(len(candidates), func(i, j int) { candidates[i], candidates[j] = candidates[j], candidates[i] })
		for _, c := range candidates {
			if w.elect(c) {
				l = c
				break
			}
		}
	}
	if l == nil {
		return
	}
	for _, p := range w.procs() {
		if p.disk.copying > 0 && w.reach(l, p) && l.disk.last.cfg.lists(p.disk.id) {
			p.disk.copying--
			p.pod.progress = w.now
		}
		if p.disk.group == l.disk.group && w.reach(l, p) && !l.disk.last.cfg.lists(p.disk.id) &&
			!l.disk.commit.cfg.lists(p.disk.id) && l.disk.commit.at() >= p.disk.admitted && w.chance(50) {
			p.disk.removed = true
		}
	}
	w.append(l, l.disk.last.cfg, l.disk.last.version)
	w.replicate(l, func(*proc) bool { return !calm && w.chance(w.slow) })
	w.advance(l)
	if l.disk.commit != nil && l.disk.commit.cfg == l.disk.last.cfg && len(l.disk.last.cfg.incoming) > 0 &&
		(calm || !w.long || w.chance(40)) {
		w.append(l, final(l.disk.last.cfg), l.disk.last.version)
		w.settle(l)
	}
	if w.steady(l) {
		w.admit(l)
	}
	if !l.disk.last.cfg.votes(l.disk.id) {
		l.leads, l.leader = false, ""
	}
}

// admit gives a vote to each learner that wants one and has caught up. As in
// the server, a vote that makes an even number waits for a second one, and it
// stays away while a voter is away.
func (w *world) admit(l *proc) {
	cfg := l.disk.last.cfg
	var ready []Peer
	added := 0
	for _, p := range cfg.learners {
		if cfg.wants[p.Identity] && l.conn[p.Identity].follows() {
			ready = append(ready, p)
		}
	}
	slices.SortStableFunc(ready, func(a, b Peer) int { return len(cfg.replaces[b.Identity]) - len(cfg.replaces[a.Identity]) })
	for _, p := range ready {
		if cfg.replaces[p.Identity] == "" {
			added++
		}
	}
	if added > 0 && (len(cfg.voters)+added)%2 == 0 {
		away := slices.ContainsFunc(cfg.voters, func(v Peer) bool { return v.Identity != l.disk.id && !l.conn[v.Identity].follows() })
		if away || w.chance(50) {
			ready = ready[:len(ready)-1]
		}
	}
	if len(ready) > 0 {
		w.change(l, func(c *config) { c.incoming = c.with(ready...) })
	}
}

// meet lets servers with an empty disk join a group or create one.
func (w *world) meet() {
	for _, p := range w.procs() {
		start := p.pod.template.Start
		if p.disk.group != "" || !w.talks(p.pod.node) {
			continue
		}
		group, all := "", true
		for _, name := range start.Peers {
			if name == p.name {
				continue
			}
			o := w.pods[name]
			if o == nil || o.proc == nil || !w.reach(p, o.proc) {
				all = false
			} else if o.proc.disk.group != "" {
				group = o.proc.disk.group
			}
		}
		switch {
		case group != "" && (start.GroupID == "" || start.GroupID == group):
			w.join(p, group, !start.Learner)
		case group == "" && all && start.Create && start.GroupID == "":
			w.found(p)
		}
	}
}

func (w *world) join(p *proc, group string, vote bool) {
	l := w.leader()
	if l == nil || l.disk.group != group || !w.reach(p, l) || !w.steady(l) {
		return
	}
	if p.disk.id == "" {
		p.disk.id = w.id("m")
	}
	cfg := l.disk.last.cfg
	if !cfg.lists(p.disk.id) {
		for _, o := range cfg.everyone() {
			if o.Name == p.name && (cfg.votes(o.Identity) || l.conn[o.Identity].ok) {
				return // The name is in use.
			}
		}
		me := Peer{Name: p.name, Identity: p.disk.id}
		w.change(l, func(c *config) {
			c.learners = append(drop(c.learners, p.name), me)
			c.wants[me.Identity] = vote
		})
	}
	if l.disk.commit.cfg.lists(p.disk.id) {
		p.disk.group, p.disk.admitted, p.disk.copying = group, l.disk.commit.cfg.index, 1+w.rnd.IntN(5)
	}
}

func (w *world) found(p *proc) {
	d := p.disk
	d.group, d.id, d.term, d.admitted = w.id("group"), w.id("m"), 1, 1
	d.last = &entry{index: 1, term: 1, version: 1,
		cfg: &config{index: 1, voters: []Peer{{Name: p.name, Identity: d.id}}, wants: map[string]bool{}}}
	d.commit = d.last
	w.log("%s creates %s", p.name, d.group)
	if w.want.RestoreFrom != "" && !d.restored && !d.wiped {
		w.fail("restore", "%s creates a group without the backup", p.name)
	}
	for uid, o := range w.disks {
		if o != d && o.group != "" && !d.wiped {
			w.fail("one-group", "%s creates %s beside %s on %s", p.name, d.group, o.group, uid)
		}
	}
	// A pod keeps the create flag that it was started with. If its disk is wiped
	// in place and no member answers, the server itself makes a second group.
	w.remade = d.wiped
	w.acked = d.last
	p.leads, p.leader, p.conn = true, p.name, map[string]contact{}
}

// changes lists what pending_changes has: a joint change that is committed,
// the first entries that are not, and the replacements that wait.
func (d *disk) changes() []Change {
	out := []Change{}
	if c := d.commit.cfg; len(c.incoming) > 0 {
		out = append(out, between(c, c, ChangeJoint))
	}
	var after []*entry
	for e := d.last; e.at() > d.commit.at(); e = e.prev {
		after = append(after, e)
	}
	slices.Reverse(after)
	for _, e := range after {
		if e.cfg != e.prev.cfg && len(e.prev.cfg.incoming) == 0 {
			out = append(out, between(e.prev.cfg, e.cfg, ChangeProposed))
		}
	}
	for _, p := range d.last.cfg.learners {
		for _, old := range d.last.cfg.voters {
			if d.last.cfg.replaces[p.Identity] == old.Identity && d.commit.cfg.lists(p.Identity) && len(d.last.cfg.incoming) == 0 {
				out = append(out, Change{Kind: "replace", State: ChangeWaiting, Member: old, Successor: p})
			}
		}
	}
	return out
}

func between(before, after *config, state ChangeState) Change {
	c := Change{State: state, From: before.index}
	old, next := before.voters, after.incoming
	if len(next) == 0 {
		old, next = before.learners, after.learners
	}
	for _, p := range old {
		if !slices.Contains(next, p) {
			c.Kind, c.Member = "remove", p
		}
	}
	for _, p := range next {
		switch {
		case slices.Contains(old, p):
		case c.Kind == "remove":
			c.Kind, c.Successor = "replace", p
		case len(after.incoming) == 0:
			c.Kind, c.Member = "join", p
		default:
			c.Kind, c.Member = "add", p
		}
	}
	return c
}

// answer is the reply to SHOW REPLICATION GROUP.
func (p *proc) answer() *Server {
	d, image := p.disk, images[p.pod.template.Image]
	s := &Server{State: ServerWaiting, Reason: "peer_unreachable", Release: image.release, EntryVersion: image.reads, KnownFeatures: image.knows}
	switch {
	case d.group == "":
		return s
	case d.removed:
		s.State, s.GroupID, s.Identity = ServerRemoved, d.group, d.id
		return s
	case !d.member():
		s.State, s.GroupID, s.Identity = ServerJoining, d.group, d.id
		return s
	}
	s.State, s.GroupID, s.Identity, s.Term = ServerMember, d.group, d.id, d.term
	s.Leader, s.Leads = p.leader, p.leads
	s.Fenced = !p.leads || d.commit.at() == 0 || d.commit.term != d.term
	if d.commit == nil {
		return s
	}
	cfg := d.commit.cfg
	s.Configuration, s.LogVersion, s.LogFeatures = cfg.index, d.commit.version, d.commit.features
	s.Voters, s.Incoming, s.Learners = cfg.voters, cfg.incoming, cfg.learners
	if p.leads {
		s.Changes = d.changes()
		for _, peer := range cfg.everyone() {
			if c, ok := p.conn[peer.Identity]; ok {
				s.Progress = append(s.Progress, Progress{Name: peer.Name, Identity: peer.Identity, Connected: c.ok, Matched: c.matched, Lag: c.lag})
			}
		}
		spare := func(set []Peer) int {
			n := 0
			for _, peer := range set {
				if peer.Identity == d.id || p.conn[peer.Identity].follows() {
					n++
				}
			}
			return n - majority(len(set))
		}
		s.Tolerated = spare(cfg.voters)
		if len(cfg.incoming) > 0 {
			s.Tolerated = min(s.Tolerated, spare(cfg.incoming))
		}
		s.Tolerated = max(0, s.Tolerated)
	}
	return s
}

// statement runs one change of the members on the leader. It returns the
// refusal of the server.
func (w *world) statement(s Step) error {
	pod := w.pods[s.Leader]
	if pod == nil || pod.proc == nil || !w.answers(pod) && !w.byHand {
		return fmt.Errorf("no connection to %s", s.Leader)
	}
	l := pod.proc
	if l != w.leader() {
		return fmt.Errorf("%s does not lead", s.Leader)
	}
	if s.Kind == StepCreateUsers {
		w.users = true
		return nil
	}
	cfg := l.disk.last.cfg
	if !w.steady(l) {
		return fmt.Errorf("membership_pending")
	}
	if cfg.index != s.Configuration {
		return fmt.Errorf("configuration_changed")
	}
	find := func(peers []Peer, name string) (Peer, bool) {
		i := slices.IndexFunc(peers, func(p Peer) bool { return p.Name == name })
		if i < 0 {
			return Peer{}, false
		}
		return peers[i], true
	}
	enough := func(voters []Peer) bool {
		n := 0
		for _, p := range voters {
			if p.Identity == l.disk.id || l.conn[p.Identity].follows() {
				n++
			}
		}
		return len(voters) > 0 && n >= majority(len(voters))
	}
	ready := func(p Peer) bool { return l.conn[p.Identity].follows() }
	switch s.Kind {
	case StepTransfer:
		to, ok := find(cfg.voters, s.To)
		if !ok || !ready(to) || w.byID(to.Identity) == nil {
			return fmt.Errorf("transfer_failed")
		}
		w.settle(l)
		if !w.elect(w.byID(to.Identity)) {
			return fmt.Errorf("transfer_failed")
		}
		w.settle(w.byID(to.Identity))
	case StepAddMember:
		p, ok := find(cfg.learners, s.Member)
		if !ok || !ready(p) {
			return fmt.Errorf("not ready")
		}
		if !enough(cfg.with(p)) {
			return fmt.Errorf("would_lose_quorum")
		}
		w.change(l, func(c *config) { c.incoming = c.with(p) })
	case StepRemoveMember:
		if _, ok := find(cfg.learners, s.Member); ok {
			w.change(l, func(c *config) { c.learners = drop(c.learners, s.Member) })
			return nil
		}
		p, ok := find(cfg.voters, s.Member)
		switch {
		case !ok:
			return fmt.Errorf("no such member")
		case p.Identity == l.disk.id:
			return fmt.Errorf("leader_removal")
		case !enough(drop(cfg.voters, s.Member)):
			return fmt.Errorf("would_lose_quorum")
		}
		w.change(l, func(c *config) { c.incoming = drop(c.voters, s.Member) })
	case StepReplaceMember:
		old, ok := find(cfg.voters, s.Member)
		if _, promised := find(cfg.learners, s.Member); promised {
			return fmt.Errorf("ambiguous_replacement")
		}
		if s.To == "" {
			return w.replaceInPlace(l, old)
		}
		p, found := find(cfg.learners, s.To)
		next := append(drop(cfg.voters, s.Member), p)
		switch {
		case !ok || !found || !ready(p):
			return fmt.Errorf("no_replacement")
		case old.Identity == l.disk.id:
			return fmt.Errorf("leader_removal")
		case !enough(next):
			return fmt.Errorf("would_lose_quorum")
		}
		w.change(l, func(c *config) { c.incoming = next })
	}
	return nil
}

// replaceInPlace is REPLACE MEMBER without WITH: a server with an empty disk
// takes the vote of the voter with its name.
func (w *world) replaceInPlace(l *proc, old Peer) error {
	pod := w.pods[old.Name]
	if pod == nil || pod.proc == nil || pod.proc.disk.group != "" || pod.proc.disk.id == "" || !w.reach(l, pod.proc) {
		return fmt.Errorf("no_replacement")
	}
	if old.Identity == l.disk.id || l.conn[old.Identity].ok {
		return fmt.Errorf("member_alive")
	}
	me := Peer{Name: old.Name, Identity: pod.proc.disk.id}
	w.change(l, func(c *config) {
		c.learners = append(c.learners, me)
		if c.replaces == nil {
			c.replaces = map[string]string{}
		}
		c.wants[me.Identity], c.replaces[me.Identity] = true, old.Identity
	})
	return nil
}

// image is a server image of the model.
type image struct {
	release Release
	reads   uint64
	knows   uint64 // feature bits
	broken  string // "crash" or "hang"
}

var images = map[string]image{
	"v1":    {release: Release{2, 0, 0}, reads: 1},
	"v2":    {release: Release{2, 1, 0}, reads: 2, knows: 1},
	"v3":    {release: Release{2, 2, 0}, reads: 2, knows: 1},
	"crash": {release: Release{2, 2, 0}, reads: 2, knows: 1, broken: "crash"},
	"hang":  {release: Release{2, 2, 0}, reads: 2, knows: 1, broken: "hang"},
}

const minute = time.Minute
