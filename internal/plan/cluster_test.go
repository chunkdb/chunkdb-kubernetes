package plan

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// This file simulates the cluster around the group: the API server with
// versions and old answers, nodes, volumes, pods, and people who interfere.

type nodeState int

const (
	nodeUp nodeState = iota
	// nodeCut runs its servers, but nobody can reach them.
	nodeCut
	nodeDead
	// nodeSilent has a kubelet that does nothing and reports nothing. Its
	// servers work and answer.
	nodeSilent
)

// talks is true if the servers of a node reach the others.
func (w *world) talks(node int) bool {
	return node >= 0 && (w.nodes[node] == nodeUp || w.nodes[node] == nodeSilent)
}

type simPod struct {
	uid, name, claim     string
	node                 int // -1 while no node has room
	template             Template
	deleting, evict      bool
	renew                bool // it has to start again
	grace                int  // rounds that the server still works after its pod was deleted
	started, ready, hung bool
	readySince, progress time.Time
	readyAt              time.Duration // when it became ready, on a clock that never jumps
	foreign              bool          // a server that a person started somewhere else
	proc                 *proc
}

func (p *simPod) disk() *disk { return p.proc.disk }

type snapshot struct {
	want     Desired
	seen     Observed
	versions map[string]int
	facts    facts
}

type violation struct{ check, text string }

type world struct {
	rnd  *rand.Rand
	next func(Desired, Observed) Decision
	// mild histories never have two failures at once.
	mild bool
	now  time.Time
	want Desired

	exists               bool
	rec                  Record
	versions             map[string]int
	claims               map[string]*Claim
	sets                 map[string]*Set
	pods                 map[string]*simPod
	replace              map[string]bool
	budget               int
	shared               bool
	users                bool
	services             bool
	job                  Job
	refusal              Refusal
	long                 bool            // changes of the members take their time
	images               []string        // what people choose from
	keepJob              int             // how often a restore job outlives its resource, in percent
	slow                 int             // how often a member misses a round, in percent
	passed               time.Duration   // the time that really passed
	skew                 []time.Duration // how far the clock of each node is off
	byHand               bool            // a person runs the statement and reaches every server
	trap                 bool            // the leader ends on a node without a kubelet
	ruins                bool            // some nodes stay broken in the last part
	plain                bool            // the next resource has no restoreFrom
	guests, jumps, wipes int             // how much more often a guest or eight days come, in percent of the disturbances
	silent               bool            // every node that fails only loses its kubelet
	hidden               bool            // the operator has no way to foreign members
	podsFirst            bool            // the operator reads the pods before it asks the servers
	nodes                []nodeState
	deaf                 map[string]bool // members that only the operator cannot reach

	disks map[string]*disk
	acked *entry
	// remade is true if the present group began on a wiped disk.
	remade bool
	// served holds the claim that each name started a server on.
	served map[string]string
	// hurt holds the voters that the operator stopped and that are not back.
	hurt map[string]bool

	history    []snapshot
	ids        int
	violations []violation
	trace      []string
	steps      map[StepKind]int
	reasons    map[Reason]int
	last       Decision
}

func newWorld(seed uint64, next func(Desired, Observed) Decision) *world {
	w := &world{
		rnd: rand.New(rand.NewPCG(seed, 489)), next: next,
		now:      time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		versions: map[string]int{}, claims: map[string]*Claim{}, sets: map[string]*Set{},
		pods: map[string]*simPod{}, replace: map[string]bool{}, deaf: map[string]bool{},
		disks: map[string]*disk{}, served: map[string]string{}, hurt: map[string]bool{},
		steps: map[StepKind]int{}, reasons: map[Reason]int{}, exists: true, keepJob: 50, slow: 15,
		images: []string{"v1", "v2", "v3", "v3", "crash", "hang"},
	}
	w.mild, w.long, w.hidden = w.chance(60), w.chance(50), w.chance(70)
	w.nodes = make([]nodeState, 5+w.rnd.IntN(5))
	for range 20 {
		w.skew = append(w.skew, time.Duration(w.rnd.IntN(31)-15)*minute)
	}
	w.want = Desired{Group: "world", Members: []int{1, 3, 3, 3, 5}[w.rnd.IntN(5)], StorageClass: "a", StorageSize: 10,
		Soak: 10 * minute, DeleteVolumes: w.chance(20)}
	w.setImage([]string{"v1", "v2"}[w.rnd.IntN(2)])
	if w.chance(15) {
		w.want.RestoreFrom = "backup"
	}
	return w
}

func (w *world) chance(percent int) bool { return w.rnd.IntN(100) < percent }

func (w *world) id(kind string) string {
	w.ids++
	return fmt.Sprintf("%s%d", kind, w.ids)
}

func (w *world) log(format string, a ...any) {
	w.trace = append(w.trace, w.now.Format("01-02 15:04 ")+fmt.Sprintf(format, a...))
}

func (w *world) fail(check, format string, a ...any) {
	text := fmt.Sprintf(format, a...)
	w.log("VIOLATION of %s: %s", check, text)
	w.violations = append(w.violations, violation{check, text})
}

func (w *world) setImage(name string) {
	w.want.Image, w.want.Release = name, images[name].release
	w.want.Revision = w.id(name + "-r")
}

func sorted[V any](m map[string]V) []string { return slices.Sorted(maps.Keys(m)) }

func (w *world) pick(names []string) string {
	if len(names) == 0 {
		return ""
	}
	return names[w.rnd.IntN(len(names))]
}

// answers is true if the operator can talk to the server of a pod.
func (w *world) answers(p *simPod) bool {
	return p != nil && p.proc != nil && w.talks(p.node) && !w.deaf[p.name] && !(p.foreign && w.hidden)
}

// kubelets moves pods and volumes one step on.
func (w *world) kubelets() {
	for _, name := range sorted(w.pods) {
		p := w.pods[name]
		if p.foreign {
			if p.disk().removed {
				delete(w.pods, name)
				delete(w.disks, p.claim)
			}
			continue
		}
		up := p.node < 0 || w.nodes[p.node] == nodeUp
		c := w.claims[name]
		if set := w.sets[name]; set == nil || set.Stopped {
			p.deleting = true
		}
		if p.node >= 0 && w.nodes[p.node] == nodeDead || up && c != nil && c.Lost {
			p.proc = nil
		}
		if p.deleting && up && p.proc != nil && p.grace > 0 {
			p.grace--
			continue
		}
		if p.deleting && up {
			w.log("pod %s of %s is gone", p.uid, name)
			delete(w.pods, name)
		}
	}
	for _, name := range sorted(w.claims) {
		if c := w.claims[name]; c.Deleting && (w.pods[name] == nil || w.pods[name].claim != c.UID) {
			w.log("volume %s of %s is gone", c.UID, name)
			delete(w.claims, name)
			delete(w.disks, c.UID)
			w.versions["claim/"+name]++
		}
	}
	for _, name := range sorted(w.sets) {
		set, c := w.sets[name], w.claims[name]
		if set.Stopped || w.pods[name] != nil || c == nil || c.Deleting {
			continue
		}
		w.pods[name] = &simPod{uid: w.id("pod"), name: name, node: -1, claim: c.UID, template: set.Template, progress: w.now}
	}
	for _, name := range sorted(w.pods) {
		p, c := w.pods[name], w.claims[name]
		if p.foreign || p.deleting || c == nil || c.Lost {
			continue
		}
		if p.node < 0 {
			used := map[int]bool{}
			for _, o := range w.pods {
				used[o.node] = true
			}
			for n := range w.nodes {
				if w.nodes[n] == nodeUp && !used[n] {
					p.node, p.progress = n, w.now
					break
				}
			}
		}
		if p.node < 0 || w.nodes[p.node] != nodeUp || p.proc != nil || p.hung {
			continue
		}
		w.boot(p, c)
	}
}

func (w *world) boot(p *simPod, c *Claim) {
	if w.job.State == JobRunning && w.job.ClaimUID == c.UID {
		w.fail("restore", "%s starts on a volume while the restore job fills it", p.name)
	}
	image := images[p.template.Image]
	d := w.disks[c.UID]
	switch {
	case image.broken == "hang":
		p.hung = true
		return
	case image.broken == "crash" || d.last != nil && !image.opens(d.last):
		return
	}
	w.served[p.name] = c.UID
	p.started, p.ready, p.progress = false, false, w.now
	p.proc = &proc{name: p.name, pod: p, disk: d}
}

// probes moves the results of the probes.
func (w *world) probes() {
	l := w.leader()
	for _, name := range sorted(w.pods) {
		p := w.pods[name]
		ready := false
		if p.proc != nil && w.talks(p.node) && l != nil && w.reach(l, p.proc) && p.proc.disk.member() &&
			l.disk.last.cfg.lists(p.proc.disk.id) && p.proc.leader == l.name {
			ready = l.disk.last.at()-p.proc.disk.last.at() <= 2
		}
		if ready && !p.ready {
			p.readySince, p.progress, p.readyAt = w.now.Add(w.skew[p.node%len(w.skew)]), w.now, w.passed
		}
		p.started, p.ready = p.started && p.proc != nil || ready, ready
	}
	facts := w.facts()
	for name := range w.hurt {
		if facts.healthy[name] || !slices.Contains(facts.voters, name) {
			delete(w.hurt, name)
		}
	}
}

// observe builds what an exact observer sees now.
func (w *world) observe() snapshot {
	o := Observed{
		Now: w.now, Lease: true, Record: w.rec, Shared: w.shared, Users: w.users, Services: w.services,
		Budget: w.budget, Restore: w.job, Refusal: w.refusal, Members: map[string]Member{},
	}
	names := map[string]bool{}
	for _, keys := range [][]string{sorted(w.claims), sorted(w.sets), sorted(w.pods)} {
		for _, name := range keys {
			names[name] = true
		}
	}
	for name := range names {
		if p := w.pods[name]; p != nil && p.foreign {
			if w.answers(p) {
				o.Members[name] = Member{Server: p.proc.answer()}
			}
			continue
		}
		m := Member{Replace: w.replace[name]}
		if c := w.claims[name]; c != nil {
			v := *c
			m.Claim = &v
		}
		if s := w.sets[name]; s != nil {
			v := *s
			m.Set = &v
		}
		if p := w.pods[name]; p != nil {
			v := &Pod{UID: p.uid, Template: p.template, Started: p.started, Ready: p.ready, ReadySince: p.readySince,
				ProgressAt: p.progress, Deleting: p.deleting, Evict: p.evict, Renew: p.renew}
			if p.node < 0 && !p.deleting {
				v.NoNode = "all nodes are taken"
			}
			switch {
			case p.node >= 0 && w.nodes[p.node] != nodeUp:
				v.Process, v.Ready = ProcessUnknown, false
			case p.proc != nil || p.hung:
				v.Process = ProcessRunning
			default:
				v.Process = ProcessStopped
			}
			m.Pod = v
			if w.answers(p) {
				m.Server = p.proc.answer()
			}
		}
		o.Members[name] = m
	}
	return snapshot{want: w.want, seen: o, versions: maps.Clone(w.versions), facts: w.facts()}
}

// mix builds an observation whose parts come from different moments.
func (w *world) mix(from []snapshot) snapshot {
	one := func() snapshot { return from[w.rnd.IntN(len(from))] }
	base := one()
	out := snapshot{want: base.want, seen: base.seen, versions: map[string]int{}}
	res := one()
	out.want, out.seen.Record, out.versions["resource"] = res.want, res.seen.Record, res.versions["resource"]
	out.seen.Budget = one().seen.Budget
	out.seen.Now = from[len(from)-1].seen.Now
	names := map[string]bool{}
	for _, s := range from {
		for name := range s.seen.Members {
			names[name] = true
		}
	}
	out.seen.Members = map[string]Member{}
	for _, name := range sorted(names) {
		a, b, c, d := one(), one(), one(), one()
		m := Member{Claim: a.seen.Members[name].Claim, Set: b.seen.Members[name].Set, Pod: c.seen.Members[name].Pod,
			Server: d.seen.Members[name].Server, Replace: b.seen.Members[name].Replace}
		out.versions["claim/"+name], out.versions["set/"+name] = a.versions["claim/"+name], b.versions["set/"+name]
		if m != (Member{}) {
			out.seen.Members[name] = m
		}
	}
	return out
}

// look reads everything directly, in the order that Next asks for: first the
// answers of the servers, then the objects. It returns what the operator sees
// and the moments between which something happened.
func (w *world) look(calm bool) (seen snapshot, window []snapshot) {
	first := w.observe()
	window = []snapshot{first}
	switch {
	case calm:
	case w.chance(10):
		// A pod stops meanwhile. The operator can see this, so no excuse.
		if name := w.pick(sorted(w.sets)); w.pods[name] != nil {
			w.log("the pod of %s is deleted during the look", name)
			w.stop(w.pods[name])
			if w.chance(50) {
				w.kubelets()
			}
		}
		window = nil
	case w.chance(10):
		// Something else happens, such as a node that fails. Nobody can see
		// that in time, so a step is wrong only if it was wrong before too.
		w.disturb()
	case w.chance(10):
		// A person can begin a change of the members at any moment.
		w.person(w.facts())
	default:
		window = nil
	}
	second := w.observe()
	window = append(window, second)
	answers, objects := first, second
	if w.podsFirst {
		answers, objects = second, first
	}
	seen = objects
	members := map[string]Member{}
	for name, m := range objects.seen.Members {
		m.Server = answers.seen.Members[name].Server
		if m != (Member{}) {
			members[name] = m
		}
	}
	for name, m := range answers.seen.Members {
		if _, ok := objects.seen.Members[name]; !ok && m.Server != nil {
			members[name] = Member{Server: m.Server}
		}
	}
	seen.seen.Members, seen.seen.Direct = members, true
	return seen, window
}

// operator runs one step of the operator, which can stop at any point.
func (w *world) operator(calm bool) {
	if !w.exists {
		return
	}
	w.history = append(w.history, w.observe())
	if len(w.history) > 6 {
		w.history = w.history[1:]
	}
	seen := w.mix(w.history)
	if calm {
		seen = w.history[len(w.history)-1]
	}
	d := w.ask(seen)
	if d.Step.Kind != StepRefresh {
		if d.Step.Kind.acts() {
			w.fail("told", "%s from a cache", d.Step.Kind)
		}
		return
	}
	seen, window := w.look(calm)
	d = w.ask(seen)
	if !d.Step.Kind.acts() {
		return
	}
	switch {
	case calm:
		w.judge(d.Step, window)
		w.run(d.Step, seen.versions)
	case w.chance(5):
		w.log("the operator stops before the step")
	case w.chance(5):
		// The request is on its way for a while. Only what the versions, the
		// UIDs and the server refuse can protect the group then.
		w.disturb()
		w.run(d.Step, seen.versions)
	default:
		w.judge(d.Step, window)
		w.run(d.Step, seen.versions)
		if w.chance(15) {
			w.log("the operator repeats the step")
			w.run(d.Step, seen.versions)
		}
	}
}

func (w *world) ask(s snapshot) Decision {
	d := w.next(s.want, s.seen)
	w.last = d
	w.steps[d.Step.Kind]++
	w.reasons[d.Reason]++
	if d.Reason == "" || d.Message == "" {
		w.fail("told", "%s without a reason", d.Step.Kind)
	}
	if s.seen.Direct || d.Step.Kind != StepRefresh {
		w.log("%s %s %s %s: %s", d.Step.Kind, d.Step.Member, d.Step.To, d.Reason, d.Message)
	}
	return d
}

// run carries out a step as the controller would. A change of an object that
// has moved since the observation has no effect.
func (w *world) run(s Step, seen map[string]int) {
	fresh := func(key string) bool { return w.versions[key] == seen[key] }
	claim, set, pod := w.claims[s.Member], w.sets[s.Member], w.pods[s.Member]
	ck, sk := "claim/"+s.Member, "set/"+s.Member
	if !w.exists {
		return
	}
	switch s.Kind {
	case StepWriteRecord:
		if fresh("resource") {
			w.rec = *s.Record
			if b := w.rec.Bootstrap; b != nil && b.Mode != BootstrapAdopt && len(w.claims) == 0 {
				// A foreign server of the old group is no part of the new one.
				if g := w.pods["guest"]; g != nil {
					delete(w.disks, g.claim)
					delete(w.pods, "guest")
				}
				w.served, w.users, w.replace = map[string]string{}, false, map[string]bool{}
				w.acked = nil
			}
			w.versions["resource"]++
		}
	case StepApplyShared:
		w.shared = true
	case StepCreateClaim:
		if claim == nil {
			c := *s.Claim
			c.UID = w.id("claim")
			w.claims[s.Member], w.disks[c.UID] = &c, &disk{}
			w.versions[ck]++
			if uid := w.served[s.Member]; uid != "" {
				w.fail("name", "%s had a server on %s and gets another volume", s.Member, uid)
			}
		}
	case StepLabelClaim, StepResizeClaim, StepDeleteClaim:
		if claim == nil || claim.UID != s.UID || !fresh(ck) {
			return
		}
		w.versions[ck]++
		switch s.Kind {
		case StepLabelClaim:
			claim.Labels = *s.Labels
		case StepResizeClaim:
			claim.Size = s.Claim.Size
		default:
			claim.Deleting = true
		}
	case StepRunRestore:
		if claim != nil && claim.UID == s.UID && w.job.State != JobRunning {
			w.job = Job{State: JobRunning, ClaimUID: s.UID, Backup: w.want.RestoreFrom}
			if w.disks[claim.UID].group != "" {
				w.fail("restore", "the restore runs over a member")
			}
		}
	case StepApplySet:
		if like := w.sets[s.Like]; s.Like != "" && (like == nil || like.Template.Revision != s.Template.Revision) {
			return // The template to copy is gone.
		}
		if set == nil || fresh(sk) {
			w.sets[s.Member] = &Set{Template: *s.Template}
			w.versions[sk]++
		}
	case StepStopSet:
		if set != nil && fresh(sk) {
			w.sets[s.Member] = &Set{Template: set.Template, Stopped: true}
			w.versions[sk]++
		}
	case StepDeleteSet:
		if set != nil && fresh(sk) {
			delete(w.sets, s.Member)
			w.versions[sk]++
		}
	case StepDeletePod:
		if pod != nil && pod.uid == s.UID {
			w.stop(pod)
			if f := w.facts(); slices.Contains(f.voters, s.Member) {
				w.hurt[s.Member] = true
			}
		}
	case StepSetBudget:
		w.budget = s.MinAvailable
	case StepOpenServices:
		w.services = true
	case StepRemoveFinalizer:
		w.exists, w.services = false, false
		w.sets = map[string]*Set{}
		for name := range w.versions {
			w.versions[name]++
		}
	default:
		w.refusal = Refusal{}
		if err := w.statement(s); err != nil {
			w.log("refused: %v", err)
			w.refusal = Refusal{Kind: s.Kind, Member: s.Member, Text: err.Error()}
		}
	}
}

// stop deletes a pod. Its server can work for a while after that.
func (w *world) stop(p *simPod) {
	if !p.deleting {
		p.deleting, p.grace = true, 0
		if p.proc != nil && w.chance(50) {
			p.grace = 1 + w.rnd.IntN(3)
		}
	}
	if p.grace == 0 && (p.node < 0 || w.nodes[p.node] == nodeUp) {
		p.proc = nil
	}
}

// facts is the truth that the checks need.
type facts struct {
	leader           string
	voters, incoming []string
	identity         map[string]string
	up, healthy      map[string]bool
	works            map[string]bool // also with a pod that nobody stops
	claim            map[string]Claim
	identityOf       map[string]string // claim UID to identity
	hurt             []string
	budget           int
	groups           map[string]string // claim UID to group
	deleted          bool
	pending          bool              // a change of the members is on its way
	promised         map[string]bool   // voters with a learner of the same name
	recorded         map[string]bool   // claim UIDs in the record
	bad              map[string]string // revision to a voter that cannot run it
	silent           map[string]bool   // members whose kubelet does nothing
	runs             map[string]bool   // members with a server process
	foreign          map[string]bool
	image            map[string]string // the image of each pod
	worked           map[string]bool   // members whose pod was ready once
	turn             string            // the target of a restart in the record
	young            bool              // the group is still being created
	back             bool              // the wanted image is the old one of the upgrade
	readyAt          map[string]time.Duration
	passed, soak     time.Duration
	wanted           string
	tolerated        int
	revision         map[string]string // the revision of each set
}

// config returns the newest member list. It is the committed one, unless a disk
// has a newer list on top of it.
func (w *world) config() *config {
	best := w.acked
	for _, uid := range sorted(w.disks) {
		d := w.disks[uid]
		if best != nil && d.last.at() > best.index && d.last.contains(w.acked) && (best == w.acked || d.last.term > best.term) {
			best = d.last
		}
	}
	if best == nil {
		return nil
	}
	return best.cfg
}

func (w *world) facts() facts {
	f := facts{up: map[string]bool{}, works: map[string]bool{}, healthy: map[string]bool{}, claim: map[string]Claim{}, identity: map[string]string{},
		identityOf: map[string]string{}, hurt: sorted(w.hurt), budget: w.budget, groups: map[string]string{},
		promised: map[string]bool{}, deleted: w.want.Deleted, recorded: map[string]bool{}, bad: map[string]string{}, revision: map[string]string{},
		silent: map[string]bool{}, runs: map[string]bool{}, foreign: map[string]bool{}, image: map[string]string{}, worked: map[string]bool{}, readyAt: map[string]time.Duration{},
		passed: w.passed, soak: w.want.Soak, wanted: w.want.Image}
	for name, p := range w.pods {
		f.runs[name] = p.proc != nil
		f.silent[name] = p.node >= 0 && w.nodes[p.node] == nodeSilent
		f.foreign[name], f.image[name], f.readyAt[name] = p.foreign, p.template.Image, p.readyAt
		f.worked[name] = !p.readySince.IsZero()
	}
	f.young = w.rec.Bootstrap != nil
	f.back = w.rec.Update != nil && w.rec.Update.From == w.want.Image
	if op := w.rec.Operation; op != nil && op.Kind == OperationRestart {
		f.turn = op.Target
	}
	for _, m := range w.rec.Members {
		f.recorded[m.ClaimUID] = true
	}
	for name, s := range w.sets {
		f.revision[name] = s.Template.Revision
	}
	for name, c := range w.claims {
		f.claim[name] = *c
	}
	for uid, d := range w.disks {
		f.identityOf[uid] = d.id
		if d.group != "" {
			f.groups[uid] = d.group
		}
	}
	cfg := w.config()
	l := w.leader()
	if l != nil {
		cfg = l.disk.last.cfg
		f.leader = l.name
	}
	if w.acked != nil {
		f.pending = cfg != w.acked.cfg || len(cfg.incoming) > 0
		if l == nil {
			// Only a leader shows a change on its way, so without one nobody can
			// ask the planner to know it.
			cfg = w.acked.cfg
		}
	}
	if cfg == nil {
		return f
	}
	for _, p := range cfg.voters {
		f.voters = append(f.voters, p.Name)
	}
	for _, p := range cfg.incoming {
		f.incoming = append(f.incoming, p.Name)
	}
	for _, peer := range cfg.everyone() {
		if _, twice := f.identity[peer.Name]; twice {
			f.promised[peer.Name] = true
			continue
		}
		f.identity[peer.Name] = peer.Identity
		if o := w.pods[peer.Name]; o != nil && o.proc == nil && images[o.template.Image].broken != "" &&
			(o.node < 0 || w.nodes[o.node] == nodeUp) &&
			w.claims[peer.Name] != nil && !w.claims[peer.Name].Lost {
			f.bad[o.template.Revision] = peer.Name
		}
		p := w.byID(peer.Identity)
		if p == nil || !w.talks(p.pod.node) || !p.disk.member() {
			continue
		}
		follows := l != nil && (p == l || p.leader == l.name && l.disk.last.at()-p.disk.last.at() <= 1)
		f.works[peer.Name] = follows && (!p.pod.deleting || w.nodes[p.pod.node] == nodeSilent)
		if p.pod.deleting {
			continue
		}
		if l == nil && !p.pod.started && w.now.Sub(p.pod.progress) >= patience {
			continue // It takes part in nothing for half an hour.
		}
		f.up[peer.Name] = true
		f.healthy[peer.Name] = follows
	}
	for _, name := range f.voters {
		if f.healthy[name] {
			f.tolerated++
		}
	}
	f.tolerated -= majority(len(f.voters))
	return f
}

// judge compares a step with the truth at the moment when it is carried out,
// and with the moment before if something happened that nobody could see.
func (w *world) judge(s Step, window []snapshot) {
	wrong := map[string]int{}
	text := map[string]string{}
	for _, moment := range window {
		for check, why := range moment.facts.check(s) {
			wrong[check]++
			text[check] = why
		}
	}
	for _, check := range sorted(wrong) {
		if wrong[check] == len(window) {
			w.describe()
			w.fail(check, "%s %s: %s", s.Kind, s.Member, text[check])
		}
	}
}

// check returns each rule that a step breaks.
func (f facts) check(s Step) map[string]string {
	out := map[string]string{}
	voter := slices.Contains(f.voters, s.Member) || slices.Contains(f.incoming, s.Member)
	count := func(set []string, good map[string]bool, without string) int {
		n := 0
		for _, name := range set {
			if good[name] && name != without {
				n++
			}
		}
		return n
	}
	stops := s.Kind == StepDeletePod || s.Kind == StepStopSet || s.Kind == StepDeleteSet
	if f.pending && f.leader != "" && !f.deleted && (stops && voter && f.runs[s.Member] || s.Kind == StepTransfer || s.Kind == StepAddMember ||
		s.Kind == StepRemoveMember || s.Kind == StepReplaceMember) {
		out["changing"] = "the members change already"
	}
	if stops && voter && !f.deleted {
		if c, ok := f.claim[s.Member]; ok && c.Deleting && f.identityOf[c.UID] == f.identity[s.Member] {
			out["last-copy"] = "the volume goes away with the pod"
		}
		if s.Kind != StepDeletePod && (f.healthy[s.Member] || f.leader == "" && f.up[s.Member]) {
			out["quorum"] = "a voter loses its set"
		}
		if len(f.voters) > 1 || len(f.incoming) > 0 {
			for _, set := range [][]string{f.voters, f.incoming} {
				for _, good := range []map[string]bool{f.up, f.healthy} {
					need := majority(len(set))
					if len(set) > 0 && count(set, good, "") >= need && count(set, good, s.Member) < need {
						out["quorum"] = "the others are no majority"
					}
				}
			}
			if f.leader == s.Member {
				out["leader"] = "it leads and did not hand over"
			}
			managed := 0
			for _, name := range f.voters {
				if !f.foreign[name] {
					managed++
				}
			}
			if f.up[s.Member] && f.budget < managed {
				out["budget"] = "a drain could stop another voter at the same time"
			}
			for _, other := range f.hurt {
				if other != s.Member && f.up[s.Member] {
					out["one-disruption"] = other + " is not back yet"
				}
			}
		}
	}
	if s.Kind == StepDeletePod && voter && f.healthy[s.Member] && !f.deleted {
		if f.silent[s.Member] {
			out["silent-node"] = "nobody stops this pod, and the work waits for it"
		}
		last, updated := f.image[s.Member] != f.wanted, 0
		early := ""
		for _, name := range f.voters {
			if name == s.Member || f.foreign[name] {
				continue
			}
			last = last && f.image[name] == f.wanted
			updated++
			if f.passed-f.readyAt[name] < f.soak {
				early = name
			}
		}
		if last && updated > 0 && early != "" && !f.back {
			out["soak"] = early + " has just become ready"
		}
	}
	if s.Kind == StepAddMember && !f.pending && !f.promised[s.Member] && slices.Contains(sorted(f.identity), s.Member) && !slices.Contains(f.voters, s.Member) {
		// If the only voter stops at this moment, nothing commits until it is back, with the vote or without it. So the
		// vote takes nothing away.
		present := len(f.voters) != 1 || f.works[f.voters[0]]
		if next := append(slices.Clone(f.voters), s.Member); present && count(next, f.works, "") < majority(len(next)) {
			out["quorum"] = "one more voter gives no majority"
		}
	}
	// The server refuses a second change of the members, and REMOVE takes a
	// learner before the voter of the same name.
	if (s.Kind == StepRemoveMember && !f.promised[s.Member] || s.Kind == StepReplaceMember) && !f.pending && slices.Contains(f.voters, s.Member) {
		var next []string
		for _, name := range f.voters {
			if name != s.Member {
				next = append(next, name)
			}
		}
		if s.Kind == StepReplaceMember {
			next = append(next, s.To)
		}
		good := f.works
		if f.healthy[s.Member] {
			good = f.healthy
		}
		if count(next, good, "") < majority(len(next)) {
			out["quorum"] = "the new voters are no majority"
		}
		if f.leader == s.Member {
			out["leader"] = "it leads and did not hand over"
		}
	}
	if s.Kind == StepDeleteClaim && f.deleted && !f.recorded[s.UID] {
		out["not-ours"] = "the claim is not in the record"
	}
	if s.Kind == StepDeleteClaim && !f.deleted {
		c := f.claim[s.Member]
		id := f.identityOf[s.UID]
		if id != "" && id == f.identity[s.Member] {
			out["last-copy"] = "the volume belongs to a listed member"
		} else if c.Labels.RetiredAt.IsZero() {
			out["last-copy"] = "nobody noted that the member left"
		}
		for name, listed := range f.identity {
			if listed == c.Labels.Identity {
				out["last-copy"] = "its notes say that it belongs to " + name
			}
		}
		if f.tolerated < 1 {
			out["last-copy"] = "the group tolerates no failure"
		}
	}
	if s.Kind == StepApplySet && voter && f.revision[s.Member] != "" && f.revision[s.Member] != s.Template.Revision {
		if other := f.bad[s.Template.Revision]; other != "" && other != s.Member {
			out["spread"] = "it gets settings that " + other + " cannot run with"
		}
		// Before the end of the creation no client can reach the group.
		if f.worked[s.Member] && f.turn != s.Member && !f.young && out["spread"] == "" {
			out["unannounced"] = "it worked, and no restart of it is in the record"
		}
	}
	if s.Kind == StepApplySet && s.Template.Start.Create {
		if len(f.groups) > 0 && f.groups[f.claim[s.Member].UID] == "" {
			out["one-group"] = "a group exists, and this server may create another one"
		}
	}
	return out
}

// disturb lets one thing go wrong, or one person act.
func (w *world) disturb() {
	name := w.pick(slices.DeleteFunc(sorted(w.pods), func(name string) bool { return w.pods[name].foreign }))
	settled := true
	f := w.facts()
	for _, v := range f.voters {
		settled = settled && f.healthy[v]
	}
	// In a mild history a failure waits until the group is whole.
	hit := name != "" && (!w.mild || settled && len(f.voters) > 2 && len(w.hurt) == 0 && len(f.incoming) == 0)
	if w.wipes > 0 && w.chance(w.wipes) {
		// Somebody wipes a disk and lets the server take its own vote back.
		if l := w.leader(); hit && w.pods[name].proc != nil && l != nil && l.name != name {
			w.log("the disk of %s is wiped", name)
			w.disks[w.claims[name].UID] = &disk{wiped: true}
			w.pods[name].proc.disk = w.disks[w.claims[name].UID]
			w.replace[name] = w.chance(50)
			w.talk(false)
		}
		if f = w.facts(); f.leader != "" {
			w.person(f)
		}
		return
	}
	if w.guests > 0 && w.chance(w.guests) {
		w.guest()
		return
	}
	if w.jumps > 0 && w.chance(w.jumps) {
		w.now, w.passed = w.now.Add(8*24*time.Hour), w.passed+8*24*time.Hour
		w.relabel(f)
		return
	}
	switch n := w.rnd.IntN(100); {
	case n < 8:
		if hit {
			if node := w.pods[name].node; node >= 0 {
				w.nodes[node] = []nodeState{nodeCut, nodeDead, nodeSilent}[w.rnd.IntN(3)]
				if w.silent {
					w.nodes[node] = nodeSilent
				}
				w.log("node %d of %s fails (%d)", node, name, w.nodes[node])
				w.kubelets()
			}
		}
	case n < 28:
		w.heal()
	case n < 34:
		if hit {
			w.log("the pod of %s is deleted", name)
			w.stop(w.pods[name])
		}
	case n < 38:
		if c := w.claims[name]; hit && c != nil {
			w.log("somebody deletes the volume of %s", name)
			c.Deleting = true
			w.versions["claim/"+name]++
		}
	case n < 42:
		if c := w.claims[name]; hit && c != nil && !c.Lost {
			w.log("the volume of %s is lost", name)
			c.Lost = true
			w.versions["claim/"+name]++
			w.disks[c.UID] = &disk{}
			w.kubelets()
		}
	case n < 44:
		if c := w.claims[name]; hit && c != nil && w.pods[name].proc != nil && !c.Lost {
			w.log("the disk of %s is wiped", name)
			w.disks[c.UID] = &disk{wiped: true}
			w.stop(w.pods[name])
			w.pods[name].proc = nil
		}
	case n < 47:
		if name != "" {
			w.log("the operator cannot reach %s", name)
			w.deaf[name] = true
		}
	case n < 52:
		w.want.Members = []int{1, 3, 3, 5, 5, 7}[w.rnd.IntN(6)]
		w.versions["resource"]++
		w.log("somebody wants %d members", w.want.Members)
	case n < 60:
		w.setImage(w.pick(append(slices.Clone(w.images), w.want.Image)))
		w.versions["resource"]++
		w.log("somebody wants image %s as %s", w.want.Image, w.want.Revision)
	case n < 62:
		w.want.Paused = !w.want.Paused
		w.versions["resource"]++
	case n < 64:
		w.want.StorageClass = []string{"a", "b"}[w.rnd.IntN(2)]
		w.want.StorageSize += 5
		w.versions["resource"]++
		w.log("somebody wants class %s", w.want.StorageClass)
	case n < 67:
		if hit {
			w.log("somebody asks to replace %s", name)
			w.replace[name] = true
			w.versions["set/"+name]++
		}
	case n < 72:
		w.person(f)
	case n < 78:
		if p := w.pods[name]; p != nil && p.proc != nil && w.chance(30) {
			w.log("the pod of %s has to start again", name)
			p.renew = true
		} else if p != nil {
			w.drain(p, f)
		}
	case n < 80:
		if w.exists && (!w.mild || len(f.voters) > 0 && settled) {
			w.log("somebody deletes the resource")
			w.want.Deleted = true
			w.versions["resource"]++
		}
	case n < 83:
		if set := sorted(w.sets); hit && len(set) > 0 {
			name := w.pick(set)
			w.log("somebody deletes the set of %s", name)
			delete(w.sets, name)
			w.versions["set/"+name]++
		}
	case n < 85:
		if w.chance(30) {
			w.now = w.now.Add(-3 * time.Hour)
		} else {
			w.now, w.passed = w.now.Add(8*24*time.Hour), w.passed+8*24*time.Hour
		}
	case n < 87:
		if l := w.leader(); l != nil {
			ok := l.disk.last.version < 2
			for _, p := range l.disk.last.cfg.everyone() {
				o := w.byID(p.Identity)
				ok = ok && o != nil && images[o.pod.template.Image].reads >= 2 && images[o.pod.template.Image].knows != 0
			}
			if ok {
				if w.chance(50) {
					w.log("somebody starts the new log version")
					w.append(l, l.disk.last.cfg, 2)
				} else {
					w.log("somebody enables a new feature")
					w.append(l, l.disk.last.cfg, l.disk.last.version)
					l.disk.last.features |= 1
				}
				w.settle(l)
			}
		}
	case n < 89:
		w.relabel(f)
	case n < 91:
		w.guest()
	default:
		w.talk(false)
		w.probes()
	}
}

// relabel is a person who writes the identity of a voter on the volume of a
// former member.
func (w *world) relabel(f facts) {
	for _, name := range sorted(w.claims) {
		if c := w.claims[name]; !c.Labels.RetiredAt.IsZero() && len(f.voters) > 0 {
			c.Labels.Identity = f.identity[w.pick(f.voters)]
			w.versions["claim/"+name]++
			w.log("somebody writes %s on the volume of %s", c.Labels.Identity, name)
			return
		}
	}
}

// guest is a person who starts a server of the group outside the cluster.
func (w *world) guest() {
	l := w.leader()
	if l == nil || w.pods["guest"] != nil || len(l.disk.last.cfg.voters) < 3 {
		return
	}
	w.log("somebody starts the server guest")
	w.nodes = append(w.nodes, nodeUp)
	p := &simPod{uid: w.id("pod"), name: "guest", node: len(w.nodes) - 1, claim: w.id("disk"), foreign: true, started: true,
		template: Template{Image: "v3", Start: Start{Peers: []string{l.name, "guest"}}}, progress: w.now}
	d := &disk{}
	w.pods["guest"], w.disks[p.claim] = p, d
	p.proc = &proc{name: "guest", pod: p, disk: d}
}

// heal repairs one failure.
func (w *world) heal() {
	for n := range w.nodes {
		if w.nodes[n] != nodeUp {
			w.log("node %d is back", n)
			w.nodes[n] = nodeUp
			break
		}
	}
	clear(w.deaf)
	if w.want.Paused {
		w.want.Paused = false
		w.versions["resource"]++
	}
	if w.job.State == JobFailed {
		w.job = Job{}
	}
}

// person runs a statement by hand.
func (w *world) person(f facts) {
	l := w.leader()
	if l == nil || len(f.voters) < 2 {
		return
	}
	name := w.pick(f.voters)
	s := Step{Kind: StepTransfer, Leader: l.name, To: name, Configuration: l.disk.last.cfg.index}
	if w.chance(40) {
		s.Kind, s.Member, s.To = StepRemoveMember, name, ""
	}
	if learners := l.disk.last.cfg.learners; len(learners) > 0 && w.chance(30) {
		s.Kind, s.Member, s.To = StepAddMember, learners[w.rnd.IntN(len(learners))].Name, ""
	}
	for _, voter := range f.voters {
		if p := w.pods[voter]; p != nil && p.proc != nil && p.proc.disk.group == "" && w.chance(50) {
			s.Kind, s.Member, s.To = StepReplaceMember, voter, ""
		}
	}
	w.hand(s)
}

// hand runs a statement of a person.
func (w *world) hand(s Step) {
	w.log("somebody runs %s %s%s", s.Kind, s.Member, s.To)
	w.byHand = true
	if err := w.statement(s); err != nil {
		w.log("refused: %v", err)
	}
	w.byHand = false
}

// drain asks the disruption budget as an eviction does.
func (w *world) drain(p *simPod, f facts) {
	ready := 0
	for _, name := range f.voters {
		if o := w.pods[name]; o != nil && o.ready && !o.deleting {
			ready++
		}
	}
	after := ready
	if p.ready {
		after--
	}
	if slices.Contains(f.voters, p.name) && after < w.budget {
		w.log("the budget keeps %s", p.name)
		p.evict = true
		return
	}
	w.log("a drain stops %s", p.name)
	w.stop(p)
}

// people do the work that only a person can do, in the last part of a
// history.
func (w *world) people() {
	if !w.exists {
		w.recreate()
	}
	if w.job.State == JobFailed {
		w.job = Job{}
	}
	if w.last.Reason == ReasonVolumesExist && !w.want.Deleted {
		// The API server refuses a change of restoreFrom, so the resource goes.
		w.log("somebody deletes the resource to make it without restoreFrom")
		w.want.Deleted, w.plain = true, true
		w.versions["resource"]++
	}
	if w.last.Reason == ReasonForeignMember {
		if l := w.leader(); l != nil {
			s := Step{Kind: StepRemoveMember, Leader: l.name, Member: "guest", Configuration: l.disk.last.cfg.index}
			if l.name == "guest" {
				s.Kind, s.Member, s.To = StepTransfer, "", w.pick(w.facts().voters)
			}
			w.hand(s)
		}
	}
	if w.last.Reason == ReasonDowngradeRefused || w.last.Reason == ReasonRollbackRefused {
		w.setImage("v3")
		w.versions["resource"]++
	}
	stuck := map[string]bool{}
	if op := w.rec.Operation; op != nil && w.last.Stalled {
		stuck[op.Target], stuck[op.Successor] = true, true
	}
	for _, name := range sorted(w.pods) {
		// A person reads which work stands still and looks at the nodes.
		if p := w.pods[name]; w.ruins && (stuck[name] || w.last.Stalled && w.rec.Bootstrap != nil) &&
			p.node >= 0 && w.nodes[p.node] != nodeUp && !w.replace[name] {
			w.log("somebody asks to replace %s", name)
			w.replace[name] = true
			w.versions["set/"+name]++
		}
	}
	for _, warning := range w.last.Warnings {
		if (warning.Reason == ReasonVolumeEmpty || w.ruins && warning.Reason == ReasonNodeUnknown) && !w.replace[warning.Member] {
			w.log("somebody asks to replace %s", warning.Member)
			w.replace[warning.Member] = true
			w.versions["set/"+warning.Member]++
		}
	}
}

// recreate makes a deleted resource again.
func (w *world) recreate() {
	w.log("somebody makes the resource again")
	w.exists, w.want.Deleted, w.rec = true, false, Record{}
	w.versions["resource"]++
	w.budget = 0
	switch {
	case w.plain:
		w.want.RestoreFrom, w.plain = "", false
	case w.chance(10):
		w.want.RestoreFrom = "other"
	}
	if !w.chance(w.keepJob) {
		w.job = Job{}
	}
}

// tick lets time pass.
func (w *world) tick(calm bool) {
	step := time.Duration(1+w.rnd.IntN(9)) * minute
	w.now, w.passed = w.now.Add(step), w.passed+step
	w.kubelets()
	w.talk(calm)
	w.probes()
	if w.job.State == JobRunning && w.chance(40) {
		w.job.State = JobDone
		if !calm && w.chance(30) {
			w.job.State = JobFailed
		} else if d := w.disks[w.job.ClaimUID]; d != nil {
			d.restored = true
		}
	}
	if !w.exists && w.chance(30) {
		w.recreate()
	}
}

func (w *world) dump() string { return strings.Join(w.trace, "\n") }

// describe writes the state of all volumes and pods to the trace.
func (w *world) describe() {
	f := w.facts()
	w.log("leader %s, voters %v to %v, up %v, healthy %v", f.leader, f.voters, f.incoming, f.up, f.healthy)
	for _, name := range sorted(w.claims) {
		c := w.claims[name]
		d := w.disks[c.UID]
		w.log("claim %s: %+v", name, *c)
		w.log("  disk %s of %s: term %d, last %d, commit %d, copying %d, removed %v", d.id, d.group, d.term, d.last.at(), d.commit.at(), d.copying, d.removed)
		if d.last != nil {
			w.log("  its list: %+v", *d.last.cfg)
		}
	}
	for _, name := range sorted(w.pods) {
		p := w.pods[name]
		w.log("pod %s on node %d: %+v, runs %v, hung %v, deleting %v", name, p.node, p.template, p.proc != nil, p.hung, p.deleting)
	}
	w.log("record %+v, operation %+v, bootstrap %+v", w.rec, w.rec.Operation, w.rec.Bootstrap)
}

// opens is true if the image can read a log up to this entry.
func (i image) opens(e *entry) bool { return i.reads >= e.version && e.uses()&^i.knows == 0 }
