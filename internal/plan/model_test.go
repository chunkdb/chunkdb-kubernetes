package plan

import (
	"flag"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

var (
	histories = flag.Int("histories", 300, "number of random histories")
	oneSeed   = flag.Uint64("seed", 0, "run only this history and print it")
)

// rounds is the bound for the way to the wanted state after the last failure.
const rounds = 500

// patient is the number of rounds with the same reason to wait after which
// nothing new can happen. It is longer than every pause of the planner.
const patient = 60

// play runs one history: a wild part, and a calm part in which the group must
// reach the wanted state. It ends early when enough is set.
func play(seed uint64, next func(Desired, Observed) Decision, shape func(*world), enough *atomic.Bool) *world {
	w := newWorld(seed, next)
	if shape != nil {
		shape(w)
	}
	for range 20 + w.rnd.IntN(120) {
		w.tick(false)
		if w.chance(30) {
			w.disturb()
		}
		for range w.rnd.IntN(4) {
			w.operator(false)
		}
		if len(w.violations) > 0 || enough.Load() {
			return w
		}
	}
	w.log("---- the failures stop ----")
	// Some nodes never come back. People then ask for replacements.
	w.ruins = w.chance(40)
	for n := range w.nodes {
		if !w.ruins || w.chance(40) {
			w.nodes[n] = nodeUp
		}
	}
	if l := w.leader(); l != nil && !l.pod.foreign && (w.trap || w.ruins && w.chance(20)) {
		w.log("the kubelet of the leader %s dies, and its pod is deleted", l.name)
		w.nodes[l.pod.node], w.ruins = nodeSilent, true
		w.stop(l.pod)
	}
	for len(w.nodes) < 20 {
		w.nodes = append(w.nodes, nodeUp)
	}
	clear(w.deaf)
	for _, p := range w.pods {
		if p.progress.After(w.now) {
			p.progress = w.now // The operator has a steady clock for this.
		}
	}
	w.want.Paused = false
	w.want.Members = min(w.want.Members, 7)
	if images[w.want.Image].broken != "" || images[w.want.Image].reads < 2 {
		w.setImage("v3")
	}
	w.versions["resource"]++
	same, before := 0, ""
	for range rounds {
		w.tick(true)
		w.people()
		w.operator(true)
		now := fmt.Sprint(w.last.Step.Kind, w.last.Reason, w.last.Message, w.last.Stalled)
		if same++; now != before || w.last.Step.Kind.acts() {
			same, before = 0, now
		}
		if same > patient {
			break
		}
		if len(w.violations) > 0 || w.reached() || enough.Load() {
			return w
		}
		if w.last.Step.Kind == StepNone {
			w.fail("progress", "the planner is content, but %s", w.missing())
			return w
		}
	}
	// Whatever does not end in the wanted state has told a person.
	why := w.hopeless()
	told := w.last.NeedsDecision || w.last.Stalled || len(w.last.Warnings) > 0
	switch {
	case why == "" || w.last.Step.Kind.acts() && !w.last.Stalled:
		w.describe()
		w.fail("progress", "still at %s %s (%s) after the last failure: %s; %s", w.last.Step.Kind, w.last.Reason, w.last.Message, w.missing(), why)
	case !told:
		w.describe()
		w.fail("told", "%s, but the planner says %s (%s)", why, w.last.Reason, w.last.Message)
	}
	return w
}

// reached is true if the planner is content and the truth agrees.
func (w *world) reached() bool { return w.last.Step.Kind == StepNone && w.missing() == "" }

// missing says what is not as wanted.
func (w *world) missing() string {
	f := w.facts()
	switch {
	case !w.exists:
		return "there is no resource"
	case f.leader == "":
		return "nobody leads"
	case len(f.voters) != w.want.Members || len(f.incoming) > 0:
		return fmt.Sprintf("the voters are %v", f.voters)
	case w.rec.Operation != nil || w.rec.Bootstrap != nil:
		return "work is still open"
	case !w.shared || !w.users || !w.services:
		return "users or Services are missing"
	case len(w.sets) != w.want.Members:
		return fmt.Sprintf("the sets are %v", sorted(w.sets))
	}
	for _, name := range f.voters {
		p, set := w.pods[name], w.sets[name]
		switch {
		case !f.healthy[name]:
			return name + " is not healthy"
		case p.template.Revision != w.want.Revision || set.Template.Revision != w.want.Revision:
			return name + " has old settings"
		case p.renew:
			return name + " has to start again"
		case set.Template.Start.Create:
			return name + " could create a group"
		case w.claims[name].Labels.GroupID == "" || w.claims[name].Labels.NextMember < w.rec.NextMember:
			return name + " has no notes on its volume"
		}
	}
	return ""
}

// hopeless says why nobody but a person can go on.
func (w *world) hopeless() string {
	if w.remade && w.last.Reason == ReasonTwoGroups {
		return "a wiped founder made another group"
	}
	cfg := w.config()
	if w.ruins {
		if why := w.ruined(cfg); why != "" {
			return why
		}
	}
	if cfg == nil {
		if b := w.rec.Bootstrap; b != nil && b.Mode != BootstrapAdopt {
			c := w.claims[b.Founder]
			if c != nil && !c.Lost && !c.Deleting && c.UID == w.rec.Members[b.Founder].ClaimUID {
				return ""
			}
		}
		return "no volume has a group"
	}
	if !slices.ContainsFunc(cfg.voters, func(p Peer) bool { return p.Name != "guest" }) {
		return "only a foreign server has a vote"
	}
	alive := func(p Peer) bool {
		c, pod := w.claims[p.Name], w.pods[p.Name]
		if pod != nil && pod.foreign {
			return pod.disk().id == p.Identity
		}
		if c != nil && c.Deleting && (pod == nil || pod.proc == nil) {
			return false // The next start would take the volume away.
		}
		return c != nil && !c.Lost && w.disks[c.UID].id == p.Identity
	}
	if !cfg.quorum(alive) {
		return "most voters lost their volume"
	}
	return ""
}

// ruined says what the broken nodes make impossible.
func (w *world) ruined(cfg *config) string {
	works := func(name string) bool {
		p := w.pods[name]
		return p != nil && p.node >= 0 && (w.nodes[p.node] == nodeUp || w.talks(p.node) && p.proc != nil && !p.deleting)
	}
	if b := w.rec.Bootstrap; cfg == nil && b != nil && !works(b.Founder) {
		return "the founder is on a broken node"
	}
	if w.rec.GroupID == "" && w.rec.Bootstrap == nil {
		return "objects of an earlier group are on a broken node"
	}
	for _, name := range sorted(w.pods) {
		if p := w.pods[name]; p.proc != nil && p.disk().group == "" && p.deleting && w.nodes[p.node] == nodeSilent {
			return "nobody can stop the empty server of " + name
		}
	}
	if cfg != nil && !cfg.quorum(func(p Peer) bool {
		pod := w.pods[p.Name]
		if c := w.claims[p.Name]; c != nil && c.Deleting && pod != nil && pod.proc == nil {
			return false
		}
		return works(p.Name) && w.disks[pod.claim] != nil && w.disks[pod.claim].id == p.Identity
	}) {
		return "too few voters have their data and a node that works"
	}
	return ""
}

func forSeeds(from, n uint64, next func(Desired, Observed) Decision, shape func(*world), done func(uint64, *world) bool) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var stop atomic.Bool
	seed := from
	for range runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				mine := seed
				seed++
				if stop.Load() || mine >= from+n {
					mu.Unlock()
					return
				}
				mu.Unlock()
				w := play(mine, next, shape, &stop)
				mu.Lock()
				if !stop.Load() && done(mine, w) {
					stop.Store(true)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

func TestModel(t *testing.T) {
	if *oneSeed != 0 {
		w := play(*oneSeed, Next, nil, new(atomic.Bool))
		t.Log("\n" + w.dump())
		for _, v := range w.violations {
			t.Errorf("%s: %s", v.check, v.text)
		}
		return
	}
	steps, reasons := map[StepKind]int{}, map[Reason]int{}
	hopeless, bad := 0, 0
	forSeeds(1, uint64(*histories), Next, nil, func(seed uint64, w *world) bool {
		for k, n := range w.steps {
			steps[k] += n
		}
		for r, n := range w.reasons {
			reasons[r] += n
		}
		if len(w.violations) == 0 && !w.reached() {
			hopeless++
		}
		for _, v := range w.violations {
			bad++
			t.Errorf("seed %d breaks %s: %s", seed, v.check, v.text)
		}
		return bad > 20
	})
	t.Logf("%d histories, %d ended with a group that only a person can help", *histories, hopeless)
	t.Logf("steps %v", steps)
	t.Logf("reasons %v", reasons)
	if hopeless > *histories/2 {
		t.Errorf("too many histories lose the group, so the model proves little")
	}
	if *histories >= 300 {
		for _, k := range []StepKind{StepWriteRecord, StepApplyShared, StepCreateClaim, StepLabelClaim, StepResizeClaim,
			StepDeleteClaim, StepRunRestore, StepApplySet, StepStopSet, StepDeleteSet, StepDeletePod, StepSetBudget, StepTransfer,
			StepAddMember, StepRemoveMember, StepReplaceMember, StepCreateUsers, StepOpenServices, StepRemoveFinalizer} {
			if steps[k] == 0 {
				t.Errorf("no history had the step %s", k)
			}
		}
	}
}

// TestNonsense mixes observations of different groups. The planner must
// survive them, say why it waits, and act only on what it has seen.
func TestNonsense(t *testing.T) {
	var before *world
	kinds := map[StepKind]int{}
	for seed := uint64(1); seed <= 15; seed++ {
		w := play(seed, Next, nil, new(atomic.Bool))
		if before == nil {
			before = w
			continue
		}
		from := append(before.history, w.history...)
		before = w
		for range 300 {
			s := w.mix(from)
			s.seen.Direct, s.seen.Users, s.seen.Shared = true, w.chance(90), w.chance(90)
			d := Next(s.want, s.seen)
			kinds[d.Step.Kind]++
			if why := nonsense(d, s.seen); why != "" {
				t.Fatalf("seed %d: %s in %+v", seed, why, d)
			}
		}
	}
	t.Log(kinds)
}

func nonsense(d Decision, seen Observed) string {
	s, m := d.Step, seen.Members[d.Step.Member]
	if d.Reason == "" || d.Message == "" {
		return "no reason"
	}
	groups := map[string]bool{}
	for _, m := range seen.Members {
		if m.Claim != nil && m.Claim.Labels.GroupID != "" {
			groups[m.Claim.Labels.GroupID] = true
		}
		if m.Server != nil && m.Server.GroupID != "" {
			groups[m.Server.GroupID] = true
		}
	}
	switch s.Kind {
	case StepRefresh:
		return "a refresh after a direct look"
	case StepDeletePod:
		if m.Pod == nil || m.Pod.UID != s.UID || m.Pod.Deleting {
			return "a pod that is not there"
		}
	case StepLabelClaim, StepResizeClaim, StepDeleteClaim, StepRunRestore:
		if m.Claim == nil || m.Claim.UID != s.UID {
			return "a claim that is not there"
		}
	case StepCreateClaim:
		if m.Claim != nil {
			return "a second claim"
		}
	case StepApplySet:
		if s.Template.Start.Create && (len(groups) > 0 || seen.Record.GroupID != "") {
			return "a create flag beside a group"
		}
	case StepTransfer, StepAddMember, StepRemoveMember, StepReplaceMember, StepCreateUsers:
		if l := seen.Members[s.Leader].Server; l == nil || !l.Leads || l.Fenced {
			return "a statement for a server that does not lead"
		}
	}
	return ""
}
