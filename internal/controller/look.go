package controller

import (
	"cmp"
	"context"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

const defaultSoak = 10 * time.Minute

// look is one observation of a group: what the planner gets, and the objects and answers that it was made from. A step
// uses these objects and no later ones, so their versions are the condition of each change.
type look struct {
	group *v1beta1.ChunkdbGroup
	want  plan.Desired
	seen  plan.Observed

	claims   map[string]*corev1.PersistentVolumeClaim
	sets     map[string]*appsv1.StatefulSet
	pods     map[string]*corev1.Pod
	readings map[string]server.Reading
	shared   *shared
	// causes has the members that have to start again, with the note that their claim does not have yet.
	causes map[string]string
	// unowned is true if an object of the group has lost its owner.
	unowned bool
}

// observe looks at a group in the order that the planner asks for: first it asks the servers, and then it reads the
// objects. The first list of the pods gives only the addresses. If the pod of a member is another one in the second
// list, its answer came from a server that is gone, and it does not count. With direct the objects come from the API
// server and not from the cache. With grave every member gets the whole time for its answer.
func (w *work) observe(ctx context.Context, direct, grave bool) (*look, error) {
	var from client.Reader = w.Client
	if direct {
		from = w.Direct
	}
	group, err := w.group(ctx, from)
	if err != nil {
		return nil, err
	}
	asked, err := w.listPods(ctx, from)
	if err != nil {
		return nil, err
	}
	l := &look{readings: map[string]server.Reading{}, causes: map[string]string{}}
	l.seen.Direct = direct
	if l.shared, err = w.checkShared(ctx, group); err != nil {
		return nil, err
	}
	if servers := w.memory.servers; servers != nil {
		var targets []server.Target
		for member, pod := range asked {
			if pod.Status.PodIP != "" && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
				targets = append(targets, server.Target{
					Member: member, Endpoint: objects.Endpoint(group, member),
					Address: net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(objects.ServerPort)),
					Limit:   w.memory.limit(pod, grave, w.Clock.Now()),
				})
			}
		}
		l.readings = servers.ReadAll(ctx, targets)
		w.memory.doubt(l.readings, w.Clock.Now())
	}

	if l.group, err = w.group(ctx, from); err != nil {
		return nil, err
	}
	if err := w.read(ctx, from, l); err != nil {
		return nil, err
	}
	for member := range l.readings {
		before, now := asked[member], l.pods[member]
		if now == nil || now.UID != before.UID || now.Status.PodIP != before.Status.PodIP {
			delete(l.readings, member)
		}
	}
	return l, w.translate(ctx, l)
}

func (w *work) group(ctx context.Context, from client.Reader) (*v1beta1.ChunkdbGroup, error) {
	group := &v1beta1.ChunkdbGroup{}
	if err := from.Get(ctx, w.key, group); err != nil {
		return nil, err
	}
	if group.UID != w.memory.uid {
		return nil, errStale // The resource was made again.
	}
	return group, nil
}

func (w *work) listPods(ctx context.Context, from client.Reader) (map[string]*corev1.Pod, error) {
	list := &corev1.PodList{}
	if err := from.List(ctx, list, w.ofGroup()...); err != nil {
		return nil, err
	}
	pods := map[string]*corev1.Pod{}
	for i := range list.Items {
		pod := &list.Items[i]
		if member := pod.Labels[objects.MemberLabel]; pod.Name == objects.PodName(member) {
			pods[member] = pod
		}
	}
	return pods, nil
}

func (w *work) ofGroup() []client.ListOption {
	return []client.ListOption{client.InNamespace(w.key.Namespace), client.MatchingLabels{objects.GroupLabel: w.key.Name}}
}

// read reads the objects of all members and the disruption budget.
func (w *work) read(ctx context.Context, from client.Reader, l *look) error {
	var err error
	if l.pods, err = w.listPods(ctx, from); err != nil {
		return err
	}
	sets := &appsv1.StatefulSetList{}
	if err := from.List(ctx, sets, w.ofGroup()...); err != nil {
		return err
	}
	l.sets = map[string]*appsv1.StatefulSet{}
	for i := range sets.Items {
		if set := &sets.Items[i]; set.Name == set.Labels[objects.MemberLabel] {
			l.sets[set.Name] = set
			l.unowned = l.unowned || l.numbered(set.Name) && metav1.GetControllerOf(set) == nil
		}
	}
	claims := &corev1.PersistentVolumeClaimList{}
	if err := from.List(ctx, claims, w.ofGroup()...); err != nil {
		return err
	}
	l.claims = map[string]*corev1.PersistentVolumeClaim{}
	for i := range claims.Items {
		claim := &claims.Items[i]
		if member := claim.Labels[objects.MemberLabel]; claim.Name == objects.ClaimName(member) {
			l.claims[member] = claim
		}
	}
	budget := &policyv1.PodDisruptionBudget{}
	switch err := from.Get(ctx, w.key, budget); {
	case client.IgnoreNotFound(err) != nil:
		return err
	case err == nil && metav1.IsControlledBy(budget, l.group) && budget.Spec.MinAvailable != nil:
		l.seen.Budget = budget.Spec.MinAvailable.IntValue()
	}
	l.seen.Services = true
	for _, name := range []string{l.group.Name, objects.LeaderService(l.group.Name), objects.ReadersService(l.group.Name)} {
		service := &corev1.Service{}
		err := from.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: name}, service)
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		l.seen.Services = l.seen.Services && err == nil && metav1.IsControlledBy(service, l.group)
		l.unowned = l.unowned || err == nil && metav1.GetControllerOf(service) == nil && w.owner(l.group, service) == nil
	}
	return nil
}

// translate says the same in the words of the planner.
func (w *work) translate(ctx context.Context, l *look) error {
	l.want = w.wanted(l.group)
	if l.want.Deleted && l.orphans() {
		l.want.DeleteVolumes = false
	}
	l.seen.Now = w.Clock.Now()
	l.seen.Lease = ctx.Err() == nil // It ends as soon as the lease is lost.
	l.seen.Record = recordOf(l.group.Status)
	l.seen.Shared = l.shared.ready()
	l.seen.Refusal = w.memory.refusal
	l.seen.Members = map[string]plan.Member{}

	names := map[string]bool{}
	for name := range l.claims {
		names[name] = true
	}
	for name := range l.sets {
		names[name] = true
	}
	for name := range l.pods {
		names[name] = true
	}
	present := map[types.UID]bool{}
	var broken *problem
	for _, name := range slices.Sorted(maps.Keys(names)) {
		m := plan.Member{}
		if claim := l.claims[name]; claim != nil {
			var err error
			if m.Claim, err = claimOf(claim); err != nil {
				broken = ask(reasonAnnotation, "%s; correct or remove it", err)
			}
			present[claim.UID] = true
			if refused := w.memory.sizes[claim.UID]; refused.size == l.want.StorageSize {
				if m.Claim.Fixed = refused.never; !refused.never {
					m.Claim.Refused = refused.why
				}
			}
			m.Replace = m.Replace || asksReplacement(claim)
		}
		if set := l.sets[name]; set != nil {
			m.Set = setOf(l.group, set)
			m.Replace = m.Replace || asksReplacement(set)
		}
		if pod := l.pods[name]; pod != nil {
			present[pod.UID] = true
			reading, answered := l.readings[name]
			if answered {
				m.Server = reading.Server
			}
			node, err := w.nodeOf(ctx, pod)
			if err != nil {
				return err
			}
			seen := w.memory.watch(pod, answered && reading.Err == nil, l.seen.Now)
			m.Pod = podOf(l.group, pod, node, seen, l.seen.Now)
			copied := l.copyOf(name)
			m.Pod.ProgressAt = w.memory.progress(pod, reading, copied, seen.silent, l.seen.Now)
			m.Pod.Copy = copyText(copied)
			// A cordon can also mean that people only want no new pods there. The operator sees no eviction that the budget
			// refused, so it helps only a member that does not move any more.
			m.Pod.Evict = node.drained && !m.Pod.Ready && l.seen.Now.Sub(m.Pod.ProgressAt) >= stuckFor
			m.Pod.NoNode = noNode(pod)
			m.Pod.Renew = w.renews(name, pod, l.claims[name], l)
			m.Replace = m.Replace || asksReplacement(pod)
		}
		l.seen.Members[name] = m
	}
	w.memory.forget(present)
	l.seen.Users = w.hasUsers(ctx, l)
	if broken != nil {
		return broken // The rest of the look is good enough for the Services.
	}
	return nil
}

// orphans is true if people delete the resource and keep its objects (--cascade=orphan). The volumes stay then too,
// whatever the spec says, because the servers go on with them. Kubernetes marks the resource with a finalizer. It takes
// the mark away after it has taken the owner from each object, so an object without an owner says the same.
func (l *look) orphans() bool {
	return controllerutil.ContainsFinalizer(l.group, metav1.FinalizerOrphanDependents) || l.unowned
}

func asksReplacement(object client.Object) bool {
	return object.GetAnnotations()[objects.ReplaceAnnotation] == "true"
}

func (w *work) wanted(group *v1beta1.ChunkdbGroup) plan.Desired {
	spec := group.Spec
	want := plan.Desired{
		Group: group.Name, Members: int(spec.Members), Image: spec.Image, Release: imageRelease(spec.Image),
		Revision: objects.Revision(group, spec.Image), Soak: defaultSoak, StorageSize: spec.Storage.Size.Value(),
		DeleteVolumes: spec.Volumes.OnDelete == v1beta1.DeleteVolumes, Paused: spec.Paused, Deleted: !group.DeletionTimestamp.IsZero(),
	}
	if spec.Update.Soak != nil {
		want.Soak = spec.Update.Soak.Duration
	}
	if spec.Storage.ClassName != nil {
		want.StorageClass = *spec.Storage.ClassName
	}
	if spec.RestoreFrom != nil {
		want.RestoreFrom = spec.RestoreFrom.Name
	}
	return want
}

// imageRelease reads the version in a tag such as example/chunkdb:2.1.0. A digest tells none.
func imageRelease(image string) plan.Release {
	image, _, _ = strings.Cut(image, "@")
	at := strings.LastIndex(image, ":")
	if at < strings.LastIndex(image, "/") || at < 0 {
		return plan.Release{}
	}
	return releaseOf(strings.TrimPrefix(image[at+1:], "v"))
}

func claimOf(claim *corev1.PersistentVolumeClaim) (*plan.Claim, error) {
	owner, err := objects.OwnerOf(claim)
	c := &plan.Claim{
		UID: string(claim.UID), Lost: claim.Status.Phase == corev1.ClaimLost, Deleting: !claim.DeletionTimestamp.IsZero(),
		Size: claim.Spec.Resources.Requests.Storage().Value(),
		Labels: plan.Labels{GroupID: owner.GroupID, Identity: owner.Identity, NextMember: owner.NextMember,
			RestoredFrom: owner.RestoredFrom, RetiredAt: owner.RetiredAt},
	}
	if claim.Spec.StorageClassName != nil {
		c.Class = *claim.Spec.StorageClassName
	}
	return c, err
}

// templateOf reads the image, the revision and the start flags of a pod or a set.
func templateOf(group *v1beta1.ChunkdbGroup, meta metav1.ObjectMeta, spec corev1.PodSpec) plan.Template {
	start := objects.StartOf(spec)
	t := plan.Template{Image: cmp.Or(meta.Annotations[objects.ImageAnnotation], start.Image), Revision: meta.Annotations[objects.TemplateHashAnnotation],
		Start: plan.Start{Create: start.Create, GroupID: start.GroupID, Learner: !start.Voter}}
	for _, endpoint := range start.Peers {
		t.Start.Peers = append(t.Start.Peers, objects.MemberOf(group, endpoint))
	}
	return t
}

func setOf(group *v1beta1.ChunkdbGroup, set *appsv1.StatefulSet) *plan.Set {
	return &plan.Set{
		Template: templateOf(group, set.Spec.Template.ObjectMeta, set.Spec.Template.Spec),
		Stopped:  set.Spec.Replicas != nil && *set.Spec.Replicas == 0,
		// A set of an earlier resource with this name goes away by itself. One without any owner was adopted before.
		Deleting: !set.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(set, group),
	}
}

func podOf(group *v1beta1.ChunkdbGroup, pod *corev1.Pod, node nodeWord, seen signs, now time.Time) *plan.Pod {
	p := &plan.Pod{
		UID: string(pod.UID), Template: templateOf(group, pod.ObjectMeta, pod.Spec),
		Process: processOf(pod, node, seen, now), Deleting: !pod.DeletionTimestamp.IsZero(), ReadySince: readySince(pod),
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == objects.ServerContainer {
			p.Started = status.Started != nil && *status.Started
		}
	}
	p.Ready = condition(pod, corev1.PodReady) == corev1.ConditionTrue
	return p
}

// noNode is why Kubernetes finds no node for a pod.
func noNode(pod *corev1.Pod) string {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && pod.Spec.NodeName == "" {
			return cmp.Or(c.Message, c.Reason, "it waits for one")
		}
	}
	return ""
}

func condition(pod *corev1.Pod, kind corev1.PodConditionType) corev1.ConditionStatus {
	for _, c := range pod.Status.Conditions {
		if c.Type == kind {
			return c.Status
		}
	}
	return corev1.ConditionUnknown
}

// readySince is the last time when the pod became ready. A pod that is not ready any more has it in an annotation.
func readySince(pod *corev1.Pod) time.Time {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return c.LastTransitionTime.UTC()
		}
	}
	since, err := time.Parse(time.RFC3339, pod.Annotations[objects.ReadySinceAnnotation])
	if err != nil {
		return time.Time{}
	}
	return since
}

const (
	// overtime is how long a pod may exist after the time that it had for its stop.
	overtime = time.Minute
	// wordLasts is how long the word of a kubelet counts. The kubelet starts a container that ends again and again at
	// least every five minutes, and says so.
	wordLasts = 6 * time.Minute
)

// processOf says whether the server of a pod runs. The operator may not read nodes, and the pod itself keeps the last word
// of the kubelet when its node is lost, so three signs tell that the node does not report. A pod that was ready becomes
// not ready while its containers still are. Later Kubernetes evicts the pod, and says so. And a pod whose time for the
// stop is over exists only while no kubelet confirms its end.
//
// A pod that was not ready when its node was lost has no first sign. Its kubelet may have said that no container runs, and
// the server can have started since. Time alone proves nothing, because Kubernetes evicts no pod while most nodes are
// lost. So this word counts only while the operator sees that the kubelet still writes to the pod. Otherwise the server
// counts as running, which holds back every step that needs a stopped one.
//
// An operator that may read nodes knows better: then the word of the kubelet counts exactly while its node reports.
func processOf(pod *corev1.Pod, node nodeWord, seen signs, now time.Time) plan.Process {
	switch {
	case node.known && !node.reports:
		return plan.ProcessUnknown
	case pod.Status.Phase == corev1.PodUnknown || pod.Status.Reason == "NodeLost",
		condition(pod, corev1.ContainersReady) == corev1.ConditionTrue && condition(pod, corev1.PodReady) == corev1.ConditionFalse:
		return plan.ProcessUnknown
	}
	if !pod.DeletionTimestamp.IsZero() && !node.known {
		for _, c := range pod.Status.Conditions {
			if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue && c.Reason == "DeletionByTaintManager" {
				return plan.ProcessUnknown
			}
		}
		grace := time.Duration(0)
		if pod.DeletionGracePeriodSeconds != nil {
			grace = time.Duration(*pod.DeletionGracePeriodSeconds) * time.Second
		}
		if !seen.deleting.IsZero() && now.Sub(seen.deleting) > grace+overtime {
			return plan.ProcessUnknown
		}
	}
	if pod.Spec.NodeName == "" || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return plan.ProcessStopped // Nothing starts in this pod, or nothing starts again.
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == objects.ServerContainer && status.State.Running != nil {
			return plan.ProcessRunning
		}
	}
	if node.known || !seen.silent.IsZero() && seen.wrote.After(seen.silent) && now.Sub(seen.wrote) < wordLasts {
		return plan.ProcessStopped
	}
	return plan.ProcessRunning
}

// nodeWord is what the node of a pod says.
type nodeWord struct {
	known bool // the operator may read it
	// reports is true while its kubelet reports, and drained while nothing new may start on it.
	reports, drained bool
}

// nodeOf reads the node of a pod that is not ready, if the operator may. A pod that is ready raises no question.
func (w *work) nodeOf(ctx context.Context, pod *corev1.Pod) (nodeWord, error) {
	if !w.ReadNodes || pod.Spec.NodeName == "" || condition(pod, corev1.PodReady) == corev1.ConditionTrue {
		return nodeWord{}, nil
	}
	node := &corev1.Node{}
	if err := w.Direct.Get(ctx, types.NamespacedName{Name: pod.Spec.NodeName}, node); err != nil {
		if apierrors.IsNotFound(err) {
			return nodeWord{known: true}, nil // Its pods go soon.
		}
		return nodeWord{}, err
	}
	word := nodeWord{known: true, drained: node.Spec.Unschedulable}
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			word.reports = c.Status != corev1.ConditionUnknown
		}
	}
	return word, nil
}

const (
	// restartLate is how long a member may show an old certificate, or wait with a volume that has grown, before the
	// operator starts it again. Before that the operator has asked the server to read the certificate.
	restartLate = 15 * time.Minute
	// stuckFor is how long a member may stand still before the operator helps a drain with its pod.
	stuckFor = 30 * time.Minute
)

// causes are why a pod has to start again although its settings are right.
func (w *work) causes(pod *corev1.Pod, claim *corev1.PersistentVolumeClaim, l *look) []string {
	late := func(since time.Time) bool { return !since.IsZero() && l.seen.Now.Sub(since) >= restartLate }
	var out []string
	if late(w.memory.shown[pod.UID].since) && l.shared.leaf != nil {
		out = append(out, "certificate-"+l.shared.leaf.SerialNumber.Text(16))
	}
	// Some storage grows a file system only when a pod mounts it.
	waits := slices.ContainsFunc(claim.Status.Conditions, func(c corev1.PersistentVolumeClaimCondition) bool {
		return c.Type == corev1.PersistentVolumeClaimFileSystemResizePending && c.Status == corev1.ConditionTrue
	})
	switch {
	case !waits:
		delete(w.memory.waits, pod.UID)
	case w.memory.waits[pod.UID].IsZero():
		w.memory.waits[pod.UID] = l.seen.Now
	case late(w.memory.waits[pod.UID]):
		out = append(out, "size-"+claim.Spec.Resources.Requests.Storage().String())
	}
	return out
}

// renews is true if a pod has to start again for a cause that is noted on its claim together with this pod. Each cause
// restarts a member once, also if the operator starts again meanwhile. If that does not help, another restart would not
// either, and the status names the cause. A spent cause does not hide one of another kind.
func (w *work) renews(member string, pod *corev1.Pod, claim *corev1.PersistentVolumeClaim, l *look) bool {
	if claim == nil {
		return false
	}
	kindOf := func(note string) string { kind, _, _ := strings.Cut(note, "-"); return kind }
	notes := strings.Fields(claim.Annotations[objects.RenewedAnnotation]) // such as size-2Gi=<UID of the pod>
	renew, changed := false, false
	for _, cause := range w.causes(pod, claim, l) {
		mine := cause + "=" + string(pod.UID)
		at := slices.IndexFunc(notes, func(note string) bool { return kindOf(note) == kindOf(cause) })
		switch {
		case at >= 0 && notes[at] == mine:
			renew = true
		case at >= 0 && strings.HasPrefix(notes[at], cause+"="):
			// It took the pod before this one.
		case at >= 0:
			notes[at], changed = mine, true
		default:
			notes, changed = append(notes, mine), true
		}
	}
	if changed {
		l.causes[member] = strings.Join(notes, " ") // The upkeep notes it first.
	}
	return renew
}

// copyOf is the copy that a member takes, in its own words or in those of the leader.
func (l *look) copyOf(name string) *chunkdb.ReplicationCopy {
	if r, ok := l.readings[name]; ok && r.Server != nil {
		return r.Copy
	}
	if leader, ok := l.leader(); ok {
		return leader.Copies[name]
	}
	return nil
}

// leader is the member that says that it leads and takes writes, with the highest term.
func (l *look) leader() (server.Reading, bool) {
	var best server.Reading
	found := false
	for _, r := range l.readings {
		s := r.Server
		if s == nil || !s.Leads || s.Fenced || s.GroupID != l.seen.Record.GroupID || s.State != plan.ServerMember {
			continue
		}
		if !found || s.Term > best.Server.Term {
			best, found = r, true
		}
	}
	return best, found
}

// hasUsers is true if the group has the users of the operator. The leader is asked until it says so once.
func (w *work) hasUsers(ctx context.Context, l *look) bool {
	if w.memory.users {
		return true
	}
	leader, ok := l.leader()
	if !ok || l.seen.Record.Bootstrap != nil {
		return false
	}
	has, err := w.memory.servers.HasUsers(ctx, leader.Target)
	w.memory.users = err == nil && has
	return w.memory.users
}
