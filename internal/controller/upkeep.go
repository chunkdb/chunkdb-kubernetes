package controller

import (
	"context"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

// readerLag is how many entries a member may be behind to serve reads. The server uses the same number for a healthy one.
const readerLag = 1024

// upkeep keeps what follows from the spec and the present group, and what no step of the planner names: the labels of
// the pods, the Services, the network policy and the monitor. None of it stops a server. While the resource is paused only
// the labels follow the group, because clients find the leader with them.
func (w *work) upkeep(ctx context.Context, l *look) error {
	if l.want.Deleted || !l.seen.Lease {
		return nil
	}
	for name, pod := range l.pods {
		if pod.DeletionTimestamp.IsZero() {
			if err := w.labelPod(ctx, l, name, pod); err != nil {
				return err
			}
		}
	}
	if l.want.Paused || !l.seen.Shared {
		return nil // The first step of a group makes these in its order.
	}
	if err := w.keepBundle(ctx, l); err != nil {
		return err
	}
	if err := w.keepClaims(ctx, l); err != nil {
		return err
	}
	if err := w.keepSets(ctx, l); err != nil {
		return err
	}
	for _, service := range objects.Services(l.group) {
		if service.Name != objects.MembersService(l.group.Name) && !l.seen.Services {
			continue // The planner says when the group opens for clients.
		}
		if err := w.ensure(ctx, l.group, service); err != nil {
			return err
		}
	}
	policy := objects.NetworkPolicy(l.group, w.Operator)
	if policy == nil {
		if err := w.drop(ctx, l, &networkingv1.NetworkPolicy{}); err != nil {
			return err
		}
	} else if err := w.ensure(ctx, l.group, policy); err != nil {
		return err
	}
	if err := w.request(ctx, l); err != nil {
		return err
	}
	return w.memory.attempt("monitor", l.seen.Now, func() error { return w.monitor(ctx, l) })
}

// keepSets writes the template of this version of the operator to the sets that have an older one. No pod restarts for it.
func (w *work) keepSets(ctx context.Context, l *look) error {
	for _, name := range slices.Sorted(maps.Keys(l.sets)) {
		set := l.sets[name]
		if !metav1.IsControlledBy(set, l.group) || !set.DeletionTimestamp.IsZero() {
			continue
		}
		if fresh := objects.Refresh(l.group, set); fresh != nil {
			if err := w.Client.Update(ctx, fresh); err != nil {
				return failure("change", set, err)
			}
		}
	}
	return nil
}

// sizeAgain is the pause before the operator asks once more for a size that it did not get.
const sizeAgain = 10 * time.Minute

// keepClaims notes on a claim why its member has to start again, and asks again for a larger size after a while.
func (w *work) keepClaims(ctx context.Context, l *look) error {
	for _, name := range slices.Sorted(maps.Keys(l.claims)) {
		claim, pod := l.claims[name], l.pods[name]
		if cause := l.causes[name]; cause != "" && pod != nil {
			claim = claim.DeepCopy()
			if claim.Annotations == nil {
				claim.Annotations = map[string]string{}
			}
			claim.Annotations[objects.RenewedAnnotation] = cause
			if err := w.Client.Update(ctx, claim); err != nil {
				return failure("change", claim, err)
			}
			continue
		}
		if refused, ok := w.memory.sizes[claim.UID]; ok && !refused.never && refused.size == l.want.StorageSize &&
			claim.Spec.Resources.Requests.Storage().Value() < refused.size && l.seen.Now.Sub(refused.at) >= sizeAgain {
			if err := w.resize(ctx, l, claim.DeepCopy()); err != nil {
				return err
			}
		}
	}
	return nil
}

// keepBundle keeps the ConfigMap with the CA. What the operator remembers of its content can be older than a change that
// people made, so any difference only makes the next look decide again.
func (w *work) keepBundle(ctx context.Context, l *look) error {
	config := &corev1.ConfigMap{}
	err := w.Direct.Get(ctx, types.NamespacedName{Namespace: w.key.Namespace, Name: objects.CAConfigMap(l.group.Name)}, config)
	switch {
	case client.IgnoreNotFound(err) != nil:
		return failure("read", config, err)
	case err != nil || config.Data[objects.CAKey] != string(l.shared.bundle):
		w.memory.shared = nil
		return nil
	case metav1.IsControlledBy(config, l.group):
		return nil
	}
	return w.ensure(ctx, l.group, objects.CABundle(l.group, string(l.shared.bundle)))
}

func (w *work) monitor(ctx context.Context, l *look) error {
	if monitor := objects.PodMonitor(l.group); monitor != nil {
		delete(w.memory.none, objects.PodMonitorKind)
		return w.ensure(ctx, l.group, monitor)
	}
	return w.none(ctx, l, objects.PodMonitorKind)
}

// none deletes the object of another operator that the spec does not want any more. It looks once.
func (w *work) none(ctx context.Context, l *look, kind schema.GroupVersionKind) error {
	if w.memory.none[kind] {
		return nil
	}
	none := &unstructured.Unstructured{}
	none.SetGroupVersionKind(kind)
	// Without the kind, or without the right to it, there is none.
	if err := w.drop(ctx, l, none); err != nil && !meta.IsNoMatchError(err) && !apierrors.IsForbidden(err) {
		return err
	}
	w.memory.none[kind] = true
	return nil
}

// drop deletes the object with the name of the group if it is one of the group.
func (w *work) drop(ctx context.Context, l *look, object client.Object) error {
	if err := w.Client.Get(ctx, w.key, object); err != nil {
		return client.IgnoreNotFound(err)
	}
	if w.owner(l.group, object) != nil {
		return nil
	}
	return w.delete(ctx, object)
}

// labelPod keeps the labels that choose the pods of two Services and of the disruption budget. Without a leader they
// stay as they are, except that a member which says that it does not lead loses the label of the leader.
func (w *work) labelPod(ctx context.Context, l *look, name string, pod *corev1.Pod) error {
	labels := maps.Clone(pod.Labels)
	set := func(label string, on bool) {
		if on {
			labels[label] = "true"
		} else {
			delete(labels, label)
		}
	}
	own := l.readings[name].Server
	if leader, ok := l.leader(); ok {
		votes := false
		for _, p := range append(leader.Server.Voters, leader.Server.Incoming...) {
			votes = votes || p.Name == name
		}
		set(objects.LeaderLabel, leader.Target.Member == name)
		set(objects.VoterLabel, votes)
		readers := 0
		reads := func(name string) bool {
			for _, p := range leader.Server.Progress {
				if p.Name == name {
					s := l.readings[name].Server
					return p.Connected && !p.NeedsSnapshot && p.Lag <= readerLag && l.isReady(name) && s != nil && s.State == plan.ServerMember
				}
			}
			return false
		}
		for other := range l.pods {
			if reads(other) {
				readers++
			}
		}
		set(objects.ReaderLabel, reads(name) || readers == 0 && leader.Target.Member == name && l.isReady(name))
	} else if own != nil && !own.Leads {
		set(objects.LeaderLabel, false)
	}

	notes := maps.Clone(pod.Annotations)
	if l.isReady(name) {
		if notes == nil {
			notes = map[string]string{}
		}
		notes[objects.ReadySinceAnnotation] = readySince(pod).Format(time.RFC3339)
	}
	if equality.Semantic.DeepEqual(labels, pod.Labels) && equality.Semantic.DeepEqual(notes, pod.Annotations) {
		return nil
	}
	changed := pod.DeepCopy()
	changed.Labels, changed.Annotations = labels, notes
	return failure("label", pod, w.Client.Patch(ctx, changed, client.MergeFromWithOptions(pod, client.MergeFromWithOptimisticLock{})))
}

func (l *look) isReady(name string) bool {
	m := l.seen.Members[name]
	return m.Pod != nil && m.Pod.Ready && !m.Pod.Deleting
}

const (
	// certificatePause is the time between two questions for the certificate of a member that shows an old one.
	certificatePause = time.Minute
	// certificateLate is how long a member may show an old certificate. Kubernetes brings a new one into the pod within
	// about two minutes, and the server takes it ten seconds later.
	certificateLate = 5 * time.Minute
)

// compareCertificates asks each member that answers for the certificate that it shows, until it is the one in the Secret.
func (w *work) compareCertificates(ctx context.Context, l *look) {
	if l.shared == nil || l.shared.leaf == nil || w.memory.servers == nil || l.want.Deleted {
		return
	}
	want := string(l.shared.leaf.Raw)
	for name, r := range l.readings {
		pod := l.pods[name]
		// A pod that mounts another Secret gets the new one with its settings.
		if pod == nil || r.Err != nil && r.Err.Failure != server.BadCertificate || objects.MountedTLSSecret(pod.Spec) != objects.TLSSecret(l.group) {
			continue
		}
		s := w.memory.shown[pod.UID]
		if s.raw == want || !s.asked.IsZero() && l.seen.Now.Sub(s.asked) < certificatePause {
			continue
		}
		shown, _ := w.memory.servers.Certificate(ctx, r.Target)
		s.asked = l.seen.Now
		switch {
		case shown == nil:
		case string(shown.Raw) == want:
			s.raw, s.since = want, time.Time{}
		case s.since.IsZero():
			s.since = l.seen.Now
		case r.Err == nil && l.seen.Now.Sub(s.since) >= certificateLate && !l.want.Paused:
			// It does not see the new files by itself. If this does not help either, it has to start again.
			w.memory.servers.ReloadTLS(ctx, r)
		}
		w.memory.shown[pod.UID] = s
	}
}

// oldCertificates are the members that show another certificate than the one in the Secret for too long.
func (w *work) oldCertificates(l *look) []string {
	var names []string
	for name, pod := range l.pods {
		if s := w.memory.shown[pod.UID]; !s.since.IsZero() && l.seen.Now.Sub(s.since) >= certificateLate {
			names = append(names, name)
		}
	}
	slices.SortFunc(names, byNumber)
	return names
}
