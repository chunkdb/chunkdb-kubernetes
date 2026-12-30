package controller

import (
	"context"
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// readerLag is how many entries a member may be behind to serve reads. The server uses the same number for a healthy one.
const readerLag = 1024

// upkeep keeps what follows from the spec and the present group, and what no step of the planner names: the labels of
// the pods, the Services, the network policy and the monitor. None of it stops a server.
func (w *work) upkeep(ctx context.Context, l *look) error {
	if l.want.Paused || l.want.Deleted || !l.seen.Lease {
		return nil
	}
	for name, pod := range l.pods {
		if pod.DeletionTimestamp.IsZero() {
			if err := w.labelPod(ctx, l, name, pod); err != nil {
				return err
			}
		}
	}
	if !l.seen.Shared {
		return nil // The first step of a group makes these in its order.
	}
	for _, service := range objects.Services(l.group) {
		if service.Name != objects.MembersService(l.group.Name) && !l.seen.Services {
			continue // The planner says when the group opens for clients.
		}
		if _, err := w.ensure(ctx, l.group, service); err != nil {
			return err
		}
	}
	policy := objects.NetworkPolicy(l.group, w.Operator)
	if policy == nil {
		if err := w.drop(ctx, l, &networkingv1.NetworkPolicy{}); err != nil {
			return err
		}
	} else if _, err := w.ensure(ctx, l.group, policy); err != nil {
		return err
	}
	if err := w.memory.attempt("backups", l.seen.Now, func() error { return w.scheduleBackups(ctx, l) }); err != nil {
		return err
	}
	return w.memory.attempt("monitor", l.seen.Now, func() error { return w.monitor(ctx, l) })
}

func (w *work) monitor(ctx context.Context, l *look) error {
	if monitor := objects.PodMonitor(l.group); monitor != nil {
		w.memory.noMonitor = false
		_, err := w.ensure(ctx, l.group, monitor)
		return err
	}
	if w.memory.noMonitor {
		return nil
	}
	none := &unstructured.Unstructured{}
	none.SetGroupVersionKind(objects.PodMonitorKind)
	// Without the kind, or without the right to it, there is none.
	if err := w.drop(ctx, l, none); err != nil && !meta.IsNoMatchError(err) && !apierrors.IsForbidden(err) {
		return err
	}
	w.memory.noMonitor = true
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
