// Package controller runs the replication groups that the ChunkdbGroup resources describe.
//
// One turn of a group is always the same. It asks the servers, reads the objects, and lets the planner in
// internal/plan name one step. It carries the step out, keeps the labels and Services, and writes the status. It
// remembers nothing that matters: a new operator goes on from the objects, the status and the answers of the servers.
// So it can stop between any two requests.
//
// The first look of a turn can come from the cache. If the planner wants to do something, the turn looks again and
// reads everything from the API server. Each change then carries the version and the UID of the object that was read,
// or the configuration and the term of the group, and none has an effect if somebody was faster.
package controller

import (
	"cmp"
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

const (
	// Finalizer keeps a deleted resource until the operator has written its last notes and deleted what has to go.
	Finalizer = "chunkdb.eventvoid.dev/group"

	// period is the pause between two looks at a group. The label of the leader is late by this time after a failover.
	period = 2 * time.Second
	// soon is the pause after a step.
	soon = 100 * time.Millisecond
	// longest is the longest pause between two tries of something that fails.
	longest = time.Minute
	// patience is how many turns in a row can end because something changed, before the status says so.
	patience = 10
)

// Reconciler runs groups.
type Reconciler struct {
	// Client writes to the API server and reads from the cache, except Secrets and ConfigMaps.
	Client client.Client
	// Direct reads from the API server.
	Direct client.Reader
	Events events.EventRecorder
	Clock  *Clock
	// Connect makes the access to the servers of a group.
	Connect func(server.Config) (Servers, error)
	// Operator is what the objects need to know about the operator.
	Operator objects.Operator
	// ReadNodes is true if the operator may read the nodes. Without it the operator cannot see a drain that hangs, and it
	// knows less about a pod on a node that is lost.
	ReadNodes bool
	// Random gives passwords and keys.
	Random io.Reader

	groups sync.Map // types.NamespacedName to *memory
}

// work is one turn of one group.
type work struct {
	*Reconciler
	key    types.NamespacedName
	memory *memory
	known  *v1beta1.ChunkdbGroup
}

// Reconcile is one turn. It returns when the next one is due.
func (r *Reconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	group := &v1beta1.ChunkdbGroup{}
	if err := r.Client.Get(ctx, request.NamespacedName, group); err != nil {
		if apierrors.IsNotFound(err) {
			r.groups.Delete(request.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	kept, _ := r.groups.LoadOrStore(request.NamespacedName, newMemory(group.UID))
	m := kept.(*memory)
	if m.uid != group.UID {
		m = newMemory(group.UID)
		r.groups.Store(request.NamespacedName, m)
	}
	m.turn.Lock()
	defer m.turn.Unlock()
	m.restart(r.Clock.corrected.Load())

	w := &work{Reconciler: r, key: request.NamespacedName, memory: m, known: group}
	pause, err := w.run(ctx)
	switch {
	case errors.Is(err, errStale) || apierrors.IsConflict(err):
		m.stale++
		return ctrl.Result{RequeueAfter: min(soon<<min(m.stale, 10), period)}, nil
	case err != nil:
		return ctrl.Result{}, err // The queue waits longer after each error.
	}
	m.stale = 0
	return ctrl.Result{RequeueAfter: pause}, nil
}

func (w *work) run(ctx context.Context) (time.Duration, error) {
	if w.known.DeletionTimestamp.IsZero() && !controllerutil.ContainsFinalizer(w.known, Finalizer) {
		// Before anything else exists, or a deletion could leave it behind.
		group := w.known.DeepCopy()
		controllerutil.AddFinalizer(group, Finalizer)
		return soon, failure("change", group, w.Client.Update(ctx, group))
	}
	if !controllerutil.ContainsFinalizer(w.known, Finalizer) {
		return period, nil // It goes away.
	}

	l, d, err := w.decide(ctx)
	if ctx.Err() != nil {
		return 0, ctx.Err() // The lease is lost, or the turn took too long.
	}
	var stop *problem
	if errors.As(err, &stop) {
		return w.standstill(ctx, l, stop)
	}
	if err != nil {
		return 0, err
	}
	if off := w.Clock.Off(); off != 0 {
		return w.standstill(ctx, l, ask(reasonClock, "the clock of the operator is off by %s from the clock of the API server, so the operator changes no member", off))
	}

	acts, what := d.Step.Kind != plan.StepWait && d.Step.Kind != plan.StepNone, ""
	if acts {
		s := d.Step
		what = strings.Join([]string{string(s.Kind), s.Member, s.To, s.UID}, "/")
		err = w.memory.attempt(what, l.seen.Now, func() error {
			log.FromContext(ctx).Info("step", "kind", s.Kind, "member", s.Member, "message", d.Message)
			return w.carryOut(ctx, l, d)
		})
		if errors.Is(err, errStale) && w.memory.stale >= patience {
			err = trouble(reasonChanging, "cannot %s: the objects or the group change faster than the operator can act", d.Message)
		}
		if err != nil && !errors.As(err, &stop) {
			return 0, err
		}
		if s.Kind == plan.StepRemoveFinalizer && stop == nil {
			return period, nil // There is no status any more.
		}
	}
	if err := w.finish(ctx, l, d, stop); err != nil {
		return 0, err
	}
	if acts && stop == nil && !w.memory.again(what) {
		return soon, nil
	}
	return period, nil
}

// finish does the upkeep and writes the status. One write has the outcome of both, so the status cannot change back and
// forth within a turn.
func (w *work) finish(ctx context.Context, l *look, d plan.Decision, stop *problem) error {
	var aside *problem
	w.compareCertificates(ctx, l)
	late := w.upkeep(ctx, l)
	if errors.As(late, &aside) || errors.Is(late, errStale) {
		late = nil
	}
	if err := w.report(ctx, l, d, stop, aside); err != nil {
		return err
	}
	return late
}

// decide looks at the group and asks the planner. Before a step that stops a server, deletes a volume or changes the
// members it looks once more, and the planner has to name the same step again.
func (w *work) decide(ctx context.Context) (*look, plan.Decision, error) {
	l, err := w.observe(ctx, false, false)
	if err != nil {
		return l, plan.Decision{}, err
	}
	if adopted, err := w.adopt(ctx, l); err != nil || adopted {
		return l, plan.Decision{}, cmp.Or(err, errStale)
	}
	d := plan.Next(l.want, l.seen)
	if d.Step.Kind != plan.StepRefresh {
		return l, d, nil
	}
	if l, err = w.observe(ctx, true, false); err != nil {
		return l, plan.Decision{}, err
	}
	d = plan.Next(l.want, l.seen)
	if !grave[d.Step.Kind] {
		return l, d, nil
	}
	if l, err = w.observe(ctx, true, true); err != nil {
		return l, plan.Decision{}, err
	}
	again := plan.Next(l.want, l.seen)
	if a, b := again.Step, d.Step; a.Kind != b.Kind || a.Member != b.Member || a.To != b.To || a.UID != b.UID || a.Leader != b.Leader {
		return l, plan.Decision{}, errStale
	}
	return l, again, nil
}

// grave are the steps that can cost a vote or a copy of the data.
var grave = map[plan.StepKind]bool{
	plan.StepDeletePod: true, plan.StepStopSet: true, plan.StepDeleteSet: true, plan.StepDeleteClaim: true, plan.StepTransfer: true,
	plan.StepAddMember: true, plan.StepRemoveMember: true, plan.StepReplaceMember: true,
}

// standstill reports a problem that comes before any plan. The Services still follow the leader.
func (w *work) standstill(ctx context.Context, l *look, stop *problem) (time.Duration, error) {
	if l == nil {
		return period, nil
	}
	d := plan.Decision{Step: plan.Step{Kind: plan.StepWait}, Reason: plan.Reason(stop.reason), Message: stop.message}
	return period, w.finish(ctx, l, d, stop)
}

// numbered is true for a name that the operator gives to its members.
func (l *look) numbered(name string) bool {
	digits, ok := strings.CutPrefix(name, l.group.Name+"-")
	n, err := strconv.Atoi(digits)
	return ok && err == nil && n >= 0 && strconv.Itoa(n) == digits
}
