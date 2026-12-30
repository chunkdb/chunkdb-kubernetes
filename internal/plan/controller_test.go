package plan_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"maps"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/meta/testrestmapper"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/controller"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

// This file runs the real controller against the simulated group of the model test and a fake API server. The API
// server holds the objects. The simulation plays the kubelets, the volumes and the servers, and judges every step at
// the moment when its request arrives.

// thorough stops the operator at every request, not at some of them.
var thorough = flag.Bool("thorough", false, "stop the operator at every request, and run more histories under stress")

var (
	scheme  = allKinds()
	mapper  = testrestmapper.TestOnlyStaticRESTMapper(scheme)
	decoder = serializer.NewCodecFactory(scheme).UniversalDecoder()
)

// newCluster begins a fake API server. Its tracker leaves out the managed fields, which nothing here reads and which take
// most of the time.
func newCluster() *fake.ClientBuilder {
	return fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithObjectTracker(clienttesting.NewObjectTracker(scheme, decoder))
}

// allKinds has the kinds of other operators too. The fake client would add them at the first use, and all tests share
// one scheme.
func allKinds() *runtime.Scheme {
	scheme := controller.Scheme()
	for _, kind := range []schema.GroupVersionKind{objects.PodMonitorKind, {Group: "cert-manager.io", Version: "v1", Kind: "Certificate"}} {
		scheme.AddKnownTypeWithName(kind, &unstructured.Unstructured{})
		kind.Kind += "List"
		scheme.AddKnownTypeWithName(kind, &unstructured.UnstructuredList{})
	}
	return scheme
}

var errDead = errors.New("this operator is dead")

// rig is a cluster with one group.
type rig struct {
	t     testing.TB
	sim   *plan.Simulation
	api   client.WithWatch // everybody but the operator
	key   types.NamespacedName
	uids  int
	spec  v1beta1.ChunkdbGroupSpec
	quiet bool // do not judge

	reconciler *controller.Reconciler
	// calls counts the requests of the operator to the API server and to the servers. The request number dies ends the
	// operator: before it has an effect, or after it if late is set.
	calls, dies int
	late, dead  bool
	writes      []string
	used        map[string]bool // verb and resource
	events      *events
	stale       client.Client // what the cache of the operator has
	lag         bool
	unknown     string // a resource that the cluster does not have
	refused     string // a request that the API server refuses, such as "create services"
	refusals    int
	refusal     string // its text
	broken      bool   // the refusal is an error of a webhook
	between     func() // runs once, after the servers have answered and before the objects are read
	// view is how the operator got its present look: asked, then read from the API server or from the cache.
	view        string
	looks       int // in a row from the API server
	statuses    []v1beta1.ChunkdbGroupStatus
	limits      []time.Duration                    // of the silent members
	words       map[types.UID]*word                // the last word of each kubelet
	conflicts   map[string]int                     // how many of these requests meet a conflict
	after       func(verb string, o client.Object) // runs after a write of the operator
	denied      bool                               // the servers know another password, until the operator connects anew
	connects    int
	copied      string // a StatefulSet that people made
	nodes       bool   // the operator may read nodes
	cordoned    map[string]bool
	reloads     int
	mirror      string                      // what a webhook puts before the image of each pod
	certificate func(address string) []byte // what the servers show in place of the Secret
}

// word is what a kubelet said last, and since when it says nothing.
type word struct {
	ready bool
	state corev1.ContainerState
	// restarts grows while the container ends again and again.
	restarts int32
	lost     time.Time
}

type events struct {
	mu    sync.Mutex
	texts []string
}

func (e *events) Eventf(_, _ runtime.Object, kind, reason, action, note string, a ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.texts = append(e.texts, strings.Join([]string{kind, reason, action, fmt.Sprintf(note, a...)}, " "))
}

func newRig(t testing.TB, seed uint64, spec v1beta1.ChunkdbGroupSpec) *rig {
	return newRigOn(t, seed, 7, spec)
}

// newRigOn has so many nodes. No two members share one.
func newRigOn(t testing.TB, seed uint64, nodes int, spec v1beta1.ChunkdbGroupSpec) *rig {
	r := &rig{t: t, sim: plan.NewSimulation(seed, nodes), key: types.NamespacedName{Namespace: "maps", Name: "world"}, spec: spec,
		used: map[string]bool{}, events: &events{}, words: map[types.UID]*word{}, conflicts: map[string]int{}}
	r.api = interceptor.NewClient(
		newCluster().WithStatusSubresource(&v1beta1.ChunkdbGroup{}, &corev1.Pod{}, &corev1.PersistentVolumeClaim{}).Build(),
		interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if o.GetUID() == "" {
				r.uids++
				o.SetUID(types.UID(fmt.Sprintf("uid-%d", r.uids)))
			}
			if claim, ok := o.(*corev1.PersistentVolumeClaim); ok {
				claim.Finalizers = []string{"kubernetes.io/pvc-protection"}
			}
			return c.Create(ctx, o, opts...)
		}})
	r.create()
	r.restart()
	return r
}

func minimal(members int32) v1beta1.ChunkdbGroupSpec {
	return v1beta1.ChunkdbGroupSpec{Members: members, Image: "v1", Storage: v1beta1.Storage{Size: resource.MustParse("1Gi")},
		Volumes: v1beta1.Volumes{OnDelete: v1beta1.RetainVolumes}}
}

func (r *rig) must(err error) {
	if err != nil {
		r.t.Helper()
		r.fatal("%v", err)
	}
}

func (r *rig) fatal(format string, a ...any) {
	r.t.Helper()
	r.t.Fatalf("%s\nafter:\n%s\n%s", fmt.Sprintf(format, a...), strings.Join(last(r.writes, 40), "\n"), strings.Join(last(strings.Split(r.sim.Trace(), "\n"), 25), "\n"))
}

func last(lines []string, n int) []string { return lines[max(0, len(lines)-n):] }

// create makes the resource, as a person does.
func (r *rig) create() {
	r.must(r.api.Create(context.Background(), &v1beta1.ChunkdbGroup{
		ObjectMeta: metav1.ObjectMeta{Name: r.key.Name, Namespace: r.key.Namespace, Generation: 1}, Spec: *r.spec.DeepCopy()}))
}

func (r *rig) group() *v1beta1.ChunkdbGroup {
	group := &v1beta1.ChunkdbGroup{}
	err := r.api.Get(context.Background(), r.key, group)
	if apierrors.IsNotFound(err) {
		return nil
	}
	r.must(err)
	return group
}

func (r *rig) change(edit func(*v1beta1.ChunkdbGroup)) {
	group := r.group()
	edit(group)
	r.must(r.api.Update(context.Background(), group))
}

// restart is a new operator that knows nothing.
func (r *rig) restart() {
	r.dead, r.calls, r.dies = false, 0, 0
	served := r.operatorClient(r.api)
	cached := &reader{Client: served, from: func() client.Reader {
		if r.lag {
			return r.stale
		}
		return served
	}, seen: func() { r.view, r.looks = "cache", 0 }}
	direct := &reader{Client: served, from: func() client.Reader { return served }, seen: func() {
		if r.view == "asked" {
			r.view, r.looks = "direct", r.looks+1
		}
	}}
	r.reconciler = &controller.Reconciler{
		Client: cached, Direct: direct, Events: r.events, Clock: controller.ClockOf(r.sim.Now), Random: rand.Reader,
		Connect: func(server.Config) (controller.Servers, error) {
			r.denied = false
			r.connects++
			return &simServers{r}, nil
		},
		ReadNodes: r.nodes,
		Operator:  objects.Operator{Namespace: "operators", PodLabels: map[string]string{"app": "operator"}, ClusterDomain: "cluster.local"},
	}
}

// reader is a client whose reads come from somewhere else and are noted.
type reader struct {
	client.Client
	from func() client.Reader
	seen func()
}

// fresh checks that a step that can cost a vote or data follows two looks of its own, which asked the servers first and then
// read the objects from the API server.
func (r *rig) fresh(what string) {
	if r.view != "direct" || r.looks < 2 {
		r.t.Errorf("%s follows %d direct looks, the last one is %q", what, r.looks, r.view)
	}
	r.view, r.looks = "used", 0
}

func (r *reader) Get(ctx context.Context, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
	switch o.(type) {
	case *corev1.Secret, *corev1.ConfigMap:
		return r.Client.Get(ctx, key, o, opts...)
	}
	return r.from().Get(ctx, key, o, opts...)
}

func (r *reader) List(ctx context.Context, o client.ObjectList, opts ...client.ListOption) error {
	if _, ok := o.(*corev1.PersistentVolumeClaimList); ok {
		r.seen()
	}
	return r.from().List(ctx, o, opts...)
}

// call is one request of the operator. It dies here, or it runs the request.
func (r *rig) call(what string, request func() error) error {
	if r.dead {
		return errDead
	}
	r.calls++
	dies := r.dies > 0 && r.calls == r.dies
	if dies && !r.late {
		r.dead = true
		return errDead
	}
	err := request()
	if dies {
		r.dead = true
		return errDead
	}
	if err != nil && !strings.HasPrefix(what, "get ") {
		r.writes = append(r.writes, what+": "+err.Error())
	}
	return err
}

// resourceOf is the resource of a kind, as rules of rights name it.
func resourceOf(o runtime.Object) string {
	if status, ok := o.(statusOf); ok {
		return resourceOf(status.Object) + "/status"
	}
	kind := o.GetObjectKind().GroupVersionKind().Kind
	if _, ok := o.(*unstructured.Unstructured); !ok {
		kind = strings.TrimSuffix(reflect.TypeOf(o).Elem().Name(), "List")
	}
	if kind == "NetworkPolicy" {
		return "networkpolicies"
	}
	return strings.ToLower(kind) + "s"
}

// operatorClient is the API server as the operator reaches it.
func (r *rig) operatorClient(api client.WithWatch) client.WithWatch {
	do := func(verb string, o runtime.Object, name string, request func() error) error {
		what := verb + " " + resourceOf(o) + " " + name
		r.used[verb+" "+resourceOf(o)] = true
		return r.call(what, func() error {
			if r.unknown == resourceOf(o) {
				return &meta.NoKindMatchError{}
			}
			if r.refused == verb+" "+resourceOf(o) {
				r.refusals++
				if r.broken {
					return apierrors.NewInternalError(errors.New("failed calling webhook: connection refused"))
				}
				return apierrors.NewForbidden(schema.GroupResource{Resource: resourceOf(o)}, name, errors.New(cmp.Or(r.refusal, "exceeded quota")))
			}
			if verb == "get" || verb == "list" {
				return request()
			}
			if key := verb + " " + resourceOf(o); r.conflicts[key] > 0 {
				r.conflicts[key]--
				return apierrors.NewConflict(schema.GroupResource{Resource: resourceOf(o)}, name, errors.New("somebody was faster"))
			}
			r.judge(verb, o)
			err := request()
			if err == nil {
				r.writes = append(r.writes, what)
				if object, ok := o.(client.Object); ok && r.after != nil {
					r.after(verb, object)
				}
			}
			return err
		})
	}
	return interceptor.NewClient(api, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			return do("get", o, key.Name, func() error { return c.Get(ctx, key, o, opts...) })
		},
		List: func(ctx context.Context, c client.WithWatch, o client.ObjectList, opts ...client.ListOption) error {
			return do("list", o, "", func() error { return c.List(ctx, o, opts...) })
		},
		Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			return do("create", o, o.GetName(), func() error { return c.Create(ctx, o, opts...) })
		},
		Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if o.GetResourceVersion() == "" {
				r.t.Errorf("a change of %s %s without the version that was read", resourceOf(o), o.GetName())
			}
			return do("update", o, o.GetName(), func() error { return c.Update(ctx, o, opts...) })
		},
		Patch: func(ctx context.Context, c client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
			if data, err := p.Data(o); err != nil || !strings.Contains(string(data), "resourceVersion") {
				r.t.Errorf("a patch of %s without the version that was read: %s", o.GetName(), data)
			}
			return do("patch", o, o.GetName(), func() error { return c.Patch(ctx, o, p, opts...) })
		},
		Delete: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.DeleteOption) error {
			options := (&client.DeleteOptions{}).ApplyOptions(opts)
			if options.Preconditions == nil || options.Preconditions.UID == nil || options.Preconditions.ResourceVersion == nil {
				r.t.Errorf("%s %s is deleted without its UID and version", resourceOf(o), o.GetName())
			}
			return do("delete", o, o.GetName(), func() error {
				present := o.DeepCopyObject().(client.Object)
				if err := c.Get(ctx, client.ObjectKeyFromObject(o), present); err != nil {
					return err
				}
				if present.GetUID() != *options.Preconditions.UID {
					return apierrors.NewConflict(v1beta1.GroupVersion.WithResource("x").GroupResource(), o.GetName(), errors.New("another UID"))
				}
				return c.Delete(ctx, o, opts...)
			})
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, o client.Object, opts ...client.SubResourceUpdateOption) error {
			return do("update", statusOf{o}, o.GetName(), func() error {
				err := c.SubResource(sub).Update(ctx, o, opts...)
				if group, ok := o.(*v1beta1.ChunkdbGroup); ok && err == nil {
					r.statuses = append(r.statuses, *group.Status.DeepCopy())
				}
				return err
			})
		},
	})
}

type statusOf struct{ client.Object }

// judge lets the simulation look at a request that can stop a server, delete a volume or let a server make a group.
func (r *rig) judge(verb string, o runtime.Object) {
	if r.quiet {
		return
	}
	step := plan.Step{}
	switch o := o.(type) {
	case *appsv1.StatefulSet:
		step.Member = o.Name
		switch {
		case verb == "delete":
			step.Kind = plan.StepDeleteSet
		case *o.Spec.Replicas == 0:
			step.Kind = plan.StepStopSet
		default:
			set := setOf(o)
			step.Kind, step.Template = plan.StepApplySet, &set.Template
		}
	case *corev1.PersistentVolumeClaim:
		if verb != "delete" {
			return
		}
		step.Kind, step.Member, step.UID = plan.StepDeleteClaim, o.Labels[objects.MemberLabel], string(o.UID)
	case *corev1.Pod:
		if verb != "delete" {
			return
		}
		step.Kind, step.Member, step.UID = plan.StepDeletePod, o.Labels[objects.MemberLabel], string(o.UID)
	default:
		return
	}
	if step.Kind != plan.StepApplySet {
		r.fresh(string(step.Kind))
	}
	r.load()
	r.sim.Judge(step)
}

func setOf(o *appsv1.StatefulSet) plan.Set {
	start := objects.StartOf(o.Spec.Template.Spec)
	set := plan.Set{Stopped: *o.Spec.Replicas == 0, Template: plan.Template{Image: start.Image,
		Revision: o.Spec.Template.Annotations[objects.TemplateHashAnnotation],
		Start:    plan.Start{Create: start.Create, GroupID: start.GroupID, Learner: !start.Voter}}}
	for _, endpoint := range start.Peers {
		host, _, _ := strings.Cut(strings.TrimPrefix(endpoint, "chunks://"), "-0.")
		set.Template.Start.Peers = append(set.Template.Start.Peers, host)
	}
	return set
}

// simServers are the servers behind the addresses of the pods.
type simServers struct{ r *rig }

func address(uid string) string { return "10.0.0." + strings.TrimPrefix(uid, "pod") }

func (s *simServers) ReadAll(_ context.Context, targets []server.Target) map[string]server.Reading {
	readings := map[string]server.Reading{}
	_ = s.r.call("ask the servers", func() error {
		for _, target := range targets {
			reading := server.Reading{Target: target, Err: &server.Error{Member: target.Member, Failure: server.NoAnswer, Text: "no answer"}}
			for _, pod := range s.r.sim.Pods() {
				if address(pod.UID)+":4242" != target.Address {
					continue
				}
				if answer := s.r.sim.Answer(pod.UID); answer != nil {
					reading.Err, reading.Server, reading.Applied = nil, answer, s.r.sim.Entries()
					reading.Role = "follower"
					if answer.Leads {
						reading.Role = "leader"
					}
				}
			}
			if reading.Err != nil {
				s.r.limits = append(s.r.limits, target.Limit)
			} else if s.r.denied {
				reading.Err, reading.Server = &server.Error{Member: target.Member, Failure: server.Denied, Text: "denied"}, nil
			}
			readings[target.Member] = reading
		}
		return nil
	})
	s.r.view = "asked"
	if between := s.r.between; between != nil {
		s.r.between = nil
		between()
	}
	return readings
}

func (s *simServers) Certificate(_ context.Context, target server.Target) (*x509.Certificate, error) {
	if s.r.certificate != nil && s.r.certificate(target.Address) != nil {
		block, _ := pem.Decode(s.r.certificate(target.Address))
		return x509.ParseCertificate(block.Bytes)
	}
	set, secret := &appsv1.StatefulSet{}, &corev1.Secret{}
	if err := s.r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: target.Member}, set); err != nil {
		return nil, err
	}
	if err := s.r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: objects.MountedTLSSecret(set.Spec.Template.Spec)}, secret); err != nil {
		return nil, err
	}
	block, _ := pem.Decode(secret.Data[corev1.TLSCertKey])
	return x509.ParseCertificate(block.Bytes)
}

func (s *simServers) ReloadTLS(context.Context, server.Reading) server.Result {
	s.r.reloads++
	return server.Result{Outcome: server.Done}
}

func (s *simServers) HasUsers(context.Context, server.Target) (has bool, err error) {
	err = s.r.call("ask for the users", func() error { has = s.r.sim.HasUsers(); return nil })
	return has, err
}

func (s *simServers) CreateUsers(_ context.Context, leader server.Reading, passwords server.Passwords) server.Result {
	if reflect.ValueOf(passwords.Admin).IsZero() || reflect.ValueOf(passwords.Backup).IsZero() {
		s.r.t.Error("a user gets no password")
	}
	return s.statement(plan.Step{Kind: plan.StepCreateUsers, Leader: leader.Target.Member})
}

func (s *simServers) Change(_ context.Context, leader server.Reading, step plan.Step) server.Result {
	if leader.Target.Member != step.Leader {
		s.r.t.Errorf("%s runs on %s", step.Kind, leader.Target.Member)
	}
	s.r.fresh(string(step.Kind))
	s.r.sim.Judge(step)
	return s.statement(step)
}

func (s *simServers) statement(step plan.Step) server.Result {
	var refused error
	err := s.r.call(string(step.Kind)+" "+step.Member, func() error {
		if refused = s.r.sim.Run(step); refused == nil {
			s.r.writes = append(s.r.writes, string(step.Kind)+" "+step.Member)
		}
		return nil
	})
	switch {
	case err != nil:
		return server.Result{Outcome: server.Unknown, Text: "lost"}
	case refused != nil:
		return server.Result{Outcome: server.Refused, Reason: server.Reason(strings.Fields(refused.Error())[0]), Text: refused.Error()}
	}
	return server.Result{Outcome: server.Done}
}

// load gives the present objects to the simulation.
func (r *rig) load() {
	ctx := context.Background()
	in := client.InNamespace(r.key.Namespace)
	o := plan.Objects{Claims: map[string]plan.Claim{}, Sets: map[string]plan.Set{}, Deleting: map[string]bool{}, Services: true}
	if group := r.group(); group != nil {
		o.Want = plan.Desired{Group: group.Name, Members: int(group.Spec.Members), Image: group.Spec.Image,
			Revision: objects.Revision(group, group.Spec.Image), Deleted: !group.DeletionTimestamp.IsZero(), Soak: 10 * time.Minute}
		if op := group.Status.Operation; op != nil {
			o.Record.Operation = &plan.Operation{Kind: plan.OperationKind(op.Kind), Target: op.Target, Successor: op.Successor}
		}
		if u := group.Status.Update; u != nil {
			o.Record.Update = &plan.Update{From: u.From, To: u.To}
		}
		o.Record.GroupID, o.Record.NextMember = group.Status.GroupID, int(group.Status.NextMember)
		o.Record.Members = map[string]plan.MemberRecord{}
		for _, m := range group.Status.Members {
			if m.Claim != nil {
				o.Record.Members[m.Name] = plan.MemberRecord{ClaimUID: string(m.Claim.UID)}
			}
		}
		if group.Status.Bootstrap != nil {
			o.Record.Bootstrap = &plan.Bootstrap{Founder: group.Status.Bootstrap.Founder}
		}
	}
	claims, sets, pods := &corev1.PersistentVolumeClaimList{}, &appsv1.StatefulSetList{}, &corev1.PodList{}
	r.must(r.api.List(ctx, claims, in))
	r.must(r.api.List(ctx, sets, in))
	r.must(r.api.List(ctx, pods, in))
	for _, c := range claims.Items {
		owner, _ := objects.OwnerOf(&c)
		o.Claims[c.Labels[objects.MemberLabel]] = plan.Claim{UID: string(c.UID), Deleting: c.DeletionTimestamp != nil, Lost: c.Status.Phase == corev1.ClaimLost,
			Labels: plan.Labels{GroupID: owner.GroupID, Identity: owner.Identity, NextMember: owner.NextMember, RetiredAt: owner.RetiredAt}}
	}
	for _, s := range sets.Items {
		if s.Name == r.copied {
			continue
		}
		o.Sets[s.Name] = setOf(&s)
	}
	for _, p := range pods.Items {
		if p.DeletionTimestamp != nil {
			o.Deleting[p.Labels[objects.MemberLabel]] = true
		}
	}
	budget := &policyv1.PodDisruptionBudget{}
	if r.api.Get(ctx, r.key, budget) == nil {
		o.Budget = budget.Spec.MinAvailable.IntValue()
	}
	for _, name := range []string{"world", "world-leader", "world-readers"} {
		o.Services = o.Services && r.api.Get(ctx, types.NamespacedName{Namespace: "maps", Name: name}, &corev1.Service{}) == nil
	}
	r.sim.Load(o)
}

// round lets the cluster work: the controllers of Kubernetes, the kubelets and the servers.
func (r *rig) round() {
	ctx := context.Background()
	if r.lag {
		r.stale = r.copy()
	}
	r.collect()
	r.load()
	r.sim.Round()

	present := map[string]plan.SimulatedPod{}
	for _, p := range r.sim.Pods() {
		present[p.Member] = p
	}
	pods := &corev1.PodList{}
	r.must(r.api.List(ctx, pods, client.InNamespace(r.key.Namespace)))
	for i := range pods.Items {
		pod := &pods.Items[i]
		member := pod.Labels[objects.MemberLabel]
		if p, ok := present[member]; ok && p.UID == string(pod.UID) {
			r.show(pod, p)
			delete(present, member)
			continue
		}
		r.release(pod)
	}
	for _, member := range slices.Sorted(maps.Keys(present)) {
		p, set := present[member], &appsv1.StatefulSet{}
		if r.api.Get(ctx, types.NamespacedName{Namespace: r.key.Namespace, Name: member}, set) != nil {
			continue
		}
		pod := &corev1.Pod{ObjectMeta: *set.Spec.Template.ObjectMeta.DeepCopy(), Spec: *set.Spec.Template.Spec.DeepCopy()}
		for i := range pod.Spec.Containers {
			pod.Spec.Containers[i].Image = r.mirror + pod.Spec.Containers[i].Image // as an admission webhook does
		}
		pod.Name, pod.Namespace, pod.UID, pod.Finalizers = objects.PodName(member), r.key.Namespace, types.UID(p.UID), []string{"test/kubelet"}
		r.must(r.api.Create(ctx, pod))
		r.show(pod, p)
	}
	r.showNodes()
	claims := &corev1.PersistentVolumeClaimList{}
	r.must(r.api.List(ctx, claims, client.InNamespace(r.key.Namespace)))
	for i := range claims.Items {
		if !r.sim.HasClaim(claims.Items[i].Labels[objects.MemberLabel]) {
			r.release(&claims.Items[i])
		}
	}
	if broken := r.sim.Violations(); len(broken) > 0 {
		r.fatal("the operator breaks a rule: %v", broken)
	}
}

// show writes the status of a pod as its kubelet and the node controller do. If the node is lost, the last word of the
// kubelet stays. Only the condition Ready of a pod that was ready changes, and after five minutes the pod is evicted.
func (r *rig) show(pod *corev1.Pod, p plan.SimulatedPod) {
	ctx := context.Background()
	truth := func(b bool) corev1.ConditionStatus {
		if b {
			return corev1.ConditionTrue
		}
		return corev1.ConditionFalse
	}
	said := r.words[pod.UID]
	if said == nil {
		said = &word{state: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}}
		r.words[pod.UID] = said
	}
	if p.Process != plan.ProcessUnknown {
		said.ready, said.lost = p.Ready, time.Time{}
		if p.Process == plan.ProcessRunning {
			said.state = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
		} else {
			said.state = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
			said.restarts++
		}
	} else if said.lost.IsZero() {
		said.lost = r.sim.Now()
	}
	if p.Node >= 0 && pod.Spec.NodeName == "" {
		stays := int64(300)
		pod.Spec.NodeName = fmt.Sprint("node-", p.Node)
		pod.Spec.Tolerations = []corev1.Toleration{{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists,
			Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &stays}}
		r.must(r.api.Update(ctx, pod))
	}
	if p.Node < 0 {
		pod.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled,
			Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "0/3 nodes are available: 3 node(s) didn't match pod anti-affinity rules."}}}
		r.must(r.api.Status().Update(ctx, pod))
		return
	}
	ready := said.ready && said.lost.IsZero()
	pod.Status.PodIP = ""
	if p.Node >= 0 {
		pod.Status.PodIP = address(p.UID)
	}
	since := metav1.NewTime(r.sim.Now())
	if ready {
		since = metav1.NewTime(p.ReadySince)
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: truth(ready), LastTransitionTime: since},
		{Type: corev1.ContainersReady, Status: truth(said.ready)}}
	evict := !said.lost.IsZero() && r.sim.Now().Sub(said.lost) > 5*time.Minute
	if evict {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "DeletionByTaintManager"})
	}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: objects.ServerContainer, State: said.state, RestartCount: said.restarts,
		Started: &p.Started, Ready: said.ready}}
	r.must(r.api.Status().Update(ctx, pod))
	if evict && pod.DeletionTimestamp == nil {
		r.must(r.api.Delete(ctx, pod))
	}
}

// showNodes writes the nodes for an operator that may read them.
func (r *rig) showNodes() {
	if !r.nodes {
		return
	}
	for _, p := range r.sim.Pods() {
		if p.Node < 0 {
			continue
		}
		name, status := fmt.Sprint("node-", p.Node), corev1.ConditionTrue
		if p.Process == plan.ProcessUnknown {
			status = corev1.ConditionUnknown
		}
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if r.api.Get(context.Background(), types.NamespacedName{Name: name}, node) != nil {
			r.must(r.api.Create(context.Background(), node))
		}
		node.Spec.Unschedulable = r.cordoned[name]
		r.must(r.api.Update(context.Background(), node))
		node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: status}}
		r.must(r.api.Status().Update(context.Background(), node))
	}
}

// release deletes an object for good.
func (r *rig) release(o client.Object) {
	ctx := context.Background()
	o.SetFinalizers(nil)
	r.must(client.IgnoreNotFound(r.api.Update(ctx, o)))
	r.must(client.IgnoreNotFound(r.api.Delete(ctx, o)))
}

// collect deletes the objects whose owner is gone.
func (r *rig) collect() {
	uid := types.UID("")
	if group := r.group(); group != nil {
		uid = group.UID
	}
	for _, list := range r.lists() {
		r.must(r.api.List(context.Background(), list, client.InNamespace(r.key.Namespace)))
		items, err := meta.ExtractList(list)
		r.must(err)
		for _, item := range items {
			o := item.(client.Object)
			if owner := metav1.GetControllerOf(o); owner != nil && owner.UID != uid {
				r.must(client.IgnoreNotFound(r.api.Delete(context.Background(), o)))
			}
		}
	}
}

func (r *rig) lists() []client.ObjectList {
	return []client.ObjectList{&appsv1.StatefulSetList{}, &corev1.ServiceList{}, &corev1.ConfigMapList{}, &policyv1.PodDisruptionBudgetList{}, &networkingv1.NetworkPolicyList{}}
}

// copy is what a cache has that gets no news for a while.
func (r *rig) copy() client.Client {
	builder := newCluster().WithStatusSubresource(&v1beta1.ChunkdbGroup{}, &corev1.Pod{})
	for _, list := range append(r.lists(), &corev1.PersistentVolumeClaimList{}, &corev1.PodList{}, &v1beta1.ChunkdbGroupList{}) {
		r.must(r.api.List(context.Background(), list, client.InNamespace(r.key.Namespace)))
		builder.WithLists(list)
	}
	return builder.Build()
}

// turns lets the operator work until it waits for something. It returns false if the operator died.
func (r *rig) turns() bool {
	for range 12 {
		result, err := r.reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: r.key})
		switch {
		case r.dead:
			return false
		case err != nil && !errors.Is(err, errDead):
			r.fatal("the turn failed: %v", err)
		case result.RequeueAfter == 0 || result.RequeueAfter >= time.Second:
			return true
		}
		if r.lag {
			return true
		}
	}
	return true
}

// until runs the cluster and the operator until a condition holds. An operator that dies is replaced by a new one.
func (r *rig) until(what string, rounds int, done func() bool) {
	r.t.Helper()
	for range rounds {
		if !r.turns() {
			r.restart()
		}
		r.round()
		if done() {
			return
		}
	}
	text := ""
	if group := r.group(); group != nil {
		for _, c := range group.Status.Conditions {
			text += fmt.Sprintf("\n%s=%s %s: %s", c.Type, c.Status, c.Reason, c.Message)
		}
	}
	r.fatal("not after %d rounds: %s (%s)%s", rounds, what, r.sim.Missing(), text)
}

func (r *rig) healthy() bool {
	group := r.group()
	return group != nil && r.sim.Missing() == "" && r.is(v1beta1.ConditionHealthy, metav1.ConditionTrue) && r.is(v1beta1.ConditionAvailable, metav1.ConditionTrue)
}

func (r *rig) is(kind string, status metav1.ConditionStatus) bool {
	group := r.group()
	if group == nil {
		return false
	}
	c := meta.FindStatusCondition(group.Status.Conditions, kind)
	return c != nil && c.Status == status
}

func (r *rig) condition(kind string) metav1.Condition {
	if c := meta.FindStatusCondition(r.group().Status.Conditions, kind); c != nil {
		return *c
	}
	return metav1.Condition{}
}

func TestControllerCreates(t *testing.T) {
	t.Parallel()
	for _, members := range []int32{1, 3, 5} {
		t.Run(fmt.Sprint(members), func(t *testing.T) {
			r := newRig(t, 1, minimal(members))
			r.until("a healthy group", 60, r.healthy)
			status := r.group().Status
			if status.GroupID == "" || status.Leader != r.sim.Leader() || len(status.Members) != int(members) || status.Bootstrap != nil || status.Operation != nil {
				t.Errorf("status %+v", status)
			}
			for _, m := range status.Members {
				if m.Role == "" || m.Endpoint == "" || m.Claim == nil || m.Image != "v1" || !m.Voter {
					t.Errorf("member %+v", m)
				}
			}
			t.Logf("%d requests", r.calls)

			// Nothing happens in a settled group.
			r.turns()
			before := len(r.writes)
			for range 20 {
				r.turns()
				r.sim.Pass(2 * time.Second)
			}
			if len(r.writes) != before {
				t.Errorf("a settled group gets writes: %v", r.writes[before:])
			}
		})
	}
}

// An operator can die at any request, before it has an effect or after it. A new one goes on, and the group is the same
// as without the accident: one group, no second volume, all names in use.
func TestControllerDiesAtEveryRequest(t *testing.T) {
	probe := newRig(t, 1, minimal(3))
	probe.until("a healthy group", 60, probe.healthy)
	total := probe.calls
	t.Logf("%d requests until the group is healthy", total)
	step := 97
	if *thorough {
		step = 1
	}
	for _, late := range []bool{false, true} {
		for n := 1; n <= total; n += step {
			t.Run(fmt.Sprintf("%d late=%v", n, late), func(t *testing.T) {
				t.Parallel()
				r := newRig(t, 1, minimal(3))
				r.late, r.dies = late, n
				r.until("a healthy group", 120, r.healthy)
				r.settled(3)
			})
		}
	}
}

// settled checks what a finished creation leaves behind.
func (r *rig) settled(members int) {
	r.t.Helper()
	if groups := r.sim.Groups(); len(groups) != 1 || groups[0] != r.group().Status.GroupID {
		r.fatal("the volumes hold the groups %v", groups)
	}
	claims, secrets := &corev1.PersistentVolumeClaimList{}, &corev1.SecretList{}
	r.must(r.api.List(context.Background(), claims))
	r.must(r.api.List(context.Background(), secrets))
	if len(claims.Items) != members || len(secrets.Items) != 8 {
		r.fatal("%d claims and %d secrets", len(claims.Items), len(secrets.Items))
	}
	for _, name := range []string{"world", "world-leader", "world-readers", "world-members"} {
		r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: name}, &corev1.Service{}))
	}
	if text := r.condition(v1beta1.ConditionNeedsDecision); text.Status != metav1.ConditionFalse {
		r.fatal("the operator asks: %s", text.Message)
	}
}

// An operator dies again and again, its cache is old, and nodes come and go.
func TestControllerUnderStress(t *testing.T) {
	runs, length := 4, 20
	if *thorough {
		runs, length = 100, 60
	}
	for seed := range uint64(runs) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			random := mrand.New(mrand.NewPCG(seed, 5))
			r := newRig(t, seed, minimal(3))
			r.lag = seed%2 == 0
			r.round()
			for range length {
				r.restart()
				r.dies, r.late = 1+random.IntN(120), random.IntN(2) == 0
				for range 1 + random.IntN(4) {
					if !r.turns() {
						r.restart()
					}
					r.round()
				}
				switch random.IntN(12) {
				case 0:
					r.sim.Break(fmt.Sprintf("world-%d", random.IntN(3)), []string{"cut", "dead", "silent"}[random.IntN(3)])
				case 1, 2, 3:
					r.sim.Heal()
				case 4:
					r.change(func(g *v1beta1.ChunkdbGroup) {
						if random.IntN(2) == 0 {
							g.Spec.Members = []int32{1, 3, 3, 5}[random.IntN(4)]
						} else {
							g.Spec.Image = []string{"v1", "v2", "crash"}[random.IntN(3)]
						}
					})
				case 5, 6:
					// People lose or replace one member of a group that is whole.
					if voters := r.sim.Voters(); r.sim.Whole() && len(voters) > 2 {
						r.people(voters[random.IntN(len(voters))], random.IntN(3))
					}
				case 7:
					r.sim.Pass(8 * 24 * time.Hour)
				}
			}
			r.sim.Heal()
			r.restart()
			r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
			r.until("a healthy group", 300, r.healthy)
			if groups := r.sim.Groups(); len(groups) > 1 {
				r.fatal("%d groups", len(groups))
			}
		})
	}
}

// annotate writes a note on the StatefulSet of a member.
func (r *rig) annotate(member, key, value string) {
	r.t.Helper()
	set := &appsv1.StatefulSet{}
	r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: member}, set))
	if set.Annotations == nil {
		set.Annotations = map[string]string{}
	}
	set.Annotations[key] = value
	r.must(r.api.Update(context.Background(), set))
}

func (r *rig) claim(member string) *corev1.PersistentVolumeClaim {
	claim := &corev1.PersistentVolumeClaim{}
	if err := r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: objects.ClaimName(member)}, claim); err != nil {
		return nil
	}
	return claim
}

// people is what somebody or something does to a member: 0 asks for a successor, 1 deletes the volume, 2 loses it.
func (r *rig) people(member string, what int) {
	claim := r.claim(member)
	if claim == nil {
		return
	}
	switch what {
	case 0:
		if claim.Annotations == nil {
			claim.Annotations = map[string]string{}
		}
		claim.Annotations[objects.ReplaceAnnotation] = "true"
		r.must(r.api.Update(context.Background(), claim))
	case 1:
		r.must(r.api.Delete(context.Background(), claim))
	case 2:
		claim.Status.Phase = corev1.ClaimLost
		r.must(r.api.Status().Update(context.Background(), claim))
	}
}

// changes are the operations with members, from a healthy group of some members to another one.
var changes = map[string]struct {
	members int32
	begin   func(*rig)
	voters  string // at the end
	left    string // a member whose volume stays for a while
	kind    string
}{
	"grow": {members: 3, begin: func(r *rig) { r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Members = 5 }) },
		voters: "world-0 world-1 world-2 world-3 world-4", kind: "Grow"},
	"grow from one": {members: 1, begin: func(r *rig) { r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Members = 3 }) },
		voters: "world-0 world-1 world-2", kind: "Grow"},
	"shrink": {members: 5, begin: func(r *rig) { r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Members = 3 }) },
		voters: "world-0 world-1 world-2", left: "world-4", kind: "Shrink"},
	"replace a follower": {members: 3, begin: func(r *rig) { r.annotate("world-1", objects.ReplaceAnnotation, "true") },
		voters: "world-0 world-2 world-3", left: "world-1", kind: "Replace"},
	"replace the leader": {members: 3, begin: func(r *rig) { r.annotate("world-0", objects.ReplaceAnnotation, "true") },
		voters: "world-1 world-2 world-3", left: "world-0", kind: "Replace"},
	"replace the only member": {members: 1, begin: func(r *rig) { r.annotate("world-0", objects.ReplaceAnnotation, "true") },
		voters: "world-1", left: "world-0", kind: "Replace"},
	"a deleted claim": {members: 3, begin: func(r *rig) {
		r.people("world-2", 1)
		pod := &corev1.Pod{}
		r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-2-0"}, pod))
		r.must(r.api.Delete(context.Background(), pod))
	}, voters: "world-0 world-1 world-3", kind: "Replace"},
	"a claim that waits for its pod": {members: 3, begin: func(r *rig) { r.people("world-2", 1) },
		voters: "world-0 world-1 world-3", kind: "Replace"},
	"a lost volume": {members: 3, begin: func(r *rig) { r.people("world-2", 2) },
		voters: "world-0 world-1 world-3", left: "world-2", kind: "Replace"},
	"a dead node": {members: 3, begin: func(r *rig) {
		r.sim.Break("world-2", "dead")
		r.annotate("world-2", objects.ReplaceAnnotation, "true")
	}, voters: "world-0 world-1 world-3", left: "world-2", kind: "Replace"},
	"a new storage class": {members: 1, begin: func(r *rig) {
		r.change(func(g *v1beta1.ChunkdbGroup) { fast := "fast"; g.Spec.Storage.ClassName = &fast })
	}, voters: "world-1", left: "world-0", kind: "Replace"},
	"a flag": {members: 3, begin: func(r *rig) {
		r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Flags = map[string]v1beta1.FlagValue{"workers": "2"} })
	}, voters: "world-0 world-1 world-2", kind: "Restart"},
	"an image": {members: 3, begin: func(r *rig) { r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" }) },
		voters: "world-0 world-1 world-2", kind: "Restart"},
	"an image for one member": {members: 1, begin: func(r *rig) { r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" }) },
		voters: "world-0", kind: "Restart"},
}

// start makes a healthy group and begins a change.
func (r *rig) start(change string) {
	r.t.Helper()
	r.until("a healthy group", 80, r.healthy)
	r.restart()
	changes[change].begin(r)
}

// changed checks the end of a change.
func (r *rig) changed(change string) {
	r.t.Helper()
	want := changes[change]
	r.until("the changed group", 200, func() bool { return strings.Join(r.sim.Voters(), " ") == want.voters && r.healthy() })
	status := r.group().Status
	if status.Operation != nil {
		r.fatal("the operation %+v is still open", status.Operation)
	}
	if want.left == "" {
		return
	}
	claim := r.claim(want.left)
	if claim == nil || claim.Annotations[objects.RetiredAtAnnotation] == "" {
		r.fatal("the claim of %s has no time: %+v", want.left, claim)
	}
	for _, m := range status.Members {
		if m.Name == want.left && m.Role != "left" {
			r.fatal("%s has left, and the status says %q", m.Name, m.Role)
		}
	}
}

// An operator can die at any request of a change too.
func TestControllerChangesMembers(t *testing.T) {
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t, 1, minimal(change.members))
			r.start(name)
			seen := false
			r.until("the operation", 20, func() bool {
				op := r.group().Status.Operation
				seen = seen || op != nil && op.Kind == change.kind
				return seen
			})
			r.changed(name)
			first, step := r.calls/3, r.calls
			if *thorough {
				first, step = 1, 1
			}
			for _, late := range []bool{false, true} {
				for n := first; n <= r.calls; n += step {
					t.Run(fmt.Sprintf("%d late=%v", n, late), func(t *testing.T) {
						t.Parallel()
						r := newRig(t, 1, minimal(change.members))
						r.start(name)
						r.late, r.dies = late, n
						r.changed(name)
					})
				}
			}
			for _, word := range []string{"Begin", "End"} {
				if !slices.ContainsFunc(r.events.texts, func(e string) bool { return strings.HasPrefix(e, "Normal "+change.kind+" "+word) }) {
					t.Errorf("no event for the %s of the work: %v", word, r.events.texts)
				}
			}
			if change.left == "" {
				return
			}
			// The volume stays for seven days, and not longer. A pod on a dead node would hold it.
			r.sim.Heal()
			r.sim.Pass(6 * 24 * time.Hour)
			for range 5 {
				r.turns()
				r.round()
			}
			if r.claim(change.left) == nil {
				t.Fatal("the volume is gone too early")
			}
			r.sim.Pass(2 * 24 * time.Hour)
			if change.members == 1 {
				// A group that tolerates no failure keeps every copy, and is healthy with it.
				r.until("a word about the volume", 20, func() bool {
					return r.healthy() && strings.Contains(r.condition(v1beta1.ConditionHealthy).Message, "tolerates no failure")
				})
				if r.claim(change.left) == nil {
					t.Error("the volume is gone")
				}
				if texts := strings.Join(r.events.texts, "\n"); !strings.Contains(texts, "Normal Leftover Look "+change.left) || strings.Contains(texts, "Unhealthy Look "+change.left+": the volume") {
					t.Errorf("a volume that stays is no sickness: %s", texts)
				}
				return
			}
			r.until("the volume is gone", 20, func() bool { return r.claim(change.left) == nil })
			r.until("a healthy group", 20, r.healthy)
		})
	}
}

// The status says at each moment of an operation what the operator does or waits for.
func TestControllerShowsTheWork(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.start("replace the leader")
	r.statuses = nil
	r.changed("replace the leader")
	steps := map[string]bool{}
	for _, status := range r.statuses {
		op := status.Operation
		if op == nil {
			continue
		}
		if op.Target != "world-0" || op.Successor != "world-3" || op.Step == "" && op.Waiting == "" {
			t.Errorf("%+v", op)
		}
		steps[op.Step] = true
		if c := meta.FindStatusCondition(status.Conditions, v1beta1.ConditionProgressing); c == nil || c.Message == "" {
			t.Errorf("no message beside %+v", op)
		}
	}
	for _, step := range []string{"ApplySet", "Transfer", "ReplaceMember"} {
		if !steps[step] {
			t.Errorf("the status never showed %s: %v", step, steps)
		}
	}
}

// A person deletes the resource and makes it again. The volumes and passwords stay, and the group goes on as it was.
func TestControllerDeletesAndTakesOver(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	id := r.group().Status.GroupID
	password := r.secret("world-admin")
	stops := []int{2, 9, 25}
	if *thorough {
		stops = make([]int, 60)
		for i := range stops {
			stops[i] = i + 1
		}
	}
	for _, n := range stops { // stop at some request of the deletion
		r.restart()
		r.dies = n
		r.must(r.api.Delete(context.Background(), r.group()))
		r.until("the resource is gone", 60, func() bool { return r.group() == nil })
		r.create()
		r.until("the same group", 120, r.healthy)
		if got := r.group().Status.GroupID; got != id {
			r.fatal("the group %s became %s", id, got)
		}
		r.settled(3)
	}
	if !bytes.Equal(password, r.secret("world-admin")) {
		t.Error("the password changed")
	}
}

func TestControllerDeletesVolumes(t *testing.T) {
	t.Parallel()
	spec := minimal(3)
	spec.Volumes.OnDelete = v1beta1.DeleteVolumes
	r := newRig(t, 1, spec)
	r.until("a healthy group", 60, r.healthy)
	r.must(r.api.Delete(context.Background(), r.group()))
	r.until("the resource is gone", 60, func() bool { return r.group() == nil })
	claims := &corev1.PersistentVolumeClaimList{}
	r.must(r.api.List(context.Background(), claims))
	for _, claim := range claims.Items {
		if claim.DeletionTimestamp == nil {
			t.Errorf("the claim %s stays", claim.Name)
		}
	}
}

func (r *rig) secret(name string) []byte {
	secret := &corev1.Secret{}
	r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: name}, secret))
	return secret.Data[objects.PasswordKey]
}

// What this version cannot do stays undone and is said, and the group goes on.
func TestControllerReportsWhatIsNotBuilt(t *testing.T) {
	for name, test := range map[string]struct {
		edit func(*v1beta1.ChunkdbGroup)
		want string
	}{
		"restore": {func(g *v1beta1.ChunkdbGroup) {}, "restore a backup"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			spec := minimal(3)
			if name == "restore" {
				spec.RestoreFrom = &v1beta1.RestoreFrom{Name: "old/1"}
			}
			r := newRig(t, 1, spec)
			if name != "restore" {
				r.until("a healthy group", 60, r.healthy)
			}
			r.change(test.edit)
			r.until("a report", 40, func() bool { return r.condition(v1beta1.ConditionProgressing).Reason == "NotBuilt" })
			c := r.condition(v1beta1.ConditionProgressing)
			if c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, test.want) {
				t.Errorf("%+v, want %q", c, test.want)
			}
			if !slices.ContainsFunc(r.events.texts, func(e string) bool { return strings.Contains(e, test.want) }) {
				t.Errorf("no event: %v", r.events.texts)
			}
			if name != "restore" && !r.is(v1beta1.ConditionAvailable, metav1.ConditionTrue) {
				t.Error("the group is not available")
			}
			told, wrote := len(r.events.texts), len(r.writes)
			for range 15 {
				r.turns()
				r.round()
			}
			if len(r.events.texts)-told > 1 || len(r.writes)-wrote > 3 {
				t.Errorf("the operator repeats itself: %v %v", r.events.texts[told:], r.writes[wrote:])
			}
		})
	}
}

// People get a clear question for each thing that only they can correct, and the group begins when they have.
func TestControllerAsks(t *testing.T) {
	other := func(name string) *corev1.Service {
		return &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "maps"}}
	}
	for name, test := range map[string]struct {
		spec    func(*v1beta1.ChunkdbGroupSpec)
		present client.Object
		want    string
		fix     func(*rig)
	}{
		"name of a service": {present: other("world-members"), want: "Service world-members exists and is not of this group",
			fix: func(r *rig) { r.must(r.api.Delete(context.Background(), other("world-members"))) }},
		"service for clients": {present: other("world-leader"), want: "Service world-leader exists and is not of this group",
			fix: func(r *rig) { r.must(r.api.Delete(context.Background(), other("world-leader"))) }},
		"own password": {spec: func(s *v1beta1.ChunkdbGroupSpec) { s.AdminSecretName = "people" }, want: "Secret people with the password of the user admin does not exist",
			fix: func(r *rig) {
				r.must(r.api.Create(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "people", Namespace: "maps"},
					Data: map[string][]byte{objects.PasswordKey: []byte("chosen by people")}}))
			}},
		"own certificate": {spec: func(s *v1beta1.ChunkdbGroupSpec) { s.TLS = &v1beta1.TLS{SecretName: "own"} }, want: "Secret own with the certificate does not exist"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			spec := minimal(3)
			if test.spec != nil {
				test.spec(&spec)
			}
			r := newRig(t, 1, spec)
			if test.present != nil {
				r.must(r.api.Create(context.Background(), test.present))
			}
			r.until("a question", 60, func() bool { return r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionTrue) })
			if c := r.condition(v1beta1.ConditionNeedsDecision); !strings.Contains(c.Message, test.want) {
				t.Errorf("%q, want %q", c.Message, test.want)
			}
			if test.fix == nil {
				return
			}
			test.fix(r)
			r.until("a healthy group", 120, func() bool { return r.healthy() && r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionFalse) })
		})
	}
}

// A Secret that the group needs is never made anew once the group exists, because the members know the old one.
func TestControllerKeepsLostSecrets(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	for _, name := range []string{"world-operator", "world-peer"} {
		secret := &corev1.Secret{}
		r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: name}, secret))
		r.must(r.api.Delete(context.Background(), secret))
		r.restart()
		r.until("a question", 60, func() bool { return r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionTrue) })
		if c := r.condition(v1beta1.ConditionNeedsDecision); !strings.Contains(c.Message, name) {
			t.Errorf("%q does not name %s", c.Message, name)
		}
		if err := r.api.Get(context.Background(), client.ObjectKeyFromObject(secret), &corev1.Secret{}); !apierrors.IsNotFound(err) {
			t.Fatalf("%s was made again (%v)", name, err)
		}
		secret.ResourceVersion = ""
		r.must(r.api.Create(context.Background(), secret))
		r.until("a healthy group", 60, func() bool { return r.healthy() && r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionFalse) })
	}
}

// No password and no key goes to an object that is no Secret, or to an event.
func TestControllerTellsNoSecret(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	secrets := &corev1.SecretList{}
	r.must(r.api.List(context.Background(), secrets))
	var hidden []string
	for _, s := range secrets.Items {
		for key, value := range s.Data {
			if key != objects.CAKey && key != corev1.TLSCertKey && key != "username" {
				hidden = append(hidden, string(value), base64.StdEncoding.EncodeToString(value))
			}
		}
	}
	if len(hidden) != 2*8 {
		t.Fatalf("%d secret values", len(hidden)/2)
	}
	seen := strings.Join(r.events.texts, "\n")
	for _, status := range r.statuses {
		data, _ := json.Marshal(status)
		seen += string(data)
	}
	for _, list := range append(r.lists(), &corev1.PodList{}, &corev1.PersistentVolumeClaimList{}, &v1beta1.ChunkdbGroupList{}) {
		r.must(r.api.List(context.Background(), list))
		data, _ := json.Marshal(list)
		seen += string(data)
	}
	for _, value := range hidden {
		if strings.Contains(seen, value) || strings.Contains(seen, strings.ReplaceAll(value, "\n", `\n`)) {
			t.Error("a secret value is outside of its Secret")
		}
	}
}

// The chart gives the operator exactly the rights that it uses.
func TestControllerRights(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../charts/chunkdb-operator/templates/_helpers.tpl")
	if err != nil {
		t.Fatal(err)
	}
	_, text, _ := strings.Cut(string(data), "{{- define \"operator.rules\" -}}\n")
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if !strings.HasPrefix(line, "{{") {
			lines = append(lines, line)
		}
	}
	var rules []rbacv1.PolicyRule
	if err := yaml.UnmarshalStrict([]byte(strings.Join(lines, "\n")), &rules); err != nil {
		t.Fatal(err)
	}
	given := map[string]bool{}
	for _, rule := range rules {
		for _, name := range rule.Resources {
			for _, verb := range rule.Verbs {
				given[verb+" "+name] = true
			}
		}
	}

	spec := minimal(3)
	spec.Volumes.OnDelete = v1beta1.DeleteVolumes
	spec.Monitoring = v1beta1.Monitoring{Exporter: true, PodMonitor: true}
	r := newRig(t, 1, spec)
	r.until("a healthy group", 60, r.healthy)
	r.change(func(g *v1beta1.ChunkdbGroup) {
		g.Spec.Monitoring.PodMonitor = false
		g.Spec.NetworkPolicy.Enabled = new(bool)
		g.Spec.Members = 5
	})
	r.until("new members", 80, r.healthy)
	r.until("no policy", 20, func() bool {
		return apierrors.IsNotFound(r.api.Get(context.Background(), r.key, &networkingv1.NetworkPolicy{}))
	})
	r.must(r.api.Delete(context.Background(), r.group()))
	r.until("the resource is gone", 60, func() bool { return r.group() == nil })

	for request := range r.used {
		if !given[request] {
			t.Errorf("the chart gives no right to %s", request)
		}
		delete(given, request)
	}
	// The cache lists and watches. The recorder writes events. cert-manager and changes by people need the others.
	for _, known := range []string{"create events", "patch events", "update chunkdbgroups/finalizers", "create certificates",
		"update certificates", "delete certificates", "update podmonitors", "update services", "update configmaps", "update networkpolicies", "delete poddisruptionbudgets", "delete pods"} {
		if !given[known] {
			t.Errorf("the right to %s is used or not given", known)
		}
		delete(given, known)
	}
	for right := range given {
		if verb, _, _ := strings.Cut(right, " "); verb != "watch" && verb != "list" && verb != "get" {
			t.Errorf("nothing uses the right to %s", right)
		}
	}
}

// A cluster without a kind that the spec wants does not hold the group up, and the status says it once.
func TestControllerWithoutMonitors(t *testing.T) {
	t.Parallel()
	spec := minimal(3)
	spec.Monitoring = v1beta1.Monitoring{Exporter: true, PodMonitor: true}
	r := newRig(t, 1, spec)
	r.unknown = "podmonitors"
	r.until("a group with all votes", 80, r.healthy)
	r.until("a report", 20, func() bool { return r.condition(v1beta1.ConditionProgressing).Reason == "KindMissing" })
	wrote := len(r.writes)
	for range 40 {
		r.turns()
		r.round()
	}
	if len(r.writes) > wrote+1 {
		t.Errorf("the operator repeats itself: %v", r.writes[wrote:])
	}
}

// The operator waits for cert-manager, and goes on as soon as the Secret is there.
func TestControllerWaitsForCertManager(t *testing.T) {
	t.Parallel()
	spec := minimal(3)
	spec.TLS = &v1beta1.TLS{IssuerRef: &v1beta1.IssuerRef{Name: "ca"}}
	r := newRig(t, 1, spec)
	r.until("it waits", 20, func() bool { return r.condition(v1beta1.ConditionProgressing).Reason == "WaitingForCertificate" })
	for range 30 {
		r.turns()
		r.round()
	}
	// The certificate of another group stands for the one that cert-manager makes.
	other := newRig(t, 1, minimal(3))
	other.until("a certificate", 20, func() bool {
		return other.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-tls"}, &corev1.Secret{}) == nil
	})
	secret := &corev1.Secret{}
	r.must(other.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-tls"}, secret))
	r.must(r.api.Create(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "world-tls", Namespace: "maps"}, Type: secret.Type, Data: secret.Data}))
	r.until("a healthy group", 40, r.healthy)
}

// Nothing happens while the clock of the operator is wrong, and the status says why.
func TestControllerClock(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	date := r.sim.Now().Add(-time.Hour)
	transport := r.reconciler.Clock.Watch(answers(func(*http.Request) (*http.Response, error) {
		return &http.Response{Header: http.Header{"Date": {date.UTC().Format(http.TimeFormat)}}}, nil
	}))
	ask := func() {
		if _, err := transport.RoundTrip(&http.Request{}); err != nil {
			t.Fatal(err)
		}
	}
	ask()
	r.until("a question", 5, func() bool { return r.condition(v1beta1.ConditionNeedsDecision).Reason == "ClockWrong" })
	claims := &corev1.PersistentVolumeClaimList{}
	r.must(r.api.List(context.Background(), claims))
	if len(claims.Items) > 0 {
		t.Error("the operator works with a wrong clock")
	}
	date = r.sim.Now()
	ask()
	r.until("a healthy group", 60, r.healthy)
}

type answers func(*http.Request) (*http.Response, error)

func (f answers) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The API server refuses a status that does not fit the definition, so each one of a life has to fit it.
func TestControllerStatusFitsTheDefinition(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("../../charts/chunkdb-operator/files/chunkdb.eventvoid.dev_chunkdbgroups.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var definition apiextensionsv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(data, &definition); err != nil {
		t.Fatal(err)
	}
	var props apiextensions.JSONSchemaProps
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(definition.Spec.Versions[0].Schema.OpenAPIV3Schema, &props, nil); err != nil {
		t.Fatal(err)
	}
	fits, _, err := validation.NewSchemaValidator(&props)
	if err != nil {
		t.Fatal(err)
	}
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.sim.Break("world-1", "dead")
	for range 40 {
		r.turns()
		r.round()
	}
	r.sim.Heal()
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Members = 5 })
	r.until("a larger group", 80, r.healthy)
	r.annotate("world-4", objects.ReplaceAnnotation, "true")
	r.until("a successor", 80, func() bool { return r.healthy() && slices.Contains(r.sim.Voters(), "world-5") })
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
	r.until("the new image", 80, r.healthy)
	r.must(r.api.Delete(context.Background(), r.group()))
	r.until("the resource is gone", 60, func() bool { return r.group() == nil })
	var last []byte
	for _, status := range r.statuses {
		data, err := json.Marshal(status)
		if err != nil || bytes.Equal(data, last) {
			continue
		}
		last = data
		group := &v1beta1.ChunkdbGroup{TypeMeta: metav1.TypeMeta{APIVersion: "chunkdb.eventvoid.dev/v1beta1", Kind: "ChunkdbGroup"},
			ObjectMeta: metav1.ObjectMeta{Name: "world", Namespace: "maps"}, Spec: minimal(3), Status: status}
		object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(group)
		if err != nil {
			t.Fatal(err)
		}
		for _, err := range validation.ValidateCustomResource(nil, object, fits) {
			if strings.HasPrefix(err.Field, "status") {
				t.Fatalf("%v", err)
			}
		}
	}
	if len(r.statuses) < 20 {
		t.Errorf("only %d statuses", len(r.statuses))
	}
}

// A broken annotation or a wrong clock stops the operator, but the Services still follow the leader.
func TestControllerFollowsTheLeaderAtAStandstill(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	claim := &corev1.PersistentVolumeClaim{}
	key := types.NamespacedName{Namespace: "maps", Name: "world-1-data"}
	r.must(r.api.Get(context.Background(), key, claim))
	right := claim.Annotations[objects.NextMemberAnnotation]
	claim.Annotations[objects.NextMemberAnnotation] = "many"
	r.must(r.api.Update(context.Background(), claim))
	r.until("a question", 20, func() bool { return r.condition(v1beta1.ConditionNeedsDecision).Reason == "AnnotationInvalid" })

	old := r.sim.Leader()
	r.sim.Break(old, "dead")
	labelled := func() string {
		pods := &corev1.PodList{}
		r.must(r.api.List(context.Background(), pods, client.MatchingLabels{objects.LeaderLabel: "true"}))
		names := ""
		for _, pod := range pods.Items {
			names += pod.Labels[objects.MemberLabel]
		}
		return names
	}
	r.until("the label of the new leader", 40, func() bool { return r.sim.Leader() != "" && r.sim.Leader() != old && labelled() == r.sim.Leader() })
	r.sim.Heal()
	r.must(r.api.Get(context.Background(), key, claim))
	if claim.Annotations[objects.NextMemberAnnotation] = right; right == "" {
		delete(claim.Annotations, objects.NextMemberAnnotation)
	}
	r.must(r.api.Update(context.Background(), claim))
	r.until("a healthy group", 120, func() bool { return r.healthy() && r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionFalse) })
}

// The API server can refuse a request again and again, for example because of a quota. The operator asks less and less
// often, the status says why, and the group goes on when the cause is gone.
func TestControllerRestsAfterARefusal(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.refused = "create persistentvolumeclaims"
	r.until("a report", 20, func() bool { return r.condition(v1beta1.ConditionProgressing).Reason == "RequestFailed" })
	if c := r.condition(v1beta1.ConditionProgressing); !strings.Contains(c.Message, "exceeded quota") {
		t.Errorf("%+v", c)
	}
	r.refusals = 0
	start := r.sim.Now()
	for r.sim.Now().Sub(start) < 10*time.Minute {
		r.turns()
		r.sim.Pass(2 * time.Second)
	}
	if r.refusals < 5 || r.refusals > 20 {
		t.Errorf("%d tries in ten minutes", r.refusals)
	}
	r.refused = ""
	r.sim.Pass(time.Minute)
	r.until("a healthy group", 60, r.healthy)
}

// A pod can be replaced after its server has answered. The answer says nothing about the new pod.
func TestControllerIgnoresTheAnswerOfAnOldPod(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	name := objects.PodName(r.group().Status.Leader)
	pod := func() *corev1.Pod {
		pod := &corev1.Pod{}
		if err := r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: name}, pod); err != nil {
			return nil
		}
		return pod
	}
	old := pod()
	if old.Labels[objects.LeaderLabel] != "true" || old.Annotations[objects.ReadySinceAnnotation] == "" {
		t.Fatalf("labels %v, annotations %v", old.Labels, old.Annotations)
	}
	r.between = func() {
		r.must(r.api.Delete(context.Background(), old))
		for range 20 {
			r.round()
			if p := pod(); p != nil && p.UID != old.UID {
				return
			}
		}
		t.Error("no new pod")
	}
	if _, err := r.reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: r.key}); err != nil {
		t.Fatal(err)
	}
	if p := pod(); p.UID == old.UID || p.Labels[objects.LeaderLabel] != "" {
		t.Errorf("the new pod %s has the labels %v", p.UID, p.Labels)
	}
	r.until("a healthy group", 60, r.healthy)
}

// A write that somebody else was faster with is no success. The next look writes again, and at once.
func TestControllerRepeatsAFailedWrite(t *testing.T) {
	t.Parallel()
	plain := newRig(t, 1, minimal(3))
	begin := plain.sim.Now()
	plain.until("a healthy group", 60, plain.healthy)
	usual := plain.sim.Now().Sub(begin)
	for _, what := range []string{"poddisruptionbudgets", "services", "persistentvolumeclaims", "chunkdbgroups/status"} {
		r := newRig(t, 1, minimal(3))
		r.conflicts["update "+what] = 3
		start := r.sim.Now()
		r.until("a healthy group", 60, r.healthy)
		if took := r.sim.Now().Sub(start); took > usual+4*time.Minute || r.calls > plain.calls+plain.calls/2 {
			t.Errorf("%s: %s and %d calls, usually %s and %d", what, took, r.calls, usual, plain.calls)
		}
	}
}

// Something in the cluster can undo each write. The operator says so and does not fight.
func TestControllerDoesNotFight(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	undo := func() {
		service := &corev1.Service{}
		r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world"}, service))
		service.Spec.Type = corev1.ServiceTypeNodePort
		r.must(r.api.Update(context.Background(), service))
	}
	r.after = func(verb string, o client.Object) {
		if _, ok := o.(*corev1.Service); ok && o.GetName() == "world" {
			undo()
		}
	}
	undo()
	r.writes = nil
	start := r.sim.Now()
	r.until("a report", 10, func() bool { return r.condition(v1beta1.ConditionProgressing).Reason == "ObjectOverwritten" })
	for range 20 {
		r.turns()
		r.round()
	}
	n := 0
	for _, write := range r.writes {
		if write == "update services world" {
			n++
		}
	}
	if took := r.sim.Now().Sub(start); n < 2 || n > int(took/(5*time.Minute))+1 {
		t.Errorf("%d writes in %s", n, took)
	}
	r.after = nil
	r.until("a healthy group without a problem", 20, func() bool {
		return r.healthy() && r.condition(v1beta1.ConditionProgressing).Reason == "Settled"
	})
}

// disown takes the owner from every object, as the garbage collector does with --cascade=orphan.
func (r *rig) disown() {
	for _, list := range r.lists() {
		r.must(r.api.List(context.Background(), list))
		items, err := meta.ExtractList(list)
		r.must(err)
		for _, item := range items {
			o := item.(client.Object)
			o.SetOwnerReferences(nil)
			r.must(r.api.Update(context.Background(), o))
		}
	}
}

// People can keep the objects although the spec deletes the volumes. No server stops, whoever is first: the operator or
// the garbage collector.
func TestControllerKeepsOrphansAndTheirVolumes(t *testing.T) {
	t.Parallel()
	for _, first := range []string{"operator", "collector"} {
		spec := minimal(3)
		spec.Volumes.OnDelete = v1beta1.DeleteVolumes
		r := newRig(t, 1, spec)
		r.until("a healthy group", 60, r.healthy)
		id := r.group().Status.GroupID
		if first == "collector" {
			r.disown()
		} else {
			r.change(func(g *v1beta1.ChunkdbGroup) { g.Finalizers = append(g.Finalizers, metav1.FinalizerOrphanDependents) })
		}
		r.writes = nil
		r.must(r.api.Delete(context.Background(), r.group()))
		for range 5 {
			r.turns()
		}
		for _, write := range r.writes {
			if strings.HasPrefix(write, "delete ") || strings.HasPrefix(write, "update statefulsets") {
				t.Errorf("%s first: %s", first, write)
			}
		}
		if group := r.group(); group != nil {
			if controllerutil.ContainsFinalizer(group, controller.Finalizer) {
				t.Fatalf("%s first: the operator holds the resource: %+v", first, r.condition(v1beta1.ConditionProgressing))
			}
			r.disown()
			r.release(group)
		}
		r.create()
		r.until("the same group", 60, r.healthy)
		if got := r.group().Status.GroupID; got != id {
			t.Errorf("%s first: group %s, want %s", first, got, id)
		}
	}
}

// kubectl delete --cascade=orphan leaves the objects without an owner. A new resource adopts them, and no server stops.
func TestControllerAdoptsOrphans(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	id := r.group().Status.GroupID
	pods := func() (out []string) {
		list := &corev1.PodList{}
		r.must(r.api.List(context.Background(), list))
		for _, pod := range list.Items {
			out = append(out, string(pod.UID))
		}
		return out
	}
	before := pods()
	r.release(r.group())
	r.disown()
	// People copied a StatefulSet and kept its labels. The copy is theirs.
	mine := &appsv1.StatefulSet{}
	r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-0"}, mine))
	mine = &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "world-test", Namespace: "maps", Labels: maps.Clone(mine.Labels)}, Spec: mine.Spec}
	mine.Labels[objects.MemberLabel], mine.Spec.Replicas = "world-test", new(int32)
	r.copied = "world-test"
	r.must(r.api.Create(context.Background(), mine))
	r.create()
	r.restart()
	r.until("the same group", 60, r.healthy)
	if got := r.group().Status.GroupID; got != id || !slices.Equal(pods(), before) {
		t.Errorf("group %s with the pods %v, want %s with %v", got, pods(), id, before)
	}
	for _, list := range r.lists() {
		r.must(r.api.List(context.Background(), list))
		items, err := meta.ExtractList(list)
		r.must(err)
		for _, item := range items {
			if o := item.(client.Object); metav1.IsControlledBy(o, r.group()) == (o.GetName() == "world-test") {
				t.Errorf("%T %s has the owners %v", o, o.GetName(), o.GetOwnerReferences())
			}
		}
	}
	r.turns()
	r.writes = nil
	for range 10 {
		r.turns()
	}
	if len(r.writes) > 0 {
		t.Errorf("a settled group gets writes: %v", r.writes)
	}
}

// secretOf copies the certificate of another group, which has another CA.
func secretOf(t testing.TB, name string) *corev1.Secret {
	other := newRig(t, 1, minimal(3))
	secret := &corev1.Secret{}
	other.until("a certificate", 20, func() bool {
		return other.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-tls"}, secret) == nil
	})
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "maps"}, Type: secret.Type, Data: secret.Data}
}

func (r *rig) bundle() string {
	config := &corev1.ConfigMap{}
	r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-ca"}, config))
	return config.Data[objects.CAKey]
}

// The servers take a certificate of a new CA from their Secret by themselves. Everybody trusts both CAs from then on.
func TestControllerJoinsANewCA(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	old, renewed := r.bundle(), secretOf(t, "world-tls")
	r.turns() // The operator remembers the old certificate now.
	present := &corev1.Secret{}
	r.must(r.api.Get(context.Background(), client.ObjectKeyFromObject(renewed), present))
	present.Data = renewed.Data
	r.must(r.api.Update(context.Background(), present))
	// The servers take the certificate about ten seconds after it is in their pods.
	for range 4 {
		r.sim.Pass(2 * time.Second)
		r.turns()
	}
	if !strings.Contains(r.bundle(), strings.TrimSpace(old)) || !strings.Contains(r.bundle(), strings.TrimSpace(string(renewed.Data[objects.CAKey]))) {
		t.Error("after eight seconds the bundle does not have both CAs")
	}
	for range 5 {
		r.turns()
		r.round()
	}
	if c := r.condition(v1beta1.ConditionCertificateValid); !strings.Contains(c.Message, "an earlier CA") {
		t.Errorf("nobody tells about the old CA: %s", c.Message)
	}
	defer func() {
		// People take the old CA out, as the guide says, and it does not come back.
		r.turns()
		config := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "world-ca", Namespace: "maps"}}
		r.must(r.api.Delete(context.Background(), config))
		r.sim.Pass(2 * time.Second)
		r.turns()
		r.sim.Pass(2 * time.Second)
		r.turns()
		for range 3 {
			r.turns()
			r.round()
		}
		if r.bundle() != string(renewed.Data[objects.CAKey]) || !r.healthy() {
			t.Error("the old CA is back, or the group is not healthy")
		}
	}()
	if !r.healthy() || r.condition(v1beta1.ConditionCertificateValid).Status != metav1.ConditionTrue || !strings.Contains(r.bundle(), strings.TrimSpace(old)) {
		t.Errorf("%+v", r.group().Status.Conditions)
	}
}

// Another Secret with another CA reaches running servers only with a restart. Nothing changes, and a person decides.
func TestControllerKeepsTheCA(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	old, own := r.bundle(), secretOf(t, "own")
	r.must(r.api.Create(context.Background(), own))
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.TLS = &v1beta1.TLS{SecretName: "own"} })
	r.until("a question", 10, func() bool { return r.condition(v1beta1.ConditionNeedsDecision).Reason == "CertificateSecretChanged" })
	if r.bundle() != old || !r.is(v1beta1.ConditionAvailable, metav1.ConditionTrue) || !r.is(v1beta1.ConditionCertificateValid, metav1.ConditionFalse) {
		t.Errorf("the bundle changed, or %+v", r.group().Status.Conditions)
	}
	// With both CAs in the new Secret the bundle grows, and only the restart is missing.
	own.Data[objects.CAKey] = append(own.Data[objects.CAKey], old...)
	r.must(r.api.Update(context.Background(), own))
	r.until("the new Secret everywhere", 80, r.healthy)
	if !strings.Contains(r.bundle(), strings.TrimSpace(old)) || r.bundle() == old {
		t.Error("the bundle does not have both CAs")
	}
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.TLS = nil })
	r.until("a healthy group", 80, func() bool { return r.healthy() && r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionFalse) })
}

// The Certificate of cert-manager follows the spec and is made again with the resource.
func TestControllerKeepsTheRequestForACertificate(t *testing.T) {
	t.Parallel()
	spec := minimal(3)
	spec.TLS = &v1beta1.TLS{IssuerRef: &v1beta1.IssuerRef{Name: "ca"}}
	r := newRig(t, 1, spec)
	r.must(r.api.Create(context.Background(), secretOf(t, "world-tls")))
	request := func() string {
		o := &unstructured.Unstructured{}
		o.SetGroupVersionKind(objects.CertificateKind)
		if r.api.Get(context.Background(), r.key, o) != nil {
			return ""
		}
		return fmt.Sprint(o.Object["spec"])
	}
	r.until("a healthy group", 60, func() bool { return r.healthy() && request() != "" })
	r.change(func(g *v1beta1.ChunkdbGroup) {
		g.Spec.TLS.IssuerRef.Name = "other"
		g.Spec.TLS.DNSNames = []string{"db.example.com"}
	})
	r.until("the new request", 5, func() bool {
		return strings.Contains(request(), "db.example.com") && strings.Contains(request(), "other")
	})
	r.until("a word about the name", 5, func() bool {
		c := r.condition(v1beta1.ConditionCertificateValid)
		return c.Status == metav1.ConditionFalse && strings.Contains(c.Message, "db.example.com")
	})
	r.must(r.api.Delete(context.Background(), r.group()))
	r.until("the resource is gone", 20, func() bool { return r.group() == nil })
	o := &unstructured.Unstructured{}
	o.SetGroupVersionKind(objects.CertificateKind)
	r.must(r.api.Get(context.Background(), r.key, o))
	r.release(o)
	r.create()
	r.until("the request is back", 60, func() bool { return r.healthy() && request() != "" })
	// The operator cannot renew a certificate of cert-manager, so it asks and leaves the request alone.
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.TLS = nil })
	r.until("a question", 10, func() bool { return r.condition(v1beta1.ConditionNeedsDecision).Reason == "CertificateSecretChanged" })
	if request() == "" {
		t.Error("nobody renews the certificate any more")
	}
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.TLS = &v1beta1.TLS{SecretName: "world-tls"} })
	r.until("no request without an issuer", 10, func() bool { return request() == "" })
}

// The operator asks the servers for the certificate that they show, and warns if it stays the old one.
func TestControllerComparesCertificates(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a valid certificate", 60, func() bool { return r.healthy() && r.is(v1beta1.ConditionCertificateValid, metav1.ConditionTrue) })
	old := r.data("world-tls")[corev1.TLSCertKey]
	r.certificate = func(string) []byte { return old }
	r.renew()
	for range 4 {
		r.sim.Pass(time.Minute)
		r.turns()
	}
	if !r.is(v1beta1.ConditionCertificateValid, metav1.ConditionTrue) {
		t.Errorf("the warning comes before Kubernetes can bring the certificate: %+v", r.condition(v1beta1.ConditionCertificateValid))
	}
	for range 2 {
		r.sim.Pass(time.Minute)
		r.turns()
	}
	if c := r.condition(v1beta1.ConditionCertificateValid); c.Reason != "CertificateNotShown" || r.reloads == 0 {
		t.Errorf("%d reloads and %+v", r.reloads, c)
	}
	if c := r.condition(v1beta1.ConditionCertificateValid); !strings.Contains(c.Message, "world-0, world-1, world-2") {
		t.Error(c.Message)
	}
	r.certificate = nil
	r.until("a valid certificate", 5, func() bool { return r.is(v1beta1.ConditionCertificateValid, metav1.ConditionTrue) })
}

func (r *rig) data(name string) map[string][]byte {
	secret := &corev1.Secret{}
	r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: name}, secret))
	return secret.Data
}

// renew deletes the Secret with the certificate, as the guide says.
func (r *rig) renew() {
	r.must(r.api.Delete(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "world-tls", Namespace: "maps"}}))
}

// The certificate of the operator ends after 90 days. The status says so in time, and the way in its message works.
func TestControllerWarnsBeforeTheCertificateEnds(t *testing.T) {
	t.Parallel()
	for _, days := range []int{61, 100} {
		r := newRig(t, 1, minimal(3))
		r.until("a healthy group", 60, r.healthy)
		old, bundle := r.data("world-tls")[corev1.TLSCertKey], r.bundle()
		r.sim.Pass(59 * 24 * time.Hour)
		r.turns()
		if !r.is(v1beta1.ConditionCertificateValid, metav1.ConditionTrue) {
			t.Error("the warning comes too early")
		}
		r.sim.Pass(time.Duration(days-59) * 24 * time.Hour)
		r.until("a warning", 5, func() bool { return r.is(v1beta1.ConditionCertificateValid, metav1.ConditionFalse) })
		if c := r.condition(v1beta1.ConditionCertificateValid); !strings.Contains(c.Message, "delete the Secret world-tls") {
			t.Error(c.Message)
		}
		if !slices.ContainsFunc(r.events.texts, func(e string) bool { return strings.Contains(e, "delete the Secret world-tls") }) {
			t.Errorf("no event: %v", r.events.texts)
		}
		r.renew()
		r.until("a new certificate", 10, func() bool { return r.healthy() && r.is(v1beta1.ConditionCertificateValid, metav1.ConditionTrue) })
		if bytes.Equal(r.data("world-tls")[corev1.TLSCertKey], old) || r.bundle() != bundle {
			t.Error("the certificate is the old one, or the CA is a new one")
		}
	}
}

// The first password of people is needed once. A group goes on without its Secret.
func TestControllerNeedsNoAdminSecretLater(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.must(r.api.Delete(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "world-admin", Namespace: "maps"}}))
	r.restart()
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
	r.until("the planned work", 80, r.healthy)
	if !r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionFalse) {
		t.Errorf("%+v", r.condition(v1beta1.ConditionNeedsDecision))
	}
	// Before the users exist it is made again.
	r = newRig(t, 1, minimal(3))
	r.until("a group ID", 40, func() bool { return r.group().Status.GroupID != "" })
	r.must(r.api.Delete(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "world-admin", Namespace: "maps"}}))
	r.restart()
	r.until("a healthy group", 60, r.healthy)
	r.settled(3)
}

// The servers can get another password than the one that the operator remembers. It reads the Secret again soon.
func TestControllerReadsSecretsAgain(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	secret := &corev1.Secret{}
	r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-operator"}, secret))
	secret.Data[objects.PasswordKey] = []byte("another password")
	r.must(r.api.Update(context.Background(), secret))
	r.denied, r.connects = true, 0
	for range 10 { // twenty seconds
		r.sim.Pass(2 * time.Second)
		r.turns()
	}
	if r.connects != 1 {
		t.Errorf("%d new connections", r.connects)
	}
	r.until("a healthy group", 5, r.healthy)
}

// A resource that people delete and make again during a look is another one. Nothing of the old look counts for it.
func TestControllerTellsResourcesApart(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
	r.writes = nil
	r.between = func() {
		r.release(r.group())
		r.create()
	}
	if _, err := r.reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: r.key}); err != nil {
		t.Fatal(err)
	}
	if len(r.writes) > 0 {
		t.Errorf("writes with an old look: %v", r.writes)
	}
}

// The context of a turn ends when the operator loses its lease. Nothing happens after that.
func TestControllerStopsWithoutItsLease(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.turns()
	for range 3 {
		ctx, cancel := context.WithCancel(context.Background())
		r.writes, r.between = nil, cancel
		if r.reconciler.Client == nil {
			t.Fatal("no operator")
		}
		_, err := r.reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: r.key})
		if r.between != nil { // The servers were not asked yet.
			cancel()
			_, err = r.reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: r.key})
			r.writes = nil
		}
		if len(r.writes) > 0 {
			t.Errorf("writes without the lease: %v (%v)", r.writes, err)
		}
		r.turns()
		r.round()
	}
	r.until("a healthy group", 60, r.healthy)
}

// A node that is lost costs little time at each look.
func TestControllerWaitsBrieflyForASilentMember(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.sim.Break("world-2", "dead")
	r.round()
	r.turns()
	r.limits = nil
	for range 30 { // a minute
		r.sim.Pass(2 * time.Second)
		r.turns()
	}
	long := 0
	for _, limit := range r.limits {
		if limit == 0 {
			long++
		}
	}
	if len(r.limits) < 30 || long > 4 {
		t.Errorf("%d of %d looks waited the whole time", long, len(r.limits))
	}
}

// People correct an image that no server starts with. The operator deletes the pods that never worked, and nobody else.
func TestControllerRepairsABadImage(t *testing.T) {
	t.Parallel()
	spec := minimal(3)
	spec.Image = "crash"
	r := newRig(t, 1, spec)
	for range 20 {
		r.turns()
		r.round()
	}
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v1" })
	r.until("a healthy group", 200, r.healthy)
	if !r.used["delete pods"] {
		t.Error("no pod was deleted, so nothing tests this right")
	}
}

// The volumes of a deleted group can meet a resource with another endpoint, whose name the certificate does not have.
func TestControllerAsksForACertificateWithTheEndpoint(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.must(r.api.Delete(context.Background(), r.group()))
	r.until("the resource is gone", 20, func() bool { return r.group() == nil })
	r.spec.EndpointTemplate = "{member}.example.com"
	r.create()
	r.until("a question", 20, func() bool { return r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionTrue) })
	if c := r.condition(v1beta1.ConditionNeedsDecision); !strings.Contains(c.Message, "delete the Secret world-tls") {
		t.Error(c.Message)
	}
	r.renew()
	r.until("no question", 20, func() bool { return r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionFalse) })
}

// images has the image and the UID of each pod.
func (r *rig) images() (images, uids map[string]string) {
	images, uids = map[string]string{}, map[string]string{}
	pods := &corev1.PodList{}
	r.must(r.api.List(context.Background(), pods))
	for _, pod := range pods.Items {
		member := pod.Labels[objects.MemberLabel]
		images[member], uids[member] = pod.Annotations[objects.ImageAnnotation], string(pod.UID)
	}
	return images, uids
}

func count(images map[string]string, image string) (n int) {
	for _, i := range images {
		if i == image {
			n++
		}
	}
	return n
}

// A bad image takes one member and no second one. The way back repairs it.
func TestControllerStopsAtABadImage(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"crash", "hang"} {
		r := newRig(t, 1, minimal(3))
		r.until("a healthy group", 60, r.healthy)
		leader := r.sim.Leader()
		r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = bad })
		r.until("the first member", 20, func() bool { images, _ := r.images(); return count(images, bad) == 1 })
		for range 40 {
			r.turns()
			r.round()
			if images, _ := r.images(); count(images, bad) != 1 {
				t.Fatalf("%s: the images are %v", bad, images)
			}
		}
		status := r.group().Status
		if !r.is(v1beta1.ConditionAvailable, metav1.ConditionTrue) || !r.is(v1beta1.ConditionProgressing, metav1.ConditionFalse) || r.sim.Leader() != leader {
			t.Errorf("%s: %+v", bad, status.Conditions)
		}
		if status.Update == nil || status.Update.From != "v1" || status.Update.To != bad || !status.Update.RollbackPossible {
			t.Errorf("%s: update %+v", bad, status.Update)
		}
		_, before := r.images()
		r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v1" })
		r.until("the old image", 80, r.healthy)
		_, after := r.images()
		same := 0
		for name := range before {
			if before[name] == after[name] {
				same++
			}
		}
		if same != 2 {
			t.Errorf("%s: %d members kept their pods on the way back", bad, same)
		}
	}
}

// An upgrade can go back until the log uses something that the old image does not know. Then a person decides.
func TestControllerGoesBackWhileTheLogAllowsIt(t *testing.T) {
	t.Parallel()
	for _, use := range []string{"nothing", "a mirror", "entry", "feature"} {
		r := newRig(t, 1, minimal(3))
		if use == "a mirror" {
			r.mirror = "mirror.example.com/"
		}
		r.until("a healthy group", 60, r.healthy)
		r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
		r.until("the new image", 80, r.healthy)
		if u := r.group().Status.Update; u == nil || u.From != "v1" || len(u.Done) != 3 || !u.RollbackPossible {
			t.Errorf("update %+v", u)
		}
		if use == "entry" || use == "feature" {
			r.sim.UseNewLog(use == "feature")
			r.until("no way back", 10, func() bool { u := r.group().Status.Update; return u != nil && !u.RollbackPossible })
		}
		_, before := r.images()
		r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v1" })
		if use == "nothing" || use == "a mirror" {
			r.until("the old image", 80, r.healthy)
			continue
		}
		r.until("a question", 20, func() bool {
			return r.condition(v1beta1.ConditionNeedsDecision).Reason == string(plan.ReasonRollbackRefused)
		})
		for range 10 {
			r.turns()
			r.round()
		}
		if _, after := r.images(); !maps.Equal(before, after) {
			t.Errorf("%s: a pod changed", use)
		}
		r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
		r.until("a healthy group", 40, func() bool { return r.healthy() && r.is(v1beta1.ConditionNeedsDecision, metav1.ConditionFalse) })
	}
}

// A person can stop an upgrade at any time. No pod changes then, and the Service still follows the leader.
func TestControllerPauses(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
	r.until("the first member", 20, func() bool { images, _ := r.images(); return count(images, "v2") == 1 })
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Paused = true })
	r.turns()
	r.round()
	r.round()
	images, _ := r.images()
	old := r.sim.Leader()
	r.sim.Break(old, "dead")
	for range 15 {
		r.turns()
		r.round()
	}
	pod := &corev1.Pod{}
	if now := r.sim.Leader(); now == "" || now == old || r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: now + "-0"}, pod) != nil ||
		pod.Labels[objects.LeaderLabel] != "true" {
		t.Errorf("the leader %s has the labels %v", now, pod.Labels)
	}
	r.sim.Heal()
	for range 15 {
		r.turns()
		r.round()
	}
	if now, _ := r.images(); !maps.Equal(now, images) {
		t.Errorf("the images %v became %v during the pause", images, now)
	}
	if c := r.condition(v1beta1.ConditionProgressing); c.Reason != string(plan.ReasonPaused) {
		t.Errorf("%+v", c)
	}
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Paused = false })
	r.until("the new image", 120, r.healthy)
}

// A server that does not take the new certificate gets a restart, one member after another.
func TestControllerRestartsForACertificate(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	old := r.data("world-tls")[corev1.TLSCertKey]
	_, before := r.images()
	deaf := map[string]bool{}
	for _, uid := range before {
		deaf[address(uid)+":4242"] = true
	}
	r.certificate = func(address string) []byte {
		if deaf[address] {
			return old
		}
		return nil
	}
	r.renew()
	r.until("new pods", 80, func() bool {
		_, now := r.images()
		for name := range before {
			if now[name] == before[name] {
				return false
			}
		}
		return r.healthy() && r.is(v1beta1.ConditionCertificateValid, metav1.ConditionTrue)
	})
	_, before = r.images()
	for range 20 {
		r.turns()
		r.round()
	}
	if _, now := r.images(); !maps.Equal(before, now) {
		t.Error("the restarts go on")
	}
	// A server that never takes the certificate starts again once, and then the status names it.
	old = r.data("world-tls")[corev1.TLSCertKey]
	r.certificate = func(string) []byte { return old }
	r.renew()
	seen := map[string]bool{}
	for n := range 90 {
		if n == 50 || n == 70 {
			r.restart() // A new operator does not begin again.
		}
		r.turns()
		r.round()
		_, now := r.images()
		for _, uid := range now {
			seen[uid] = true
		}
	}
	if c := r.condition(v1beta1.ConditionCertificateValid); len(seen) != 6 || c.Reason != "CertificateNotShown" {
		t.Errorf("%d pods for three members, %+v", len(seen), c)
	}
}

// Volumes grow with the spec. Storage that cannot grow is named, and nothing else waits for it. A volume that grows only
// at the next mount gets it.
func TestControllerResizesVolumes(t *testing.T) {
	t.Parallel()
	size := func(r *rig, member string) string {
		q := r.claim(member).Spec.Resources.Requests[corev1.ResourceStorage]
		return q.String()
	}
	for _, storage := range []string{"grows", "fixed", "quota", "remount"} {
		r := newRig(t, 1, minimal(3))
		r.until("a healthy group", 60, r.healthy)
		_, before := r.images()
		if storage == "fixed" {
			r.refused, r.refusal = "update persistentvolumeclaims", "only dynamically provisioned pvc can be resized and the storageclass that provisions the pvc must support resize"
		}
		if storage == "quota" {
			r.refused = "update persistentvolumeclaims"
		}
		r.refusals = 0
		r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Storage.Size = resource.MustParse("2Gi") })
		if storage == "quota" {
			// Other work goes on, a successor gets the old size, and all of them grow when the quota allows it.
			r.until("a word about the quota", 20, func() bool {
				return strings.Contains(r.condition(v1beta1.ConditionHealthy).Message, "exceeded quota") && r.healthy()
			})
			r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
			r.until("other work", 120, r.healthy)
			r.refused = ""
			r.until("larger volumes", 40, func() bool {
				return size(r, "world-0") == "2Gi" && size(r, "world-1") == "2Gi" && size(r, "world-2") == "2Gi"
			})
			continue
		}
		if storage == "fixed" {
			r.until("a word about the storage", 20, func() bool {
				return strings.Contains(r.condition(v1beta1.ConditionHealthy).Message, "cannot grow") && r.healthy()
			})
			for range 10 {
				r.turns()
				r.round()
			}
			if r.refusals != 3 {
				t.Errorf("%d requests for three volumes", r.refusals)
			}
			r.refused = ""
			r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
			r.until("other work", 80, r.healthy)
			continue
		}
		r.until("larger volumes", 20, func() bool {
			return size(r, "world-0") == "2Gi" && size(r, "world-1") == "2Gi" && size(r, "world-2") == "2Gi" && r.healthy()
		})
		if storage == "remount" {
			claim := r.claim("world-1")
			claim.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionTrue}}
			r.must(r.api.Status().Update(context.Background(), claim))
			r.until("a new pod", 40, func() bool { _, now := r.images(); return now["world-1"] != before["world-1"] })
			claim = r.claim("world-1")
			claim.Status.Conditions = nil
			r.must(r.api.Status().Update(context.Background(), claim))
			r.until("a healthy group", 40, r.healthy)
			before["world-1"] = "another"
			// The condition can stay. One restart is enough.
			_, once := r.images()
			claim = r.claim("world-1")
			claim.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionTrue}}
			r.must(r.api.Status().Update(context.Background(), claim))
			for range 20 {
				r.turns()
				r.round()
			}
			if _, now := r.images(); !maps.Equal(now, once) {
				t.Error("a volume that does not grow starts its member again and again")
			}
		}
		_, now := r.images()
		if now["world-0"] != before["world-0"] || now["world-2"] != before["world-2"] {
			t.Errorf("%s: other pods started again", storage)
		}
	}
}

// A drain cannot evict a member that is not ready, because the budget counts it. An operator that may read nodes helps.
func TestControllerHelpsADrain(t *testing.T) {
	t.Parallel()
	for _, reads := range []bool{true, false} {
		r := newRig(t, 1, minimal(3))
		r.nodes, r.cordoned = reads, map[string]bool{}
		r.restart()
		r.until("a healthy group", 60, r.healthy)
		pod := &corev1.Pod{}
		r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-2-0"}, pod))
		r.sim.Hang("world-2")
		for range 10 {
			r.turns()
			r.round()
		}
		_, before := r.images()
		if before["world-2"] != string(pod.UID) {
			t.Fatal("nobody drains the node yet")
		}
		r.cordoned[pod.Spec.NodeName] = true
		if !reads {
			for range 10 {
				r.turns()
				r.round()
			}
			if _, now := r.images(); !maps.Equal(now, before) || r.used["get nodes"] {
				t.Error("the operator knows about the drain without its right")
			}
			continue
		}
		r.until("a new pod", 40, func() bool { _, now := r.images(); return now["world-2"] != before["world-2"] && r.healthy() })
		if _, now := r.images(); now["world-0"] != before["world-0"] || now["world-1"] != before["world-1"] {
			t.Error("the drain took another member")
		}
	}
}

// The only member of a group worked before. Silence for a moment is no reason to give it a new image, and its restart is
// always an operation that names the old one.
func TestControllerUpgradesTheOnlyMember(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(1))
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	r.sim.Hang("world-0")
	r.round()
	r.writes = nil
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "v2" })
	for range 5 {
		r.sim.Pass(2 * time.Second)
		r.turns()
	}
	for _, write := range r.writes {
		if write == "update statefulsets world-0" || write == "delete pods world-0-0" {
			t.Errorf("%s while the member is silent for a moment", write)
		}
	}
	r.until("the new image", 80, r.healthy)
	if u := r.group().Status.Update; u == nil || u.From != "v1" || u.To != "v2" {
		t.Errorf("update %+v", u)
	}
	if !slices.ContainsFunc(r.events.texts, func(e string) bool { return strings.Contains(e, "it is the only member, so nobody can read or write") }) {
		t.Errorf("nobody says that the group stops: %v", r.events.texts)
	}
}

// A successor needs a node of its own. The status names the reason of Kubernetes, and the group goes on.
func TestControllerNeedsAFreeNode(t *testing.T) {
	t.Parallel()
	r := newRigOn(t, 1, 3, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.annotate("world-1", objects.ReplaceAnnotation, "true")
	r.until("a word about the node", 20, func() bool {
		c := r.condition(v1beta1.ConditionProgressing)
		return c.Reason == string(plan.ReasonNoNode) && strings.Contains(c.Message, "world-3") && strings.Contains(c.Message, "anti-affinity")
	})
	r.until("a warning", 40, func() bool {
		return slices.ContainsFunc(r.events.texts, func(e string) bool {
			return strings.HasPrefix(e, "Warning Stands") && strings.Contains(e, "anti-affinity")
		})
	})
	if !r.is(v1beta1.ConditionAvailable, metav1.ConditionTrue) || len(r.sim.Voters()) != 3 {
		t.Errorf("the voters are %v", r.sim.Voters())
	}
	r.annotate("world-1", objects.ReplaceAnnotation, "")
	r.until("the group without a successor", 40, r.healthy)
}

// People raise the size while a restart waits for a member whose disk is full. The volumes grow at once.
func TestControllerResizesDuringARestart(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Image = "crash" })
	r.until("the first member", 20, func() bool { images, _ := r.images(); return count(images, "crash") == 1 })
	r.change(func(g *v1beta1.ChunkdbGroup) { g.Spec.Storage.Size = resource.MustParse("2Gi") })
	r.until("larger volumes", 5, func() bool {
		for n := range 3 {
			if q := r.claim(fmt.Sprintf("world-%d", n)).Spec.Resources.Requests[corev1.ResourceStorage]; q.String() != "2Gi" {
				return false
			}
		}
		return r.group().Status.Operation != nil
	})
}

// A webhook that is broken refuses every larger claim. Nothing else waits for it: not the upgrade, and not the repair.
func TestControllerWorksBesideABrokenWebhook(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.refused, r.broken = "update persistentvolumeclaims", true
	r.change(func(g *v1beta1.ChunkdbGroup) {
		g.Spec.Storage.Size = resource.MustParse("2Gi")
		g.Spec.Image = "v2"
	})
	r.until("the new image", 80, func() bool {
		images, _ := r.images()
		return count(images, "v2") == 3 && r.group().Status.Operation == nil
	})
	if c := r.condition(v1beta1.ConditionHealthy); !strings.Contains(c.Message, "failed calling webhook") {
		t.Errorf("%+v", c)
	}
	r.refused = ""
	r.until("larger volumes", 40, func() bool {
		size := r.claim("world-0").Spec.Resources.Requests[corev1.ResourceStorage]
		return size.String() == "2Gi" && r.healthy()
	})
}

// A cordon beside a member that has just fallen silent is no drain yet, also if the group had nothing to do before.
func TestControllerWaitsBeforeItHelpsADrain(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.nodes, r.cordoned = true, map[string]bool{}
	r.restart()
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	r.sim.Pass(2 * time.Hour)
	r.turns()
	pod := &corev1.Pod{}
	r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-2-0"}, pod))
	r.cordoned[pod.Spec.NodeName] = true
	start := r.sim.Now()
	r.sim.Hang("world-2")
	r.until("a new pod", 60, func() bool { _, now := r.images(); return now["world-2"] != "" && now["world-2"] != string(pod.UID) })
	if took := r.sim.Now().Sub(start); took < 30*time.Minute {
		t.Errorf("a new pod after %s", took)
	}
}

// A certificate that a server never takes does not hide a volume that waits for a restart.
func TestControllerNotesEachCause(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	r.turns()
	old := r.data("world-tls")[corev1.TLSCertKey]
	r.certificate = func(string) []byte { return old }
	r.renew()
	seen := map[string]bool{}
	run := func(want int, why string) {
		for range 60 {
			r.turns()
			r.round()
			_, now := r.images()
			seen[now["world-1"]] = true
		}
		delete(seen, "")
		if len(seen) != want {
			t.Errorf("%s: %d pods, want %d (%s)", why, len(seen), want, r.claim("world-1").Annotations[objects.RenewedAnnotation])
		}
	}
	run(2, "the certificate")
	claim := r.claim("world-1")
	claim.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionTrue}}
	r.must(r.api.Status().Update(context.Background(), claim))
	run(3, "and the volume")
	r.restart()
	run(3, "and a new operator")
}

// Another version of the operator can make another template. The sets get it without a restart.
func TestControllerRefreshesTemplates(t *testing.T) {
	t.Parallel()
	r := newRig(t, 1, minimal(3))
	r.until("a healthy group", 60, r.healthy)
	_, before := r.images()
	r.annotate("world-1", objects.TemplateAnnotation, "of an older version")
	r.until("the new template", 5, func() bool {
		set := &appsv1.StatefulSet{}
		r.must(r.api.Get(context.Background(), types.NamespacedName{Namespace: "maps", Name: "world-1"}, set))
		return set.Annotations[objects.TemplateAnnotation] != "of an older version"
	})
	for range 5 {
		r.turns()
		r.round()
	}
	if _, now := r.images(); !maps.Equal(before, now) || !r.healthy() {
		t.Error("a pod restarted for a template")
	}
}
