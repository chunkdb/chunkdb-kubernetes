package objects

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/yaml"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

var update = flag.Bool("update", false, "write the golden files")

const groupID = "3a78d434c7124ad8a8baa1b094e8b041"

var operator = Operator{
	Namespace:     "chunkdb-system",
	PodLabels:     map[string]string{"app.kubernetes.io/name": "chunkdb-operator"},
	ClusterDomain: "cluster.local",
}

// load reads a group from testdata. The files hold the defaults that an API server fills in.
func load(t *testing.T, name string) *v1beta1.ChunkdbGroup {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	group := &v1beta1.ChunkdbGroup{}
	if err := yaml.UnmarshalStrict(data, group); err != nil {
		t.Fatal(err)
	}
	return group
}

func members(group *v1beta1.ChunkdbGroup) []Member {
	var peers []string
	for number := range group.Spec.Members {
		peers = append(peers, Endpoint(group, MemberName(group.Name, number)))
	}
	var members []Member
	for number := range group.Spec.Members {
		members = append(members, Member{
			Name: MemberName(group.Name, number), Image: group.Spec.Image, Voter: true, Create: number == 0, Peers: peers,
		})
	}
	return members
}

func golden(t *testing.T, name string, objects []any) {
	t.Helper()
	var got bytes.Buffer
	for _, object := range objects {
		if value := reflect.ValueOf(object); value.IsNil() {
			continue
		}
		data, err := yaml.Marshal(object)
		if err != nil {
			t.Fatal(err)
		}
		got.WriteString("---\n")
		got.Write(data)
	}
	path := filepath.Join("testdata", name+".golden.yaml")
	if *update {
		if err := os.WriteFile(path, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.String() != string(want) {
		t.Errorf("%s differs. Run go test ./internal/objects -update and read the difference.", path)
	}
}

func TestGolden(t *testing.T) {
	for _, name := range []string{"minimal", "full"} {
		t.Run(name, func(t *testing.T) {
			group := load(t, name)
			before := group.DeepCopy()
			var objects []any
			for _, service := range Services(group) {
				objects = append(objects, service)
			}
			objects = append(objects,
				PeerSecret(group, []byte("peer")),
				LoginSecret(group, OperatorLogin, []byte("secret")),
				CABundle(group, "bundle\n"),
				Certificate(group, operator),
				NetworkPolicy(group, operator),
				DisruptionBudget(group, int(group.Spec.Members)-1),
				PodMonitor(group),
			)
			founder := members(group)[0]
			objects = append(objects, Claim(group, founder.Name, ClaimOwner{}), StatefulSet(group, founder))
			// A replacement after the group has its ID.
			late := Member{Name: MemberName(group.Name, 7), Image: "example/older", GroupID: groupID, Peers: founder.Peers}
			objects = append(objects,
				Claim(group, late.Name, ClaimOwner{GroupID: groupID, Identity: strings.Repeat("ab", 16), NextMember: 8, RestoredFrom: "old/1"}), StatefulSet(group, late))
			golden(t, name, objects)
			if !reflect.DeepEqual(group, before) {
				t.Error("a function changed the group")
			}
		})
	}
}

func templateHash(set *appsv1.StatefulSet) string {
	return set.Spec.Template.Annotations[TemplateHashAnnotation]
}

// The template can change without a new version, and then running pods keep the old one until they restart for another
// reason. This test fails so that somebody decides: put the new hash here, and raise templateVersion too if the change
// has to reach the servers that run already.
func TestTemplateVersion(t *testing.T) {
	known := map[int]string{1: "3352ce72b39a9748"}
	var all []corev1.PodTemplateSpec
	for _, name := range []string{"minimal", "full"} {
		group := load(t, name)
		all = append(all, podTemplate(group, members(group)[0]))
	}
	if got := hash(all); got != known[templateVersion] {
		t.Errorf("the template of version %d has the hash %s, not %s", templateVersion, got, known[templateVersion])
	}
}

// Every setting that changes the pods changes the revision, and no other one does.
func TestRevisionHasEverySetting(t *testing.T) {
	yes := true
	for name, change := range map[string]func(*v1beta1.ChunkdbGroupSpec){
		"members":     func(s *v1beta1.ChunkdbGroupSpec) { s.Members = 7 },
		"image":       func(s *v1beta1.ChunkdbGroupSpec) { s.Image = "other" },
		"storage":     func(s *v1beta1.ChunkdbGroupSpec) { s.Storage = v1beta1.Storage{} },
		"volumes":     func(s *v1beta1.ChunkdbGroupSpec) { s.Volumes = v1beta1.Volumes{} },
		"tls":         func(s *v1beta1.ChunkdbGroupSpec) { s.TLS = &v1beta1.TLS{SecretName: "own"} },
		"endpoint":    func(s *v1beta1.ChunkdbGroupSpec) { s.EndpointTemplate = "{member}.other.example.com" },
		"flags":       func(s *v1beta1.ChunkdbGroupSpec) { s.Flags = map[string]v1beta1.FlagValue{"workers": "3"} },
		"resources":   func(s *v1beta1.ChunkdbGroupSpec) { s.Resources = corev1.ResourceRequirements{} },
		"nodes":       func(s *v1beta1.ChunkdbGroupSpec) { s.Placement.NodeSelector = nil },
		"tolerations": func(s *v1beta1.ChunkdbGroupSpec) { s.Placement.Tolerations = nil },
		"hosts":       func(s *v1beta1.ChunkdbGroupSpec) { s.Placement.Hosts = v1beta1.Require },
		"zones":       func(s *v1beta1.ChunkdbGroupSpec) { s.Placement.Zones = v1beta1.Prefer },
		"labels":      func(s *v1beta1.ChunkdbGroupSpec) { s.PodTemplate.Labels = nil },
		"notes":       func(s *v1beta1.ChunkdbGroupSpec) { s.PodTemplate.Annotations = nil },
		"priority":    func(s *v1beta1.ChunkdbGroupSpec) { s.PodTemplate.PriorityClassName = "" },
		"pullers":     func(s *v1beta1.ChunkdbGroupSpec) { s.PodTemplate.ImagePullSecrets = nil },
		"mounts":      func(s *v1beta1.ChunkdbGroupSpec) { s.PodTemplate.Volumes, s.PodTemplate.VolumeMounts = nil, nil },
		"admin":       func(s *v1beta1.ChunkdbGroupSpec) { s.AdminSecretName = "" },
		"network":     func(s *v1beta1.ChunkdbGroupSpec) { s.NetworkPolicy = v1beta1.NetworkPolicy{} },
		"exporter":    func(s *v1beta1.ChunkdbGroupSpec) { s.Monitoring.Exporter = false },
		"monitor":     func(s *v1beta1.ChunkdbGroupSpec) { s.Monitoring.PodMonitor, s.Monitoring.PodMonitorLabels = false, nil },
		"backup":      func(s *v1beta1.ChunkdbGroupSpec) { s.Backup = nil },
		"restore":     func(s *v1beta1.ChunkdbGroupSpec) { s.RestoreFrom = &v1beta1.RestoreFrom{} },
		"update":      func(s *v1beta1.ChunkdbGroupSpec) { s.Update = v1beta1.Update{} },
		"pause":       func(s *v1beta1.ChunkdbGroupSpec) { s.Paused = yes },
	} {
		group := load(t, "full")
		member := Member{Name: MemberName(group.Name, 0), Image: "same"}
		before, revision := hash(podTemplate(group, member)), Revision(group, "same")
		change(&group.Spec)
		if pods, known := hash(podTemplate(group, member)) != before, Revision(group, "same") != revision; pods != known {
			t.Errorf("%s: the pods change: %v, the revision changes: %v", name, pods, known)
		}
	}
}

func TestTemplateHash(t *testing.T) {
	group := load(t, "full")
	member := members(group)[0]
	first := templateHash(StatefulSet(group, member))

	for name, change := range map[string]func(*Member){
		"peers":    func(m *Member) { m.Peers = []string{"chunks://other:4242/"} },
		"group":    func(m *Member) { m.GroupID = groupID },
		"create":   func(m *Member) { m.Create = !m.Create },
		"vote":     func(m *Member) { m.Voter = !m.Voter },
		"no pod":   func(m *Member) { m.Stopped = true },
		"no peers": func(m *Member) { m.Peers = nil },
	} {
		changed := member
		change(&changed)
		if templateHash(StatefulSet(group, changed)) != first {
			t.Errorf("a change of %s restarts the pod", name)
		}
	}

	changed := member
	changed.Image = "example/newer"
	if templateHash(StatefulSet(group, changed)) == first {
		t.Error("a change of the image does not restart the pod")
	}
	for name, change := range map[string]func(*v1beta1.ChunkdbGroupSpec){
		"flags":     func(s *v1beta1.ChunkdbGroupSpec) { s.Flags["workers"] = "32" },
		"resources": func(s *v1beta1.ChunkdbGroupSpec) { s.Resources = corev1.ResourceRequirements{} },
		"placement": func(s *v1beta1.ChunkdbGroupSpec) { s.Placement.NodeSelector = nil },
		"exporter":  func(s *v1beta1.ChunkdbGroupSpec) { s.Monitoring.Exporter = false },
	} {
		other := group.DeepCopy()
		change(&other.Spec)
		if templateHash(StatefulSet(other, member)) == first {
			t.Errorf("a change of %s does not restart the pod", name)
		}
	}
	for name, change := range map[string]func(*v1beta1.ChunkdbGroupSpec){
		"members": func(s *v1beta1.ChunkdbGroupSpec) { s.Members = 1 },
		"backup":  func(s *v1beta1.ChunkdbGroupSpec) { s.Backup = nil },
		"clients": func(s *v1beta1.ChunkdbGroupSpec) { s.NetworkPolicy.Clients = nil },
		"image":   func(s *v1beta1.ChunkdbGroupSpec) { s.Image = "example/next" },
	} {
		other := group.DeepCopy()
		change(&other.Spec)
		if templateHash(StatefulSet(other, member)) != first {
			t.Errorf("a change of spec.%s restarts a pod before its turn", name)
		}
	}
}

func TestCreateNeverBesideGroupID(t *testing.T) {
	group := load(t, "minimal")
	set := StatefulSet(group, Member{Name: "world-0", Voter: true, Create: true, GroupID: groupID})
	args := set.Spec.Template.Spec.Containers[0].Args
	if slices.Contains(args, "--replication-create") || !slices.Contains(args, groupID) {
		t.Errorf("a member of an existing group could create one: %v", args)
	}
}

// The names of the operator win, so a label of the user cannot take a pod out of its group or give it a role.
func TestUserLabelsDoNotOverride(t *testing.T) {
	group := load(t, "minimal")
	group.Spec.PodTemplate.Labels = map[string]string{GroupLabel: "other", MemberLabel: "other", "team": "maps"}
	set := StatefulSet(group, members(group)[0])
	for key, value := range set.Spec.Selector.MatchLabels {
		if set.Spec.Template.Labels[key] != value {
			t.Errorf("label %s is %q, the selector wants %q", key, set.Spec.Template.Labels[key], value)
		}
	}
	if set.Spec.Template.Labels["team"] != "maps" {
		t.Error("the label of the user is missing")
	}
}

func TestDisruptionBudget(t *testing.T) {
	group := load(t, "minimal")
	if DisruptionBudget(group, 0) != nil {
		t.Error("one voter has a budget, which blocks every drain")
	}
	if got := DisruptionBudget(group, 2).Spec.MinAvailable.IntVal; got != 2 {
		t.Errorf("minAvailable %d, want 2", got)
	}
}

// All members have one revision, or an upgrade would never end.
func TestRevision(t *testing.T) {
	group := load(t, "full")
	all := members(group)
	for _, member := range all {
		if got := templateHash(StatefulSet(group, member)); got != Revision(group, group.Spec.Image) {
			t.Errorf("%s has the revision %s", member.Name, got)
		}
	}
}

func TestStartFlags(t *testing.T) {
	group := load(t, "full")
	first := members(group)[0]
	set := StatefulSet(group, first)
	for name, member := range map[string]Member{
		"create":  first,
		"member":  {Name: first.Name, Image: first.Image, Voter: true, GroupID: groupID, Peers: first.Peers[:2]},
		"learner": {Name: first.Name, Image: first.Image, GroupID: groupID, Peers: first.Peers},
		"stopped": {Name: first.Name, Image: first.Image, Voter: true, GroupID: groupID, Peers: first.Peers, Stopped: true},
	} {
		want := StatefulSet(group, member)
		if got := Rebind(set, member); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: a set with other start flags differs from a new one:\n%v\n%v", name, got.Spec.Template, want.Spec.Template)
		}
		read := StartOf(want.Spec.Template.Spec)
		read.Name, read.Stopped = member.Name, member.Stopped
		if !reflect.DeepEqual(read, member) {
			t.Errorf("%s: read %+v, want %+v", name, read, member)
		}
	}
	if !reflect.DeepEqual(set, StatefulSet(group, first)) {
		t.Error("Rebind changed its argument")
	}
}

// A member with the settings of another one gets everything but the name from it, also if the spec has changed.
func TestLike(t *testing.T) {
	group := load(t, "full")
	all := members(group)
	old := StatefulSet(group, all[1])
	want := StatefulSet(group, all[4])
	want.Annotations[TemplateAnnotation] = old.Annotations[TemplateAnnotation]
	group.Spec.Flags["workers"] = "99"
	if got := Like(group, old, all[4]); !reflect.DeepEqual(got, want) {
		t.Errorf("got\n%v\nwant\n%v", got.Spec.Template, want.Spec.Template)
	}
}

func TestClaimOwner(t *testing.T) {
	group := load(t, "minimal")
	owner := ClaimOwner{GroupID: groupID, Identity: "ab", NextMember: 4, RestoredFrom: "old/1", RetiredAt: time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)}
	claim := Claim(group, "world-3", owner)
	if got, err := OwnerOf(claim); err != nil || got != owner {
		t.Errorf("read %+v (%v), want %+v", got, err, owner)
	}
	ClaimOwner{}.Annotate(claim)
	if got, err := OwnerOf(claim); err != nil || got != (ClaimOwner{}) || claim.Annotations[EndpointAnnotation] == "" {
		t.Errorf("read %+v (%v) from %v", got, err, claim.Annotations)
	}
	for _, key := range []string{NextMemberAnnotation, RetiredAtAnnotation} {
		claim.Annotations = map[string]string{key: "soon"}
		if _, err := OwnerOf(claim); err == nil {
			t.Errorf("%s: no error", key)
		}
	}
}

func TestNetworkPolicySources(t *testing.T) {
	group := load(t, "minimal")
	group.Spec.Monitoring.Exporter = true
	rules := func() []networkingv1.NetworkPolicyIngressRule { return NetworkPolicy(group, operator).Spec.Ingress }

	if got := rules(); len(got) != 2 || len(got[0].From) != 4 {
		t.Errorf("default: %+v", got)
	}
	group.Spec.NetworkPolicy.Clients = []networkingv1.NetworkPolicyPeer{}
	group.Spec.NetworkPolicy.Monitoring = []networkingv1.NetworkPolicyPeer{}
	got := rules()
	if len(got) != 1 || len(got[0].From) != 3 {
		t.Errorf("empty lists: %+v", got)
	}
	for _, rule := range got {
		if len(rule.From) == 0 {
			t.Error("a rule without sources allows everybody")
		}
	}
	group.Spec.NetworkPolicy.Enabled = ptr.To(false)
	if NetworkPolicy(group, operator) != nil {
		t.Error("the policy was not wanted")
	}
}

func TestEndpoint(t *testing.T) {
	group := &v1beta1.ChunkdbGroup{ObjectMeta: metav1.ObjectMeta{Name: "world", Namespace: "maps"}}
	for template, want := range map[string]string{
		"":                             "chunks://world-3-0.world-members.maps.svc:4242/",
		"{member}.example.com":         "chunks://world-3.example.com:4242/",
		"{member}.eu.example.com:5000": "chunks://world-3.eu.example.com:5000/",
		"db-{member}.example.com":      "chunks://db-world-3.example.com:4242/",
	} {
		group.Spec.EndpointTemplate = template
		if got := Endpoint(group, MemberName("world", 3)); got != want {
			t.Errorf("%q: %s, want %s", template, got, want)
		}
		if got := MemberOf(group, want); got != MemberName("world", 3) {
			t.Errorf("%q: %s is the endpoint of %s", template, want, got)
		}
		if got := MemberOf(group, "chunks://other.example.com:1/"); got != "chunks://other.example.com:1/" {
			t.Errorf("%q: a foreign endpoint is the one of %s", template, got)
		}
	}
	if names := CertificateNames(group, "cluster.local"); len(names) < 8 {
		t.Errorf("names: %v", names)
	}
}

// The longest name that the schema allows has to fit the limits of Kubernetes: 63 characters for the name of a pod
// and for the label with the revision of a StatefulSet, which adds 11.
func TestLongestNames(t *testing.T) {
	name := strings.Repeat("g", 40)
	member := MemberName(name, 1<<31-1)
	if len(member)+11 > 63 {
		t.Errorf("the revision label of %s has %d characters", member, len(member)+11)
	}
	for _, name := range []string{PodName(member), MembersService(name), LeaderService(name), ReadersService(name)} {
		if len(name) > 63 {
			t.Errorf("%s has %d characters", name, len(name))
		}
	}
	group := &v1beta1.ChunkdbGroup{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: strings.Repeat("n", 63)}}
	if endpoint := Endpoint(group, member); len(endpoint) > 255 {
		t.Errorf("the endpoint has %d characters", len(endpoint))
	}
}

// A new version of the operator can make another template without a new revision. The sets get it, and keep the start
// flags of their members.
func TestRefresh(t *testing.T) {
	group := load(t, "full")
	member := members(group)[1]
	member.Create, member.GroupID, member.Voter = false, groupID, false
	set := StatefulSet(group, member)
	if Refresh(group, set) != nil {
		t.Error("a set of this version is written again")
	}
	old := set.DeepCopy()
	old.Annotations[TemplateAnnotation] = "older"
	old.Spec.Template.Spec.TerminationGracePeriodSeconds = nil
	if got := Refresh(group, old); got == nil || !reflect.DeepEqual(got, set) {
		t.Errorf("got\n%v\nwant\n%v", got, set)
	}
	group.Spec.Image = "another"
	if Refresh(group, old) != nil {
		t.Error("a set with other settings changes before its turn")
	}
}
