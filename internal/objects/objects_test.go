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
				DisruptionBudget(group, Quorum{Voters: group.Spec.Members, FailuresTolerated: group.Spec.Members / 2}),
				PodMonitor(group),
			)
			founder := members(group)[0]
			objects = append(objects, Claim(group, founder.Name, ClaimOwner{}), StatefulSet(group, founder))
			// A replacement after the group has its ID.
			late := Member{Name: MemberName(group.Name, 7), Image: "example/older", GroupID: groupID, Peers: founder.Peers}
			objects = append(objects,
				Claim(group, late.Name, ClaimOwner{GroupID: groupID, Identity: strings.Repeat("ab", 16)}), StatefulSet(group, late))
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
	for _, test := range []struct {
		quorum Quorum
		want   int32 // 0 for no budget
	}{
		{Quorum{Voters: 0}, 0},
		{Quorum{Voters: 1}, 0},
		{Quorum{Voters: 2}, 2},
		{Quorum{Voters: 3, FailuresTolerated: 1}, 2},
		{Quorum{Voters: 3, FailuresTolerated: 0}, 3},
		{Quorum{Voters: 3, FailuresTolerated: 1, Operating: true}, 3},
		{Quorum{Voters: 5, FailuresTolerated: 2}, 4},
		{Quorum{Voters: 5, FailuresTolerated: 1}, 4},
	} {
		budget := DisruptionBudget(group, test.quorum)
		if budget == nil {
			if test.want != 0 {
				t.Errorf("%+v: no budget", test.quorum)
			}
			continue
		}
		if got := budget.Spec.MinAvailable.IntVal; got != test.want {
			t.Errorf("%+v: minAvailable %d, want %d", test.quorum, got, test.want)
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
	} {
		group.Spec.EndpointTemplate = template
		if got := Endpoint(group, MemberName("world", 3)); got != want {
			t.Errorf("%q: %s, want %s", template, got, want)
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
