package charts

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// The chart makes the secrets, which needs a cluster.
	groupValues = "tls: {enabled: true, secretName: own}\ngroup:\n  enabled: true\n"
	ownSecrets  = "auth: {existingSecret: people}\n" + groupValues + "  peerSecret: {existingSecret: peers}\n"
	groupID     = "3a78d434c7124ad8a8baa1b094e8b041"
)

func TestGroupGolden(t *testing.T) {
	values, err := os.ReadFile(filepath.Join("testdata", "chunkdb-group.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "chunkdb-group", render(t, "chunkdb", string(values)))
}

func flagValue(t *testing.T, args []string, name string) string {
	t.Helper()
	i := slices.Index(args, name)
	if i < 0 || i+1 >= len(args) {
		t.Fatalf("no %s in %q", name, args)
	}
	return args[i+1]
}

func TestGroup(t *testing.T) {
	for _, members := range []string{"3", "5", "7"} {
		objects := render(t, "chunkdb", ownSecrets+"  members: "+members)
		set := one[*appsv1.StatefulSet](t, objects)
		if set.Spec.PodManagementPolicy != appsv1.ParallelPodManagement {
			t.Error("the first member would wait for the others for good")
		}
		if set.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
			t.Error("Kubernetes could restart a member while another one is away")
		}
		count := int(*set.Spec.Replicas)
		if budget := one[*policyv1.PodDisruptionBudget](t, objects); budget.Spec.MinAvailable.IntValue() != count-1 {
			t.Errorf("%d members and a budget of %s", count, budget.Spec.MinAvailable)
		}
		args := set.Spec.Template.Spec.Containers[0].Args
		peers := strings.Split(flagValue(t, args, "--replication-peers"), ",")
		endpoint := flagValue(t, args, "--replication-endpoint")
		if len(peers) != count {
			t.Errorf("%d members and the peers %q", count, peers)
		}
		// A server compares its endpoint with the list, so both have to be spelled in the same way.
		for number, peer := range peers {
			if want := strings.ReplaceAll(endpoint, "$(POD_NAME)", set.Name+"-"+string(rune('0'+number))); peer != want {
				t.Errorf("peer %d is %s, its endpoint is %s", number, peer, want)
			}
		}
	}
}

// A server creates no group once the ID of its group is known.
func TestGroupID(t *testing.T) {
	args := func(values string) []string {
		return one[*appsv1.StatefulSet](t, render(t, "chunkdb", values)).Spec.Template.Spec.Containers[0].Args
	}
	if fresh := args(ownSecrets); !slices.Contains(fresh, "--replication-create") || slices.Contains(fresh, "--replication-group") {
		t.Errorf("without an ID: %q", fresh)
	}
	known := args(ownSecrets + "  id: " + groupID)
	if slices.Contains(known, "--replication-create") || flagValue(t, known, "--replication-group") != groupID {
		t.Errorf("with an ID: %q", known)
	}
}

// The job asks every member under its name in the certificate, and only a policy with its label lets it in.
func TestGroupBackup(t *testing.T) {
	objects := render(t, "chunkdb", ownSecrets+"  members: 5\nnetworkPolicy: {clients: []}\nbackup: {enabled: true, existingSecret: saver, existingClaim: backups}")
	job := one[*batchv1.CronJob](t, objects).Spec.JobTemplate.Spec.Template
	uri := flagValue(t, job.Spec.Containers[0].Args, "--uri")
	addresses := strings.Split(strings.TrimSuffix(strings.TrimPrefix(uri, "chunks://backup@"), "/"), ",")
	peers := strings.Split(flagValue(t, one[*appsv1.StatefulSet](t, objects).Spec.Template.Spec.Containers[0].Args, "--replication-peers"), ",")
	for i, peer := range peers {
		if len(addresses) != len(peers) || peer != "chunks://"+addresses[i]+"/" {
			t.Fatalf("the job asks %q, the members are %q", addresses, peers)
		}
	}
	allowed := false
	for _, rule := range one[*networkingv1.NetworkPolicy](t, objects).Spec.Ingress {
		for _, peer := range rule.From {
			if peer.PodSelector != nil && maps.Equal(peer.PodSelector.MatchLabels, job.Labels) {
				allowed = len(rule.Ports) == 1 && rule.Ports[0].Port.StrVal == "chunkdb"
			}
		}
	}
	if !allowed {
		t.Error("the network policy does not let the job in")
	}
}

func TestStandaloneHasNoGroupFlags(t *testing.T) {
	objects := render(t, "chunkdb", "")
	for _, arg := range one[*appsv1.StatefulSet](t, objects).Spec.Template.Spec.Containers[0].Args {
		if strings.HasPrefix(arg, "--replication-") {
			t.Errorf("a standalone server gets %s", arg)
		}
	}
	for _, object := range objects {
		if object.kind == "PodDisruptionBudget" {
			t.Error("a budget for one server blocks every drain")
		}
	}
}

func TestGroupRefusedValues(t *testing.T) {
	for name, test := range map[string]struct{ values, want string }{
		"even members":        {ownSecrets + "  members: 4", "members"},
		"one member":          {ownSecrets + "  members: 1", "members"},
		"wrong ID":            {ownSecrets + "  id: ABC", "/group/id"},
		"no TLS":              {"auth: {existingSecret: a}\ngroup: {enabled: true, peerSecret: {existingSecret: b}}", "needs tls.enabled"},
		"no volume":           {ownSecrets + "persistence: {enabled: false}", "needs persistence.enabled"},
		"one claim":           {ownSecrets + "persistence: {existingClaim: mine}", "needs persistence.enabled"},
		"read-only member":    {ownSecrets + "flags: {read-only: true}", "cannot use the flag read-only"},
		"proxy":               {ownSecrets + "flags: {proxy-protocol: v2}", "cannot use the flag proxy-protocol"},
		"archive":             {ownSecrets + "flags: {archive-dir: /archive}", "cannot use the flag archive-dir"},
		"flag of the chart":   {ownSecrets + "flags: {replication-peers: a}", "replication-peers"},
		"flag without group":  {"flags: {replication-handover-ms: 1000}", "needs group.enabled"},
		"short stop":          {ownSecrets + "terminationGracePeriodSeconds: 34", "at least 30 seconds longer"},
		"stop below handover": {ownSecrets + "flags: {replication-handover-ms: 60000}\nterminationGracePeriodSeconds: 60", "at least 30 seconds longer"},
	} {
		t.Run(name, func(t *testing.T) {
			_, stderr, err := helm(t, "chunkdb", test.values)
			if err == nil || !strings.Contains(stderr, test.want) {
				t.Errorf("error %v, want one with %q:\n%s", err, test.want, stderr)
			}
		})
	}
	const without = "use --dry-run=server"
	for _, values := range []string{groupValues, groupValues + "auth: {existingSecret: people}", groupValues + "  peerSecret: {existingSecret: peers}"} {
		if _, stderr, err := helm(t, "chunkdb", values); err == nil || !strings.Contains(stderr, without) {
			t.Errorf("error %v, want one with %q:\n%s", err, without, stderr)
		}
	}
	render(t, "chunkdb", ownSecrets+"terminationGracePeriodSeconds: 35\nflags: {read-only: false, proxy-protocol: \"off\", archive-dir: null}")
}

// cluster answers the questions that the chart asks the API server, with the given objects in the namespace maps.
// It returns the path of a kubeconfig that leads to it.
func cluster(t *testing.T, objects ...metav1.Object) string {
	t.Helper()
	const sets, claims, secrets = "/apis/apps/v1/namespaces/maps/statefulsets", "/api/v1/namespaces/maps/persistentvolumeclaims", "/api/v1/namespaces/maps/secrets"
	resource := func(name, kind string) metav1.APIResource {
		return metav1.APIResource{Name: name, Kind: kind, Namespaced: true, Verbs: metav1.Verbs{"get", "list"}}
	}
	groups := map[string][]metav1.APIResource{
		"apps":              {resource("statefulsets", "StatefulSet")},
		"networking.k8s.io": {resource("networkpolicies", "NetworkPolicy")},
		"policy":            {resource("poddisruptionbudgets", "PodDisruptionBudget")},
	}
	list := appsv1.StatefulSetList{TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSetList"}}
	answers := map[string]any{
		"/version": map[string]string{"major": "1", "minor": "37", "gitVersion": "v1.37.0"},
		"/api":     metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions"}, Versions: []string{"v1"}},
		"/api/v1": metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList"}, GroupVersion: "v1", APIResources: []metav1.APIResource{
			resource("secrets", "Secret"), resource("persistentvolumeclaims", "PersistentVolumeClaim"), resource("services", "Service"),
		}},
	}
	all := metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}}
	for name, resources := range groups {
		version := metav1.GroupVersionForDiscovery{GroupVersion: name + "/v1", Version: "v1"}
		all.Groups = append(all.Groups, metav1.APIGroup{Name: name, Versions: []metav1.GroupVersionForDiscovery{version}, PreferredVersion: version})
		answers["/apis/"+version.GroupVersion] = metav1.APIResourceList{
			TypeMeta: metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: version.GroupVersion, APIResources: resources,
		}
	}
	answers["/apis"] = all
	for _, object := range objects {
		switch object := object.(type) {
		case *appsv1.StatefulSet:
			list.Items = append(list.Items, *object)
			answers[sets+"/"+object.Name] = object
		case *corev1.PersistentVolumeClaim:
			answers[claims+"/"+object.Name] = object
		case *corev1.Secret:
			answers[secrets+"/"+object.Name] = object
		default:
			t.Fatalf("no place for %T", object)
		}
	}
	answers[sets] = list
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		answer, found := answers[request.URL.Path]
		if !found {
			writer.WriteHeader(http.StatusNotFound)
			answer = metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: "Failure", Reason: metav1.StatusReasonNotFound, Code: 404}
		}
		if err := json.NewEncoder(writer).Encode(answer); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	config := `{"apiVersion": "v1", "kind": "Config", "current-context": "test",
"clusters": [{"name": "test", "cluster": {"server": "` + server.URL + `"}}],
"contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
"users": [{"name": "test", "user": {}}]}`
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// installed is what a release with these values leaves in the cluster.
func installed(t *testing.T, values string) []metav1.Object {
	t.Helper()
	// Helm marks its objects, and takes over an object that is there only if it has the marks of the same release.
	own := func(object metav1.Object) {
		annotations := map[string]string{"meta.helm.sh/release-name": "world", "meta.helm.sh/release-namespace": "maps"}
		maps.Copy(annotations, object.GetAnnotations())
		object.SetAnnotations(annotations)
	}
	var objects []metav1.Object
	for _, object := range render(t, "chunkdb", values, "--dry-run=server", "--disable-openapi-validation", "--kubeconfig", cluster(t)) {
		switch value := object.value.(type) {
		case *appsv1.StatefulSet:
			own(value)
			value.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"}
			objects = append(objects, value)
			for number := range *value.Spec.Replicas {
				objects = append(objects, &corev1.PersistentVolumeClaim{
					TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"},
					ObjectMeta: metav1.ObjectMeta{Name: "data-" + value.Name + "-" + string(rune('0'+number)), Namespace: "maps"},
				})
			}
		case *corev1.Secret:
			own(value)
			objects = append(objects, value)
		}
	}
	return objects
}

// without leaves out objects of the type T, optionally only those whose name ends in the given text.
func without[T metav1.Object](objects []metav1.Object, ending string) []metav1.Object {
	return slices.DeleteFunc(slices.Clone(objects), func(object metav1.Object) bool {
		_, found := object.(T)
		return found && strings.HasSuffix(object.GetName(), ending)
	})
}

func TestChecksInTheCluster(t *testing.T) {
	const upgrade, install = true, false
	server := installed(t, "")
	group := installed(t, groupValues)
	known := installed(t, groupValues+"  id: "+groupID)
	const moved = groupValues + "  id: " + groupID + "\n  peerSecret: {existingSecret: mine}"
	// Everything of a group whose release and names differ.
	other := installed(t, groupValues+"  members: 5\n  id: "+groupID)
	for _, object := range other {
		object.SetName(strings.Replace(object.GetName(), "world", "sea", 1))
		if annotations := object.GetAnnotations(); annotations != nil {
			annotations["meta.helm.sh/release-name"] = "sea"
		}
	}
	five := installed(t, groupValues+"  members: 5\n  id: "+groupID)
	type set = *appsv1.StatefulSet
	type claim = *corev1.PersistentVolumeClaim
	type secret = *corev1.Secret

	for name, test := range map[string]struct {
		objects []metav1.Object
		upgrade bool
		values  string
		want    string // a part of the error, or empty if helm goes on
	}{
		"server, same values":               {server, upgrade, "", ""},
		"server, install again":             {without[set](server, ""), install, "", ""},
		"server, new name":                  {server, upgrade, "fullnameOverride: other", "with new, empty volumes"},
		"server becomes a group":            {server, upgrade, groupValues, "cannot turn it into a group"},
		"server becomes a group, reinstall": {without[set](server, ""), install, groupValues, ""},

		"group, same values":                {group, upgrade, groupValues, ""},
		"group, install again":              {without[set](group, ""), install, groupValues, ""},
		"group, first ID":                   {group, upgrade, groupValues + "  id: " + groupID, ""},
		"group, new name":                   {known, upgrade, "fullnameOverride: other\n" + groupValues + "  id: " + groupID, "with new, empty volumes"},
		"group, ID dropped":                 {known, upgrade, groupValues, "group.id is " + groupID},
		"group, other ID":                   {known, upgrade, groupValues + "  id: " + strings.Repeat("a", 32), "group.id is " + groupID},
		"group becomes a server":            {known, upgrade, "", "is a group"},
		"group becomes a server, reinstall": {without[set](known, ""), install, "", "belongs to a group"},
		"group grows":                       {known, upgrade, groupValues + "  members: 5\n  id: " + groupID, ""},
		"group grows without its ID":        {group, upgrade, groupValues + "  members: 5", "set group.id before"},
		"group grows with a new ID":         {group, upgrade, groupValues + "  members: 5\n  id: " + groupID, ""},
		"group shrinks":                     {five, upgrade, groupValues + "  members: 3\n  id: " + groupID, "cannot shrink"},
		"group shrinks, reinstall":          {without[set](five, ""), install, groupValues + "  members: 3\n  id: " + groupID, "had more than 3 members"},
		"set recreated for larger volumes":  {without[set](known, ""), upgrade, groupValues + "  id: " + groupID, ""},

		"peer secret lost":             {without[secret](known, "-peer"), upgrade, groupValues + "  id: " + groupID, "-peer is missing"},
		"peer secret lost, reinstall":  {without[secret](without[set](known, ""), "-peer"), install, groupValues, "-peer does not"},
		"password lost, reinstall":     {without[secret](without[set](known, ""), "-admin"), install, groupValues, "-admin with its first password does not"},
		"wrong ID corrected":           {known, upgrade, groupValues + "  id: " + strings.Repeat("a", 32) + "\n  replacesID: " + groupID, ""},
		"wrong ID, another one named":  {known, upgrade, groupValues + "  id: " + strings.Repeat("a", 32) + "\n  replacesID: " + strings.Repeat("b", 32), "group.id is " + groupID},
		"ID dropped, but named":        {known, upgrade, groupValues + "  replacesID: " + groupID, "cannot go"},
		"own peer secret, same":        {append(slices.Clone(known), peer(known, 0)), upgrade, moved, ""},
		"own peer secret, second line": {append(slices.Clone(known), peer(known, 1)), upgrade, moved, ""},
		"own peer secret, other value": {append(slices.Clone(known), peer(known, 2)), upgrade, moved, "has another peer secret than"},
		"own peer secret, new first":   {append(slices.Clone(known), peer(known, 3)), upgrade, moved, "has another peer secret than"},
		"own peer secret, missing":     {known, upgrade, moved, "Secret mine has no key secret"},
		"claims lost, set still there": {without[claim](known, ""), upgrade, groupValues + "  id: " + groupID, ""},
		"another release in the space": {other, install, groupValues, ""},
	} {
		t.Run(name, func(t *testing.T) {
			args := []string{"--dry-run=server", "--disable-openapi-validation", "--kubeconfig", cluster(t, test.objects...)}
			if test.upgrade {
				args = append(args, "--is-upgrade")
			}
			_, stderr, err := helm(t, "chunkdb", test.values, args...)
			switch {
			case test.want == "" && err != nil:
				t.Errorf("refused: %s", stderr)
			case test.want != "" && (err == nil || !strings.Contains(stderr, test.want)):
				t.Errorf("error %v, want one with %q:\n%s", err, test.want, stderr)
			}
		})
	}
}

// peer is a Secret of the user with the peer secret of the group: alone, before a second line, not at all, or as the second line.
func peer(objects []metav1.Object, kind int) metav1.Object {
	i := slices.IndexFunc(objects, func(object metav1.Object) bool { return strings.HasSuffix(object.GetName(), "-peer") })
	present := string(objects[i].(*corev1.Secret).Data["secret"])
	value := []string{present + "\n", present + "\nnext", "next", "next\n" + present}[kind]
	return &corev1.Secret{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{Name: "mine", Namespace: "maps"},
		Data:       map[string][]byte{"secret": []byte(value)},
	}
}

// An upgrade keeps the secrets of the cluster, also one that somebody has changed there.
func TestSecretsStay(t *testing.T) {
	objects := installed(t, groupValues)
	for _, object := range objects {
		if secret, ok := object.(*corev1.Secret); ok && strings.HasSuffix(secret.Name, "-peer") {
			secret.Data["secret"] = []byte("new\nold")
		}
	}
	found := map[string]bool{}
	for _, object := range render(t, "chunkdb", groupValues, "--dry-run=server", "--disable-openapi-validation", "--is-upgrade", "--kubeconfig", cluster(t, objects...)) {
		if secret, ok := object.value.(*corev1.Secret); ok {
			for _, old := range objects {
				if before, ok := old.(*corev1.Secret); ok && before.Name == secret.Name {
					for key, value := range before.Data {
						found[secret.Name] = string(secret.Data[key]) == string(value)
					}
				}
			}
		}
	}
	if len(found) != 2 || !found["world-chunkdb-peer"] || !found["world-chunkdb-admin"] {
		t.Errorf("kept secrets: %v", found)
	}
}

func TestGroupNotes(t *testing.T) {
	path, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	for kind, warned := range map[string]bool{"ClusterIP": false, "LoadBalancer": true, "NodePort": true} {
		command := exec.CommandContext(t.Context(), path, "install", "world", filepath.Join("..", "..", "charts", "chunkdb"),
			"--namespace", "maps", "--dry-run=server", "--disable-openapi-validation", "--kubeconfig", cluster(t), "--values", "-")
		command.Stdin = strings.NewReader(ownSecrets + "service: {type: " + kind + "}")
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("%v\n%s", err, output)
		}
		if strings.Contains(string(output), "a client there cannot follow the leader") != warned {
			t.Errorf("a Service of the type %s, want a warning: %v", kind, warned)
		}
		if !strings.Contains(string(output), "NOW SET group.id") {
			t.Error("the notes do not ask for the ID")
		}
	}
}
