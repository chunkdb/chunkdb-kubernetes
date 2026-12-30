// Package charts renders the charts with helm and checks the objects without a cluster.
package charts

import (
	"bytes"
	"flag"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

var update = flag.Bool("update", false, "write the golden files")

type object struct {
	kind, name string
	value      any
}

var kinds = map[string]func() any{
	"apps/v1 Deployment":                               func() any { return &appsv1.Deployment{} },
	"apps/v1 StatefulSet":                              func() any { return &appsv1.StatefulSet{} },
	"policy/v1 PodDisruptionBudget":                    func() any { return &policyv1.PodDisruptionBudget{} },
	"batch/v1 CronJob":                                 func() any { return &batchv1.CronJob{} },
	"v1 Secret":                                        func() any { return &corev1.Secret{} },
	"v1 Service":                                       func() any { return &corev1.Service{} },
	"v1 ServiceAccount":                                func() any { return &corev1.ServiceAccount{} },
	"networking.k8s.io/v1 NetworkPolicy":               func() any { return &networkingv1.NetworkPolicy{} },
	"rbac.authorization.k8s.io/v1 Role":                func() any { return &rbacv1.Role{} },
	"rbac.authorization.k8s.io/v1 RoleBinding":         func() any { return &rbacv1.RoleBinding{} },
	"rbac.authorization.k8s.io/v1 ClusterRole":         func() any { return &rbacv1.ClusterRole{} },
	"rbac.authorization.k8s.io/v1 ClusterRoleBinding":  func() any { return &rbacv1.ClusterRoleBinding{} },
	"apiextensions.k8s.io/v1 CustomResourceDefinition": func() any { return &apiextensionsv1.CustomResourceDefinition{} },
	"cert-manager.io/v1 Certificate":                   func() any { return &unstructured.Unstructured{} },
	"monitoring.coreos.com/v1 PodMonitor":              func() any { return &unstructured.Unstructured{} },
}

func helm(t *testing.T, chart, values string, args ...string) ([]byte, string, error) {
	t.Helper()
	path, err := exec.LookPath("helm")
	if err != nil {
		if os.Getenv("CHUNKDB_REQUIRE_HELM") != "" {
			t.Fatal(err)
		}
		t.Skip("helm is not installed")
	}
	command := exec.CommandContext(t.Context(), path, append([]string{
		"template", "world", filepath.Join("..", "..", "charts", chart), "--namespace", "maps", "--kube-version", "1.35.0", "--values", "-",
	}, args...)...)
	// Never talk to a cluster of the machine.
	command.Env = append(os.Environ(), "KUBECONFIG=/dev/null")
	command.Stdin = strings.NewReader(values)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	err = command.Run()
	return stdout.Bytes(), stderr.String(), err
}

var separator = regexp.MustCompile(`(?m)^---\s*$`)

// render decodes each object into its type. A field that Kubernetes does not know is an error.
func render(t *testing.T, chart, values string, args ...string) []object {
	t.Helper()
	output, stderr, err := helm(t, chart, values, args...)
	if err != nil {
		t.Fatalf("helm: %v\n%s", err, stderr)
	}
	var objects []object
	for _, document := range separator.Split(string(output), -1) {
		var head metav1.PartialObjectMetadata
		if err := yaml.Unmarshal([]byte(document), &head); err != nil {
			t.Fatalf("%v in\n%s", err, document)
		}
		if head.Kind == "" {
			continue
		}
		create, found := kinds[head.APIVersion+" "+head.Kind]
		if !found {
			t.Fatalf("unknown kind %s %s", head.APIVersion, head.Kind)
		}
		value := create()
		if err := yaml.UnmarshalStrict([]byte(document), value); err != nil {
			t.Fatalf("%s %s: %v", head.Kind, head.Name, err)
		}
		objects = append(objects, object{head.Kind, head.Name, value})
	}
	slices.SortStableFunc(objects, func(a, b object) int { return strings.Compare(a.kind+" "+a.name, b.kind+" "+b.name) })
	return objects
}

func one[T any](t *testing.T, objects []object) T {
	t.Helper()
	for _, object := range objects {
		if value, ok := object.value.(T); ok {
			return value
		}
	}
	var none T
	t.Fatalf("no %T", none)
	return none
}

func golden(t *testing.T, name string, objects []object) {
	t.Helper()
	var got bytes.Buffer
	for _, object := range objects {
		data, err := yaml.Marshal(object.value)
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
		t.Errorf("%s differs. Run go test ./test/charts -update and read the difference.", path)
	}
}

func TestStandaloneGolden(t *testing.T) {
	golden(t, "chunkdb-defaults", render(t, "chunkdb", "auth: {existingSecret: people}"))
	full, err := os.ReadFile(filepath.Join("testdata", "chunkdb-full.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "chunkdb-full", render(t, "chunkdb", string(full)))
}

func TestOperatorGolden(t *testing.T) {
	golden(t, "operator-defaults", render(t, "chunkdb-operator", "crds: {install: false}"))
	golden(t, "operator-namespaces", render(t, "chunkdb-operator", "crds: {install: false}\nwatchNamespaces: [maps, tiles]\ncertManager: {enabled: false}\npodMonitors: {enabled: false}"))
}

func TestStandaloneIsRestricted(t *testing.T) {
	values := "auth: {existingSecret: people}\nmetrics: {enabled: true, existingSecret: monitor}"
	pod := one[*appsv1.StatefulSet](t, render(t, "chunkdb", values)).Spec.Template.Spec
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Error("the pod gets a token for the API server")
	}
	if user := pod.SecurityContext; !*user.RunAsNonRoot || *user.RunAsUser != 999 || *user.FSGroup != 999 {
		t.Errorf("user of the pod: %+v", user)
	}
	if len(pod.Containers) != 2 {
		t.Fatalf("%d containers", len(pod.Containers))
	}
	for _, container := range pod.Containers {
		context := container.SecurityContext
		if !*context.ReadOnlyRootFilesystem || *context.AllowPrivilegeEscalation || !slices.Equal(context.Capabilities.Drop, []corev1.Capability{"ALL"}) {
			t.Errorf("%s: %+v", container.Name, context)
		}
	}
	for _, volume := range pod.Volumes {
		if volume.Secret != nil && *volume.Secret.DefaultMode != 0o440 {
			t.Errorf("the mode of volume %s is %o", volume.Name, *volume.Secret.DefaultMode)
		}
	}
}

const backupToClaim = "auth: {existingSecret: people}\nbackup: {enabled: true, existingSecret: saver, existingClaim: backups}\n"

func TestBackupGolden(t *testing.T) {
	golden(t, "chunkdb-backup", render(t, "chunkdb", backupToClaim))
}

func TestBackupIsRestricted(t *testing.T) {
	objects := render(t, "chunkdb", backupToClaim+"tls: {enabled: true, secretName: certificate}")
	template := one[*batchv1.CronJob](t, objects).Spec.JobTemplate.Spec.Template
	pod := template.Spec
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken || pod.ServiceAccountName != "" {
		t.Error("the pod gets rights for the API server")
	}
	if user := pod.SecurityContext; !*user.RunAsNonRoot || *user.RunAsUser != 999 || *user.RunAsGroup != 999 || *user.FSGroup != 999 {
		t.Errorf("user of the pod: %+v", user)
	}
	for _, container := range slices.Concat(pod.InitContainers, pod.Containers) {
		context := container.SecurityContext
		if !*context.ReadOnlyRootFilesystem || *context.AllowPrivilegeEscalation || !slices.Equal(context.Capabilities.Drop, []corev1.Capability{"ALL"}) {
			t.Errorf("%s: %+v", container.Name, context)
		}
		if len(container.Env)+len(container.EnvFrom) != 0 {
			t.Errorf("%s has an environment: %+v", container.Name, container.Env)
		}
	}
	for _, volume := range pod.Volumes {
		if volume.Secret == nil {
			continue
		}
		if *volume.Secret.DefaultMode != 0o440 {
			t.Errorf("the mode of volume %s is %o", volume.Name, *volume.Secret.DefaultMode)
		}
		if volume.Secret.SecretName == "certificate" && (len(volume.Secret.Items) != 1 || volume.Secret.Items[0].Key != "ca.crt") {
			t.Errorf("the job gets the key of the server: %+v", volume.Secret.Items)
		}
	}

	// The Services and the policy choose the pods of the server by these labels.
	server := one[*appsv1.StatefulSet](t, objects).Spec.Selector.MatchLabels
	chosen := true
	for name, value := range server {
		chosen = chosen && template.Labels[name] == value
	}
	if chosen {
		t.Errorf("the pod of the job counts as a server: %v", template.Labels)
	}
	allowed := false
	for _, rule := range one[*networkingv1.NetworkPolicy](t, render(t, "chunkdb", backupToClaim+"networkPolicy: {clients: []}")).Spec.Ingress {
		for _, peer := range rule.From {
			allowed = allowed || peer.PodSelector != nil && maps.Equal(peer.PodSelector.MatchLabels, template.Labels)
		}
	}
	if !allowed {
		t.Error("the network policy does not let the job in")
	}
}

// The name of a CronJob is shorter than that of other objects.
func TestBackupName(t *testing.T) {
	name := func(fullname string) string {
		return one[*batchv1.CronJob](t, render(t, "chunkdb", backupToClaim+"fullnameOverride: "+fullname)).Name
	}
	long := strings.Repeat("a", 45)
	if got := name(long); got != long+"-backup" {
		t.Error(got)
	}
	first, second := name(long+"-east"), name(long+"-west")
	if first == second || len(first) != 52 || !strings.HasSuffix(first, "-backup") {
		t.Errorf("%s and %s", first, second)
	}
}

// withoutBackup is the chart as it was before it had backups and groups. Its values are those of a release that --reuse-values upgrades.
func withoutBackup(t *testing.T) string {
	t.Helper()
	chart := t.TempDir()
	if err := os.CopyFS(chart, os.DirFS(filepath.Join("..", "..", "charts", "chunkdb"))); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(chart, "values.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	old := regexp.MustCompile(`(?ms)^(?:backup|group):\n(?:^[ ].*?\n)+`).ReplaceAll(data, nil)
	if len(old) == len(data) || bytes.Contains(old, []byte("retention:")) || bytes.Contains(old, []byte("peerSecret:")) {
		t.Fatal("the values for backups are still there")
	}
	if err := os.WriteFile(path, old, 0o600); err != nil {
		t.Fatal(err)
	}
	// helm finds the chart from the directory of all charts.
	charts, err := filepath.Abs(filepath.Join("..", "..", "charts"))
	if err != nil {
		t.Fatal(err)
	}
	relative, err := filepath.Rel(charts, chart)
	if err != nil {
		t.Fatal(err)
	}
	return relative
}

func TestUpgradeWithTheValuesOfAnOlderChart(t *testing.T) {
	old := withoutBackup(t)
	golden(t, "chunkdb-defaults", render(t, old, "auth: {existingSecret: people}"))
	if output, stderr, err := helm(t, old, "auth: {existingSecret: people}", "--show-only", "templates/statefulset.yaml", "--set", "backup.enabled=true"); err == nil ||
		!strings.Contains(stderr, "--reset-then-reuse-values") {
		t.Errorf("%v\n%s%s", err, output, stderr)
	}
	if _, stderr, err := helm(t, old, "auth: {existingSecret: people}\ngroup: {enabled: true}"); err == nil ||
		!strings.Contains(stderr, "--reset-then-reuse-values") {
		t.Errorf("%v\n%s", err, stderr)
	}
}

func TestStandalonePassword(t *testing.T) {
	first := one[*corev1.Secret](t, render(t, "chunkdb", "")).Data["password"]
	second := one[*corev1.Secret](t, render(t, "chunkdb", "")).Data["password"]
	if !regexp.MustCompile(`^[a-zA-Z0-9]{32}$`).Match(first) || bytes.Equal(first, second) {
		t.Error("the password is not random")
	}
}

func TestStandaloneFlags(t *testing.T) {
	args := one[*appsv1.StatefulSet](t, render(t, "chunkdb", `
flags:
  cache-max-bytes: 1152921504606846976
  feed-total-bytes: 2147483648
  statement-timeout-ms: "30000"
  background-maintenance: true
  shared-durability-log: false
  workers: null
`)).Spec.Template.Spec.Containers[0].Args
	want := []string{"--background-maintenance", "--cache-max-bytes", "1152921504606846976",
		"--feed-total-bytes", "2147483648", "--statement-timeout-ms", "30000"}
	if len(args) < len(want) || !slices.Equal(args[len(args)-len(want):], want) {
		t.Errorf("flags: %q", args)
	}
}

func TestEmptySourcesAllowNobody(t *testing.T) {
	policy := one[*networkingv1.NetworkPolicy](t, render(t, "chunkdb", `
networkPolicy: {clients: [], monitoring: []}
metrics: {enabled: true, existingSecret: monitor}
`))
	if len(policy.Spec.Ingress) != 0 || !slices.Contains(policy.Spec.PolicyTypes, networkingv1.PolicyTypeIngress) {
		t.Errorf("policy: %+v", policy.Spec)
	}
}

func TestRefusedValues(t *testing.T) {
	for name, test := range map[string]struct {
		chart, values, want string
		args                []string
	}{
		"password in the values":    {values: "auth: {password: secret}", want: "password"},
		"unknown value":             {values: "replicaCount: 3", want: "replicaCount"},
		"flag of the chart":         {values: "flags: {data-dir: /data}", want: "data-dir"},
		"flag of a group":           {values: "flags: {replication-create: true}", want: "replication-create"},
		"flag with dashes":          {values: "flags: {--workers: 4}", want: "--workers"},
		"no login":                  {values: "flags: {auth: none}", want: "auth"},
		"short check":               {values: "probes: {liveness: {timeoutSeconds: 1}}", want: "timeoutSeconds"},
		"TLS without a certificate": {values: "tls: {enabled: true}", want: "tls.enabled needs"},
		"two certificates":          {values: "tls: {enabled: true, secretName: a, certManager: {issuerRef: {name: b}}}", want: "not both"},
		"exporter without a login":  {values: "metrics: {enabled: true}", want: "metrics.enabled needs"},
		"exporter behind a proxy":   {values: "metrics: {enabled: true, existingSecret: a}\nflags: {proxy-protocol: v2}", want: "does not work with the flag proxy-protocol"},
		"monitor without exporter":  {values: "metrics: {podMonitor: {enabled: true}}", want: "needs metrics.enabled"},
		"backup without a login":    {values: "backup: {enabled: true, existingClaim: a}", want: "needs backup.existingSecret"},
		"backup without a store":    {values: "backup: {enabled: true, existingSecret: a}", want: "one of backup.existingClaim"},
		"backup with two stores":    {values: "backup: {enabled: true, existingSecret: a, existingClaim: b, s3: {endpoint: https://s3.example.com, bucket: maps, existingSecret: c}}", want: "one of backup.existingClaim"},
		"bucket without a Secret":   {values: "backup: {enabled: true, existingSecret: a, s3: {endpoint: https://s3.example.com, bucket: maps}}", want: "needs backup.s3.bucket"},
		"bucket with keys":          {values: "backup: {s3: {secretAccessKey: a}}", want: "secretAccessKey"},
		"user in the endpoint":      {values: "backup: {s3: {endpoint: https://a:b@s3.example.com}}", want: "endpoint"},
		"bucket without TLS":        {values: "backup: {enabled: true, existingSecret: a, s3: {endpoint: http://s3.example.com, bucket: maps, existingSecret: b}}", want: "backup.s3.allowHTTP"},
		"keep no backup":            {values: "backup: {retention: {keep: 0}}", want: "keep"},
		"backup behind a proxy":     {values: "backup: {enabled: true, existingSecret: a, existingClaim: b}\nflags: {proxy-protocol: v2}", want: "does not work with the flag proxy-protocol"},
		"upgrade without a Secret":  {args: []string{"--is-upgrade"}, want: "Set auth.existingSecret"},
		"old Kubernetes":            {args: []string{"--kube-version", "1.34.0"}, want: "1.35.0"},
		"operator, unknown value":   {chart: "chunkdb-operator", values: "replicaCount: 3", want: "replicaCount"},
	} {
		t.Run(name, func(t *testing.T) {
			chart := test.chart
			if chart == "" {
				chart = "chunkdb"
			}
			_, stderr, err := helm(t, chart, test.values, test.args...)
			if err == nil || !strings.Contains(stderr, test.want) {
				t.Errorf("error %v, want one with %q:\n%s", err, test.want, stderr)
			}
		})
	}
}

func TestOperatorDefinition(t *testing.T) {
	definition := one[*apiextensionsv1.CustomResourceDefinition](t, render(t, "chunkdb-operator", ""))
	if definition.Annotations["helm.sh/resource-policy"] != "keep" {
		t.Error("helm uninstall would delete all groups")
	}
}

func TestOperatorRights(t *testing.T) {
	check := func(rules []rbacv1.PolicyRule) {
		for _, rule := range rules {
			for _, word := range slices.Concat(rule.APIGroups, rule.Resources, rule.Verbs) {
				if word == "*" || word == "pods/exec" || word == "nodes" || word == "escalate" || word == "bind" {
					t.Errorf("rule with %s: %+v", word, rule)
				}
			}
		}
	}
	check(one[*rbacv1.ClusterRole](t, render(t, "chunkdb-operator", "")).Rules)

	// Nodes are in a role of their own, and only if the user wants it.
	nodes := 0
	for _, object := range render(t, "chunkdb-operator", "watchNamespaces: [tiles]\nnodes: {read: true}") {
		role, ok := object.value.(*rbacv1.ClusterRole)
		if !ok {
			continue
		}
		if nodes++; len(role.Rules) != 1 || !slices.Equal(role.Rules[0].Resources, []string{"nodes"}) || !slices.Equal(role.Rules[0].Verbs, []string{"get"}) {
			t.Errorf("the role %s has the rules %+v", role.Name, role.Rules)
		}
	}
	if nodes != 1 {
		t.Errorf("%d roles for nodes", nodes)
	}

	for _, object := range render(t, "chunkdb-operator", "watchNamespaces: [tiles]") {
		if strings.HasPrefix(object.kind, "ClusterRole") {
			t.Errorf("%s %s beside watchNamespaces", object.kind, object.name)
		}
		if role, ok := object.value.(*rbacv1.Role); ok {
			check(role.Rules)
		}
	}
}
