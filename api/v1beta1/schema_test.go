package v1beta1

import (
	"os"
	"strings"
	"testing"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	crdvalidation "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/validation"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	utiljson "k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celconfig "k8s.io/apiserver/pkg/apis/cel"
	"sigs.k8s.io/yaml"
)

const crdPath = "../../charts/chunkdb-operator/files/chunkdb.eventvoid.dev_chunkdbgroups.yaml"

// resourceSchema checks objects in the way of an API server: defaults, unknown fields, the schema and its rules.
type resourceSchema struct {
	structural *structuralschema.Structural
	schema     validation.SchemaValidator
	rules      *cel.Validator
}

func loadSchema(t *testing.T) resourceSchema {
	t.Helper()
	data, err := os.ReadFile(crdPath)
	if err != nil {
		t.Fatal(err)
	}
	var external apiextensionsv1.CustomResourceDefinition
	if err := yaml.UnmarshalStrict(data, &external); err != nil {
		t.Fatal(err)
	}
	apiextensionsv1.SetDefaults_CustomResourceDefinition(&external)
	apiextensionsv1.SetDefaults_CustomResourceDefinitionSpec(&external.Spec)
	var crd apiextensions.CustomResourceDefinition
	if err := apiextensionsv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(&external, &crd, nil); err != nil {
		t.Fatal(err)
	}
	crd.Status.StoredVersions = []string{GroupVersion.Version}
	if errs := crdvalidation.ValidateCustomResourceDefinition(t.Context(), &crd); len(errs) > 0 {
		t.Fatalf("an API server refuses the definition: %v", errs.ToAggregate())
	}

	var props apiextensions.JSONSchemaProps
	if err := apiextensionsv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(external.Spec.Versions[0].Schema.OpenAPIV3Schema, &props, nil); err != nil {
		t.Fatal(err)
	}
	structural, err := structuralschema.NewStructural(&props)
	if err != nil {
		t.Fatal(err)
	}
	schema, _, err := validation.NewSchemaValidator(&props)
	if err != nil {
		t.Fatal(err)
	}
	return resourceSchema{structural, schema, cel.NewValidator(structural, true, celconfig.PerCallLimit)}
}

func (s resourceSchema) prepare(t *testing.T, manifest string) (map[string]any, []string) {
	t.Helper()
	// Whole numbers have to become int64, as in an API server.
	data, err := yaml.YAMLToJSON([]byte(manifest))
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := utiljson.Unmarshal(data, &object); err != nil {
		t.Fatal(err)
	}
	unknown := pruning.PruneWithOptions(object, s.structural, true, structuralschema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true})
	defaulting.PruneNonNullableNullsWithoutDefaults(object, s.structural)
	defaulting.Default(object, s.structural)
	return object, unknown
}

func (s resourceSchema) validate(t *testing.T, manifest, old string) field.ErrorList {
	t.Helper()
	object, unknown := s.prepare(t, manifest)
	var errs field.ErrorList
	for _, path := range unknown {
		errs = append(errs, field.Invalid(field.NewPath(path), nil, "unknown field"))
	}
	errs = append(errs, validation.ValidateCustomResource(nil, object, s.schema)...)
	var oldObject any
	if old != "" {
		oldObject, _ = s.prepare(t, old)
	}
	ruleErrs, _ := s.rules.Validate(t.Context(), nil, s.structural, object, oldObject, celconfig.RuntimeCELCostBudget)
	return append(errs, ruleErrs...)
}

func manifest(name, spec string) string {
	head := "apiVersion: chunkdb.eventvoid.dev/v1beta1\nkind: ChunkdbGroup\nmetadata:\n  name: " + name + "\nspec:\n"
	return head + "  " + strings.ReplaceAll(strings.TrimSpace(spec), "\n", "\n  ") + "\n"
}

const minimal = `
image: ghcr.io/chunkdb/chunkdb:2.0.0
storage: {size: 20Gi}
`

func TestSchemaDefaults(t *testing.T) {
	schema := loadSchema(t)
	object, _ := schema.prepare(t, manifest("world", minimal))
	data, err := yaml.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	var group ChunkdbGroup
	if err := yaml.UnmarshalStrict(data, &group); err != nil {
		t.Fatal(err)
	}
	spec := group.Spec
	if spec.Members != 3 || spec.Volumes.OnDelete != RetainVolumes || spec.Storage.AccessMode != "ReadWriteOnce" ||
		spec.Placement.Hosts != Require || spec.Placement.Zones != Prefer ||
		spec.NetworkPolicy.Enabled == nil || !*spec.NetworkPolicy.Enabled || spec.NetworkPolicy.Clients != nil ||
		spec.Update.Soak == nil || spec.Update.Soak.Minutes() != 10 || spec.Monitoring.Exporter || spec.Paused {
		t.Errorf("defaults:\n%s", data)
	}
}

func TestSchemaRules(t *testing.T) {
	schema := loadSchema(t)
	long := strings.Repeat("a", 41)
	for name, test := range map[string]struct {
		group, spec, old string
		want             string // a part of the error, or empty for a valid object
	}{
		"minimal": {spec: minimal},
		"everything": {spec: minimal + `
members: 5
volumes: {onDelete: Delete}
tls: {issuerRef: {name: ca, kind: ClusterIssuer}, dnsNames: [db.example.com]}
endpointTemplate: "{member}.world.example.com:4242"
flags: {workers: "16", background-maintenance: "", replication-quorum-timeout-ms: "8000"}
resources: {requests: {cpu: "2", memory: 8Gi}}
placement: {hosts: Prefer, zones: Require, nodeSelector: {disk: ssd}, tolerations: [{key: db, operator: Exists}]}
podTemplate:
  labels: {team: maps}
  volumes: [{name: audit, emptyDir: {}}]
  volumeMounts: [{name: audit, mountPath: /audit}]
adminSecretName: people
networkPolicy: {clients: [{ipBlock: {cidr: 192.0.2.0/24}}], monitoring: []}
monitoring: {exporter: true, podMonitor: true}
backup:
  schedule: "0 3 * * *"
  destination: {s3: {endpoint: "https://s3.example.com", bucket: backups, credentialsSecretName: s3}}
  retention: {keep: 3, days: 30}
restoreFrom: {source: {claimName: backups}, name: old/1}
update: {soak: 1h30m}
paused: true
`},
		"no image":                 {spec: "storage: {size: 1Gi}", want: "spec.image"},
		"no storage":               {spec: "image: a", want: "spec.storage"},
		"even members":             {spec: minimal + "members: 4", want: "spec.members"},
		"unknown field":            {spec: minimal + "replicas: 3", want: "unknown field"},
		"long name":                {group: long, spec: minimal, want: "at most 40 characters"},
		"name with a dot":          {group: "a.b", spec: minimal, want: "at most 40 characters"},
		"name starts with a digit": {group: "1a", spec: minimal, want: "starts with a letter"},
		"name of a service":        {group: "world-leader", spec: minimal, want: "names of Services"},
		"zero size":                {spec: "image: a\nstorage: {size: 0}", want: "above zero"},
		"numeric size":             {spec: "image: a\nstorage: {size: 1073741824}"},
		"size grows":               {spec: "image: a\nstorage: {size: 1Ti}", old: "image: a\nstorage: {size: 900Gi}"},
		"size in another unit":     {spec: "image: a\nstorage: {size: 1024Mi}", old: "image: a\nstorage: {size: 1Gi}"},
		"size shrinks":             {spec: "image: a\nstorage: {size: 900Gi}", old: "image: a\nstorage: {size: 1Ti}", want: "not shrink"},
		"two certificates":         {spec: minimal + "tls: {issuerRef: {name: ca}, secretName: own}", want: "not both"},
		"endpoint without member":  {spec: minimal + "endpointTemplate: world.example.com:4242\nnetworkPolicy: {clients: []}", want: "spec.endpointTemplate"},
		"endpoint with a URI":      {spec: minimal + "endpointTemplate: \"chunks://{member}.example.com/\"\nnetworkPolicy: {clients: []}", want: "spec.endpointTemplate"},
		"endpoint without clients": {spec: minimal + "endpointTemplate: \"{member}.example.com\"", want: "networkPolicy.clients"},
		"endpoint without policy":  {spec: minimal + "endpointTemplate: \"{member}.example.com\"\nnetworkPolicy: {enabled: false}"},
		"endpoint added":           {spec: minimal + "endpointTemplate: \"{member}.example.com\"\nnetworkPolicy: {enabled: false}", old: minimal, want: "endpointTemplate cannot change"},
		"endpoint removed":         {spec: minimal, old: minimal + "endpointTemplate: \"{member}.example.com\"\nnetworkPolicy: {enabled: false}", want: "endpointTemplate cannot change"},
		"flag of the operator":     {spec: minimal + "flags: {data-dir: /data}", want: "the operator sets this flag"},
		"flag with dashes":         {spec: minimal + "flags: {--workers: \"4\"}", want: "no dashes in front"},
		"flag of the group":        {spec: minimal + "flags: {replication-create: \"\"}", want: "only replication-quorum-timeout-ms"},
		"volume of the operator":   {spec: minimal + "podTemplate: {volumes: [{name: chunkdb-data, emptyDir: {}}]}", want: "cannot start with chunkdb-"},
		"volume with two sources":  {spec: minimal + "podTemplate: {volumes: [{name: a, emptyDir: {}, secret: {secretName: b}}]}", want: "exactly one"},
		"monitor without exporter": {spec: minimal + "monitoring: {podMonitor: true}", want: "podMonitor needs exporter"},
		"two destinations":         {spec: minimal + "backup: {schedule: \"@daily\", destination: {claimName: a, s3: {endpoint: \"https://a\", bucket: abc, credentialsSecretName: b}}}", want: "exactly one"},
		"no TLS":                   {spec: minimal + "backup: {schedule: \"@daily\", destination: {s3: {endpoint: \"http://a\", bucket: abc, credentialsSecretName: b}}}", want: "endpoint has no TLS"},
		"no TLS wanted":            {spec: minimal + "backup: {schedule: \"@daily\", destination: {s3: {endpoint: \"http://a\", allowHTTP: true, bucket: abc, credentialsSecretName: b}}}"},
		"short backups":            {spec: minimal + "backup: {schedule: \"@daily\", destination: {claimName: a}, timeout: 10s}", want: "timeout is at least"},
		"no room for backups":      {spec: minimal + "backup: {schedule: \"@daily\", destination: {claimName: a}, staging: {size: \"0\"}}", want: "above zero"},
		"no destination":           {spec: minimal + "backup: {schedule: \"@daily\", destination: {}}", want: "exactly one"},
		"restore added":            {spec: minimal + "restoreFrom: {source: {claimName: a}, name: b}", old: minimal, want: "restoreFrom cannot change"},
		"negative soak":            {spec: minimal + "update: {soak: -5m}", want: "spec.update.soak"},
	} {
		t.Run(name, func(t *testing.T) {
			group := test.group
			if group == "" {
				group = "world"
			}
			old := test.old
			if old != "" {
				old = manifest(group, old)
			}
			errs := schema.validate(t, manifest(group, test.spec), old)
			if test.want == "" {
				if len(errs) > 0 {
					t.Fatalf("refused: %v", errs.ToAggregate())
				}
				return
			}
			if len(errs) == 0 || !strings.Contains(errs.ToAggregate().Error(), test.want) {
				t.Fatalf("got %v, want an error with %q", errs.ToAggregate(), test.want)
			}
		})
	}
}
