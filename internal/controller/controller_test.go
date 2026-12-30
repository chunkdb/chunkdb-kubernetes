package controller

import (
	"crypto/rand"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// The test of the whole controller is in internal/plan/controller_test.go, because it needs the simulated group there.

// fill gives every field of a value something, so that a new field of the record fails the test until the status has it.
func fill(v reflect.Value, n *int) {
	*n++
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fill(v.Elem(), n)
	case reflect.Struct:
		if v.Type() == reflect.TypeFor[time.Time]() {
			v.Set(reflect.ValueOf(time.Unix(int64(1_800_000_000+*n), 0).UTC()))
			return
		}
		for i := range v.NumField() {
			fill(v.Field(i), n)
		}
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		for _, key := range []string{"world-9", "world-10"} {
			value := reflect.New(v.Type().Elem()).Elem()
			fill(value, n)
			v.SetMapIndex(reflect.ValueOf(key), value)
		}
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fill(v.Index(0), n)
	case reflect.String:
		v.SetString("text" + strings.Repeat("x", *n))
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int:
		v.SetInt(int64(*n))
	case reflect.Uint64:
		v.SetUint(uint64(*n))
	default:
		panic(v.Kind().String())
	}
}

func TestRecordSurvivesTheStatus(t *testing.T) {
	var full plan.Record
	n := 0
	fill(reflect.ValueOf(&full).Elem(), &n)
	for name, want := range map[string]plan.Record{"full": full, "empty": {}} {
		var status, read v1beta1.ChunkdbGroupStatus
		note(&status, want)
		data, err := json.Marshal(status)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &read); err != nil {
			t.Fatal(err)
		}
		if got := recordOf(read); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: read\n%+v\nwant\n%+v", name, got, want)
		}
	}
	var status v1beta1.ChunkdbGroupStatus
	if note(&status, full); status.Members[0].Name != "world-9" {
		t.Error("world-10 comes before world-9")
	}
}

func TestCertificate(t *testing.T) {
	now := time.Now()
	names := []string{"*.world-members.maps.svc", "world.maps.svc"}
	authority, err := newAuthority(rand.Reader, now, "world")
	if err != nil {
		t.Fatal(err)
	}
	own, err := newCertificate(rand.Reader, now, authority, names)
	if err != nil {
		t.Fatal(err)
	}
	other, err := newAuthority(rand.Reader, now, "world")
	if err != nil {
		t.Fatal(err)
	}
	member := []string{"world-3-0.world-members.maps.svc"}
	for name, test := range map[string]struct {
		pair   pair
		bundle []byte
		names  []string
		now    time.Time
		want   string
	}{
		"valid":         {own, authority.certificate, member, now, ""},
		"two CAs":       {own, append(append([]byte{}, other.certificate...), authority.certificate...), member, now, ""},
		"slow clock":    {own, authority.certificate, member, now.Add(-30 * time.Minute), ""},
		"ended":         {own, authority.certificate, member, now.Add(91 * 24 * time.Hour), "ended on"},
		"not yet":       {own, authority.certificate, member, now.Add(-2 * time.Hour), "begins on"},
		"other CA":      {own, other.certificate, member, now, "do not verify"},
		"other name":    {own, authority.certificate, []string{"db.example.com"}, now, "does not have the name"},
		"no CA":         {own, nil, member, now, "ca.crt holds no certificate"},
		"key of the CA": {pair{own.certificate, authority.key}, authority.certificate, member, now, "no certificate with its key"},
	} {
		ends, err := checkCertificate(test.pair, test.bundle, test.names, test.now)
		if test.want == "" && (err != nil || ends.Before(now.Add(89*24*time.Hour))) || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
			t.Errorf("%s: %v until %s, want %q", name, err, ends, test.want)
		}
	}
	if _, err := newCertificate(rand.Reader, now, pair{authority.certificate, other.key}, names); err == nil {
		t.Error("a CA with the key of another one signs")
	}
}

func TestProcess(t *testing.T) {
	now := time.Now()
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	pod := func(ready, containers corev1.ConditionStatus, state corev1.ContainerState, edit ...func(*corev1.Pod)) *corev1.Pod {
		p := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning,
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}, {Type: corev1.ContainersReady, Status: containers}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "exporter", State: running}, {Name: objects.ServerContainer, State: state}}}}
		for _, e := range edit {
			e(p)
		}
		return p
	}
	deleted := func(ago time.Duration) func(*corev1.Pod) {
		return func(p *corev1.Pod) { p.DeletionTimestamp = &metav1.Time{Time: now.Add(-ago)} }
	}
	const yes, no = corev1.ConditionTrue, corev1.ConditionFalse
	for name, test := range map[string]struct {
		pod  *corev1.Pod
		want plan.Process
	}{
		"runs":                 {pod(yes, yes, running), plan.ProcessRunning},
		"starts":               {pod(no, no, running), plan.ProcessRunning},
		"crashed":              {pod(no, no, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}), plan.ProcessStopped},
		"no container yet":     {&corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}, plan.ProcessStopped},
		"node does not report": {pod(no, yes, running), plan.ProcessUnknown},
		"stops":                {pod(yes, yes, running, deleted(-time.Minute)), plan.ProcessRunning},
		"stop never confirmed": {pod(no, no, running, deleted(2*time.Minute)), plan.ProcessUnknown},
		"evicted from a lost node": {pod(no, no, corev1.ContainerState{}, deleted(-time.Minute), func(p *corev1.Pod) {
			p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.DisruptionTarget, Status: yes, Reason: "DeletionByTaintManager"})
		}), plan.ProcessUnknown},
	} {
		if got := processOf(test.pod, now); got != test.want {
			t.Errorf("%s: %v, want %v", name, got, test.want)
		}
	}
}

func TestReadySince(t *testing.T) {
	at := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	pod := &corev1.Pod{}
	if got := readySince(pod); !got.IsZero() {
		t.Errorf("a pod that never was ready: %s", got)
	}
	pod.Annotations = map[string]string{objects.ReadySinceAnnotation: at.Format(time.RFC3339)}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(at.Add(time.Hour))}}
	if got := readySince(pod); !got.Equal(at) {
		t.Errorf("a pod that is not ready any more: %s, want %s", got, at)
	}
	pod.Status.Conditions[0].Status = corev1.ConditionTrue
	if got := readySince(pod); !got.Equal(at.Add(time.Hour)) {
		t.Errorf("a pod that is ready again: %s", got)
	}
}

func TestImageRelease(t *testing.T) {
	for image, want := range map[string]string{
		"ghcr.io/chunkdb/chunkdb:2.1.3": "2.1.3", "example:5000/chunkdb:v2.0.0": "2.0.0", "example:5000/chunkdb": "",
		"example/chunkdb:latest": "", "example/chunkdb@sha256:abc": "", "example/chunkdb:2.0.1@sha256:abc": "2.0.1",
	} {
		if got := releaseText(imageRelease(image)); got != want {
			t.Errorf("%s: %q, want %q", image, got, want)
		}
	}
}
