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

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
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
	waiting := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
	const yes, no = corev1.ConditionTrue, corev1.ConditionFalse
	pod := func(ready, containers corev1.ConditionStatus, state corev1.ContainerState, edit ...func(*corev1.Pod)) *corev1.Pod {
		p := &corev1.Pod{
			Spec: corev1.PodSpec{NodeName: "a"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning,
				Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}, {Type: corev1.ContainersReady, Status: containers}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: "exporter", State: running}, {Name: objects.ServerContainer, State: state}}}}
		for _, e := range edit {
			e(p)
		}
		return p
	}
	deleted := func(p *corev1.Pod) {
		grace := int64(120)
		p.DeletionTimestamp, p.DeletionGracePeriodSeconds = &metav1.Time{Time: now}, &grace
	}
	ago := func(silent, deleting time.Duration) signs {
		s := signs{}
		if silent > 0 {
			s.silent = now.Add(-silent)
		}
		if deleting > 0 {
			s.deleting = now.Add(-deleting)
		}
		return s
	}
	for name, test := range map[string]struct {
		pod  *corev1.Pod
		seen signs
		want plan.Process
		node nodeWord
	}{
		"runs":                    {pod(yes, yes, running), signs{}, plan.ProcessRunning, nodeWord{}},
		"starts":                  {pod(no, no, running), ago(time.Hour, 0), plan.ProcessRunning, nodeWord{}},
		"has just crashed":        {pod(no, no, waiting), ago(time.Minute, 0), plan.ProcessRunning, nodeWord{}},
		"crashes again and again": {pod(no, no, waiting), signs{silent: now.Add(-time.Hour), wrote: now.Add(-5 * time.Minute)}, plan.ProcessStopped, nodeWord{}},
		"crashed, and the kubelet says nothing any more": {pod(no, no, waiting), signs{silent: now.Add(-time.Hour), wrote: now.Add(-7 * time.Minute)}, plan.ProcessRunning, nodeWord{}},
		"the last word is from before the silence":       {pod(no, no, waiting), signs{silent: now.Add(-time.Minute), wrote: now.Add(-2 * time.Minute)}, plan.ProcessRunning, nodeWord{}},
		"crashed, and the node reports":                  {pod(no, no, waiting), signs{}, plan.ProcessStopped, nodeWord{known: true, reports: true}},
		"crashed, and the node is lost":                  {pod(no, no, waiting), signs{}, plan.ProcessUnknown, nodeWord{known: true}},
		"a long stop, and the node reports":              {pod(no, no, running, deleted), ago(0, time.Hour), plan.ProcessRunning, nodeWord{known: true, reports: true}},
		"has no node":                                    {pod(no, no, waiting, func(p *corev1.Pod) { p.Spec.NodeName = "" }), ago(time.Second, 0), plan.ProcessStopped, nodeWord{}},
		"has ended":                                      {pod(no, no, waiting, func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }), ago(time.Second, 0), plan.ProcessStopped, nodeWord{}},
		"was ready, the node is lost":                    {pod(no, yes, running), ago(time.Minute, 0), plan.ProcessUnknown, nodeWord{}},
		"stops":                                          {pod(yes, yes, running, deleted), ago(0, 2*time.Minute), plan.ProcessRunning, nodeWord{}},
		"nobody confirms the stop":                       {pod(no, no, running, deleted), ago(0, 4*time.Minute), plan.ProcessUnknown, nodeWord{}},
		"evicted from a node that is lost": {pod(no, no, waiting, deleted, func(p *corev1.Pod) {
			p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: corev1.DisruptionTarget, Status: yes, Reason: "DeletionByTaintManager"})
		}), ago(6*time.Minute, time.Second), plan.ProcessUnknown, nodeWord{}},
	} {
		if got := processOf(test.pod, test.node, test.seen, now); got != test.want {
			t.Errorf("%s: %q, want %q", name, got, test.want)
		}
	}
}

func TestClock(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	c := ClockOf(func() time.Time { return now })
	for off, want := range map[time.Duration]time.Duration{0: 0, 5 * time.Minute: 0, -5 * time.Minute: 0, 6 * time.Minute: 6 * time.Minute, -time.Hour: -time.Hour} {
		if c.compare(now.Add(-off)); c.Off() != want {
			t.Errorf("off by %s: %s, want %s", off, c.Off(), want)
		}
	}
	// A wall clock that somebody corrects heals the clock. One that jumps does not touch it.
	c.wall = func() time.Time { return now.Add(-time.Hour) }
	c.compare(now.Add(-time.Hour))
	if c.Off() != 0 || now.Add(-time.Hour).Sub(c.Now()).Abs() > time.Minute {
		t.Errorf("the clock stays at %s, off by %s", c.Now(), c.Off())
	}
	c.wall = func() time.Time { return now.Add(24 * time.Hour) }
	before := c.Now()
	c.compare(before)
	if c.Now().Sub(before).Abs() > time.Minute {
		t.Errorf("the clock jumps to %s", c.Now())
	}
}

// The word of a kubelet counts from its first change, not from the first look.
func TestWordOfTheKubelet(t *testing.T) {
	m, now, pod := newMemory("a"), time.Now(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "p"}}
	say := func(restarts int32) {
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: objects.ServerContainer, RestartCount: restarts,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}}
	}
	say(1)
	if s := m.watch(pod, false, now); !s.wrote.IsZero() {
		t.Error("the first look is no change")
	}
	if s := m.watch(pod, false, now.Add(time.Minute)); !s.wrote.IsZero() {
		t.Error("the same word is no change")
	}
	say(2)
	if s := m.watch(pod, false, now.Add(2*time.Minute)); !s.wrote.Equal(now.Add(2 * time.Minute)) {
		t.Errorf("a restart is a change: %s", s.wrote)
	}
}

// After a correction of the clock the operator remembers no time from before.
func TestCorrectedClockForgets(t *testing.T) {
	m, now, pod := newMemory("a"), time.Now(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "p"}}
	m.watch(pod, false, now)
	m.progress(pod, server.Reading{}, nil, time.Time{}, now)
	m.sharedAt, m.users = now, true
	if m.restart(0); len(m.signs) != 1 || len(m.moves) != 1 {
		t.Error("nothing was corrected")
	}
	if m.restart(1); len(m.signs) != 0 || len(m.moves) != 0 || !m.sharedAt.IsZero() || !m.users {
		t.Errorf("%+v", m)
	}
	c := ClockOf(func() time.Time { return now })
	c.wall = func() time.Time { return now.Add(-time.Hour) }
	if c.compare(now); c.corrected.Load() != 0 {
		t.Error("a right clock was corrected")
	}
	if c.compare(now.Add(-time.Hour)); c.corrected.Load() != 1 {
		t.Error("the correction does not count")
	}
}

func TestLimitForSilentMembers(t *testing.T) {
	m, now, pod := newMemory("a"), time.Now(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "p"}}
	if m.limit(pod, false, now) != 0 {
		t.Error("a new pod gets less time")
	}
	m.watch(pod, false, now)
	full := 0
	for n := range 60 { // two minutes
		if m.limit(pod, false, now.Add(time.Duration(n)*period)) == 0 {
			full++
		}
	}
	if full != 4 {
		t.Errorf("a silent member got the whole time %d times in two minutes", full)
	}
	if m.limit(pod, true, now) != 0 {
		t.Error("the look before a grave step gives less time")
	}
	m.watch(pod, true, now)
	if m.limit(pod, false, now) != 0 {
		t.Error("a member that answered gets less time")
	}
}

func TestBundles(t *testing.T) {
	var ca [3]pair
	for i := range ca {
		var err error
		if ca[i], err = newAuthority(rand.Reader, time.Now(), "world"); err != nil {
			t.Fatal(err)
		}
	}
	both := join(ca[0].certificate, ca[1].certificate)
	switch {
	case !covers(both, ca[0].certificate) || !covers(both, ca[1].certificate) || covers(both, ca[2].certificate):
		t.Error("the joined bundle has other certificates")
	case covers(ca[0].certificate, both) || covers(both, nil):
		t.Error("covers is too generous")
	case string(join(both, ca[0].certificate)) != string(both):
		t.Error("a certificate is in the bundle twice")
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

// A step that is done again and again has no effect that lasts, so its turns get a pause.
func TestRepeatedSteps(t *testing.T) {
	m := newMemory("a")
	for n := range 2 * patience {
		if m.again("SetBudget") != (n >= patience) {
			t.Fatalf("the pause begins after %d steps", n)
		}
	}
	if m.again("CreateUsers") || m.again("SetBudget") {
		t.Error("another step gets the pause too")
	}
}

func TestProgressOfACopy(t *testing.T) {
	total := uint64(1000)
	now, pod := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "p"}}
	for _, test := range []struct {
		copy chunkdb.ReplicationCopy
		ago  time.Duration
		text string
	}{
		{chunkdb.ReplicationCopy{State: "copying", Bytes: 459, TotalBytes: &total, Idle: 3 * time.Second}, 3 * time.Second, "about 40% is here"},
		{chunkdb.ReplicationCopy{State: "waiting", FailedTries: 3, Idle: time.Hour}, time.Hour, "after 3 failed tries"},
		{chunkdb.ReplicationCopy{State: "preparing", Idle: time.Hour}, 0, "the leader prepares it"},
		{chunkdb.ReplicationCopy{State: "preparing", Idle: 5 * time.Hour}, 5 * time.Hour, "the leader prepares it"},
		{chunkdb.ReplicationCopy{State: "something new", Idle: time.Minute}, time.Minute, "it has begun"},
	} {
		// An operator that has just started knows it too.
		if got := newMemory("a").progress(pod, server.Reading{Server: &plan.Server{}}, &test.copy, time.Time{}, now); !got.Equal(now.Add(-test.ago)) {
			t.Errorf("%+v: moved at %s", test.copy, got)
		}
		if got := copyText(&test.copy); !strings.Contains(got, test.text) {
			t.Errorf("%+v: %q", test.copy, got)
		}
	}
	if copyText(nil) != "" {
		t.Error("no copy has a text")
	}
}

// A member that had nothing to do for hours stands still only since it fell silent. The word of the leader that a member
// installs its copy counts only while the member answers.
func TestStandstillBeginsWithTheSilence(t *testing.T) {
	m, begin, pod := newMemory("a"), time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "p"}}
	silent := server.Reading{Err: &server.Error{Member: "a"}}
	m.progress(pod, server.Reading{}, nil, time.Time{}, begin)
	later := begin.Add(3 * time.Hour)
	if got := m.progress(pod, silent, nil, later.Add(-time.Minute), later); !got.Equal(later.Add(-time.Minute)) {
		t.Errorf("an idle member stands still since %s", got)
	}
	installing := &chunkdb.ReplicationCopy{State: "installing", Idle: time.Hour}
	if got := m.progress(pod, silent, installing, begin, later); !got.Equal(later.Add(-time.Hour)) {
		t.Errorf("a member that is gone moved at %s", got)
	}
	m.progress(pod, server.Reading{Server: &plan.Server{}}, installing, time.Time{}, later)
	if got := m.progress(pod, silent, nil, begin, later.Add(time.Minute)); got.Before(later) {
		t.Errorf("the end of the copy is forgotten: %s", got)
	}
}
