package controller

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
	"github.com/chunkdb/chunkdb-kubernetes/internal/server"
)

// Servers is the access to the servers of one group.
type Servers interface {
	// ReadAll asks all members at once.
	ReadAll(ctx context.Context, targets []server.Target) map[string]server.Reading
	// HasUsers asks the leader whether the users of the operator exist.
	HasUsers(ctx context.Context, leader server.Target) (bool, error)
	// Certificate is what a member shows to a new connection, also if it is not valid.
	Certificate(ctx context.Context, member server.Target) (*x509.Certificate, error)
	// CreateUsers makes them on the leader.
	CreateUsers(ctx context.Context, leader server.Reading, passwords server.Passwords) server.Result
	// ReloadTLS makes a member read its certificate again.
	ReloadTLS(ctx context.Context, member server.Reading) server.Result
	// Change runs a step of the planner on the leader of the reading that the planner decided with.
	Change(ctx context.Context, leader server.Reading, step plan.Step) server.Result
}

// Connect makes the access with one login and one CA.
func Connect(config server.Config) (Servers, error) {
	client, err := server.New(config)
	if err != nil {
		return nil, err
	}
	return servers{client}, nil
}

type servers struct{ *server.Client }

func (s servers) Change(ctx context.Context, leader server.Reading, step plan.Step) server.Result {
	change, err := leader.Change(step)
	if err != nil {
		return server.Result{Outcome: server.Refused, Reason: server.ReasonNotSent, Text: err.Error()}
	}
	return s.Apply(ctx, change)
}

// memory is what the controller remembers about one group between two turns. Nothing depends on it: without it the
// operator only asks some things again, and starts some periods anew. One worker at a time uses it.
type memory struct {
	turn sync.Mutex
	uid  types.UID
	// epoch is the number of corrections of the clock that the notes of time in here know.
	epoch int64

	servers  Servers
	shared   *shared
	sharedAt time.Time
	// certificateAt is when the operator last looked for a new certificate in the Secret.
	certificateAt time.Time
	users         bool
	stale         int // turns in a row that ended because something changed
	refusal       plan.Refusal
	moves         map[types.UID]move
	failures      map[string]*failed
	// none has the kinds of other operators of which no object is left, because the spec wants none.
	none map[schema.GroupVersionKind]bool
	// signs are what the operator saw of the pods over time.
	signs map[types.UID]signs
	shown map[types.UID]shown
	// waits has the pods whose volume has to be mounted anew after it has grown, and since when.
	waits map[types.UID]time.Time
	// sizes has the claims that did not get their new size.
	sizes map[types.UID]refusedSize
	// last is the step before, and repeats how often it came in a row.
	last    string
	repeats int
	// written holds the last form of each object that the operator wrote, so that a cluster that changes every write
	// does not make the operator write for ever.
	written map[string]writing
	// told is the last thing that an event said for each kind of event.
	told map[string]string
}

// failed is a step that did not work. Its next try waits longer each time, while the operator goes on looking.
type failed struct {
	stop  *problem
	count int
	until time.Time
}

type move struct {
	mark string
	at   time.Time
}

// restart forgets everything with a time in it. After a correction of the clock the old times mean nothing.
func (m *memory) restart(epoch int64) {
	if m.epoch == epoch {
		return
	}
	fresh := newMemory(m.uid)
	m.epoch, m.sharedAt, m.certificateAt = epoch, time.Time{}, time.Time{}
	m.moves, m.signs, m.shown, m.failures, m.written, m.waits = fresh.moves, fresh.signs, fresh.shown, fresh.failures, fresh.written, fresh.waits
}

// signs of one pod, by the clock of the operator.
type signs struct {
	silent   time.Time // since when its server gives no answer
	word     string    // what the kubelet says about the container of the server
	wrote    time.Time // when the operator last saw this change
	deleting time.Time // since when it is being deleted
	full     time.Time // when a silent server last got the whole time for an answer
}

// refusedSize is the answer of the API server to a claim that should grow.
type refusedSize struct {
	size  int64
	at    time.Time
	why   string
	never bool // the storage cannot do it
}

// shown is the certificate that a server showed last.
type shown struct {
	raw          string // the one in the Secret, once the server shows it
	since, asked time.Time
}

type writing struct {
	hash string
	at   time.Time
}

func newMemory(uid types.UID) *memory {
	return &memory{uid: uid, moves: map[types.UID]move{}, failures: map[string]*failed{}, written: map[string]writing{}, told: map[string]string{},
		none: map[schema.GroupVersionKind]bool{}, signs: map[types.UID]signs{}, shown: map[types.UID]shown{},
		waits: map[types.UID]time.Time{}, sizes: map[types.UID]refusedSize{}}
}

// progress is the last time when the operator saw a pod or its server move. A server that copies the directory of the
// leader tells by itself since when nothing came, also over failed tries and for an operator that has just started.
//
// The time is never before the server fell silent. A server that had nothing to do stands still since then, not longer.
func (m *memory) progress(pod *corev1.Pod, r server.Reading, copied *chunkdb.ReplicationCopy, silent, now time.Time) time.Time {
	at := m.moved(pod, r, copied, now)
	if silent.After(at) {
		return silent
	}
	return at
}

func (m *memory) moved(pod *corev1.Pod, r server.Reading, copied *chunkdb.ReplicationCopy, now time.Time) time.Time {
	if copied != nil {
		at := now.Add(-copied.Idle).Truncate(time.Second)
		if (copied.State == "preparing" || copied.State == "installing") && copied.Idle < quietCopy && r.Server != nil {
			at = now // The leader or the member works, and nobody can see how far it is. The member itself says so.
		}
		m.moves[pod.UID] = move{"copy", at}
		return at
	}
	mark := string(pod.Status.Phase)
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == objects.ServerContainer {
			mark += fmt.Sprint(status.ContainerID, status.RestartCount, status.State.Running != nil)
		}
	}
	if s := r.Server; s != nil {
		mark += fmt.Sprint(s.State, s.Reason, r.Role, r.Applied)
	}
	last, known := m.moves[pod.UID]
	if !known || last.mark != mark && r.Err == nil {
		last = move{mark, now}
		m.moves[pod.UID] = last
	}
	return last.at
}

// quietCopy is how long the leader may prepare its own copy, or a member may switch to a new one, before the operator
// calls it a standstill. Both take a time that depends on the size of the data and show no progress.
const quietCopy = 4 * time.Hour

// copyText says how far a copy is. The share has steps of ten percent, or the status would change at each look.
func copyText(c *chunkdb.ReplicationCopy) string {
	if c == nil {
		return ""
	}
	text := ""
	switch c.State {
	case "preparing":
		text = "the leader prepares it"
	case "installing":
		text = "all of it is here, and the server switches to it"
	case "waiting":
		text = "it waits for the next try"
	default:
		text = "it has begun"
		if c.TotalBytes != nil && *c.TotalBytes > 0 {
			text = fmt.Sprintf("about %d%% is here", min(c.Bytes, *c.TotalBytes)*10 / *c.TotalBytes * 10)
		}
	}
	if c.FailedTries > 0 {
		text += fmt.Sprintf(", after %d failed tries; the log of the server has the cause", c.FailedTries)
	}
	return text
}

func (m *memory) forget(present map[types.UID]bool) {
	maps.DeleteFunc(m.moves, func(uid types.UID, _ move) bool { return !present[uid] })
	maps.DeleteFunc(m.signs, func(uid types.UID, _ signs) bool { return !present[uid] })
	maps.DeleteFunc(m.shown, func(uid types.UID, _ shown) bool { return !present[uid] })
	maps.DeleteFunc(m.waits, func(uid types.UID, _ time.Time) bool { return !present[uid] })
	maps.DeleteFunc(m.sizes, func(uid types.UID, _ refusedSize) bool { return !present[uid] })
}

// watch notes whether a pod answers and whether it is being deleted.
func (m *memory) watch(pod *corev1.Pod, answered bool, now time.Time) signs {
	s := m.signs[pod.UID]
	switch {
	case answered:
		s.silent, s.full = time.Time{}, time.Time{}
	case s.silent.IsZero():
		s.silent = now
	}
	if word := wordOf(pod); s.word != word {
		if s.word != "" {
			s.wrote = now
		}
		s.word = word
	}
	if s.deleting.IsZero() && !pod.DeletionTimestamp.IsZero() {
		s.deleting = now
	}
	m.signs[pod.UID] = s
	return s
}

// wordOf is what a kubelet says about the container of the server. It changes with each start and each end.
func wordOf(pod *corev1.Pod) string {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != objects.ServerContainer {
			continue
		}
		reason := ""
		if status.State.Waiting != nil {
			reason = status.State.Waiting.Reason
		}
		return fmt.Sprint(status.ContainerID, " ", status.RestartCount, " ", status.State.Running != nil, " ", reason)
	}
	return "none"
}

const (
	// shortLimit is the time for a member that did not answer the last time. A lost node would otherwise take the whole
	// time of a read at each look, and a few of them would keep all workers busy.
	shortLimit = 300 * time.Millisecond
	// fullEvery is how often such a member gets the whole time all the same.
	fullEvery = 30 * time.Second
)

// limit is the time that a member gets for its answer. Zero is the usual one, which each look before a grave step gives.
func (m *memory) limit(pod *corev1.Pod, grave bool, now time.Time) time.Duration {
	s := m.signs[pod.UID]
	if s.silent.IsZero() || grave {
		return 0
	}
	if now.Sub(s.full) >= fullEvery {
		s.full = now
		m.signs[pod.UID] = s
		return 0
	}
	return shortLimit
}

// again is true if the same step came many times in a row although each one was done. Something undoes it then, and the
// operator takes its time.
func (m *memory) again(what string) bool {
	if m.last != what {
		m.last, m.repeats = what, 0
	}
	m.repeats++
	return m.repeats > patience
}

// doubt makes the next look read the Secrets again if a server does not accept what the operator knows.
// It does so at most every ten seconds.
func (m *memory) doubt(readings map[string]server.Reading, now time.Time) {
	if now.Sub(m.sharedAt) < 10*time.Second {
		return
	}
	for _, r := range readings {
		if r.Err != nil && (r.Err.Failure == server.Denied || r.Err.Failure == server.BadCertificate) {
			m.sharedAt = time.Time{}
		}
	}
}

// attempt runs something whose failure costs a request each time. After a refusal it does not run again for a while and
// gives the same problem meanwhile. What only waits for something else runs at every turn.
func (m *memory) attempt(what string, now time.Time, run func() error) error {
	maps.DeleteFunc(m.failures, func(_ string, f *failed) bool { return now.Sub(f.until) > 10*longest })
	last := m.failures[what]
	if last != nil && now.Before(last.until) {
		return last.stop
	}
	err := run()
	var stop *problem
	if !errors.As(err, &stop) || !stop.refused {
		if err == nil {
			delete(m.failures, what)
		}
		return err
	}
	count := 0
	if last != nil {
		count = last.count + 1
	}
	m.failures[what] = &failed{stop, count, now.Add(min(period<<min(count, 10), longest))}
	return stop
}
