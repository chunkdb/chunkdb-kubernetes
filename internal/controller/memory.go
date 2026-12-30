package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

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
	// CreateUsers makes them on the leader.
	CreateUsers(ctx context.Context, leader server.Reading, passwords server.Passwords) server.Result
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

	servers  Servers
	shared   *shared
	sharedAt time.Time
	users    bool
	stale    int // turns in a row that ended because something changed
	refusal  plan.Refusal
	moves    map[types.UID]move
	failures map[string]*failed
	// noMonitor is true once no PodMonitor is left of a group that wants none.
	noMonitor bool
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

type writing struct {
	hash string
	at   time.Time
}

func newMemory(uid types.UID) *memory {
	return &memory{uid: uid, moves: map[types.UID]move{}, failures: map[string]*failed{}, written: map[string]writing{}, told: map[string]string{}}
}

// progress is the last time when the operator saw a pod or its server move.
func (m *memory) progress(pod *corev1.Pod, r server.Reading, now time.Time) time.Time {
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

func (m *memory) forget(present map[types.UID]bool) {
	for uid := range m.moves {
		if !present[uid] {
			delete(m.moves, uid)
		}
	}
}

// doubt makes the next look read the Secrets again if a server does not accept what the operator knows.
func (m *memory) doubt(readings map[string]server.Reading) {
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
