package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup/backuptest"
	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

var start = time.Date(2026, 12, 30, 3, 0, 0, 0, time.UTC)

var errStore = errors.New("the store failed")

// fakeStore keeps objects in memory. before and after can fail an operation, or do something else at that moment.
// An error of after is an answer that was lost: the operation has happened.
type fakeStore struct {
	now           time.Time
	objects       map[string]store.Object
	data          map[string][]byte
	uploads       map[string]store.Object
	before, after func(operation, key string) error
}

func newStore() *fakeStore {
	return &fakeStore{now: start, objects: map[string]store.Object{}, data: map[string][]byte{}, uploads: map[string]store.Object{}}
}

func (s *fakeStore) step(ctx context.Context, operation, key string, act func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.before != nil {
		if err := s.before(operation, key); err != nil {
			return err
		}
	}
	if err := act(); err != nil {
		return err
	}
	if s.after != nil {
		return s.after(operation, key)
	}
	return nil
}

func (s *fakeStore) add(key string, data []byte, modified time.Time) {
	s.objects[key] = store.Object{Key: key, Size: int64(len(data)), Modified: modified}
	s.data[key] = data
}

func (s *fakeStore) Put(ctx context.Context, key string, body store.Body, size int64) error {
	return s.step(ctx, "put", key, func() error {
		data, err := io.ReadAll(body)
		if err != nil || int64(len(data)) != size {
			return fmt.Errorf("%d bytes instead of %d, %w", len(data), size, err)
		}
		if _, exists := s.objects[key]; exists {
			return fmt.Errorf("%s is written twice", key)
		}
		s.add(key, data, s.now)
		return nil
	})
}

func (s *fakeStore) Stat(ctx context.Context, key string) (object store.Object, err error) {
	err = s.step(ctx, "stat", key, func() error {
		found, exists := s.objects[key]
		if object = found; !exists {
			return store.ErrNotFound
		}
		return nil
	})
	return object, err
}

func (s *fakeStore) Get(ctx context.Context, key string, _ int64) (data []byte, err error) {
	err = s.step(ctx, "get", key, func() error {
		found, exists := s.data[key]
		if data = found; !exists {
			return store.ErrNotFound
		}
		return nil
	})
	return data, err
}

func (s *fakeStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	data, err := s.Get(ctx, key, 0)
	return io.NopCloser(bytes.NewReader(data)), err
}

func (s *fakeStore) list(ctx context.Context, operation, prefix string, from map[string]store.Object) (objects []store.Object, err error) {
	err = s.step(ctx, operation, prefix, func() error {
		for _, key := range slices.Sorted(maps.Keys(from)) {
			if strings.HasPrefix(key, prefix) {
				objects = append(objects, from[key])
			}
		}
		return nil
	})
	return objects, err
}

func (s *fakeStore) List(ctx context.Context, prefix string) ([]store.Object, error) {
	return s.list(ctx, "list", prefix, s.objects)
}

func (s *fakeStore) Unfinished(ctx context.Context, prefix string) ([]store.Object, error) {
	return s.list(ctx, "list uploads", prefix, s.uploads)
}

func (s *fakeStore) Delete(ctx context.Context, key string) error {
	return s.step(ctx, "delete", key, func() error {
		delete(s.objects, key)
		delete(s.data, key)
		return nil
	})
}

func (s *fakeStore) Discard(ctx context.Context, key string) error {
	return s.step(ctx, "discard", key, func() error {
		delete(s.uploads, key)
		return nil
	})
}

func (s *fakeStore) keys() []string { return slices.Sorted(maps.Keys(s.objects)) }

// complete returns the names of all complete backups, as a restore would find them.
func (s *fakeStore) complete(t *testing.T) []string {
	t.Helper()
	s.before, s.after = nil, nil
	var names []string
	for _, key := range s.keys() {
		name, ok := strings.CutSuffix(key, recordEnding)
		if !ok {
			continue
		}
		record, err := Load(t.Context(), s, name)
		if errors.Is(err, ErrIncomplete) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(s.data[record.DataKey()])
		if hex.EncodeToString(digest[:]) != record.SHA256 {
			t.Errorf("%s has other data than its record says", name)
		}
		names = append(names, name)
	}
	return names
}

// bench is a server, a tool and a store, all of them well.
type bench struct {
	*Job
	store    *fakeStore
	stream   []byte
	streamed Streamed
	checked  Checked
	log      strings.Builder
}

func newBench(t *testing.T) *bench {
	t.Helper()
	b := &bench{store: newStore(), stream: backuptest.Stream(directory, "world")}
	b.streamed = Streamed{Tables: backuptest.Tables, Files: backuptest.Files, Bytes: backuptest.Bytes}
	b.checked = Checked{Tables: backuptest.Tables, Files: backuptest.Files, Bytes: backuptest.Bytes, CreatedAt: start}
	b.Job = &Job{
		Stream: func(_ context.Context, _ string, w io.Writer) (Streamed, error) {
			_, err := w.Write(b.stream)
			return b.streamed, err
		},
		Check: func(_ context.Context, file, _ string) (Checked, error) {
			data, err := os.ReadFile(file)
			if err != nil || !bytes.Equal(data, b.stream) {
				return Checked{}, errors.Join(errors.New("another file"), err)
			}
			return b.checked, nil
		},
		Store: b.store, Retention: Retention{Keep: 1}, Staging: t.TempDir(), Timeout: time.Hour,
		Now: func() time.Time { return b.store.now },
		Log: func(format string, args ...any) { fmt.Fprintf(&b.log, format+"\n", args...) },
	}
	return b
}

// at sets the clocks of the server, the store and the job.
func (b *bench) at(moment time.Time) { b.store.now, b.checked.CreatedAt = moment, moment }

// inGroup makes the server a member of a group whose log is at index.
func (b *bench) inGroup(index uint64) {
	b.streamed.GroupID, b.checked.GroupID, b.checked.Term, b.checked.Index = groupID, groupID, 4, index
}

func (b *bench) run(t *testing.T) Record {
	t.Helper()
	record, err := b.Run(t.Context())
	if err != nil {
		t.Fatalf("%v\n%s", err, b.log.String())
	}
	return record
}

func (b *bench) wantComplete(t *testing.T, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := b.store.complete(t); !slices.Equal(got, want) {
		t.Errorf("complete backups:\n%s\nwant:\n%s\nlog:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"), b.log.String())
	}
}

func TestRun(t *testing.T) {
	b := newBench(t)
	record := b.run(t)
	if !strings.HasPrefix(record.Name, "server-"+directory+"/20261230T030000Z-") || record.Origin != (Origin{Kind: KindServer, ID: directory}) ||
		record.SizeBytes != int64(len(b.stream)) || !record.CreatedAt.Equal(start) || record.Tables != 1 {
		t.Errorf("%+v", record)
	}
	b.wantComplete(t, record.Name)
	if want := []string{record.Name + ".ckst", record.Name + ".json"}; !slices.Equal(b.store.keys(), want) {
		t.Errorf("objects: %q", b.store.keys())
	}
	if left, _ := os.ReadDir(b.Staging); len(left) != 0 {
		t.Errorf("the staging directory still has %v", left)
	}
}

func TestRunOnAMember(t *testing.T) {
	b := newBench(t)
	b.inGroup(18211)
	record := b.run(t)
	if !strings.HasPrefix(record.Name, "group-"+groupID+"/20261230T030000Z-t4-i18211-") || record.Origin != (Origin{KindGroup, groupID, 4, 18211}) {
		t.Errorf("%+v", record)
	}
	b.wantComplete(t, record.Name)
}

// A standalone server that was restored from a member keeps the line of that copy. Its backups are not backups of the group.
func TestRunOnAServerThatWasRestoredFromAMember(t *testing.T) {
	b := newBench(t)
	b.checked.GroupID, b.checked.Term, b.checked.Index = groupID, 4, 18211
	if record := b.run(t); record.Origin != (Origin{Kind: KindServer, ID: directory}) {
		t.Errorf("%+v", record)
	}
}

func TestNothingIsStoredBeforeTheCheck(t *testing.T) {
	for name, spoil := range map[string]func(b *bench){
		"stream interrupted": func(b *bench) {
			b.Stream = func(_ context.Context, _ string, w io.Writer) (Streamed, error) {
				_, _ = w.Write(b.stream[:10])
				return Streamed{}, io.ErrUnexpectedEOF
			}
		},
		"staging disk full": func(b *bench) {
			b.Stream = func(context.Context, string, io.Writer) (Streamed, error) { return Streamed{}, syscall.ENOSPC }
		},
		"no staging directory": func(b *bench) { b.Staging = filepath.Join(b.Staging, "missing") },
		"tool refuses": func(b *bench) {
			b.Check = func(context.Context, string, string) (Checked, error) { return Checked{}, errStore }
		},
		"fewer files":     func(b *bench) { b.checked.Files-- },
		"fewer bytes":     func(b *bench) { b.checked.Bytes-- },
		"another group":   func(b *bench) { b.inGroup(7); b.checked.GroupID = directory },
		"no origin":       func(b *bench) { b.inGroup(7); b.checked.GroupID = "" },
		"no directory ID": func(b *bench) { b.stream = []byte("CKST, but not really a stream") },
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			old := b.run(t)
			b.at(start.Add(24 * time.Hour))
			staging := b.Staging
			spoil(b)
			if record, err := b.Run(t.Context()); err == nil {
				t.Errorf("complete: %+v", record)
			}
			if len(b.store.keys()) != 2 {
				t.Errorf("objects: %q", b.store.keys())
			}
			b.wantComplete(t, old.Name)
			if left, _ := os.ReadDir(staging); len(left) != 0 {
				t.Errorf("the staging directory still has %v", left)
			}
		})
	}
}

// on fails an operation on objects with an ending.
func on(operation, ending string, err error) func(string, string) error {
	return func(o, key string) error {
		if o == operation && strings.HasSuffix(key, ending) {
			return err
		}
		return nil
	}
}

func TestStoreFails(t *testing.T) {
	const day = 24 * time.Hour
	type hook = func(operation, key string) error
	expired := func(from string) func(*bench) (hook, hook) {
		return func(*bench) (hook, hook) {
			gone := false
			return func(operation, key string) error {
				if gone = gone || operation == "put" && strings.HasSuffix(key, from); gone {
					return errors.New("ExpiredToken")
				}
				return nil
			}, nil
		}
	}
	for name, test := range map[string]struct {
		hooks    func(b *bench) (before, after hook)
		complete bool
		// left is the number of objects of the run that failed.
		left int
	}{
		"upload refused":        {hooks: func(*bench) (hook, hook) { return on("put", ".ckst", errStore), nil }},
		"answer to upload lost": {hooks: func(*bench) (hook, hook) { return nil, on("put", ".ckst", errStore) }, complete: true},
		"upload cut short": {hooks: func(b *bench) (hook, hook) {
			return nil, func(operation, key string) error {
				if operation == "put" && strings.HasSuffix(key, ".ckst") {
					b.store.add(key, b.store.data[key][:5], b.store.now)
				}
				return nil
			}
		}},
		"no answer about upload": {hooks: func(*bench) (hook, hook) { return on("stat", ".ckst", errStore), nil }},
		"record refused":         {hooks: func(*bench) (hook, hook) { return on("put", ".json", errStore), nil }, left: 1},
		"answer to record lost":  {hooks: func(*bench) (hook, hook) { return nil, on("put", ".json", errStore) }, complete: true},
		"record changed": {hooks: func(b *bench) (hook, hook) {
			return nil, func(operation, key string) error {
				if operation == "put" && strings.HasSuffix(key, ".json") {
					b.store.data[key] = bytes.Replace(b.store.data[key], []byte(`"tables": 1`), []byte(`"tables": 2`), 1)
				}
				return nil
			}
		}, left: 2},
		"expired before upload": {hooks: expired(".ckst")},
		"expired before record": {hooks: expired(".json"), left: 1},
		"store down":            {hooks: func(*bench) (hook, hook) { return func(string, string) error { return errStore }, nil }},
		"data not durable":      {hooks: func(*bench) (hook, hook) { return nil, on("put", ".ckst", store.ErrNotDurable) }},
		"record not durable":    {hooks: func(*bench) (hook, hook) { return nil, on("put", ".json", store.ErrNotDurable) }},
		"upload stays unfinished": {hooks: func(b *bench) (hook, hook) {
			return func(operation, key string) error {
				if operation != "put" || !strings.HasSuffix(key, ".ckst") {
					return nil
				}
				b.store.uploads[key] = store.Object{Key: key, Modified: b.store.now}
				return errStore
			}, nil
		}},
		"sweep refused": {hooks: func(*bench) (hook, hook) { return on("list uploads", "/", errStore), nil }, complete: true},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			old := b.run(t)
			b.at(start.Add(day))
			b.store.before, b.store.after = test.hooks(b)
			record, err := b.Run(t.Context())
			if test.complete {
				if err != nil {
					t.Fatal(err)
				}
				b.wantComplete(t, record.Name)
				return
			}
			if err == nil || errors.Is(err, ErrRetention) {
				t.Fatalf("%+v, %v", record, err)
			}
			if got := len(b.store.keys()) - 2; got != test.left {
				t.Errorf("%d objects of the failed run stay, want %d: %q", got, test.left, b.store.keys())
			}
			if len(b.store.uploads) != 0 {
				t.Errorf("uploads of the failed run stay: %v", b.store.uploads)
			}
			if !slices.Contains(b.store.complete(t), old.Name) {
				t.Error("the last good backup is gone")
			}
			// The next run, much later, leaves only its own backup.
			b.at(start.Add(3 * day))
			next := b.run(t)
			b.wantComplete(t, next.Name)
			if name != "record changed" && len(b.store.keys()) != 2 {
				t.Errorf("objects at the end: %q", b.store.keys())
			}
		})
	}
}

// A store that does not answer until the time is over, and a job that gets a signal, before and after the object is there.
func TestRunEndsDuringTheUpload(t *testing.T) {
	for _, ending := range []string{".ckst", ".json"} {
		for _, stored := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s stored %t", ending, stored), func(t *testing.T) {
				b := newBench(t)
				old := b.run(t)
				b.at(start.Add(24 * time.Hour))
				ctx, cancel := context.WithCancel(t.Context())
				hook := func(operation, key string) error {
					if operation != "put" || !strings.HasSuffix(key, ending) {
						return nil
					}
					cancel()
					return ctx.Err()
				}
				if stored {
					b.store.after = hook
				} else {
					b.store.before = hook
				}
				if _, err := b.Run(ctx); !errors.Is(err, context.Canceled) {
					t.Errorf("%v", err)
				}
				complete := b.store.complete(t)
				// With its record in the store the backup is whole, although the run could not confirm it.
				if want := map[bool]int{false: 1, true: 2}[stored && ending == ".json"]; !slices.Contains(complete, old.Name) || len(complete) != want {
					t.Errorf("complete: %q", complete)
				}
				if ending == ".ckst" && len(b.store.keys()) != 2 {
					t.Errorf("objects: %q", b.store.keys())
				}
			})
		}
	}
}

// kill stops a run at once, without any cleaning.
func kill(t *testing.T, b *bench, operation, ending string) {
	t.Helper()
	b.store.before = func(o, key string) error {
		if o == operation && strings.HasSuffix(key, ending) {
			panic("killed")
		}
		return nil
	}
	defer func() {
		if recover() != "killed" {
			t.Fatal("the run was not killed")
		}
		b.store.before = nil
	}()
	_, _ = b.Run(t.Context())
}

func TestRetryAfterAKill(t *testing.T) {
	for _, at := range [][2]string{{"put", ".ckst"}, {"stat", ".ckst"}, {"put", ".json"}, {"get", ".json"}, {"delete", ".json"}, {"delete", ".ckst"}} {
		t.Run(strings.Join(at[:], " "), func(t *testing.T) {
			b := newBench(t)
			b.run(t)
			b.at(start.Add(24 * time.Hour))
			kill(t, b, at[0], at[1])
			if len(b.store.complete(t)) == 0 {
				t.Error("no good backup is left after the kill")
			}
			b.at(start.Add(24*time.Hour + time.Minute))
			retry := b.run(t)
			b.wantComplete(t, retry.Name)
			b.at(start.Add(72 * time.Hour))
			last := b.run(t)
			b.wantComplete(t, last.Name)
			if len(b.store.keys()) != 2 {
				t.Errorf("remains: %q", b.store.keys())
			}
		})
	}
}

// The faster of two runs has the newest backup. The slower one keeps it and says nothing about it.
func TestTheSlowerOfTwoRuns(t *testing.T) {
	slow, fast := newBench(t), newBench(t)
	fast.store, fast.Store = slow.store, slow.store
	var other Record
	slow.store.before = func(operation, key string) error {
		if operation == "put" && strings.HasSuffix(key, ".ckst") {
			slow.store.before = nil
			fast.at(start.Add(30 * time.Minute))
			other = fast.run(t)
			slow.store.now = start.Add(40 * time.Minute)
		}
		return nil
	}
	record := slow.run(t)
	slow.wantComplete(t, record.Name, other.Name)
	if log := slow.log.String(); strings.Contains(log, other.Name) {
		t.Errorf("the log speaks about the backup of the other run:\n%s", log)
	}
}

// The server and the job are a year ahead, so the data of a running job looks old. Only the store knows better.
func TestSweepAsksTheClockOfTheStore(t *testing.T) {
	b := newBench(t)
	living := "server-" + directory + "/20261230T030000Z-0123456789abcdef.ckst"
	uploading := "server-" + directory + "/20261230T030000Z-fedcba9876543210.ckst"
	b.store.add(living, []byte("x"), start)
	b.store.uploads[uploading] = store.Object{Key: uploading, Modified: start}
	ahead := start.AddDate(1, 0, 0)
	b.Now, b.checked.CreatedAt = func() time.Time { return ahead }, ahead
	record, err := b.Run(t.Context())
	if !errors.Is(err, ErrRetention) || !strings.Contains(err.Error(), "the clock of the store") {
		t.Errorf("no reason: %v", err)
	}
	if want := []string{living, record.Name + ".ckst", record.Name + ".json"}; !slices.Equal(b.store.keys(), want) || len(b.store.uploads) != 1 {
		t.Errorf("objects %q, uploads %v", b.store.keys(), b.store.uploads)
	}
}

// A record that is not durable goes before its data. If it cannot go, the data stays with it.
func TestTheRecordGoesFirst(t *testing.T) {
	for _, refused := range []bool{false, true} {
		b := newBench(t)
		b.store.after = on("put", ".json", store.ErrNotDurable)
		var order []string
		b.store.before = func(operation, key string) error {
			if operation == "delete" {
				order = append(order, filepath.Ext(key))
				if refused {
					return errStore
				}
			}
			return nil
		}
		if _, err := b.Run(t.Context()); !errors.Is(err, store.ErrNotDurable) {
			t.Error(err)
		}
		want, left := []string{".json", ".ckst"}, 0
		if refused {
			want, left = []string{".json"}, 2
		}
		if !slices.Equal(order, want) || len(b.store.keys()) != left {
			t.Errorf("refused %t: deleted in the order %q, left %q", refused, order, b.store.keys())
		}
	}
}

func TestTwoRunsAtOnce(t *testing.T) {
	first, second := newBench(t), newBench(t)
	second.store, second.Store = first.store, first.store
	second.at(start.Add(time.Minute))
	var other Record
	first.store.before = func(operation, key string) error {
		if operation == "put" && strings.HasSuffix(key, ".json") {
			first.store.before = nil
			// The data of the first run is there, its record is not.
			other = second.run(t)
		}
		return nil
	}
	one := first.run(t)
	// Neither run deletes the other's work: the first keeps the newer one, the second saw no record of the first.
	first.wantComplete(t, one.Name, other.Name)
}

// The clock of another run is far ahead, so it takes the data of a living run for remains.
func TestDataThatGoesAwayBeforeTheRecord(t *testing.T) {
	b := newBench(t)
	b.store.before = func(operation, key string) error {
		if operation == "put" && strings.HasSuffix(key, ".json") {
			delete(b.store.objects, strings.TrimSuffix(key, ".json")+".ckst")
		}
		return nil
	}
	if record, err := b.Run(t.Context()); !errors.Is(err, ErrIncomplete) {
		t.Errorf("%+v, %v", record, err)
	}
	b.wantComplete(t)
}

func TestSweep(t *testing.T) {
	b := newBench(t)
	b.at(start.Add(240 * time.Hour))
	folder, foreign := "server-"+directory+"/", "server-"+identity("a")+"/"
	remains := "20261230T030000Z-0123456789abcdef"
	// Both are an hour and some minutes from the longest run, on each side of the limit.
	limit := b.store.now.Add(-b.Timeout - time.Hour)
	old, young := limit.Add(-time.Minute), limit.Add(time.Minute)
	add := func(key string, modified time.Time) { b.store.add(key, []byte("x"), modified) }
	add(folder+remains+".ckst", old)
	add(folder+"20261231T030000Z-0123456789abcdef.ckst", young)
	add(folder+"mine.ckst", old)
	add(folder+"20261230T030000Z-0123456789abcdef.ckst.txt", old)
	add(folder+"20261230T030000Z-0123456789ABCDEF.ckst", old)
	add(folder+"20261230T030000Z-t1-i1-0123456789abcdef.ckst", old)
	add(foreign+remains+".ckst", old)
	add("notes.txt", old)
	upload := func(key string, modified time.Time) {
		b.store.uploads[key] = store.Object{Key: key, Modified: modified}
	}
	upload(folder+"20261230T040000Z-0123456789abcdef.ckst", old)
	upload(folder+"20261230T040000Z-0123456789abcdef.json", old)
	upload(folder+"20261230T050000Z-0123456789abcdef.ckst", young)
	upload(folder+"film.mkv", old)
	upload(foreign+remains+".ckst", old)
	objects, uploads := len(b.store.objects), len(b.store.uploads)

	record := b.run(t)
	b.wantComplete(t, record.Name)
	if _, stays := b.store.objects[folder+remains+".ckst"]; stays || len(b.store.objects) != objects-1+2 {
		t.Errorf("objects: %q", b.store.keys())
	}
	if len(b.store.uploads) != uploads-2 {
		t.Errorf("uploads: %q", slices.Sorted(maps.Keys(b.store.uploads)))
	}
}

// The record of a slow run arrives after the sweep has read its list.
func TestSweepLooksAgainForTheRecord(t *testing.T) {
	b := newBench(t)
	b.Retention.Keep = 2
	slow := b.run(t)
	record := b.store.data[slow.Name+".json"]
	_ = b.store.Delete(t.Context(), slow.Name+".json")
	b.at(start.Add(240 * time.Hour))
	b.store.after = func(operation, _ string) error {
		if operation == "list" {
			b.store.after = nil
			b.store.add(slow.Name+".json", record, b.store.now)
		}
		return nil
	}
	next := b.run(t)
	b.wantComplete(t, slow.Name, next.Name)
}

func TestRetention(t *testing.T) {
	const day = 24 * time.Hour
	// Each case makes one backup a day and gives the days that stay.
	for name, test := range map[string]struct {
		retention Retention
		want      []int
	}{
		"newest three":          {Retention{Keep: 3}, []int{7, 8, 9}},
		"only the newest":       {Retention{Keep: 1}, []int{9}},
		"young ones":            {Retention{Keep: 1, Days: 4}, []int{6, 7, 8, 9}},
		"more than young ones":  {Retention{Keep: 5, Days: 2}, []int{5, 6, 7, 8, 9}},
		"more than there are":   {Retention{Keep: 50}, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}},
		"everything is younger": {Retention{Keep: 1, Days: 50}, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.Retention = test.retention
			names := make([]string, 10)
			for i := range names {
				b.at(start.Add(time.Duration(i) * day))
				names[i] = b.run(t).Name
			}
			var want []string
			for _, i := range test.want {
				want = append(want, names[i])
			}
			b.wantComplete(t, want...)
			if len(b.store.keys()) != 2*len(want) {
				t.Errorf("objects: %q", b.store.keys())
			}
		})
	}
}

func TestRetentionCountsOnlyCompleteBackups(t *testing.T) {
	const day = 24 * time.Hour
	for name, spoil := range map[string]func(s *fakeStore, name string){
		"no record":      func(s *fakeStore, name string) { delete(s.objects, name+".json"); delete(s.data, name+".json") },
		"no data":        func(s *fakeStore, name string) { delete(s.objects, name+".ckst"); delete(s.data, name+".ckst") },
		"short data":     func(s *fakeStore, name string) { s.add(name+".ckst", []byte("x"), start) },
		"damaged record": func(s *fakeStore, name string) { s.add(name+".json", []byte("{"), start) },
		"foreign record": func(s *fakeStore, name string) { s.add(name+".json", []byte(`{"format": 1, "name": "x"}`), start) },
		"record of another": func(s *fakeStore, name string) {
			for _, key := range s.keys() {
				if strings.HasSuffix(key, ".json") && key != name+".json" {
					s.add(name+".json", s.data[key], start)
				}
			}
		},
		"later format": func(s *fakeStore, name string) {
			s.add(name+".json", bytes.Replace(s.data[name+".json"], []byte(`"format": 1`), []byte(`"format": 2`), 1), start)
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.Retention.Keep = 2
			good := b.run(t)
			b.at(start.Add(1 * day))
			spoiled := b.run(t)
			spoil(b.store, spoiled.Name)
			b.at(start.Add(1*day + time.Minute))
			b.wantComplete(t, good.Name)
			last := b.run(t)
			// With the incomplete one as the second newest, the good one would go.
			b.wantComplete(t, good.Name, last.Name)
		})
	}
}

func TestRetentionInAGroupFollowsTheLog(t *testing.T) {
	b := newBench(t)
	b.inGroup(100)
	// The clock of the first member is a year ahead.
	b.checked.CreatedAt = start.AddDate(1, 0, 0)
	if _, err := b.Run(t.Context()); !errors.Is(err, ErrRetention) {
		t.Errorf("a wrong clock went unnoticed: %v", err)
	}
	b.inGroup(200)
	b.checked.CreatedAt = start
	newest := b.run(t)
	b.wantComplete(t, newest.Name)

	// Then the group lost its majority, and only a member with older data is left.
	b.inGroup(150)
	b.at(start.Add(time.Hour))
	survivor := b.run(t)
	b.wantComplete(t, newest.Name, survivor.Name)
}

// The clock of a standalone server and of the job was a year ahead for three days and is right again.
func TestRetentionAfterAClockThatWasAhead(t *testing.T) {
	const day = 24 * time.Hour
	b := newBench(t)
	b.Retention.Keep = 2
	var ahead, right []string
	for i := range 3 {
		b.at(start.AddDate(1, 0, i))
		ahead = append(ahead, b.run(t).Name)
	}
	// Two of them stay, and they are the only backups at first.
	ahead = ahead[1:]
	for i := range 5 {
		b.at(start.Add(time.Duration(i) * day))
		right = append(right, b.run(t).Name)
		b.wantComplete(t, append(slices.Clone(ahead), right[max(0, i-1):]...)...)
	}
	if !strings.Contains(b.log.String(), "has a date in the future") {
		t.Errorf("the log gives no reason:\n%s", b.log.String())
	}
}

func TestNothingIsDeletedWithAWrongClock(t *testing.T) {
	const day = 24 * time.Hour
	for name, wrong := range map[string]func(b *bench){
		"server ahead":  func(b *bench) { b.checked.CreatedAt = b.checked.CreatedAt.Add(16 * time.Minute) },
		"server behind": func(b *bench) { b.checked.CreatedAt = b.checked.CreatedAt.Add(-16 * time.Minute) },
		"job ahead":     func(b *bench) { now := b.store.now.AddDate(1, 0, 0); b.Now = func() time.Time { return now } },
		"job and server ahead": func(b *bench) {
			now := b.store.now.AddDate(1, 0, 0)
			b.Now, b.checked.CreatedAt = func() time.Time { return now }, now
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.Retention = Retention{Keep: 1, Days: 30}
			var names []string
			for i := range 10 {
				b.at(start.Add(time.Duration(i) * day))
				names = append(names, b.run(t).Name)
			}
			b.at(start.Add(10 * day))
			wrong(b)
			record, err := b.Run(t.Context())
			if !errors.Is(err, ErrRetention) || !strings.Contains(err.Error(), "the clock of") {
				t.Errorf("no reason: %v", err)
			}
			b.wantComplete(t, append(names, record.Name)...)
		})
	}
}

// A long run, whose backup is hours old at its end, has right clocks.
func TestALongRunIsNoWrongClock(t *testing.T) {
	b := newBench(t)
	b.Timeout = 12 * time.Hour
	b.store.after = func(operation, key string) error {
		if operation == "put" && strings.HasSuffix(key, ".ckst") {
			b.store.now = b.store.now.Add(8 * time.Hour)
		}
		return nil
	}
	b.run(t)
}

func TestRetentionLeavesOtherServersAlone(t *testing.T) {
	b := newBench(t)
	first := b.run(t)
	b.at(start.Add(24 * time.Hour))
	b.stream = backuptest.Stream(identity("b"), "world")
	second := b.run(t)
	b.inGroup(7)
	third := b.run(t)
	b.wantComplete(t, first.Name, second.Name, third.Name)
}

func TestRetentionFails(t *testing.T) {
	for name, hook := range map[string]func(operation, key string) error{
		"list":          nil,
		"delete record": on("delete", ".json", errStore),
		"delete data":   on("delete", ".ckst", errStore),
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			old := b.run(t)
			b.at(start.Add(24 * time.Hour))
			if hook == nil {
				done := false
				hook = func(operation, key string) error {
					if done = done || operation == "put" && strings.HasSuffix(key, ".json"); done && operation == "list" {
						return errStore
					}
					return nil
				}
			}
			b.store.before = hook
			record, err := b.Run(t.Context())
			if !errors.Is(err, ErrRetention) || !errors.Is(err, errStore) {
				t.Fatal(err)
			}
			complete := b.store.complete(t)
			if !slices.Contains(complete, record.Name) || (name != "delete data") != slices.Contains(complete, old.Name) {
				t.Errorf("complete: %q", complete)
			}
		})
	}
}

// A list without the new backup is not to be trusted.
func TestRetentionNeedsTheNewBackupInTheList(t *testing.T) {
	b := newBench(t)
	old := b.run(t)
	b.at(start.Add(24 * time.Hour))
	hidden := &blindStore{fakeStore: b.store, hide: "20261231"}
	b.Store = hidden
	record, err := b.Run(t.Context())
	if !errors.Is(err, ErrRetention) {
		t.Fatal(err)
	}
	b.wantComplete(t, old.Name, record.Name)
}

type blindStore struct {
	*fakeStore
	hide string
}

func (s *blindStore) List(ctx context.Context, prefix string) ([]store.Object, error) {
	objects, err := s.fakeStore.List(ctx, prefix)
	return slices.DeleteFunc(objects, func(o store.Object) bool { return strings.Contains(o.Key, s.hide) }), err
}

func TestNames(t *testing.T) {
	origin := Origin{Kind: KindGroup, ID: groupID, Term: 4, Index: 18446744073709551615}
	name := newName(origin, start, "0123456789abcdef")
	p, ok := parseName(name)
	if !ok || p.term != 4 || p.index != 18446744073709551615 || !p.created.Equal(start) {
		t.Errorf("%s: %+v, %t", name, p, ok)
	}
	for _, bad := range []string{
		"", name + "x", "/" + name, "x/" + name, strings.Replace(name, "group", "server", 1), strings.Replace(name, "-t4", "", 1),
		strings.Replace(name, "18446744073709551615", "18446744073709551616", 1), strings.Replace(name, "20261230", "20261332", 1),
		"server-" + directory + "/../" + directory, name + "\n",
	} {
		if _, ok := parseName(bad); ok {
			t.Errorf("%q is accepted", bad)
		}
	}
}

func TestParseChecked(t *testing.T) {
	const sound = "table world: epoch 01 at revision 27\nbackup checked: tables=1 files=2 bytes=51 skipped_chunks=0 created_at_ms=1798599600000\n"
	want := Checked{Tables: 1, Files: 2, Bytes: 51, CreatedAt: time.UnixMilli(1798599600000).UTC()}
	if got, err := parseChecked(sound); err != nil || got != want {
		t.Errorf("%+v, %v", got, err)
	}
	want.GroupID, want.Term, want.Index = groupID, 4, 18211
	if got, err := parseChecked("replication origin: copied from group=" + groupID + " term=4 index=18211\n" + sound); err != nil || got != want {
		t.Errorf("%+v, %v", got, err)
	}
	for _, bad := range []string{"", "restored table world\n", strings.Replace(sound, "skipped_chunks=0", "skipped_chunks=3", 1), "not " + strings.TrimPrefix(sound, "table ")[len("world: epoch 01 at revision 27\n"):]} {
		if got, err := parseChecked(bad); err == nil {
			t.Errorf("%q: %+v", bad, got)
		}
	}
}
