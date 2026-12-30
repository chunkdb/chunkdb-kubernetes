package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup/backuptest"
)

// shelf is a store with two backups of a group and a volume to restore into.
type shelf struct {
	*Restore
	bench    *bench
	old, new Record
	volume   string
	log      strings.Builder
}

func newShelf(t *testing.T) *shelf {
	t.Helper()
	b := newBench(t)
	b.Retention.Keep = 2
	s := &shelf{bench: b, volume: t.TempDir()}
	b.inGroup(100)
	s.old = b.run(t)
	b.at(start.Add(24 * time.Hour))
	b.inGroup(200)
	s.new = b.run(t)
	s.Restore = &Restore{
		Store: b.store, Name: s.new.Name, DataDir: filepath.Join(s.volume, "data"), Timeout: time.Hour,
		Unpack: func(_ context.Context, file, target, _ string) (string, error) {
			data, err := os.ReadFile(file)
			if err != nil || !bytes.Equal(data, b.stream) {
				return "", errors.Join(errors.New("another file"), err)
			}
			if err := os.Mkdir(target, 0o700); err != nil {
				return "", err
			}
			p, _ := parseName(s.Name)
			return fmt.Sprintf("replication origin: copied from group=%s term=%d index=%d\n", groupID, p.term, p.index), os.WriteFile(filepath.Join(target, "chunkdb.manifest"), backuptest.Manifest(fmt.Sprintf("%032x", time.Now().UnixNano())), 0o600)
		},
		Log: func(format string, args ...any) { fmt.Fprintf(&s.log, format+"\n", args...) },
	}
	return s
}

// left are the names in the volume and in the data directory.
func (s *shelf) left(t *testing.T) string {
	t.Helper()
	var names []string
	for _, directory := range []string{s.volume, s.DataDir} {
		entries, err := os.ReadDir(directory)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
	}
	return strings.Join(names, " ")
}

func (s *shelf) holds() (holds []string) {
	for _, key := range s.bench.store.keys() {
		if strings.HasSuffix(key, holdEnding) {
			holds = append(holds, key)
		}
	}
	return holds
}

const restoredVolume = markName + " " + lockName + " data chunkdb.manifest"

func TestRestore(t *testing.T) {
	for name, change := range map[string]func(*shelf){
		"no data directory":    func(*shelf) {},
		"empty data directory": func(s *shelf) { _ = os.Mkdir(s.DataDir, 0o700) },
		"other staging":        func(s *shelf) { s.Staging = t.TempDir() },
		"administrator": func(s *shelf) {
			s.Prepare = func(_ context.Context, directory, _ string) error {
				if directory == s.DataDir {
					return errors.New("the directory has its name already")
				}
				_, err := os.Stat(filepath.Join(directory, "chunkdb.manifest"))
				return err
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newShelf(t)
			change(s)
			record, err := s.Run(t.Context())
			if err != nil || record != s.new {
				t.Fatalf("%+v, %v", record, err)
			}
			if got := s.left(t); got != restoredVolume {
				t.Errorf("the volume has %s", got)
			}
			if s.Staging != "" {
				if left, _ := os.ReadDir(s.Staging); len(left) != 0 {
					t.Errorf("the staging directory still has %v", left)
				}
			}
			if holds := s.holds(); len(holds) != 0 {
				t.Errorf("holds stay: %q", holds)
			}

			// A repeat finds its work done, also after a server has written there.
			if err := os.WriteFile(filepath.Join(s.DataDir, "written later"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			s.Unpack = nil
			if record, err := s.Run(t.Context()); err != nil || record != s.new || !strings.Contains(s.left(t), "written later") {
				t.Errorf("a repeat: %+v, %v, %s", record, err, s.left(t))
			}
			// Another backup never replaces it.
			s.Name = s.old.Name
			if _, err := s.Run(t.Context()); !errors.Is(err, ErrOccupied) || !strings.Contains(s.left(t), "written later") {
				t.Errorf("another backup: %v, %s", err, s.left(t))
			}
		})
	}
}

func TestRestoreTouchesNoForeignData(t *testing.T) {
	s := newShelf(t)
	if err := os.Mkdir(s.DataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.DataDir, "chunkdb.manifest"), []byte("foreign"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Run(t.Context()); !errors.Is(err, ErrOccupied) {
		t.Error(err)
	}
	if data, err := os.ReadFile(filepath.Join(s.DataDir, "chunkdb.manifest")); err != nil || string(data) != "foreign" || s.left(t) != lockName+" data chunkdb.manifest" {
		t.Errorf("%q, %v, %s", data, err, s.left(t))
	}
}

func TestRestoreFails(t *testing.T) {
	for name, spoil := range map[string]func(s *shelf){
		"unknown name":   func(s *shelf) { s.Name = strings.Replace(s.Name, "-i200-", "-i201-", 1) },
		"no record":      func(s *shelf) { _ = s.bench.store.Delete(context.Background(), s.Name+".json") },
		"other bytes":    func(s *shelf) { s.bench.store.data[s.Name+".ckst"] = bytes.Repeat([]byte("x"), len(s.bench.stream)) },
		"short download": func(s *shelf) { s.bench.store.data[s.Name+".ckst"] = s.bench.stream[:9] },
		"long download":  func(s *shelf) { s.bench.store.data[s.Name+".ckst"] = append(bytes.Clone(s.bench.stream), 'x') },
		"store down":     func(s *shelf) { s.bench.store.before = func(string, string) error { return errStore } },
		"tool refuses": func(s *shelf) {
			s.Unpack = func(context.Context, string, string, string) (string, error) { return "", errStore }
		},
		"another position": func(s *shelf) {
			unpack := s.Unpack
			s.Unpack = func(ctx context.Context, file, target, scratch string) (string, error) {
				output, err := unpack(ctx, file, target, scratch)
				return strings.Replace(output, "index=200", "index=199", 1), err
			}
		},
		"no administrator": func(s *shelf) { s.Prepare = func(context.Context, string, string) error { return errStore } },
	} {
		t.Run(name, func(t *testing.T) {
			s := newShelf(t)
			healthy := *s.Restore
			spoil(s)
			record, err := s.Run(t.Context())
			if err == nil {
				t.Errorf("restored: %+v", record)
			}
			if name == "other bytes" && !strings.Contains(err.Error(), "SHA-256") {
				t.Errorf("the tool got a file with other bytes: %v", err)
			}
			if got := s.left(t); got != lockName {
				t.Errorf("the volume has %s", got)
			}
			if name == "store down" {
				s.bench.store.before = nil
			}
			if holds := s.holds(); len(holds) != 0 {
				t.Errorf("holds stay: %q", holds)
			}
			// The job runs again.
			if name == "store down" || name == "tool refuses" || name == "no administrator" || name == "another position" {
				if _, err := healthy.Run(t.Context()); err != nil || s.left(t) != restoredVolume {
					t.Errorf("a repeat: %v, %s", err, s.left(t))
				}
			}
		})
	}
}

// A kill at any moment leaves no data directory, and a repeat does the whole work.
func TestRestoreAfterAKill(t *testing.T) {
	s := newShelf(t)
	work := filepath.Join(s.volume, workPrefix+"123")
	if err := os.MkdirAll(filepath.Join(work, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{filepath.Join(work, "backup.ckst"), filepath.Join(work, "data", "half"), filepath.Join(s.volume, markName)} {
		if err := os.WriteFile(name, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Run(t.Context()); err != nil || s.left(t) != restoredVolume {
		t.Errorf("%v, %s", err, s.left(t))
	}
}

// serve is a server that made its own data in the data directory.
func (s *shelf) serve(t *testing.T) {
	t.Helper()
	if err := os.MkdirAll(s.DataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.DataDir, "chunkdb.manifest"), backuptest.Manifest(identity("f")), 0o600); err != nil {
		t.Fatal(err)
	}
}

// refused checks that a repeat neither takes the data of that server for the backup nor touches it.
func (s *shelf) refused(t *testing.T) {
	t.Helper()
	if record, err := s.Run(t.Context()); !errors.Is(err, ErrOccupied) {
		t.Errorf("foreign data counts as restored: %+v, %v", record, err)
	}
	if id, err := idOf(s.DataDir); err != nil || id != identity("f") {
		t.Errorf("the foreign data: %q, %v", id, err)
	}
}

// The note of this backup is there, and the data directory is of a server that has started since.
func TestRestoreKnowsItsOwnDirectory(t *testing.T) {
	t.Run("a server has started during the restore", func(t *testing.T) {
		s := newShelf(t)
		s.Prepare = func(context.Context, string, string) error { s.serve(t); return nil }
		if _, err := s.Run(t.Context()); err == nil {
			t.Error("the restore took the place of a server")
		}
		s.Prepare = nil
		s.refused(t)
	})
	t.Run("a kill between the note and the name", func(t *testing.T) {
		s := newShelf(t)
		if _, err := s.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(s.DataDir); err != nil {
			t.Fatal(err)
		}
		s.serve(t)
		s.refused(t)
	})
	t.Run("a directory without an ID", func(t *testing.T) {
		s := newShelf(t)
		if _, err := s.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(s.DataDir, "chunkdb.manifest")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(s.DataDir, "other"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Run(t.Context()); !errors.Is(err, ErrOccupied) {
			t.Error(err)
		}
	})
}

// A run that was killed leaves its files, on the volume and in the staging directory. The next one removes them, also if it
// has nothing else to do, and it leaves the files of restores into other volumes alone.
func TestRestoreRemovesRemains(t *testing.T) {
	for name, prepare := range map[string]func(*shelf){
		"the work is done":     func(s *shelf) { _, _ = s.Run(context.Background()) },
		"a server has started": func(s *shelf) { s.serve(t) },
		"the work is to do":    func(*shelf) {},
	} {
		t.Run(name, func(t *testing.T) {
			s := newShelf(t)
			s.Staging = t.TempDir()
			volume, unlock, err := lock(filepath.Join(s.volume, lockName))
			if err != nil {
				t.Fatal(err)
			}
			unlock()
			prepare(s)
			other := filepath.Join(s.Staging, "chunkdb-restore-0123456789abcdef")
			for _, directory := range []string{filepath.Join(s.volume, workPrefix+"1"), filepath.Join(s.Staging, "chunkdb-restore-"+volume), other} {
				if err := os.MkdirAll(filepath.Join(directory, "half"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			_, _ = s.Run(t.Context())
			if got := s.left(t); strings.Contains(got, workPrefix) {
				t.Errorf("the volume has %s", got)
			}
			if left, _ := os.ReadDir(s.Staging); len(left) != 1 || left[0].Name() != filepath.Base(other) {
				t.Errorf("the staging directory has %v", left)
			}
		})
	}
}

// A second restore, of the other backup, comes at each moment of the first one.
func TestOneRestoreAtATime(t *testing.T) {
	s := newShelf(t)
	second := *s.Restore
	second.Name = s.old.Name
	tries := 0
	try := func() {
		tries++
		if record, err := second.Run(t.Context()); !errors.Is(err, ErrLocked) {
			t.Errorf("a second restore: %+v, %v", record, err)
		}
	}
	unpack := s.Unpack
	s.Unpack = func(ctx context.Context, file, target, scratch string) (string, error) {
		try()
		output, err := unpack(ctx, file, target, scratch)
		try()
		return output, err
	}
	s.Prepare = func(context.Context, string, string) error { try(); return nil }
	record, err := s.Run(t.Context())
	if err != nil || record != s.new || s.left(t) != restoredVolume || tries != 3 {
		t.Errorf("%+v, %v, %s, %d tries", record, err, s.left(t), tries)
	}
	if _, err := second.Run(t.Context()); !errors.Is(err, ErrOccupied) {
		t.Errorf("after the first one: %v", err)
	}
}

// A hold from a clock that was ahead must not protect a backup for longer than any other one.
func TestAHoldFromTheFuture(t *testing.T) {
	s := newShelf(t)
	b := s.bench
	b.Retention.Keep = 1
	b.at(start.Add(48 * time.Hour))
	b.store.add(s.old.Name+".0123456789abcdef"+holdEnding, []byte("x"), start.AddDate(1, 0, 0))
	b.inGroup(300)
	record := b.run(t)
	b.wantComplete(t, record.Name)
	if len(b.store.keys()) != 2 {
		t.Errorf("objects: %q", b.store.keys())
	}
}

// Two retentions delete the same backup. Neither calls that a failure.
func TestTwoRetentionsAtOnce(t *testing.T) {
	for _, at := range []string{"get", "delete"} {
		t.Run(at, func(t *testing.T) {
			s := newShelf(t)
			b := s.bench
			b.Retention.Keep = 1
			b.at(start.Add(48 * time.Hour))
			b.inGroup(300)
			seen := 0
			b.store.before = func(operation, key string) error {
				// The second time the record is read, it is by the deletion.
				if operation == at && key == s.old.Name+".json" {
					if seen++; at == "delete" || seen == 2 {
						for _, ending := range []string{".json", ".ckst"} {
							delete(b.store.objects, s.old.Name+ending)
							delete(b.store.data, s.old.Name+ending)
						}
					}
				}
				return nil
			}
			record := b.run(t)
			if seen == 0 {
				t.Fatal("the other retention did not come")
			}
			b.wantComplete(t, record.Name)
		})
	}
}

// A store that a restore can only read gives no protection, but the restore works.
func TestRestoreFromAStoreThatIsReadOnly(t *testing.T) {
	s := newShelf(t)
	s.bench.store.before = func(operation, _ string) error {
		if operation == "put" || operation == "delete" || operation == "discard" {
			return errStore
		}
		return nil
	}
	if _, err := s.Run(t.Context()); err != nil || !strings.Contains(s.log.String(), "not protected") {
		t.Errorf("%v\n%s", err, s.log.String())
	}
}

// The retention wants to delete the backup that a restore reads, at every moment of the download. Either the restore has
// all data, or it has nothing and says so.
func TestRetentionDuringARestore(t *testing.T) {
	for _, at := range []string{"put .hold", "get .json", "stat .ckst", "get .ckst"} {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s after %t", at, after), func(t *testing.T) {
				s := newShelf(t)
				s.Name = s.old.Name
				b := s.bench
				b.Retention.Keep = 1
				var next Record
				hook := func(operation, key string) error {
					if operation+" "+filepath.Ext(key) != at || len(s.holds()) == 0 && at != "put .hold" {
						return nil
					}
					b.store.before, b.store.after = nil, nil
					b.at(start.Add(48 * time.Hour))
					b.inGroup(300)
					next = b.run(t)
					return nil
				}
				if after {
					b.store.after = hook
				} else {
					b.store.before = hook
				}
				record, err := s.Run(t.Context())
				if next.Name == "" {
					t.Fatal("the retention did not run")
				}
				if restored := s.left(t) == restoredVolume; restored != (err == nil) || err == nil && record != s.old {
					t.Errorf("%v, %s", err, s.left(t))
				}
				if held := at != "put .hold" || after; held && err != nil {
					t.Errorf("the hold did not help: %v", err)
				}
				// The next run removes the old one, and no trace of the restore stays.
				b.at(start.Add(96 * time.Hour))
				b.inGroup(400)
				last := b.run(t)
				b.wantComplete(t, last.Name)
				if len(b.store.keys()) != 2 {
					t.Errorf("objects: %q", b.store.keys())
				}
			})
		}
	}
}

// The hold arrives between the first look of the retention and its deletion. The record comes back.
func TestTheRecordComesBackForAHold(t *testing.T) {
	s := newShelf(t)
	b := s.bench
	b.Retention.Keep = 1
	hold := s.old.Name + ".0123456789abcdef" + holdEnding
	b.store.before = func(operation, key string) error {
		if operation == "delete" && key == s.old.Name+".json" {
			b.store.before = nil
			b.store.add(hold, []byte("x"), b.store.now)
		}
		return nil
	}
	b.at(start.Add(48 * time.Hour))
	b.inGroup(300)
	record := b.run(t)
	b.wantComplete(t, s.old.Name, record.Name)

	// A retention that was killed before it put the record back leaves data alone, and the sweep leaves it to the restore.
	_ = b.store.Delete(t.Context(), s.old.Name+".json")
	b.at(start.Add(49 * time.Hour))
	b.inGroup(400)
	b.run(t)
	if !slices.Contains(b.store.keys(), s.old.Name+".ckst") {
		t.Error("the sweep deleted data that a restore reads")
	}

	// A hold that nobody took away ends.
	b.at(start.Add(48*time.Hour + holdFor + time.Hour))
	b.inGroup(500)
	last := b.run(t)
	b.wantComplete(t, last.Name)
	if len(b.store.keys()) != 2 {
		t.Errorf("objects: %q", b.store.keys())
	}
}
