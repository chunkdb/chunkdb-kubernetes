package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func put(t *testing.T, s Store, key, data string) {
	t.Helper()
	if err := s.Put(t.Context(), key, strings.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
}

func keys(objects []Object) string {
	var keys []string
	for _, object := range objects {
		keys = append(keys, object.Key)
	}
	return strings.Join(keys, " ")
}

// behaves checks what every store promises.
func behaves(t *testing.T, s Store) {
	t.Helper()
	ctx := t.Context()
	if objects, err := s.List(ctx, "a/"); err != nil || len(objects) != 0 {
		t.Errorf("an empty store has %v, %v", objects, err)
	}
	put(t, s, "a/two", "second")
	put(t, s, "a/one", "first")
	put(t, s, "ab/three", "third")
	if objects, err := s.List(ctx, "a/"); err != nil || keys(objects) != "a/one a/two" || objects[1].Size != 6 || objects[1].Modified.IsZero() {
		t.Errorf("list: %+v, %v", objects, err)
	}
	if object, err := s.Stat(ctx, "a/two"); err != nil || object.Key != "a/two" || object.Size != 6 || object.Modified.IsZero() {
		t.Errorf("stat: %+v, %v", object, err)
	}
	if data, err := s.Get(ctx, "a/two", 6); err != nil || string(data) != "second" {
		t.Errorf("get: %q, %v", data, err)
	}
	if _, err := s.Get(ctx, "a/two", 5); err == nil {
		t.Error("an object above the limit is read")
	}
	if reader, err := s.Open(ctx, "a/two"); err != nil {
		t.Errorf("open: %v", err)
	} else if data, err := io.ReadAll(reader); err != nil || string(data) != "second" || reader.Close() != nil {
		t.Errorf("open: %q, %v", data, err)
	}
	if reader, err := s.Open(ctx, "a/three"); err == nil {
		if _, err = io.ReadAll(reader); !errors.Is(err, ErrNotFound) {
			t.Errorf("open of nothing: %v", err)
		}
	} else if !errors.Is(err, ErrNotFound) {
		t.Errorf("open of nothing: %v", err)
	}
	if _, err := s.Stat(ctx, "a/three"); !errors.Is(err, ErrNotFound) {
		t.Errorf("stat of nothing: %v", err)
	}
	if _, err := s.Get(ctx, "a/three", 5); !errors.Is(err, ErrNotFound) {
		t.Errorf("get of nothing: %v", err)
	}
	for range 2 {
		if err := s.Delete(ctx, "a/one"); err != nil {
			t.Error(err)
		}
	}
	if objects, err := s.List(ctx, "a"); err != nil || keys(objects) != "a/two ab/three" {
		t.Errorf("after a delete: %+v, %v", objects, err)
	}
	if uploads, err := s.Unfinished(ctx, ""); err != nil || len(uploads) != 0 {
		t.Errorf("unfinished: %v, %v", uploads, err)
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.List(stopped, ""); !errors.Is(err, context.Canceled) {
		t.Errorf("a list that was stopped looks complete: %v", err)
	}
}

func TestDir(t *testing.T) {
	path := t.TempDir()
	dir, err := OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	behaves(t, dir)
	for name, mode := range map[string]os.FileMode{"a": 0o700, "a/two": 0o600} {
		if info, err := os.Stat(filepath.Join(path, name)); err != nil || info.Mode().Perm() != mode {
			t.Errorf("%s: %v, %v", name, info.Mode(), err)
		}
	}
	if _, err := OpenDir(filepath.Join(path, "missing")); err == nil {
		t.Error("a volume that is not mounted is accepted")
	}
}

// halfBody fails after some bytes, like a disk that is full.
type halfBody struct{ *bytes.Reader }

func (b halfBody) Read(p []byte) (int, error) {
	if b.Len() <= 3 {
		return 0, io.ErrClosedPipe
	}
	return b.Reader.Read(p[:1])
}

func TestDirPutFails(t *testing.T) {
	path := t.TempDir()
	dir, err := OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	for name, try := range map[string]func() error{
		"write fails": func() error { return dir.Put(t.Context(), "a/one", halfBody{bytes.NewReader([]byte("content"))}, 7) },
		"too short":   func() error { return dir.Put(t.Context(), "a/one", strings.NewReader("content"), 8) },
		"too long":    func() error { return dir.Put(t.Context(), "a/one", strings.NewReader("content"), 6) },
		"stopped":     func() error { return dir.Put(stopped, "a/one", strings.NewReader("content"), 7) },
	} {
		if err := try(); err == nil {
			t.Errorf("%s: no error", name)
		}
		if left, _ := os.ReadDir(filepath.Join(path, "a")); len(left) != 0 {
			t.Errorf("%s: %v stays", name, left)
		}
	}
	put(t, dir, "a/one", "content")
	if err := dir.Put(t.Context(), "a/one", strings.NewReader("other"), 5); err == nil {
		t.Error("an object was replaced")
	}
	if data, err := dir.Get(t.Context(), "a/one", 10); err != nil || string(data) != "content" {
		t.Errorf("%q, %v", data, err)
	}
}

// A folder that cannot be synced can lose the new name in a crash, although everybody sees the file now.
func TestDirPutIsNotDurable(t *testing.T) {
	path := t.TempDir()
	dir, err := OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	dir.fsync = func(file *os.File) error {
		if _, err := os.Stat(filepath.Join(path, "a", "one")); err == nil {
			return io.ErrClosedPipe
		}
		return file.Sync()
	}
	if err := dir.Put(t.Context(), "a/one", strings.NewReader("content"), 7); !errors.Is(err, ErrNotDurable) || !errors.Is(err, io.ErrClosedPipe) {
		t.Error(err)
	}
	dir.fsync = func(*os.File) error { return io.ErrClosedPipe }
	if err := dir.Put(t.Context(), "a/two", strings.NewReader("content"), 7); err == nil || errors.Is(err, ErrNotDurable) {
		t.Errorf("a file that never got its name: %v", err)
	}
	if objects, err := dir.List(t.Context(), ""); err != nil || keys(objects) != "a/one" {
		t.Errorf("%v, %v", objects, err)
	}
}

func TestDirUnfinished(t *testing.T) {
	path := t.TempDir()
	dir, err := OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	put(t, dir, "a/one", "content")
	for _, name := range []string{"a/one.part", "a/two.part"} {
		if err := os.WriteFile(filepath.Join(path, name), []byte("con"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if objects, err := dir.List(t.Context(), "a/"); err != nil || keys(objects) != "a/one" {
		t.Errorf("list: %v, %v", objects, err)
	}
	if uploads, err := dir.Unfinished(t.Context(), "a/"); err != nil || keys(uploads) != "a/one a/two" {
		t.Errorf("unfinished: %v, %v", uploads, err)
	}
	if err := dir.Discard(t.Context(), "a/one"); err != nil {
		t.Error(err)
	}
	left, _ := os.ReadDir(filepath.Join(path, "a"))
	if len(left) != 2 || left[0].Name() != "one" || left[1].Name() != "two.part" {
		t.Errorf("left: %v", left)
	}
}

func TestDirStaysInside(t *testing.T) {
	path, outside := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "one"), []byte("foreign"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(path, "a")); err != nil {
		t.Fatal(err)
	}
	dir, err := OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	for _, key := range []string{"a/one", "../" + filepath.Base(outside) + "/one"} {
		if err := dir.Delete(t.Context(), key); err == nil {
			t.Errorf("%s: deleted", key)
		}
		if err := dir.Put(t.Context(), key+"2", strings.NewReader("x"), 1); err == nil {
			t.Errorf("%s: written", key)
		}
	}
	if left, _ := os.ReadDir(outside); !slices.ContainsFunc(left, func(e os.DirEntry) bool { return e.Name() == "one" }) || len(left) != 1 {
		t.Errorf("outside: %v", left)
	}
}
