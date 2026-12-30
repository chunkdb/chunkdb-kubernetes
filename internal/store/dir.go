package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
)

// unfinished is the ending of a file while it is written.
const unfinished = ".part"

// Dir is a store in a directory, for example on a mounted volume.
type Dir struct {
	root *os.Root
	// fsync is (*os.File).Sync, except in tests.
	fsync func(*os.File) error
}

// OpenDir opens an existing directory.
func OpenDir(name string) (*Dir, error) {
	root, err := os.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	return &Dir{root, (*os.File).Sync}, nil
}

// Close ends the use of the directory.
func (d *Dir) Close() error { return d.root.Close() }

// Put writes a file beside its place, syncs it and renames it.
func (d *Dir) Put(ctx context.Context, key string, body Body, size int64) (err error) {
	if err := d.makeParents(path.Dir(key)); err != nil {
		return err
	}
	part := key + unfinished
	file, err := d.root.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = d.root.Remove(part)
		}
	}()
	written, err := io.Copy(file, withContext{ctx, io.LimitReader(body, size+1)})
	if err == nil && written != size {
		err = fmt.Errorf("write %s: %d bytes instead of %d", key, written, size)
	}
	if err == nil {
		err = d.fsync(file)
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	if _, err := d.root.Lstat(key); err == nil {
		return fmt.Errorf("%s exists already", key)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := d.root.Rename(part, key); err != nil {
		return err
	}
	if err := d.sync(path.Dir(key)); err != nil {
		return fmt.Errorf("%w: %w", ErrNotDurable, err)
	}
	return nil
}

// makeParents creates the missing directories and makes each of them durable.
func (d *Dir) makeParents(name string) error {
	if name == "." {
		return nil
	}
	if err := d.makeParents(path.Dir(name)); err != nil {
		return err
	}
	if err := d.root.Mkdir(name, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return d.sync(path.Dir(name))
}

func (d *Dir) sync(name string) error {
	directory, err := d.root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(d.fsync(directory), directory.Close())
}

// Stat describes a file.
func (d *Dir) Stat(_ context.Context, key string) (Object, error) {
	info, err := d.root.Lstat(key)
	if err != nil {
		return Object{}, notFound(err)
	}
	if !info.Mode().IsRegular() {
		return Object{}, fmt.Errorf("%s is no regular file", key)
	}
	return Object{Key: key, Size: info.Size(), Modified: info.ModTime()}, nil
}

// Get reads a file.
func (d *Dir) Get(ctx context.Context, key string, limit int64) ([]byte, error) {
	file, err := d.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return readAll(file, limit)
}

// Open opens a file for reading.
func (d *Dir) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	file, err := d.root.Open(key)
	if err != nil {
		return nil, notFound(err)
	}
	return struct {
		io.Reader
		io.Closer
	}{withContext{ctx, file}, file}, nil
}

// List walks through the directory. It follows no links.
func (d *Dir) List(ctx context.Context, prefix string) ([]Object, error) {
	objects, err := d.walk(ctx, prefix)
	return slices.DeleteFunc(objects, func(o Object) bool { return strings.HasSuffix(o.Key, unfinished) }), err
}

// Unfinished returns the files that Put did not rename.
func (d *Dir) Unfinished(ctx context.Context, prefix string) ([]Object, error) {
	objects, err := d.walk(ctx, prefix)
	objects = slices.DeleteFunc(objects, func(o Object) bool { return !strings.HasSuffix(o.Key, unfinished) })
	for i := range objects {
		objects[i].Key = strings.TrimSuffix(objects[i].Key, unfinished)
	}
	return objects, err
}

func (d *Dir) walk(ctx context.Context, prefix string) ([]Object, error) {
	start := "."
	if end := strings.LastIndexByte(prefix, '/'); end >= 0 {
		start = prefix[:end]
	}
	var objects []Object
	err := fs.WalkDir(d.root.FS(), start, func(name string, entry fs.DirEntry, err error) error {
		// Another run can delete a file meanwhile.
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err := errors.Join(err, ctx.Err()); err != nil {
			return err
		}
		if !entry.Type().IsRegular() || !strings.HasPrefix(name, prefix) {
			return nil
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		objects = append(objects, Object{Key: name, Size: info.Size(), Modified: info.ModTime()})
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(objects, func(a, b Object) int { return strings.Compare(a.Key, b.Key) })
	return objects, nil
}

// Delete removes a file.
func (d *Dir) Delete(_ context.Context, key string) error {
	err := d.root.Remove(key)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return errors.Join(err, d.sync(path.Dir(key)))
}

// Discard removes the file of a Put that did not end.
func (d *Dir) Discard(ctx context.Context, key string) error {
	return d.Delete(ctx, key+unfinished)
}

// withContext ends a long copy when its context ends.
type withContext struct {
	ctx context.Context
	r   io.Reader
}

func (r withContext) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
