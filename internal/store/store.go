// Package store keeps files in a bucket or in a directory.
package store

import (
	"context"
	"errors"
	"io"
	"os"
	"time"
)

// ErrNotFound means that the store answered and has no such object.
var ErrNotFound = errors.New("no such object")

// ErrNotDurable means that an object is there, but a crash of the machine can still take it away.
var ErrNotDurable = errors.New("the object is not durable")

// Object is a file in a store.
type Object struct {
	Key      string
	Size     int64
	Modified time.Time
}

// Body is what Put reads. *os.File and *bytes.Reader have these methods.
type Body interface {
	io.ReadSeeker
	io.ReaderAt
}

// Store is a flat set of objects. A key has parts with a slash between them.
//
// An object appears whole or not at all. Nobody sees a part of one, also after a crash.
type Store interface {
	// Put writes an object. Without an error the store has confirmed every byte.
	// After an error the object can exist all the same, for example if only the answer was lost. Stat tells.
	// After ErrNotDurable that is not enough: the object must not be used.
	Put(ctx context.Context, key string, body Body, size int64) error
	Stat(ctx context.Context, key string) (Object, error)
	// Get reads a small object. A larger one than limit is an error.
	Get(ctx context.Context, key string, limit int64) ([]byte, error)
	// Open reads an object of any size. The reader gives an error if it ends early.
	Open(ctx context.Context, key string) (io.ReadCloser, error)
	// List returns the objects whose key begins with prefix, sorted by key.
	List(ctx context.Context, prefix string) ([]Object, error)
	// Delete removes an object. It is no error if there is none.
	Delete(ctx context.Context, key string) error

	// Unfinished returns the uploads below prefix that never became an object. Modified is the time of the start or of the last write.
	Unfinished(ctx context.Context, prefix string) ([]Object, error)
	// Discard removes all unfinished uploads of a key and no object.
	Discard(ctx context.Context, key string) error
}

// readAll reads at most limit bytes.
func readAll(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("the object is too large")
	}
	return data, nil
}

func notFound(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	}
	return err
}
