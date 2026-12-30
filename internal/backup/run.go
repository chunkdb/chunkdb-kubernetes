// Package backup copies a server into a store and keeps the store tidy.
//
// A backup is two objects: <name>.ckst with the data and <name>.json, the Record. The record is written last,
// after the data was checked and the store confirmed it. A backup without a sound record counts nowhere.
package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

// Streamed is what the client knows after a whole stream.
type Streamed struct {
	// GroupID is the group that the server is a member of. It is empty for a standalone server.
	GroupID              string
	Tables, Files, Bytes uint64
}

// Job makes one backup.
type Job struct {
	// Stream writes a backup to w. scratch is a private directory for its temporary files.
	// An error means that w has nothing to use. Without an error the stream was complete.
	Stream func(ctx context.Context, scratch string, w io.Writer) (Streamed, error)
	// Check makes all checks of a restore.
	Check     func(ctx context.Context, file, scratch string) (Checked, error)
	Store     store.Store
	Retention Retention
	// Staging is a directory with space for twice the backup.
	Staging string
	// Timeout limits each run. Remains that are older belong to no run.
	Timeout time.Duration
	Now     func() time.Time
	Log     func(format string, args ...any)
}

// ErrRetention means that the new backup is complete, but old ones could not be deleted.
var ErrRetention = errors.New("the new backup is complete, but the deletion of old ones failed")

// Run makes a backup, then applies the retention. The Record is that of a complete backup if the error is nil or ErrRetention.
func (j *Job) Run(ctx context.Context) (Record, error) {
	ctx, cancel := context.WithTimeout(ctx, j.Timeout)
	defer cancel()
	made, err := j.backUp(ctx)
	if err != nil {
		return Record{}, err
	}
	j.Log("the backup %s is complete, %d bytes", made.Name, made.SizeBytes)
	if err := j.prune(ctx, made); err != nil {
		return made, fmt.Errorf("%w: %w", ErrRetention, err)
	}
	return made, nil
}

func (j *Job) backUp(ctx context.Context) (Record, error) {
	// A private directory, because the server's tools refuse one that others can write.
	staging, err := os.MkdirTemp(j.Staging, "backup-")
	if err != nil {
		return Record{}, fmt.Errorf("staging: %w", err)
	}
	defer os.RemoveAll(staging)

	path := filepath.Join(staging, "backup"+dataEnding)
	streamed, err := j.stage(ctx, path, staging)
	if err != nil {
		return Record{}, fmt.Errorf("download: %w", err)
	}
	checked, err := j.Check(ctx, path, staging)
	if err != nil {
		return Record{}, fmt.Errorf("check: %w", err)
	}
	if checked.Tables != streamed.Tables || checked.Files != streamed.Files || checked.Bytes != streamed.Bytes {
		return Record{}, fmt.Errorf("check: the tool saw %d tables, %d files and %d bytes, but the server sent %d, %d and %d",
			checked.Tables, checked.Files, checked.Bytes, streamed.Tables, streamed.Files, streamed.Bytes)
	}

	file, err := os.Open(path)
	if err != nil {
		return Record{}, fmt.Errorf("staging: %w", err)
	}
	defer file.Close()
	record, err := describe(file, streamed, checked)
	if err != nil {
		return Record{}, fmt.Errorf("staging: %w", err)
	}
	if err := j.sweep(ctx, record.Origin); err != nil {
		// Remains only take space.
		j.Log("remains of interrupted backups stay: %v", err)
	}
	return j.publish(ctx, record, file)
}

func (j *Job) stage(ctx context.Context, path, scratch string) (Streamed, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return Streamed{}, err
	}
	streamed, err := j.Stream(ctx, scratch, file)
	return streamed, errors.Join(err, file.Close())
}

// describe makes the record of a checked file and leaves the file at its start.
func describe(file *os.File, streamed Streamed, checked Checked) (Record, error) {
	origin := Origin{Kind: KindGroup, ID: streamed.GroupID, Term: checked.Term, Index: checked.Index}
	if streamed.GroupID == "" {
		// A standalone server that was restored from a member still names the group of that copy. It is none of its members.
		id, err := directoryID(file)
		if err != nil {
			return Record{}, err
		}
		origin = Origin{Kind: KindServer, ID: id}
	} else if checked.GroupID != streamed.GroupID {
		return Record{}, fmt.Errorf("the backup is from the group %q, but the server is a member of %q", checked.GroupID, streamed.GroupID)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return Record{}, err
	}
	digest := sha256.New()
	size, err := io.Copy(digest, file)
	if err != nil {
		return Record{}, err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return Record{}, err
	}
	var random [8]byte
	_, _ = rand.Read(random[:])
	return Record{
		Format: recordFormat, Name: newName(origin, checked.CreatedAt, hex.EncodeToString(random[:])),
		SizeBytes: size, SHA256: hex.EncodeToString(digest.Sum(nil)),
		CreatedAt: checked.CreatedAt, Origin: origin, Tables: checked.Tables,
	}, nil
}

// publish uploads the data, then the record, and at the end reads both back.
func (j *Job) publish(ctx context.Context, record Record, file *os.File) (Record, error) {
	uploadErr := j.Store.Put(ctx, record.DataKey(), file, record.SizeBytes)
	// If only the answer was lost, the object is there. It appears whole or not at all, and no other run uses its name.
	found, err := j.Store.Stat(ctx, record.DataKey())
	if err == nil && found.Size != record.SizeBytes {
		err = fmt.Errorf("the store has %d bytes instead of %d", found.Size, record.SizeBytes)
	}
	if err != nil {
		j.takeBack(ctx, record)
		return Record{}, fmt.Errorf("upload: %w", errors.Join(uploadErr, err))
	}

	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return Record{}, err
	}
	data = append(data, '\n')
	uploadErr = j.Store.Put(ctx, record.Name+recordEnding, bytes.NewReader(data), int64(len(data)))
	// From here on the data stays, because the record may be there. A later run removes it if it is not.
	loaded, err := Load(ctx, j.Store, record.Name)
	if err == nil && loaded != record {
		err = errors.New("the store returned another record than the one written")
	}
	if err != nil {
		return Record{}, fmt.Errorf("the store did not confirm the backup %s: %w", record.Name, errors.Join(uploadErr, err))
	}
	return record, nil
}

// takeBack removes the data of this run, which has no record yet. It also works after the end of ctx.
func (j *Job) takeBack(ctx context.Context, record Record) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := errors.Join(j.Store.Delete(ctx, record.DataKey()), j.Store.Discard(ctx, record.DataKey())); err != nil {
		j.Log("a later run removes the incomplete backup %s: %v", record.Name, err)
	}
}
