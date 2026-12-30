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
	made, began, doubt, err := j.backUp(ctx)
	if err != nil {
		return Record{}, err
	}
	j.Log("the backup %s is complete, %d bytes", made.Name, made.SizeBytes)
	if doubt == nil {
		doubt = j.prune(ctx, made, began)
	}
	if err := doubt; err != nil {
		return made, fmt.Errorf("%w: %w", ErrRetention, err)
	}
	return made, nil
}

// clockTolerance is what the clocks of the server, the store and this job can differ.
const clockTolerance = 15 * time.Minute

// errClock means that a clock is wrong, so nothing may be deleted.
var errClock = errors.New("nothing is deleted")

// sameClock compares a moment of another clock with the time in which it was, by this clock. Old backups are found by their time,
// so with a wrong clock nobody knows which ones are old.
func sameClock(whose string, moment, from, to time.Time) error {
	if moment.Before(from.Add(-clockTolerance)) || moment.After(to.Add(clockTolerance)) {
		return fmt.Errorf("the clock of %s says %s and the clock of this job %s, so %w",
			whose, moment.UTC().Format(time.RFC3339), to.UTC().Format(time.RFC3339), errClock)
	}
	return nil
}

// backUp makes the backup. began is the start by the clock of this job, and doubt says why nothing may be deleted.
func (j *Job) backUp(ctx context.Context) (made Record, began time.Time, doubt, err error) {
	began = j.Now()
	fail := func(err error) (Record, time.Time, error, error) { return Record{}, began, nil, err }
	// A private directory, because the server's tools refuse one that others can write.
	staging, err := os.MkdirTemp(j.Staging, "backup-")
	if err != nil {
		return fail(fmt.Errorf("staging: %w", err))
	}
	defer os.RemoveAll(staging)

	path := filepath.Join(staging, "backup"+dataEnding)
	streamed, err := j.stage(ctx, path, staging)
	staged := j.Now()
	if err != nil {
		return fail(fmt.Errorf("download: %w", err))
	}
	checked, err := j.Check(ctx, path, staging)
	if err != nil {
		return fail(fmt.Errorf("check: %w", err))
	}
	if checked.Tables != streamed.Tables || checked.Files != streamed.Files || checked.Bytes != streamed.Bytes {
		return fail(fmt.Errorf("check: the tool saw %d tables, %d files and %d bytes, but the server sent %d, %d and %d",
			checked.Tables, checked.Files, checked.Bytes, streamed.Tables, streamed.Files, streamed.Bytes))
	}

	file, err := os.Open(path)
	if err != nil {
		return fail(fmt.Errorf("staging: %w", err))
	}
	defer file.Close()
	record, err := describe(file, streamed, checked)
	if err != nil {
		return fail(fmt.Errorf("staging: %w", err))
	}
	if doubt = sameClock("the server", record.CreatedAt, began, staged); doubt == nil {
		if err := j.sweep(ctx, record.Origin); errors.Is(err, errClock) {
			doubt = err
		} else if err != nil {
			// Remains only take space.
			j.Log("remains of interrupted backups stay: %v", err)
		}
	}
	if err := j.publish(ctx, record, file); err != nil {
		return fail(err)
	}
	return record, began, doubt, nil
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
	return Record{
		Format: recordFormat, Name: newName(origin, checked.CreatedAt, random()),
		SizeBytes: size, SHA256: hex.EncodeToString(digest.Sum(nil)),
		CreatedAt: checked.CreatedAt, Origin: origin, Tables: checked.Tables,
	}, nil
}

func random() string {
	var bits [8]byte
	_, _ = rand.Read(bits[:])
	return hex.EncodeToString(bits[:])
}

// publish uploads the data, then the record, and at the end reads both back.
func (j *Job) publish(ctx context.Context, record Record, file *os.File) error {
	uploadErr := j.Store.Put(ctx, record.DataKey(), file, record.SizeBytes)
	if errors.Is(uploadErr, store.ErrNotDurable) {
		j.takeBack(ctx, record.DataKey())
		return fmt.Errorf("upload: %w", uploadErr)
	}
	// If only the answer was lost, the object is there. It appears whole or not at all, and no other run uses its name.
	found, err := j.Store.Stat(ctx, record.DataKey())
	if err == nil && found.Size != record.SizeBytes {
		err = fmt.Errorf("the store has %d bytes instead of %d", found.Size, record.SizeBytes)
	}
	if err != nil {
		j.takeBack(ctx, record.DataKey())
		return fmt.Errorf("upload: %w", errors.Join(uploadErr, err))
	}

	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	uploadErr = j.Store.Put(ctx, record.Name+recordEnding, bytes.NewReader(data), int64(len(data)))
	if errors.Is(uploadErr, store.ErrNotDurable) {
		// The record goes first, so that no data is missing in a backup that looks complete.
		j.takeBack(ctx, record.Name+recordEnding, record.DataKey())
		return fmt.Errorf("upload: %w", uploadErr)
	}
	// From here on the data stays, because the record may be there. A later run removes it if it is not.
	loaded, err := Load(ctx, j.Store, record.Name)
	if err == nil && loaded != record {
		err = errors.New("the store returned another record than the one written")
	}
	if err != nil {
		return fmt.Errorf("the store did not confirm the backup %s: %w", record.Name, errors.Join(uploadErr, err))
	}
	return nil
}

// takeBack removes objects of this run in their order. It also works after the end of ctx.
func (j *Job) takeBack(ctx context.Context, keys ...string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	for _, key := range keys {
		if err := errors.Join(j.Store.Delete(ctx, key), j.Store.Discard(ctx, key)); err != nil {
			j.Log("%s stays: %v", key, err)
			return
		}
	}
}
