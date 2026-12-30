package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

const (
	// workPrefix begins the name of the directory beside the data directory where a restore works. Only restores use it.
	workPrefix = "chunkdb-restore.work-"
	// lockName is the file beside the data directory that a restore locks. It stays, because its removal could let two in.
	lockName = "chunkdb-restore.lock"
	// markName is the file beside the data directory that names the backup in it.
	markName = "chunkdb-restore.json"

	// MaxRestoreTimeout is the longest time for a restore. It is shorter than the time that a hold protects a backup.
	MaxRestoreTimeout = holdFor - time.Hour
)

// ErrOccupied means that the data directory has files that did not come from this backup. Nothing was changed.
var ErrOccupied = errors.New("the data directory is not empty")

// ErrLocked means that another restore works on this volume.
var ErrLocked = errors.New("another restore works on this volume")

// note is the content of the file markName. The ID is that of the data directory, which chunkdb_restore makes anew each
// time. It tells the restored directory from one that a server made there itself.
type note struct {
	Record
	DirectoryID string `json:"directoryID"`
}

// Restore puts one backup into an empty data directory.
//
// It works in a directory beside the data directory and gives it its name at the end, in one step. So the data directory
// is absent or complete at each moment, and a repeat after a kill never has to delete anything there.
type Restore struct {
	Store store.Store
	// Name is that of the Record.
	Name string
	// DataDir is absent or empty. Its parent has space for two copies of the backup.
	DataDir string
	// Staging has space for the downloaded file. Empty takes the parent of DataDir.
	Staging string
	// Unpack makes a data directory from a file, with all checks, and returns what the tool printed.
	Unpack func(ctx context.Context, file, target, scratch string) (string, error)
	// Prepare changes the data directory before it gets its name. It can be nil.
	Prepare func(ctx context.Context, dataDir, scratch string) error
	Timeout time.Duration
	Log     func(format string, args ...any)
}

// Unpacker runs chunkdb_restore, which checks the whole backup before it writes.
func Unpacker(program string) func(ctx context.Context, file, target, scratch string) (string, error) {
	return func(ctx context.Context, file, target, scratch string) (string, error) {
		return runTool(ctx, scratch, program, file, target)
	}
}

// Administrator runs chunkdb_admin set-administrator, because nobody may know the passwords in the backup any more.
func Administrator(program, user, passwordFile string) func(ctx context.Context, dataDir, scratch string) error {
	return func(ctx context.Context, dataDir, scratch string) error {
		_, err := runTool(ctx, scratch, program, "--data-dir", dataDir, "set-administrator", user, "--password-file", passwordFile)
		return err
	}
}

// Run restores the backup and returns its record. If the data directory already has this backup, it changes nothing.
func (r *Restore) Run(ctx context.Context) (Record, error) {
	ctx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	parent := filepath.Dir(r.DataDir)
	volume, unlock, err := lock(filepath.Join(parent, lockName))
	if err != nil {
		return Record{}, err
	}
	defer unlock()
	// The lock is here, so these are from runs that were killed.
	remains, err := filepath.Glob(filepath.Join(parent, workPrefix+"*"))
	if err != nil {
		return Record{}, err
	}
	staging := ""
	if r.Staging != "" {
		// Restores into other volumes can use the same place, so the name belongs to this volume.
		staging = filepath.Join(r.Staging, "chunkdb-restore-"+volume)
		remains = append(remains, staging)
	}
	for _, name := range remains {
		if err := os.RemoveAll(name); err != nil {
			return Record{}, err
		}
	}
	if done, err := r.finished(parent); err != nil || done.Name != "" {
		return done, err
	}
	record, err := Load(ctx, r.Store, r.Name)
	if err != nil {
		return Record{}, err
	}

	// A note without its data is from a run that was killed right before its end.
	if err := os.RemoveAll(filepath.Join(parent, markName)); err != nil {
		return Record{}, err
	}
	work, err := os.MkdirTemp(parent, workPrefix)
	if err != nil {
		return Record{}, err
	}
	defer os.RemoveAll(work)
	if staging == "" {
		staging = work
	} else {
		if err := os.Mkdir(staging, 0o700); err != nil {
			return Record{}, err
		}
		defer os.RemoveAll(staging)
	}

	file := filepath.Join(staging, "backup"+dataEnding)
	if err := r.download(ctx, record, file); err != nil {
		return Record{}, fmt.Errorf("download: %w", err)
	}
	restored := filepath.Join(work, "data")
	output, err := r.Unpack(ctx, file, restored, staging)
	if err != nil {
		return Record{}, fmt.Errorf("restore: %w", err)
	}
	if record.Origin.Kind == KindGroup {
		group, term, index, err := parseOrigin(output)
		if err != nil || group != record.Origin.ID || term != record.Origin.Term || index != record.Origin.Index {
			return Record{}, errors.Join(fmt.Errorf("restore: the backup is from the group %q, term %d and index %d, and not from the position in its record", group, term, index), err)
		}
	}
	if r.Prepare != nil {
		if err := r.Prepare(ctx, restored, staging); err != nil {
			return Record{}, fmt.Errorf("administrator: %w", err)
		}
	}
	return record, r.publish(parent, restored, record)
}

// finished returns the record of this backup if the data directory already has it.
func (r *Restore) finished(parent string) (Record, error) {
	entries, err := os.ReadDir(r.DataDir)
	if errors.Is(err, os.ErrNotExist) || err == nil && len(entries) == 0 {
		return Record{}, nil
	}
	if err != nil {
		return Record{}, err
	}
	var n note
	data, err := os.ReadFile(filepath.Join(parent, markName))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return Record{}, err
	}
	id, idErr := idOf(r.DataDir)
	if idErr != nil && !errors.Is(idErr, os.ErrNotExist) {
		return Record{}, idErr
	}
	if err != nil || json.Unmarshal(data, &n) != nil || n.Name != r.Name || id == "" || n.DirectoryID != id {
		return Record{}, fmt.Errorf("%w: %s", ErrOccupied, r.DataDir)
	}
	r.Log("%s has the backup %s already", r.DataDir, r.Name)
	return n.Record, nil
}

// idOf reads the ID of a data directory. It is empty if there is no manifest that holds one.
func idOf(directory string) (string, error) {
	file, err := os.Open(filepath.Join(directory, "chunkdb.manifest"))
	if err != nil {
		return "", err
	}
	defer file.Close()
	start, err := io.ReadAll(io.LimitReader(file, manifestStart))
	return manifestID(start), err
}

// lock takes the volume for this run and returns the random name in the file. The system releases it when the program ends in
// any way.
func lock(name string) (volume string, unlock func(), err error) {
	file, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return "", nil, err
	}
	fail := func(err error) (string, func(), error) {
		_ = file.Close()
		return "", nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = ErrLocked
		}
		return fail(err)
	}
	present, err := io.ReadAll(io.LimitReader(file, 64))
	if err != nil {
		return fail(err)
	}
	if volume = string(present); !volumePattern.MatchString(volume) {
		volume = random()
		if err := errors.Join(file.Truncate(0), writeAt(file, volume), file.Sync()); err != nil {
			return fail(err)
		}
	}
	return volume, func() { _ = file.Close() }, nil
}

func writeAt(file *os.File, text string) error {
	_, err := file.WriteAt([]byte(text), 0)
	return err
}

var volumePattern = regexp.MustCompile(`^[0-9a-f]{16}$`)

// download reads the file of the backup and compares it with the record. A hold keeps the retention away meanwhile.
func (r *Restore) download(ctx context.Context, record Record, target string) error {
	hold := record.Name + "." + random() + holdEnding
	text := []byte("a restore reads this backup\n")
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if err := errors.Join(r.Store.Delete(ctx, hold), r.Store.Discard(ctx, hold)); err != nil {
			r.Log("%s stays, and a later backup deletes it: %v", hold, err)
		}
	}()
	if err := r.Store.Put(ctx, hold, bytes.NewReader(text), int64(len(text))); err != nil {
		// The store can be readable only. If the retention deletes the backup now, this download fails and nothing worse.
		r.Log("the backup is not protected while it is read: %v", err)
	}
	// Only now, see Job.remove.
	if _, err := Load(ctx, r.Store, record.Name); err != nil {
		return err
	}

	from, err := r.Store.Open(ctx, record.DataKey())
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	digest := sha256.New()
	size, err := io.Copy(io.MultiWriter(to, digest), io.LimitReader(from, record.SizeBytes+1))
	if err := errors.Join(err, to.Close()); err != nil {
		return err
	}
	if got := hex.EncodeToString(digest.Sum(nil)); size != record.SizeBytes || got != record.SHA256 {
		return fmt.Errorf("the file has %d bytes with the SHA-256 sum %s, and its record says %d bytes with %s", size, got, record.SizeBytes, record.SHA256)
	}
	r.Log("downloaded %s, %d bytes", record.Name, size)
	return nil
}

// publish notes the backup and gives the directory its name. The note comes first, so a directory without one is foreign.
func (r *Restore) publish(parent, restored string, record Record) error {
	id, err := idOf(restored)
	if err == nil && id == "" {
		err = errors.New("the restored directory has no ID")
	}
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(note{record, id}, "", "  ")
	if err != nil {
		return err
	}
	mark := filepath.Join(filepath.Dir(restored), markName)
	if err := writeSynced(mark, append(data, '\n')); err != nil {
		return err
	}
	if err := os.Rename(mark, filepath.Join(parent, markName)); err != nil {
		return err
	}
	if err := syncDirectory(parent); err != nil {
		return err
	}
	// This removes an empty directory and fails for every other one.
	if err := os.Remove(r.DataDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Rename(restored, r.DataDir); err != nil {
		return err
	}
	if err := syncDirectory(parent); err != nil {
		return err
	}
	r.Log("%s has the backup %s", r.DataDir, record.Name)
	return nil
}

func writeSynced(name string, data []byte) error {
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

func syncDirectory(name string) error {
	directory, err := os.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
