package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

// recordFormat is the version of Record. A reader refuses any other.
const recordFormat = 1

const maxRecordBytes = 64 << 10

// Record is the JSON file of a backup. It is written last, and a backup without it is incomplete.
type Record struct {
	Format int `json:"format"`
	// Name is the key of the backup in the store, without an ending.
	Name string `json:"name"`
	// SizeBytes and SHA256 are those of the file <name>.ckst, which chunkdb_restore reads.
	SizeBytes int64  `json:"sizeBytes"`
	SHA256    string `json:"sha256"`
	// CreatedAt is the time at which the server made the backup.
	CreatedAt time.Time `json:"createdAt"`
	Origin    Origin    `json:"origin"`
	Tables    uint64    `json:"tables"`
}

// Result is what a finished job leaves for the operator.
type Result struct {
	Record
	// Problem is why old backups could not be deleted. The new one is complete all the same.
	Problem string `json:"problem,omitempty"`
}

// DataKey is the key of the backup stream.
func (r Record) DataKey() string { return r.Name + dataEnding }

// ErrIncomplete means that a backup must not be used.
var ErrIncomplete = errors.New("incomplete backup")

var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Load reads the record of a backup and checks that its file is there with the right size.
// It returns ErrIncomplete if the store answers and the backup is not complete. SHA256 has to be checked with the content.
func Load(ctx context.Context, from store.Store, name string) (Record, error) {
	p, ok := parseName(name)
	if !ok {
		return Record{}, fmt.Errorf("%q is not the name of a backup", name)
	}
	incomplete := func(reason string) (Record, error) {
		return Record{}, fmt.Errorf("%w: %s %s", ErrIncomplete, name, reason)
	}
	data, err := from.Get(ctx, name+recordEnding, maxRecordBytes)
	if errors.Is(err, store.ErrNotFound) {
		return incomplete("has no " + recordEnding + " file")
	}
	if err != nil {
		return Record{}, err
	}
	var record Record
	if err := json.Unmarshal(data, &record); err != nil {
		return incomplete("has a damaged " + recordEnding + " file")
	}
	if record.Format != recordFormat {
		return incomplete(fmt.Sprintf("has a %s file of the unknown format %d", recordEnding, record.Format))
	}
	if record.Name != name || !sha256Pattern.MatchString(record.SHA256) || record.SizeBytes <= 0 ||
		!strings.HasPrefix(name, record.Origin.folder()) || record.Origin.Term != p.term || record.Origin.Index != p.index {
		return incomplete("has a " + recordEnding + " file that does not belong to it")
	}
	file, err := from.Stat(ctx, record.DataKey())
	if errors.Is(err, store.ErrNotFound) {
		return incomplete("has no " + dataEnding + " file")
	}
	if err != nil {
		return Record{}, err
	}
	if file.Size != record.SizeBytes {
		return incomplete(fmt.Sprintf("has a %s file of %d bytes instead of %d", dataEnding, file.Size, record.SizeBytes))
	}
	return record, nil
}
