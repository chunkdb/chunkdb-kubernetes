package backup

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

// Retention keeps a backup that either rule keeps.
type Retention struct {
	// Keep is the number of the newest complete backups to keep. It is at least 1.
	Keep int
	// Days keeps all complete backups that are younger.
	Days int
}

// pairs returns the names in a folder that have both files, and those that have only the data.
func pairs(objects []store.Object) (complete []position, alone map[string]store.Object) {
	records := map[string]bool{}
	alone = map[string]store.Object{}
	for _, object := range objects {
		if name, ok := strings.CutSuffix(object.Key, recordEnding); ok {
			records[name] = true
		}
	}
	for _, object := range objects {
		name, ok := strings.CutSuffix(object.Key, dataEnding)
		if !ok {
			continue
		}
		p, ok := parseName(name)
		if !ok {
			continue
		}
		if records[name] {
			complete = append(complete, p)
		} else {
			alone[name] = object
		}
	}
	return complete, alone
}

// prune deletes old backups of one origin. made is the backup of this run, which always stays.
//
// Each deleted backup is read first: the store must hold a sound record of this program for it.
// The record goes before the data, so an interruption leaves an incomplete backup and not a broken one.
//
// A standalone server has only its clock to order backups. One that is dated after made comes from a time when this clock was ahead.
// It says nothing about its age, so it neither counts nor goes. People have to decide.
func (j *Job) prune(ctx context.Context, made Record, began time.Time) error {
	objects, err := j.Store.List(ctx, made.Origin.folder())
	if err != nil {
		return err
	}
	candidates, _ := pairs(objects)
	i := slices.IndexFunc(candidates, func(p position) bool { return p.name == made.Name })
	if i < 0 {
		return errors.New("the store does not list the new backup, so no old one is deleted")
	}
	latest := candidates[i].created
	for _, object := range objects {
		if object.Key == made.DataKey() {
			if err := sameClock("the store", object.Modified, began, j.Now()); err != nil {
				return err
			}
		}
	}
	slices.SortFunc(candidates, func(a, b position) int { return b.compare(a) })
	young := j.Now().Add(-time.Duration(j.Retention.Days) * 24 * time.Hour)
	sound := 0
	for _, candidate := range candidates {
		if made.Origin.Kind == KindServer && candidate.created.After(latest) {
			j.Log("left alone: %s is dated after the new backup, so the clock was wrong; delete it if you do not need it", candidate.name)
			continue
		}
		if sound >= j.Retention.Keep && j.Retention.Days > 0 && candidate.created.After(young) {
			continue
		}
		record, err := Load(ctx, j.Store, candidate.name)
		if errors.Is(err, ErrIncomplete) {
			j.Log("left alone: %v", err)
			continue
		}
		if err != nil {
			return err
		}
		sound++
		if sound <= j.Retention.Keep || record.Name == made.Name {
			continue
		}
		if err := j.Store.Delete(ctx, record.Name+recordEnding); err != nil {
			return err
		}
		if err := j.Store.Delete(ctx, record.DataKey()); err != nil {
			return err
		}
		j.Log("deleted the old backup %s", record.Name)
	}
	return nil
}

// sweep removes what interrupted runs left in the folder of one origin. No run takes longer than Timeout,
// so anything much older belongs to none. A run whose file goes away all the same fails, because it looks at its backup at the end.
func (j *Job) sweep(ctx context.Context, origin Origin) error {
	limit := j.Now().Add(-j.Timeout - time.Hour)
	objects, err := j.Store.List(ctx, origin.folder())
	if err != nil {
		return err
	}
	_, alone := pairs(objects)
	for name, object := range alone {
		if !object.Modified.Before(limit) {
			continue
		}
		if _, err := j.Store.Stat(ctx, name+recordEnding); !errors.Is(err, store.ErrNotFound) {
			if err != nil {
				return err
			}
			continue
		}
		if err := j.Store.Delete(ctx, object.Key); err != nil {
			return err
		}
		j.Log("deleted the incomplete backup %s", name)
	}
	uploads, err := j.Store.Unfinished(ctx, origin.folder())
	if err != nil {
		return err
	}
	for _, upload := range uploads {
		name, isData := strings.CutSuffix(upload.Key, dataEnding)
		if !isData {
			name = strings.TrimSuffix(upload.Key, recordEnding)
		}
		if _, ok := parseName(name); !ok || !upload.Modified.Before(limit) {
			continue
		}
		if err := j.Store.Discard(ctx, upload.Key); err != nil {
			return fmt.Errorf("unfinished upload: %w", err)
		}
		j.Log("deleted the unfinished upload of %s", upload.Key)
	}
	return nil
}
