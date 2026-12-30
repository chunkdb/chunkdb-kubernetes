package backup

import (
	"bytes"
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

// holdFor is how long a hold protects a backup. A restore ends its download earlier, or its hold is a remain.
const holdFor = 48 * time.Hour

// held returns the backups that a restore reads now, and the holds that say nothing: too old ones, and those with a date in
// the future, which would protect a backup for longer.
func held(objects []store.Object, now time.Time) (names map[string]bool, old []string) {
	names = map[string]bool{}
	for _, object := range objects {
		name, ok := heldName(object.Key)
		switch {
		case !ok:
		case object.Modified.Add(holdFor).After(now) && !object.Modified.After(now.Add(clockTolerance)):
			names[name] = true
		default:
			old = append(old, object.Key)
		}
	}
	return names, old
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
// A standalone server has only its clock to order backups. One that is dated after made is from a faster run at the same time,
// or its date is in the future because the clock was ahead. It neither counts nor goes.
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
	reading, _ := held(objects, j.Now())
	young := j.Now().Add(-time.Duration(j.Retention.Days) * 24 * time.Hour)
	sound := 0
	for _, candidate := range candidates {
		if made.Origin.Kind == KindServer && candidate.created.After(latest) {
			if candidate.created.After(j.Now().Add(clockTolerance)) {
				j.Log("left alone: %s has a date in the future, so a clock was wrong when it was made", candidate.name)
			}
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
		if reading[record.Name] {
			j.Log("kept for now: a restore reads %s", record.Name)
			continue
		}
		if err := j.remove(ctx, record); err != nil {
			return err
		}
	}
	return nil
}

// remove deletes a backup, unless a restore began to read it just now. A restore writes its hold first and looks for the
// record then, and this looks for a hold after the record is gone. So either the restore finds no record, or this finds
// the hold and puts the record back. Two runs can do this at the same time, so what is gone or back already is right.
func (j *Job) remove(ctx context.Context, record Record) error {
	data, err := j.Store.Get(ctx, record.Name+recordEnding, maxRecordBytes)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := j.Store.Delete(ctx, record.Name+recordEnding); err != nil {
		return err
	}
	objects, err := j.Store.List(ctx, record.Name+".")
	if err != nil {
		return err
	}
	if reading, _ := held(objects, j.Now()); reading[record.Name] {
		j.Log("kept for now: a restore reads %s", record.Name)
		err := j.Store.Put(ctx, record.Name+recordEnding, bytes.NewReader(data), int64(len(data)))
		if err != nil && !errors.Is(err, store.ErrNotDurable) {
			if _, statErr := j.Store.Stat(ctx, record.Name+recordEnding); statErr == nil {
				return nil
			}
		}
		return err
	}
	if err := j.Store.Delete(ctx, record.DataKey()); err != nil {
		return err
	}
	j.Log("deleted the old backup %s", record.Name)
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
	var data, uploads []string
	_, alone := pairs(objects)
	reading, oldHolds := held(objects, j.Now())
	for name, object := range alone {
		// A retention that was killed can have taken the record while a restore still reads the data.
		if object.Modified.Before(limit) && !reading[name] {
			data = append(data, name)
		}
	}
	unfinished, err := j.Store.Unfinished(ctx, origin.folder())
	if err != nil {
		return err
	}
	for _, upload := range unfinished {
		name, isData := strings.CutSuffix(upload.Key, dataEnding)
		if !isData {
			name = strings.TrimSuffix(upload.Key, recordEnding)
		}
		if _, ok := parseName(name); ok && upload.Modified.Before(limit) {
			uploads = append(uploads, upload.Key)
		}
	}
	if len(data)+len(uploads)+len(oldHolds) == 0 {
		return nil
	}
	// With another clock than that of the store, the files of a running job look old.
	if err := j.askStoreClock(ctx, origin); err != nil {
		return err
	}
	for _, name := range data {
		if _, err := j.Store.Stat(ctx, name+recordEnding); !errors.Is(err, store.ErrNotFound) {
			if err != nil {
				return err
			}
			continue
		}
		if err := j.Store.Delete(ctx, name+dataEnding); err != nil {
			return err
		}
		j.Log("deleted the incomplete backup %s", name)
	}
	for _, key := range oldHolds {
		if err := j.Store.Delete(ctx, key); err != nil {
			return err
		}
		j.Log("deleted the old mark of a restore %s", key)
	}
	for _, key := range uploads {
		if err := j.Store.Discard(ctx, key); err != nil {
			return fmt.Errorf("unfinished upload: %w", err)
		}
		j.Log("deleted the unfinished upload of %s", key)
	}
	return nil
}

// askStoreClock compares the clock of the store by the time that it gives to a new object. The object is empty, so it also fits
// into a full volume, and it has the name of a backup without a record, so a later sweep removes it if this run is killed.
func (j *Job) askStoreClock(ctx context.Context, origin Origin) error {
	from := j.Now()
	key := newName(origin, from, random()) + dataEnding
	defer j.takeBack(ctx, key)
	if err := j.Store.Put(ctx, key, bytes.NewReader(nil), 0); err != nil {
		return err
	}
	object, err := j.Store.Stat(ctx, key)
	if err != nil {
		return err
	}
	return sameClock("the store", object.Modified, from, j.Now())
}
