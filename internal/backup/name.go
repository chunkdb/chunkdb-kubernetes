package backup

import (
	"cmp"
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// Endings of the two objects of a backup.
const (
	dataEnding   = ".ckst"
	recordEnding = ".json"
	// holdEnding marks a backup that a restore reads now: <name>.<random>.hold.
	holdEnding = ".hold"
)

const timeLayout = "20060102T150405Z"

// Origin says what a backup is a copy of. Backups of one origin share a folder, and retention looks only there.
//
// The ID is random and is inside the backup itself, so two servers with one name never share a folder.
type Origin struct {
	// Kind is "group" for a member of a replication group and "server" for a standalone server.
	Kind string `json:"kind"`
	// ID is the ID of the group, or of the data directory of the server.
	ID string `json:"id"`
	// Term and Index are the last log entry of the group in the backup. They are zero for a standalone server.
	Term  uint64 `json:"term,omitempty"`
	Index uint64 `json:"index,omitempty"`
}

// The kinds of an origin.
const (
	KindGroup  = "group"
	KindServer = "server"
)

func (o Origin) folder() string { return o.Kind + "-" + o.ID + "/" }

// position orders the backups of one origin.
type position struct {
	term, index uint64
	created     time.Time
	name        string
}

// compare puts the older data first. In a group the log decides, because the clocks of the members can differ.
func (p position) compare(q position) int {
	return cmp.Or(cmp.Compare(p.term, q.term), cmp.Compare(p.index, q.index), p.created.Compare(q.created), cmp.Compare(p.name, q.name))
}

// newName is the name of a backup: its folder, the time, the log position and a random end, so that no two runs share a name.
func newName(origin Origin, created time.Time, random string) string {
	name := origin.folder() + created.UTC().Format(timeLayout)
	if origin.Kind == KindGroup {
		name += fmt.Sprintf("-t%d-i%d", origin.Term, origin.Index)
	}
	return name + "-" + random
}

// heldName is the backup that a hold belongs to.
func heldName(key string) (string, bool) {
	match := holdPattern.FindStringSubmatch(key)
	if match == nil {
		return "", false
	}
	_, ok := parseName(match[1])
	return match[1], ok
}

var holdPattern = regexp.MustCompile(`^(.+)\.[0-9a-f]{16}\.hold$`)

var namePattern = regexp.MustCompile(`^(group|server)-[0-9a-f]{32}/([0-9]{8}T[0-9]{6}Z)(?:-t([0-9]+)-i([0-9]+))?-[0-9a-f]{16}$`)

// parseName refuses every name that newName does not make, so that foreign objects stay out of everything.
func parseName(name string) (position, bool) {
	match := namePattern.FindStringSubmatch(name)
	if match == nil || (match[1] == KindGroup) != (match[3] != "") {
		return position{}, false
	}
	created, err := time.Parse(timeLayout, match[2])
	if err != nil {
		return position{}, false
	}
	p := position{created: created, name: name}
	if match[3] != "" {
		var termErr, indexErr error
		p.term, termErr = strconv.ParseUint(match[3], 10, 64)
		p.index, indexErr = strconv.ParseUint(match[4], 10, 64)
		if termErr != nil || indexErr != nil {
			return position{}, false
		}
	}
	return p, true
}

// IsName is true for the name of a backup, such as in Record.Name.
func IsName(name string) bool {
	_, ok := parseName(name)
	return ok
}
