package controller

import (
	"testing"

	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// The backups use an image that has started in the group, and the wanted one as soon as it has.
func TestBackupImage(t *testing.T) {
	pod := func(image string, started bool) plan.Member {
		return plan.Member{Pod: &plan.Pod{Template: plan.Template{Image: image}, Started: started}}
	}
	for name, test := range map[string]struct {
		members map[string]plan.Member
		want    string
	}{
		"new one does not start": {map[string]plan.Member{"world-0": pod("new", false), "world-1": pod("old", true)}, "old"},
		"new one has started":    {map[string]plan.Member{"world-0": pod("old", true), "world-1": pod("new", true)}, "new"},
		"no pod runs":            {map[string]plan.Member{"world-0": {}, "world-1": pod("old", false)}, "new"},
	} {
		l := &look{want: plan.Desired{Image: "new"}, seen: plan.Observed{Members: test.members}}
		if got := l.backupImage([]string{"world-0", "world-1"}); got != test.want {
			t.Errorf("%s: %s, want %s", name, got, test.want)
		}
	}
}
