package backup

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup/backuptest"
)

const (
	directory = "00112233445566778899aabbccddeeff"
	groupID   = "3a78d434c7124ad8a8baa1b094e8b041"
)

func identity(member string) string { return strings.Repeat(member, 32) }

func serverAt(t *testing.T, uri string) *Server {
	t.Helper()
	parsed, err := chunkdb.ParseURI(uri)
	if err != nil {
		t.Fatal(err)
	}
	return &Server{URI: parsed, Log: t.Logf}
}

func TestStreamFromAStandaloneServer(t *testing.T) {
	stream := backuptest.Stream(directory, "world")
	fake := backuptest.Serve(t, map[string]string{"HELLO": backuptest.Hello(""), "BACKUP STREAM": backuptest.Frames(stream)}, nil)
	before := os.Getenv("TMPDIR")
	scratch := t.TempDir()
	var got bytes.Buffer
	streamed, err := serverAt(t, "chunk://"+fake.Address+"/").Stream(t.Context(), scratch, &got)
	if err != nil || !bytes.Equal(got.Bytes(), stream) || streamed != (Streamed{Tables: 1, Files: 2, Bytes: backuptest.Bytes}) {
		t.Errorf("%+v, %d bytes, %v", streamed, got.Len(), err)
	}
	if left, _ := os.ReadDir(scratch); len(left) != 0 || os.Getenv("TMPDIR") != before {
		t.Errorf("left behind: %v, TMPDIR %q", left, os.Getenv("TMPDIR"))
	}
}

func TestStreamThatEndsBadly(t *testing.T) {
	stream := backuptest.Stream(directory, "world")
	whole := backuptest.Frames(stream)
	damaged := bytes.Clone(stream)
	damaged[len(damaged)-20] ^= 1
	for name, reply := range map[string]string{
		"without the last frame": strings.TrimSuffix(whole, backuptest.Bulk("")),
		"in the middle":          whole[:len(whole)/2],
		"before the first byte":  "",
		"with an early end":      backuptest.Frames(stream[:len(stream)-1]),
		"with damage":            backuptest.Frames(damaged),
		"with a refusal":         "-ERR BUSY reason=backup a backup runs\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			fake := backuptest.Serve(t, map[string]string{"HELLO": backuptest.Hello(""), "BACKUP STREAM": reply}, nil)
			var got bytes.Buffer
			if _, err := serverAt(t, "chunk://"+fake.Address+"/").Stream(t.Context(), t.TempDir(), &got); err == nil || got.Len() != 0 {
				t.Errorf("%d bytes, %v", got.Len(), err)
			}
		})
	}
}

func TestStreamWithoutSpace(t *testing.T) {
	fake := backuptest.Serve(t, map[string]string{"HELLO": backuptest.Hello(""), "BACKUP STREAM": backuptest.Frames(backuptest.Stream(directory, "world"))}, nil)
	server := serverAt(t, "chunk://"+fake.Address+"/")
	if _, err := server.Stream(t.Context(), t.TempDir()+"/missing", &bytes.Buffer{}); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("no place for the temporary file: %v", err)
	}
	full, err := os.Open(os.DevNull) // A file that is open only for reading refuses every write.
	if err != nil {
		t.Fatal(err)
	}
	defer full.Close()
	if _, err := server.Stream(t.Context(), t.TempDir(), full); err == nil {
		t.Error("a write that failed went unnoticed")
	}
}

func TestStreamChecksTheCertificate(t *testing.T) {
	web := httptest.NewTLSServer(http.NotFoundHandler())
	defer web.Close()
	fake := backuptest.Serve(t, map[string]string{"HELLO": backuptest.Hello(""), "BACKUP STREAM": backuptest.Frames(backuptest.Stream(directory, "world"))},
		func(l net.Listener) net.Listener {
			return tls.NewListener(l, &tls.Config{Certificates: web.TLS.Certificates})
		})
	server := serverAt(t, "chunks://"+fake.Address+"/")
	if _, err := server.Stream(t.Context(), t.TempDir(), &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("unknown certificate: %v", err)
	}
	server.CA = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: web.Certificate().Raw})
	if _, err := server.Stream(t.Context(), t.TempDir(), &bytes.Buffer{}); err != nil {
		t.Errorf("known certificate: %v", err)
	}
}

// view encodes SHOW REPLICATION GROUP of a member. progress is only on the leader.
func view(member, role string, commit, applied uint64, voters, progress []string) string {
	fields := []string{
		"state", backuptest.Bulk("bootstrapped"), "writes_fenced", backuptest.Bool(role != "leader"), "elections_fenced", backuptest.Bool(false),
		"group_id", backuptest.Bulk(groupID), "member_id", backuptest.Bulk(member), "identity", backuptest.Bulk(identity(member)),
		"genesis", backuptest.Bulk(strings.Repeat("0", 64)), "configuration_index", backuptest.Int(1), "term", backuptest.Int(4),
		"role", backuptest.Bulk(role), "leader_id", backuptest.Bulk(""), "leader_endpoint", backuptest.Bulk(""),
		"voters", backuptest.Array(voters...), "commit_term", backuptest.Int(4), "commit_index", backuptest.Int(commit), "applied_index", backuptest.Int(applied),
	}
	if progress != nil {
		fields = append(fields, "progress", backuptest.Array(progress...))
	}
	return backuptest.Map(fields...)
}

func progressOf(member string, connected bool, applied uint64) string {
	return backuptest.Map("member_id", backuptest.Bulk(member), "identity", backuptest.Bulk(identity(member)), "connected", backuptest.Bool(connected),
		"matched_index", backuptest.Int(applied), "applied_index", backuptest.Int(applied), "needs_snapshot", backuptest.Bool(false))
}

func TestStreamFromAGroup(t *testing.T) {
	names := []string{"a", "b", "c"}
	servers := map[string]*backuptest.Server{}
	var voters []string
	for _, name := range names {
		servers[name] = backuptest.Serve(t, map[string]string{"BACKUP STREAM": backuptest.Frames(backuptest.Stream(directory, "world"))}, nil)
		voters = append(voters, backuptest.Map("member_id", backuptest.Bulk(name), "identity", backuptest.Bulk(identity(name)),
			"endpoint", backuptest.Bulk("chunk://"+servers[name].Address+"/")))
	}
	set := func(member, state string) {
		servers[member].Set("HELLO", backuptest.Hello(state))
		servers[member].Set("SHOW REPLICATION GROUP", state)
	}
	set("a", view("a", "leader", 5000, 5000, voters, []string{progressOf("b", true, 3000), progressOf("c", true, 4990)}))
	set("b", view("b", "follower", 3000, 3000, voters, nil))
	set("c", view("c", "follower", 4990, 4990, voters, nil))
	// b is too far behind, and only it is given.
	streamed, err := serverAt(t, "chunk://"+servers["b"].Address+"/").Stream(t.Context(), t.TempDir(), &bytes.Buffer{})
	if err != nil || streamed.GroupID != groupID {
		t.Fatalf("%+v, %v", streamed, err)
	}
	for _, name := range names {
		if asked := servers[name].Asked("BACKUP STREAM"); asked != (name == "c") {
			t.Errorf("%s asked for a backup: %t", name, asked)
		}
	}
}

func TestChoose(t *testing.T) {
	type progress = chunkdb.ReplicationProgress
	at := func(name, role string, commit uint64, list ...progress) member {
		return member{address: name, group: &chunkdb.ReplicationGroup{
			MemberID: name, Identity: identity(name), Role: role, WritesFenced: role != "leader", Term: 4,
			Committed: &chunkdb.ReplicationPosition{Term: 4, Index: commit}, AppliedIndex: commit, Progress: list,
		}}
	}
	seen := func(name string, applied uint64) progress {
		return progress{MemberID: name, Identity: identity(name), Connected: true, AppliedIndex: applied}
	}
	silent, copying := seen("b", 5000), seen("b", 5000)
	silent.Connected, copying.NeedsSnapshot = false, true
	old := at("a", "leader", 9000)
	old.group.Term = 3
	oldEntries := at("b", "follower", 9000)
	oldEntries.group.Committed.Term = 3
	for name, test := range map[string]struct {
		members []member
		want    string
	}{
		"nearest follower":          {[]member{at("a", "leader", 5000, seen("b", 4000), seen("c", 4500)), at("b", "follower", 4000), at("c", "follower", 4500)}, "c"},
		"follower at the limit":     {[]member{at("a", "leader", 5000, seen("b", 5000-healthyLag)), at("b", "follower", 3976)}, "b"},
		"follower too far":          {[]member{at("a", "leader", 5000, seen("b", 4999-healthyLag)), at("b", "follower", 3975)}, "a"},
		"follower at the beginning": {[]member{at("a", "leader", 0, seen("b", 0)), at("b", "follower", 0)}, "b"},
		"silent follower":           {[]member{at("a", "leader", 5000, silent), at("b", "follower", 5000)}, "a"},
		"follower that copies":      {[]member{at("a", "leader", 5000, copying), at("b", "follower", 5000)}, "a"},
		"follower does not answer":  {[]member{at("a", "leader", 5000, seen("b", 5000))}, "a"},
		"new leader":                {[]member{old, at("b", "leader", 5000)}, "b"},
		"no leader":                 {[]member{at("a", "follower", 4000), at("b", "candidate", 4100), at("c", "follower", 4050)}, "b"},
		"no leader, newer term":     {[]member{at("a", "follower", 4000), oldEntries}, "a"},
	} {
		if got := choose(test.members).address; got != test.want {
			t.Errorf("%s: %s, want %s", name, got, test.want)
		}
	}
}

func TestFindRefuses(t *testing.T) {
	alone := func() *backuptest.Server {
		return backuptest.Serve(t, map[string]string{"HELLO": backuptest.Hello("")}, nil)
	}
	other := strings.Replace(view("b", "follower", 1, 1, nil, nil), groupID, identity("f"), 1)
	joining := backuptest.Map("state", backuptest.Bulk("bootstrap_required"), "writes_fenced", backuptest.Bool(true), "elections_fenced", backuptest.Bool(true), "voters", backuptest.Array())
	in := func(state string) *backuptest.Server {
		return backuptest.Serve(t, map[string]string{"HELLO": backuptest.Hello(state), "SHOW REPLICATION GROUP": state}, nil)
	}
	for name, test := range map[string]struct {
		servers []*backuptest.Server
		want    string
	}{
		"two standalone servers": {[]*backuptest.Server{alone(), alone()}, "only address"},
		"two groups":             {[]*backuptest.Server{in(view("a", "leader", 1, 1, nil, nil)), in(other)}, "is a member of the group"},
		"no group yet":           {[]*backuptest.Server{in(joining)}, "not a member"},
		"removed member":         {[]*backuptest.Server{in(view("a", "removed", 1, 1, nil, nil))}, "removed"},
	} {
		t.Run(name, func(t *testing.T) {
			var addresses []string
			for _, server := range test.servers {
				addresses = append(addresses, server.Address)
			}
			_, err := serverAt(t, "chunk://"+strings.Join(addresses, ",")+"/").Stream(context.Background(), t.TempDir(), &bytes.Buffer{})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("%v, want %q", err, test.want)
			}
		})
	}
}
