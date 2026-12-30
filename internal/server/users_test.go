package server

import (
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

var passwords = Passwords{Admin: NewPassword("hunter2-admin"), Probe: NewPassword("hunter2-probe"), Monitor: NewPassword("hunter2-monitor"), Backup: NewPassword("hunter2-backup")}

// shown is an entry of SHOW USERS.
func shown(name string, manages bool, grant string, rights ...string) string {
	grants, server := fields{}, []string{}
	if grant != "" {
		grants = fields{"*", bulk(grant)}
	}
	for _, right := range rights {
		server = append(server, bulk(right))
	}
	return fields{"name", bulk(name), "manages_users", flag(manages), "requires_channel_binding", flag(false), "verifiers", number(1),
		"grants", grants.encode(), "server_rights", list(server...)}.encode()
}

var (
	shownOperator = shown(operatorUser, true, "ADMIN")
	shownAdmin    = shown("admin", true, "ADMIN")
	shownProbe    = shown("chunkdb_probe", false, "")
	shownMonitor  = shown("chunkdb_monitor", false, "", "MONITOR")
	shownBackup   = shown("chunkdb_backup", false, "", "MONITOR", "BACKUP")
)

const (
	createAdmin   = "CREATE USER IF NOT EXISTS admin VERIFIER $1 MANAGES USERS"
	grantAdmin    = "GRANT ADMIN ON * TO admin"
	createProbe   = "CREATE USER IF NOT EXISTS chunkdb_probe VERIFIER $1"
	createMonitor = "CREATE USER IF NOT EXISTS chunkdb_monitor VERIFIER $1"
	grantMonitor  = "GRANT MONITOR ON * TO chunkdb_monitor"
	createBackup  = "CREATE USER IF NOT EXISTS chunkdb_backup VERIFIER $1"
	grantBackup   = "GRANT BACKUP, MONITOR ON * TO chunkdb_backup"
)

func TestCreateUsers(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	for name, test := range map[string]struct {
		users []string
		has   bool
		want  []string
	}{
		"a new group":                    {[]string{shownOperator}, false, []string{createAdmin, grantAdmin, createProbe, createMonitor, grantMonitor, createBackup, grantBackup}},
		"stopped before the first right": {[]string{shown("admin", true, ""), shownOperator}, false, []string{createAdmin, grantAdmin, createProbe, createMonitor, grantMonitor, createBackup, grantBackup}},
		"stopped before a right":         {[]string{shownAdmin, shown("chunkdb_monitor", false, ""), shownOperator, shownProbe}, false, []string{createMonitor, grantMonitor, createBackup, grantBackup}},
		"stopped before the last user":   {[]string{shownAdmin, shownMonitor, shownOperator, shownProbe}, false, []string{createBackup, grantBackup}},
		"only the user of the probe is gone, and people dropped theirs": {[]string{shownBackup, shownMonitor, shownOperator}, false, []string{createProbe}},
		"only the backup is there, and people limited theirs":           {[]string{shown("admin", false, "READ"), shownBackup, shownOperator}, false, []string{createProbe, createMonitor, grantMonitor}},
		"complete":                  {[]string{shownAdmin, shownBackup, shownMonitor, shownOperator, shownProbe}, true, nil},
		"people changed their user": {[]string{shown("admin", false, "READ"), shownBackup, shownMonitor, shownOperator, shownProbe}, true, nil},
		"people dropped their user": {[]string{shownBackup, shownMonitor, shownOperator, shownProbe}, true, nil},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, ca, leader())
			r := c.Read(t.Context(), f.target(0))
			f.set(func() {
				f.answer = func(_ net.Conn, statement string) string {
					if statement == "SHOW USERS" {
						return list(test.users...)
					}
					return replyOK
				}
			})
			if has, err := c.HasUsers(t.Context(), f.target(0)); err != nil || has != test.has {
				t.Fatal(has, err)
			}
			if got := c.CreateUsers(t.Context(), r, passwords); got.Outcome != Done {
				t.Fatalf("%+v", got)
			}
			ran := slices.DeleteFunc(f.ran(), func(s string) bool { return s == "SHOW USERS" })
			if !slices.Equal(ran, test.want) {
				t.Fatalf("got  %q\nwant %q", ran, test.want)
			}
		})
	}
}

func TestResetUsersAfterARestore(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	const setAdmin, manageAdmin = "ALTER USER admin VERIFIER $1", "ALTER USER admin MANAGES USERS"
	set := func(user string) string { return "ALTER USER " + user + " VERIFIER $1" }
	for name, test := range map[string]struct {
		users []string
		want  []string
	}{
		"complete backup": {[]string{shownAdmin, shownBackup, shownMonitor, shownOperator, shownProbe},
			[]string{setAdmin, manageAdmin, set("chunkdb_probe"), set("chunkdb_monitor"), set("chunkdb_backup")}},
		"limited and dropped users": {[]string{shown("admin", false, "READ"), shown("chunkdb_monitor", false, ""), shownOperator},
			[]string{setAdmin, manageAdmin, createAdmin, grantAdmin, createProbe, set("chunkdb_monitor"), createMonitor, grantMonitor, createBackup, grantBackup}},
		"backup from elsewhere": {[]string{shownOperator},
			[]string{createAdmin, grantAdmin, createProbe, createMonitor, grantMonitor, createBackup, grantBackup}},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, ca, leader())
			r := c.Read(t.Context(), f.target(0))
			f.set(func() {
				f.statements, f.answer = nil, func(_ net.Conn, statement string) string {
					if statement == "SHOW USERS" {
						return list(test.users...)
					}
					return replyOK
				}
			})
			if got := c.ResetUsers(t.Context(), r, passwords); got.Outcome != Done {
				t.Fatalf("%+v", got)
			}
			if ran := f.ran(); !slices.Equal(ran[1:], test.want) {
				t.Fatalf("got  %q\nwant %q", ran[1:], test.want)
			}
		})
	}
	if got := c.ResetUsers(t.Context(), Reading{}, passwords); got.Reason != ReasonNotSent {
		t.Errorf("%+v", got)
	}
}

func TestCreateUsersStopsAtTheFirstProblem(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	for reply, want := range map[string]Outcome{
		"": Unknown,
		outcomeUnknownPrefix + "replication_quorum the majority did not answer\r\n":         Unknown,
		outcomeUnknownPrefix + "users_record check SHOW USERS\r\n":                          Unknown,
		"-ERR INVALID_ARGUMENT reason=no_quorum too few members\r\n":                        Refused,
		"-ERR INVALID_ARGUMENT reason=not_leader leader_id=world-1 leader_endpoint= no\r\n": Refused,
	} {
		f := start(t, ca, leader())
		r := c.Read(t.Context(), f.target(0))
		f.set(func() {
			f.answer = func(_ net.Conn, statement string) string {
				switch statement {
				case "SHOW USERS":
					return list(shownOperator)
				case createProbe:
					return reply
				}
				return replyOK
			}
		})
		if got := c.CreateUsers(t.Context(), r, passwords); got.Outcome != want || strings.Contains(got.Text, "hunter2") {
			t.Errorf("%q gives %+v", reply, got)
		}
		if ran := f.ran(); ran[len(ran)-1] != createProbe {
			t.Errorf("%q goes on: %q", reply, ran)
		}
	}
	follows := Reading{Target: Target{Member: node(1)}, Server: &plan.Server{State: plan.ServerMember}}
	if got := c.CreateUsers(t.Context(), follows, passwords); got.Reason != ReasonNotSent {
		t.Errorf("%+v", got)
	}
	leads := Reading{Target: Target{Member: node(0)}, Server: &plan.Server{Leads: true, Term: 1}}
	if got := c.CreateUsers(t.Context(), leads, Passwords{Admin: NewPassword("a"), Probe: NewPassword("b"), Monitor: NewPassword("c")}); got.Reason != ReasonNotSent {
		t.Errorf("%+v", got)
	}
}

func TestChangeAPassword(t *testing.T) {
	ca := newAuthority(t)
	c := client(t, ca)
	f := start(t, ca, leader())
	f.set(func() { f.users["chunkdb_backup"] = verifier(t, passwords.Backup) })
	r := c.Read(t.Context(), f.target(0))
	fresh := NewPassword("hunter2-fresh")
	works := func(user string, password Password, want bool) {
		t.Helper()
		if err := c.CheckLogin(t.Context(), f.target(0), user, password); want != (err == nil) || !want && !hasFailure(err, Denied) {
			t.Fatalf("%s: %v", user, err)
		}
	}
	for _, user := range []string{"chunkdb_backup", operatorUser} {
		works(user, fresh, false)
		if got := c.SetPassword(t.Context(), r, user, fresh); got.Outcome != Done {
			t.Fatalf("%+v", got)
		}
		works(user, fresh, true)
	}
	works("chunkdb_backup", passwords.Backup, false)
	// The operator changed its own password, so it needs a new Client.
	if got := c.SetPassword(t.Context(), r, "chunkdb_backup", NewPassword("x")); got.Outcome != Refused || got.Reason != ReasonNotSent {
		t.Fatalf("%+v", got)
	}

	f = start(t, ca, leader())
	r = c.Read(t.Context(), f.target(0))
	for reply, want := range map[string]Outcome{"": Unknown, "-ERR INVALID_ARGUMENT reason=not_leader no\r\n": Refused} {
		f.set(func() { f.answer = func(net.Conn, string) string { return reply } })
		if got := c.SetPassword(t.Context(), r, "chunkdb_backup", fresh); got.Outcome != want || strings.Contains(got.Text, "hunter2") {
			t.Fatalf("%q gives %+v", reply, got)
		}
	}
	if got := c.SetPassword(t.Context(), Reading{}, "chunkdb_backup", fresh); got.Reason != ReasonNotSent {
		t.Fatalf("%+v", got)
	}
}
