package server

import (
	"context"
	"slices"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
)

// Passwords are the passwords of the users that the operator makes in a group.
type Passwords struct{ Admin, Probe, Monitor, Backup Password }

// account is a user of the design with its rights on all tables.
type account struct {
	name     string
	password Password
	manages  bool
	rights   []chunkdb.Right
}

// accounts are in the order of their creation. The one for people is the first.
func accounts(p Passwords) []account {
	return []account{
		{objects.AdminLogin.User, p.Admin, true, []chunkdb.Right{chunkdb.RightAdmin}},
		{objects.ProbeLogin.User, p.Probe, false, nil},
		{objects.MonitorLogin.User, p.Monitor, false, []chunkdb.Right{chunkdb.RightMonitor}},
		{objects.BackupLogin.User, p.Backup, false, []chunkdb.Right{chunkdb.RightBackup, chunkdb.RightMonitor}},
	}
}

// complete is true if the user exists with its rights.
func (a account) complete(users []chunkdb.User) bool {
	return slices.ContainsFunc(users, func(u chunkdb.User) bool {
		return u.Name == a.name && !slices.ContainsFunc(a.rights, func(right chunkdb.Right) bool {
			return u.Grants[chunkdb.AllTables] != right && !slices.Contains(u.ServerRights, right)
		})
	})
}

// HasUsers is true if the users for the probe, the exporter and the backups exist with their rights. CreateUsers makes
// the user for people before them. After that this user belongs to the people, who may change or drop it. Ask the
// leader, because another member can be behind.
func (c *Client) HasUsers(ctx context.Context, t Target) (bool, error) {
	ctx, cancel := c.limited(ctx, t.Member, readLimit)
	defer cancel()
	db, failure := c.open(ctx, t, c.config.User, c.config.Password)
	if failure != nil {
		return false, failure
	}
	defer func() { _ = db.Close() }()
	users, err := db.Users(ctx)
	if err != nil {
		return false, failed(t.Member, err)
	}
	return !slices.ContainsFunc(accounts(Passwords{})[1:], func(a account) bool { return !a.complete(users) }), nil
}

// CreateUsers makes the missing users and gives them their rights. A user that exists keeps its password. After an
// unknown outcome it can run again, and also after a refusal, which can come when some users are made already.
func (c *Client) CreateUsers(ctx context.Context, leader Reading, passwords Passwords) Result {
	on, err := leader.leader()
	if err != nil {
		return refused(ReasonNotSent, "%s", err)
	}
	wanted := accounts(passwords)
	if slices.ContainsFunc(wanted, func(a account) bool { return a.password == "" }) {
		return refused(ReasonNotSent, "a user has no password")
	}
	return c.run(ctx, on, func(ctx context.Context, db *chunkdb.Client) error {
		users, err := db.Users(ctx)
		if err != nil {
			return err
		}
		if slices.ContainsFunc(users, func(u chunkdb.User) bool { return u.Name == wanted[1].name }) {
			// The user for people was complete before the next one began.
			wanted = wanted[1:]
		}
		for _, a := range wanted {
			if a.complete(users) {
				continue
			}
			if err := db.CreateUser(ctx, a.name, string(a.password), chunkdb.CreateUserOptions{ManagesUsers: a.manages}, chunkdb.IfNotExists); err != nil {
				return err
			}
			if len(a.rights) == 0 {
				continue
			}
			if err := db.GrantRights(ctx, chunkdb.AllTables, a.name, a.rights...); err != nil {
				return err
			}
		}
		return nil
	})
}

// SetPassword gives a user a new password, which can be the operator itself. The old one stops at once. After an
// unknown outcome CheckLogin on the leader tells which one works.
func (c *Client) SetPassword(ctx context.Context, leader Reading, user string, password Password) Result {
	on, err := leader.leader()
	if err != nil {
		return refused(ReasonNotSent, "%s", err)
	}
	return c.run(ctx, on, func(ctx context.Context, db *chunkdb.Client) error {
		return db.SetPassword(ctx, user, string(password))
	})
}

// CheckLogin logs in once as a user. The error is an Error with the failure Denied if the password is wrong. Do not
// repeat it in a loop: some wrong passwords in a row make the server refuse the address of the operator for a while.
func (c *Client) CheckLogin(ctx context.Context, t Target, user string, password Password) error {
	ctx, cancel := c.limited(ctx, t.Member, readLimit)
	defer cancel()
	db, failure := c.open(ctx, t, user, password)
	if failure != nil {
		return failure
	}
	_ = db.Close()
	return nil
}
