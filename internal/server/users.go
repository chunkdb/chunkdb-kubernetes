package server

import (
	"context"
	"errors"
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

// in is true if the user exists.
func (a account) in(users []chunkdb.User) bool {
	return slices.ContainsFunc(users, func(u chunkdb.User) bool { return u.Name == a.name })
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
//
// It says nothing about the passwords or about rights that nobody wants. A restored group has the users of its backup
// with both, so a restore needs ResetUsers and HasReset.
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
	return c.users(ctx, on, passwords, func(ctx context.Context, db *chunkdb.Client, wanted []account, users []chunkdb.User) error {
		if slices.ContainsFunc(wanted[1:], func(a account) bool { return a.in(users) }) {
			// The user for people was complete before the next one began.
			wanted = wanted[1:]
		}
		for _, a := range wanted {
			if a.complete(users) {
				continue
			}
			if err := a.make(ctx, db); err != nil {
				return err
			}
		}
		return nil
	})
}

// ResetUsers makes all four users anew with the passwords and the rights of a new group. It drops the users that a
// restore brought along, so none of their rights, passwords and limits stay. It also undoes what people did to their
// user, so use it only for a group that nobody works with yet.
//
// A reset that was cut short has to run again, with the same passwords. The caller keeps Observed.Users false after a
// restore until HasReset is true, and notes that. HasUsers alone is not enough, because it is also true for the old
// users before the reset begins. The user for the backups goes first and comes back last, so it shows the end.
func (c *Client) ResetUsers(ctx context.Context, leader Reading, passwords Passwords) Result {
	on, err := leader.leader()
	if err != nil {
		return refused(ReasonNotSent, "%s", err)
	}
	return c.users(ctx, on, passwords, func(ctx context.Context, db *chunkdb.Client, wanted []account, _ []chunkdb.User) error {
		for _, a := range slices.Backward(wanted) {
			if err := db.DropUser(ctx, a.name, chunkdb.IfExists); err != nil {
				return err
			}
		}
		for _, a := range wanted {
			if err := a.make(ctx, db); err != nil {
				return err
			}
		}
		return nil
	})
}

// HasReset is true if ResetUsers with this password of the user for the backups has finished. The password must be a
// new one, because the restored user has the old one. Ask the leader, and not more often than ResetUsers runs, because
// a wrong password counts there.
func (c *Client) HasReset(ctx context.Context, t Target, backup Password) (bool, error) {
	if complete, err := c.HasUsers(ctx, t); err != nil || !complete {
		return false, err
	}
	err := c.CheckLogin(ctx, t, objects.BackupLogin.User, backup)
	var failure *Error
	if errors.As(err, &failure) && failure.Failure == Denied {
		return false, nil
	}
	return err == nil, err
}

// users reads the users on the leader and lets change work with them on the same connection.
func (c *Client) users(ctx context.Context, on session, passwords Passwords,
	change func(context.Context, *chunkdb.Client, []account, []chunkdb.User) error) Result {
	wanted := accounts(passwords)
	if slices.ContainsFunc(wanted, func(a account) bool { return a.password.empty() }) {
		return refused(ReasonNotSent, "a user has no password")
	}
	return c.run(ctx, on, func(ctx context.Context, db *chunkdb.Client) error {
		users, err := db.Users(ctx)
		if err != nil {
			return err
		}
		return change(ctx, db, wanted, users)
	})
}

// make creates the user if it does not exist, and gives it its rights.
func (a account) make(ctx context.Context, db *chunkdb.Client) error {
	err := db.CreateUser(ctx, a.name, a.password.reveal(), chunkdb.CreateUserOptions{ManagesUsers: a.manages}, chunkdb.IfNotExists)
	if err != nil || len(a.rights) == 0 {
		return err
	}
	return db.GrantRights(ctx, chunkdb.AllTables, a.name, a.rights...)
}

// SetPassword gives a user a new password, which can be the operator itself. The old one stops at once. After an
// unknown outcome CheckLogin on the leader tells which one works.
func (c *Client) SetPassword(ctx context.Context, leader Reading, user string, password Password) Result {
	on, err := leader.leader()
	if err != nil {
		return refused(ReasonNotSent, "%s", err)
	}
	return c.run(ctx, on, func(ctx context.Context, db *chunkdb.Client) error {
		return db.SetPassword(ctx, user, password.reveal())
	})
}

// CheckLogin logs in once as a user. Only an Error with the failure Denied means that the password is wrong. Any other
// one says nothing about it. Do not repeat it in a loop: some wrong passwords in a row make the server refuse every
// login of the operator for a while, which gives the failure Banned.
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
