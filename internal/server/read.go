package server

import (
	"cmp"
	"context"
	"regexp"
	"slices"
	"strconv"
	"sync"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// Reading is what one member answered to SHOW REPLICATION GROUP, or why it did not.
type Reading struct {
	Target Target
	// Err is nil if the member answered. Then Server is set.
	Err *Error
	// Server is the answer in the words of the planner. The answer of a server in another group is here too, with the
	// ID of that group.
	Server *plan.Server
	// Role is the role of a member as the server names it, or empty.
	Role string
	// Applied is the last log entry in the tables of the member. It moves while the member works.
	Applied uint64
	// Copy is how far the member is with its copy of the leader's directory, and Copies what a leader says about the
	// others. A member that takes no copy, and an older server, have none.
	Copy   *chunkdb.ReplicationCopy
	Copies map[string]*chunkdb.ReplicationCopy
	// Secrets has a digest of each peer secret that the member accepts, first the one that it sends. It is nil if the
	// server does not tell, and empty if it cannot read its file.
	Secrets []string
}

// Changing is true if the leader is about to change the members. No member may stop then. A replacement whose new
// member still copies does not count, but everything that is not known does.
func (r Reading) Changing() bool {
	return r.Server != nil && (len(r.Server.Incoming) > 0 ||
		slices.ContainsFunc(r.Server.Changes, func(c plan.Change) bool { return c.Kind != "replace" || c.State != plan.ChangeWaiting }))
}

// Read asks one member. It never asks another one instead.
func (c *Client) Read(ctx context.Context, t Target) Reading {
	ctx, cancel := c.limited(ctx, t.Member, cmp.Or(t.Limit, readLimit))
	defer cancel()
	r := Reading{Target: t}
	db, failure := c.open(ctx, t, c.config.User, c.config.Password)
	if failure != nil {
		r.Err = failure
		return r
	}
	defer func() { _ = db.Close() }()
	group, err := db.ShowReplicationGroup(ctx)
	if err != nil {
		r.Err = failed(t.Member, err)
		return r
	}
	// The client keeps the greeting of the connection that gave the reply.
	r.take(group, db.ServerInfo().ServerVersion)
	return r
}

// ReadAll asks all members at once. Each one has its own time, so a member that is down delays the answer by the
// limit of one read, and never the questions to the others. The result has an entry for each member.
func (c *Client) ReadAll(ctx context.Context, targets []Target) map[string]Reading {
	readings := make([]Reading, len(targets))
	var all sync.WaitGroup
	for i, t := range targets {
		all.Go(func() { readings[i] = c.Read(ctx, t) })
	}
	all.Wait()
	byName := make(map[string]Reading, len(targets))
	for _, r := range readings {
		byName[r.Target.Member] = r
	}
	return byName
}

// take translates the reply.
func (r *Reading) take(g chunkdb.ReplicationGroup, version string) {
	refuse := func(f Failure, text string) { r.Err = &Error{Member: r.Target.Member, Failure: f, Text: text} }
	s := &plan.Server{Release: release(version)}
	switch g.State {
	case "standalone":
		refuse(Standalone, "the server runs without a group and does not look for one")
		return
	case "waiting":
		s.State = plan.ServerWaiting
	case "joining":
		s.State = plan.ServerJoining
	case "bootstrapped":
		s.State = plan.ServerMember
	default:
		refuse(NotUnderstood, "the server reports the unknown state "+strconv.Quote(g.State))
		return
	}
	if g.MemberID != r.Target.Member {
		refuse(WrongMember, "the member "+strconv.Quote(g.MemberID)+" answers at this address")
		return
	}
	if g.State != "bootstrapped" {
		s.Reason, s.Detail = g.Reason, g.Detail
		r.Server = s
		return
	}

	s.GroupID, s.Identity, s.Term, s.Configuration = g.GroupID, g.Identity, g.Term, g.ConfigurationIndex
	s.Fenced = g.WritesFenced
	s.Voters, s.Incoming, s.Learners = peers(g.Voters), peers(g.IncomingVoters), peers(g.Learners)
	s.EntryVersion, s.LogVersion = value(g.EntryVersion), value(g.LogEntryVersion)
	s.KnownFeatures, s.LogFeatures = value(g.KnownFeatures), value(g.LogFeatures)
	switch g.Role {
	case "leader":
		if g.Committed == nil {
			// Without it nobody can say how far the others are behind.
			refuse(NotUnderstood, "the leader does not report its commit_index")
			return
		}
		s.Leads, s.Leader = true, g.MemberID
		s.Tolerated = int(min(value(g.FailuresTolerated), uint64(len(g.Voters))))
		s.Progress = progress(g)
		s.Changes = pendingChanges(g)
	case "follower", "candidate", "learner":
		s.Leader = g.LeaderID
	case "joining":
		s.State = plan.ServerJoining
		s.Reason, s.Detail = "copying", "the server copies the directory of the leader"
	case "removed":
		s.State = plan.ServerRemoved
	case "fenced":
		// The member has failed. Its last leader means nothing, or it would look like a healthy follower.
		s.Reason, s.Detail = "fenced", "the member has failed and needs a restart"
	default:
		refuse(NotUnderstood, "the server reports the unknown role "+strconv.Quote(g.Role))
		return
	}
	r.Server, r.Role, r.Applied, r.Secrets, r.Copy = s, g.Role, g.AppliedIndex, g.PeerSecretDigests, g.Copy
	for _, m := range g.Progress {
		if m.Copy != nil {
			if r.Copies == nil {
				r.Copies = map[string]*chunkdb.ReplicationCopy{}
			}
			r.Copies[m.MemberID] = m.Copy
		}
	}
}

func peers(voters []chunkdb.ReplicationVoter) []plan.Peer {
	var out []plan.Peer
	for _, v := range voters {
		out = append(out, plan.Peer{Name: v.MemberID, Identity: v.Identity})
	}
	return out
}

// progress counts like the server does for failures_tolerated: from the last committed entry.
func progress(g chunkdb.ReplicationGroup) []plan.Progress {
	committed := g.Committed.Index
	var out []plan.Progress
	for _, m := range g.Progress {
		out = append(out, plan.Progress{
			Name: m.MemberID, Identity: m.Identity, Connected: m.Connected, Matched: m.MatchedIndex,
			Lag: committed - min(committed, m.MatchedIndex), NeedsSnapshot: m.NeedsSnapshot,
		})
	}
	return out
}

// pendingChanges has one empty entry if the leader does not send its changes, because an unknown change blocks as
// every other one does.
func pendingChanges(g chunkdb.ReplicationGroup) []plan.Change {
	if g.PendingChanges == nil {
		return []plan.Change{{}}
	}
	var out []plan.Change
	for _, c := range g.PendingChanges {
		out = append(out, plan.Change{
			Kind: c.Kind, State: plan.ChangeState(c.State), Member: plan.Peer{Name: c.MemberID, Identity: c.Identity},
			Successor: plan.Peer{Name: c.SuccessorID, Identity: c.SuccessorIdentity}, From: value(c.FromConfiguration),
		})
	}
	return out
}

func value(n *uint64) uint64 {
	if n == nil {
		return 0
	}
	return *n
}

var releasePattern = regexp.MustCompile(`^v?(\d{1,6})\.(\d{1,6})\.(\d{1,6})(?:[-+].*)?$`)

// release reads a version such as 2.0.0 or 2.1.0-rc.1. It is zero for any other text.
func release(version string) plan.Release {
	parts := releasePattern.FindStringSubmatch(version)
	if parts == nil {
		return plan.Release{}
	}
	number := func(i int) int { n, _ := strconv.Atoi(parts[i]); return n }
	return plan.Release{Major: number(1), Minor: number(2), Patch: number(3)}
}
