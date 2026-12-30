package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// Outcome says what a statement did.
type Outcome string

const (
	// Done means that the server confirmed the statement.
	Done Outcome = "Done"
	// Refused means that this statement changed nothing. The reason says why.
	Refused Outcome = "Refused"
	// Unknown means that the statement can have worked, or can still work. Read the group again before the next one.
	Unknown Outcome = "Unknown"
)

// Reason says why a statement was refused. A server can send reasons that are not in this list.
type Reason string

const (
	// The caller has an old view of the group. It has to read again.
	ReasonNotLeader            Reason = chunkdb.ReasonNotLeader
	ReasonStaleTerm            Reason = chunkdb.ReasonStaleTerm
	ReasonConfigurationChanged Reason = chunkdb.ReasonConfigurationChanged
	// ReasonOtherServer means that another server answers at the address than the one that was read.
	ReasonOtherServer Reason = "other_server"

	// The group is not ready for the statement.
	ReasonNoQuorum             Reason = chunkdb.ReasonNoQuorum
	ReasonMembershipPending    Reason = chunkdb.ReasonMembershipPending
	ReasonWouldLoseQuorum      Reason = chunkdb.ReasonWouldLoseQuorum
	ReasonLearnerBehind        Reason = chunkdb.ReasonLearnerBehind
	ReasonMemberAlive          Reason = chunkdb.ReasonMemberAlive
	ReasonNoReplacement        Reason = chunkdb.ReasonNoReplacement
	ReasonAmbiguousReplacement Reason = chunkdb.ReasonAmbiguousReplacement
	ReasonTransferFailed       Reason = chunkdb.ReasonTransferFailed

	// The statement does not fit the group.
	ReasonUnknownMember     Reason = chunkdb.ReasonUnknownMember
	ReasonInvalidMembership Reason = chunkdb.ReasonInvalidMembership
	ReasonLeaderRemoval     Reason = chunkdb.ReasonLeaderRemoval
	ReasonEndpointInUse     Reason = chunkdb.ReasonEndpointInUse
	ReasonGroupFull         Reason = chunkdb.ReasonGroupFull
	ReasonMemberFeature     Reason = chunkdb.ReasonMemberFeature
	ReasonFenced            Reason = "replication_fenced"
	ReasonLogExhausted      Reason = "log_exhausted"
	ReasonPermissionDenied  Reason = "permission_denied"

	// ReasonNotSent means that the statement never left the operator, for example because the login failed.
	ReasonNotSent Reason = "not_sent"
)

// Stale is true if the refusal says only that the view of the caller is old.
func (r Reason) Stale() bool {
	switch r {
	case ReasonNotLeader, ReasonStaleTerm, ReasonConfigurationChanged, ReasonOtherServer:
		return true
	}
	return false
}

// Result is the end of one statement. There is no hidden repeat.
type Result struct {
	Outcome Outcome
	// Reason is set only for Refused.
	Reason Reason
	Text   string
}

// Refusal is what the planner wants to know about a refused step. It is empty if no server refused it, or if the
// refusal says only that the view was old.
func (r Result) Refusal(step plan.Step) plan.Refusal {
	if r.Outcome != Refused || r.Reason == ReasonNotSent || r.Reason.Stale() {
		return plan.Refusal{}
	}
	return plan.Refusal{Kind: step.Kind, Member: step.Member, Text: string(r.Reason) + ": " + r.Text}
}

func refused(reason Reason, format string, a ...any) Result {
	return Result{Outcome: Refused, Reason: reason, Text: fmt.Sprintf(format, a...)}
}

// session is the server that the caller has read.
type session struct {
	target          Target
	group, identity string
	// term is zero if the statement does not need the leader.
	term uint64
}

// leader is the session for statements that only the leader of this reading may run.
func (r Reading) leader() (session, error) {
	if r.Server == nil || !r.Server.Leads {
		return session{}, fmt.Errorf("%s was not read as a leader", r.Target.Member)
	}
	return session{r.Target, r.Server.GroupID, r.Server.Identity, r.Server.Term}, nil
}

// check compares the greeting of a connection with the server that the caller has read. The server itself binds the
// connection to the term, so an election after the greeting cannot go unnoticed.
func (s session) check(info *chunkdb.ServerInfo) (Result, bool) {
	g := info.ReplicationGroup
	switch {
	case g == nil || g.GroupID != s.group || g.Identity != s.identity || g.MemberID != s.target.Member:
		return refused(ReasonOtherServer, "another server answers at the address of %s", s.target.Member), false
	case s.term == 0:
		return Result{}, true
	case g.Term != s.term:
		return refused(ReasonStaleTerm, "%s is in term %d and not in term %d", s.target.Member, g.Term, s.term), false
	case g.Role != "leader":
		return refused(ReasonNotLeader, "%s does not lead any more", s.target.Member), false
	}
	return Result{}, true
}

// run opens a connection, checks the server and runs one or more statements. The first one that is not done ends it.
func (c *Client) run(ctx context.Context, s session, statements func(context.Context, *chunkdb.Client) error) Result {
	ctx, cancel := c.limited(ctx, s.target.Member, changeLimit)
	defer cancel()
	db, failure := c.open(ctx, s.target, c.config.User, c.config.Password)
	if failure != nil {
		return refused(ReasonNotSent, "%s", failure)
	}
	defer func() { _ = db.Close() }()
	before := db.ServerInfo()
	if result, ok := s.check(before); !ok {
		return result
	}
	result := resultOf(statements(ctx, db))
	// The client opens a new connection by itself if the first one broke before a statement. A statement that was
	// refused there changed nothing. One that was not refused ran on a server that nobody has checked before.
	after := db.ServerInfo()
	if _, ok := s.check(after); result.Outcome == Done && (!ok || after.ConnectionID != before.ConnectionID) {
		return Result{Outcome: Unknown, Text: "the connection to " + s.target.Member + " changed before the statement"}
	}
	return result
}

// resultOf sorts the error of a statement. Everything that is not clearly a refusal is unknown.
func resultOf(err error) Result {
	var typed *chunkdb.Error
	switch {
	case err == nil:
		return Result{Outcome: Done}
	case !errors.As(err, &typed):
		return Result{Outcome: Unknown, Text: err.Error()}
	case typed.ServerCode == "":
		// The client marks a request that was sent and lost. A reply that it cannot read says nothing either.
		if typed.RetryClass == chunkdb.RetryUnknownOutcome || typed.Kind == chunkdb.KindProtocol && typed.Phase != chunkdb.PhaseRequest {
			return Result{Outcome: Unknown, Text: err.Error()}
		}
		return refused(ReasonNotSent, "%s", err)
	}
	switch typed.ServerCode {
	case chunkdb.CodeInvalidArgument, chunkdb.CodePermissionDenied, chunkdb.CodeSyntax, chunkdb.CodeUnknownCommand, chunkdb.CodeOutOfRange,
		chunkdb.CodeAuthFailed, chunkdb.CodeAuthRequired, chunkdb.CodeBusy, chunkdb.CodeRateLimited, chunkdb.CodeDiskFull,
		chunkdb.CodeCancelled, chunkdb.CodeTimeout:
		return refused(Reason(cmp.Or(typed.Metadata.Reason, strings.ToLower(typed.ServerCode))), "%s", err)
	}
	return Result{Outcome: Unknown, Text: err.Error()}
}

// Change is one change of the members or of the leader. It holds the identities of the members that it is about, so
// a later reading can tell whether the change was made.
type Change struct {
	kind          plan.StepKind
	on            session
	configuration uint64
	// member is who the change is about, and to is the successor or the next leader.
	member, to plan.Peer
}

// Change prepares a step of the planner. The reading must be the one that the planner decided with.
func (r Reading) Change(step plan.Step) (Change, error) {
	on, err := r.leader()
	switch {
	case err != nil:
		return Change{}, err
	case step.Leader != r.Target.Member || step.Configuration != r.Server.Configuration:
		return Change{}, fmt.Errorf("the step is for %s at configuration %d, and the reading is of %s at configuration %d",
			step.Leader, step.Configuration, r.Target.Member, r.Server.Configuration)
	}
	ch := Change{kind: step.Kind, on: on, configuration: step.Configuration}
	voters, learners := r.Server.Voters, r.Server.Learners
	switch step.Kind {
	case plan.StepAddMember:
		ch.member, err = find("learner", step.Member, learners)
	case plan.StepRemoveMember:
		// If a learner has the name of a voter, the server takes out the learner.
		if ch.member, err = find("learner", step.Member, learners); err != nil {
			ch.member, err = find("member", step.Member, voters)
		}
	case plan.StepReplaceMember:
		if ch.member, err = find("voter", step.Member, voters); err == nil {
			ch.to, err = find("learner", step.To, learners)
		}
	case plan.StepTransfer:
		ch.to, err = find("voter", step.To, voters)
	default:
		err = fmt.Errorf("the step %s does not change the group", step.Kind)
	}
	return ch, err
}

func find(what, name string, peers []plan.Peer) (plan.Peer, error) {
	for _, p := range peers {
		if p.Name == name {
			return p, nil
		}
	}
	return plan.Peer{}, fmt.Errorf("%q is no %s of the group", name, what)
}

// Apply sends a change to the leader once. The leader makes a change of the members only if nobody changed them since
// the reading, so of two equal statements at most one has an effect.
func (c *Client) Apply(ctx context.Context, ch Change) Result {
	if ch.on.term == 0 {
		return refused(ReasonNotSent, "the change is empty")
	}
	at := chunkdb.AtConfiguration(ch.configuration)
	return c.run(ctx, ch.on, func(ctx context.Context, db *chunkdb.Client) error {
		switch ch.kind {
		case plan.StepAddMember:
			return db.AddReplicationGroupMember(ctx, ch.member.Name, at)
		case plan.StepRemoveMember:
			return db.RemoveReplicationGroupMember(ctx, ch.member.Name, at)
		case plan.StepReplaceMember:
			return db.ReplaceReplicationGroupMember(ctx, ch.member.Name, ch.to.Name, at)
		default:
			// A member that already leads gives the same answer, so a repeat moves nothing.
			_, err := db.TransferReplicationLeadership(ctx, ch.to.Name)
			return err
		}
	})
}

// Effect says whether the group is as a change wants it.
type Effect string

const (
	// EffectOpen means that this reading cannot tell. Read again.
	EffectOpen Effect = "Open"
	// EffectMade means that the group is as the change wants it.
	EffectMade Effect = "Made"
	// EffectMissing means that it is not. The statement can still arrive, but a new one with the same reading is safe.
	EffectMissing Effect = "Missing"
)

// Effect looks for the change in a reading of the present leader. It compares identities, so a new server under an old
// name does not count for the old one. It cannot tell who made the change.
func (ch Change) Effect(r Reading) Effect {
	s := r.Server
	if s == nil || !s.Leads || s.Fenced || s.GroupID != ch.on.group || s.Term < ch.on.term || s.Configuration < ch.configuration {
		return EffectOpen
	}
	if r.Changing() && ch.kind != plan.StepTransfer {
		return EffectOpen
	}
	made := false
	switch ch.kind {
	case plan.StepTransfer:
		made = s.Identity == ch.to.Identity
	case plan.StepAddMember:
		made = lists(s.Voters, ch.member)
	case plan.StepRemoveMember:
		made = !lists(s.Voters, ch.member) && !lists(s.Learners, ch.member)
	case plan.StepReplaceMember:
		made = !lists(s.Voters, ch.member) && lists(s.Voters, ch.to)
	}
	if made {
		return EffectMade
	}
	return EffectMissing
}

func lists(peers []plan.Peer, one plan.Peer) bool {
	for _, p := range peers {
		if p.Identity == one.Identity {
			return true
		}
	}
	return false
}
