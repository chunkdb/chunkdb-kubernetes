package backup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/chunkdb/chunkdb-go/v2"
)

// answerTimeout limits a login and a status question. The stream itself has only the limit of the run.
const answerTimeout = 15 * time.Second

// healthyLag is the number of log entries up to which the server calls a member healthy.
const healthyLag = 1024

// Server is a standalone server or a replication group.
type Server struct {
	// URI has the user and one address, or for a group any addresses of its members.
	URI chunkdb.URI
	// Password is empty only for a server without logins.
	Password string
	// CA has the certificates that can sign the one of the server. Empty means those of the system.
	CA  []byte
	Log func(format string, args ...any)
}

// member is one server that answered.
type member struct {
	address string
	client  *chunkdb.Client
	// group is nil for a standalone server.
	group *chunkdb.ReplicationGroup
}

func (m member) name() string {
	if m.group == nil {
		return m.address
	}
	return m.group.MemberID + " (" + m.address + ")"
}

// Stream downloads a backup from the standalone server, or from the member of the group that is best for it.
func (s *Server) Stream(ctx context.Context, scratch string, w io.Writer) (Streamed, error) {
	members, err := s.find(ctx)
	defer func() {
		for _, m := range members {
			_ = m.client.Close()
		}
	}()
	if err != nil {
		return Streamed{}, err
	}
	from := members[0]
	if from.group != nil {
		from = choose(members)
	}
	s.Log("copying from %s", from.name())

	// The client puts its temporary file into the temporary directory and gives it to w after its own checks.
	before, set := os.LookupEnv("TMPDIR")
	if err := os.Setenv("TMPDIR", scratch); err != nil {
		return Streamed{}, err
	}
	defer func() {
		if set {
			_ = os.Setenv("TMPDIR", before)
		} else {
			_ = os.Unsetenv("TMPDIR")
		}
	}()
	result, err := from.client.BackupStream(ctx, w)
	if err != nil {
		return Streamed{}, err
	}
	streamed := Streamed{Tables: result.Tables, Files: result.Files, Bytes: result.Bytes}
	if from.group != nil {
		streamed.GroupID = from.group.GroupID
	}
	return streamed, nil
}

// find returns the standalone server alone, or all voters of the group that answer.
func (s *Server) find(ctx context.Context) ([]member, error) {
	var members []member
	var failures []error
	asked := map[string]bool{}
	queue := s.URI.Addresses()
	for i := 0; i < len(queue); i++ {
		address := queue[i]
		if asked[address] {
			continue
		}
		asked[address] = true
		found, err := s.ask(ctx, address)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", address, err))
			continue
		}
		members = append(members, found)
		if found.group == nil {
			if len(s.URI.Addresses()) > 1 {
				return members, fmt.Errorf("%s is a standalone server, so it must be the only address", address)
			}
			return members, nil
		}
		if first := members[0].group; found.group.GroupID != first.GroupID {
			return members, fmt.Errorf("%s is a member of the group %s, and %s is one of %s", members[0].address, first.GroupID, address, found.group.GroupID)
		}
		for _, voter := range slices.Concat(found.group.Voters, found.group.IncomingVoters) {
			endpoint, err := chunkdb.ParseURI(voter.Endpoint)
			if err != nil {
				failures = append(failures, fmt.Errorf("member %s: %w", voter.MemberID, err))
				continue
			}
			queue = append(queue, endpoint.Address())
		}
	}
	if len(members) == 0 {
		return nil, fmt.Errorf("no server answers: %w", errors.Join(failures...))
	}
	for _, failure := range failures {
		s.Log("no answer from %v", failure)
	}
	return members, nil
}

// ask logs in and reads the state of one server.
func (s *Server) ask(ctx context.Context, address string) (member, error) {
	ctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()
	host, service, err := net.SplitHostPort(address)
	if err != nil {
		return member{}, err
	}
	port, err := strconv.Atoi(service)
	if err != nil {
		return member{}, err
	}
	client, err := chunkdb.Connect(ctx, chunkdb.Options{
		Host: host, Port: port, User: s.URI.User, Password: s.Password, TLS: s.URI.Secure, CA: s.CA,
		ConnectTimeout: answerTimeout,
		// The contexts limit the requests.
		CommandTimeout: -1,
		SessionOptions: map[string]any{"client_name": "chunkdb-backup", "statement_timeout_ms": 0},
	})
	if err != nil {
		return member{}, err
	}
	found := member{address: address, client: client}
	if client.ServerInfo().ReplicationGroup == nil {
		return found, nil
	}
	group, err := client.ShowReplicationGroup(ctx)
	switch {
	case err != nil:
		err = fmt.Errorf("the state of the group: %w", err)
	case group.State == "standalone":
		return found, nil
	case group.GroupID == "":
		err = errors.New("the server is not a member of its group yet")
	case !slices.Contains([]string{"leader", "follower", "candidate", ""}, group.Role):
		err = errors.New("the server is no working voter of its group, but " + group.Role)
	}
	if err != nil {
		_ = client.Close()
		return member{}, err
	}
	found.group = &group
	return found, nil
}

// choose takes the healthy follower that is behind the least, so that the backup does not slow the writes of the leader.
// Without one it takes the leader, and without a leader the member with the newest committed entry.
func choose(members []member) member {
	var leader *member
	for i, m := range members {
		if !m.group.WritesFenced && (leader == nil || m.group.Term > leader.group.Term) {
			leader = &members[i]
		}
	}
	if leader == nil {
		return slices.MaxFunc(members, func(a, b member) int {
			p, q := committed(a), committed(b)
			return cmp.Or(cmp.Compare(p.Term, q.Term), cmp.Compare(p.Index, q.Index), cmp.Compare(a.group.AppliedIndex, b.group.AppliedIndex))
		})
	}
	best, applied, found := *leader, uint64(0), false
	for _, progress := range leader.group.Progress {
		if !progress.Connected || progress.NeedsSnapshot || progress.AppliedIndex+healthyLag < committed(*leader).Index {
			continue
		}
		i := slices.IndexFunc(members, func(m member) bool {
			return m.group.Identity == progress.Identity && m.group.Role == "follower"
		})
		if i >= 0 && (!found || progress.AppliedIndex > applied) {
			best, applied, found = members[i], progress.AppliedIndex, true
		}
	}
	return best
}

func committed(m member) chunkdb.ReplicationPosition {
	if m.group.Committed == nil {
		return chunkdb.ReplicationPosition{}
	}
	return *m.group.Committed
}
