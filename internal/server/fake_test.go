package server

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-go/v2"
)

// The parts of a reply.
func bulk(s string) string    { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }
func number(n uint64) string  { return fmt.Sprintf(":%d\r\n", n) }
func list(e ...string) string { return fmt.Sprintf("*%d\r\n", len(e)) + strings.Join(e, "") }
func flag(b bool) string {
	if b {
		return "#t\r\n"
	}
	return "#f\r\n"
}

const null = "_\r\n"

// fields are the keys and the encoded values of a map, in the order of the server.
type fields []string

func (f fields) with(kv ...string) fields {
	f = slices.Clone(f)
	for i := 0; i < len(kv); i += 2 {
		if at := f.index(kv[i]); at >= 0 {
			f[at+1] = kv[i+1]
		} else {
			f = append(f, kv[i], kv[i+1])
		}
	}
	return f
}

func (f fields) without(keys ...string) fields {
	f = slices.Clone(f)
	for _, key := range keys {
		if at := f.index(key); at >= 0 {
			f = slices.Delete(f, at, at+2)
		}
	}
	return f
}

func (f fields) index(key string) int {
	for i := 0; i < len(f); i += 2 {
		if f[i] == key {
			return i
		}
	}
	return -1
}

func (f fields) encode() string {
	out := fmt.Sprintf("%%%d\r\n", len(f)/2)
	for i := 0; i < len(f); i += 2 {
		out += bulk(f[i]) + f[i+1]
	}
	return out
}

const groupID = "0123456789abcdef0123456789abcdef"

func node(n int) string     { return fmt.Sprintf("world-%d", n) }
func identity(n int) string { return strings.Repeat(string("abcdef"[n]), 32) }
func endpoint(n int) string {
	return fmt.Sprintf("chunks://world-%d-0.world-members.games.svc:4242/", n)
}

func entry(n int, extra ...string) string {
	return append(fields{"member_id", bulk(node(n)), "identity", bulk(identity(n)), "endpoint", bulk(endpoint(n))}, extra...).encode()
}

func learner(n int, wants bool, extra ...string) string {
	return entry(n, append(extra, "wants_vote", flag(wants))...)
}

func progressOf(n int, connected bool, matched uint64, needsSnapshot bool) string {
	versions := []string{"entry_version", number(1), "known_features", number(255)}
	if matched == 0 {
		versions = []string{"entry_version", null, "known_features", null}
	}
	return append(fields{"member_id", bulk(node(n)), "identity", bulk(identity(n)), "connected", flag(connected),
		"matched_index", number(matched), "applied_index", number(matched), "needs_snapshot", flag(needsSnapshot)}, versions...).encode()
}

func pending(kind, state string, n int, from string, extra ...string) string {
	return append(append(fields{"kind", bulk(kind), "state", bulk(state), "member_id", bulk(node(n)), "identity", bulk(identity(n))}, extra...),
		"from_configuration", from).encode()
}

// follower is the reply of a voter of a group of three with the leader world-0. It has every field that
// docs/protocol/replication-group.md of the server names, in the order of the server.
func follower(n int) fields {
	return fields{
		"state", bulk("bootstrapped"), "writes_fenced", flag(true), "group_id", bulk(groupID), "member_id", bulk(node(n)),
		"identity", bulk(identity(n)), "genesis", bulk(strings.Repeat("9", 64)), "configuration_index", number(1841),
		"entry_version", number(1), "known_features", number(255), "term", number(7), "role", bulk("follower"),
		"leader_id", bulk(node(0)), "leader_endpoint", bulk(endpoint(0)), "log_entry_version", number(1), "log_features", number(127),
		"peer_secret_digests", list(bulk(strings.Repeat("1", 32))), "voted_for", bulk(node(0)), "last_term", number(7),
		"last_index", number(5000), "applied_index", number(4999), "durable_index", number(5000), "applied_durable_index", number(4800),
		"progress", list(), "commit_term", number(7), "commit_index", number(5000),
		"voters", list(entry(0), entry(1), entry(2)), "incoming_voters", list(), "learners", list(),
	}
}

// leader is the reply of world-0.
func leader() fields {
	return follower(0).with("writes_fenced", flag(false), "role", bulk("leader"),
		"progress", list(progressOf(1, true, 5000, false), progressOf(2, true, 4990, false)),
		"failures_tolerated", number(1), "joining", list(), "pending_changes", list())
}

// waiting is the reply of a server without a group.
func waiting(n int, state, reason, detail string) fields {
	return fields{"state", bulk(state), "writes_fenced", flag(true), "member_id", bulk(node(n)), "endpoint", bulk(endpoint(n)),
		"reason", bulk(reason), "detail", bulk(detail)}
}

// greeting is the part of a reply that HELLO has too.
func greeting(group fields) fields {
	out := fields{}
	for _, key := range []string{"state", "writes_fenced", "group_id", "member_id", "identity", "genesis", "configuration_index", "term", "role",
		"leader_id", "leader_endpoint", "endpoint", "reason"} {
		if at := group.index(key); at >= 0 {
			out = append(out, key, group[at+1])
		}
	}
	return out
}

// authority signs certificates.
type authority struct {
	t    *testing.T
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newAuthority(t *testing.T) *authority {
	t.Helper()
	a := &authority{t: t}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "world"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour)}
	a.key, a.cert = sign(t, template, nil, nil)
	a.pem = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw})
	return a
}

func (a *authority) issue(names ...string) tls.Certificate {
	a.t.Helper()
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<60))
	if err != nil {
		a.t.Fatal(err)
	}
	key, cert := sign(a.t, &x509.Certificate{SerialNumber: serial, DNSNames: names, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour)}, a.cert, a.key)
	return tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: key, Leaf: cert}
}

func sign(t *testing.T, template, parent *x509.Certificate, by *ecdsa.PrivateKey) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if parent == nil {
		parent, by = template, key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, by)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

const (
	operatorUser         = "chunkdb_operator"
	operatorText         = "hunter2-operator"
	memberNames          = "*.world-members.games.svc"
	refusedLogin         = "-ERR AUTH_FAILED reason=auth_failed invalid user or password\r\n"
	showGroup            = "SHOW REPLICATION GROUP"
	salt                 = "fake-salt-16byte"
	iterations           = 4096
	replyOK              = "+OK\r\n"
	outcomeUnknownPrefix = "-ERR OUTCOME_UNKNOWN stage="
)

var operatorPassword = NewPassword(operatorText)

// fake is a server that speaks the protocol over TLS. A field can change while it runs, under the lock.
type fake struct {
	t       *testing.T
	address string

	mu          sync.Mutex
	certificate tls.Certificate
	group       fields // the reply of SHOW REPLICATION GROUP
	version     string
	users       map[string]string // name to verifier
	id          uint64            // of the last connection
	conns       []net.Conn
	statements  []string
	// ended gets a value for each connection that is over.
	ended chan struct{}
	// login replaces the reply of AUTH if it is not empty.
	login string
	// forged makes the greeting prove the wrong thing.
	forged bool
	// replied runs under the lock after the reply to a statement was sent.
	replied func(conn net.Conn, statement string)
	// answer replaces the reply of a statement if it is not nil. An empty reply closes the connection.
	answer func(conn net.Conn, statement string) string
}

func verifier(t *testing.T, password Password) string {
	t.Helper()
	v, err := chunkdb.ComputeVerifierWithSalt(password.reveal(), []byte(salt), iterations)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func start(t *testing.T, ca *authority, group fields) *fake {
	t.Helper()
	f := &fake{t: t, certificate: ca.issue(memberNames), group: group, version: "2.0.0", ended: make(chan struct{}, 100),
		users: map[string]string{operatorUser: verifier(t, operatorPassword)}}
	f.address = listen(t, func(conn net.Conn) {
		f.mu.Lock()
		f.conns = append(f.conns, conn)
		f.mu.Unlock()
		f.serve(tls.Server(conn, &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			c := f.certificate
			return &c, nil
		}}))
	})
	t.Cleanup(func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, conn := range f.conns {
			_ = conn.Close()
		}
	})
	return f
}

// listen runs serve for each connection to a local port.
func listen(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serve(conn)
		}
	}()
	return listener.Addr().String()
}

// set changes the server while it runs.
func (f *fake) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

// ran returns the statements after the login, without SHOW REPLICATION GROUP.
func (f *fake) ran() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(f.statements), func(s string) bool { return s == showGroup })
}

func (f *fake) logins() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.id
}

var parameter = regexp.MustCompile(`\$[0-9]+`)

func (f *fake) serve(conn *tls.Conn) {
	defer func() { _ = conn.Close(); f.ended <- struct{}{} }()
	reader := bufio.NewReader(conn)
	var user, bare, first, binding string
	for {
		statement, params, err := request(reader)
		if err != nil {
			return
		}
		var reply string
		switch {
		case strings.HasPrefix(statement, "HELLO 3 USER "):
			user = strings.Fields(statement)[3]
			state := conn.ConnectionState()
			exported, err := state.ExportKeyingMaterial("EXPORTER-Channel-Binding", nil, 32)
			const header = "p=tls-exporter,,"
			if err != nil || !strings.HasPrefix(params[0], header) {
				f.t.Errorf("the login is not bound to its connection: %v", err)
				return
			}
			binding = "c=" + base64.StdEncoding.EncodeToString(append([]byte(header), exported...))
			bare = strings.TrimPrefix(params[0], header)
			_, nonce, _ := strings.Cut(bare, ",r=")
			first = "r=" + nonce + "server,s=" + f.saltOf(user) + ",i=" + strconv.Itoa(iterations)
			reply = "+SCRAM " + first + "\r\n"
		case statement == "AUTH $1":
			reply = f.greet(user, bare, first, binding, params[0])
		default:
			reply = f.run(conn, statement, params)
		}
		if reply == "" {
			return
		}
		if _, err := io.WriteString(conn, reply); err != nil {
			return
		}
		f.mu.Lock()
		if f.replied != nil {
			f.replied(conn, statement)
		}
		f.mu.Unlock()
	}
}

func request(reader *bufio.Reader) (statement string, params []string, err error) {
	line := func() (string, error) {
		text, err := reader.ReadString('\n')
		return strings.TrimRight(text, "\r\n"), err
	}
	if statement, err = line(); err != nil {
		return "", nil, err
	}
	for range parameter.FindAllString(statement, -1) {
		size, err := line()
		if err != nil {
			return "", nil, err
		}
		n, err := strconv.Atoi(strings.TrimPrefix(size, "$"))
		if err != nil {
			return "", nil, err
		}
		body := make([]byte, n+2)
		if _, err := io.ReadFull(reader, body); err != nil {
			return "", nil, err
		}
		params = append(params, string(body[:n]))
	}
	return statement, params, nil
}

// saltOf returns the salt in the verifier of a user. An unknown user gets one too, as on the server.
func (f *fake) saltOf(user string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if parts := verifierParts(f.users[user]); parts != nil {
		return parts[2]
	}
	return base64.StdEncoding.EncodeToString([]byte(salt))
}

// verifierParts are the name, the iterations, the salt, the stored key and the server key.
func verifierParts(verifier string) []string {
	parts := strings.FieldsFunc(verifier, func(r rune) bool { return r == '$' || r == ':' })
	if len(parts) != 5 {
		return nil
	}
	return parts
}

// greet checks the proof with the verifier and answers with the greeting.
func (f *fake) greet(user, bare, first, binding, final string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.login != "" {
		return f.login
	}
	parts := verifierParts(f.users[user])
	if parts == nil {
		return refusedLogin
	}
	stored, _ := base64.StdEncoding.DecodeString(parts[3])
	serverKey, _ := base64.StdEncoding.DecodeString(parts[4])
	unsigned, proofText, _ := strings.Cut(final, ",p=")
	proof, err := base64.StdEncoding.DecodeString(proofText)
	nonce, _, _ := strings.Cut(first, ",")
	if err != nil || len(proof) != sha256.Size || unsigned != binding+","+nonce {
		return refusedLogin
	}
	message := bare + "," + first + "," + unsigned
	key := mac(stored, message)
	for i := range key {
		key[i] ^= proof[i]
	}
	if sum := sha256.Sum256(key); !hmac.Equal(sum[:], stored) {
		return refusedLogin
	}
	if f.forged {
		serverKey = stored
	}
	f.id++
	one := number(1 << 20)
	return fields{
		"protocol", number(3), "server_version", bulk(f.version), "max_line_bytes", one, "max_parameters", number(65535),
		"max_area_chunks", one, "max_response_bytes", one, "max_scan_limit", number(1024),
		"server_signature", bulk("v=" + base64.StdEncoding.EncodeToString(mac(serverKey, message))), "connection_id", number(f.id),
		"features", list(bulk("protocol_foundation"), bulk("quorum_failover")), "options", fields{"client_name", bulk(clientName)}.encode(),
		"not_applied", fields{}.encode(), "idle_timeout_ms", number(60000),
		"limits", fields{"max_area_chunks", one, "max_area_response_bytes", one, "txn_max_written_chunks", one, "txn_max_read_chunks", one,
			"max_watches", one, "max_returning_rows", one, "max_expression_nodes", one}.encode(),
		"replication", fields{"role", bulk("unknown"), "read_only", flag(true), "group", greeting(f.group).encode()}.encode(),
	}.encode()
}

func mac(key []byte, message string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(message))
	return h.Sum(nil)
}

var userStatement = regexp.MustCompile(`^(CREATE|ALTER) USER (?:IF NOT EXISTS )?([a-z_]+) VERIFIER \$1`)

func (f *fake) run(conn net.Conn, statement string, params []string) string {
	f.mu.Lock()
	f.statements = append(f.statements, statement)
	answer, group := f.answer, f.group
	if m := userStatement.FindStringSubmatch(statement); m != nil && answer == nil && (m[1] == "ALTER" || f.users[m[2]] == "") {
		f.users[m[2]] = params[0]
	}
	f.mu.Unlock()
	switch {
	case answer != nil:
		return answer(conn, statement)
	case statement == showGroup:
		return group.encode()
	}
	return replyOK
}

// target is the member n at the address of a fake.
func (f *fake) target(n int) Target {
	return Target{Member: node(n), Endpoint: endpoint(n), Address: f.address}
}

func client(t *testing.T, ca *authority) *Client {
	t.Helper()
	c, err := New(Config{User: operatorUser, Password: operatorPassword, CA: ca.pem})
	if err != nil {
		t.Fatal(err)
	}
	// No test depends on a time limit. Those that need one end it themselves.
	c.limited = func(ctx context.Context, _ string, _ time.Duration) (context.Context, context.CancelFunc) {
		return context.WithCancel(ctx)
	}
	return c
}
