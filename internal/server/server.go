// Package server reads and changes the servers of one group. No other part of the operator talks to them.
//
// Every call opens its own connection to one exact address and closes it at the end. A pod that starts again under
// the same name is a new server, and no connection to the old one can speak for it. A change names what the caller
// has read, and nothing is sent if another server, another leader or another term answers. If the connection breaks,
// no other one takes its place.
//
// All connections use TLS with the certificates of the group and check the name in the certificate. A login is bound
// to its connection. No error holds a password.
package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/chunkdb/chunkdb-go/v2"
)

const (
	// readLimit is how long one member may take for one answer.
	readLimit = 3 * time.Second
	// changeLimit covers a handover and a change of the members with the limits of the server.
	changeLimit = 20 * time.Second
	// clientName is what the server shows for the connections of the operator.
	clientName = "chunkdb-operator"
)

// Password is a secret text. Printing it, or a value that contains it, never shows the text. It is a function,
// because the package fmt does not ask an unexported field how to print itself. The zero value is no password.
type Password struct{ text func() string }

const hidden = "[hidden]"

// NewPassword wraps a password.
func NewPassword(text string) Password {
	if text == "" {
		return Password{}
	}
	return Password{func() string { return text }}
}

func (p Password) empty() bool { return p.text == nil }

func (p Password) reveal() string {
	if p.empty() {
		return ""
	}
	return p.text()
}

// Format hides the password from the package fmt.
func (Password) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, hidden) }

// String is a placeholder too.
func (Password) String() string { return hidden }

// MarshalText hides the password from loggers and encoders.
func (Password) MarshalText() ([]byte, error) { return []byte(hidden), nil }

// Config says how to reach the servers of one group.
type Config struct {
	// User and Password are the login of the operator.
	User     string
	Password Password
	// CA holds the certificates that verify the servers, in PEM form. There are two of them while the CA changes.
	CA []byte
}

// Client reads and changes the servers of one group. It keeps no connection and no state, so make a new one when the
// password or the CA changes. It is safe for concurrent use.
type Client struct {
	config Config
	roots  *x509.CertPool
	// limited gives a call its time. Tests replace it.
	limited func(ctx context.Context, member string, limit time.Duration) (context.Context, context.CancelFunc)
}

// New checks the configuration. It opens no connection.
func New(config Config) (*Client, error) {
	roots := x509.NewCertPool()
	switch {
	case config.User == "" || config.Password.empty():
		return nil, errors.New("the login of the operator needs a user and a password")
	case !roots.AppendCertsFromPEM(config.CA):
		return nil, errors.New("the CA of the group holds no certificate")
	}
	return &Client{config: config, roots: roots, limited: func(ctx context.Context, _ string, limit time.Duration) (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, limit)
	}}, nil
}

// Target is one server at its own address.
type Target struct {
	// Member is the name that the server has to answer with.
	Member string
	// Endpoint is the chunks:// URI of the member. The certificate must have its host.
	Endpoint string
	// Address is a host and a port to connect to in place of the endpoint. The address of the pod works before the
	// name of the member points to a new pod, and also if the endpoint is only for clients outside the cluster.
	Address string
	// Limit is the time for one read of the member. Zero is the usual one. A caller that asks often gives a member that
	// was silent the last time less, so that a lost node does not hold it up.
	Limit time.Duration
}

// dial returns the host and the port to connect to, and the name that the certificate must have.
func (t Target) dial() (host string, port int, name string, err error) {
	uri, err := chunkdb.ParseURI(t.Endpoint)
	if err != nil || !uri.Secure || uri.User != "" || uri.Password != "" || strings.Trim(uri.Path, "/") != "" || len(uri.Addresses()) != 1 {
		// The endpoint is not repeated here, because it could hold a password by mistake.
		return "", 0, "", errors.New("the endpoint must be chunks://host:port/ with one address and no login")
	}
	host, port, name = uri.Host, uri.Port, uri.Host
	if t.Address != "" {
		var text string
		if host, text, err = net.SplitHostPort(t.Address); err == nil {
			port, err = strconv.Atoi(text)
		}
		if err != nil || host == "" || port < 1 || port > 65535 {
			return "", 0, "", fmt.Errorf("the address %q is not host:port", t.Address)
		}
	}
	return host, port, name, nil
}

// Failure says why a member gave no usable answer.
type Failure string

const (
	// NoAnswer means that nobody listens, that the connection broke or that the time was over.
	NoAnswer Failure = "NoAnswer"
	// Denied means that the user or the password is wrong, or that the user has too few rights.
	Denied Failure = "Denied"
	// Banned means that the server takes no login from this address for a while, after too many wrong ones. It says
	// nothing about the password.
	Banned Failure = "Banned"
	// NoGroupUsers means that the server does not know the users of the group yet, because it looks for the group or
	// copies its first directory. The password can be right.
	NoGroupUsers Failure = "NoGroupUsers"
	// BadCertificate means that the certificate does not belong to the member or to the CA.
	BadCertificate Failure = "BadCertificate"
	// Busy means that the server works but could not take this login now. The next one can work.
	Busy Failure = "Busy"
	// Standalone means that the server runs without a group and does not look for one.
	Standalone Failure = "Standalone"
	// WrongMember means that a member with another name answers at this address.
	WrongMember Failure = "WrongMember"
	// NotUnderstood means that something answers that is no server of a known version.
	NotUnderstood Failure = "NotUnderstood"
	// Misconfigured means that the operator could not even begin, because the target is wrong.
	Misconfigured Failure = "Misconfigured"
)

// Error is a failure of one member. Its text names the member and never holds a password.
type Error struct {
	Member  string
	Failure Failure
	Text    string
	cause   error
}

func (e *Error) Error() string { return e.Member + ": " + e.Text }

// Unwrap gives the cause, for example the end of a context.
func (e *Error) Unwrap() error { return e.cause }

func failed(member string, err error) *Error {
	failure := failureOf(err)
	text := map[Failure]string{
		NoAnswer: "no answer", Denied: "the server refused the login or the right", BadCertificate: "the certificate is not accepted",
		Banned: "the server takes no login from the operator for a while", NoGroupUsers: "the server knows no users of the group yet",
		Busy: "the server could not take the login now", NotUnderstood: "the answer is not understood",
	}[failure]
	return &Error{Member: member, Failure: failure, Text: text + ": " + err.Error(), cause: err}
}

// failureOf sorts the errors of the client and of a bare TLS connection.
func failureOf(err error) Failure {
	var (
		typed       *chunkdb.Error
		certificate *tls.CertificateVerificationError
		network     *net.OpError
	)
	known := errors.As(err, &typed)
	reason := ""
	if known {
		// The last login that a connection may try has its own reason in another field.
		if reason = typed.Metadata.Reason; reason == "auth_failure_limit" {
			reason = typed.Metadata.LoginReason
		}
	}
	switch {
	case errors.As(err, &certificate):
		return BadCertificate
	case reason == "auth_ban":
		return Banned
	case reason == chunkdb.ReasonNoGroupUsers:
		return NoGroupUsers
	case reason == "stale_login":
		// The password was right, but the user changed during the login.
		return Busy
	case reason == "channel_binding":
		// Something between the operator and the server ends TLS.
		return NotUnderstood
	case errors.Is(err, chunkdb.ErrAuth), errors.Is(err, chunkdb.ErrPermissionDenied):
		return Denied
	case known && (typed.ServerCode == chunkdb.CodeBusy || typed.ServerCode == chunkdb.CodeRateLimited):
		return Busy
	case known && typed.ServerCode != "":
		return NotUnderstood
	case errors.As(err, &network):
		// The other side sent a TLS alert, so somebody is there.
		if network.Op == "remote error" {
			return NotUnderstood
		}
		return NoAnswer
	case errors.Is(err, chunkdb.ErrTimeout), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return NoAnswer
	}
	return NotUnderstood
}

// open logs in to one server. The context alone limits the time. The client never opens a second connection.
func (c *Client) open(ctx context.Context, t Target, user string, password Password) (*chunkdb.Client, *Error) {
	host, port, name, err := t.dial()
	if err != nil {
		return nil, &Error{Member: t.Member, Failure: Misconfigured, Text: err.Error(), cause: err}
	}
	db, err := chunkdb.Connect(ctx, chunkdb.Options{
		Host: host, Port: port, User: user, Password: password.reveal(), SingleConnection: true,
		TLS: true, TLSServerName: name, CA: c.config.CA, ChannelBinding: chunkdb.ChannelBindingRequire,
		ConnectTimeout: -1, CommandTimeout: -1,
		SessionOptions: map[string]any{"client_name": clientName},
	})
	if err != nil {
		return nil, failed(t.Member, err)
	}
	return db, nil
}
