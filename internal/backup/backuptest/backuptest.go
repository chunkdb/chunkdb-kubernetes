// Package backuptest has a backup stream and a server for tests.
package backuptest

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"net"
	"strings"
	"sync"
	"testing"
)

// Stream encodes a backup of one table in the format of the server. id is the ID of the data directory in hex.
func Stream(id, table string) []byte { return stream(id, table, nil) }

// GroupStream is a Stream of a member of a group. It names the last entry of the log that it has.
func GroupStream(id, table, group string, term, index uint64) []byte {
	le := binary.LittleEndian
	groupID, err := hex.DecodeString(group)
	if err != nil {
		panic(err)
	}
	origin := make([]byte, 100)
	le.PutUint16(origin, 1)
	copy(origin[4:], groupID)
	le.PutUint64(origin[52:], term)
	le.PutUint64(origin[60:], index)
	options := le.AppendUint16(nil, 4)
	options = le.AppendUint16(options, uint16(len(origin)))
	return stream(id, table, append(options, origin...))
}

// Manifest encodes the manifest of a data directory with this ID.
func Manifest(id string) []byte { return manifest(id, nil) }

func manifest(id string, options []byte) []byte {
	le := binary.LittleEndian
	directory, err := hex.DecodeString(id)
	if err != nil {
		panic(err)
	}
	manifest := append([]byte("CKDM\x02\x00\x00\x00"), make([]byte, 12)...)
	manifest = append(manifest, directory...)
	manifest = le.AppendUint32(manifest, uint32(len(options)))
	manifest = append(manifest, options...)
	return le.AppendUint32(manifest, crc32.ChecksumIEEE(manifest))
}

func stream(id, table string, options []byte) []byte {
	le := binary.LittleEndian
	manifest := manifest(id, options)

	container := append([]byte("CKST\x01\x00\x00\x00"), make([]byte, 8)...)
	container = le.AppendUint32(container, 1)
	container = le.AppendUint32(container, 2)
	container = le.AppendUint32(container, uint32(len(table)))
	container = append(container, table...)
	container = append(container, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)
	container = le.AppendUint64(container, 27)
	digest := crc32.ChecksumIEEE(container)
	for _, file := range []struct{ name, contents string }{
		{"tables/" + table + "/table.manifest", "a table"},
		{"chunkdb.manifest", string(manifest)},
	} {
		descriptor := le.AppendUint32(nil, uint32(len(file.name)))
		descriptor = append(descriptor, file.name...)
		descriptor = le.AppendUint64(descriptor, uint64(len(file.contents)))
		descriptor = le.AppendUint32(descriptor, crc32.ChecksumIEEE([]byte(file.contents)))
		digest = crc32.Update(digest, crc32.IEEETable, descriptor)
		container = append(append(container, descriptor...), file.contents...)
	}
	return le.AppendUint32(append(container, "CKBE"...), digest)
}

// The numbers of every Stream.
const (
	Tables = 1
	Files  = 2
	Bytes  = 7 + 44
)

// Bulk, Map and the others encode a RESP3 value.
func Bulk(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }

// Int encodes an integer.
func Int(n uint64) string { return fmt.Sprintf(":%d\r\n", n) }

// Bool encodes a Boolean.
func Bool(b bool) string { return map[bool]string{true: "#t\r\n", false: "#f\r\n"}[b] }

// Array encodes values.
func Array(values ...string) string {
	return fmt.Sprintf("*%d\r\n", len(values)) + strings.Join(values, "")
}

// Map encodes names, each followed by its encoded value.
func Map(fields ...string) string {
	var text strings.Builder
	fmt.Fprintf(&text, "%%%d\r\n", len(fields)/2)
	for i := 0; i < len(fields); i += 2 {
		text.WriteString(Bulk(fields[i]) + fields[i+1])
	}
	return text.String()
}

// Frames is the whole reply to BACKUP STREAM.
func Frames(stream []byte) string {
	return "+BACKUP STREAM\r\n" + Bulk(string(stream[:7])) + Bulk(string(stream[7:])) + Bulk("")
}

// Hello is the greeting of a server without logins. group is the encoded state of a group member, or empty.
func Hello(group string) string {
	fields := []string{
		"protocol", Int(3), "server_version", Bulk("test"), "max_line_bytes", Int(65536), "max_parameters", Int(65535),
		"max_area_chunks", Int(256), "max_response_bytes", Int(64 << 20), "max_scan_limit", Int(1024),
		"server_signature", "_\r\n", "features", Array(), "connection_id", Int(1), "idle_timeout_ms", Int(60000),
		"options", Map(), "not_applied", Map(),
	}
	if group != "" {
		fields = append(fields, "replication", Map("role", Bulk("mixed"), "read_only", Bool(false), "group", group))
	}
	return Map(fields...)
}

// Server answers statements with fixed replies.
type Server struct {
	Address string

	mu         sync.Mutex
	replies    map[string]string
	statements []string
}

// Set changes the reply to a statement. The connection closes after a reply to BACKUP STREAM.
func (s *Server) Set(statement, reply string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replies[statement] = reply
}

// Asked tells whether a statement has arrived.
func (s *Server) Asked(statement string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, one := range s.statements {
		if one == statement {
			return true
		}
	}
	return false
}

// Serve starts a server. wrap can put TLS around the listener.
func Serve(t *testing.T, replies map[string]string, wrap func(net.Listener) net.Listener) *Server {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Address: listener.Addr().String(), replies: replies}
	if wrap != nil {
		listener = wrap(listener)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go s.serve(connection)
		}
	}()
	return s
}

func (s *Server) serve(connection net.Conn) {
	defer connection.Close()
	reader := bufio.NewReader(connection)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		statement := strings.TrimRight(line, "\r\n")
		// A parameter follows as "$<length>" and a line.
		if strings.HasPrefix(statement, "$") {
			continue
		}
		s.mu.Lock()
		s.statements = append(s.statements, statement)
		verb := statement
		if strings.HasPrefix(verb, "HELLO 3 USER") {
			verb = "HELLO 3 USER"
		} else if strings.HasPrefix(verb, "HELLO") {
			verb = "HELLO"
		}
		reply, known := s.replies[verb]
		s.mu.Unlock()
		if !known {
			// The content of a parameter needs no answer.
			continue
		}
		if _, err := connection.Write([]byte(reply)); err != nil || verb == "BACKUP STREAM" {
			return
		}
	}
}
