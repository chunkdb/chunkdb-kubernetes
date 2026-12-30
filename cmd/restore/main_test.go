package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup"
	"github.com/chunkdb/chunkdb-kubernetes/internal/backup/backuptest"
)

const (
	directory = "00112233445566778899aabbccddeeff"
	name      = "server-" + directory + "/20261230T030000Z-0123456789abcdef"
	password  = "correct horse battery"
)

// The test program is also both tools of the server image.
func TestMain(m *testing.M) {
	switch args := os.Args[1:]; {
	case len(args) == 2 && strings.HasSuffix(args[0], ".ckst"):
		os.Exit(restore(args[0], args[1]))
	case len(args) == 6 && args[0] == "--data-dir":
		os.Exit(setAdministrator(args[1], args[2:]))
	}
	os.Exit(m.Run())
}

func restore(file, target string) int {
	data, err := os.ReadFile(file)
	if err != nil || bytes.Contains(data, []byte("tables/broken/")) {
		fmt.Fprintln(os.Stderr, "chunkdb_restore: chunk 1 2 is damaged", err)
		return 1
	}
	if os.Mkdir(target, 0o700) != nil || os.WriteFile(filepath.Join(target, "chunkdb.manifest"), backuptest.Manifest(strings.Repeat("ab", 16)), 0o600) != nil {
		return 1
	}
	return 0
}

func setAdministrator(directory string, args []string) int {
	data, err := os.ReadFile(args[3])
	if err != nil || args[0] != "set-administrator" || args[2] != "--password-file" || strings.TrimSpace(string(data)) != password {
		fmt.Fprintf(os.Stderr, "chunkdb_admin: wrong password %s\n", data)
		return 1
	}
	if os.WriteFile(filepath.Join(directory, "administrator"), []byte(args[1]), 0o600) != nil {
		return 1
	}
	return 0
}

// setup returns a volume and the arguments of a run.
func setup(t *testing.T, table string) (volume string, args []string) {
	t.Helper()
	source, volume := t.TempDir(), t.TempDir()
	stream := backuptest.Stream(directory, table)
	digest := sha256.Sum256(stream)
	record, err := json.Marshal(backup.Record{Format: 1, Name: name, SizeBytes: int64(len(stream)), SHA256: hex.EncodeToString(digest[:]),
		CreatedAt: time.Date(2026, 12, 30, 3, 0, 0, 0, time.UTC), Origin: backup.Origin{Kind: backup.KindServer, ID: directory}, Tables: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(source, "server-"+directory), 0o700); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(t.TempDir(), "password")
	for file, content := range map[string][]byte{filepath.Join(source, name+".ckst"): stream, filepath.Join(source, name+".json"): record, secret: []byte(password + "\n")} {
		if err := os.WriteFile(file, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return volume, []string{"run", "--name", name, "--data-dir", filepath.Join(volume, "data"), "--dir", source,
		"--restore-tool", self, "--admin-tool", self, "--admin-user", "operator", "--admin-password-file", secret}
}

func with(args []string, change ...string) []string { return append(slices.Clone(args), change...) }

func TestRun(t *testing.T) {
	volume, args := setup(t, "world")
	result := filepath.Join(t.TempDir(), "result")
	if err := os.WriteFile(result, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // A repeat changes nothing.
		var output bytes.Buffer
		if code := run(t.Context(), with(args, "--result-file", result, "--require-host", host), &output); code != 0 {
			t.Fatalf("exit %d\n%s", code, output.String())
		}
	}
	if data, err := os.ReadFile(filepath.Join(volume, "data", "administrator")); err != nil || string(data) != "operator" {
		t.Errorf("administrator %q, %v", data, err)
	}
	var record backup.Record
	if data, err := os.ReadFile(result); err != nil || json.Unmarshal(data, &record) != nil || record.Name != name {
		t.Errorf("result %s, %v", data, err)
	}
	var output bytes.Buffer
	other := strings.Replace(name, "0123", "3210", 1)
	if code := run(t.Context(), with(args, "--name", other), &output); code != exitSettings || !strings.Contains(output.String(), "not empty") {
		t.Errorf("another backup into the same directory: exit %d\n%s", code, output.String())
	}
}

func TestRunFails(t *testing.T) {
	volume, args := setup(t, "broken")
	var output bytes.Buffer
	if code := run(t.Context(), args, &output); code != exitFailed || !strings.Contains(output.String(), "chunk 1 2 is damaged") {
		t.Errorf("exit %d\n%s", code, output.String())
	}
	volume2, args := setup(t, "world")
	if err := os.WriteFile(args[len(args)-1], []byte("another password"), 0o600); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if code := run(t.Context(), args, &output); code != exitFailed || strings.Contains(output.String(), "another password") || !strings.Contains(output.String(), "[secret]") {
		t.Errorf("exit %d\n%s", code, output.String())
	}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	if code := run(stopped, args, &output); code != exitFailed {
		t.Errorf("after a signal: exit %d", code)
	}
	for _, volume := range []string{volume, volume2} {
		if left, _ := os.ReadDir(volume); len(left) != 1 || left[0].Name() != "chunkdb-restore.lock" {
			t.Errorf("left: %v", left)
		}
	}
}

func TestWrongSettings(t *testing.T) {
	volume, good := setup(t, "world")
	for what, args := range map[string][]string{
		"nothing":                nil,
		"unknown command":        {"backup"},
		"unknown flag":           with(good, "--force"),
		"extra argument":         with(good, "now"),
		"no name":                with(good, "--name", ""),
		"a path as name":         with(good, "--name", "../"+name),
		"an ending in the name":  with(good, "--name", name+".ckst"),
		"no data directory":      with(good, "--data-dir", ""),
		"relative directory":     with(good, "--data-dir", "data"),
		"root as directory":      with(good, "--data-dir", "/"),
		"no store":               with(good, "--dir", ""),
		"no password":            with(good, "--admin-password-file", ""),
		"missing password":       with(good, "--admin-password-file", filepath.Join(volume, "missing")),
		"another host":           with(good, "--require-host", "world-7-0"),
		"longer than a hold":     with(good, "--timeout", "48h"),
		"no tool":                with(good, "--restore-tool", filepath.Join(volume, "missing")),
		"no tool for the users":  with(good, "--admin-tool", filepath.Join(volume, "missing")),
		"install without a file": {"install"},
	} {
		var output bytes.Buffer
		if code := run(t.Context(), args, &output); code != exitSettings || !strings.Contains(output.String(), "wrong settings") {
			t.Errorf("%s: exit %d\n%s", what, code, output.String())
		}
	}
	if left, _ := os.ReadDir(volume); len(left) != 0 {
		t.Errorf("left: %v", left)
	}
}
