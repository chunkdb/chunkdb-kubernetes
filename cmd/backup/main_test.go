package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup"
	"github.com/chunkdb/chunkdb-kubernetes/internal/backup/backuptest"
	"github.com/chunkdb/chunkdb-kubernetes/internal/command"
	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

const directory = "00112233445566778899aabbccddeeff"

// The test program is also the tool that checks a backup.
func TestMain(m *testing.M) {
	if len(os.Args) == 3 && os.Args[1] == "--check" {
		os.Exit(tool(os.Args[2]))
	}
	os.Exit(m.Run())
}

func tool(file string) int {
	data, err := os.ReadFile(file)
	switch {
	case err != nil:
		fmt.Fprintln(os.Stderr, err)
		return 1
	case len(os.Environ()) > 3 || filepath.Dir(file) != os.Getenv("TMPDIR"):
		// The system can add one variable of its own.
		fmt.Fprintln(os.Stderr, "wrong environment", os.Environ())
		return 1
	case bytes.Contains(data, []byte("tables/broken/")):
		fmt.Fprintln(os.Stderr, "chunkdb_restore: chunk 1 2 is damaged")
		return 1
	case bytes.Contains(data, []byte("tables/silent/")):
		return 0
	}
	fmt.Println("table world: epoch 0102030405060708090a0b0c0d0e0f10 at revision 27")
	fmt.Printf("backup checked: tables=%d files=%d bytes=%d skipped_chunks=0 created_at_ms=%d\n",
		backuptest.Tables, backuptest.Files, backuptest.Bytes, time.Now().UnixMilli())
	return 0
}

// setup returns a directory for backups and the arguments of a run.
func setup(t *testing.T, table string) (string, []string) {
	t.Helper()
	fake := backuptest.Serve(t, map[string]string{
		"HELLO": backuptest.Hello(""), "BACKUP STREAM": backuptest.Frames(backuptest.Stream(directory, table)),
		"HELLO 3 USER": "-ERR AUTH_FAILED invalid user or password\r\n",
	}, nil)
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	return target, []string{"run", "--uri", "chunk://" + fake.Address + "/", "--staging-dir", t.TempDir(), "--restore-tool", self, "--dir", target}
}

func write(t *testing.T, directory string, files map[string]string) string {
	t.Helper()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return directory
}

func objects(t *testing.T, target string) []store.Object {
	t.Helper()
	dir, err := store.OpenDir(target)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	objects, err := dir.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	return objects
}

func TestRun(t *testing.T) {
	target, args := setup(t, "world")
	result := filepath.Join(write(t, t.TempDir(), map[string]string{"result": "old text that is longer than the record " + strings.Repeat("x", 1000)}), "result")
	var output bytes.Buffer
	if code := run(t.Context(), append(args, "--result-file", result), &output); code != 0 {
		t.Fatalf("exit %d\n%s", code, output.String())
	}
	data, err := os.ReadFile(result)
	if err != nil {
		t.Fatal(err)
	}
	var record backup.Record
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("%v in %s", err, data)
	}
	dir, err := store.OpenDir(target)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if loaded, err := backup.Load(t.Context(), dir, record.Name); err != nil || loaded != record {
		t.Errorf("%+v, %v, want %+v", loaded, err, record)
	}
	if !strings.Contains(output.String(), record.Name) {
		t.Errorf("the log has no name:\n%s", output.String())
	}
}

func TestRunWithoutAResultFileStillCounts(t *testing.T) {
	target, args := setup(t, "world")
	var output bytes.Buffer
	if code := run(t.Context(), append(args, "--result-file", filepath.Join(target, "missing")), &output); code != 0 || len(objects(t, target)) != 2 {
		t.Errorf("exit %d\n%s", code, output.String())
	}
}

func TestRunFails(t *testing.T) {
	for table, want := range map[string]string{"broken": "chunk 1 2 is damaged", "silent": "did not confirm"} {
		target, args := setup(t, table)
		var output bytes.Buffer
		if code := run(t.Context(), args, &output); code != exitFailed || !strings.Contains(output.String(), want) || len(objects(t, target)) != 0 {
			t.Errorf("%s: exit %d, %v\n%s", table, code, objects(t, target), output.String())
		}
	}
	target, args := setup(t, "world")
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	if code := run(stopped, args, &bytes.Buffer{}); code != exitFailed || len(objects(t, target)) != 0 {
		t.Errorf("after a signal: exit %d", code)
	}
}

func TestRunReportsRetention(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads every file")
	}
	target, args := setup(t, "world")
	if code := run(t.Context(), args, &bytes.Buffer{}); code != 0 {
		t.Fatal(code)
	}
	old := objects(t, target)
	// The old record is there, but nobody can read it.
	if err := os.Chmod(filepath.Join(target, old[1].Key), 0); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if code := run(t.Context(), append(args, "--keep", "1"), &output); code != exitRetention || !strings.Contains(output.String(), "complete, but") || len(objects(t, target)) != 4 {
		t.Errorf("exit %d\n%s", code, output.String())
	}
}

func TestSecretsStayOut(t *testing.T) {
	const password, key = "correct horse battery", "s3-secret-key-1234"
	_, args := setup(t, "world")
	secrets := write(t, t.TempDir(), map[string]string{"password": password + "\n", "accessKeyID": "KEYID-1234", "secretAccessKey": key, "sessionToken": "token-1234"})
	i := slices.Index(args, "--uri") + 1
	args[i] = strings.Replace(args[i], "chunk://", "chunk://backup@", 1)
	var output bytes.Buffer
	if code := run(t.Context(), append(args, "--password-file", filepath.Join(secrets, "password")), &output); code != exitFailed || !strings.Contains(output.String(), "AUTH_FAILED") {
		t.Errorf("exit %d\n%s", code, output.String())
	}
	if strings.Contains(output.String(), password) {
		t.Errorf("the log has the password:\n%s", output.String())
	}

	output.Reset()
	out := command.NewLog("chunkdb-backup", &output)
	var target command.Store
	flags := flag.NewFlagSet("", flag.ContinueOnError)
	target.Flags(flags)
	if err := flags.Parse([]string{"--s3-endpoint", "https://s3.example.com", "--s3-bucket", "maps", "--s3-credentials-dir", secrets}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := target.Open(out); err != nil {
		t.Fatal(err)
	}
	out.Printf("the service said: %s, %s and %s are wrong", "KEYID-1234", key, "token-1234")
	if text := output.String(); text != "chunkdb-backup: the service said: [secret], [secret] and [secret] are wrong\n" {
		t.Error(text)
	}
}

func TestWrongSettings(t *testing.T) {
	target, good := setup(t, "world")
	empty := t.TempDir()
	full := write(t, t.TempDir(), map[string]string{"accessKeyID": "a", "secretAccessKey": "b"})
	half := write(t, t.TempDir(), map[string]string{"accessKeyID": "a", "secretAccessKey": ""})
	with := func(change ...string) []string { return append(slices.Clone(good), change...) }
	s3 := func(credentials string) []string {
		return with("--dir", "", "--s3-endpoint", "https://s3.example.com", "--s3-bucket", "maps", "--s3-credentials-dir", credentials)
	}
	for name, args := range map[string][]string{
		"nothing":                nil,
		"unknown command":        {"restore"},
		"unknown flag":           with("--insecure"),
		"extra argument":         with("now"),
		"no server":              with("--uri", ""),
		"another protocol":       with("--uri", "https://server/"),
		"password in the URI":    with("--uri", "chunk://backup:the-password@server/"),
		"user without password":  with("--uri", "chunk://backup@server/"),
		"CA without TLS":         with("--ca-file", os.DevNull),
		"two stores":             with("--s3-endpoint", "https://s3.example.com"),
		"no store":               with("--dir", ""),
		"volume is not mounted":  with("--dir", filepath.Join(target, "missing")),
		"no bucket":              with("--dir", "", "--s3-endpoint", "https://s3.example.com"),
		"no credentials":         s3(empty),
		"bucket without TLS":     append(s3(full), "--s3-endpoint", "http://s3.example.com"),
		"empty secret key":       s3(half),
		"keep nothing":           with("--keep", "0"),
		"negative days":          with("--days", "-1"),
		"no time":                with("--timeout", "0s"),
		"no tool to check with":  with("--restore-tool", filepath.Join(target, "missing")),
		"install without a file": {"install"},
	} {
		var output bytes.Buffer
		if code := run(t.Context(), args, &output); code != exitSettings || !strings.Contains(output.String(), "wrong settings") {
			t.Errorf("%s: exit %d\n%s", name, code, output.String())
		}
		if strings.Contains(output.String(), "the-password") {
			t.Errorf("%s: the log has the password:\n%s", name, output.String())
		}
	}
	if len(objects(t, target)) != 0 {
		t.Error("something was stored")
	}
}

func TestHelp(t *testing.T) {
	var output bytes.Buffer
	if code := run(t.Context(), []string{"run", "--help"}, &output); code != 0 || !strings.Contains(output.String(), "Exit codes") || !strings.Contains(output.String(), "-staging-dir") {
		t.Errorf("exit %d\n%s", code, output.String())
	}
}

func TestInstall(t *testing.T) {
	target := filepath.Join(t.TempDir(), "chunkdb-backup")
	if code := run(t.Context(), []string{"install", target}, &bytes.Buffer{}); code != 0 {
		t.Fatal(code)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(target)
	if err != nil || info.Mode().Perm()&0o555 != 0o555 {
		t.Fatalf("%v, %v", info.Mode(), err)
	}
	if got, err := os.ReadFile(target); err != nil || !bytes.Equal(got, want) {
		t.Errorf("%d bytes instead of %d, %v", len(got), len(want), err)
	}
}
