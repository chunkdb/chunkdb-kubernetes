// Command chunkdb-backup makes one backup of a chunkdb server in a bucket or a directory and deletes old ones.
//
// It runs in the server image, whose chunkdb_restore checks the backup. The command install copies it there.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup"
	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

// The exit codes. The job repeats only a failure.
const (
	exitFailed = 1
	// exitSettings means that a repeat cannot help.
	exitSettings = 2
	// exitRetention means that the new backup is complete, but old ones could not be deleted.
	exitRetention = 3
)

const usage = `Usage:
  chunkdb-backup run --uri URI --password-file FILE --staging-dir DIR (--dir DIR | --s3-endpoint URL --s3-bucket NAME --s3-credentials-dir DIR) [flags]
  chunkdb-backup install FILE

run makes one backup, checks it with chunkdb_restore, stores it and deletes old ones.
install copies this program to FILE.

Exit codes: 0 done, 1 no backup was made, 2 wrong settings, 3 the backup is complete but old ones could not be deleted.

Flags of run:
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

// errSettings marks an error that a repeat of the same command cannot cure.
var errSettings = errors.New("wrong settings")

func run(ctx context.Context, args []string, output io.Writer) int {
	out := &redactor{output: output}
	var err error
	switch {
	case len(args) == 2 && args[0] == "install":
		err = install(args[1])
	case len(args) > 0 && args[0] == "run":
		err = runBackup(ctx, args[1:], out)
	default:
		err = fmt.Errorf("%w: use run or install", errSettings)
	}
	switch {
	case err == nil || errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, errSettings):
		out.log("%v", err)
		return exitSettings
	case errors.Is(err, backup.ErrRetention):
		out.log("%v", err)
		return exitRetention
	}
	out.log("no backup was made: %v", err)
	return exitFailed
}

type settings struct {
	uri, passwordFile, caFile, staging, tool, result string
	dir, credentials                                 string
	s3                                               store.S3Options
	retention                                        backup.Retention
	timeout                                          time.Duration
}

func parse(args []string, out *redactor) (settings, error) {
	var s settings
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&s.uri, "uri", "", "server as chunk://USER@HOST:4242/ or, with TLS, chunks://USER@HOST:4242/; for a group any members, with commas")
	flags.StringVar(&s.passwordFile, "password-file", "", "file with the password of the user, who needs the right BACKUP and for a group also MONITOR")
	flags.StringVar(&s.caFile, "ca-file", "", "certificates that can sign the one of the server; default: those of the system")
	flags.StringVar(&s.staging, "staging-dir", "", "directory with space for twice the backup")
	flags.StringVar(&s.tool, "restore-tool", "chunkdb_restore", "program that checks the backup")
	flags.StringVar(&s.dir, "dir", "", "directory for the backups")
	flags.StringVar(&s.s3.Endpoint, "s3-endpoint", "", "URL of the S3 service")
	flags.BoolVar(&s.s3.AllowHTTP, "s3-allow-http", false, "accept an http:// URL, which sends the backups without encryption")
	flags.StringVar(&s.s3.Bucket, "s3-bucket", "", "bucket for the backups")
	flags.StringVar(&s.s3.Prefix, "s3-prefix", "", "folder in the bucket")
	flags.StringVar(&s.s3.Region, "s3-region", "", "region, if the service does not tell it")
	flags.StringVar(&s.credentials, "s3-credentials-dir", "", "directory with the files accessKeyID and secretAccessKey, and if needed sessionToken and ca.crt")
	flags.IntVar(&s.retention.Keep, "keep", 7, "number of the newest backups to keep")
	flags.IntVar(&s.retention.Days, "days", 0, "keep also all backups that are younger")
	flags.DurationVar(&s.timeout, "timeout", 6*time.Hour, "time limit of the run")
	flags.StringVar(&s.result, "result-file", "", "existing file that gets the record of the new backup as JSON")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(out, usage)
			flags.SetOutput(out)
			flags.PrintDefaults()
			return s, err
		}
		return s, fmt.Errorf("%w: %w", errSettings, err)
	}
	problem := ""
	switch {
	case flags.NArg() > 0:
		problem = "unexpected argument"
	case s.uri == "" || s.staging == "":
		problem = "--uri and --staging-dir are needed"
	case (s.dir == "") == (s.s3.Endpoint == ""):
		problem = "give one of --dir and --s3-endpoint"
	case s.s3.Endpoint != "" && (s.s3.Bucket == "" || s.credentials == ""):
		problem = "--s3-endpoint needs --s3-bucket and --s3-credentials-dir"
	case s.retention.Keep < 1 || s.retention.Days < 0:
		problem = "--keep is at least 1 and --days at least 0"
	case s.timeout <= 0:
		problem = "--timeout is above 0"
	}
	if problem != "" {
		return s, fmt.Errorf("%w: %s", errSettings, problem)
	}
	return s, nil
}

func runBackup(ctx context.Context, args []string, out *redactor) error {
	s, err := parse(args, out)
	if err != nil {
		return err
	}
	server, err := s.server(out)
	if err != nil {
		return fmt.Errorf("%w: %w", errSettings, err)
	}
	target, closeTarget, err := s.store(out)
	if err != nil {
		return fmt.Errorf("%w: %w", errSettings, err)
	}
	defer closeTarget()
	tool, err := exec.LookPath(s.tool)
	if err != nil {
		return fmt.Errorf("%w: %w", errSettings, err)
	}
	job := backup.Job{
		Stream: server.Stream, Check: backup.Tool(tool), Store: target, Retention: s.retention,
		Staging: s.staging, Timeout: s.timeout, Now: time.Now, Log: out.log,
	}
	record, err := job.Run(ctx)
	if err != nil && !errors.Is(err, backup.ErrRetention) {
		return err
	}
	if reportErr := s.report(record); reportErr != nil {
		// The backup counts all the same, so a repeat would be wrong.
		out.log("the result file has no record: %v", reportErr)
	}
	return err
}

func (s settings) server(out *redactor) (*backup.Server, error) {
	uri, err := chunkdb.ParseURI(s.uri)
	if err != nil {
		// The text of the error can have a part of the URI, and someone may have put a password there.
		return nil, errors.New("--uri is no chunk:// or chunks:// URI")
	}
	if uri.Password != "" {
		return nil, errors.New("--uri must not have a password, use --password-file")
	}
	server := &backup.Server{URI: uri, Log: out.log}
	if uri.User != "" {
		if server.Password, err = out.secret(s.passwordFile); err != nil {
			return nil, err
		}
	}
	if s.caFile != "" {
		if !uri.Secure {
			return nil, errors.New("--ca-file needs a chunks:// URI")
		}
		if server.CA, err = os.ReadFile(s.caFile); err != nil {
			return nil, err
		}
	}
	return server, nil
}

func (s settings) store(out *redactor) (store.Store, func(), error) {
	if s.dir != "" {
		dir, err := store.OpenDir(s.dir)
		if err != nil {
			return nil, nil, err
		}
		return dir, func() { _ = dir.Close() }, nil
	}
	options := s.s3
	if options.Prefix = strings.Trim(options.Prefix, "/"); options.Prefix != "" {
		options.Prefix += "/"
	}
	options.Credentials = func() (store.Credentials, error) {
		var c store.Credentials
		var err error
		if c.AccessKeyID, err = out.secret(filepath.Join(s.credentials, "accessKeyID")); err != nil {
			return c, err
		}
		if c.SecretAccessKey, err = out.secret(filepath.Join(s.credentials, "secretAccessKey")); err != nil {
			return c, err
		}
		c.SessionToken, err = out.secret(filepath.Join(s.credentials, "sessionToken"))
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		return c, err
	}
	// Missing files are a wrong setting. Say so before the download.
	if _, err := options.Credentials(); err != nil {
		return nil, nil, err
	}
	ca, err := os.ReadFile(filepath.Join(s.credentials, "ca.crt"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	options.CA = ca
	bucket, err := store.OpenS3(options)
	return bucket, func() {}, err
}

// report writes the record where Kubernetes takes the termination message of the container.
func (s settings) report(record backup.Record) error {
	if s.result == "" {
		return nil
	}
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(s.result, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	return errors.Join(err, file.Close())
}

// install copies this program, because its image has no other program that could.
func install(target string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	from, err := os.Open(self)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	_, err = io.Copy(to, from)
	return errors.Join(err, to.Close())
}

// redactor writes log lines and takes every known secret out of them.
type redactor struct {
	mu      sync.Mutex
	output  io.Writer
	secrets []string
}

// secret reads a secret without the line break at its end.
func (r *redactor) secret(name string) (string, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return "", err
	}
	value := strings.TrimRight(string(data), "\r\n")
	if value == "" {
		return "", fmt.Errorf("%s is empty", name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	known := false
	for _, secret := range r.secrets {
		known = known || secret == value
	}
	if !known {
		r.secrets = append(r.secrets, value)
	}
	return value, nil
}

func (r *redactor) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	text := string(p)
	for _, secret := range r.secrets {
		text = strings.ReplaceAll(text, secret, "[secret]")
	}
	if _, err := io.WriteString(r.output, text); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (r *redactor) log(format string, args ...any) {
	fmt.Fprintf(r, "chunkdb-backup: "+format+"\n", args...)
}
