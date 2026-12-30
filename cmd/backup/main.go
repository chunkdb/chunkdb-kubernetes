// Command chunkdb-backup makes one backup of a chunkdb server in a bucket or a directory and deletes old ones.
//
// It runs in the server image, whose chunkdb_restore checks the backup. The command install copies it there.
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/chunkdb/chunkdb-go/v2"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup"
	"github.com/chunkdb/chunkdb-kubernetes/internal/command"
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

func run(ctx context.Context, args []string, output io.Writer) int {
	log := command.NewLog("chunkdb-backup", output)
	var err error
	switch {
	case len(args) == 2 && args[0] == "install":
		err = command.Install(args[1])
	case len(args) > 0 && args[0] == "run":
		err = runBackup(ctx, args[1:], log)
	default:
		err = command.Settings(errors.New("use run or install"))
	}
	switch {
	case err == nil || errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, command.ErrSettings):
		log.Printf("%v", err)
		return exitSettings
	case errors.Is(err, backup.ErrRetention):
		log.Printf("%v", err)
		return exitRetention
	}
	log.Printf("no backup was made: %v", err)
	return exitFailed
}

type settings struct {
	uri, passwordFile, caFile, staging, tool, result string
	store                                            command.Store
	retention                                        backup.Retention
	timeout                                          time.Duration
}

func parse(args []string, log *command.Log) (settings, error) {
	var s settings
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.StringVar(&s.uri, "uri", "", "server as chunk://USER@HOST:4242/ or, with TLS, chunks://USER@HOST:4242/; for a group any members, with commas")
	flags.StringVar(&s.passwordFile, "password-file", "", "file with the password of the user, who needs the right BACKUP and for a group also MONITOR")
	flags.StringVar(&s.caFile, "ca-file", "", "certificates that can sign the one of the server; default: those of the system")
	flags.StringVar(&s.staging, "staging-dir", "", "directory with space for twice the backup")
	flags.StringVar(&s.tool, "restore-tool", "chunkdb_restore", "program that checks the backup")
	s.store.Flags(flags)
	flags.IntVar(&s.retention.Keep, "keep", 7, "number of the newest backups to keep")
	flags.IntVar(&s.retention.Days, "days", 0, "keep also all backups that are younger")
	flags.DurationVar(&s.timeout, "timeout", 6*time.Hour, "time limit of the run")
	flags.StringVar(&s.result, "result-file", "", "existing file that gets the record of the new backup as JSON")
	if err := command.Parse(flags, args, usage, log); err != nil {
		return s, err
	}
	problem := ""
	switch {
	case s.uri == "" || s.staging == "":
		problem = "--uri and --staging-dir are needed"
	case s.retention.Keep < 1 || s.retention.Days < 0:
		problem = "--keep is at least 1 and --days at least 0"
	case s.timeout <= 0:
		problem = "--timeout is above 0"
	}
	if problem != "" {
		return s, command.Settings(errors.New(problem))
	}
	return s, nil
}

func runBackup(ctx context.Context, args []string, log *command.Log) error {
	s, err := parse(args, log)
	if err != nil {
		return err
	}
	server, err := s.server(log)
	if err != nil {
		return command.Settings(err)
	}
	target, closeTarget, err := s.store.Open(log)
	if err != nil {
		return err
	}
	defer closeTarget()
	tool, err := exec.LookPath(s.tool)
	if err != nil {
		return command.Settings(err)
	}
	job := backup.Job{
		Stream: server.Stream, Check: backup.Tool(tool), Store: target, Retention: s.retention,
		Staging: s.staging, Timeout: s.timeout, Now: time.Now, Log: log.Printf,
	}
	record, err := job.Run(ctx)
	if err != nil && !errors.Is(err, backup.ErrRetention) {
		return err
	}
	result := backup.Result{Record: record}
	if err != nil {
		result.Problem = log.Redact(err.Error())
	}
	if reportErr := command.Report(s.result, result); reportErr != nil {
		// The backup counts all the same, so a repeat would be wrong.
		log.Printf("the result file has no record: %v", reportErr)
	}
	return err
}

func (s settings) server(log *command.Log) (*backup.Server, error) {
	uri, err := chunkdb.ParseURI(s.uri)
	if err != nil {
		// The text of the error can have a part of the URI, and someone may have put a password there.
		return nil, errors.New("--uri is no chunk:// or chunks:// URI")
	}
	if uri.Password != "" {
		return nil, errors.New("--uri must not have a password, use --password-file")
	}
	server := &backup.Server{URI: uri, Log: log.Printf}
	if uri.User != "" {
		if server.Password, err = log.Secret(s.passwordFile); err != nil {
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
