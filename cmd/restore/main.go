// Command chunkdb-restore puts one backup into an empty data directory, from which a server can start a new group.
//
// It runs in the server image, whose chunkdb_restore and chunkdb_admin do the work on the data. The command install
// copies it there.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/chunkdb/chunkdb-kubernetes/internal/backup"
	"github.com/chunkdb/chunkdb-kubernetes/internal/command"
)

const (
	exitFailed = 1
	// exitSettings means that a repeat cannot help.
	exitSettings = 2
)

const usage = `Usage:
  chunkdb-restore run --name BACKUP --data-dir DIR (--dir DIR | --s3-endpoint URL --s3-bucket NAME --s3-credentials-dir DIR) [flags]
  chunkdb-restore install FILE

run downloads a backup, compares its SHA-256 sum, restores it with chunkdb_restore and gives the data directory its name at the end.
A repeat with the same backup changes nothing. Without --staging-dir, the volume of the data directory needs space for three copies of the backup.
install copies this program to FILE.

Exit codes: 0 done, 1 the backup was not restored, 2 wrong settings, or the data directory has other data.

Flags of run:
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stderr))
}

func run(ctx context.Context, args []string, output io.Writer) int {
	log := command.NewLog("chunkdb-restore", output)
	var err error
	switch {
	case len(args) == 2 && args[0] == "install":
		err = command.Install(args[1])
	case len(args) > 0 && args[0] == "run":
		err = runRestore(ctx, args[1:], log)
	default:
		err = command.Settings(errors.New("use run or install"))
	}
	switch {
	case err == nil || errors.Is(err, flag.ErrHelp):
		return 0
	case errors.Is(err, command.ErrSettings) || errors.Is(err, backup.ErrOccupied):
		log.Printf("%v", err)
		return exitSettings
	}
	log.Printf("the backup was not restored: %v", err)
	return exitFailed
}

func runRestore(ctx context.Context, args []string, log *command.Log) error {
	var source command.Store
	var name, dataDir, staging, tool, adminTool, admin, passwordFile, host, result string
	var timeout time.Duration
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.StringVar(&name, "name", "", "backup as FOLDER/NAME, without an ending")
	flags.StringVar(&dataDir, "data-dir", "", "data directory of the server, absent or empty; its volume needs space for two copies of the backup")
	flags.StringVar(&staging, "staging-dir", "", "directory with space for the downloaded file; default: the volume of the data directory")
	source.Flags(flags)
	flags.StringVar(&admin, "admin-user", "", "administrator to set in the restored data")
	flags.StringVar(&passwordFile, "admin-password-file", "", "file with the password of this administrator")
	flags.StringVar(&host, "require-host", "", "stop unless this is the host name; a server refuses a data directory that another host wrote")
	flags.StringVar(&tool, "restore-tool", "chunkdb_restore", "program that restores the backup")
	flags.StringVar(&adminTool, "admin-tool", "chunkdb_admin", "program that sets the administrator")
	flags.DurationVar(&timeout, "timeout", 24*time.Hour, "time limit of the run")
	flags.StringVar(&result, "result-file", "", "existing file that gets the record of the backup as JSON")
	if err := command.Parse(flags, args, usage, log); err != nil {
		return err
	}
	problem := ""
	switch {
	case name == "" || dataDir == "":
		problem = "--name and --data-dir are needed"
	case !backup.IsName(name):
		problem = "--name is no name of a backup"
	case !filepath.IsAbs(dataDir) || filepath.Dir(filepath.Clean(dataDir)) == filepath.Clean(dataDir):
		problem = "--data-dir is an absolute path below the volume"
	case (admin == "") != (passwordFile == ""):
		problem = "--admin-user and --admin-password-file belong together"
	case timeout <= 0 || timeout > backup.MaxRestoreTimeout:
		problem = fmt.Sprintf("--timeout is above 0 and at most %s", backup.MaxRestoreTimeout)
	}
	if problem != "" {
		return command.Settings(errors.New(problem))
	}
	if host != "" {
		if present, err := os.Hostname(); err != nil || present != host {
			return command.Settings(fmt.Errorf("the host name is %q and not %q (%v)", present, host, err))
		}
	}
	from, closeSource, err := source.Open(log)
	if err != nil {
		return err
	}
	defer closeSource()
	if tool, err = exec.LookPath(tool); err != nil {
		return command.Settings(err)
	}
	job := backup.Restore{
		Store: from, Name: name, DataDir: filepath.Clean(dataDir), Staging: staging, Unpack: backup.Unpacker(tool),
		Timeout: timeout, Log: log.Printf,
	}
	if admin != "" {
		if adminTool, err = exec.LookPath(adminTool); err != nil {
			return command.Settings(err)
		}
		// Only to keep it out of the log.
		if _, err := log.Secret(passwordFile); err != nil {
			return command.Settings(err)
		}
		job.Prepare = backup.Administrator(adminTool, admin, passwordFile)
	}
	record, err := job.Run(ctx)
	if err != nil {
		return err
	}
	if err := command.Report(result, record); err != nil {
		log.Printf("the result file has no record: %v", err)
	}
	return nil
}
