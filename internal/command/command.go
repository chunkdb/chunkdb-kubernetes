// Package command has what the programs for backups and restores share: the flags of a store, secrets and the log.
package command

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/chunkdb/chunkdb-kubernetes/internal/store"
)

// ErrSettings marks an error that a repeat of the same command cannot cure.
var ErrSettings = errors.New("wrong settings")

// Settings makes an error one of the settings.
func Settings(err error) error { return fmt.Errorf("%w: %w", ErrSettings, err) }

// Parse reads the flags of a program. Help goes to the log, with the usage in front.
func Parse(flags *flag.FlagSet, args []string, usage string, log *Log) error {
	flags.SetOutput(io.Discard)
	err := flags.Parse(args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		_, _ = io.WriteString(log, usage)
		flags.SetOutput(log)
		flags.PrintDefaults()
		return err
	case err != nil:
		return Settings(err)
	case flags.NArg() > 0:
		return Settings(errors.New("unexpected argument"))
	}
	return nil
}

// Store is a place of backups, as flags name it.
type Store struct {
	dir, credentials string
	s3               store.S3Options
}

// Flags adds the flags.
func (s *Store) Flags(flags *flag.FlagSet) {
	flags.StringVar(&s.dir, "dir", "", "directory with the backups")
	flags.StringVar(&s.s3.Endpoint, "s3-endpoint", "", "URL of the S3 service")
	flags.BoolVar(&s.s3.AllowHTTP, "s3-allow-http", false, "accept an http:// URL, which sends the backups without encryption")
	flags.StringVar(&s.s3.Bucket, "s3-bucket", "", "bucket with the backups")
	flags.StringVar(&s.s3.Prefix, "s3-prefix", "", "folder in the bucket")
	flags.StringVar(&s.s3.Region, "s3-region", "", "region, if the service does not tell it")
	flags.StringVar(&s.credentials, "s3-credentials-dir", "", "directory with the files accessKeyID and secretAccessKey, and if needed sessionToken and ca.crt")
}

// Open opens the store. All its errors are errors of the settings.
func (s *Store) Open(log *Log) (store.Store, func(), error) {
	opened, end, err := s.open(log)
	if err != nil {
		return nil, nil, Settings(err)
	}
	return opened, end, nil
}

func (s *Store) open(log *Log) (store.Store, func(), error) {
	switch {
	case (s.dir == "") == (s.s3.Endpoint == ""):
		return nil, nil, errors.New("give one of --dir and --s3-endpoint")
	case s.s3.Endpoint != "" && (s.s3.Bucket == "" || s.credentials == ""):
		return nil, nil, errors.New("--s3-endpoint needs --s3-bucket and --s3-credentials-dir")
	}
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
		if c.AccessKeyID, err = log.Secret(filepath.Join(s.credentials, "accessKeyID")); err != nil {
			return c, err
		}
		if c.SecretAccessKey, err = log.Secret(filepath.Join(s.credentials, "secretAccessKey")); err != nil {
			return c, err
		}
		c.SessionToken, err = log.Secret(filepath.Join(s.credentials, "sessionToken"))
		if errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		return c, err
	}
	// Missing files are a wrong setting. Say so before any work.
	if _, err := options.Credentials(); err != nil {
		return nil, nil, err
	}
	ca, err := os.ReadFile(filepath.Join(s.credentials, "ca.crt"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	options.CA = ca
	bucket, err := store.OpenS3(options)
	if err != nil {
		return nil, nil, err
	}
	return bucket, func() {}, nil
}

// Report writes a result where Kubernetes takes the termination message of a container. Without a name it does nothing.
func Report(name string, result any) error {
	if name == "" {
		return nil
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	return errors.Join(err, file.Close())
}

// Install copies the running program, because its image has no other program that could.
func Install(target string) error {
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

// Log writes lines and takes every known secret out of them.
type Log struct {
	program string
	mu      sync.Mutex
	output  io.Writer
	secrets []string
}

// NewLog makes the log of a program.
func NewLog(program string, output io.Writer) *Log { return &Log{program: program, output: output} }

// Secret reads a secret without the line break at its end. From then on it stays out of the log.
func (l *Log) Secret(name string) (string, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return "", err
	}
	value := strings.TrimRight(string(data), "\r\n")
	if value == "" {
		return "", fmt.Errorf("%s is empty", name)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Contains(l.secrets, value) {
		l.secrets = append(l.secrets, value)
	}
	return value, nil
}

// Redact takes the secrets out of a text.
func (l *Log) Redact(text string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.redact(text)
}

func (l *Log) redact(text string) string {
	for _, secret := range l.secrets {
		text = strings.ReplaceAll(text, secret, "[secret]")
	}
	return text
}

func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := io.WriteString(l.output, l.redact(string(p))); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Printf writes a line with the name of the program.
func (l *Log) Printf(format string, args ...any) {
	fmt.Fprintf(l, l.program+": "+format+"\n", args...)
}
