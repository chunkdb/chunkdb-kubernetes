package backup

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Checked is what chunkdb_restore --check says about a sound backup.
type Checked struct {
	// GroupID, Term and Index are the log position that the data was copied from. GroupID is empty if there is none.
	GroupID     string
	Term, Index uint64

	Tables, Files, Bytes uint64
	CreatedAt            time.Time
}

var (
	originLine  = regexp.MustCompile(`(?m)^replication origin: copied from group=([0-9a-f]{32}) term=([0-9]+) index=([0-9]+)\r?$`)
	checkedLine = regexp.MustCompile(`(?m)^backup checked: tables=([0-9]+) files=([0-9]+) bytes=([0-9]+) skipped_chunks=([0-9]+) created_at_ms=([0-9]+)\r?$`)
)

// Tool runs chunkdb_restore --check, which makes all checks of a restore. scratch needs space for the whole backup.
func Tool(program string) func(ctx context.Context, file, scratch string) (Checked, error) {
	return func(ctx context.Context, file, scratch string) (Checked, error) {
		output, err := runTool(ctx, scratch, program, "--check", file)
		if err != nil {
			return Checked{}, err
		}
		return parseChecked(output)
	}
}

// runTool runs a program of the server image. It gives nothing of its own environment to it.
func runTool(ctx context.Context, scratch, program string, args ...string) (string, error) {
	command := exec.CommandContext(ctx, program, args...)
	command.Env = []string{"PATH=" + os.Getenv("PATH"), "TMPDIR=" + scratch}
	// A child of the tool that holds the pipes must not keep this program.
	command.WaitDelay = 10 * time.Second
	var output, errorOutput bytes.Buffer
	command.Stdout, command.Stderr = &output, &errorOutput
	err := command.Run()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		text := strings.TrimSpace(errorOutput.String())
		return "", fmt.Errorf("%w: %s", err, text[:min(len(text), 2000)])
	}
	return output.String(), nil
}

func parseChecked(output string) (Checked, error) {
	line := checkedLine.FindStringSubmatch(output)
	if line == nil {
		return Checked{}, errors.New("the tool did not confirm the backup")
	}
	var checked Checked
	var skipped, created uint64
	for i, target := range []*uint64{&checked.Tables, &checked.Files, &checked.Bytes, &skipped, &created} {
		var err error
		if *target, err = strconv.ParseUint(line[i+1], 10, 64); err != nil {
			return Checked{}, err
		}
	}
	if skipped != 0 {
		return Checked{}, fmt.Errorf("%d chunks are missing in the backup", skipped)
	}
	checked.CreatedAt = time.UnixMilli(int64(created)).UTC()
	var err error
	checked.GroupID, checked.Term, checked.Index, err = parseOrigin(output)
	return checked, err
}

// parseOrigin reads the line about the group that the data was copied from. A restore prints it too.
func parseOrigin(output string) (group string, term, index uint64, err error) {
	line := originLine.FindStringSubmatch(output)
	if line == nil {
		return "", 0, 0, nil
	}
	term, termErr := strconv.ParseUint(line[2], 10, 64)
	index, indexErr := strconv.ParseUint(line[3], 10, 64)
	return line[1], term, index, errors.Join(termErr, indexErr)
}

// directoryID reads the ID of the data directory out of a checked backup stream. The server gives each directory a random one,
// and a restore gives a new one. The format is in docs/storage-format/backup-stream-file.md and data-directory-manifest.md of the server.
func directoryID(file io.ReadSeeker) (string, error) {
	bad := errors.New("the backup has no readable directory manifest")
	read := func(n uint32) []byte {
		data := make([]byte, n)
		if _, err := io.ReadFull(file, data); err != nil {
			return nil
		}
		return data
	}
	header := read(24)
	if header == nil || string(header[:4]) != "CKST" || binary.LittleEndian.Uint16(header[4:]) != 1 {
		return "", bad
	}
	name := func(limit uint32) []byte {
		length := read(4)
		if length == nil || binary.LittleEndian.Uint32(length) > limit {
			return nil
		}
		return read(binary.LittleEndian.Uint32(length))
	}
	for range binary.LittleEndian.Uint32(header[16:]) {
		if name(64) == nil || read(24) == nil {
			return "", bad
		}
	}
	for range binary.LittleEndian.Uint32(header[20:]) {
		path := name(4096)
		sizes := read(12)
		if path == nil || sizes == nil {
			return "", bad
		}
		size := binary.LittleEndian.Uint64(sizes)
		if string(path) != "chunkdb.manifest" {
			if _, err := file.Seek(int64(size), io.SeekCurrent); err != nil {
				return "", bad
			}
			continue
		}
		if id := manifestID(read(manifestStart)); size >= 44 && id != "" {
			return id, nil
		}
		return "", bad
	}
	return "", bad
}

// manifestStart is the part of a directory manifest up to the end of its ID.
const manifestStart = 36

// manifestID is the ID in the start of a directory manifest, or empty.
func manifestID(start []byte) string {
	if len(start) < manifestStart || string(start[:4]) != "CKDM" || bytes.Equal(start[20:manifestStart], make([]byte, 16)) {
		return ""
	}
	return hex.EncodeToString(start[20:manifestStart])
}
