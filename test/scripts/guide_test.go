package scripts

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"crypto/sha256"
)

// commands returns the block of the guide that contains the text.
func commands(t *testing.T, text string) string {
	t.Helper()
	guide, err := os.ReadFile(filepath.Join("..", "..", "docs", "GROUP.md"))
	if err != nil {
		t.Fatal(err)
	}
	for i, block := range strings.Split(string(guide), "```") {
		if i%2 == 1 && strings.HasPrefix(block, "sh\n") && strings.Contains(block, text) {
			return strings.TrimPrefix(block, "sh\n")
		}
	}
	t.Fatalf("the guide has no commands with %q", text)
	return ""
}

func patched(t *testing.T, patch, key string) string {
	t.Helper()
	var object struct{ Data map[string]string }
	if err := json.Unmarshal([]byte(patch), &object); err != nil {
		t.Fatalf("%v in %s", err, patch)
	}
	value, err := base64.StdEncoding.DecodeString(object.Data[key])
	if err != nil {
		t.Fatal(err)
	}
	return string(value)
}

// Kubernetes delivers the file to one pod after another. At no time may a member refuse the login of another one.
func TestPeerSecretOfTheGuide(t *testing.T) {
	for name, present := range map[string]string{"without a newline": "the present secret", "with a newline": "the present secret\n"} {
		t.Run(name, func(t *testing.T) {
			var mutex sync.Mutex
			secret := present
			files := []string{present, present, present}
			var values []string
			calls := 0
			check := func() {
				for i, from := range files {
					sent := strings.Split(from, "\n")[0]
					for j, to := range files {
						lines := strings.Split(to, "\n")
						if !slices.Contains(lines[:min(2, len(lines))], sent) {
							t.Errorf("member %d refuses member %d: it has %q and gets %q", j, i, to, sent)
						}
					}
				}
			}
			handle := func(request call) answer {
				mutex.Lock()
				defer mutex.Unlock()
				line := strings.Join(request.Args, " ")
				for _, value := range append(values, present) {
					first := strings.Split(value, "\n")[0]
					if strings.Contains(line, first) || strings.Contains(line, base64.StdEncoding.EncodeToString([]byte(value))) {
						t.Errorf("a secret is on a command line: %s", line)
					}
				}
				// Every third call a file arrives.
				if calls++; calls%3 == 0 {
					if i := slices.IndexFunc(files, func(file string) bool { return file != secret }); i >= 0 {
						files[i] = secret
						check()
					}
				}
				switch {
				case strings.Contains(line, "get secret world-chunkdb-peer"):
					return answer{Out: secret}
				case strings.Contains(line, "patch secret world-chunkdb-peer"):
					secret = patched(t, request.Stdin, "secret")
					values = append(values, secret)
					return answer{Out: "patched\n"}
				case strings.Contains(line, "sha256sum"):
					var number int
					if _, err := fmt.Sscanf(request.Args[3], "world-chunkdb-%d", &number); err != nil {
						t.Fatal(err)
					}
					return answer{Out: fmt.Sprintf("%x  /run/chunkdb/peer/secret\n", sha256.Sum256([]byte(files[number])))}
				}
				t.Errorf("an unknown call: %s", line)
				return failed("unknown")
			}
			command := exec.CommandContext(t.Context(), "bash", "-c", commands(t, "arrived step1"))
			command.Dir = t.TempDir()
			command.Env = environment(t, handle)
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("%v\n%s", err, output)
			}
			if len(values) != 3 {
				t.Fatalf("%d steps:\n%s", len(values), output)
			}
			last := strings.TrimSuffix(values[2], "\n")
			if last == "" || strings.Contains(last, "\n") || strings.Contains(last, "present") {
				t.Errorf("the last value is %q", last)
			}
			for number, file := range files {
				if file != values[2] {
					t.Errorf("the commands ended before member %d had the new secret", number)
				}
			}
			left, err := os.ReadDir(command.Dir)
			if err != nil || len(left) != 0 {
				t.Errorf("files with secrets are left: %v %v", left, err)
			}
		})
	}
}

// Without an answer from the cluster nothing may be written.
func TestPeerSecretOfTheGuideStops(t *testing.T) {
	handle := func(request call) answer {
		if slices.Contains(request.Args, "patch") {
			t.Errorf("a secret was written: %s", request.Stdin)
		}
		return failed("The connection to the server was refused")
	}
	command := exec.CommandContext(t.Context(), "bash", "-c", commands(t, "arrived step1"))
	command.Dir = t.TempDir()
	command.Env = environment(t, handle)
	if output, err := command.CombinedOutput(); err == nil {
		t.Errorf("the commands succeeded:\n%s", output)
	}
}
