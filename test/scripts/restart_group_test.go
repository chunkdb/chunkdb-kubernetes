// Package scripts runs the scripts against a kubectl that answers from a model of a group.
package scripts

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
)

const (
	stubVariable = "CHUNKDB_TEST_KUBECTL"
	realID       = "3a78d434c7124ad8a8baa1b094e8b041"
)

type call struct {
	Args  []string
	Stdin string
}

type answer struct {
	Out, Err string
	Code     int
}

// The test binary is the kubectl of the script: it hands each call to the test.
func TestMain(m *testing.M) {
	address := os.Getenv(stubVariable)
	if address == "" {
		os.Exit(m.Run())
	}
	request := call{Args: os.Args[1:]}
	if i := slices.Index(request.Args, "--patch-file"); i >= 0 {
		patch, err := os.ReadFile(request.Args[i+1])
		if err != nil {
			panic(err)
		}
		request.Stdin = string(patch)
	} else if slices.Contains(request.Args, "-") {
		stdin, err := io.ReadAll(os.Stdin)
		if err != nil {
			panic(err)
		}
		request.Stdin = string(stdin)
	}
	body, err := json.Marshal(request)
	if err != nil {
		panic(err)
	}
	response, err := http.Post(address, "application/json", bytes.NewReader(body))
	if err != nil {
		panic(err)
	}
	var reply answer
	if err := json.NewDecoder(response.Body).Decode(&reply); err != nil {
		panic(err)
	}
	fmt.Print(reply.Out)
	fmt.Fprint(os.Stderr, reply.Err)
	os.Exit(reply.Code)
}

type pod struct {
	uid       int
	revision  string
	running   bool
	ready     bool
	connected bool // the group counts on the member
	waiting   bool // the server looks for its group
	joins     bool // the server knows no users yet
	starts    int  // reads until a new pod is ready, or 0 if it does not start on its own
}

// group is a group of the chart. Its members are voters.
type group struct {
	t       *testing.T
	mutex   sync.Mutex
	pods    []*pod
	target  string
	chartID string
	broken  bool   // new pods crash
	unready bool   // new pods run and follow, but their readiness check fails
	refuse  bool   // no login works
	secret  string // the password that a login has to bring, if there is one
	nextUID int
	calls   int
	// fault loses a call before it does anything, or its reply after that.
	fault   func(number int, call string) (before, after bool)
	removed []string // evicted and deleted pods in their order
}

func newGroup(t *testing.T, members int) *group {
	g := &group{t: t, target: "new", chartID: realID, nextUID: 100}
	for range members {
		g.nextUID++
		g.pods = append(g.pods, &pod{uid: g.nextUID, revision: "old", running: true, ready: true, connected: true})
	}
	return g
}

func (g *group) healthy() (count int) {
	for _, pod := range g.pods {
		if pod.connected {
			count++
		}
	}
	return count
}

func (g *group) majority() int { return len(g.pods)/2 + 1 }

// leader is the first member that counts, or -1 without a majority.
func (g *group) leader() int {
	if g.healthy() < g.majority() {
		return -1
	}
	return slices.IndexFunc(g.pods, func(pod *pod) bool { return pod.connected })
}

// remove takes a pod away and starts a new one, as the StatefulSet does.
func (g *group) remove(number int) {
	old := g.pods[number]
	if old.connected && g.healthy()-1 < g.majority() {
		g.t.Errorf("the restart of g-%d stops the writes: %d of %d members are healthy", number, g.healthy(), len(g.pods))
	}
	g.nextUID++
	g.pods[number] = &pod{uid: g.nextUID, revision: g.target, running: !g.broken}
	if !g.broken {
		g.pods[number].starts = 4
	}
	g.removed = append(g.removed, fmt.Sprintf("g-%d", number))
}

func failed(text string) answer { return answer{Err: text + "\n", Code: 1} }

var uidPattern = regexp.MustCompile(`"uid":"(\d+)"`)

func (g *group) handle(request call) answer {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	line := strings.Join(request.Args, " ")
	g.calls++
	var before, after bool
	if g.fault != nil {
		before, after = g.fault(g.calls, line)
	}
	if before {
		return failed("The connection to the server was refused")
	}
	reply := g.answer(request, line)
	if after {
		return failed("unexpected EOF")
	}
	return reply
}

func (g *group) answer(request call, line string) answer {
	args := request.Args
	if len(args) < 4 || args[0] != "-n" || args[1] != "maps" {
		g.t.Errorf("a call without the namespace: %s", line)
		return failed("no namespace")
	}
	args = args[2:]
	text := func(is bool, text string) string {
		if is {
			return text
		}
		return ""
	}
	number := func(name string) int {
		var number int
		if _, err := fmt.Sscanf(name, "g-%d", &number); err != nil || number >= len(g.pods) {
			g.t.Fatalf("no pod %s", name)
		}
		return number
	}
	switch {
	case args[0] == "get" && args[1] == "statefulset" && strings.Contains(line, "args[*]"):
		return answer{Out: "--data-dir\n/data\n--admin-user\nadmin\n--admin-password-file\n/run/chunkdb/admin/password\n"}
	case args[0] == "get" && args[1] == "statefulset":
		return answer{Out: fmt.Sprintf("%d|%s|%d|7|7|%s|g-members|", len(g.pods), g.chartID, len(g.pods), g.target)}
	case args[0] == "get" && args[1] == "poddisruptionbudget":
		return answer{Out: "poddisruptionbudget.policy/g"}
	case args[0] == "get" && args[1] == "pod":
		pod := g.pods[number(args[2])]
		if pod.starts > 0 {
			if pod.starts--; pod.starts == 0 {
				pod.connected, pod.ready = true, !g.unready
			}
		}
		return answer{Out: fmt.Sprintf("%d|%s|%s|%s|", pod.uid, map[bool]string{true: "True", false: "False"}[pod.ready],
			pod.revision, text(pod.running, "2026-01-01T00:00:00Z"))}
	case args[0] == "exec" && strings.Contains(line, "chunkdb-healthcheck started"):
		pod := g.pods[number(args[1])]
		return answer{Out: "the server has not started: phase " + map[bool]string{true: "waiting", false: "serving"}[pod.waiting] + "\n"}
	case args[0] == "exec":
		return g.metrics(request, number(args[slices.Index(args, "-c")-1]))
	case args[0] == "create" && args[1] == "--raw" && strings.HasSuffix(args[2], "/eviction"),
		args[0] == "delete" && args[1] == "--raw":
		name := strings.TrimPrefix(strings.TrimSuffix(args[2], "/eviction"), "/api/v1/namespaces/maps/pods/")
		at := number(name)
		uid := uidPattern.FindStringSubmatch(request.Stdin)
		if uid == nil {
			g.t.Fatalf("%s without a UID: %s", args[0], request.Stdin)
		}
		if uid[1] != fmt.Sprint(g.pods[at].uid) {
			return failed("Error from server (Conflict): the UID in the precondition does not match")
		}
		if args[0] == "create" {
			ready := 0
			for _, pod := range g.pods {
				if pod.ready {
					ready++
				}
			}
			if ready < len(g.pods) {
				return failed("Error from server (TooManyRequests): Cannot evict pod as it would violate the pod's disruption budget.")
			}
		}
		g.remove(at)
		return answer{Out: "{}"}
	}
	g.t.Errorf("an unknown call: %s", line)
	return failed("unknown")
}

func (g *group) metrics(request call, at int) answer {
	if g.refuse || g.pods[at].joins || (g.secret != "" && request.Stdin != g.secret) {
		return answer{Out: "chunkdb_up 0\nfailure level=ERROR error=\"AUTH_FAILED\"\n"}
	}
	pod := g.pods[at]
	if !pod.running {
		return failed("container not found")
	}
	if !pod.connected {
		return answer{Out: "chunkdb_up 0\nfailure not a member\n"}
	}
	var out strings.Builder
	leads := g.leader() == at
	role := map[bool]int{true: 1}
	fmt.Fprintf(&out, "chunkdb_group_info{group_id=\"%s\",member_id=\"g-%d\",identity=\"x\"} 1\n", realID, at)
	fmt.Fprintf(&out, "chunkdb_group_role{role=\"follower\"} %d\nchunkdb_group_role{role=\"leader\"} %d\n", role[!leads], role[leads])
	fmt.Fprintf(&out, "chunkdb_group_writes_fenced %d\n", role[!leads])
	if leads {
		fmt.Fprintf(&out, "chunkdb_group_failures_tolerated %d\n", g.healthy()-g.majority())
		for number, other := range g.pods {
			if number != at {
				fmt.Fprintf(&out, "chunkdb_group_member_connected{member_id=\"g-%d\",identity=\"x\"} %d\n", number, role[other.connected])
			}
		}
	}
	out.WriteString("chunkdb_up 1\n")
	return answer{Out: out.String()}
}

// environment makes the handler the kubectl of a script. Its sleep takes no time.
func environment(t *testing.T, handle func(call) answer) []string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var received call
		if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
			t.Error(err)
		}
		if err := json.NewEncoder(writer).Encode(handle(received)); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	tools := t.TempDir()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(self, filepath.Join(tools, "kubectl")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tools, "sleep"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return append(os.Environ(), "PATH="+tools+string(os.PathListSeparator)+os.Getenv("PATH"), stubVariable+"="+server.URL,
		// The race detector waits for a second at each exit otherwise.
		"GORACE=atexit_sleep_ms=0")
}

// run starts the script and returns what it printed and whether it succeeded.
func (g *group) run(timeout string, args ...string) (string, bool) {
	g.t.Helper()
	g.removed = nil
	script := filepath.Join("..", "..", "scripts", "restart-group.sh")
	command := exec.CommandContext(g.t.Context(), "bash", append(append([]string{script, "--timeout", timeout}, args...), "maps", "g")...)
	command.Env = environment(g.t, g.handle)
	output, err := command.CombinedOutput()
	return string(output), err == nil
}

func (g *group) expect(want string, args ...string) {
	g.t.Helper()
	output, ok := g.run("60", args...)
	if !ok {
		g.t.Fatalf("the script failed:\n%s", output)
	}
	if got := strings.Join(g.removed, " "); got != want {
		g.t.Errorf("restarted %q, want %q:\n%s", got, want, output)
	}
	for number, pod := range g.pods {
		if !pod.ready || pod.revision != g.target {
			g.t.Errorf("the script succeeded, but g-%d is %+v:\n%s", number, *pod, output)
		}
	}
}

func (g *group) expectFailure(want, text string, args ...string) {
	g.t.Helper()
	output, ok := g.run("3", args...)
	if ok || !strings.Contains(output, text) {
		g.t.Fatalf("succeeded: %v, want a failure with %q:\n%s", ok, text, output)
	}
	if got := strings.Join(g.removed, " "); got != want {
		g.t.Errorf("restarted %q, want %q:\n%s", got, want, output)
	}
}

func TestRestartsOneAfterAnother(t *testing.T) {
	g := newGroup(t, 3)
	g.expect("g-2 g-1 g-0")
	g.expect("")
	g.expect("g-2 g-1 g-0", "--all")
	newGroup(t, 5).expect("g-4 g-3 g-2 g-1 g-0")
}

func TestLostConnections(t *testing.T) {
	// Which calls are lost is random and the same in each run. A fixed distance could hit the same call each time.
	lose := func(share float64) func() bool {
		random := rand.New(rand.NewPCG(1, 2))
		return func() bool { return random.Float64() < share }
	}
	third, half, reply := lose(0.33), lose(0.5), lose(0.33)
	for name, fault := range map[string]func(int, string) (bool, bool){
		"a third of the calls":   func(int, string) (bool, bool) { return third(), false },
		"half of the calls":      func(int, string) (bool, bool) { return half(), false },
		"a third of the replies": func(int, string) (bool, bool) { return false, reply() },
		"the reply of each eviction": func(_ int, call string) (bool, bool) {
			return false, strings.Contains(call, "/eviction")
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newGroup(t, 3)
			g.fault = fault
			g.expect("g-2 g-1 g-0")
		})
	}
}

func TestConnectionDoesNotReturn(t *testing.T) {
	// From the first eviction on, nothing answers.
	g := newGroup(t, 3)
	gone := false
	g.fault = func(_ int, call string) (bool, bool) {
		if strings.Contains(call, "/eviction") {
			gone = true
		}
		return gone, false
	}
	g.expectFailure("", "The connection to the server was refused")
	g.fault = func(int, string) (bool, bool) { return true, false }
	g.expectFailure("", "The connection to the server was refused")
}

func TestMemberDoesNotReturn(t *testing.T) {
	g := newGroup(t, 3)
	g.broken = true
	g.expectFailure("g-2", "g-2 is not ready")
	// A second run must not take the next one.
	g.expectFailure("", "g-2 is up to date and not ready")
	g.expectFailure("", "g-2 is up to date and not ready", "--all")
	// The values are corrected.
	g.broken, g.target = false, "newer"
	g.expect("g-2 g-1 g-0")
}

func TestReadyMemberThatTheGroupHasLost(t *testing.T) {
	g := newGroup(t, 3)
	g.pods[1].connected = false
	g.expectFailure("", "failures_tolerated 0, and 1 is needed")

	// It falls behind after the first restart, although its pod stays ready.
	g = newGroup(t, 3)
	g.fault = func(int, string) (bool, bool) {
		if len(g.removed) == 1 && g.pods[2].ready {
			g.pods[0].connected = false
		}
		return false, false
	}
	g.expectFailure("g-2", "failures_tolerated 0, and 1 is needed")

	// Five members lose nothing at once, but the old number has to come back.
	g = newGroup(t, 5)
	g.fault = func(int, string) (bool, bool) {
		if len(g.removed) == 1 && g.pods[4].ready {
			g.pods[0].connected = false
		}
		return false, false
	}
	g.expectFailure("g-4", "failures_tolerated 1, and 2 is needed")
}

func TestRepairsPodsThatDoNotRun(t *testing.T) {
	stop := func(pods ...*pod) {
		for _, pod := range pods {
			pod.running, pod.ready, pod.connected = false, false, false
		}
	}
	g := newGroup(t, 3)
	stop(g.pods...)
	g.expect("g-2 g-1 g-0")

	g = newGroup(t, 3)
	stop(g.pods[0], g.pods[1])
	g.expect("g-1 g-0 g-2")

	// The state after kubectl scale and then group.members=5. Three of five are a majority, and the group tolerates no failure.
	g = newGroup(t, 5)
	stop(g.pods[3], g.pods[4])
	g.expect("g-4 g-3 g-2 g-1 g-0")

	// The server runs, but the leader has lost it.
	g = newGroup(t, 3)
	g.pods[0].ready, g.pods[0].connected = false, false
	g.expect("g-0 g-2 g-1")
}

// The first members run with a wrong certificate and never find each other.
func TestRepairsServersWithoutAGroup(t *testing.T) {
	g := newGroup(t, 3)
	for _, pod := range g.pods {
		pod.ready, pod.connected, pod.waiting = false, false, true
	}
	g.expect("g-2 g-1 g-0")

	// Members without a leader are another matter: somebody has to look.
	g = newGroup(t, 3)
	for _, pod := range g.pods {
		pod.ready, pod.connected = false, false
	}
	g.expectFailure("", "no member leads with a majority")
}

func TestAnotherUpgradeMeanwhile(t *testing.T) {
	g := newGroup(t, 3)
	g.fault = func(int, string) (bool, bool) {
		if len(g.removed) == 2 {
			g.target = "newest"
		}
		return false, false
	}
	// The model gives the second pod the old target or the new one, but at the end all have the new one.
	output, ok := g.run("60")
	if !ok {
		t.Fatal(output)
	}
	for number, pod := range g.pods {
		if pod.revision != "newest" || !pod.ready {
			t.Errorf("g-%d is %+v:\n%s", number, *pod, output)
		}
	}

	// Nothing has to restart any more after the way back.
	g = newGroup(t, 3)
	g.fault = func(int, string) (bool, bool) {
		if len(g.removed) == 1 {
			g.target = "old"
		}
		return false, false
	}
	if output, ok := g.run("60"); !ok || strings.Join(g.removed, " ") != "g-2 g-2" {
		t.Errorf("restarted %v, want g-2 twice:\n%s", g.removed, output)
	}
}

// A wrong login of the readiness check makes all members not ready, while the group counts on each of them.
func TestRepairsMembersThatAreOnlyNotReady(t *testing.T) {
	g := newGroup(t, 3)
	for _, pod := range g.pods {
		pod.ready = false
	}
	g.unready = true
	g.expectFailure("g-2", "g-2 is not ready")
	g.unready, g.target = false, "newer"
	g.expect("g-2 g-1 g-0")
}

func TestID(t *testing.T) {
	g := newGroup(t, 3)
	g.chartID = ""
	g.expectFailure("", "Set group.id="+realID)
	g.chartID = strings.Repeat("a", 32)
	g.expectFailure("", "but the ID of the group is "+realID)
}

func TestLogin(t *testing.T) {
	g := newGroup(t, 3)
	g.refuse = true
	g.expectFailure("", "--password-file")

	g = newGroup(t, 3)
	g.secret = "a private password\n"
	file := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(file, []byte(g.secret), 0o600); err != nil {
		t.Fatal(err)
	}
	g.fault = func(_ int, call string) (bool, bool) {
		if strings.Contains(call, "private") {
			t.Errorf("the password is on a command line: %s", call)
		}
		return false, false
	}
	g.expect("g-2 g-1 g-0", "--user", "monitor", "--password-file", file)
}

// A server that joins knows no users, and the others still take the login.
func TestLoginBesideAJoiningServer(t *testing.T) {
	g := newGroup(t, 3)
	g.pods[0].ready, g.pods[0].connected, g.pods[0].joins = false, false, true
	g.expect("g-0 g-2 g-1")
}

func TestUsage(t *testing.T) {
	g := newGroup(t, 3)
	for _, args := range [][]string{{"--what"}, {"--user", "a"}, {"--password-file", "/nowhere"}} {
		g.expectFailure("", "", args...)
	}
}
