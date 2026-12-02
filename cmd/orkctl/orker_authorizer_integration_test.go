//go:build integration

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/internal/testsupport/testpki"
	"github.com/orkstack/orkstack/internal/testsupport/tlsfront"
)

// authzOrkflow drives the Orker paths below in one run: a plain task, a task
// that fails once and is retried, a pin of two tasks, a fan-out over an
// artifact's lines (its line index is built by the Orker), and a fan-out
// over an array.
const authzOrkflow = `apiVersion: orkstack/v1
kind: Orkflow
name: %s
version: "0.1.0"
tasks:
  - id: rows
    uses: shell
    network: none
    with:
      op: script
      interpreter: sh
      script: |
        printf '{"n": 1}\n{"n": 2}\n{"n": 3}\n' > /orkstack/output/artifacts/rows.jsonl
  - id: per-row
    uses: shell
    network: none
    needs: [rows]
    each:
      over_artifact: rows/rows.jsonl
      format: jsonl
      as: row
      max_items: 10
    with:
      op: script
      interpreter: sh
      script: echo {{ .each.row.n }}
  - id: flaky
    uses: shell
    network: none
    retry:
      max_attempts: 2
    with:
      op: script
      interpreter: sh
      script: |
        if [ "{{ .task.attempt }}" = "1" ]; then exit 1; fi
  - id: warm
    uses: shell
    pin: workspace
    network: none
    with:
      op: script
      interpreter: sh
      script: echo warm > /orkstack/shared/warm.txt
  - id: use
    uses: shell
    pin: workspace
    network: none
    needs: [warm]
    with:
      op: script
      interpreter: sh
      script: cat /orkstack/shared/warm.txt
`

// sleeperOrkflow is a task that runs until it is cancelled.
const sleeperOrkflow = `apiVersion: orkstack/v1
kind: Orkflow
name: %s
version: "0.1.0"
tasks:
  - id: sleep
    uses: shell
    network: none
    with:
      op: exec
      command: ["sleep", "600"]
`

// TestIntegration_AnOrkerCallsOnlyItsList runs an engine and an Orker against
// a Temporal server whose authorizer holds the Orker's credential to
// orker.TemporalCalls and allows the engine everything, each known by its own
// API key over TLS, the Orker with temporal.manage_namespace false. It drives
// every Orker path and fails on any Orker call the list does not name:
//
//   - the Orker's boot: connecting, describing the namespace, polling its
//     pool's channel, its control channel and the presence channel;
//   - a plain task, its heartbeats and its completion with artifacts;
//   - a task that fails, and its retry;
//   - a fan-out over an artifact's lines, whose line index the Orker builds,
//     and its items;
//   - a pin of two tasks: its creation, its members on the pin's own
//     channel, and its close;
//   - a running task cancelled: the cancellation reaching it through its
//     heartbeat, and the cancelled answer;
//   - orkctl orker get, cordon and uncordon, over its control channel;
//   - pool list, from the presence channel.
//
// A refused call fails the test by name. So does a call the list names that
// no path made, so the list stays the Orker's and nothing more.
func TestIntegration_AnOrkerCallsOnlyItsList(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)
	dir := t.TempDir()
	const engineKey, orkerKey = "engine-key-for-the-test", "orker-key-for-the-test"
	allowed := map[string][]string{}
	if len(orker.TemporalCalls) > 0 {
		allowed["orker"] = orker.TemporalCalls
	}
	server := startAuthz(ctx, t, dir, map[string]string{engineKey: "engine", orkerKey: "orker"}, allowed)
	ca := testpki.NewCA(t, "temporal")
	front := tlsfront.Start(t, tlsfront.Options{
		Upstream:    server.addr,
		Certificate: ca.Issue(t, testpki.LeafOptions{Name: "temporal", Hosts: []string{"127.0.0.1"}}).TLS(t),
	})
	caFile := testpki.Write(t, dir, "ca.pem", ca.PEM)
	tlsEnv := func(key string) []string {
		return []string{
			"ORK_TEMPORAL_TLS_CA_FILE=" + caFile,
			"ORK_TEMPORAL_API_KEY_FILE=" + testpki.Write(t, dir, key+".key", []byte(key+"\n")),
		}
	}

	pool := privateTaskPool()
	queue, err := task.QueueForPool(pool, "")
	must.OKf(t, err, "map test pool")
	temporalNamespace := privateTemporalNamespace()
	orkctl := testbin.Path(t, "./cmd/orkctl")
	root := repoRoot(t)

	engine := launch(ctx, t, "ork", testbin.Path(t, "./cmd/ork"),
		append(engineEnv(t, listenaddr.Loopback, front.Addr, temporalNamespace, queue), tlsEnv(engineKey)...)...)
	addr := engine.api(ctx, t)
	cli := func(args ...string) (string, string, int) {
		return runBinary(ctx, t, orkctl, root, append(args, "--server", "http://"+addr)...)
	}
	waitForEngine(t, engine.exited, cli)

	orkerID := fmt.Sprintf("orker-authz-%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000)
	orkerDone := startProcess(ctx, t, "orker", testbin.Path(t, "./cmd/orker"),
		append([]string{
			"ORK_TEMPORAL_ADDRESS=" + front.Addr,
			"ORK_TEMPORAL_NAMESPACE=" + temporalNamespace,
			"ORK_TEMPORAL_MANAGE_NAMESPACE=false",
			"ORK_ORKER_QUEUE=" + queue,
			"ORK_ORKER_ID=" + orkerID,
			"ORK_ORKER_MAX_PINS=1",
			"ORK_ORKER_WORKDIR=" + bindableOrkerWorkRoot(t),
			"ORK_ARTIFACT_BACKEND=local",
			"ORK_ARTIFACT_DIR=" + sharedLocalArtifactDir(t),
		}, tlsEnv(orkerKey)...)...)

	namespace := fmt.Sprintf("authz-%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000)
	mustCLI := func(args ...string) string {
		t.Helper()
		stdout, stderr, code := cli(append(args, "-n", namespace)...)
		if code != 0 {
			t.Fatalf("orkctl %v: exit %d\n%s\n%s", args, code, stdout, stderr)
		}
		return stdout
	}
	if _, stderr, code := cli("namespace", "create", namespace); code != 0 {
		t.Fatalf("namespace create: %d %s", code, stderr)
	}
	waitForPoolLive(t, func(args ...string) (string, string, int) { return cli(args...) }, namespace, pool)

	create := func(name, doc string) {
		path := filepath.Join(dir, name+".ork.yaml")
		must.OK(t, os.WriteFile(path, []byte(fmt.Sprintf(doc, name)), 0o600))
		mustCLI("orkflow", "create", path)
	}
	stack := &tlsStack{t: t, ctx: ctx, namespace: namespace, engine: engine.exited, orker: orkerDone,
		cli: func(args ...string) (string, string, int) {
			if !containsArg(args, "-n") {
				args = append(args, "-n", namespace)
			}
			return cli(args...)
		}}

	create("authz-paths", authzOrkflow)
	runID := decodeSubmittedID(t, mustCLI("--json", "run", "submit", "authz-paths"))
	if status := stack.until(runID, "SUCCEEDED", "FAILED", "CANCELED"); !strings.Contains(status, "SUCCEEDED") {
		t.Fatalf("the paths run ended %s", status)
	}

	create("authz-sleeper", sleeperOrkflow)
	sleeper := decodeSubmittedID(t, mustCLI("--json", "run", "submit", "authz-sleeper"))
	stack.until(sleeper, "RUNNING")
	mustCLI("run", "cancel", sleeper)
	stack.until(sleeper, "CANCELED")

	mustCLI("orker", "get", orkerID)
	mustCLI("orker", "cordon", orkerID, "--reason", "authz test")
	mustCLI("orker", "uncordon", orkerID)
	mustCLI("pool", "list")
	stack.alive()

	calls := server.calls(t)
	for _, c := range calls {
		if !c.Allowed {
			t.Errorf("refused %s's call %s (namespace %q)", c.Subject, c.APIName, c.Namespace)
		}
	}
	called := apiNames(calls, "orker")
	if len(orker.TemporalCalls) == 0 {
		t.Fatalf("orker.TemporalCalls is empty; the Orker called:\n%s", strings.Join(called, "\n"))
	}
	made := map[string]bool{}
	for _, name := range called {
		made[name] = true
	}
	for _, name := range orker.TemporalCalls {
		if !made[name] {
			t.Errorf("orker.TemporalCalls names %s, which no Orker path called", name)
		}
	}
}

// authzServer is test/tools/temporal-authz running for one test: a Temporal
// server whose authorizer knows each caller by its API key, allows each only
// its list, and writes every decision to a file.
type authzServer struct {
	addr      string
	callsPath string
}

// authzCall is one decision, as the tool writes it.
type authzCall struct {
	Subject   string `json:"subject"`
	APIName   string `json:"api"`
	Namespace string `json:"namespace"`
	Allowed   bool   `json:"allowed"`
}

var authzFrontend = regexp.MustCompile(`frontend (\S+)`)

// startAuthz starts the tool, stopped when the test ends, and waits for its
// frontend.
func startAuthz(ctx context.Context, t *testing.T, dir string, keys map[string]string, allowed map[string][]string) *authzServer {
	t.Helper()
	write := func(name string, v any) string {
		b, err := json.Marshal(v)
		must.OKf(t, err, "encode %s", name)
		path := filepath.Join(dir, name)
		must.OK(t, os.WriteFile(path, b, 0o600))
		return path
	}
	s := &authzServer{callsPath: filepath.Join(dir, "calls.jsonl")}
	cmd := exec.CommandContext(ctx, testbin.Path(t, "./test/tools/temporal-authz"),
		"-keys", write("keys.json", keys), "-allow", write("allow.json", allowed), "-calls", s.callsPath)
	log := &listenaddr.Log{}
	cmd.Stdout, cmd.Stderr = log, log
	must.OKf(t, cmd.Start(), "start temporal-authz")
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-exited:
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-exited
		}
	})
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if m := authzFrontend.FindStringSubmatch(log.String()); m != nil {
			s.addr = m[1]
			return s
		}
		select {
		case <-exited:
			t.Fatalf("temporal-authz exited before its frontend answered:\n%s", log.String())
		case <-time.After(200 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("temporal-authz did not start in 2m:\n%s", log.String())
		}
	}
}

// calls reads every decision written so far.
func (s *authzServer) calls(t *testing.T) []authzCall {
	t.Helper()
	f, err := os.Open(s.callsPath)
	must.OKf(t, err, "open the calls file")
	defer f.Close()
	var out []authzCall
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var c authzCall
		must.OKf(t, json.Unmarshal(scanner.Bytes(), &c), "decode a call")
		out = append(out, c)
	}
	must.OKf(t, scanner.Err(), "read the calls file")
	return out
}

// apiNames are the distinct API names subject called, sorted.
func apiNames(calls []authzCall, subject string) []string {
	seen := map[string]bool{}
	for _, c := range calls {
		if c.Subject == subject {
			seen[c.APIName] = true
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
