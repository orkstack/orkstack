//go:build integration

package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/internal/testsupport/testpki"
	"github.com/orkstack/orkstack/internal/testsupport/tlsfront"
)

// TestIntegration_AnOrkerCallsOnlyItsList runs an engine and two Orkers
// against a Temporal server whose authorizer allows the engine everything and
// holds each Orker's credential to its list, each known by its own API key
// over TLS, both Orkers with temporal.manage_namespace false: a plain Orker
// (no pins) on the default pool, held to orker.TemporalCalls, and a pin host
// on a pool of its own, held to orker.PinHostTemporalCalls, whose one extra
// call is the SDK's session creation Signal, admitted only when it is named
// by a session id. It drives every Orker path and fails on any call an
// Orker's list does not name:
//
//   - each Orker's boot: connecting, describing the namespace, polling its
//     pool's channel, its control channel and the presence channel;
//   - a plain task, its heartbeats and its completion with artifacts;
//   - a task that fails, and its retry;
//   - a fan-out over an artifact's lines, whose line index the Orker builds,
//     and its items;
//   - a pin of two tasks on the pin host: its creation and the Signal that
//     answers it, its members on the pin's own channel, and its close;
//   - a running task cancelled: the cancellation reaching it through its
//     heartbeat, and the cancelled answer;
//   - orkctl orker get, cordon and uncordon, over its control channel;
//   - pool list, from the presence channel;
//   - each Orker's stop;
//   - and, refused, the pin host's credential sending an await's resolution
//     to a run, as a stolen one would.
//
// A refused call fails the test by name. So does a call a list names that
// its Orker's paths never made, so each list stays what the Orker needs.
func TestIntegration_AnOrkerCallsOnlyItsList(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	t.Cleanup(cancel)
	dir := t.TempDir()
	const engineKey, plainKey, pinKey = "engine-key-for-the-test", "orker-key-for-the-test", "pinhost-key-for-the-test"
	server := startAuthz(ctx, t, dir,
		map[string]string{engineKey: "engine", plainKey: "orker", pinKey: "pinhost"},
		map[string][]string{"orker": orker.TemporalCalls, "pinhost": orker.PinHostTemporalCalls})
	ca := testpki.NewCA(t, "temporal")
	front := tlsfront.Start(t, tlsfront.Options{
		Upstream:    server.addr,
		Certificate: ca.Issue(t, testpki.LeafOptions{Name: "temporal", Hosts: []string{"127.0.0.1"}}).TLS(t),
	})
	caFile := testpki.Write(t, dir, "ca.pem", ca.PEM)
	t.Cleanup(func() {
		// Every run says what each Orker called, so a failure part way still
		// shows it.
		calls := server.calls(t)
		t.Logf("the plain Orker called:\n%s\nthe pin host called:\n%s",
			strings.Join(apiNames(calls, "orker"), "\n"), strings.Join(apiNames(calls, "pinhost"), "\n"))
	})
	tlsEnv := func(key string) []string {
		return []string{
			"ORK_TEMPORAL_TLS_CA_FILE=" + caFile,
			"ORK_TEMPORAL_API_KEY_FILE=" + testpki.Write(t, dir, key+".key", []byte(key+"\n")),
		}
	}

	pool := privateTaskPool()
	queue, err := task.QueueForPool(pool, "")
	must.OKf(t, err, "map test pool")
	pinPool := fmt.Sprintf("authz-pins-%d", os.Getpid())
	pinQueue, err := task.QueueForPool(pinPool, "")
	must.OKf(t, err, "map the pin hosts' pool")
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

	startOrker := func(name, q, key, maxPins string) (string, *os.Process, <-chan struct{}) {
		id := fmt.Sprintf("%s-%d-%d", name, os.Getpid(), time.Now().UnixNano()%1_000_000)
		process, done := startProcessHandle(ctx, t, name, testbin.Path(t, "./cmd/orker"),
			append([]string{
				"ORK_TEMPORAL_ADDRESS=" + front.Addr,
				"ORK_TEMPORAL_NAMESPACE=" + temporalNamespace,
				"ORK_TEMPORAL_MANAGE_NAMESPACE=false",
				"ORK_ORKER_QUEUE=" + q,
				"ORK_ORKER_ID=" + id,
				"ORK_ORKER_MAX_PINS=" + maxPins,
				"ORK_ORKER_WORKDIR=" + bindableOrkerWorkRoot(t),
				"ORK_ARTIFACT_BACKEND=local",
				"ORK_ARTIFACT_DIR=" + sharedLocalArtifactDir(t),
			}, tlsEnv(key)...)...)
		return id, process, done
	}
	plainID, plainProcess, plainDone := startOrker("orker-authz", queue, plainKey, "0")
	_, pinProcess, pinDone := startOrker("pinhost-authz", pinQueue, pinKey, "1")

	namespace := fmt.Sprintf("authz-%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000)
	mustCLI := func(args ...string) string {
		t.Helper()
		stdout, stderr, code := cli(append(args, "-n", namespace)...)
		if code != 0 {
			t.Fatalf("orkctl %v: exit %d\n%s\n%s", args, code, stdout, stderr)
		}
		return stdout
	}
	// Both pools are allow-listed, so pool list reports the pin hosts' too.
	if _, stderr, code := cli("namespace", "create", namespace, "--default-pool", pool,
		"--allow-pool", pool, "--allow-pool", pinPool); code != 0 {
		t.Fatalf("namespace create: %d %s", code, stderr)
	}
	waitForPoolLive(t, cli, namespace, pool)
	waitForPoolLive(t, cli, namespace, pinPool)

	create := func(name, doc string) {
		path := filepath.Join(dir, name+".ork.yaml")
		must.OK(t, os.WriteFile(path, []byte(fmt.Sprintf(doc, name, pinPool)), 0o600))
		mustCLI("orkflow", "create", path)
	}
	stack := &tlsStack{t: t, ctx: ctx, namespace: namespace, engine: engine.exited, orker: plainDone,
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

	// The pin host's credential is refused a Signal OrkStack acts on: an
	// await's resolution, sent to the run that just finished, the way a stolen
	// credential would try.
	probe, err := client.Dial(client.Options{
		HostPort:          front.Addr,
		Namespace:         temporalNamespace,
		Credentials:       client.NewAPIKeyStaticCredentials(pinKey),
		ConnectionOptions: client.ConnectionOptions{TLS: &tls.Config{RootCAs: ca.Pool(), MinVersion: tls.VersionTLS12}},
	})
	must.OKf(t, err, "dial as the pin host")
	err = probe.SignalWorkflow(ctx, runID, "", "ResolveAwait", nil)
	probe.Close()
	var denied *serviceerror.PermissionDenied
	if !errors.As(err, &denied) {
		t.Fatalf("the pin host's credential sent ResolveAwait: err = %v, want PermissionDenied", err)
	}

	create("authz-sleeper", sleeperOrkflow)
	sleeper := decodeSubmittedID(t, mustCLI("--json", "run", "submit", "authz-sleeper"))
	stack.until(sleeper, "RUNNING")
	mustCLI("run", "cancel", sleeper)
	stack.until(sleeper, "CANCELED")

	mustCLI("orker", "get", plainID)
	mustCLI("orker", "cordon", plainID, "--reason", "authz test")
	mustCLI("orker", "uncordon", plainID)
	mustCLI("pool", "list")
	stack.alive()
	select {
	case <-pinDone:
		t.Fatal("the pin host exited")
	default:
	}
	// Each Orker stops, as an operator stops one: what it tells the cluster on
	// its way out is on its list too.
	for name, o := range map[string]struct {
		process *os.Process
		done    <-chan struct{}
	}{"plain Orker": {plainProcess, plainDone}, "pin host": {pinProcess, pinDone}} {
		must.OKf(t, o.process.Signal(os.Interrupt), "stop the %s", name)
		select {
		case <-o.done:
		case <-time.After(2 * time.Minute):
			t.Fatalf("the %s did not stop within 2m", name)
		}
	}

	calls := server.calls(t)
	probed := 0
	for _, c := range calls {
		if c.Allowed {
			continue
		}
		if c.Subject == "pinhost" && strings.HasSuffix(c.APIName, "/SignalWorkflowExecution") && probed == 0 {
			probed++ // the probe above, refused as it must be
			continue
		}
		t.Errorf("refused %s's call %s (namespace %q)", c.Subject, c.APIName, c.Namespace)
	}
	if probed != 1 {
		t.Error("the server recorded no refusal of the pin host's ResolveAwait")
	}
	for subject, list := range map[string][]string{"orker": orker.TemporalCalls, "pinhost": orker.PinHostTemporalCalls} {
		made := map[string]bool{}
		for _, name := range apiNames(calls, subject) {
			made[name] = true
		}
		for _, entry := range list {
			name, _ := strings.CutSuffix(entry, orker.SessionSignalOnly)
			if subject == "pinhost" && !strings.HasSuffix(entry, orker.SessionSignalOnly) {
				// The pin host's own calls beside the Signal are the plain
				// Orker's, made on its pool too; only the Signal is its to prove.
				continue
			}
			if !made[name] {
				t.Errorf("%s's list names %s, which none of its paths called", subject, entry)
			}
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
