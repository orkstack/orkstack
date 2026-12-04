// Command sourcestack starts and stops an event-source stack
// (internal/testsupport/sourcestack: two engines, two source hosts, the Bash
// source fixture, authentication enforced) for the Playwright specs, which
// cannot hold a Go test's stack themselves. It is the stack the cmd/orkctl
// integration tests run, through the same package.
//
//	sourcestack start -dir DIR -namespace NS [-bucket B] [-api ork-a=ADDR ...] [-env K=V ...]
//	                  [-issuers-file F] [-admin SUBJECT ...] [-proof ID -owner host:pid:start]
//	sourcestack stop ID
//	sourcestack publish [-instance N] ID SOURCE MESSAGE-ID BODY-FILE
//	sourcestack status [-timeout 3m] ID SOURCE
//
// start runs `sourcestack serve` detached: it owns every process and container
// of the stack, and ends them on stop, or when the -owner process is gone. start
// prints one JSON object once the stack is up (every source host fit, release
// v1 current): its id (DIR), the engines' URLs, the admin's token file, the
// release, the namespace and the deployment. The binaries come from
// ORK_TEST_BIN_DIR (or -bin-dir): ork, orkctl and devtoken, and orker-static,
// which start builds there when it is missing, since the probe image's base
// has no C library. A prerequisite that is missing exits 77.
package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
)

// exitMissing is a missing prerequisite, as the proofs say it.
const exitMissing = 77

// Ready is what start prints and serve records in DIR/ready.json.
type Ready struct {
	ID          string            `json:"id"`
	Engines     map[string]string `json:"engines"`
	AdminToken  string            `json:"admin_token_file"`
	Release     string            `json:"release"`
	Namespace   string            `json:"namespace"`
	Deployment  string            `json:"deployment"`
	SourceImage string            `json:"source_image"`
	Fixture     string            `json:"fixture"`
	Orkctl      string            `json:"orkctl"`
	Root        string            `json:"root"`
}

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

// startFlags are start's and serve's: serve is started with start's own.
type startFlags struct {
	dir, namespace, bucket, binDir, issuersFile, proofID, owner, name, fixture string
	api, env, admins                                                           multi
	timeout                                                                    time.Duration
}

func (f *startFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.dir, "dir", "", "the stack's own directory, which is its id (required)")
	fs.StringVar(&f.namespace, "namespace", "", "the Temporal namespace, provisioned if absent (required)")
	fs.StringVar(&f.bucket, "bucket", "", "ORK_S3_BUCKET for every process (default the environment's)")
	fs.StringVar(&f.binDir, "bin-dir", os.Getenv("ORK_TEST_BIN_DIR"), "where ork, orkctl, devtoken and orker-static are")
	fs.StringVar(&f.issuersFile, "issuers-file", "", "further trusted issuers: YAML entries as under issuers:, indented two spaces")
	fs.StringVar(&f.proofID, "proof", "", "the proof id the stack's Orkers and containers carry (with -owner)")
	fs.StringVar(&f.owner, "owner", "", "host:pid:start of the process the stack lives for; serve ends it when that process is gone")
	fs.StringVar(&f.name, "name", "e2e", "a label for the stack's images and transcript")
	fs.StringVar(&f.fixture, "fixture", "bash", "the source fixture the stack's sources run: bash or go")
	fs.Var(&f.api, "api", "an engine's API address, NAME=HOST:PORT (repeatable; default free ports)")
	fs.Var(&f.env, "env", "a setting for every engine, KEY=VALUE (repeatable): ORK_UI_DIR, ...")
	fs.Var(&f.admins, "admin", "a further admin subject, as ORK_AUTH_ADMINS names one (repeatable)")
	fs.DurationVar(&f.timeout, "timeout", 10*time.Minute, "how long start waits for the stack")
}

func main() {
	code, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "sourcestack:", err)
	}
	os.Exit(code)
}

func run(args []string) (int, error) {
	if len(args) == 0 {
		return 2, errors.New("usage: sourcestack start, serve, stop, publish or status")
	}
	switch args[0] {
	case "start":
		return start(args[1:])
	case "serve":
		return serve(args[1:])
	case "stop":
		if len(args) != 2 || args[1] == "" {
			return 2, errors.New("usage: sourcestack stop ID")
		}
		if err := stop(args[1]); err != nil {
			return 1, err
		}
		return 0, nil
	case "publish":
		return publish(args[1:])
	case "status":
		return status(args[1:])
	}
	return 2, fmt.Errorf("unknown command %q", args[0])
}

func parseStart(args []string) (*startFlags, error) {
	f := &startFlags{}
	fs := flag.NewFlagSet("start", flag.ContinueOnError)
	f.register(fs)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if f.dir == "" || f.namespace == "" {
		return nil, errors.New("start needs -dir and -namespace")
	}
	if f.binDir == "" {
		return nil, errors.New("no -bin-dir and no ORK_TEST_BIN_DIR")
	}
	abs, err := filepath.Abs(f.dir)
	if err != nil {
		return nil, err
	}
	f.dir = abs
	return f, nil
}

// start runs serve detached and prints its ready record once it has one.
func start(args []string) (int, error) {
	f, err := parseStart(args)
	if err != nil {
		return 2, err
	}
	if err := os.MkdirAll(f.dir, 0o755); err != nil {
		return 1, err
	}
	for _, name := range []string{"ready.json", "failed.txt", "serve.pid"} {
		if _, err := os.Stat(filepath.Join(f.dir, name)); err == nil {
			return 2, fmt.Errorf("%s already holds a stack's %s: a directory is one stack's", f.dir, name)
		}
	}
	self, err := os.Executable()
	if err != nil {
		return 1, err
	}
	logFile, err := os.Create(filepath.Join(f.dir, "serve.log"))
	if err != nil {
		return 1, err
	}
	defer logFile.Close()
	cmd := exec.Command(self, append([]string{"serve"}, args...)...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return 1, err
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	deadline := time.After(f.timeout)
	for {
		if b, err := os.ReadFile(filepath.Join(f.dir, "ready.json")); err == nil {
			fmt.Println(strings.TrimSpace(string(b)))
			return 0, nil
		}
		if b, err := os.ReadFile(filepath.Join(f.dir, "failed.txt")); err == nil {
			code := 1
			if strings.HasPrefix(string(b), "missing: ") {
				code = exitMissing
			}
			return code, fmt.Errorf("the stack did not start: %s (log: %s)", strings.TrimSpace(string(b)), logFile.Name())
		}
		select {
		case err := <-exited:
			return 1, fmt.Errorf("serve exited before the stack was up: %v (log: %s)", err, logFile.Name())
		case <-deadline:
			if err := stop(f.dir); err != nil {
				fmt.Fprintln(os.Stderr, "sourcestack: stop after the timeout:", err)
			}
			return 1, fmt.Errorf("the stack was not up within %s (log: %s)", f.timeout, logFile.Name())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// fatal is how toolTB.Fatalf ends the goroutine that builds the stack.
type fatal struct{ msg string }

// toolTB is sourcestack.TB for serve: it logs to serve's log, and its
// cleanups run when the stack is stopped.
type toolTB struct{ cleanups []func() }

func (*toolTB) Helper()                         {}
func (*toolTB) Logf(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...) }
func (*toolTB) Fatalf(format string, args ...any) {
	panic(fatal{fmt.Sprintf(format, args...)})
}
func (t *toolTB) Cleanup(f func()) { t.cleanups = append(t.cleanups, f) }

func (t *toolTB) runCleanups() {
	for i := len(t.cleanups) - 1; i >= 0; i-- {
		t.cleanups[i]()
	}
	t.cleanups = nil
}

// serve builds the stack, records it, and holds it until it is stopped or
// its owner is gone.
func serve(args []string) (int, error) {
	f, err := parseStart(args)
	if err != nil {
		return 2, err
	}
	fail := func(msg string) (int, error) {
		if err := os.WriteFile(filepath.Join(f.dir, "failed.txt"), []byte(msg+"\n"), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "sourcestack: record the failure:", err)
		}
		return 1, errors.New(msg)
	}
	if f.proofID != "" {
		if err := os.Setenv(proof.EnvID, f.proofID); err != nil {
			return fail(err.Error())
		}
	}
	if err := os.WriteFile(filepath.Join(f.dir, "serve.pid"), []byte(strconv.Itoa(os.Getpid())+" "+processStart(os.Getpid())+"\n"), 0o644); err != nil {
		return fail(err.Error())
	}
	wd, err := os.Getwd()
	if err != nil {
		return fail(err.Error())
	}
	root, err := dextest.RepoRoot(wd)
	if err != nil {
		return fail(err.Error())
	}
	bin, err := binaries(root, f.binDir)
	if err != nil {
		return fail("missing: " + err.Error())
	}
	issuers := ""
	if f.issuersFile != "" {
		b, err := os.ReadFile(f.issuersFile)
		if err != nil {
			return fail(err.Error())
		}
		issuers = string(b)
	}
	apis := map[string]string{}
	for _, a := range f.api {
		name, addr, ok := strings.Cut(a, "=")
		if !ok {
			return fail(fmt.Sprintf("-api %q is not NAME=HOST:PORT", a))
		}
		apis[name] = addr
	}
	workParent := os.Getenv("ORK_ORKER_WORKDIR")
	if workParent == "" {
		workParent = filepath.Join(root, ".data", "work")
	}
	if err := os.MkdirAll(workParent, 0o755); err != nil {
		return fail(err.Error())
	}
	workRoot, err := os.MkdirTemp(workParent, proof.WorkRootPattern("sourcestack"))
	if err != nil {
		return fail(err.Error())
	}
	address := os.Getenv("ORK_TEMPORAL_ADDRESS")
	if address == "" {
		address = "localhost:7233"
	}
	endpoint := os.Getenv("ORK_S3_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://localhost:9000"
	}
	// The stack's processes live on a context of their own: a stop signal
	// ends the wait below, and the cleanups then stop each process in
	// order, so an Orker stops its instances before it exits. Were the
	// signal to cancel this context, every process would be killed at once.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped, unsignal := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer unsignal()
	if err := sourcestack.ProvisionNamespace(stopped, address, f.namespace); err != nil {
		return fail("missing: " + err.Error())
	}
	tb := &toolTB{}
	defer tb.runCleanups()
	tb.Cleanup(func() { _ = os.RemoveAll(workRoot) })
	stamp := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000)
	var s *sourcestack.Stack
	if msg := build(func() {
		s = sourcestack.New(ctx, tb, sourcestack.Options{
			Name: f.name, Root: root, Bin: bin, TemporalAddress: address, Namespace: f.namespace,
			Stamp: stamp, WorkRoot: workRoot, S3Endpoint: endpoint, Bucket: f.bucket,
			ImageTag: "e2e-p" + stamp, Fixture: f.fixture, EngineAPI: apis, EngineEnv: f.env, Issuers: issuers, Admins: f.admins,
			Transcript: func(b []byte) { _ = os.WriteFile(filepath.Join(f.dir, "transcript.txt"), b, 0o644) },
		})
	}); msg != "" {
		return fail(msg)
	}
	ready := Ready{ID: f.dir, Engines: map[string]string{}, AdminToken: s.AdminToken(), Release: sourcestack.Release,
		Namespace: f.namespace, Deployment: s.Deployment(), SourceImage: s.Image, Fixture: s.Fixture(), Orkctl: bin.Orkctl, Root: root}
	for _, e := range s.EngineNames() {
		ready.Engines[e] = "http://" + s.Engine(e).API
	}
	b, err := json.Marshal(ready)
	if err != nil {
		return fail(err.Error())
	}
	tmp := filepath.Join(f.dir, "ready.json.tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return fail(err.Error())
	}
	if err := os.Rename(tmp, filepath.Join(f.dir, "ready.json")); err != nil {
		return fail(err.Error())
	}
	for stopped.Err() == nil && ownerAlive(f.owner) {
		select {
		case <-stopped.Done():
		case <-time.After(2 * time.Second):
		}
	}
	fmt.Fprintln(os.Stderr, "sourcestack: stopping")
	return 0, nil
}

// build runs f, and returns the message of a Fatalf it ended in.
func build(f func()) (msg string) {
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(fatal)
			if !ok {
				panic(r)
			}
			msg = e.msg
		}
	}()
	f()
	return ""
}

// binaries are the programs in dir; orker-static is built there when it is
// missing.
func binaries(root, dir string) (sourcestack.Binaries, error) {
	b := sourcestack.Binaries{Ork: filepath.Join(dir, "ork"), Orkctl: filepath.Join(dir, "orkctl"),
		Devtoken: filepath.Join(dir, "devtoken"), Orker: filepath.Join(dir, "orker-static")}
	for _, p := range []string{b.Ork, b.Orkctl, b.Devtoken} {
		if _, err := os.Stat(p); err != nil {
			return b, fmt.Errorf("%s: %w (global-setup builds it)", p, err)
		}
	}
	if _, err := os.Stat(b.Orker); err == nil {
		return b, nil
	}
	tmp := b.Orker + ".tmp-" + strconv.Itoa(os.Getpid())
	cmd := exec.Command("go", "build", "-o", tmp, "./cmd/orker")
	cmd.Dir, cmd.Env = root, append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		return b, fmt.Errorf("build a static orker: %v\n%s", err, out)
	}
	return b, os.Rename(tmp, b.Orker)
}

// ownerAlive is whether the process owner (host:pid:start) still runs; an
// empty owner always does.
func ownerAlive(owner string) bool {
	if owner == "" {
		return true
	}
	parts := strings.Split(owner, ":")
	if len(parts) != 3 {
		return true
	}
	pid, err := strconv.Atoi(parts[1])
	if err != nil {
		return true
	}
	return processStart(pid) == parts[2]
}

// processStart is pid's start time as /proc/<pid>/stat field 22 records it,
// "" when it does not run.
func processStart(pid int) string {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ""
	}
	// The command name, field 2, is in parentheses and may hold spaces.
	rest := string(stat)
	if i := strings.LastIndexByte(rest, ')'); i >= 0 {
		rest = rest[i+1:]
	}
	fields := strings.Fields(rest)
	if len(fields) < 20 {
		return ""
	}
	return fields[19]
}

// stop ends the stack in dir: its serve, by the pid and start time it
// recorded, which stops everything the stack started.
func stop(dir string) error {
	b, err := os.ReadFile(filepath.Join(dir, "serve.pid"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	f := strings.Fields(string(b))
	if len(f) != 2 {
		return fmt.Errorf("%s/serve.pid does not read: %q", dir, b)
	}
	pid, err := strconv.Atoi(f[0])
	if err != nil {
		return err
	}
	if processStart(pid) != f[1] {
		return nil // gone, or the pid is another process's now
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		return err
	}
	deadline := time.Now().Add(2 * time.Minute)
	for processStart(pid) == f[1] {
		if time.Now().After(deadline) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			return fmt.Errorf("serve %d did not stop within 2m; killed", pid)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return nil
}

func readReady(dir string) (Ready, error) {
	var r Ready
	b, err := os.ReadFile(filepath.Join(dir, "ready.json"))
	if err != nil {
		return r, err
	}
	return r, json.Unmarshal(b, &r)
}

// source reads source name through the stack's first engine.
func source(ctx context.Context, r Ready, name string) (*orkstackv1.GetEventSourceResponse, error) {
	server, ok := r.Engines["ork-a"]
	if !ok {
		for _, url := range r.Engines {
			server = url
			break
		}
	}
	stdout, stderr, code := sourcestack.RunCLI(ctx, r.Orkctl, r.Root, server, r.AdminToken, "event-source", "get", name, "--json")
	if code != 0 {
		return nil, fmt.Errorf("event-source get %s: exit %d: %s", name, code, strings.TrimSpace(stderr))
	}
	resp := &orkstackv1.GetEventSourceResponse{}
	return resp, api.UnmarshalJSON([]byte(stdout), resp)
}

func publish(args []string) (int, error) {
	fs := flag.NewFlagSet("publish", flag.ContinueOnError)
	instance := fs.String("instance", "", "the instance whose broker takes the message (default the first)")
	if err := fs.Parse(args); err != nil {
		return 2, err
	}
	if fs.NArg() != 4 {
		return 2, errors.New("usage: sourcestack publish [-instance N] ID SOURCE MESSAGE-ID BODY-FILE")
	}
	dir, name, id, bodyFile := fs.Arg(0), fs.Arg(1), fs.Arg(2), fs.Arg(3)
	r, err := readReady(dir)
	if err != nil {
		return 1, err
	}
	body, err := os.ReadFile(bodyFile)
	if err != nil {
		return 1, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	src, err := source(ctx, r, name)
	if err != nil {
		return 1, err
	}
	rows, err := sourcestack.Containers(ctx, src.GetEventSource().GetId())
	if err != nil {
		return 1, err
	}
	for _, c := range rows {
		if *instance == "" || c.Instance == *instance {
			if err := sourcestack.Publish(ctx, r.Fixture, c.ID, id, string(body)); err != nil {
				return 1, err
			}
			return 0, nil
		}
	}
	return 1, fmt.Errorf("source %s has no running instance %q", name, *instance)
}

func status(args []string) (int, error) {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	timeout := fs.Duration("timeout", 3*time.Minute, "how long to wait for an instance to be ready")
	if err := fs.Parse(args); err != nil {
		return 2, err
	}
	if fs.NArg() != 2 {
		return 2, errors.New("usage: sourcestack status [-timeout 3m] ID SOURCE")
	}
	r, err := readReady(fs.Arg(0))
	if err != nil {
		return 1, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	var last string
	for {
		src, err := source(ctx, r, fs.Arg(1))
		if err == nil {
			st := src.GetStatus()
			if st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE && st.GetInstancesReady() >= 1 {
				b, err := api.MarshalJSON(src)
				if err != nil {
					return 1, err
				}
				fmt.Println(string(b))
				return 0, nil
			}
			last = st.String()
		} else {
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			return 1, fmt.Errorf("%s is not ACTIVE with an instance ready within %s; last: %s", fs.Arg(1), *timeout, last)
		case <-time.After(500 * time.Millisecond):
		}
	}
}
