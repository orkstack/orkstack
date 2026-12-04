//go:build integration

package orker_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/image"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
)

// providerFixture builds test/fixtures/provider-bash, pushes it under a tag
// of this process's own (owner is proof.OrkerID's, which carries this
// process's pid, AGENTS.md §11.1) and returns it by digest, as a declaration
// names it.
func providerFixture(ctx context.Context, t *testing.T, owner string) string {
	t.Helper()
	registry := localcatalog.Registry()
	cli := containerCLI(t)
	root, err := filepath.Abs(filepath.Join("..", ".."))
	must.OK(t, err)
	dir := filepath.Join(root, "test", "fixtures", "provider-bash")
	tag := fmt.Sprintf("%s/orkstack-test/provider-bash:%s", registry, owner)
	for _, args := range [][]string{{"build", "-q", "-t", tag, dir}, {"push", "-q", tag}} {
		if out, err := exec.CommandContext(ctx, cli, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s %s: %v\n%s", cli, strings.Join(args, " "), err, out)
		}
	}
	// Without -f: other processes build the same fixture at once, under tags
	// of their own, from the same cached layers, and podman's rmi -f also
	// removes every container using the image, another build's working
	// container among them ("identifier is not a container", podman.yml run
	// 47008073427). A plain rmi only untags an image others hold.
	t.Cleanup(func() { _ = exec.Command(cli, "rmi", tag).Run() })
	out, err := exec.CommandContext(ctx, cli, "inspect", "--format", "{{index .RepoDigests 0}}", tag).CombinedOutput()
	must.OKf(t, err, "the fixture's digest: %s", out)
	return strings.TrimSpace(string(out))
}

// declareFixture declares the fixture as provider "fixture", with with: as
// given, in YAML block style.
func declareFixture(t *testing.T, uses, network, with string) *image.Provider {
	t.Helper()
	p, err := parseFixture(fixtureDoc(uses, network, fixtureTimeout, with))
	must.OKf(t, err, "declare the fixture")
	return p
}

// fixtureToken is a token for the fixture: it reads only the subject from
// the payload, as the Bash fixture of the contract does.
func fixtureToken(subject string) provider.TokenSource {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"` + subject + `"}`))
	return func(context.Context) (string, time.Duration, error) { return "e30." + payload + ".sig", time.Hour, nil }
}

// traceLog is an attempt's log for the fixture's sessions.
type traceLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *traceLog) attempt() image.AttemptLog {
	return image.AttemptLog{
		Trace: func(_ context.Context, line string) error {
			l.mu.Lock()
			l.lines = append(l.lines, line)
			l.mu.Unlock()
			return nil
		},
		Mask:     func(s string) string { return s },
		IsSecret: func(string) bool { return false },
	}
}

// leftBehind lists what carries the Orker's label: containers, volumes and
// networks.
func leftBehind(ctx context.Context, t *testing.T, owner string) []string {
	t.Helper()
	cli := containerCLI(t)
	var out []string
	for _, args := range [][]string{
		{"ps", "-a", "-q", "--filter", "label=ork.orker=" + owner},
		{"volume", "ls", "-q", "--filter", "label=ork.orker=" + owner},
		{"network", "ls", "-q", "--filter", "label=ork.orker=" + owner},
	} {
		b, err := exec.CommandContext(ctx, cli, args...).CombinedOutput()
		must.OKf(t, err, "%s %s: %s", cli, strings.Join(args, " "), b)
		for _, f := range strings.Fields(string(b)) {
			out = append(out, args[0]+" "+f)
		}
	}
	return out
}

// madeWatch counts, from the runtime's live event stream, the holders created
// for the Orker owner, by the kind of volume each held (ork-state- or
// ork-answer-), and the provider networks created: the control that what the
// leftover check finds gone did exist. It follows the stream from before the
// test's first operation to a sentinel created after its last, and never
// replays the runtime's event log, which keeps only the most recent events: a
// busy host's other containers push a long test's events out of it.
type madeWatch struct {
	t      *testing.T
	cli    string
	cmd    *exec.Cmd
	lines  chan string
	stderr *lockedBuffer
	n      int
	// exited is closed once the events command has been waited for; stop
	// is closed when the test is done with the stream.
	exited   chan struct{}
	waitOnce sync.Once
	stop     chan struct{}
}

// wait waits, once, for the events command, so that what it wrote to
// stderr has been copied; it reports whether that happened within d.
func (w *madeWatch) wait(d time.Duration) bool {
	w.waitOnce.Do(func() {
		go func() {
			_ = w.cmd.Wait()
			close(w.exited)
		}()
	})
	select {
	case <-w.exited:
		return true
	case <-time.After(d):
		return false
	}
}

// lockedBuffer is the events command's stderr, written by exec's copier and
// read by the test when the stream ends.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// madeEvent is one event as either CLI writes it in JSON: Docker's names
// what it made, and holds its labels, under Actor; Podman's has no Actor,
// and holds a container's name in Name and its labels in Attributes, and a
// network's name in Network (libpod's NewNetworkEvent).
type madeEvent struct {
	Type  string `json:"Type"`
	Actor struct {
		Attributes map[string]string `json:"Attributes"`
	} `json:"Actor"`
	Name       string            `json:"Name"`
	Network    string            `json:"Network"`
	Attributes map[string]string `json:"Attributes"`
}

// madeLine is one event a line: its type, the name of what it made, that
// container's Orker label and the volume it holds.
func madeLine(raw []byte) (string, error) {
	var e madeEvent
	if err := json.Unmarshal(raw, &e, json.MatchCaseInsensitiveNames(true)); err != nil {
		return "", err
	}
	labels, name := e.Actor.Attributes, e.Actor.Attributes["name"]
	if labels == nil {
		labels, name = e.Attributes, e.Name
		if e.Network != "" {
			name = e.Network
		}
	}
	return strings.Join([]string{strings.ToLower(e.Type), name, labels["ork.orker"], labels[orker.StateHolderLabel]}, "|"), nil
}

func watchMade(ctx context.Context, t *testing.T) *madeWatch {
	t.Helper()
	w := &madeWatch{t: t, cli: containerCLI(t), lines: make(chan string, 1<<16), stderr: &lockedBuffer{},
		exited: make(chan struct{}), stop: make(chan struct{})}
	// Docker writes an event's JSON for {{json .}}; the podman CLI's
	// template has no such function over its events, and spells it json.
	format := "{{json .}}"
	if w.cli == orker.CLIPodman {
		format = "json"
	}
	w.cmd = exec.CommandContext(ctx, w.cli, "events", "--filter", "type=container", "--filter", "type=network",
		"--filter", "event=create", "--format", format)
	w.cmd.Stderr = w.stderr
	// Stop it with SIGTERM, which sudo relays: the rootful podman CLI is a
	// wrapper that execs sudo, and a SIGKILL to sudo leaves the root podman
	// it started holding the stream open, so Wait never returned (podman.yml
	// run 47029791752). WaitDelay bounds Wait whatever holds the pipe.
	w.cmd.Cancel = func() error { return w.cmd.Process.Signal(syscall.SIGTERM) }
	w.cmd.WaitDelay = 10 * time.Second
	out, err := w.cmd.StdoutPipe()
	must.OK(t, err)
	must.OKf(t, w.cmd.Start(), "follow the runtime's events")
	go func() {
		defer close(w.lines)
		sc := bufio.NewScanner(out)
		sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
		unreadable := false
		for sc.Scan() {
			line, err := madeLine(sc.Bytes())
			if err != nil {
				// The first event that does not read is said with the
				// stream's stderr, where every failure of the watch shows it.
				if !unreadable {
					unreadable = true
					fmt.Fprintf(w.stderr, "\n(an event did not read: %v: %s)", err, sc.Bytes())
				}
				line = "unreadable|" + err.Error()
			}
			select {
			case w.lines <- line:
			case <-w.stop:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(w.stop)
		_ = w.cmd.Process.Signal(syscall.SIGTERM)
		if !w.wait(15 * time.Second) {
			// A CLI that does not stop on SIGTERM is killed; WaitDelay then
			// bounds the wait whatever still holds its pipes.
			_ = w.cmd.Process.Kill()
			w.wait(15 * time.Second)
		}
	})
	// The stream is followed once it carries a sentinel made after it began.
	// The CLI subscribes some time after it starts, so a sentinel made too
	// soon is never seen: one is made every half second until one is.
	for range 120 {
		if w.sentinelWithin(ctx, nil, 500*time.Millisecond) {
			return w
		}
	}
	t.Fatalf("the runtime's event stream carried none of its sentinels within a minute: %s", w.stderr.String())
	return nil
}

// sentinel creates a network of its own and reads the stream up to its
// event, handing each event before it to seen; a sentinel not seen within a
// minute fails the test.
func (w *madeWatch) sentinel(ctx context.Context, seen func(fields []string)) {
	w.t.Helper()
	if !w.sentinelWithin(ctx, seen, time.Minute) {
		w.t.Fatalf("the runtime's event stream carried no sentinel within a minute: %s", w.stderr.String())
	}
}

// sentinelWithin is sentinel, reporting whether the sentinel was seen
// within d.
func (w *madeWatch) sentinelWithin(ctx context.Context, seen func(fields []string), d time.Duration) bool {
	w.t.Helper()
	w.n++
	name := fmt.Sprintf("ork-made-%d-%d", os.Getpid(), w.n)
	b, err := exec.CommandContext(ctx, w.cli, "network", "create", name).CombinedOutput()
	must.OKf(w.t, err, "create the sentinel network: %s", b)
	w.t.Cleanup(func() { _ = exec.Command(w.cli, "network", "rm", name).Run() })
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	for {
		select {
		case line, ok := <-w.lines:
			if !ok {
				w.wait(10 * time.Second) // its stderr, copied
				w.t.Fatalf("the runtime's event stream ended before the sentinel: %s", w.stderr.String())
			}
			fields := strings.Split(line, "|")
			if len(fields) >= 2 && fields[0] == "network" && fields[1] == name {
				return true
			}
			if seen != nil {
				seen(fields)
			}
		case <-deadline.C:
			return false
		}
	}
}

// counts reads the stream to a sentinel made now.
func (w *madeWatch) counts(ctx context.Context, owner string) (state, answer, networks int) {
	w.t.Helper()
	w.sentinel(ctx, func(f []string) {
		switch {
		case len(f) == 4 && f[0] == "container" && f[2] == owner && strings.HasPrefix(f[3], "ork-state-"):
			state++
		case len(f) == 4 && f[0] == "container" && f[2] == owner && strings.HasPrefix(f[3], "ork-answer-"):
			answer++
		case len(f) >= 2 && f[0] == "network" && strings.HasPrefix(f[1], "ork-pvd-"):
			networks++
		}
	})
	return state, answer, networks
}

// fixtureHost binds providers to an Orker named owner, and checks, when the
// test ends, that nothing of that Orker's is left.
func fixtureHost(ctx context.Context, t *testing.T, owner string, providers ...*image.Provider) {
	t.Helper()
	rt := orker.NewDockerRuntime()
	_, err := rt.Pull(ctx, orker.BindProbeImage)
	must.OKf(t, err, "pull %s", orker.BindProbeImage)
	host := orker.NewImageProviderHost(t, rt, owner, t.TempDir())
	must.OKf(t, host.BindProviders(providers...), "bind the fixture")
	t.Cleanup(func() {
		if left := leftBehind(context.WithoutCancel(ctx), t, owner); len(left) != 0 {
			t.Errorf("left behind: %v", left)
		}
	})
}

// TestIntegration_ProviderImage_AnswerThroughHolder: the Bash fixture answers
// and exits within milliseconds, and its answer is read all the same, through
// the answer volume's holder (D1a): a secret, a credential, its renew with
// the session's state, and a close, after which nothing of the Orker's is
// left. The old path is what fails: the same fixture's answer, written to a
// tmpfs of its own container, cannot be opened through that container's root
// once it has exited.
func TestIntegration_ProviderImage_AnswerThroughHolder(t *testing.T) {
	requireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	owner := proof.OrkerID("pvdanswer")
	uses := providerFixture(ctx, t, owner)
	watch := watchMade(ctx, t)
	p := declareFixture(t, uses, image.NetworkNone, "secrets:\n  payments-app:\n    db: the-db-password\nlifetimeSeconds: 600\n")
	fixtureHost(ctx, t, owner, p)

	log := &traceLog{}
	who := provider.Attempt{Namespace: "payments", RunID: "ork-01jcprovider", TaskID: "migrate", Attempt: 1}
	s, err := p.Login(image.WithAttempt(ctx, log.attempt()), "payments-app", who, fixtureToken("payments-app"))
	must.OKf(t, err, "log in to the fixture")
	// A test that stops early still closes the session, so the leftover
	// check judges what a close leaves. Close is idempotent.
	t.Cleanup(func() { _ = s.Close(context.WithoutCancel(ctx)) })
	secret, err := p.Parse(provider.Ref{Kind: provider.KindSecret, Locator: "db"})
	must.OK(t, err)
	v, err := s.Secret(ctx, secret)
	must.OKf(t, err, "read a secret")
	if string(v.Bytes) != "the-db-password" {
		t.Fatalf("the secret read %q", v.Bytes)
	}
	cred, err := p.Parse(provider.Ref{Kind: provider.KindCredential, Locator: "db/rw", Name: "db"})
	must.OK(t, err)
	b, err := s.Credential(ctx, cred)
	must.OKf(t, err, "issue a credential")
	if len(b.Files["password"]) == 0 || string(b.Files["namespace"]) != "payments" || b.Lifetime != 10*time.Minute || !b.Plain["namespace"] {
		t.Fatalf("bundle %+v", b)
	}
	renewed, err := s.Renew(ctx, b)
	must.OKf(t, err, "renew it")
	if string(renewed.Files["namespace"]) != "payments" || string(renewed.Files["password"]) == string(b.Files["password"]) {
		t.Fatalf("the renew read the session's state as %q", renewed.Files["namespace"])
	}
	must.OKf(t, s.Close(ctx), "close the session")
	// The control of the leftover check: a holder of the session's state and
	// one of each of its four operations' answers did exist.
	if state, answer, _ := watch.counts(ctx, owner); state != 1 || answer != 4 {
		t.Fatalf("holders created: %d of state, %d of answers; want 1 and 4", state, answer)
	}
	joined := strings.Join(log.lines, "\n")
	for _, want := range []string{`asking provider "fixture" for credential "db" (operation 2)`,
		`credential "db" issued by provider "fixture", handle "fixture/1"`, `provider "fixture" closed`} {
		if !strings.Contains(joined, want) {
			t.Errorf("the attempt's log lacks %q:\n%s", want, joined)
		}
	}

	// The old path: the fixture's own container, with the answer on a tmpfs
	// of its own, read through its own root after it has exited.
	rt := orker.NewDockerRuntime()
	dir := t.TempDir()
	input, ask := filepath.Join(dir, "input"), filepath.Join(dir, "ask")
	for _, d := range []string{input, filepath.Join(ask, "lanes", "0")} {
		must.OK(t, os.MkdirAll(d, 0o755))
	}
	must.OK(t, os.WriteFile(filepath.Join(input, "config.json"), []byte(`{"secrets":{"payments-app":{"db":"x"}}}`), 0o644))
	must.OK(t, os.WriteFile(filepath.Join(input, "service.json"), []byte(`{}`), 0o644))
	token, _, _ := fixtureToken("payments-app")(ctx)
	must.OK(t, os.WriteFile(filepath.Join(ask, "lanes", "0", "token"), []byte(token), 0o644))
	must.OK(t, os.WriteFile(filepath.Join(ask, "lanes", "0", "request.json"), []byte(`{"schemaVersion":1,"seq":1,"op":"secret","locator":"db"}`), 0o644))
	spec := orker.ContainerSpec{
		Image: uses, WorkDir: "/", Network: orker.NetworkNone, CPUs: "0.5", Memory: "128Mi", PidsLimit: 64, RunAsOrker: true,
		Mounts: []orker.Mount{{Source: input, Destination: "/orkstack/input", ReadOnly: true},
			{Source: ask, Destination: servicehost.PathAsk, ReadOnly: true}},
		ServiceTmpfs:   &orker.ServiceTmpfs{Path: servicehost.PathAnswer, Bytes: 1 << 20, Inodes: 64, UID: os.Getuid(), GID: os.Getgid()},
		Labels:         map[string]string{"ork.orker": owner, "ork.task": "old-path"},
		ReadOnlyRootfs: true, DropAllCapabilities: true, NoNewPrivileges: true, SeccompProfile: orker.SeccompBuiltin, Init: true,
	}
	id, err := rt.Create(ctx, spec)
	if id != "" {
		defer func() { _ = rt.Remove(context.WithoutCancel(ctx), id) }()
	}
	must.OKf(t, err, "create the fixture's own container")
	var out bytes.Buffer
	must.OKf(t, rt.Start(ctx, id, &out, &out), "start it")
	status, err := rt.Wait(ctx, id)
	must.OKf(t, err, "wait for it")
	if status.Code != 0 {
		t.Fatalf("the fixture exited %d (the control: it answered and ended): %s", status.Code, out.String())
	}
	if pid, err := rt.ContainerPid(ctx, id); err == nil && pid > 0 {
		if dir, err := servicehost.OpenContainerAnswer(ctx, pid, servicehost.PathAnswer); err == nil {
			_ = dir.Close()
			t.Fatal("an exited container's answer opened through its own root; the holder would not be needed")
		}
	}
	must.OKf(t, rt.Remove(ctx, id), "remove the fixture's own container")
}

// TestIntegration_ProviderImage_StatePerAttempt: two attempts of two
// namespaces, one provider image, at once: each session's operations run in
// containers of their own with a state mount of their own; each writes its
// namespace there at credential and reads back only its own at renew; both
// mounts are gone after close. (control: both renews answer.)
func TestIntegration_ProviderImage_StatePerAttempt(t *testing.T) {
	requireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	owner := proof.OrkerID("pvdstate")
	uses := providerFixture(ctx, t, owner)
	watch := watchMade(ctx, t)
	p := declareFixture(t, uses, image.NetworkNone, "lifetimeSeconds: 600\n")
	fixtureHost(ctx, t, owner, p)

	cred, err := p.Parse(provider.Ref{Kind: provider.KindCredential, Name: "db"})
	must.OK(t, err)
	namespaces := []string{"namespace-a", "namespace-b"}
	results := make([]string, len(namespaces))
	errs := make([]error, len(namespaces))
	var wg sync.WaitGroup
	for i, ns := range namespaces {
		wg.Add(1)
		go func() {
			defer wg.Done()
			who := provider.Attempt{Namespace: ns, RunID: "ork-01jcstate-" + ns, TaskID: "migrate", Attempt: 1}
			s, err := p.Login(image.WithAttempt(ctx, (&traceLog{}).attempt()), "app", who, fixtureToken("app"))
			if err != nil {
				errs[i] = err
				return
			}
			defer func() {
				if cerr := s.Close(ctx); errs[i] == nil {
					errs[i] = cerr
				}
			}()
			b, err := s.Credential(ctx, cred)
			if err != nil {
				errs[i] = err
				return
			}
			renewed, err := s.Renew(ctx, b)
			if err != nil {
				errs[i] = err
				return
			}
			results[i] = string(renewed.Files["namespace"])
		}()
	}
	wg.Wait()
	for i, ns := range namespaces {
		must.OKf(t, errs[i], "the session of %s", ns)
		if results[i] != ns {
			t.Errorf("the session of %s read back %q", ns, results[i])
		}
	}
	// The control: two state mounts, one a session, and an answer holder for
	// each of the six operations (a credential, a renew and a close each),
	// did exist.
	if state, answer, _ := watch.counts(ctx, owner); state != 2 || answer != 6 {
		t.Fatalf("holders created: %d of state, %d of answers; want 2 and 6", state, answer)
	}
}

// TestIntegration_ProviderImage_OwnNetwork: the fixture on a network of its
// own reaches a way out to the host (a stand-in's published port, a listener
// of the host itself, or that listener at the runtime's name for the host),
// and not a canary container on the runtime's default network, which stands
// for the task's own, or, where that network gives a container no address,
// on a network of the test's. (controls: a way out answers in the same
// operation, and the canary is seen listening from its own network first.)
func TestIntegration_ProviderImage_OwnNetwork(t *testing.T) {
	requireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	owner := proof.OrkerID("pvdnet")
	cli := containerCLI(t)
	run := func(args ...string) string {
		out, err := exec.CommandContext(ctx, cli, args...).CombinedOutput()
		must.OKf(t, err, "%s %s: %s", cli, strings.Join(args, " "), out)
		return strings.TrimSpace(string(out))
	}
	rt := orker.NewDockerRuntime()
	_, err := rt.Pull(ctx, orker.BindProbeImage)
	must.OKf(t, err, "pull %s", orker.BindProbeImage)
	// The stand-in publishes on the host's address; the canary is on the
	// default network. Neither carries the Orker's label: they are the test's.
	standIn := run("run", "-d", "--label", "ork.test="+owner, "-p", "0.0.0.0::8080", orker.BindProbeImage, "nc", "-lk", "-p", "8080", "-e", "true")
	t.Cleanup(func() { _ = exec.Command(cli, "rm", "-f", standIn).Run() })
	canary := run("run", "-d", "--label", "ork.test="+owner, orker.BindProbeImage, "nc", "-lk", "-p", "8081", "-e", "true")
	defaultCanary := canary
	t.Cleanup(func() { _ = exec.Command(cli, "rm", "-f", defaultCanary).Run() })
	_, port, err := net.SplitHostPort(strings.Fields(run("port", standIn, "8080/tcp"))[0])
	must.OK(t, err)
	canaryIP := run("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", canary)
	var canaryNet []string // the --network a container beside the canary needs
	if canaryIP == "" {
		// A rootless engine's default network gives a container no address
		// of its own (TestIntegration_ServiceNetwork_ReachesOutNotSideways
		// does the same): the canary listens on a network of the test's
		// instead, which the provider's must not reach either.
		netName := fmt.Sprintf("%s-canary-%d", owner, os.Getpid())
		run("network", "create", "--label", "ork.test="+owner, netName)
		t.Cleanup(func() { _ = exec.Command(cli, "network", "rm", "-f", netName).Run() })
		canary = run("run", "-d", "--label", "ork.test="+owner, "--network", netName, orker.BindProbeImage, "nc", "-lk", "-p", "8081", "-e", "true")
		netCanary := canary
		t.Cleanup(func() { _ = exec.Command(cli, "rm", "-f", netCanary).Run() })
		canaryIP = run("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", canary)
		if canaryIP == "" {
			t.Fatalf("the canary on %s has no address", netName)
		}
		canaryNet = []string{"--network", netName}
	}
	// The canary's control: from its own network it answers, so a closed
	// answer from the provider's is the network's, not a canary not yet
	// listening.
	ask := append(append([]string{"run", "--rm", "--label", "ork.test=" + owner}, canaryNet...), orker.BindProbeImage, "sh", "-c",
		`for i in $(seq 1 50); do nc -z -w 1 `+canaryIP+` 8081 && echo open && exit 0; sleep 0.2; done; echo closed`)
	if got := run(ask...); got != "open" {
		t.Fatalf("the canary %s:8081 does not answer from its own network: %s", canaryIP, got)
	}
	// The ways out, of which the provider's network must reach at least one,
	// as TestIntegration_ServiceNetwork_ReachesOutNotSideways asks: the
	// stand-in's published port at the host's address (which Podman's strict
	// isolation may close to another network), a listener of the host
	// itself (which a host firewall may close), and that listener at the
	// runtime's own name for the host where it has one, the one way a
	// rootless engine's containers have to the host.
	hostListener, err := net.Listen("tcp", "0.0.0.0:0")
	must.OKf(t, err, "listen on the host")
	t.Cleanup(func() { _ = hostListener.Close() })
	go func() {
		for {
			c, err := hostListener.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	hostPort := fmt.Sprint(hostListener.Addr().(*net.TCPAddr).Port)
	hostIP := hostAddress(t)
	ways := []string{hostIP + ":" + port, hostIP + ":" + hostPort}
	alias, err := rt.HostAlias(ctx)
	must.OKf(t, err, "the runtime's name for the host")
	if alias != "" {
		ways = append(ways, alias+":"+hostPort)
	}

	uses := providerFixture(ctx, t, owner)
	watch := watchMade(ctx, t)
	p := declareFixture(t, uses, image.NetworkDefault, "secrets: {}\nmode: reach\nreach:\n  - "+strings.Join(ways, "\n  - ")+"\n  - "+canaryIP+":8081\n")
	fixtureHost(ctx, t, owner, p)
	who := provider.Attempt{Namespace: "payments", RunID: "ork-01jcnet", TaskID: "t", Attempt: 1}
	s, err := p.Login(image.WithAttempt(ctx, (&traceLog{}).attempt()), "app", who, fixtureToken("app"))
	must.OKf(t, err, "log in")
	// A test that stops early still closes the session, so the leftover
	// check judges what a close leaves. Close is idempotent.
	t.Cleanup(func() { _ = s.Close(context.WithoutCancel(ctx)) })
	ref, err := p.Parse(provider.Ref{Kind: provider.KindSecret, Locator: "reach"})
	must.OK(t, err)
	v, err := s.Secret(ctx, ref)
	must.OKf(t, err, "ask what it reaches")
	must.OK(t, s.Close(ctx))
	got := string(v.Bytes)
	if !slices.ContainsFunc(ways, func(w string) bool { return strings.Contains(got, w+" open") }) {
		t.Fatalf("no way out was reached from the provider's network, of %q (the control):\n%s", ways, got)
	}
	if !strings.Contains(got, canaryIP+":8081 closed") {
		t.Fatalf("a container on the default network was reached from the provider's own network:\n%s", got)
	}
	// The control: each operation (the secret and the close) ran with a
	// network of its own.
	if state, answer, networks := watch.counts(ctx, owner); state != 1 || answer != 2 || networks < 2 {
		t.Fatalf("created: %d state holders, %d answer holders, %d provider networks; want 1, 2 and at least 2", state, answer, networks)
	}
}

// TestIntegration_ProviderImage_MisbehavingImage: the Bash fixture that
// hangs is stopped at its timeout (SERVICE_UNRESPONSIVE), one that exits
// with no answer is SERVICE_EXITED, one that fails is SERVICE_FAILED, and one
// that breaks the contract (seq 2) is a contract violation: none is put in
// place, and nothing of the Orker's is left. (control: the same image in its
// ordinary mode answers in the same test.)
//
// It is the proof of AGENTS.md §11's provider-image bullet (amendment D4),
// with these beside it: the asking again of an operation that ended with no
// answer is TestSession_NoAnswerIsRepeatedOnlyForAnIdempotentImage; the
// attempt failing PROVIDER_CONTRACT_VIOLATION once is
// TestEngine_AContractViolationAtSetupEndsTheAttemptOnce; a helper left by an
// Orker that was killed is removed at its next boot, on a real runtime, by
// TestIntegration_ProviderImage_AKilledOrkersHelpersGoAtItsNextBoot.
func TestIntegration_ProviderImage_MisbehavingImage(t *testing.T) {
	requireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	owner := proof.OrkerID("pvdmisbehave")
	uses := providerFixture(ctx, t, owner)
	watch := watchMade(ctx, t)
	cases := []struct {
		mode, code string
		violation  bool
	}{
		{mode: "", code: ""},
		{mode: "hang", code: "SERVICE_UNRESPONSIVE"},
		{mode: "no-answer", code: "SERVICE_EXITED"},
		{mode: "fail", code: "SERVICE_FAILED"},
		{mode: "bad-seq", code: image.CodeViolation, violation: true},
	}
	var providers []*image.Provider
	for _, c := range cases {
		p, err := parseFixture(misbehavingDoc(uses, c.mode))
		must.OKf(t, err, "declare the fixture in mode %q", c.mode)
		providers = append(providers, p)
	}
	fixtureHost(ctx, t, owner, providers...)
	for i, c := range cases {
		p := providers[i]
		who := provider.Attempt{Namespace: "payments", RunID: "ork-01jcmis-" + c.mode, TaskID: "t", Attempt: 1}
		s, err := p.Login(image.WithAttempt(ctx, (&traceLog{}).attempt()), "app", who, fixtureToken("app"))
		must.OKf(t, err, "log in, mode %q", c.mode)
		// A test that stops early still closes the session, so the leftover
		// check judges what a close leaves. Close is idempotent.
		t.Cleanup(func() { _ = s.Close(context.WithoutCancel(ctx)) })
		ref, err := p.Parse(provider.Ref{Kind: provider.KindSecret, Locator: "db"})
		must.OK(t, err)
		v, err := s.Secret(ctx, ref)
		// The image's close misbehaves as its secret did: only the
		// control's close must answer; every session's state goes either way.
		closeErr := s.Close(ctx)
		if c.code == "" {
			must.OKf(t, closeErr, "close, the ordinary mode")
			if err != nil || string(v.Bytes) != "pw" {
				t.Fatalf("the ordinary mode (the control): %q, %v", v.Bytes, err)
			}
			continue
		}
		var pe *provider.Error
		if !errors.As(err, &pe) || pe.Code != c.code || errors.Is(err, provider.ErrContractViolation) != c.violation {
			t.Errorf("mode %q: %v; want code %s, violation %v", c.mode, err, c.code, c.violation)
		}
	}
	// The control of the leftover check: a state holder for each session,
	// and an answer holder for each of its two operations (the secret and
	// the close), did exist.
	if state, answer, _ := watch.counts(ctx, owner); state != len(cases) || answer != 2*len(cases) {
		t.Fatalf("holders created: %d of state, %d of answers; want %d and %d", state, answer, len(cases), 2*len(cases))
	}
}

// heldProviderVar names the spec of a child role: an Orker in this test
// binary that logs in to a provider image and is mid-operation when the test
// SIGKILLs it, so no Close and no undo of the operation runs.
const heldProviderVar = "ORK_TEST_HELD_PROVIDER"

// heldProviderSpec is what the child is given.
type heldProviderSpec struct {
	OrkerID  string `json:"orker_id"`
	WorkRoot string `json:"work_root"`
	Storage  string `json:"storage"`
	Uses     string `json:"uses"`
}

// runHeldProvider is the child: it declares the fixture in its hanging mode,
// its operation bound at the most the bind admits (four call timeouts: 2m),
// logs in (a state volume and its holder) and asks a secret it never
// answers (an answer volume, its holder and the operation's container),
// and waits there to be killed.
func runHeldProvider(path string) int {
	fail := func(what string, err error) int {
		fmt.Fprintf(os.Stderr, "held provider: %s: %v\n", what, err)
		return 1
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return fail("read the spec", err)
	}
	var spec heldProviderSpec
	if err := json.Unmarshal(body, &spec); err != nil {
		return fail("decode the spec", err)
	}
	ip, err := parseFixture(heldProviderDoc(spec.Uses))
	if err != nil {
		return fail("declare the fixture", err)
	}
	host := orker.NewImageProviderHostAt(orker.NewDockerRuntime(), spec.OrkerID, spec.WorkRoot, spec.Storage)
	if err := host.BindProviders(ip); err != nil {
		return fail("bind", err)
	}
	ctx := context.Background()
	who := provider.Attempt{Namespace: "payments", RunID: "ork-01jccrash", TaskID: "t", Attempt: 1}
	s, err := ip.Login(image.WithAttempt(ctx, (&traceLog{}).attempt()), "app", who, fixtureToken("app"))
	if err != nil {
		return fail("log in", err)
	}
	ref, err := ip.Parse(provider.Ref{Kind: provider.KindSecret, Locator: "db"})
	if err != nil {
		return fail("parse", err)
	}
	_, err = s.Secret(ctx, ref)
	return fail("the hanging secret returned before the kill", err)
}

// held lists, by kind, the holders running for owner (by the volume each
// holds) and the volumes carrying its label.
func held(ctx context.Context, t *testing.T, owner string) (stateHolders, answerHolders, others, volumes int) {
	t.Helper()
	cli := containerCLI(t)
	out, err := exec.CommandContext(ctx, cli, "ps", "--filter", "label=ork.orker="+owner,
		"--format", `{{.Label "`+orker.StateHolderLabel+`"}}|`).CombinedOutput()
	must.OKf(t, err, "the runtime's containers: %s", out)
	for _, line := range strings.Fields(string(out)) {
		switch v := strings.TrimSuffix(line, "|"); {
		case strings.HasPrefix(v, "ork-state-"):
			stateHolders++
		case strings.HasPrefix(v, "ork-answer-"):
			answerHolders++
		default:
			others++
		}
	}
	out, err = exec.CommandContext(ctx, cli, "volume", "ls", "-q", "--filter", "label=ork.orker="+owner).CombinedOutput()
	must.OKf(t, err, "the runtime's volumes: %s", out)
	return stateHolders, answerHolders, others, len(strings.Fields(string(out)))
}

// TestIntegration_ProviderImage_AKilledOrkersHelpersGoAtItsNextBoot is
// AGENTS.md §11's "no helper container outlives its Orker's next boot" on a
// real runtime: an Orker killed (SIGKILL: no Close, no undo) while logged in
// to a provider image and mid-operation leaves its state volume and holder,
// the operation's answer volume and holder and its container; the next boot
// of an Orker with the same id removes them all. (control: each of them was
// running, and still there after the kill, before that boot.)
func TestIntegration_ProviderImage_AKilledOrkersHelpersGoAtItsNextBoot(t *testing.T) {
	requireDocker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	owner := proof.OrkerID("pvdcrash")
	uses := providerFixture(ctx, t, owner)
	rt := orker.NewDockerRuntime()
	_, err := rt.Pull(ctx, orker.BindProbeImage)
	must.OKf(t, err, "pull %s", orker.BindProbeImage)
	workRoot := removalWorkRoot(t, "pvdcrash")
	body, err := stablejson.Marshal(heldProviderSpec{OrkerID: owner, WorkRoot: workRoot, Storage: t.TempDir(), Uses: uses})
	must.OK(t, err)
	specPath := filepath.Join(t.TempDir(), "held-provider.json")
	must.OK(t, os.WriteFile(specPath, body, 0o600))
	exe, err := os.Executable()
	must.OK(t, err)
	cmd := exec.Command(exe)
	cmd.Env = append(os.Environ(), heldProviderVar+"="+specPath)
	output := &boundedOutput{}
	cmd.Stdout, cmd.Stderr = output, output
	must.OKf(t, cmd.Start(), "start the Orker")
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	var once sync.Once
	kill := func() {
		once.Do(func() {
			_ = cmd.Process.Signal(syscall.SIGKILL)
			<-exited
		})
	}
	t.Cleanup(kill)
	// Whatever the test leaves, a later run's boot would not reap: it is
	// removed by hand only once the test has judged.
	t.Cleanup(func() {
		for _, what := range leftBehind(context.WithoutCancel(ctx), t, owner) {
			kind, id, _ := strings.Cut(what, " ")
			switch kind {
			case "ps":
				_ = exec.Command(containerCLI(t), "rm", "-f", id).Run()
			case "volume":
				_ = exec.Command(containerCLI(t), "volume", "rm", id).Run()
			}
		}
	})

	// The control: the login's holder, the operation's holder and its
	// container all run, and two volumes carry the Orker's label.
	wait, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	for {
		s, a, o, v := held(wait, t, owner)
		if s == 1 && a == 1 && o >= 1 && v == 2 {
			break
		}
		select {
		case <-exited:
			t.Fatalf("the Orker exited before its operation was in flight: %s", output.String())
		case <-wait.Done():
			t.Fatalf("the operation was never in flight (%d state holders, %d answer holders, %d others, %d volumes): %s", s, a, o, v, output.String())
		case <-time.After(100 * time.Millisecond):
		}
	}
	kill()
	if left := leftBehind(ctx, t, owner); len(left) < 5 {
		t.Fatalf("the kill left %v; want both holders, the operation's container and both volumes", left)
	}

	_, logged := bootLogged(ctx, t, owner, workRoot)
	if left := leftBehind(ctx, t, owner); len(left) != 0 {
		t.Fatalf("the killed Orker's helpers survived the next boot: %v\n%s", left, logged)
	}
}
