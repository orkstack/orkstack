package orker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/image"
)

// imageRecorder is a runtime for one provider operation's own logic: what
// it makes, in what order, and that all of it goes on every path. It is no
// stand-in for a container: the Bash fixture under the real runtime is
// (TestIntegration_ProviderImage_*). The answer volume is a directory of
// the test's, which Start fills as the container would.
type imageRecorder struct {
	reapRecorder
	mu        sync.Mutex
	made      map[string]bool // volumes, containers and networks that exist
	ops       []string
	answerDir string
	// script is what the operation's container does when it starts.
	script     func(dir string)
	exitCode   int32
	hang       bool
	released   chan struct{}
	failCreate string // "volume", "holder" or "container"
	failStart  bool
	waitErr    bool
	// stdout is what the operation's container prints.
	stdout string
}

func newImageRecorder(t *testing.T) *imageRecorder {
	return &imageRecorder{made: map[string]bool{}, answerDir: t.TempDir(), released: make(chan struct{})}
}

func (r *imageRecorder) note(op string) { r.mu.Lock(); r.ops = append(r.ops, op); r.mu.Unlock() }

func (r *imageRecorder) CreateStateVolume(_ context.Context, name string, _ StateVolumeSpec, _ map[string]string) error {
	if r.failCreate == "volume" && strings.HasPrefix(name, "ork-answer-") {
		return errors.New("no tmpfs for you")
	}
	r.mu.Lock()
	r.made[name] = true
	r.mu.Unlock()
	return nil
}

func (r *imageRecorder) RemoveStateVolume(_ context.Context, name string) error {
	r.mu.Lock()
	delete(r.made, name)
	r.mu.Unlock()
	return nil
}

func (r *imageRecorder) Create(_ context.Context, spec ContainerSpec) (ContainerID, error) {
	holder := spec.Labels[StateHolderLabel] != ""
	if (holder && r.failCreate == "holder") || (!holder && r.failCreate == "container") {
		return "", errors.New("engine said no")
	}
	id := "holder-" + spec.Labels[StateHolderLabel]
	if !holder {
		id = "op"
	}
	r.mu.Lock()
	r.made[id] = true
	r.mu.Unlock()
	return ContainerID(id), nil
}

func (r *imageRecorder) Start(_ context.Context, id ContainerID, stdout, _ io.Writer) error {
	if id == "op" {
		if r.failStart {
			return errors.New("engine said no")
		}
		_, _ = io.WriteString(stdout, r.stdout)
		if r.script != nil {
			r.script(r.answerDir)
		}
	}
	return nil
}

func (r *imageRecorder) Remove(_ context.Context, id ContainerID) error {
	r.mu.Lock()
	delete(r.made, string(id))
	r.mu.Unlock()
	return nil
}

func (r *imageRecorder) ContainerPid(context.Context, ContainerID) (int, error) { return 42, nil }
func (r *imageRecorder) Pull(context.Context, string) (PullInfo, error)         { return PullInfo{}, nil }
func (r *imageRecorder) ImageLabel(context.Context, string, string) (string, bool, error) {
	return "", false, nil
}
func (r *imageRecorder) ImageRunsAsRoot(context.Context, string) (bool, error) { return false, nil }

func (r *imageRecorder) Wait(_ context.Context, _ ContainerID) (ExitStatus, error) {
	if r.waitErr {
		return ExitStatus{}, errors.New("the runtime did not answer")
	}
	if r.hang {
		<-r.released
		return ExitStatus{Code: 143}, nil
	}
	return ExitStatus{Code: r.exitCode}, nil
}

func (r *imageRecorder) Signal(_ context.Context, _ ContainerID, sig Signal) error {
	r.note(fmt.Sprint("signal ", sig))
	if r.hang {
		r.mu.Lock()
		select {
		case <-r.released:
		default:
			close(r.released)
		}
		r.mu.Unlock()
	}
	return nil
}

func (r *imageRecorder) CreateServiceNetwork(context.Context, string, map[string]string) (string, error) {
	r.mu.Lock()
	r.made["network"] = true
	r.mu.Unlock()
	return strings.Repeat("a", 64), nil
}

func (r *imageRecorder) RemoveServiceNetwork(context.Context, string) error {
	r.mu.Lock()
	delete(r.made, "network")
	r.mu.Unlock()
	return nil
}

// left is what still exists, the session's state volume aside.
func (r *imageRecorder) left(state string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for k := range r.made {
		if k != state {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func answerWrites(result string, files map[string]string) func(string) {
	return func(dir string) {
		lane := filepath.Join(dir, "lanes", "0")
		_ = os.MkdirAll(lane, 0o755)
		for name, body := range files {
			_ = os.WriteFile(filepath.Join(lane, name), []byte(body), 0o644)
		}
		if result != "" {
			_ = os.WriteFile(filepath.Join(lane, "result.json"), []byte(result), 0o644)
		}
	}
}

func testImageProvider(t *testing.T, network string, timeout time.Duration) *image.Provider {
	t.Helper()
	set, err := provider.ParseWith([]byte("providers:\n  gcp:\n    type: image\n    uses: r.example/p@sha256:"+strings.Repeat("ab", 32)+
		"\n    audience: aud\n    network: "+network+"\n    timeout: "+timeout.String()+"\n"), map[string]provider.Type{"image": image.Type{}})
	if err != nil {
		t.Fatal(err)
	}
	p, _ := set.ByName("gcp")
	return p.(*image.Provider)
}

func runnerFor(t *testing.T, rt *imageRecorder) *imageRunner {
	t.Helper()
	a := NewActivitiesWithOptions(nil, Options{Runtime: rt, WorkRoot: t.TempDir(), OrkerID: "orker-7"})
	a.services.setStorage(t.TempDir())
	a.services.setAnswerFS(true)
	a.services.setProbe(servicehost.ProbeResult{Ran: true, Fitness: servicehost.Fitness{Fit: true}}, time.Now())
	r := newImageRunner(a, "prod-eu")
	r.open = func(context.Context, stateRuntime, ContainerID) (*servicehost.AnswerDir, error) {
		return servicehost.OpenAnswerDir(rt.answerDir)
	}
	return r
}

// operationDirs are the operations' workspaces in the Orker's own memory
// directory, beside its own marker files.
func operationDirs(t *testing.T, r *imageRunner) []string {
	t.Helper()
	own := filepath.Join(r.a.services.storageDir(), r.a.dispatcher.OrkerID)
	entries, _ := os.ReadDir(own)
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "provider-") {
			out = append(out, filepath.Join(own, e.Name()))
		}
	}
	return out
}

func testOperation(p *image.Provider) image.Operation {
	return image.Operation{Provider: p, State: "ork-state-session",
		Context: image.ContextValues{Namespace: "payments", RunID: "ork-1", Task: "upload", Attempt: 1, Operation: 1,
			Limits: image.ContextLimits{StopSeconds: image.StopSeconds, OperationSeconds: 1}},
		Token: image.Sensitive("token"), Grant: []byte(`{"principal":"p"}`), Request: []byte(`{"op":"secret"}`)}
}

// TestImageRunner_EveryPathLeavesNothing: an operation's answer holder and
// volume, its network and its container are removed whatever the operation
// came to: an answer, none, a failure, a hang stopped at its timeout, a
// cancel, and each step that could not be made, which names that step and
// is never an image's ending (D1a).
func TestImageRunner_EveryPathLeavesNothing(t *testing.T) {
	ok := answerWrites(`{"schemaVersion":1,"seq":1,"ok":true,"files":[{"name":"value"}]}`, map[string]string{"file-01": "s"})
	cases := []struct {
		name   string
		setup  func(*imageRecorder)
		cancel bool
		// reason is the Exit's reason; code the step failure's code.
		reason, code string
	}{
		{name: "an answer", setup: func(r *imageRecorder) { r.script = ok }},
		{name: "no answer", setup: func(*imageRecorder) {}, reason: "SERVICE_EXITED"},
		{name: "a failure", setup: func(r *imageRecorder) { r.exitCode = 3 }, reason: "SERVICE_FAILED"},
		{name: "a cancel", setup: func(r *imageRecorder) { r.hang = true }, cancel: true, reason: "OPERATION_CANCELED"},
		{name: "a wait the runtime cannot answer", setup: func(r *imageRecorder) { r.waitErr = true }, code: "CONTAINER_UNWATCHED"},
		{name: "no answer volume", setup: func(r *imageRecorder) { r.failCreate = "volume" }, code: "ANSWER_HOLDER_UNMADE"},
		{name: "no answer holder", setup: func(r *imageRecorder) { r.failCreate = "holder" }, code: "ANSWER_HOLDER_UNMADE"},
		{name: "no container", setup: func(r *imageRecorder) { r.failCreate = "container" }, code: "CONTAINER_UNMADE"},
		{name: "no start", setup: func(r *imageRecorder) { r.failStart = true }, code: "CONTAINER_UNSTARTED"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rt := newImageRecorder(t)
			c.setup(rt)
			r := runnerFor(t, rt)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if c.cancel {
				cancel()
			}
			var answered bool
			exit, err := r.Run(ctx, testOperation(testImageProvider(t, "default", 10*time.Minute)), func(a image.Answer) error {
				_, rerr := a.Read("result.json", image.MaxResultBytes)
				answered = rerr == nil
				return rerr
			})
			switch {
			case c.code != "":
				var pe *provider.Error
				if !errors.As(err, &pe) || pe.Code != c.code || pe.Class != provider.Unavailable {
					t.Fatalf("Run = %+v, %v; want the step %s", exit, err, c.code)
				}
			case err != nil:
				t.Fatalf("Run = %v", err)
			case exit.Reason != c.reason:
				t.Fatalf("exit %+v; want %q", exit, c.reason)
			}
			if c.name == "an answer" && !answered {
				t.Fatal("the answer was not read through the handle kept")
			}
			if left := rt.left("ork-state-session"); len(left) != 0 {
				t.Fatalf("left behind: %v", left)
			}
			if left := operationDirs(t, r); len(left) != 0 {
				t.Fatalf("the operation's files are left: %v", left)
			}
		})
	}
}

// TestImageRunner_AHangIsStoppedAtItsTimeout: past the provider's timeout
// the container is asked to stop, and nothing is left.
func TestImageRunner_AHangIsStoppedAtItsTimeout(t *testing.T) {
	rt := newImageRecorder(t)
	rt.hang = true
	r := runnerFor(t, rt)
	start := time.Now()
	exit, err := r.Run(context.Background(), testOperation(testImageProvider(t, "none", time.Second)), func(image.Answer) error { return image.ErrNoFile })
	if err != nil || exit.Reason != "SERVICE_UNRESPONSIVE" || !slices.Contains(rt.ops, fmt.Sprint("signal ", SIGTERM)) {
		t.Fatalf("Run = %+v, %v, ops %v", exit, err, rt.ops)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("a 1s timeout took %s", took)
	}
	if left := rt.left("ork-state-session"); len(left) != 0 {
		t.Fatalf("left behind: %v (network none makes no network)", left)
	}
}

// TestImageRunner_TheOperationsFiles: service.json is the provider
// profile's, config.json the provider's with:, and the lane's first step is
// the token, the grant and request.json.
func TestImageRunner_TheOperationsFiles(t *testing.T) {
	rt := newImageRecorder(t)
	r := runnerFor(t, rt)
	var seen map[string]string
	rt.script = func(string) {
		dirs := operationDirs(t, r)
		if len(dirs) != 1 {
			return
		}
		root := dirs[0]
		seen = map[string]string{}
		for _, rel := range []string{"input/service.json", "input/config.json", "ask/lanes/0/token", "ask/lanes/0/grant.json", "ask/lanes/0/request.json"} {
			b, _ := os.ReadFile(filepath.Join(root, rel))
			seen[rel] = string(b)
		}
	}
	if _, err := r.Run(context.Background(), testOperation(testImageProvider(t, "none", 10*time.Minute)), func(image.Answer) error { return image.ErrNoFile }); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(seen["input/service.json"], `"profile":{"name":"provider","version":1}`) ||
		!strings.Contains(seen["input/service.json"], `"deployment":"prod-eu"`) || seen["input/config.json"] != "{}" ||
		seen["ask/lanes/0/token"] != "token" || seen["ask/lanes/0/request.json"] != `{"op":"secret"}` {
		t.Fatalf("files %v", seen)
	}
}

// TestDescribe_ImageProviders: an Orker that declares a provider image says
// so on DescribeOrker: its digest and the provider profile's versions, and
// the provider profile among the services it hosts.
func TestDescribe_ImageProviders(t *testing.T) {
	rt := newImageRecorder(t)
	a := NewActivitiesWithOptions(nil, Options{Runtime: rt, WorkRoot: t.TempDir(), OrkerID: "orker-7"})
	set, err := provider.ParseWith([]byte("providers:\n  gcp:\n    type: image\n    uses: r.example/p@sha256:"+strings.Repeat("ab", 32)+"\n    audience: aud\n"),
		map[string]provider.Type{"image": image.Type{}})
	if err != nil {
		t.Fatal(err)
	}
	a.dispatcher.SetProviders(set, 4, 15*time.Second)
	if !a.hostsServices() {
		t.Fatal("an Orker with a provider image hosts no service")
	}
	infos := a.dispatcher.describeProviders()
	if len(infos) != 1 || infos[0].GetImageDigest() == "" || !slices.Equal(infos[0].GetContracts(), []int32{1}) {
		t.Fatalf("providers %v", infos)
	}
	profiles := a.hostedProfiles()
	if len(profiles) != 1 || profiles[0].GetName() != "provider" {
		t.Fatalf("profiles %v", profiles)
	}
	if err := a.BindImageProviders(""); err == nil {
		t.Fatal("bound with no deployment name")
	}
	if err := a.BindImageProviders("prod-eu"); err != nil {
		t.Fatal(err)
	}
}

// TestImageRunner_AWaitErrorKillsTheContainer: a wait the runtime could
// not answer leaves no container running: it is killed before Run returns.
func TestImageRunner_AWaitErrorKillsTheContainer(t *testing.T) {
	rt := newImageRecorder(t)
	rt.waitErr = true
	r := runnerFor(t, rt)
	if _, err := r.Run(context.Background(), testOperation(testImageProvider(t, "none", 10*time.Minute)), func(image.Answer) error { return image.ErrNoFile }); err == nil {
		t.Fatal("a wait the runtime could not answer passed")
	}
	if !slices.Contains(rt.ops, fmt.Sprint("signal ", SIGKILL)) {
		t.Fatalf("ops %v; want the container killed", rt.ops)
	}
}

// TestImageRunner_AnAnswerBeforeTheTimeoutStands: an image that wrote its
// answer and then did not exit is stopped at its timeout, and its answer is
// still its answer.
func TestImageRunner_AnAnswerBeforeTheTimeoutStands(t *testing.T) {
	rt := newImageRecorder(t)
	rt.hang = true
	rt.script = answerWrites(`{"schemaVersion":1,"seq":1,"ok":true}`, nil)
	r := runnerFor(t, rt)
	exit, err := r.Run(context.Background(), testOperation(testImageProvider(t, "none", time.Second)), func(a image.Answer) error {
		_, rerr := a.Read("result.json", image.MaxResultBytes)
		return rerr
	})
	if err != nil || exit.Reason != "" {
		t.Fatalf("Run = %+v, %v; want the answer honoured", exit, err)
	}
}

// TestImageRunner_AnUnfitHostRunsNothing: a host that became unfit after a
// login starts no further container: the gate is asked at every operation.
func TestImageRunner_AnUnfitHostRunsNothing(t *testing.T) {
	rt := newImageRecorder(t)
	r := runnerFor(t, rt)
	r.a.services.setAnswerFS(false)
	_, err := r.Run(context.Background(), testOperation(testImageProvider(t, "none", 10*time.Minute)), func(image.Answer) error { return image.ErrNoFile })
	var pe *provider.Error
	if !errors.As(err, &pe) || pe.Code != "SERVICE_HOST_UNFIT" {
		t.Fatalf("Run = %v; want SERVICE_HOST_UNFIT", err)
	}
	if len(rt.left("")) != 0 || slices.Contains(rt.ops, "op") {
		t.Fatalf("an unfit host made %v", rt.left(""))
	}
}

// TestImageRunner_TheTokenNeverReachesTheOperatorLog: a helper that prints
// its token, as `set -x` would, has it masked in what the Orker logs, which
// the attempt's own masker does not hold; with no masker nothing is shown.
func TestImageRunner_TheTokenNeverReachesTheOperatorLog(t *testing.T) {
	rt := newImageRecorder(t)
	rt.stdout = "+ curl -H 'Authorization: Bearer token'\n"
	r := runnerFor(t, rt)
	var seen []string
	r.logs = func(stdout, stderr string) { seen = append(seen, stdout, stderr) }
	op := testOperation(testImageProvider(t, "none", 10*time.Minute))
	op.Mask = func(s string) string { return s }
	if _, err := r.Run(context.Background(), op, func(image.Answer) error { return image.ErrNoFile }); err != nil {
		t.Fatal(err)
	}
	if joined := strings.Join(seen, ""); strings.Contains(joined, "Bearer token") || !strings.Contains(joined, "Bearer ***") {
		t.Fatalf("logged %q", joined)
	}
	seen = nil
	op.Mask = nil
	if _, err := r.Run(context.Background(), op, func(image.Answer) error { return image.ErrNoFile }); err != nil {
		t.Fatal(err)
	}
	if joined := strings.Join(seen, ""); strings.Contains(joined, "curl") {
		t.Fatalf("with no masker it logged %q", joined)
	}
}
