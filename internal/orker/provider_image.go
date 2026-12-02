package orker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/image"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// A provider image (docs/PROVIDER_CONTRACT.md) runs here: one container an
// operation, in the service sandbox, on a network of its own, with the
// session's state mount (provider_state.go) and an answer mount of its own
// held by a holder and read through the holder's root (D1a).

// hostsImageProviders reports whether this Orker declares a provider image.
func (a *Activities) hostsImageProviders() bool {
	for _, name := range a.dispatcher.providers.Names() {
		if p, _ := a.dispatcher.providers.ByName(name); p != nil && p.Type() == "image" {
			return true
		}
	}
	return false
}

// hostsServices reports whether this Orker hosts any service: an event
// source's instance or a provider image's operation. Each needs the bounded
// filesystems, the memory directory and the reach probe (14 §9).
func (a *Activities) hostsServices() bool {
	return a.sourceHost.HostsSources() || a.hostsImageProviders()
}

// BindImageProviders gives each provider image this Orker declares its
// runner, after boot, in the deployment named deployment (service.json's
// "deployment"). A timeout over four call timeouts refuses the boot.
func (a *Activities) BindImageProviders(deployment string) error {
	d := a.dispatcher
	r := newImageRunner(a, deployment)
	for _, name := range d.providers.Names() {
		p, _ := d.providers.ByName(name)
		ip, ok := p.(*image.Provider)
		if !ok {
			continue
		}
		if deployment == "" {
			return fmt.Errorf("provider %s: a provider image's context names its deployment, and this Orker has no deployment name", name)
		}
		if err := ip.Bind(r, d.providerCallTimeout); err != nil {
			return err
		}
		if ip.Unbounded() {
			d.logger().Warn("a provider image's credentials may never expire (max_lifetime: unbounded)", "provider", name, "image", ip.Image())
		}
	}
	return nil
}

// imageRuntime is what a provider image's operation asks of the runtime.
type imageRuntime interface {
	stateRuntime
	Pull(ctx context.Context, pinned string) (PullInfo, error)
	ImageLabel(ctx context.Context, ref, key string) (string, bool, error)
	ImageRunsAsRoot(ctx context.Context, ref string) (bool, error)
	Wait(ctx context.Context, id ContainerID) (ExitStatus, error)
	Signal(ctx context.Context, id ContainerID, sig Signal) error
	CreateServiceNetwork(ctx context.Context, name string, labels map[string]string) (string, error)
	RemoveServiceNetwork(ctx context.Context, id string) error
}

func newImageRunner(a *Activities, deployment string) *imageRunner {
	return &imageRunner{a: a, deployment: deployment, open: openThroughHolder, ifaces: map[string]image.Interface{}, root: map[string]bool{}}
}

// imageRunner is image.Runner on this Orker.
type imageRunner struct {
	a          *Activities
	deployment string
	// open opens an answer volume through its holder: openThroughHolder, or
	// a test's directory.
	open func(ctx context.Context, rt stateRuntime, holder ContainerID) (*servicehost.AnswerDir, error)

	// logs, when set, is handed each operation's captured output, for a
	// tool that checks it (orkctl service test); the Orker logs it only when
	// an operation fails (D6).
	logs func(stdout, stderr string)

	mu     sync.Mutex
	ifaces map[string]image.Interface
	root   map[string]bool
}

var _ image.Runner = (*imageRunner)(nil)

// stepFailure is a step of the Orker's own that could not be made: an
// infrastructure failure that names it (D1a), never an image's ending.
func stepFailure(code string, err error) error {
	// The Orker's own log is where an operator finds why: the error a run
	// is told names the step only. A step's error is the runtime's or the
	// filesystem's, about what the Orker made; no secret is in one, since
	// the token and every value reach the container only as files. A host
	// that hosts no provider image says so at every operation, so that is
	// said at debug.
	level := slog.LevelWarn
	if code == "NOT_HOSTED" {
		level = slog.LevelDebug
	}
	slog.Log(context.Background(), level, "a step of a provider image's operation failed", "step", code, "error", boundedText(err.Error(), 1024))
	return &provider.Error{Class: provider.Unavailable, Op: "operation", Code: code, Err: err}
}

// boundedText is s cut to at most n bytes, on a rune boundary.
func boundedText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "…"
}

// imageViolation is an image the Orker may not run under the provider
// profile: its labels or its interface.
func imageViolation(code string, err error) error {
	return &provider.Error{Class: provider.Unavailable, Op: "login", Code: code,
		Err: fmt.Errorf("%w: %w", provider.ErrContractViolation, err)}
}

func (r *imageRunner) runtime() (imageRuntime, error) {
	rt, ok := r.a.dispatcher.Runtime.(imageRuntime)
	if !ok {
		return nil, stepFailure("NOT_HOSTED", errors.New("this Orker's runtime runs no provider image"))
	}
	return rt, nil
}

// Interface reads the image's labels by digest, once, and what its
// interface declares. An Orker unfit to host services runs none.
func (r *imageRunner) Interface(ctx context.Context, p *image.Provider) (image.Interface, error) {
	if unfit := r.a.unfitForProviders(p.Network()); len(unfit) > 0 {
		return image.Interface{}, stepFailure(eventsources.ReasonServiceHostUnfit, fmt.Errorf("this Orker hosts no provider image: %v", unfit))
	}
	r.mu.Lock()
	iface, known := r.ifaces[p.Image()]
	r.mu.Unlock()
	if known {
		return iface, nil
	}
	rt, err := r.runtime()
	if err != nil {
		return image.Interface{}, err
	}
	if _, err := rt.Pull(ctx, p.Image()); err != nil {
		return image.Interface{}, stepFailure("IMAGE_UNPULLED", err)
	}
	labels := map[string]string{}
	for _, key := range []string{eventsources.ContractLabel, eventsources.ProfileLabel, eventsources.InterfaceLabel} {
		value, ok, err := rt.ImageLabel(ctx, p.Image(), key)
		if err != nil {
			return image.Interface{}, stepFailure("LABELS_UNREAD", err)
		}
		if ok {
			labels[key] = value
		}
	}
	v, err := eventsources.ReadProfileLabels(labels, eventsources.ProfileProvider)
	if err != nil {
		code := eventsources.ReasonServiceContractUnknown
		var e *eventsources.Error
		if errors.As(err, &e) {
			code = e.Reason
		}
		return image.Interface{}, imageViolation(code, err)
	}
	if !v.HasInterface {
		return image.Interface{}, imageViolation(eventsources.ReasonServiceContractViolation,
			errors.New("the image declares no interface, so it answers no operation"))
	}
	{
		decl, err := eventsources.ParseServiceInterfaceLabel(v.Interface)
		if err == nil && decl.GetProfile() != eventsources.ProfileProvider {
			err = fmt.Errorf("the interface's profile is %q", decl.GetProfile())
		}
		if err != nil {
			return image.Interface{}, imageViolation(eventsources.ReasonServiceContractViolation, fmt.Errorf("its interface: %v", err))
		}
		d := decl.GetProvider()
		iface = image.Interface{Secrets: d.GetSecrets(), Credentials: d.GetCredentials(), Ciphertext: d.GetCiphertext(),
			Renew: d.GetRenew(), Close: d.GetClose(), Idempotent: d.GetIdempotent(), Params: d.GetParams()}
	}
	asRoot, err := rt.ImageRunsAsRoot(ctx, p.Image())
	r.mu.Lock()
	r.ifaces[p.Image()] = iface
	if err == nil {
		r.root[p.Image()] = asRoot
	}
	r.mu.Unlock()
	if err != nil {
		// It names an end a root image comes to, and decides nothing; it is
		// read again at the next login rather than kept as false.
		r.a.dispatcher.logger().Warn("whether a provider image declares root could not be read", "image", p.Image(), "error", err)
		r.mu.Lock()
		delete(r.ifaces, p.Image())
		r.mu.Unlock()
	}
	return iface, nil
}

// unfitForProviders is why this Orker may not run a provider image on
// network: the conditions of 14 §9 that are not an event source's own. The
// reach probe's answer is asked only of an image with a network.
func (a *Activities) unfitForProviders(network string) (unfit []string) {
	a.services.mu.Lock()
	answerFS := a.services.answerFS
	a.services.mu.Unlock()
	if !answerFS {
		unfit = append(unfit, unfitNoAnswerFS)
	}
	if a.services.storageDir() == "" {
		unfit = append(unfit, unfitNoStorage)
	}
	if reach := a.services.reachVerdict(time.Now()); network != image.NetworkNone && !reach.MayHost {
		unfit = append(unfit, reach.Reasons...)
	}
	if a.cordon != nil && a.cordon.ServiceStuck() != nil {
		unfit = append(unfit, unfitStuck)
	}
	return unfit
}

// providerLabels are an operation's containers' labels: an attempt's, so
// the boot reap and the container count find them.
func providerLabels(orkerID, provider string, c image.ContextValues) map[string]string {
	return map[string]string{"ork.orker": orkerID, "ork.run": c.RunID, "ork.task": c.Task,
		"ork.attempt": strconv.Itoa(c.Attempt), "ork.provider": provider}
}

// OpenState makes a session's state mount (D1).
func (r *imageRunner) OpenState(ctx context.Context, p *image.Provider, who provider.Attempt) (image.State, error) {
	rt, err := r.runtime()
	if err != nil {
		return nil, err
	}
	d := r.a.dispatcher
	labels := providerLabels(d.OrkerID, p.Name(), image.ContextValues{RunID: who.RunID, Task: who.TaskID, Attempt: who.Attempt})
	m, err := openStateMount(ctx, rt, stateOpen{OrkerID: d.OrkerID, Bytes: image.MaxStateBytes, Labels: labels, Owe: d.oweRemoval})
	if err != nil {
		return nil, stepFailure("STATE_UNMADE", err)
	}
	return m, nil
}

// oweRemoval hands a container that could not be removed, or whose create
// went unanswered, to the removals this Orker retries.
func (d *OCIDispatcher) oweRemoval(ctx context.Context, id ContainerID, err error) {
	d.removeFailedCreate(ctx, id, err)
}

// Run runs one operation (D1a): its files, a fresh answer mount opened
// through its holder, its own network where it has one, its container to
// its end within the provider's timeout, and the answer read through the
// handle kept. Everything it made is removed on every path; what cannot be
// is owed or left to the boot reap, and logged.
func (r *imageRunner) Run(ctx context.Context, op image.Operation, read func(image.Answer) error) (image.Exit, error) {
	rt, err := r.runtime()
	if err != nil {
		return image.Exit{}, err
	}
	d, p := r.a.dispatcher, op.Provider
	// Checked again at every operation, not only at login: a host that has
	// become unfit since runs no further container holding a token.
	if unfit := r.a.unfitForProviders(p.Network()); len(unfit) > 0 {
		return image.Exit{}, stepFailure(eventsources.ReasonServiceHostUnfit, fmt.Errorf("this Orker hosts no provider image now: %v", unfit))
	}
	labels := providerLabels(d.OrkerID, p.Name(), op.Context)
	var undo []func(context.Context) error
	defer func() {
		for i := len(undo) - 1; i >= 0; i-- {
			// Each step has its own bound: one that hangs leaves the rest
			// their time.
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout)
			if uerr := undo[i](cleanup); uerr != nil {
				d.logger().Warn("what a provider image's operation made could not be removed; its removal is retried or left to the boot reap",
					"provider", p.Name(), "error", uerr)
			}
			cancel()
		}
	}()

	ws, err := r.workspace(op)
	if err != nil {
		return image.Exit{}, stepFailure("WORKSPACE_UNMADE", err)
	}
	undo = append(undo, func(context.Context) error { return removeSealedTree(ws.root) })

	answer, err := openStateMount(ctx, rt, stateOpen{Kind: "answer", Inodes: image.AnswerInodes, OrkerID: d.OrkerID,
		Bytes: image.AnswerBytes, Labels: labels, Owe: d.oweRemoval})
	if err != nil {
		return image.Exit{}, stepFailure("ANSWER_HOLDER_UNMADE", err)
	}
	undo = append(undo, answer.Close)
	dir, err := r.open(ctx, rt, answer.Holder())
	if err != nil {
		return image.Exit{}, stepFailure("ANSWER_UNOPENED", err)
	}
	undo = append(undo, func(context.Context) error { return dir.Close() })

	network, netID := NetworkNone, ""
	if p.Network() == image.NetworkDefault {
		if netID, err = rt.CreateServiceNetwork(ctx, "ork-pvd-"+randomSuffix(), labels); err != nil {
			return image.Exit{}, stepFailure("NETWORK_UNMADE", err)
		}
		network = NetworkService
		undo = append(undo, func(c context.Context) error { return rt.RemoveServiceNetwork(c, netID) })
	}
	if _, err := rt.Pull(ctx, p.Image()); err != nil {
		return image.Exit{}, stepFailure("IMAGE_UNPULLED", err)
	}
	cpu, memory := p.Resources()
	spec := ContainerSpec{
		Image: p.Image(), WorkDir: "/", Network: network, ServiceNetworkID: netID,
		Mounts: ws.mounts(),
		Volumes: []StateVolumeMount{{Name: op.State, Destination: servicehost.PathState},
			{Name: answer.Volume(), Destination: servicehost.PathAnswer}},
		TmpfsPath: ContainerScratchTmp, TmpfsBytes: d.Policy.TmpfsBytes,
		NoSwap: true, NoCoreDumps: true, RunAsOrker: true,
		CPUs: cpu, Memory: memory, PidsLimit: d.Policy.PidsLimit, Labels: labels,
		ReadOnlyRootfs: true, DropAllCapabilities: true, NoNewPrivileges: true, SeccompProfile: SeccompBuiltin, Init: true,
		StopTimeoutSeconds: image.StopSeconds,
	}
	id, err := rt.Create(ctx, spec)
	if err != nil {
		if id != "" {
			d.oweRemoval(ctx, id, err)
		}
		return image.Exit{}, stepFailure("CONTAINER_UNMADE", err)
	}
	undo = append(undo, func(c context.Context) error {
		if rerr := rt.Remove(c, id); rerr != nil {
			d.oweRemoval(c, id, rerr)
			return rerr
		}
		return nil
	})
	stdout, stderr := &tailBuffer{limit: helperLogTail}, &tailBuffer{limit: helperLogTail}
	if err := rt.Start(ctx, id, stdout, stderr); err != nil {
		return image.Exit{}, stepFailure("CONTAINER_UNSTARTED", err)
	}
	status, stop, err := awaitOperation(ctx, rt, id, p.Timeout(), d.logger())
	if err != nil {
		return image.Exit{}, stepFailure("CONTAINER_UNWATCHED", err)
	}
	// Only a missing result.json is no answer; anything else read() met was
	// an answer it found wrong, which it has recorded.
	answered := !errors.Is(read(answerDir{dir}), image.ErrNoFile)
	logs := operatorLogs(op)
	if r.logs != nil {
		r.logs(logs(stdout.String()), logs(stderr.String()))
	}
	r.mu.Lock()
	asRoot := r.root[p.Image()]
	r.mu.Unlock()
	ending := servicehost.Meaning(servicehost.Exit{PerOperation: true, Answered: answered, Code: int(status.Code), AskedToStop: stop != stopNone,
		OOMKilled: status.OOMKilled, OOMUnknown: status.OOMUnknown, StoppedByRuntime: status.StoppedFromOutside, ImageUserRoot: asRoot})
	reason := ending.Reason
	switch {
	case answered:
		// An answer written before the stop is the image's answer.
	case stop == stopTimeout:
		reason, ending.Detail = eventsources.ReasonServiceUnresponsive, fmt.Sprintf("no answer within %s; stopped", p.Timeout())
	case stop == stopCanceled:
		reason, ending.Detail = codeCanceled, "the operation was cancelled before it answered; stopped: "+context.Cause(ctx).Error()
	}
	if reason != "" {
		// D6: the operator's log, never the task's, masked by the attempt's
		// own values and the exchange's own token and ciphertext.
		d.logger().Warn("a provider image's operation ended without an answer", "provider", p.Name(), "image", p.Image(),
			"reason", reason, "stdout", logs(stdout.String()), "stderr", logs(stderr.String()))
	}
	return image.Exit{Reason: reason, Detail: ending.Detail}, nil
}

// codeCanceled is an operation its attempt stopped waiting for: never the
// image's ending, and not one a repeat could change.
const codeCanceled = "OPERATION_CANCELED"

// operatorLogs masks a helper's output for the Orker's own log: the
// attempt's values, and the exchange's token and ciphertext, which the
// attempt's masker does not hold. With no masker nothing is shown.
func operatorLogs(op image.Operation) func(string) string {
	return func(s string) string {
		if op.Mask == nil {
			return "[withheld: no masker]"
		}
		for _, v := range [][]byte{op.Token, op.Ciphertext} {
			if len(v) > 0 {
				s = strings.ReplaceAll(s, string(v), "***")
			}
		}
		return op.Mask(s)
	}
}

// Why the Orker stopped an operation's container, if it did.
type stopCause int

const (
	stopNone stopCause = iota
	stopTimeout
	stopCanceled
)

// awaitOperation waits for an operation's container to end within
// timeout, and past it, or once ctx ends, stops it (14 §6.2: SIGTERM, the
// stop bound, SIGKILL). A wait the runtime could not answer kills the
// container before it returns, so none is left running.
func awaitOperation(ctx context.Context, rt imageRuntime, id ContainerID, timeout time.Duration, log *slog.Logger) (ExitStatus, stopCause, error) {
	type waited struct {
		status ExitStatus
		err    error
	}
	// The wait is bounded by what this function may take, and ended with it.
	waitCtx, cancelWait := context.WithTimeout(context.WithoutCancel(ctx), timeout+(image.StopSeconds+5)*time.Second+2*controlTimeout)
	defer cancelWait()
	done := make(chan waited, 1)
	go func() {
		s, err := rt.Wait(waitCtx, id)
		done <- waited{s, err}
	}()
	signal := func(c context.Context, sig Signal) {
		if err := rt.Signal(c, id, sig); err != nil {
			log.Warn("a provider image's container could not be signalled", "container", string(id), "signal", sig, "error", err)
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	cause := stopTimeout
	select {
	case w := <-done:
		if w.err != nil {
			kill, cancel := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout)
			signal(kill, SIGKILL)
			cancel()
		}
		return w.status, stopNone, w.err
	case <-timer.C:
	case <-ctx.Done():
		cause = stopCanceled
	}
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), (image.StopSeconds+5)*time.Second+controlTimeout)
	defer cancel()
	signal(stopCtx, SIGTERM)
	grace := time.NewTimer(image.StopSeconds * time.Second)
	defer grace.Stop()
	select {
	case w := <-done:
		return w.status, cause, w.err
	case <-grace.C:
	}
	signal(stopCtx, SIGKILL)
	select {
	case w := <-done:
		return w.status, cause, w.err
	case <-stopCtx.Done():
		return ExitStatus{}, cause, errors.New("the container could not be confirmed stopped")
	}
}

// openContainerAnswer is servicehost.OpenContainerAnswer (a test's, to
// refuse as a starting holder is refused).
var openContainerAnswer = servicehost.OpenContainerAnswer

// holderReadyWait bounds how long a holder's root is asked for again while
// the kernel refuses it, and holderReadyStep is the first pause between
// asks, doubling. The runtime answers a start before the holder's init has
// executed, and until it has, runc keeps the process undumpable, so the
// kernel refuses to open its root to anyone but root (seen on a loaded CI
// runner, never on a quiet host). A refusal for longer is the refusal.
var (
	holderReadyWait = 10 * time.Second
	holderReadyStep = 5 * time.Millisecond
)

// openStartedHolder opens the answer mount of the holder process pid, asking
// again while the kernel refuses it as one whose init is still starting.
func openStartedHolder(ctx context.Context, pid int) (*servicehost.AnswerDir, error) {
	deadline := time.Now().Add(holderReadyWait)
	step := holderReadyStep
	for {
		dir, err := openContainerAnswer(pid, holderMount)
		if err == nil || !errors.Is(err, fs.ErrPermission) || !time.Now().Add(step).Before(deadline) {
			return dir, err
		}
		t := time.NewTimer(step)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, errors.Join(err, ctx.Err())
		case <-t.C:
		}
		step = min(2*step, 250*time.Millisecond)
	}
}

// openThroughHolder opens an answer volume through its holder's root, by
// the holder's process handle, and proves the process is still the
// holder's (servicehost.OpenContainerAnswer).
func openThroughHolder(ctx context.Context, rt stateRuntime, holder ContainerID) (*servicehost.AnswerDir, error) {
	pid, err := rt.ContainerPid(ctx, holder)
	if err != nil {
		return nil, err
	}
	dir, err := openStartedHolder(ctx, pid)
	if err != nil {
		return nil, err
	}
	still, err := rt.ContainerPid(ctx, holder)
	if err != nil {
		_ = dir.Close()
		return nil, fmt.Errorf("the holder's process was %d and could not be asked again: %w", pid, err)
	}
	if still != pid {
		_ = dir.Close()
		return nil, fmt.Errorf("the holder's process was %d and is %d", pid, still)
	}
	return dir, nil
}

// answerDir is the operation's lane read through the handle kept (14 §4.3).
type answerDir struct{ dir *servicehost.AnswerDir }

func (a answerDir) Read(name string, limit int64) ([]byte, error) {
	b, err := a.dir.ReadStep("lanes/0/"+name, limit)
	if errors.Is(err, servicehost.ErrNotYet) {
		return nil, fmt.Errorf("%s: %w", name, image.ErrNoFile)
	}
	return b, err
}

// helperLogTail is how much of each of a helper's streams is kept (D6).
const helperLogTail = 64 << 10

// tailBuffer keeps the last limit bytes written to it.
type tailBuffer struct {
	mu    sync.Mutex
	limit int
	buf   []byte
}

var _ io.Writer = (*tailBuffer)(nil)

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - t.limit; over > 0 {
		t.buf = append(t.buf[:0], t.buf[over:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

func randomSuffix() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(b[:])
}

// providerWorkspace is one operation's files on the host, in this Orker's
// memory directory: input/ (service.json, config.json) and the lane's
// first step under ask/.
type providerWorkspace struct {
	root, input, ask string
}

func (w providerWorkspace) mounts() []Mount {
	return []Mount{{Source: w.input, Destination: "/orkstack/input", ReadOnly: true},
		{Source: w.ask, Destination: servicehost.PathAsk, ReadOnly: true}}
}

// workspace writes an operation's files: its context and configuration,
// then the lane's step, request.json last (its marker). What a failure
// made is removed.
func (r *imageRunner) workspace(op image.Operation) (_ providerWorkspace, err error) {
	d := r.a.dispatcher
	storage := r.a.services.storageDir()
	if storage == "" {
		return providerWorkspace{}, errors.New(unfitNoStorage)
	}
	d.identityDirMu.Lock()
	own, _, err := ensureOwnIdentityDir(storage, d.OrkerID, false)
	d.identityDirMu.Unlock()
	if err != nil {
		return providerWorkspace{}, err
	}
	w := providerWorkspace{root: filepath.Join(own, "provider-"+randomSuffix())}
	w.input, w.ask = filepath.Join(w.root, "input"), filepath.Join(w.root, "ask")
	if err := os.Mkdir(w.root, 0o700); err != nil {
		return providerWorkspace{}, err
	}
	defer func() {
		if err != nil {
			_ = removeSealedTree(w.root)
		}
	}()
	for _, dir := range []string{w.input, w.ask} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			return providerWorkspace{}, err
		}
	}
	p := op.Provider
	serviceJSON, err := servicehost.BuildOperationContext(servicehost.Operation{
		Contracts: servicehost.HostContracts, Profiles: []int32{1}, Profile: servicehost.ProfileProvider,
		Deployment: r.deployment, Namespace: op.Context.Namespace, Limits: op.Context.Limits, State: true,
		Provider: &servicehost.ContextProvider{Name: p.Name(), Audience: p.Audience(),
			Attempt: servicehost.ContextAttempt{RunID: op.Context.RunID, Task: op.Context.Task, Item: op.Context.Item, Attempt: op.Context.Attempt},
			Login:   servicehost.ContextLogin{Operation: op.Context.Operation, RetryOf: op.Context.RetryOf}},
	})
	if err != nil {
		return providerWorkspace{}, err
	}
	with := p.With()
	if with == nil {
		with = map[string]any{}
	}
	for _, f := range []struct {
		name string
		v    any
	}{{"service.json", serviceJSON}, {"config.json", with}} {
		body, err := stablejson.Marshal(f.v)
		if err != nil {
			return providerWorkspace{}, err
		}
		if err := os.WriteFile(filepath.Join(w.input, f.name), body, 0o644); err != nil {
			return providerWorkspace{}, err
		}
	}
	ask, err := servicehost.OpenAskDir(w.ask)
	if err != nil {
		return providerWorkspace{}, err
	}
	defer ask.Close()
	type step struct {
		name      string
		body      []byte
		sensitive bool
	}
	steps := []step{{"lanes/0/token", op.Token, true}, {"lanes/0/grant.json", op.Grant, false}}
	if len(op.Ciphertext) > 0 {
		steps = append(steps, step{"lanes/0/ciphertext", op.Ciphertext, true})
	}
	steps = append(steps, step{"lanes/0/request.json", op.Request, false})
	for _, s := range steps {
		write := ask.Write
		if s.sensitive {
			write = ask.WriteSensitive
		}
		if err := write(s.name, s.body); err != nil {
			return providerWorkspace{}, err
		}
	}
	return w, nil
}

// providerImageRef is a provider image as the run's image policy judges it.
func providerImageRef(uses string) (*orkstackv1.ImageRef, error) {
	ref, err := dsl.ParseReference(uses)
	if err != nil {
		return nil, err
	}
	return &orkstackv1.ImageRef{Reference: uses, Registry: ref.Registry, Repository: ref.Repository,
		IndexDigest: ref.Digest, Pinned: uses}, nil
}

// checkProviderImage judges a provider image against the policy the run
// pinned at submit, as its task's own image is (provider-contract.md D4).
func (d *OCIDispatcher) checkProviderImage(ctx context.Context, in *orkstackv1.ExecuteTaskInput, uses string) error {
	sel := in.GetImagePolicy()
	if sel == nil {
		return nil
	}
	img, err := providerImageRef(uses)
	if err != nil {
		return err
	}
	if refusal := task.CheckImage(sel, 0, in.GetTaskId(), img); refusal != nil {
		return refusal
	}
	if f := d.checkSignature(ctx, sel, "provider image "+uses, in.GetNamespace(), img); f != nil {
		return f
	}
	return nil
}
