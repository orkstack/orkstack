// This file and runtime_dialect.go are the runtime files: the ONLY places in
// the repository that may name a Docker or Podman concept. AGENTS.md §5
// requires the OCI runtime boundary to stay clean enough for a future
// containerd, Kubernetes Jobs, ECS or Nomad implementation, and the way that
// requirement is held is that every other file talks to ContainerRuntime and
// nothing else.
package orker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/orkstack/orkstack/internal/quantity"
)

// DockerBinVar names the environment variable that overrides the docker CLI to
// drive. An explicit path is used verbatim so a test can point the runtime at
// a stand-in.
const DockerBinVar = "ORK_DOCKER_BIN"

// PullTimeoutVar overrides how long an image pull may take.
const PullTimeoutVar = "ORK_DOCKER_PULL_TIMEOUT"

// BindProbeTimeoutVar overrides how long the boot bind probe may wait for the
// daemon to run its container, per attempt.
const BindProbeTimeoutVar = "ORK_DOCKER_BIND_PROBE_TIMEOUT"

const (
	// controlTimeout bounds the short bookkeeping commands — inspect, kill,
	// remove. They must NOT inherit the run's cancelled context or its
	// budget: cleaning up after a kill is exactly when the context is already
	// gone.
	controlTimeout = 30 * time.Second
	// pipeDrainDelay is how long a docker CLI's output may stay open after
	// the CLI exited, or after its deadline killed it, before the runner
	// stops reading (exec.Cmd.WaitDelay). It bounds a pipe a helper process
	// inherited, never the command itself. At 100 ms a loaded host's late
	// drain read as a failure of a CLI that had exited 0: a successful
	// `docker create` became RUNTIME_REFUSED.
	pipeDrainDelay = 5 * time.Second
	// removeKillTimeout bounds the kill Remove sends before it removes. It
	// is short because its answer decides nothing: a kill that does not
	// finish in time leaves the removal to stop the container, as it did
	// before the kill came first.
	removeKillTimeout = 5 * time.Second
	// DefaultPullTimeout bounds one image pull. Exported so
	// internal/config's Schema can bind ORK_DOCKER_PULL_TIMEOUT's
	// documented default to the same constant pullTimeout falls back to.
	DefaultPullTimeout = 5 * time.Minute
	// DefaultBindProbeTimeout bounds one attempt of the boot bind probe's
	// `docker run`. It is deliberately longer than controlTimeout: that is a
	// bound for bookkeeping, and a daemon under load has needed more than
	// 30 s to start even a container that exits at once (the shim connected
	// at 32 s). Exported for the same reason as DefaultPullTimeout.
	DefaultBindProbeTimeout = 2 * time.Minute
	// DefaultDockerBin is the CLI name resolved on PATH when neither Bin
	// nor ORK_DOCKER_BIN names one. Exported so internal/config's Schema
	// can bind ORK_DOCKER_BIN's documented default to the same constant
	// bin() falls back to.
	DefaultDockerBin = "docker"
)

// DockerRuntime drives a Docker-compatible CLI: the docker CLI, against Docker
// or against Podman's Docker-compatible socket, or the podman CLI. It is the
// one ContainerRuntime that ships. What differs between them is a dialect, a
// value of spellings (runtime_dialect.go), on two axes: the CLI's flag
// grammar, which is configured (CLI, ORK_DOCKER_CLI), and the engine behind
// it, which is asked (`version`) and verified by the boot probe.
//
// It shells out rather than linking the daemon SDK: the CLI is the stable
// interface, it is what an operator debugging a container will type, and it
// keeps the dependency surface at zero.
type DockerRuntime struct {
	// Bin is the CLI to drive. Empty reads ORK_DOCKER_BIN, then the CLI's own
	// name (DefaultDockerBin, or "podman" for the podman CLI) on PATH.
	Bin string
	// CLI is the flag grammar Bin speaks: CLIDocker or CLIPodman. Empty reads
	// ORK_DOCKER_CLI, then DefaultDockerCLI.
	CLI string
	// PullTimeout bounds one pull. Zero reads ORK_DOCKER_PULL_TIMEOUT, then
	// DefaultPullTimeout.
	PullTimeout time.Duration
	// BindProbeTimeout bounds one attempt of the boot bind probe's container.
	// Zero reads ORK_DOCKER_BIND_PROBE_TIMEOUT, then DefaultBindProbeTimeout.
	BindProbeTimeout time.Duration

	// children is every CLI process this runtime started and has not yet
	// waited for, each in a process group of its own (procgroup.go).
	children cliChildren

	// mu guards attaches, watches, containers, described and spoken.
	mu sync.Mutex
	// attaches tracks, per container, the `docker start --attach` process
	// Start span. Wait consumes and removes its entry so it can block on the
	// SAME attach draining fully before reporting the exit status — see
	// dockerAttach and Wait for why that join is load-bearing.
	attaches map[ContainerID]*dockerAttach
	// watches tracks, per container, the event stream Start opened, until Wait
	// or Remove ends it.
	watches map[ContainerID]*stopWatch
	// containers holds what Create learned of each container that Wait needs,
	// kept until Remove forgets it so a re-asked Wait reads the same facts: the
	// stop timeout its create asked for, and whether its container labels can
	// override the event attributes signal/exitCode.
	containers map[ContainerID]containerFacts
	// stopSettle overrides stopWatchSettle, for a test.
	stopSettle time.Duration
	// goneWindow overrides runtimeGoneWindow, for a test.
	goneWindow time.Duration
	// oomGrace overrides oomEventGrace, for a test.
	oomGrace time.Duration
	// oomWaitEntered, when set, is called as Wait starts the bounded late-OOM
	// wait, so a test can deliver the late event after the wait began rather
	// than sleeping. Nil in production.
	oomWaitEntered func()
	// callBound, when set, bounds a CLI call in place of a timer of its
	// duration: a test ends a call the stand-in holds at the moment it is
	// held, so no call it answers has a budget to beat.
	callBound func(context.Context, time.Duration) (context.Context, context.CancelFunc)
	// startState, when set, bounds how long Start waits for the container to
	// leave created (startStateTimeout otherwise); tests shorten it.
	startState time.Duration
	// described is the first successful Describe, kept for the process's
	// lifetime. A failure is never kept.
	described *RuntimeInfo
	// spoken is the dialect, once the engine behind the CLI has answered.
	// The engine does not change under a running Orker; a failure to ask is
	// never kept.
	spoken *dialect

	// usageMu guards the engine stats route's proof and the one outstanding
	// engine stats read per container (usageLocator, engineStats).
	usageMu     sync.Mutex
	engineProof engineStatsProof
	engineReads map[ContainerID]struct{}
	// statsReadTimeout, when set, replaces usageStatsReadTimeout for a test.
	statsReadTimeout time.Duration
}

// engineStatsProof is what the boot proof learned of the engine stats route:
// proven true with the engine's MemTotal, or permanently unavailable because
// this CLI or engine is Podman.
type engineStatsProof struct {
	ok        bool
	memTotal  int64
	permanent bool
}

var _ ContainerRuntime = (*DockerRuntime)(nil)

// NewDockerRuntime returns a runtime with environment-derived defaults.
func NewDockerRuntime() *DockerRuntime { return &DockerRuntime{} }

func (d *DockerRuntime) bin() (string, error) {
	cli, err := d.cli()
	if err != nil {
		return "", err
	}
	name := strings.TrimSpace(d.Bin)
	if name == "" {
		name = strings.TrimSpace(os.Getenv(DockerBinVar))
	}
	if name == "" {
		name = DefaultDockerBin
		if cli == CLIPodman {
			name = CLIPodman
		}
	}
	if strings.ContainsRune(name, os.PathSeparator) {
		return name, nil
	}
	resolved, err := exec.LookPath(name)
	if err != nil {
		return "", fmt.Errorf("docker CLI %q not found on PATH (set %s): %w", name, DockerBinVar, err)
	}
	return resolved, nil
}

// cli is the flag grammar the runtime's CLI speaks: the field, then
// ORK_DOCKER_CLI, then DefaultDockerCLI. A value that names no known CLI is an
// error on every command, never a guess.
func (d *DockerRuntime) cli() (string, error) {
	if raw := strings.TrimSpace(d.CLI); raw != "" {
		return parseCLI(raw)
	}
	return parseCLI(os.Getenv(CLIVar))
}

// grammar is the dialect as far as the CLI setting alone decides it, for the
// spellings that do not depend on the engine (the CLI's own refusals).
func (d *DockerRuntime) grammar() dialect {
	d.mu.Lock()
	spoken := d.spoken
	d.mu.Unlock()
	if spoken != nil {
		return *spoken
	}
	cli, err := d.cli()
	if err != nil {
		return dockerDialect
	}
	return dialect{cli: cli, engine: cli}
}

// dialect is the CLI's grammar and the engine behind it, asked once and kept.
// The podman CLI only ever drives the Podman engine; the docker CLI drives
// whichever engine answers its socket, and says which in `version`.
func (d *DockerRuntime) dialect(ctx context.Context) (dialect, error) {
	spoken, _, err := d.dialectWithin(ctx, controlTimeout)
	return spoken, err
}

// dialectWithin is dialect with the engine's whole answer — which engine it
// is, and whether it is rootless — bounded by one within, and overran
// reporting that the engine did not answer in time.
func (d *DockerRuntime) dialectWithin(ctx context.Context, within time.Duration) (spoken dialect, overran bool, err error) {
	d.mu.Lock()
	if d.spoken != nil {
		spoken = *d.spoken
		d.mu.Unlock()
		return spoken, false, nil
	}
	d.mu.Unlock()

	cli, err := d.cli()
	if err != nil {
		return dialect{}, false, err
	}
	// One budget for both questions, so identifying the engine is one step
	// of whatever bound its caller states.
	askCtx, cancel := d.bounded(ctx, within)
	defer cancel()
	timedOut := func() bool { return askCtx.Err() != nil && ctx.Err() == nil }
	spoken = dialect{cli: cli, engine: cli}
	if cli == CLIDocker {
		answer, _, err := d.runWithin(askCtx, within, "version", "--format", "{{json .Server.Components}}")
		switch {
		case timedOut():
			return dialect{}, true, fmt.Errorf("the container engine did not answer `docker version` within %s", within)
		case ctx.Err() != nil:
			return dialect{}, false, fmt.Errorf("identify the container engine: %w", ctx.Err())
		case err != nil:
			return dialect{}, false, fmt.Errorf("identify the container engine: %w", err)
		case answer.code != 0:
			hint := ""
			if containsFold(answer.said(), "can't evaluate field") {
				// The podman CLI installed as `docker` (the podman-docker
				// shim) has no such field: it speaks the podman grammar,
				// which only the setting can say.
				hint = fmt.Sprintf("; a podman CLI installed as docker (the podman-docker shim) speaks the podman grammar: set %s=%s",
					CLIVar, CLIPodman)
			}
			return dialect{}, false, fmt.Errorf("identify the container engine: docker version exited %d: %s%s",
				answer.code, answer.said(), hint)
		}
		if spoken.engine, err = engineFromComponents(answer.stdout); err != nil {
			return dialect{}, false, fmt.Errorf("identify the container engine: %w", err)
		}
	}
	// Rootless is a daemon fact, not a flag, and one this CLI must answer: a
	// detection that failed is an error, never "not rootless".
	answer, _, err := d.runWithin(askCtx, within, "info", "--format", spoken.rootlessQuery())
	switch {
	case timedOut():
		return dialect{}, true, fmt.Errorf("the container engine did not answer `%s info` within %s", cli, within)
	case ctx.Err() != nil:
		return dialect{}, false, fmt.Errorf("ask whether the container engine is rootless: %w", ctx.Err())
	case err != nil:
		return dialect{}, false, fmt.Errorf("ask whether the container engine is rootless: %w", err)
	case answer.code != 0:
		return dialect{}, false, fmt.Errorf("ask whether the container engine is rootless: %s info --format %s exited %d: %s",
			cli, spoken.rootlessQuery(), answer.code, answer.said())
	}
	if spoken.rootless, err = spoken.isRootless(answer.stdout); err != nil {
		return dialect{}, false, fmt.Errorf("ask whether the container engine is rootless: %w", err)
	}
	d.mu.Lock()
	kept := spoken
	d.spoken = &kept
	d.mu.Unlock()
	return spoken, false, nil
}

// cliAnswer is what one CLI invocation reported: its exit status and its two
// streams, kept apart.
//
// They are kept apart because only stdout is the command's answer. A CLI may
// write lines of its own on stderr while succeeding — the podman-docker shim's
// "Emulate Docker CLI using podman" on every command, a rootless runtime's
// WARN lines — and a merged buffer handed those to every parser: the image
// inspect no longer decoded, so every task failed IMAGE_PULL_FAILED, and the
// created container's id carried the warning with it.
type cliAnswer struct {
	code   int
	stdout string
	stderr string
}

// said is what the CLI told an operator: its stderr, or its stdout when it
// wrote nothing on stderr. It is for messages only, never for parsing.
func (a cliAnswer) said() string {
	if text := strings.TrimSpace(a.stderr); text != "" {
		return text
	}
	return strings.TrimSpace(a.stdout)
}

// control runs a short bookkeeping command on a context of its own. Only a
// failure to START the CLI is an error; a non-zero exit is data the caller
// interprets.
func (d *DockerRuntime) control(ctx context.Context, args ...string) (cliAnswer, error) {
	return d.controlWithin(ctx, controlTimeout, args...)
}

// bounded is ctx, ended after within (callBound, in a test).
func (d *DockerRuntime) bounded(ctx context.Context, within time.Duration) (context.Context, context.CancelFunc) {
	if d.callBound != nil {
		return d.callBound(ctx, within)
	}
	return context.WithTimeout(ctx, within)
}

func (d *DockerRuntime) controlWithin(ctx context.Context, within time.Duration, args ...string) (cliAnswer, error) {
	answer, _, err := d.runWithin(ctx, within, args...)
	return answer, err
}

// runWithin is controlWithin that also reports whether the command overran
// its own budget: `within` elapsed while ctx was still live, and the CLI was
// killed for it.
//
// controlWithin cannot say so. A CLI killed by its deadline is an exit error
// with status -1 — the same "data" as any non-zero exit — so a caller that
// must tell "the daemon was too slow to answer" from "the command failed"
// cannot recover the difference from the code. A command stopped because ctx
// itself ended is not an overrun: that is its caller's own stop.
func (d *DockerRuntime) runWithin(
	ctx context.Context, within time.Duration, args ...string,
) (answer cliAnswer, overran bool, err error) {
	bin, err := d.bin()
	if err != nil {
		return cliAnswer{}, false, notStarted(err)
	}
	cmdCtx, cancel := d.bounded(ctx, within)
	defer cancel()

	// Bounded, because a probe container's stdout arrives here: an image
	// that prints without end fills what is kept, never the Orker's memory.
	stdout, stderr := &boundedBuffer{limit: maxCLIAnswerBytes}, &boundedBuffer{limit: maxCLIAnswerBytes}
	cmd := exec.CommandContext(cmdCtx, bin, args...)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	cmd.WaitDelay = pipeDrainDelay
	runErr := d.children.run(cmd)
	overran = runErr != nil && errors.Is(cmdCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil
	answer = cliAnswer{stdout: stdout.String(), stderr: stderr.String()}
	switch {
	case runErr == nil:
		return answer, false, nil
	case isExitErr(runErr):
		answer.code = exitCodeOf(runErr)
		return answer, overran, nil
	case errors.Is(runErr, errCLINotStarted):
		return answer, overran, fmt.Errorf("docker %s: %w", args[0], runErr)
	case cmdCtx.Err() != nil:
		return answer, overran, fmt.Errorf("docker %s: %w", args[0], cmdCtx.Err())
	default:
		return answer, false, fmt.Errorf("docker %s: %w", args[0], runErr)
	}
}

// Pull makes a digest-addressed image available and reports what it resolved.
func (d *DockerRuntime) Pull(ctx context.Context, pinned string) (PullInfo, error) {
	if !strings.Contains(pinned, "@sha256:") {
		// A running execution must never silently switch images because a tag
		// moved (AGENTS.md §5). The runtime refuses a tag rather than
		// resolving one: resolution is apply-time work with an audit record,
		// not something to do quietly at dispatch.
		return PullInfo{}, fmt.Errorf("%w: image %q is not digest-addressed", errNotPinned, pinned)
	}

	// One inspect answers both questions — is the image local, and what are
	// its platform facts — so a cached image (the common case) costs one
	// docker process rather than two. A non-zero exit is "absent".
	info, present, silent, err := d.lookupImage(ctx, controlTimeout, pinned)
	if err != nil {
		return PullInfo{}, err
	}
	if !present {
		answer, overran, err := d.runWithin(ctx, d.pullTimeout(), "pull", "--quiet", pinned)
		// An engine that gave the inspect no answer has not said the image is
		// absent, so a pull it does not answer either is its silence and not
		// the image's absence. A pull that answered is an answer, and one that
		// overran after an inspect that answered is a slow registry.
		silent = d.grammar().unreachable(answer.said()) || (silent && (overran || err != nil))
		switch {
		case err != nil && silent:
			return PullInfo{}, fmt.Errorf("%w: pull %s: %w", errEngineUnreachable, pinned, err)
		case err != nil:
			return PullInfo{}, fmt.Errorf("pull %s: %w", pinned, err)
		case answer.code != 0 && silent:
			return PullInfo{}, fmt.Errorf("%w: pull %s: docker exited %d: %s", errEngineUnreachable, pinned, answer.code, answer.said())
		case answer.code != 0:
			return PullInfo{}, fmt.Errorf("pull %s: docker exited %d: %s", pinned, answer.code, answer.said())
		}
		// Re-inspected only after an actual pull, for the facts of what was
		// pulled.
		if info, err = d.inspectImage(ctx, pinned); err != nil {
			return PullInfo{}, err
		}
	}
	info.Cached = present
	info.Delivery = DeliveryRegistry
	return info, nil
}

var errNotPinned = errors.New("image reference is not digest-addressed")

// LoadLayout imports an image from a local OCI image layout (§4.6).
//
// `docker load` accepts an OCI layout tarball (§14.12), but it VERIFIES
// NOTHING about the root object (§14.15) — a tampered layout loads happily.
// So the caller hashes the root blob against the pinned digest BEFORE calling
// this, and that check, not the load, is what makes the fallback safe.
func (d *DockerRuntime) LoadLayout(ctx context.Context, layoutPath, digest string) (PullInfo, error) {
	if _, err := os.Stat(layoutPath); err != nil {
		return PullInfo{}, fmt.Errorf("%w: layout %s: %w", ErrNotInLayout, layoutPath, err)
	}
	answer, err := d.controlWithin(ctx, d.pullTimeout(), "load", "--quiet", "--input", layoutPath)
	if err != nil {
		return PullInfo{}, fmt.Errorf("load layout %s: %w", layoutPath, err)
	}
	if answer.code != 0 {
		return PullInfo{}, fmt.Errorf("%w: load %s: docker exited %d: %s",
			ErrNotInLayout, layoutPath, answer.code, answer.said())
	}
	info, err := d.inspectImage(ctx, digest)
	if err != nil {
		return PullInfo{}, fmt.Errorf("%w: layout %s does not hold %s: %w",
			ErrNotInLayout, layoutPath, digest, err)
	}
	info.Cached = false
	info.Delivery = DeliveryEmbedded
	return info, nil
}

// imagePresent asks the daemon whether ref is local, giving it `within` to
// answer. overran reports that it did not: a daemon that is silent has not
// said the image is absent, and the caller must not read it as saying so.
func (d *DockerRuntime) imagePresent(ctx context.Context, within time.Duration, ref string) (present, overran bool, err error) {
	answer, overran, err := d.runWithin(ctx, within, "image", "inspect", "--format", "{{.Id}}", ref)
	if overran || err != nil {
		return false, overran, err
	}
	return answer.code == 0, false, nil
}

// inspectImage reads the platform facts the commit records as audit data. An
// absent image is an error.
func (d *DockerRuntime) inspectImage(ctx context.Context, ref string) (PullInfo, error) {
	info, present, _, err := d.lookupImage(ctx, controlTimeout, ref)
	if err != nil {
		return PullInfo{}, err
	}
	if !present {
		return PullInfo{}, fmt.Errorf("image inspect %s: the image is not present", ref)
	}
	return info, nil
}

// lookupImage is one `image inspect`: whether ref is local, and if it is, its
// platform facts. A non-zero exit means absent, with silent saying that the
// engine gave no answer within `within` and so has not said so; only a CLI
// that could not run, or output that does not decode, is an error.
func (d *DockerRuntime) lookupImage(ctx context.Context, within time.Duration, ref string) (info PullInfo, present, silent bool, err error) {
	answer, overran, err := d.runWithin(ctx, within, "image", "inspect", "--format", "{{json .}}", ref)
	if err != nil && !overran {
		return PullInfo{}, false, false, err
	}
	if answer.code != 0 || overran {
		return PullInfo{}, false, overran || d.grammar().unreachable(answer.said()), nil
	}
	var raw struct {
		ID           string   `json:"Id"`
		RepoDigests  []string `json:"RepoDigests"`
		Os           string   `json:"Os"`
		Architecture string   `json:"Architecture"`
		Variant      string   `json:"Variant"`
	}
	if err := json.Unmarshal([]byte(answer.stdout), &raw); err != nil {
		return PullInfo{}, false, false, fmt.Errorf("image inspect %s: decode: %w", ref, err)
	}
	platform := raw.Os + "/" + raw.Architecture
	if raw.Variant != "" {
		platform += "/" + raw.Variant
	}
	return PullInfo{PlatformDigest: raw.ID, Platform: platform}, true, false, nil
}

func (d *DockerRuntime) pullTimeout() time.Duration {
	if d.PullTimeout > 0 {
		return d.PullTimeout
	}
	if raw := strings.TrimSpace(os.Getenv(PullTimeoutVar)); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			return parsed
		}
	}
	return DefaultPullTimeout
}

// bindProbeTimeout is the budget of one attempt of the boot bind probe: the
// field, then ORK_DOCKER_BIND_PROBE_TIMEOUT, then DefaultBindProbeTimeout. A
// value that is not a positive duration is ignored, as pullTimeout ignores it,
// rather than read as no budget.
func (d *DockerRuntime) bindProbeTimeout() time.Duration {
	if d.BindProbeTimeout > 0 {
		return d.BindProbeTimeout
	}
	if raw := strings.TrimSpace(os.Getenv(BindProbeTimeoutVar)); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			return parsed
		}
	}
	return DefaultBindProbeTimeout
}

// Create builds the container. Every §9.2 constraint is materialized here as a
// flag, and nothing from §9.1 is expressible: there is no branch that could
// add a capability, mount a socket, or select a host namespace.
//
// A create that reached the CLI and failed returns the name it asked for beside
// the error. The CLI's failure is not the daemon's: killed at its deadline, or
// cut off when its connection dropped, it says nothing of what the daemon went
// on to do, and the name is the only handle on what it may have made. Only a
// CLI that gave no answer at all, ErrCreateUnanswered, leaves the daemon possibly
// still working. A create that was never sent, its context ended in the dialect
// question or its CLI not started, names nothing and is never unanswered.
func (d *DockerRuntime) Create(ctx context.Context, spec ContainerSpec) (ContainerID, error) {
	spoken, err := d.dialect(ctx)
	if err != nil {
		return "", fmt.Errorf("create container: %w", err)
	}
	name := containerName(spec.Labels["ork.task"])
	args, err := namedCreateArgs(spec, name, spoken)
	if err != nil {
		return "", err
	}
	answer, err := d.control(ctx, args...)
	if errors.Is(err, errCLINotStarted) {
		return "", fmt.Errorf("create container: %w", err)
	}
	if err != nil {
		return ContainerID(name), fmt.Errorf("%w: %w", ErrCreateUnanswered, err)
	}
	if answer.code < 0 {
		// Stopped by a signal, which is how exec ends a CLI past its deadline
		// or on a cancelled context.
		return ContainerID(name), fmt.Errorf("%w: the CLI was stopped: %s", ErrCreateUnanswered, answer.said())
	}
	if answer.code != 0 {
		said := answer.said()
		if spoken.unbindable(said) {
			return ContainerID(name), fmt.Errorf("%w: %s", ErrNotBindable, said)
		}
		return ContainerID(name), fmt.Errorf("create container: docker exited %d: %s", answer.code, said)
	}
	id := strings.TrimSpace(answer.stdout)
	if id == "" {
		return ContainerID(name), errors.New("create container: docker returned no container id")
	}
	cid := ContainerID(id)
	signalOverridden, codeOverridden := d.labelOverridesEvents(ctx, spec)
	facts := containerFacts{
		stopTimeout:      time.Duration(spec.StopTimeoutSeconds) * time.Second,
		signalOverridden: signalOverridden,
		codeOverridden:   codeOverridden,
	}
	d.mu.Lock()
	if d.containers == nil {
		d.containers = make(map[ContainerID]containerFacts)
	}
	d.containers[cid] = facts
	d.mu.Unlock()
	return cid, nil
}

// containerFacts is what a container's create recorded for its Wait: the
// stop timeout it gave the engine, whether a signal label may forge a kill's
// signal attribute (ordinary Wait), and whether labels may forge the die's
// exit code (wait-failed path; either label makes it untrusted).
type containerFacts struct {
	stopTimeout      time.Duration
	signalOverridden bool
	codeOverridden   bool
}

// containerFactsFor returns what Create recorded for id. The facts stay until
// Remove forgets them, so a re-asked Wait sees the same stop timeout and
// label-override answer as the first.
func (d *DockerRuntime) containerFactsFor(id ContainerID) containerFacts {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.containers[id]
}

// forgetContainer forgets what Create recorded for id, once the container is
// removed.
func (d *DockerRuntime) forgetContainer(id ContainerID) {
	d.mu.Lock()
	delete(d.containers, id)
	d.mu.Unlock()
}

// labelOverridesEvents reports whether a container built from spec may carry
// a label named signal (which Docker copies over a kill's signal attribute)
// and whether it may carry exitCode or signal (either makes the die's exit
// code untrusted, as the wait-failed path requires). The image's labels are
// inspected once; a value that cannot be read is treated as one that may
// carry both.
func (d *DockerRuntime) labelOverridesEvents(ctx context.Context, spec ContainerSpec) (signal, code bool) {
	for _, key := range []string{"signal", "exitCode"} {
		if _, ok := spec.Labels[key]; ok {
			code = true
			if key == "signal" {
				signal = true
			}
		}
	}
	answer, overran, err := d.runWithin(ctx, controlTimeout, "image", "inspect", "--format", "{{json .Config.Labels}}", spec.Image)
	if err != nil || overran || answer.code != 0 {
		return true, true
	}
	var labels map[string]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(answer.stdout)), &labels); err != nil {
		return true, true
	}
	if _, ok := labels["signal"]; ok {
		signal, code = true, true
	}
	if _, ok := labels["exitCode"]; ok {
		code = true
	}
	return signal, code
}

// ErrCreateUnanswered is a create whose CLI ended without the daemon's answer:
// the daemon may yet finish it.
var ErrCreateUnanswered = errors.New("create container: no answer from the container engine, which may still finish it")

// dockerCreateArgs renders a spec to argv for the docker CLI against Docker.
// It is a pure function so a test can assert the whole security posture
// without a daemon.
func dockerCreateArgs(spec ContainerSpec) ([]string, error) {
	return createArgs(spec, dockerDialect)
}

// createArgs renders a spec to argv in a dialect.
func createArgs(spec ContainerSpec, spoken dialect) ([]string, error) {
	return namedCreateArgs(spec, containerName(spec.Labels["ork.task"]), spoken)
}

// namedCreateArgs is createArgs for a container of a name the caller chose.
func namedCreateArgs(spec ContainerSpec, name string, spoken dialect) ([]string, error) {
	flags, err := dockerContainerFlags(spec, name, spoken)
	if err != nil {
		return nil, err
	}
	return append([]string{"create"}, flags...), nil
}

// dockerContainerFlags is everything after the verb: the flags, the image and
// the command of a container named name, in a dialect. `create` and the boot
// probe's `run` take the same list, which is what makes the probe's
// container a task's.
func dockerContainerFlags(spec ContainerSpec, name string, spoken dialect) ([]string, error) {
	switch {
	case spec.Image == "":
		return nil, errors.New("create container: image is required")
	case !plainArgument(spec.Image):
		// The image is the first argument after the flags: one that begins
		// with "-" would be read as a flag, and one with a space or a control
		// character is not a reference at all. The engine pins a reference
		// to the distribution grammar (dsl.ParseReference); this is the
		// boundary that does not rely on it.
		return nil, fmt.Errorf("create container: image %q is not a reference the runtime can take as an argument", spec.Image)
	case !spec.ReadOnlyRootfs, !spec.DropAllCapabilities, !spec.NoNewPrivileges, !spec.Init:
		// A spec that weakens the §9.2 baseline is refused at construction
		// rather than executed. These are not options.
		return nil, fmt.Errorf("create container: spec weakens the mandatory security profile "+
			"(readonly=%t cap-drop-all=%t no-new-privileges=%t init=%t)",
			spec.ReadOnlyRootfs, spec.DropAllCapabilities, spec.NoNewPrivileges, spec.Init)
	case spec.Network == NetworkService && !serviceNetworkIDPattern.MatchString(spec.ServiceNetworkID),
		spec.Network != NetworkService && spec.ServiceNetworkID != "":
		return nil, errors.New("create container: a service network is named by its 64-hex id, and only with the service mode")
	case spec.Network != NetworkNone && spec.Network != NetworkDefault && spec.Network != NetworkService:
		return nil, fmt.Errorf("create container: network mode %q is not %q or %q",
			spec.Network, NetworkDefault, NetworkNone)
	case spec.CPUs == "" || spec.Memory == "" || spec.PidsLimit <= 0 ||
		cpuReadsAsUnlimited(spec.CPUs) || memoryReadsAsUnlimited(spec.Memory):
		// No workload ever receives unlimited resources, including one that
		// requested nothing (§9.3). A quantity that parses to zero, a
		// negative or a non-number is unlimited to the daemon, which reads
		// `--cpus 0` and `--memory 0` as no limit, so it is refused here.
		return nil, fmt.Errorf("create container: resources must always be bounded "+
			"(cpus=%q memory=%q pids=%d)", spec.CPUs, spec.Memory, spec.PidsLimit)
	}

	seccomp, err := spoken.seccompFlags(spec.SeccompProfile)
	if err != nil {
		return nil, err
	}
	args := []string{
		"--name", name,
		"--read-only",
		"--cap-drop=ALL",
		"--security-opt", "no-new-privileges",
	}
	args = append(args, seccomp...)
	args = append(args,
		"--init",
		"--workdir", spec.WorkDir,
		"--network", dockerNetworkFor(spec),
		"--cpus", dockerCPUs(spec.CPUs),
		"--memory", dockerMemory(spec.Memory),
		"--pids-limit", strconv.FormatInt(spec.PidsLimit, 10),
	)
	args = append(args, spoken.cliFlags()...)
	if spec.StopTimeoutSeconds > 0 {
		args = append(args, "--stop-timeout", strconv.Itoa(spec.StopTimeoutSeconds))
	}
	if spec.RunAsOrker {
		// The §3.1 escape hatch in this dialect's spelling. Under a user
		// namespace the dialect cannot keep (a rootless Docker daemon,
		// userns-remap) the uid is another host user, which the boot probe
		// finds.
		args = append(args, spoken.runAsOrkerFlags()...)
	}
	if spec.NoSwap {
		args = append(args, "--memory-swap", dockerMemory(spec.Memory))
	}
	if spec.NoCoreDumps {
		args = append(args, "--ulimit", "core=0")
	}
	if t := spec.ServiceTmpfs; t != nil {
		// A comma or a colon in the path would add options of the caller's
		// choosing to the mount (exec, a size): refused, not escaped.
		if !strings.HasPrefix(t.Path, "/") || strings.ContainsAny(t.Path, ",:") || t.Bytes <= 0 || t.Inodes <= 0 ||
			t.UID < 0 || t.GID < 0 || !plainArgument(t.Path) {
			return nil, errors.New("create container: a service's answer filesystem has a path, a size, an inode count and an owner")
		}
		args = append(args, "--tmpfs", t.Path+":"+spoken.answerTmpfsOptions(*t))
	}
	if spec.TmpfsPath != "" {
		// noexec is spelled rather than left to the runtime: Docker adds it to
		// a --tmpfs by itself and Podman does not.
		args = append(args, "--tmpfs",
			fmt.Sprintf("%s:rw,nosuid,nodev,noexec,size=%d", spec.TmpfsPath, spec.TmpfsBytes))
	}
	// /run and /var/tmp get a read-only tmpfs of their own only on an engine
	// whose --read-only leaves them writable (readOnlyTmpfsFlags says why not
	// on Docker), and the boot probe checks both on every engine.
	args = append(args, spoken.readOnlyTmpfsFlags()...)

	for _, key := range sortedKeys(spec.Labels) {
		args = append(args, "--label", key+"="+spec.Labels[key])
	}
	for _, key := range sortedKeys(spec.Env) {
		args = append(args, "--env", key+"="+spec.Env[key])
	}
	destinations := map[string]bool{}
	for _, v := range spec.Volumes {
		if !stateVolumeNamePattern.MatchString(v.Name) || !strings.HasPrefix(v.Destination, "/") || !plainMountPath(v.Destination) ||
			strings.Contains(v.Destination, ":") || destinations[v.Destination] {
			return nil, errors.New("create container: a provider volume is named ork-state-… or ork-answer-… and bound at a plain absolute path of its own")
		}
		destinations[v.Destination] = true
		args = append(args, spoken.stateVolumeFlags(v)...)
	}
	for _, m := range spec.Mounts {
		if err := checkMount(m); err != nil {
			return nil, err
		}
		mount := fmt.Sprintf("type=bind,source=%s,destination=%s", m.Source, m.Destination)
		if m.ReadOnly {
			mount += ",readonly"
		}
		args = append(args, "--mount", mount)
	}
	for _, d := range spec.Devices {
		if err := checkDeviceMapping(d); err != nil {
			return nil, err
		}
		args = append(args, "--device", d.HostPath+":"+d.ContainerPath+":"+d.Permissions)
	}
	for _, name := range spec.CDIDevices {
		if err := checkCDIDevice(name); err != nil {
			return nil, err
		}
		args = append(args, "--device", name)
	}

	args = append(args, spec.Image)
	args = append(args, spec.Command...)
	return args, nil
}

// forbiddenMountTargets are container paths nothing may be mounted at.
//
// The docker socket is listed as a TARGET rule as well as a source rule
// because today's target validation accepts any clean absolute path: nothing
// may mount anything at a container path that would shadow a runtime socket
// (§9.1).
var forbiddenMountTargets = []string{
	"/var/run/docker.sock",
	"/run/docker.sock",
}

// plainArgument reports whether s can sit among the runtime's arguments as an
// operand: it does not begin with "-" and holds no space or control character.
func plainArgument(s string) bool {
	if s == "" || s[0] == '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] <= ' ' || s[i] == 0x7f {
			return false
		}
	}
	return true
}

// plainMountPath reports whether a path can sit in a --mount value, which is a
// comma-separated list of key=value options: a comma would add an option
// (readonly=false, a second source) and a control character would end it.
func plainMountPath(path string) bool {
	for i := 0; i < len(path); i++ {
		if path[i] < ' ' || path[i] == 0x7f || path[i] == ',' {
			return false
		}
	}
	return true
}

func checkMount(m Mount) error {
	if m.Source == "" || !strings.HasPrefix(m.Source, "/") {
		return fmt.Errorf("mount source %q must be an absolute Orker-created path", m.Source)
	}
	if !strings.HasPrefix(m.Destination, "/") {
		return fmt.Errorf("mount destination %q must be absolute", m.Destination)
	}
	if !plainMountPath(m.Source) || !plainMountPath(m.Destination) {
		return fmt.Errorf("mount %q to %q: a path holds no comma or control character, which would add an option to the mount",
			m.Source, m.Destination)
	}
	for _, forbidden := range forbiddenMountTargets {
		if m.Source == forbidden {
			return fmt.Errorf("mount source %q is forbidden without exception (§9.1)", m.Source)
		}
		if m.Destination == forbidden {
			return fmt.Errorf("mount destination %q is forbidden without exception (§9.1)", m.Destination)
		}
	}
	return nil
}

// Start runs the container and attaches its two streams.
//
// stdout and stderr are captured independently and byte-exact, never merged on
// disk (§3.6): `docker start --attach` writes each to its own pipe, so the two
// writers receive exactly what the workload wrote to each descriptor.
//
// Start does NOT return until the container has actually left the `created`
// state, and that wait is load-bearing rather than tidy. `docker wait` on a
// container that has not been started RETURNS 0 IMMEDIATELY — measured on
// Docker 29.1.5 — so a Wait that raced ahead of the attach would report exit
// status 0 for a container that never ran. The dispatcher would then validate
// outputs, find none, and blame the image; and a workload quick enough to
// write its values.json first would have a fabricated success committed
// durably. Found by TestIntegration_DispatcherRunsAReferenceImageEndToEnd.
//
// Start deliberately returns before the container exits (the interface
// promises exactly that), which means the caller's Wait — a SEPARATE `docker
// wait` invocation — can observe the container's exit before this attach's
// own stdout/stderr copy has drained a buffered burst of output through the
// daemon -> CLI -> Go io.Writer pipeline. A fast, high-output container could
// exit before its own output finished landing in the durable log, truncating
// it silently. So the attach is registered here and Wait joins on it before
// reporting: see dockerAttach and Wait. Found via a truncated stdout.log on a
// task that wrote ~10k lines in under a second.
func (d *DockerRuntime) Start(ctx context.Context, id ContainerID, stdout, stderr io.Writer) error {
	bin, err := d.bin()
	if err != nil {
		return err
	}
	// The CLI's own diagnostics arrive on the same stderr the workload uses,
	// so a small copy is kept to explain a refusal. It is bounded because a
	// workload's stderr is unbounded.
	diagnostics := &boundedBuffer{limit: 4096}

	// The event stream's CLI may connect after the container has run: looking back
	// to the container's creation covers that (eventArgs, stopWatch).
	d.trackWatch(id, d.watchStops(ctx, bin, id, d.containerFactsFor(id)))

	// NOT exec.CommandContext, and that is the point. Binding the attach to
	// the activity context kills `docker start --attach` the instant the
	// activity is cancelled — which is exactly when the workload is running
	// its TERM handler and printing what it cleaned up. The container's LAST
	// WORDS were being dropped from the live stream and from the durable
	// stdout.log, so a cancelled attempt's logs ended mid-flight and §3.6's
	// "retain them and associate them with the attempt" quietly did not hold
	// for the one case an operator most wants to read.
	//
	// The attach instead ends when the CONTAINER does, which is guaranteed:
	// cancellation runs SIGTERM -> grace -> SIGKILL, so the process cannot
	// outlive the container it is reading. Found by `orkctl activity test`,
	// whose cancellation assertion watches for the workload's own TERM-trap
	// marker and never saw it.
	cmd := exec.Command(bin, "start", "--attach", string(id))
	cmd.Stdout = stdout
	cmd.Stderr = io.MultiWriter(stderr, diagnostics)
	wait, err := d.children.start(cmd)
	if err != nil {
		return fmt.Errorf("start container %s: %w", id, err)
	}
	// The attach process outlives Start deliberately: Start returns once the
	// container is running, and Wait is what blocks on the exit. Registered
	// before awaitLeftCreated runs so Wait can find it even if this container
	// exits (and Wait is called) before Start itself returns.
	attach := newDockerAttach(wait)
	d.trackAttach(id, attach)

	return d.awaitLeftCreated(ctx, id, attach, diagnostics)
}

// dockerAttach tracks the goroutine draining `docker start --attach`'s
// stdout/stderr copy. done closes once cmd.Wait() returns, at which point
// every byte the container wrote has either reached the writers passed to
// Start or failed trying — never left mid-copy. Unlike a value channel, done
// can be observed by more than one reader (awaitLeftCreated and, later,
// Wait) without either consuming the other's signal.
type dockerAttach struct {
	done chan struct{}
	err  error
}

func newDockerAttach(wait func() error) *dockerAttach {
	a := &dockerAttach{done: make(chan struct{})}
	go func() {
		a.err = wait()
		close(a.done)
	}()
	return a
}

func (d *DockerRuntime) trackAttach(id ContainerID, attach *dockerAttach) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.attaches == nil {
		d.attaches = make(map[ContainerID]*dockerAttach)
	}
	d.attaches[id] = attach
}

// takeAttach returns and forgets the attach registered for id, so a second
// Start for a reused (or, in tests, coincidentally repeated) id cannot join a
// stale one.
func (d *DockerRuntime) takeAttach(id ContainerID) *dockerAttach {
	d.mu.Lock()
	defer d.mu.Unlock()
	attach := d.attaches[id]
	delete(d.attaches, id)
	return attach
}

// stopWatch follows what the engine says happens to one container, for the one
// fact an exit status cannot carry: whether the container ended on its own.
//
// The number cannot say. A daemon that shuts down stops its containers with their
// stop signal, and the workload then exits 143, or 137 past the grace, or
// whatever its own handler chooses, 0 included; a workload that runs `exit 143`
// or signals itself reports the same number. Nor can anything asked afterwards:
// measured on Docker 29.9.3, a clean shutdown ends the daemon's API as `wait`
// answers, so an inspect at that moment fails, and inspect, once the daemon is
// back, reads the same for both (exit code, an empty error, the time it finished),
// and the restarted daemon's event buffer is empty. Only someone connected while
// it happened hears it: `kill` and `stop` come from someone asking the engine to
// stop the container, before its `die`, and a process that ends by itself makes
// neither (stopSeen.see). Stopping Podman's API service stops no container, and
// its `wait` fails instead, so there this only ever hears an operator.
//
// It is one more process per attempt, beside the attach and the wait, and it is
// an observation: nothing depends on it running, and an attempt whose stream
// failed only cannot say (ExitStatus.StopCauseUnknown). It holds the read end of its
// pipe rather than letting the CLI inherit a writer of ours, so that if this
// process is killed, the CLI's next word, which the reap of its container or
// the container's own end provides, finds no reader and ends it.
type stopWatch struct {
	cmd  *exec.Cmd
	pipe *os.File
	// answered closes when the stream has settled the question: it said the
	// container was stopped, it said the container ended, or it ended itself.
	answered chan struct{}
	// endedCh closes when the stream said the container ended (die/died),
	// separately from answered, which closes at a stop request. The wait-failed
	// path waits on this, never on answered.
	endedCh   chan struct{}
	endedOnce sync.Once
	// oomCh closes the first time the stream records a real oom action. Wait
	// may wait a bounded grace on it after the end, when the engine's inspect
	// said false or could not answer; a late oom can race the die.
	oomCh    chan struct{}
	oomOnce  sync.Once
	done     sync.Once
	stopOnce sync.Once

	mu   sync.Mutex
	seen stopSeen
	// facts is what Create recorded for the container when the stream opened;
	// stoppedOutside uses it to distrust a kill signal a label can override.
	facts containerFacts

	// stopping is set once the Orker ends the stream itself, and cliErr is
	// how its CLI ended when it ended first, with an error (exited).
	stopping bool
	cliErr   error
	// selfEnded is set when the stream's CLI ended before the Orker stopped
	// it, with an error or without: the runtime closed it. cliDone closes
	// once the CLI has ended, however; nil for a stream never opened.
	selfEnded bool
	cliDone   chan struct{}

	// failure is why the stream was never opened; nil for one that was. Set
	// in watchStops before the watch is shared (trackWatch), and never after.
	failure *StopWatchFailure
}

// runtimeGoneWindow is how long Wait, having heard the container stopped from
// outside, waits for the stream to end by itself, which says its runtime went
// away as it stopped the container (ExitStatus.RuntimeWentAway). A daemon that
// shuts down closes the stream within tens of milliseconds of its last word;
// one an operator asked to stop a container stays up, so such an attempt
// reports this much later.
const runtimeGoneWindow = 5 * time.Second

// stopWatchSettle is how long Wait gives the stream to say what happened once
// the container has ended. It is an upper bound for a stream that is stuck: on
// Docker the `die` follows `wait`'s answer within tens of milliseconds, and it
// closes at once when the daemon goes away.
const stopWatchSettle = 5 * time.Second

// oomEventGrace bounds how long Wait waits after the container-ended event for
// a late oom event from the runtime, when inspect said false or could not
// answer. Docker can log OOM after the exit event, so a short grace covers the
// race without guessing from the exit code.
var oomEventGrace = 150 * time.Millisecond

// oomEventGraceMargin is the room left before a task's timeout_seconds
// deadline when Wait caps the late-OOM grace: the dispatcher's timer and the
// goroutine handoff need time to take the observed exit, not the timeout.
const oomEventGraceMargin = 50 * time.Millisecond

// boundedOOMGrace caps grace so the diagnostic wait leaves the task's deadline
// and a small safety margin clear. A missing deadline leaves grace as it is;
// too little remaining time skips the wait entirely.
func boundedOOMGrace(grace time.Duration, deadline time.Time, hasDeadline bool, now time.Time) time.Duration {
	if grace <= 0 {
		return 0
	}
	if !hasDeadline {
		return grace
	}
	remaining := deadline.Sub(now) - oomEventGraceMargin
	if remaining <= 0 {
		return 0
	}
	if remaining < grace {
		return remaining
	}
	return grace
}

// runtimeGone reports whether the runtime no longer answers a control call:
// the evidence, beside its stream ending by itself, that it went away. A
// daemon that shuts down is still gone moments after its stream ends; one that
// answers, even after restarting that fast, gives no evidence, which only
// spends the task's own attempt.
func (d *DockerRuntime) runtimeGone(ctx context.Context) bool {
	answer, err := d.controlWithin(ctx, runtimeGoneProbe, "version", "--format", "{{.Server.Version}}")
	return err != nil || answer.code != 0
}

// runtimeGoneStopsContainers reports whether the engine behind this runtime
// stops containers when it goes away: only the Docker engine does, and only
// its daemon going away is evidence of a stop. Podman's API service stopping
// stops no container, behind its CLI or its Docker-compatible socket, so
// RuntimeWentAway is never attributed there. The engine was asked once at
// boot and at Create and is kept (grammar); no probe is made here.
func (d *DockerRuntime) runtimeGoneStopsContainers() bool {
	return d.grammar().engine == CLIDocker
}

// runtimeGoneProbe bounds that control call.
const runtimeGoneProbe = 2 * time.Second

// defaultRuntimeGoneWindow is the bound a runtime with no goneWindow of its
// own waits. A variable only so the unit tests, whose fake streams stay open
// after every stop they say, do not each wait it out.
var defaultRuntimeGoneWindow = runtimeGoneWindow

// runtimeGoneWindow is runtimeGoneWindow, or a test's shorter bound.
func (d *DockerRuntime) runtimeGoneWindow() time.Duration {
	if d.goneWindow > 0 {
		return d.goneWindow
	}
	return defaultRuntimeGoneWindow
}

func (d *DockerRuntime) stopWatchSettle() time.Duration {
	if d.stopSettle > 0 {
		return d.stopSettle
	}
	return stopWatchSettle
}

func (d *DockerRuntime) oomEventGrace() time.Duration {
	if d.oomGrace > 0 {
		return d.oomGrace
	}
	return oomEventGrace
}

func (d *DockerRuntime) boundedOOMGrace(ctx context.Context) time.Duration {
	deadline, hasDeadline := taskDeadlineFrom(ctx)
	return boundedOOMGrace(d.oomEventGrace(), deadline, hasDeadline, time.Now())
}

// watchStops opens the container's event stream. A stream that cannot be opened,
// or anchored, is an answer of its own: nothing observed.
func (d *DockerRuntime) watchStops(ctx context.Context, bin string, id ContainerID, facts containerFacts) *stopWatch {
	watch := &stopWatch{answered: make(chan struct{}), endedCh: make(chan struct{}), oomCh: make(chan struct{}), facts: facts}
	since, err := d.createdAnchor(ctx, id)
	if err != nil {
		return watch.failed(StopWatchAnchor, err)
	}
	read, write, err := os.Pipe()
	if err != nil {
		return watch.failed(StopWatchPipe, err)
	}
	watch.pipe = read
	cmd := exec.Command(bin, d.grammar().eventArgs(string(id), since)...)
	cmd.Stdout = write
	stderr := &boundedBuffer{limit: stopWatchStderrBytes}
	cmd.Stderr = stderr
	// Stderr is copied, so Wait waits for every holder of it: a wrapper's
	// child (sudo) that outlives the kill must not hold Wait for good.
	cmd.WaitDelay = pipeDrainDelay
	wait, err := d.children.start(cmd)
	_ = write.Close()
	if err != nil {
		_ = read.Close()
		return watch.failed(StopWatchStart, err)
	}
	watch.cmd = cmd
	watch.cliDone = make(chan struct{})
	go func() {
		// A stream that could not be read further ends at once; only one
		// whose CLI closed it waits for how the CLI ended.
		if !watch.read(read) {
			watch.finish()
		}
		watch.exited(wait(), stderr)
	}()
	return watch
}

// stopWatchStderrBytes bounds what a stream's CLI said on stderr that the
// Orker keeps for its warning.
const stopWatchStderrBytes = 4 << 10

// createdAnchor is when the engine says it created the container, for the stream
// to look back to. It is the engine's clock that compares a --since with an event's
// time, so it is the engine's clock that has to say when.
func (d *DockerRuntime) createdAnchor(ctx context.Context, id ContainerID) (string, error) {
	answer, err := d.control(ctx, "inspect", "--format", "{{json .Created}}", string(id))
	if err != nil {
		return "", err
	}
	if answer.code != 0 {
		return "", fmt.Errorf("inspect exited %d: %s", answer.code, answer.stderr)
	}
	return parseCreatedAnchor(answer.stdout)
}

// parseCreatedAnchor reads what `inspect --format {{json .Created}}` printed, on
// both CLIs and Podman's socket: a JSON string holding an RFC 3339 instant. Only an
// instant goes on to a command line, as no other text would mean anything to --since.
func parseCreatedAnchor(raw string) (string, error) {
	var text string
	if err := json.Unmarshal([]byte(strings.TrimSpace(raw)), &text); err != nil {
		return "", fmt.Errorf("the engine's created time %q: %w", raw, err)
	}
	created, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return "", fmt.Errorf("the engine's created time %q: %w", raw, err)
	}
	if created.IsZero() {
		return "", fmt.Errorf("the engine has no created time for the container: %q", raw)
	}
	return created.Format(time.RFC3339Nano), nil
}

// read takes the stream's words until it ends, and reports whether its CLI
// closed it (false: it could not be read further). A line too long to be a
// word ends the reading, which is the same as a stream that ended.
func (w *stopWatch) read(from io.Reader) (closed bool) {
	lines := bufio.NewScanner(from)
	for lines.Scan() {
		w.mu.Lock()
		wasEnded := w.seen.ended
		wasOOM := w.seen.oomed
		w.seen.see(lines.Text())
		ended := w.seen.ended && !wasEnded
		oom := w.seen.oomed && !wasOOM
		settled := w.seen.ended || w.seen.stoppedOutside(w.facts)
		w.mu.Unlock()
		if ended {
			w.markEnded()
		}
		if oom {
			w.markOOM()
		}
		if settled {
			w.finish()
		}
	}
	return lines.Err() == nil
}

func (w *stopWatch) finish() { w.done.Do(func() { close(w.answered) }) }

func (w *stopWatch) snapshot() stopSeen {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.seen
}

// markEnded closes endedCh the first time the stream says the container ended.
func (w *stopWatch) markEnded() {
	if w.endedCh == nil {
		return
	}
	w.endedOnce.Do(func() { close(w.endedCh) })
}

// markOOM closes oomCh the first time the stream records an oom action.
func (w *stopWatch) markOOM() {
	if w.oomCh == nil {
		return
	}
	w.oomOnce.Do(func() { close(w.oomCh) })
}

// exited records how the stream's CLI ended, then ends the stream. A CLI
// that ended with an error before the Orker stopped it (a flag it refused,
// an engine that refused it) never followed the stream: its Wait says so
// (exitFailure) rather than reading as a stream that heard nothing.
func (w *stopWatch) exited(err error, stderr *boundedBuffer) {
	w.mu.Lock()
	if err != nil && !w.stopping {
		w.cliErr = fmt.Errorf("the events CLI exited before the container ended: %w: %s",
			err, strings.TrimSpace(stderr.String()))
	}
	w.selfEnded = !w.stopping
	w.mu.Unlock()
	w.finish()
	if w.cliDone != nil {
		close(w.cliDone)
	}
}

// wentAway waits, up to within or ctx, for a stream that heard the container
// stopped to end by itself, then asks gone whether the runtime still answers:
// only a stream the runtime closed as it went away, and a runtime that no
// longer answers, say the runtime went away. A stream whose CLI ended for its
// own reasons, a crash or a wrapper dying, while the runtime still answers is
// an operator's stop through a runtime that stayed up. A stream that heard no
// stop, or was never opened, says nothing about its runtime.
func (w *stopWatch) wentAway(ctx context.Context, seen stopSeen, within time.Duration, gone func(context.Context) bool) bool {
	if !seen.stoppedOutside(w.facts) || w.cliDone == nil {
		return false
	}
	timer := time.NewTimer(within)
	defer timer.Stop()
	select {
	case <-w.cliDone:
	case <-timer.C:
		return false
	case <-ctx.Done():
		return false
	}
	w.mu.Lock()
	selfEnded := w.selfEnded
	w.mu.Unlock()
	return selfEnded && gone(ctx)
}

// exitFailure is why a stream whose CLI did start stopped following it, or nil.
func (w *stopWatch) exitFailure() *StopWatchFailure {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cliErr == nil {
		return nil
	}
	return &StopWatchFailure{Stage: StopWatchExit, Err: w.cliErr}
}

// failed ends a stream that was never opened, keeping why: its Wait then says
// so (ExitStatus.StopWatchFailure) rather than reading as a stream that heard
// nothing.
func (w *stopWatch) failed(stage string, err error) *stopWatch {
	w.failure = &StopWatchFailure{Stage: stage, Err: err}
	w.finish()
	return w
}

// settleWatching waits for the stream's answer, up to within or ctx, and returns
// its snapshot. It leaves the stream open: Wait may need a bounded grace for a
// late oom or stop and then reconciles its final snapshot; the caller stops the
// watch when done.
func (w *stopWatch) settleWatching(ctx context.Context, within time.Duration) stopSeen {
	timer := time.NewTimer(within)
	defer timer.Stop()
	select {
	case <-w.answered:
	case <-timer.C:
	case <-ctx.Done():
	}
	return w.snapshot()
}

// waitForOOM waits up to grace for late oom or stop news and returns the final
// stop-watch snapshot. A trusted stop from outside returns as soon as it is
// seen because it wins over OOM; an oom is done once the end has also been
// heard, but a die alone is not enough because a late oom can follow it. A
// failed watch never invents one; a closed stream, expired grace or the
// caller's context returns the current snapshot.
func (w *stopWatch) waitForOOM(ctx context.Context, grace time.Duration, facts containerFacts, entered func()) stopSeen {
	if w == nil {
		return stopSeen{}
	}
	w.mu.Lock()
	seen := w.seen
	healthy := w.failure == nil
	w.mu.Unlock()
	if seen.stoppedOutside(facts) {
		return seen
	}
	if seen.oomed && seen.ended {
		return seen
	}
	if !healthy || w.oomCh == nil || grace <= 0 {
		return seen
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	oomCh, endedCh := w.oomCh, w.endedCh
	var cliDone <-chan struct{}
	if w.cliDone != nil {
		cliDone = w.cliDone
	}
	if entered != nil {
		entered()
	}
	for {
		select {
		case <-oomCh:
			oomCh = nil
		case <-endedCh:
			endedCh = nil
		case <-timer.C:
			return w.snapshot()
		case <-cliDone:
			return w.snapshot()
		case <-ctx.Done():
			return w.snapshot()
		}
		w.mu.Lock()
		seen = w.seen
		w.mu.Unlock()
		if seen.stoppedOutside(facts) {
			return seen
		}
		if seen.oomed && seen.ended {
			return seen
		}
	}
}

// stop ends the stream. Closing the pipe is what ends it where the kill cannot
// reach, as a CLI wrapped in sudo: the next word finds no reader.
func (w *stopWatch) stop() {
	w.stopOnce.Do(func() {
		w.mu.Lock()
		w.stopping = true
		w.mu.Unlock()
		if w.cmd != nil {
			_ = w.cmd.Process.Kill()
		}
		if w.pipe != nil {
			_ = w.pipe.Close()
		}
	})
}

// trackWatch keeps the stream Start opened; one a repeated Start would replace is
// ended.
func (d *DockerRuntime) trackWatch(id ContainerID, watch *stopWatch) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.watches == nil {
		d.watches = make(map[ContainerID]*stopWatch)
	}
	if previous := d.watches[id]; previous != nil {
		previous.stop()
	}
	d.watches[id] = watch
}

func (d *DockerRuntime) takeWatch(id ContainerID) *stopWatch {
	d.mu.Lock()
	defer d.mu.Unlock()
	watch := d.watches[id]
	delete(d.watches, id)
	return watch
}

// awaitLeftCreated blocks until the daemon reports the container is no longer
// merely created.
//
// It polls a STATE rather than sleeping a guessed interval, and it watches the
// attach process at the same time: a `docker start` that fails outright exits
// immediately, and reporting that at once is far better than discovering it at
// the deadline. The deadline remains, for a daemon that accepts the start and
// then never runs it.
func (d *DockerRuntime) awaitLeftCreated(
	ctx context.Context,
	id ContainerID,
	attach *dockerAttach,
	diagnostics *boundedBuffer,
) error {
	deadline := time.Now().Add(d.startStateTimeout())
	poll := startStatePoll
	// The last observation's failure, if it failed: the daemon cannot say
	// what the container is doing, so the loop keeps asking, and only an
	// answer it never gets makes the start's outcome unknown (E92 R8-1).
	var unobserved error
	// attachDone is nil once the attach has ended: from then an observation
	// that still says created means the runtime exited without running it.
	attachDone := attach.done
	for {
		started, err := d.leftCreated(ctx, id)
		if err != nil && ctx.Err() != nil {
			return d.startedDespiteCancel(ctx, id)
		}
		unobserved = err
		if started {
			return nil
		}
		if err == nil && attachDone == nil {
			return fmt.Errorf("start container %s: the runtime exited without running it: %v: %s",
				id, attach.err, strings.TrimSpace(diagnostics.String()))
		}

		select {
		case <-attachDone:
			// The attach process is gone. Observe again at once: a container
			// that ran and exited very quickly is a success, not a refusal,
			// and one observation the daemon could not answer is asked again
			// until the deadline, never read as an answer.
			attachDone = nil
			continue
		case <-ctx.Done():
			return d.startedDespiteCancel(ctx, id)
		case <-time.After(poll):
		}
		// Back off: a container that starts at once is seen on the first or
		// second observation, and one the daemon is slow to start (a large
		// image's layers, a busy host) is not observed fifty times a second.
		if poll *= 2; poll > startStatePollMax {
			poll = startStatePollMax
		}

		if time.Now().After(deadline) {
			if unobserved != nil {
				return unobserved
			}
			return fmt.Errorf("start container %s: it was still in the created state after %s: %s",
				id, d.startStateTimeout(), strings.TrimSpace(diagnostics.String()))
		}
	}
}

// startStateTimeout is startStateTimeout, or a test's shorter bound.
func (d *DockerRuntime) startStateTimeout() time.Duration {
	if d.startState > 0 {
		return d.startState
	}
	return startStateTimeout
}

// startedDespiteCancel decides what a cancellation that arrives while Start is
// still observing the container means. The workload may already be running —
// the daemon starts it before this loop's next observation — and a running
// workload is owed the cancellation sequence (SIGTERM, the grace period, then
// SIGKILL: AGENTS.md §3.3), which only the caller's cancellation path
// delivers. Returning the cancellation as a start failure instead sent the
// caller to its deferred force-remove, which killed a running container with
// no SIGTERM and no grace. So the state is observed once more, on a context
// that survives the cancellation: a container that has left created is
// reported started, and only one that never did is a cancelled start.
func (d *DockerRuntime) startedDespiteCancel(ctx context.Context, id ContainerID) error {
	observeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout)
	defer cancel()
	if started, err := d.leftCreated(observeCtx, id); err == nil && started {
		return nil
	}
	return ctx.Err()
}

// leftCreated reports whether the daemon has moved the container out of the
// created state.
func (d *DockerRuntime) leftCreated(ctx context.Context, id ContainerID) (bool, error) {
	answer, err := d.control(ctx, "inspect", "--format", "{{.State.Status}}", string(id))
	if err != nil {
		return false, fmt.Errorf("start container %s: observe its state: %w: %w", id, ErrRuntimeStateUnknown, err)
	}
	if answer.code != 0 {
		// A container the engine says is gone never left created here. Any
		// other refusal is the daemon failing to answer, which says nothing
		// about the container (E92 R8-1).
		if d.grammar().inspectGone(answer.said()) {
			return false, nil
		}
		return false, fmt.Errorf("start container %s: observe its state: %w: exit %d: %s",
			id, ErrRuntimeStateUnknown, answer.code, strings.TrimSpace(answer.said()))
	}
	// Named on both sides (runtime_dialect.go). A state on neither list is
	// not read as started: a Wait that raced a container that never started
	// fabricates a success, so an unknown state keeps the gate polling to
	// its deadline.
	status := strings.TrimSpace(answer.stdout)
	return startedStates[status] && !preStartStates[status], nil
}

// maxCLIAnswerBytes bounds what runWithin keeps of each of a CLI command's
// streams. Every answer the Orker reads is far smaller; the boot probes'
// reports are under a megabyte.
const maxCLIAnswerBytes = 16 << 20

// boundedBuffer keeps at most limit bytes, so a workload's stderr cannot make
// a diagnostic copy unbounded.
type boundedBuffer struct {
	mu    sync.Mutex
	buf   []byte
	limit int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if room := b.limit - len(b.buf); room > 0 {
		if len(p) < room {
			room = len(p)
		}
		b.buf = append(b.buf, p[:room]...)
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

const (
	// startStateTimeout bounds how long the daemon may take to move a
	// container out of `created`.
	startStateTimeout = 60 * time.Second
	// startStatePoll is the first gap between state observations; each later
	// gap doubles, up to startStatePollMax. It is a poll of a real condition
	// with a deadline, not a sleep standing in for synchronization.
	startStatePoll    = 20 * time.Millisecond
	startStatePollMax = 200 * time.Millisecond
)

// Signal delivers sig to the container's PID 1.
func (d *DockerRuntime) Signal(ctx context.Context, id ContainerID, sig Signal) error {
	answer, err := d.control(ctx, "kill", "--signal", string(sig), string(id))
	if err != nil {
		return err
	}
	if answer.code != 0 {
		said := answer.said()
		if d.grammar().notRunning(said) {
			// Signalling a container that already exited is the normal race
			// between the grace timer and a well-behaved workload, not a
			// failure.
			return nil
		}
		return fmt.Errorf("signal %s %s: docker exited %d: %s", sig, id, answer.code, said)
	}
	return nil
}

// stopResolutionCache keeps the runtime's own answers (StoppedByUser and the
// dialect) across Wait's final stop reconciliation, so reconciling after the
// late-OOM grace does not ask the runtime twice.
type stopResolutionCache struct {
	stoppedByUserAsked   bool
	stoppedByUserStopped bool
	stoppedByUserKnown   bool
	dialectAsked         bool
	endUnrecorded        bool
}

// resolvedStopState is what Wait puts in ExitStatus's stop fields.
type resolvedStopState struct {
	stopped         bool
	runtimeWentAway bool
	causeUnknown    bool
	causeUnrecorded bool
	watchFailure    *StopWatchFailure
}

func applyStopState(status *ExitStatus, state resolvedStopState) {
	status.StoppedFromOutside = state.stopped
	status.RuntimeWentAway = state.runtimeWentAway
	status.StopCauseUnknown = state.causeUnknown
	status.StopCauseUnrecorded = state.causeUnrecorded
	status.StopWatchFailure = state.watchFailure
}

// resolveStopState turns one stop-watch snapshot into ExitStatus's stop fields.
// It may ask the engine whether it recorded a stop and which dialect it speaks,
// caching both answers. A stream stop that the container's labels cannot
// override is the runtime's own word and wins over an OOM event.
func (d *DockerRuntime) resolveStopState(
	ctx context.Context,
	id ContainerID,
	watch *stopWatch,
	facts containerFacts,
	seen stopSeen,
	cache *stopResolutionCache,
) resolvedStopState {
	streamStopped := watch != nil && seen.stoppedOutside(facts)
	went := false
	if streamStopped && d.runtimeGoneStopsContainers() {
		went = watch.wentAway(ctx, seen, d.runtimeGoneWindow(), d.runtimeGone)
	}
	stopped := streamStopped
	causeUnknown := false
	causeUnrecorded := false
	var watchFailure *StopWatchFailure
	if watch != nil {
		causeUnknown = !stopped && !seen.ended
		watchFailure = watch.failure
		if watchFailure == nil && causeUnknown {
			watchFailure = watch.exitFailure()
		}
	}
	// Where the engine keeps a record of having been asked (stoppedByUserQuery),
	// it answers what the stream did not hear, and an engine that will not
	// answer gives no record.
	if query := d.grammar().stoppedByUserQuery(); query != "" && !stopped {
		if !cache.stoppedByUserAsked {
			cache.stoppedByUserStopped, cache.stoppedByUserKnown = d.stoppedByUser(ctx, id, query)
			cache.stoppedByUserAsked = true
		}
		stopped = cache.stoppedByUserStopped
		causeUnknown = !cache.stoppedByUserKnown
		causeUnrecorded = !cache.stoppedByUserKnown
	}
	// Where nothing records a stop that the stream did not say (endTellsNothing),
	// an end with none heard has no record, and so has one on an engine that
	// cannot be identified, whose words could be either's.
	if d.grammar().stoppedByUserQuery() == "" && !stopped && !causeUnknown {
		if !cache.dialectAsked {
			spoken, err := d.dialect(ctx)
			cache.endUnrecorded = err != nil || spoken.endTellsNothing()
			cache.dialectAsked = true
		}
		causeUnknown = cache.endUnrecorded
		causeUnrecorded = cache.endUnrecorded
	}
	return resolvedStopState{
		stopped:         stopped,
		runtimeWentAway: streamStopped && went,
		causeUnknown:    causeUnknown,
		causeUnrecorded: causeUnrecorded,
		watchFailure:    watchFailure,
	}
}

// Wait blocks until the container exits.
//
// `docker wait` (below) reports PID 1's exit the instant it happens. That is
// a DIFFERENT process from the `docker start --attach` Start registered,
// draining stdout/stderr on its own schedule, and for a fast, high-output
// container the two can finish in either order (see Start's doc comment).
// So before reporting the exit status, Wait joins the attach registered for
// id — the one belonging to THIS Start/Wait pair, via the map keyed by id —
// which is what guarantees every byte the container wrote already reached
// the writers Start was given by the time a caller acts on this result.
func (d *DockerRuntime) Wait(ctx context.Context, id ContainerID) (ExitStatus, error) {
	bin, err := d.bin()
	if err != nil {
		return ExitStatus{}, err
	}
	facts := d.containerFactsFor(id)
	var out bytes.Buffer
	said := &boundedBuffer{limit: 4096}
	cmd := exec.CommandContext(ctx, bin, "wait", string(id))
	cmd.Stdout = &out
	cmd.Stderr = said
	if err := d.children.run(cmd); err != nil {
		return d.waitFailed(ctx, id, facts, fmt.Errorf("wait for container %s: %w: %s", id, err, strings.TrimSpace(said.String())))
	}
	code, err := strconv.Atoi(strings.TrimSpace(out.String()))
	if err != nil {
		return ExitStatus{}, fmt.Errorf("wait for container %s: unreadable status %q: %w",
			id, strings.TrimSpace(out.String()), err)
	}
	status := ExitStatus{Code: int32(code)}
	// Only a non-zero status reads OOMKilled: an exit 0 is the workload's
	// success under the contract even if the runtime's state would say
	// OOMKilled, and the dispatcher names an OOM kill only for a failed exit.
	// A successful container therefore costs no extra inspect. The event
	// stream's oom action is the fallback when this inspect says false or
	// cannot answer; it is applied after the stop watch settles below.
	if status.Code != 0 {
		status.OOMKilled, status.OOMUnknown = d.oomKilled(ctx, id)
	}

	if err := d.joinAttach(ctx, id, &status); err != nil {
		return status, err
	}

	// Once the container is known to have ended, what was said about why. An
	// attempt that took any other way out of this function ends the stream in
	// Remove.
	watch := d.takeWatch(id)
	if watch != nil {
		defer watch.stop()
	}
	var seen stopSeen
	if watch != nil {
		seen = watch.settleWatching(ctx, d.stopWatchSettle())
	}
	var cache stopResolutionCache
	cause := d.resolveStopState(ctx, id, watch, facts, seen, &cache)
	applyStopState(&status, cause)

	// The engine's own oom event is its word when the OOM inspect said false
	// or could not answer. It never overrides a stop from outside or a
	// successful exit, and a missing or failed watch saw nothing. A late oom
	// can race the die event, so wait a bounded grace for it; that grace stops
	// before the task's own deadline. The final snapshot is reconciled after
	// the wait, because a stop or the end can arrive during the same grace.
	if status.Code != 0 && !status.OOMKilled && watch != nil && !cause.stopped {
		seen = watch.waitForOOM(ctx, d.boundedOOMGrace(ctx), facts, d.oomWaitEntered)
		cause = d.resolveStopState(ctx, id, watch, facts, seen, &cache)
		applyStopState(&status, cause)
		if !cause.stopped && seen.oomed {
			status.OOMKilled = true
			status.OOMUnknown = ""
		}
	}

	return status, nil
}

// joinAttach joins the attach registered for id, under stopWatchSettle. An
// attach that has not drained by then is abandoned (it ends with its CLI), and
// one that ended with an error other than the workload's own exit marks the
// attempt's logs incomplete rather than failing the wait. The caller's context
// still ends the join.
func (d *DockerRuntime) joinAttach(ctx context.Context, id ContainerID, status *ExitStatus) error {
	attach := d.takeAttach(id)
	if attach == nil {
		return nil
	}
	within := d.stopWatchSettle()
	timer := time.NewTimer(within)
	defer timer.Stop()
	select {
	case <-attach.done:
		// `docker start --attach` exits with the container's own exit
		// code when attached, so an *exec.ExitError here is simply the
		// workload's non-zero exit reported a second time — already
		// captured in status above — not a failure to drain the copy.
		var exitErr *exec.ExitError
		if attach.err != nil && !errors.As(attach.err, &exitErr) {
			status.LogsIncomplete = fmt.Sprintf("draining its attached output failed: %v", attach.err)
		}
	case <-timer.C:
		status.LogsIncomplete = fmt.Sprintf("its attached output did not drain within %s", within)
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// waitFailed handles a `docker wait` CLI that failed (before it reached the
// runtime, or after its connection broke). It returns a status only when the
// event stream heard the runtime stop the container AND the container's die
// with a known exit code; every other case returns waitErr, which stays
// RUNTIME_REFUSED. The container's labels are part of the evidence's trust:
// Docker copies them over event attributes, so when they carry exitCode or
// signal the die's code is unknown, and a kill's signal counts only without a
// signal label. RuntimeWentAway is attributed only on the Docker engine.
func (d *DockerRuntime) waitFailed(ctx context.Context, id ContainerID, facts containerFacts, waitErr error) (ExitStatus, error) {
	watch := d.takeWatch(id)
	if watch == nil {
		if err := ctx.Err(); err != nil {
			return ExitStatus{}, err
		}
		return ExitStatus{}, waitErr
	}
	defer watch.stop()
	fail := func() (ExitStatus, error) {
		if err := ctx.Err(); err != nil {
			return ExitStatus{}, err
		}
		return ExitStatus{}, waitErr
	}
	// Settle as today: up to stopWatchSettle, ending on the stream's answer,
	// its end, or the caller's context.
	settle := d.stopWatchSettle()
	timer := time.NewTimer(settle)
	select {
	case <-watch.answered:
	case <-timer.C:
	case <-ctx.Done():
	}
	timer.Stop()
	watch.mu.Lock()
	seen := watch.seen
	watch.mu.Unlock()
	stopped := seen.stoppedOutside(facts)
	if !stopped {
		return fail()
	}
	// The stop was heard; wait for the end and its code, up to the stop timeout
	// the create gave the engine plus the settle, or until the stream or the
	// caller's context ends.
	if !seen.ended {
		bound := facts.stopTimeout + settle
		ended := time.NewTimer(bound)
		select {
		case <-watch.endedCh:
		case <-watch.cliDone:
		case <-ctx.Done():
		case <-ended.C:
		}
		ended.Stop()
		watch.mu.Lock()
		seen = watch.seen
		watch.mu.Unlock()
	}
	if !seen.ended || !seen.codeKnown || facts.codeOverridden {
		return fail()
	}
	went := false
	if d.runtimeGoneStopsContainers() {
		went = watch.wentAway(ctx, seen, d.runtimeGoneWindow(), d.runtimeGone)
	}
	status := ExitStatus{
		Code:               seen.code,
		StoppedFromOutside: true,
		RuntimeWentAway:    went,
		WaitFailed:         true,
	}
	if err := d.joinAttach(ctx, id, &status); err != nil {
		return ExitStatus{}, err
	}
	return status, nil
}

// stoppedByUser reads the engine's record of a stop or kill asked of it, and
// whether the engine gave one.
func (d *DockerRuntime) stoppedByUser(ctx context.Context, id ContainerID, query string) (stopped, known bool) {
	answer, err := d.control(ctx, "inspect", "--format", query, string(id))
	if err != nil || answer.code != 0 {
		return false, false
	}
	switch strings.TrimSpace(answer.stdout) {
	case "true":
		return true, true
	case "false":
		return false, true
	default:
		return false, false
	}
}

// usageLocateTimeout bounds finding a container's cgroup for the usage
// sampler: the engine's answer for its pid and the cgroup lookup.
const usageLocateTimeout = 2 * time.Second

// usageStatsReadTimeout bounds one read of the container engine's stats,
// from dial-stdio through the response body: a hung engine or a wrapped CLI
// is killed and reaped when it ends.
const usageStatsReadTimeout = 2 * time.Second

const (
	// engineStatsMaxBody bounds one container's one-shot stats answer.
	engineStatsMaxBody = 64 << 10
	// engineInfoMaxBody bounds the boot proof's /info answer.
	engineInfoMaxBody = 1 << 20
	// engineStatsMaxHeaderBytes bounds any answer's response headers.
	engineStatsMaxHeaderBytes = 8 << 10
	// engineStatsPingMaxBody bounds the proof's /_ping answer.
	engineStatsPingMaxBody = 1 << 10
)

// engineStatsIDPattern is a container's full id, the only shape joined into
// the engine stats path.
var engineStatsIDPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// errEngineStatsRedirect: the new parser refuses redirects, never following
// them to another path.
var errEngineStatsRedirect = errors.New("engine stats: redirects are refused")

// usageLocator is the usage sampler's locate for container id, for orker.usage_source.
//
// Under cgroup it finds the pid from the engine (`inspect {{.State.Pid}}`,
// bounded by usageLocateTimeout) and then the cgroup on host by the engine's
// own leaf (usage_host.go). Under engine it skips the cgroup entirely and
// returns the engine stats reader. Under auto it tries the cgroup first and,
// when no cgroup of a container the engine still reports running is visible,
// moves that attempt to engine stats if the boot proof passed; otherwise the
// fault stays CGROUP_NOT_VISIBLE. A container that is not running reads pid 0,
// which is gone; an engine that does not answer, or answers nonsense, is
// errCgroupRead, which the sampler asks again, never a cgroup this host cannot
// see. One attempt never mixes methods.
func (d *DockerRuntime) usageLocator(id ContainerID, host cgroupHost, source UsageSource) func(context.Context) (cgroupReader, usageMethod, error) {
	return func(ctx context.Context) (cgroupReader, usageMethod, error) {
		if source == UsageSourceEngine {
			if ok, _ := d.engineStatsProofState(); !ok {
				return nil, usageUnmeasured, fmt.Errorf("%w: engine stats was not proven available", errEngineStatsUnavailable)
			}
			return d.engineStatsReader(id), usageEngineStats, nil
		}
		// The dialect is asked once per runtime, on its own bound: a loaded
		// engine can take longer than the locate's to answer `info`, and the
		// locate's deadline once killed the CLI mid-answer.
		spoken, err := d.dialect(ctx)
		if err != nil {
			return nil, usageUnmeasured, fmt.Errorf("%w: the engine's dialect: %v", errCgroupRead, err)
		}
		ctx, cancel := context.WithTimeout(ctx, usageLocateTimeout)
		defer cancel()
		pid, err := d.containerPid(ctx, id)
		if err != nil {
			return nil, usageUnmeasured, err
		}
		read, method, err := host.locate(pid, spoken, string(id))
		if !errors.Is(err, errCgroupNotFound) || pid <= 0 {
			return read, method, err
		}
		// No cgroup of this container's under that pid here: either the
		// container ended between the two reads (its pid freed, or another
		// process's now), or it runs where this Orker cannot see it. Only
		// the second is CGROUP_NOT_VISIBLE, which an operator reads as a
		// namespace fault, so the engine is asked once more which it is.
		again, askErr := d.containerPid(ctx, id)
		switch {
		case askErr != nil:
			return nil, usageUnmeasured, askErr
		case again != pid:
			return nil, usageUnmeasured, fmt.Errorf("pid %d of %s ended before its cgroup was read (the engine now gives %d): %w: %v",
				pid, id, again, errCgroupGone, err)
		}
		if !source.auto() {
			return nil, usageUnmeasured, err
		}
		// auto: the container still runs, so the cgroup is not visible here.
		// If the engine stats route is proven for this Docker dialect, this
		// attempt moves to it; without the proof it keeps CGROUP_NOT_VISIBLE,
		// the fault that made it look.
		if ok, _ := d.engineStatsProofState(); ok && spoken.engineStatsSupported() {
			return d.engineStatsReader(id), usageEngineStats, nil
		}
		return nil, usageUnmeasured, err
	}
}

// engineStatsProofState is the proof learned at boot (and retried since).
func (d *DockerRuntime) engineStatsProofState() (ok bool, memTotal int64) {
	d.usageMu.Lock()
	defer d.usageMu.Unlock()
	return d.engineProof.ok, d.engineProof.memTotal
}

func (d *DockerRuntime) setEngineStatsProof(ok bool, memTotal int64, permanent bool) {
	d.usageMu.Lock()
	d.engineProof = engineStatsProof{ok: ok, memTotal: memTotal, permanent: permanent}
	d.usageMu.Unlock()
}

func (d *DockerRuntime) usageStatsTimeout() time.Duration {
	if d.statsReadTimeout > 0 {
		return d.statsReadTimeout
	}
	return usageStatsReadTimeout
}

// proveUsageEngine proves the engine stats route: the dialect is the Docker
// CLI driving the Docker engine, and dial-stdio answers /_ping and /info. It
// returns permanent true when this dialect can never serve engine stats
// (Podman CLI or engine); any other failure may be retried. Success records
// the engine's MemTotal, against which an unlimited memory cap is recognized.
func (d *DockerRuntime) proveUsageEngine(ctx context.Context) (permanent bool, err error) {
	if ok, _ := d.engineStatsProofState(); ok {
		return false, nil
	}
	spoken, err := d.dialect(ctx)
	if err != nil {
		return false, fmt.Errorf("identify the container engine: %w", err)
	}
	if !spoken.engineStatsSupported() {
		d.setEngineStatsProof(false, 0, true)
		return true, fmt.Errorf("engine stats is available only with the Docker CLI and the Docker engine; this is the %s CLI driving the %s engine",
			spoken.cli, spoken.engine)
	}
	pingCtx, cancelPing := context.WithTimeout(ctx, d.usageStatsTimeout())
	err = d.engineStatsPing(pingCtx)
	cancelPing()
	if err != nil {
		return false, err
	}
	infoCtx, cancelInfo := context.WithTimeout(ctx, d.usageStatsTimeout())
	memTotal, err := d.engineStatsInfoMemTotal(infoCtx)
	cancelInfo()
	if err != nil {
		return false, err
	}
	d.setEngineStatsProof(true, memTotal, false)
	return false, nil
}

// engineStatsPing asks the engine's health endpoint over dial-stdio.
func (d *DockerRuntime) engineStatsPing(ctx context.Context) error {
	body, status, err := d.engineStatsRequest(ctx, "/_ping", engineStatsPingMaxBody)
	if err != nil {
		return fmt.Errorf("GET /_ping over dial-stdio: %w", err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("GET /_ping over dial-stdio answered %d: %s", status, truncateString(strings.TrimSpace(string(body)), 200))
	}
	return nil
}

// engineStatsInfoMemTotal reads the engine's MemTotal from /info over
// dial-stdio; a missing or non-positive value is an error, never zero.
func (d *DockerRuntime) engineStatsInfoMemTotal(ctx context.Context) (int64, error) {
	body, status, err := d.engineStatsRequest(ctx, "/info", engineInfoMaxBody)
	if err != nil {
		return 0, fmt.Errorf("GET /info over dial-stdio: %w", err)
	}
	if status != http.StatusOK {
		return 0, fmt.Errorf("GET /info over dial-stdio answered %d: %s", status, truncateString(strings.TrimSpace(string(body)), 200))
	}
	var info struct {
		MemTotal *int64 `json:"MemTotal"`
	}
	// The engine may add fields to /info; only MemTotal is read, and its
	// absence is an error rather than zero.
	if err := json.Unmarshal(body, &info, json.RejectUnknownMembers(false)); err != nil {
		return 0, fmt.Errorf("GET /info over dial-stdio: decode: %w", err)
	}
	if info.MemTotal == nil || *info.MemTotal <= 0 {
		return 0, fmt.Errorf("GET /info over dial-stdio gave no positive MemTotal")
	}
	return *info.MemTotal, nil
}

// engineStatsReader is the sampler's reader for one attempt measured through
// the engine. Each read has its own bound (usageStatsReadTimeout); the engine
// has no stats after the container exits, so the last sample stands and the
// peak is never exact at the attempt's end.
func (d *DockerRuntime) engineStatsReader(id ContainerID) cgroupReader {
	return func(final bool) (cgroupReading, error) {
		ctx, cancel := context.WithTimeout(context.Background(), d.usageStatsTimeout())
		defer cancel()
		return d.engineStats(ctx, id)
	}
}

// engineStats reads one container's one-shot stats from the engine over the
// CLI's dial-stdio. One read is outstanding per container: a sample that
// arrives while the previous read is still running is skipped
// (errEngineStatsSkipped) and counted by the sampler. All figures are strict:
// a missing or negative value is a read error, never zero; a zero read time or
// a missing container is gone. oomKills is unknown for this method (left 0 and
// never counted as a cgroup kill), so oom_killed rests on the runtime's word
// alone.
func (d *DockerRuntime) engineStats(ctx context.Context, id ContainerID) (cgroupReading, error) {
	if !engineStatsIDPattern.MatchString(string(id)) {
		return cgroupReading{}, fmt.Errorf("%w: %q is not a container's full id", errCgroupRead, id)
	}
	ok, memTotal := d.engineStatsProofState()
	if !ok {
		return cgroupReading{}, fmt.Errorf("%w: engine stats was not proven available", errEngineStatsUnavailable)
	}
	if !d.beginEngineRead(id) {
		return cgroupReading{}, errEngineStatsSkipped
	}
	defer d.endEngineRead(id)

	body, status, err := d.engineStatsRequest(ctx,
		"/containers/"+string(id)+"/stats?stream=false&one-shot=true", engineStatsMaxBody)
	switch {
	case err != nil:
		return cgroupReading{}, fmt.Errorf("%w: engine stats for %s: %v", errCgroupRead, id, err)
	case status == http.StatusNotFound:
		return cgroupReading{}, fmt.Errorf("%w: the engine has no container %s", errCgroupGone, id)
	case status != http.StatusOK:
		return cgroupReading{}, fmt.Errorf("%w: engine stats for %s answered %d", errCgroupRead, id, status)
	}
	return decodeEngineStats(body, string(id), memTotal)
}

func (d *DockerRuntime) beginEngineRead(id ContainerID) bool {
	d.usageMu.Lock()
	defer d.usageMu.Unlock()
	if _, busy := d.engineReads[id]; busy {
		return false
	}
	if d.engineReads == nil {
		d.engineReads = map[ContainerID]struct{}{}
	}
	d.engineReads[id] = struct{}{}
	return true
}

func (d *DockerRuntime) endEngineRead(id ContainerID) {
	d.usageMu.Lock()
	delete(d.engineReads, id)
	d.usageMu.Unlock()
}

// decodeEngineStats strictly decodes a one-shot stats answer for the container
// id: the response's id must equal it, read must parse and be non-zero, and
// CPU, memory usage and memory limit must be present and non-negative.
// memory_stats.max_usage, when present, is the peak read (peakRead); without
// it the peak is the current usage, which the sampler raises to the most it
// saw. A memory limit at or above the engine's MemTotal is recorded as 0 (no
// limit).
func decodeEngineStats(body []byte, id string, memTotal int64) (cgroupReading, error) {
	bad := func(format string, args ...any) (cgroupReading, error) {
		return cgroupReading{}, fmt.Errorf("%w: engine stats: %s", errCgroupRead, fmt.Sprintf(format, args...))
	}
	if !engineStatsIDPattern.MatchString(id) {
		return bad("container id %q is not one full id", truncateString(id, 80))
	}
	var raw struct {
		ID   *string `json:"id"`
		Read *string `json:"read"`
		CPU  *struct {
			CPUUsage *struct {
				TotalUsage *int64 `json:"total_usage"`
			} `json:"cpu_usage"`
		} `json:"cpu_stats"`
		Memory *struct {
			Usage    *int64 `json:"usage"`
			Limit    *int64 `json:"limit"`
			MaxUsage *int64 `json:"max_usage"`
		} `json:"memory_stats"`
	}
	// The engine's stats answer carries more than these fields (name,
	// os_type, pids_stats, blkio_stats, precpu_stats, …); unknown members are
	// ignored, while every field read here is type-checked and required.
	if err := json.Unmarshal(body, &raw, json.RejectUnknownMembers(false)); err != nil {
		return bad("decode: %v", err)
	}
	if raw.ID == nil || *raw.ID != id {
		got := ""
		if raw.ID != nil {
			got = truncateString(*raw.ID, 80)
		}
		return bad("id %q does not match the container %s", got, id)
	}
	if raw.Read == nil || strings.TrimSpace(*raw.Read) == "" {
		return bad("missing read time")
	}
	read, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(*raw.Read))
	if err != nil {
		return bad("read time %q: %v", truncateString(*raw.Read, 80), err)
	}
	if read.IsZero() {
		return cgroupReading{}, fmt.Errorf("%w: the engine reports zero read time for %s", errCgroupGone, id)
	}
	if raw.CPU == nil || raw.CPU.CPUUsage == nil || raw.CPU.CPUUsage.TotalUsage == nil {
		return bad("missing cpu_stats.cpu_usage.total_usage")
	}
	if *raw.CPU.CPUUsage.TotalUsage < 0 {
		return bad("cpu_stats.cpu_usage.total_usage is negative (%d)", *raw.CPU.CPUUsage.TotalUsage)
	}
	if raw.Memory == nil || raw.Memory.Usage == nil {
		return bad("missing memory_stats.usage")
	}
	if *raw.Memory.Usage < 0 {
		return bad("memory_stats.usage is negative (%d)", *raw.Memory.Usage)
	}
	if raw.Memory.Limit == nil {
		return bad("missing memory_stats.limit")
	}
	if *raw.Memory.Limit < 0 {
		return bad("memory_stats.limit is negative (%d)", *raw.Memory.Limit)
	}
	r := cgroupReading{
		cpuSeconds: float64(*raw.CPU.CPUUsage.TotalUsage) / 1e9,
		memory:     *raw.Memory.Usage,
		memoryPeak: *raw.Memory.Usage,
		limit:      *raw.Memory.Limit,
		// oomKills is unknown for this method: it stays 0 and is never
		// reported as a cgroup's count, so oom_killed rests on the runtime's
		// word alone.
	}
	if raw.Memory.MaxUsage != nil {
		if *raw.Memory.MaxUsage < 0 {
			return bad("memory_stats.max_usage is negative (%d)", *raw.Memory.MaxUsage)
		}
		r.memoryPeak, r.peakRead = *raw.Memory.MaxUsage, true
	}
	if memTotal > 0 && r.limit >= memTotal {
		r.limit = 0
	}
	return r, nil
}

// engineStatsRequest makes one GET of path over the CLI's own
// `docker system dial-stdio`: one CLI process per request, through d.bin()
// with the Orker's environment, so the CLI resolves DOCKER_HOST (unix, tcp
// with TLS, ssh), contexts and DOCKER_CONFIG exactly as every other call does.
// The client is hard-bounded: no proxy, no redirects, no keep-alive, 8 KiB of
// response headers, maxBody of body. The CLI process is killed and reaped
// when the request ends or ctx does.
func (d *DockerRuntime) engineStatsRequest(ctx context.Context, path string, maxBody int64) (body []byte, status int, err error) {
	bin, err := d.bin()
	if err != nil {
		return nil, 0, err
	}
	var mu sync.Mutex
	var conns []*stdioConn
	closeConns := func() {
		mu.Lock()
		cs := append([]*stdioConn(nil), conns...)
		mu.Unlock()
		for _, c := range cs {
			_ = c.Close()
		}
	}
	stop := context.AfterFunc(ctx, closeConns)
	defer func() {
		stop()
		closeConns()
	}()
	tr := &http.Transport{
		Proxy:                  nil,
		DisableKeepAlives:      true,
		MaxResponseHeaderBytes: engineStatsMaxHeaderBytes,
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			c, err := d.dialStdioConn(bin)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
			return c, nil
		},
	}
	client := &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errEngineStatsRedirect
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker"+path, nil)
	if err != nil {
		return nil, 0, err
	}
	// Docker's API content negotiation answers null for some endpoints
	// without an Accept header.
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err = io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if int64(len(body)) > maxBody {
		return nil, resp.StatusCode, fmt.Errorf("answer is larger than %d bytes", maxBody)
	}
	return body, resp.StatusCode, nil
}

// dialStdioConn starts one CLI process proxying its stdio to the engine, and
// returns it as a net.Conn. Closing it closes its pipes, kills its process
// group and waits for the process, so no hung CLI outlives its read.
func (d *DockerRuntime) dialStdioConn(bin string) (*stdioConn, error) {
	cmd := exec.Command(bin, "system", "dial-stdio")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	stderr := &boundedBuffer{limit: 4096}
	cmd.Stderr = stderr
	wait, err := d.children.start(cmd)
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}
	return &stdioConn{cmd: cmd, stdin: stdin, stdout: stdout, wait: wait, stderr: stderr}, nil
}

// stdioConn is one dial-stdio CLI process as a net.Conn: reads from its
// stdout, writes to its stdin.
type stdioConn struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	wait   func() error
	stderr *boundedBuffer
	once   sync.Once
	err    error
}

func (c *stdioConn) Read(p []byte) (int, error)  { return c.stdout.Read(p) }
func (c *stdioConn) Write(p []byte) (int, error) { return c.stdin.Write(p) }

// Close closes stdin, kills the CLI's process group and waits for it (reaping
// it), so a hung engine or wrapped CLI leaves no process behind. It is safe to
// call more than once and from several goroutines.
func (c *stdioConn) Close() error {
	c.once.Do(func() {
		_ = c.stdin.Close()
		if c.cmd != nil && c.cmd.Process != nil {
			_ = killProcessGroup(c.cmd.Process.Pid)
		}
		if c.wait != nil {
			c.err = c.wait()
		}
		_ = c.stdout.Close()
	})
	return c.err
}

type stdioAddr string

func (stdioAddr) Network() string { return "stdio" }
func (stdioAddr) String() string  { return "docker" }

func (c *stdioConn) LocalAddr() net.Addr              { return stdioAddr("local") }
func (c *stdioConn) RemoteAddr() net.Addr             { return stdioAddr("engine") }
func (c *stdioConn) SetDeadline(time.Time) error      { return nil }
func (c *stdioConn) SetReadDeadline(time.Time) error  { return nil }
func (c *stdioConn) SetWriteDeadline(time.Time) error { return nil }

// containerPid is the engine's pid for container id, 0 when it is not
// running; an engine that does not answer, or answers nonsense, is
// errCgroupRead.
func (d *DockerRuntime) containerPid(ctx context.Context, id ContainerID) (int, error) {
	answer, err := d.control(ctx, "inspect", "--format", "{{.State.Pid}}", string(id))
	if err != nil {
		return 0, fmt.Errorf("%w: the engine gave no pid for %s: %v", errCgroupRead, id, err)
	}
	if answer.code != 0 {
		return 0, fmt.Errorf("%w: the engine gave no pid for %s (exit %d)", errCgroupRead, id, answer.code)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(answer.stdout))
	if err != nil || pid < 0 {
		return 0, fmt.Errorf("%w: the engine gave pid %q", errCgroupRead, strings.TrimSpace(answer.stdout))
	}
	return pid, nil
}

func (d *DockerRuntime) oomKilled(ctx context.Context, id ContainerID) (killed bool, unknown string) {
	answer, err := d.control(ctx, "inspect", "--format", "{{.State.OOMKilled}}", string(id))
	if err == nil {
		err = refusedBy(answer)
	}
	if err != nil {
		// Not "not killed": the runtime did not say.
		return false, terminalSafe(err.Error(), 512)
	}
	switch strings.TrimSpace(answer.stdout) {
	case "true":
		return true, ""
	case "false":
		return false, ""
	}
	return false, fmt.Sprintf("an unreadable answer %q", terminalSafeShort(answer.stdout))
}

// Remove force-removes the container. Callers pass a DETACHED context: cleanup
// must survive the cancellation that caused it.
//
// It kills the container before it removes it. `rm --force` on a running
// container is not a kill on every runtime: Podman's, behind its CLI and its
// Docker-compatible socket alike, stops the container and waits out its stop
// timeout first — 30 s for a workload that ignores SIGTERM, which is the
// whole of controlTimeout — so a removal could time out, and a boot reap of
// such an orphan cost 30 s each. The kill's own answer decides nothing: a
// container that is not running, or already gone, is what most removals
// meet, and whatever the kill said, the removal's answer is the one reported.
//
// The kill has a short budget of its own (removeKillTimeout) and the removal
// keeps the whole controlTimeout it had before the kill came first: under
// load a kill that ate into a shared budget left the removal too little, and
// a removal cut off at its deadline leaves the daemon removing a container its
// caller has already given up on.
func (d *DockerRuntime) Remove(ctx context.Context, id ContainerID) error {
	d.forgetContainer(id)
	if watch := d.takeWatch(id); watch != nil {
		watch.stop()
	}
	killCtx, cancel := context.WithTimeout(ctx, removeKillTimeout)
	_, _ = d.control(killCtx, "kill", "--signal", string(SIGKILL), string(id))
	cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	answer, err := d.control(ctx, "rm", "--force", "--volumes", string(id))
	if err != nil {
		return err
	}
	if answer.code != 0 && !d.grammar().gone(answer.said()) {
		return fmt.Errorf("remove container %s: docker exited %d: %s", id, answer.code, answer.said())
	}
	return nil
}

// Reap force-removes every container this Orker labelled in a previous life.
//
// This is §5.5 measure 2. It matters because an Orker crash does NOT stop its
// containers: after SIGKILL of the managing process the labelled container was
// still running three seconds later, and so was the --rm control, because --rm
// is daemon-side but fires on container EXIT and a container whose client was
// killed has not exited (§14.17).
func (d *DockerRuntime) Reap(ctx context.Context, orkerID string) (int, error) {
	if orkerID == "" {
		return 0, nil
	}
	answer, err := d.control(ctx, "ps", "--all", "--quiet",
		"--filter", "label=ork.orker="+orkerID)
	if err != nil {
		return 0, err
	}
	if answer.code != 0 {
		return 0, fmt.Errorf("reap: list containers: docker exited %d: %s", answer.code, answer.said())
	}
	var (
		removed  int
		failures []error
		stayed   []ContainerID
	)
	for _, id := range strings.Fields(answer.stdout) {
		// One container that cannot be removed (a removal already in
		// progress, a daemon hiccup) must not leave every other orphan
		// running, so every one is tried and the failures are reported
		// together.
		if err := d.Remove(ctx, ContainerID(id)); err != nil {
			failures = append(failures, fmt.Errorf("reap container %s: %w", id, err))
			stayed = append(stayed, ContainerID(id))
			continue
		}
		removed++
	}
	if len(failures) > 0 {
		return removed, &ReapIncompleteError{Failures: failures, Containers: stayed}
	}
	return removed, nil
}

// ownContainersFormat is one container a line, tab-separated: its id and the
// attempt labels the boot reap releases it by. Spelled as otherContainersFormat
// is, so it needs no dialect either.
const ownContainersFormat = `{{.ID}}` + "\t" + `{{.Label "ork.run"}}` + "\t" + `{{.Label "ork.task"}}` +
	"\t" + `{{.Label "ork.item"}}` + "\t" + `{{.Label "ork.attempt"}}` + "\t" + `{{.Label "ork.source"}}`

// OwnContainers lists the containers labelled with orkerID, with the attempt
// each ran, so the boot reap can release the attempts of the ones it removes.
func (d *DockerRuntime) OwnContainers(ctx context.Context, orkerID string) ([]OwnContainer, error) {
	if orkerID == "" {
		return nil, nil
	}
	answer, err := d.control(ctx, "ps", "--all", "--filter", "label=ork.orker="+orkerID, "--format", ownContainersFormat)
	if err != nil {
		return nil, err
	}
	if answer.code != 0 {
		return nil, fmt.Errorf("list own containers: docker exited %d: %s", answer.code, answer.said())
	}
	return parseOwnContainers(answer.stdout), nil
}

// parseOwnContainers reads ownContainersFormat's answer; a line without its
// six fields, or without an id, is not one of its answers.
func parseOwnContainers(answer string) []OwnContainer {
	var own []OwnContainer
	for _, line := range strings.Split(answer, "\n") {
		fields := strings.Split(strings.TrimRight(line, "\r"), "\t")
		if len(fields) != 6 || fields[0] == "" {
			continue
		}
		own = append(own, OwnContainer{ID: fields[0], RunID: fields[1], TaskID: fields[2], Item: fields[3], Attempt: fields[4], Source: fields[5]})
	}
	return own
}

// The Docker runtime can host a gpu profile.
var _ unitContainerLister = (*DockerRuntime)(nil)

// UnitContainers lists every container labelled ork.units.lock, whichever
// Orker labelled it, for the lock-scoped reap (unit_reap.go).
func (d *DockerRuntime) UnitContainers(ctx context.Context) ([]UnitContainer, error) {
	answer, err := d.control(ctx, "ps", "--all", "--filter", "label="+labelUnitsLock, "--format", unitContainersFormat)
	if err != nil {
		return nil, err
	}
	if answer.code != 0 {
		return nil, fmt.Errorf("list unit containers: docker exited %d: %s", answer.code, answer.said())
	}
	return parseUnitContainers(answer.stdout), nil
}

// otherContainersFormat is one container a line, tab-separated. Its label
// template and its state field are spelled the same by the docker CLI, against
// Docker or Podman's socket, and by the podman CLI (measured on Docker 29.9.2 and
// Podman 5.8.9), so it needs no dialect.
const otherContainersFormat = `{{.ID}}` + "	" + `{{.State}}` + "	" + `{{.Label "ork.orker"}}`

// OtherOrkersContainers lists the containers labelled with an identity other
// than orkerID. It only looks: nothing proves another identity is dead, and it may
// be a live Orker sharing this daemon (Reap).
func (d *DockerRuntime) OtherOrkersContainers(ctx context.Context, orkerID string) ([]OtherOrkerContainer, error) {
	answer, err := d.control(ctx, "ps", "--all", "--filter", "label=ork.orker", "--format", otherContainersFormat)
	if err != nil {
		return nil, err
	}
	if answer.code != 0 {
		return nil, fmt.Errorf("list containers: docker exited %d: %s", answer.code, answer.said())
	}
	return parseOtherContainers(answer.stdout, orkerID), nil
}

// parseOtherContainers reads otherContainersFormat's answer. A line without its
// three fields is not one of its answers, such as a line a CLI wrapper printed,
// and an empty identity is no Orker's.
func parseOtherContainers(answer, orkerID string) []OtherOrkerContainer {
	var others []OtherOrkerContainer
	for _, line := range strings.Split(answer, "\n") {
		fields := strings.SplitN(strings.TrimRight(line, "\r"), "\t", 3)
		if len(fields) != 3 || fields[0] == "" || fields[2] == "" || fields[2] == orkerID {
			continue
		}
		others = append(others, OtherOrkerContainer{ID: fields[0], State: fields[1], Orker: fields[2]})
	}
	return others
}

// ImageLabel reads one label of a local image (`image inspect`), for the
// host-view probe's build check. An image the daemon does not have is an
// error; an image without the label is ok false.
func (d *DockerRuntime) ImageLabel(ctx context.Context, ref, key string) (string, bool, error) {
	answer, overran, err := d.runWithin(ctx, controlTimeout, "image", "inspect", "--format", "{{json .Config.Labels}}", ref)
	if overran || (answer.code != 0 && d.grammar().unreachable(answer.said())) {
		return "", false, fmt.Errorf("%w: image inspect %s: no answer within %s: %s", errEngineUnreachable, ref, controlTimeout, answer.said())
	}
	if err != nil {
		return "", false, err
	}
	if answer.code != 0 {
		return "", false, fmt.Errorf("image inspect %s: exited %d: %s", ref, answer.code, answer.said())
	}
	var labels map[string]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(answer.stdout)), &labels); err != nil {
		return "", false, fmt.Errorf("image inspect %s: decode its labels: %w", ref, err)
	}
	value, ok := labels[key]
	return value, ok, nil
}

// ImageRunsAsRoot reports whether a local image's configuration declares the root
// user, or none, which is root.
func (d *DockerRuntime) ImageRunsAsRoot(ctx context.Context, ref string) (bool, error) {
	answer, overran, err := d.runWithin(ctx, controlTimeout, "image", "inspect", "--format", "{{json .Config.User}}", ref)
	if overran || (answer.code != 0 && d.grammar().unreachable(answer.said())) {
		return false, fmt.Errorf("%w: image inspect %s: no answer within %s: %s", errEngineUnreachable, ref, controlTimeout, answer.said())
	}
	if err != nil {
		return false, err
	}
	if answer.code != 0 {
		return false, fmt.Errorf("image inspect %s: exited %d: %s", ref, answer.code, answer.said())
	}
	var user string
	if err := json.Unmarshal([]byte(strings.TrimSpace(answer.stdout)), &user); err != nil {
		return false, fmt.Errorf("image inspect %s: decode its user: %w", ref, err)
	}
	name, _, _ := strings.Cut(user, ":")
	return name == "" || name == "root" || strings.Trim(name, "0") == "", nil
}

// LocalDaemon is nil when nothing in this Orker's environment points its CLI
// at a daemon other than this host's own: DOCKER_HOST and CONTAINER_HOST, if
// set, name a unix socket, and no context or connection is chosen. It names
// a variable and never its value, which can carry a remote's user or
// credentials. A CLI whose configuration file chooses a remote context is
// not seen here; the probe container that follows sees what it is given.
func (d *DockerRuntime) LocalDaemon() error {
	for _, name := range []string{"DOCKER_HOST", "CONTAINER_HOST"} {
		if v := os.Getenv(name); v != "" && !strings.HasPrefix(v, "unix://") {
			return fmt.Errorf("%s names a daemon that is not a unix socket on this host", name)
		}
	}
	if v := os.Getenv("DOCKER_CONTEXT"); v != "" && v != "default" {
		return errors.New("DOCKER_CONTEXT chooses a context other than the default one")
	}
	if os.Getenv("CONTAINER_CONNECTION") != "" {
		return errors.New("CONTAINER_CONNECTION chooses a remote connection")
	}
	return nil
}

// endpointVars point a CLI at a daemon or at a container store: the docker
// CLI's host, context and configuration directory (which holds its current
// context), and the podman CLI's remote connection and storage.
var endpointVars = []string{"DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG",
	"CONTAINER_HOST", "CONTAINER_CONNECTION", "CONTAINERS_STORAGE_CONF"}

// runtimeOwnEnv is the environment the CLI this Orker drives reads as its
// own. The CLI runs with the Orker's environment, so it is the Orker's own,
// and the secret floor admits none of it (security_profile.go, "The Orker's
// own sources"): the daemon it reaches, its registry credentials
// (DOCKER_AUTH_CONFIG, REGISTRY_AUTH_FILE), its TLS client key
// (DOCKER_CERT_PATH), a remote engine's SSH identity and passphrase
// (CONTAINER_SSHKEY, CONTAINER_PASSPHRASE), and its configuration.
// DOCKER_* and CONTAINERS_* are the two CLIs' own prefixes; CONTAINER_ is a
// common word, so only the podman CLI's names in it are listed. A pull may
// run a registry credential helper (ecr-login, gcr, acr), which reads the
// cloud credentials of the environment it inherits — the Orker's — so
// AWS_*, AZURE_*, GOOGLE_APPLICATION_CREDENTIALS and the gcloud SDK's
// CLOUDSDK_* are the Orker's own too. The object store's client reads AWS_* as
// well when ORK_S3_ACCESS_KEY and ORK_S3_SECRET_KEY are unset.
var runtimeOwnEnv = []ownName{
	{"DOCKER_*", "its container CLI's settings, DOCKER_*"},
	{"CONTAINERS_*", "its container CLI's settings, CONTAINERS_*"},
	{"CONTAINER_HOST", "its container CLI's settings"},
	{"CONTAINER_CONNECTION", "its container CLI's settings"},
	{"CONTAINER_SSHKEY", "its container CLI's settings"},
	{"CONTAINER_PASSPHRASE", "its container CLI's settings"},
	{"REGISTRY_AUTH_FILE", "its container CLI's settings"},
	{"AWS_*", "its registry credential helpers' settings, AWS_*"},
	{"AZURE_*", "its registry credential helpers' settings, AZURE_*"},
	{"GOOGLE_APPLICATION_CREDENTIALS", "its registry credential helpers' settings"},
	{"CLOUDSDK_*", "its registry credential helpers' settings, CLOUDSDK_*"},
}

// engineStateWhy is why the engine's state directories are the Orker's own.
const engineStateWhy = "its container engine's state"

// EngineState asks the engine where it keeps its state (stateQuery), wherever
// its own settings put it, as paths of the Orker's own: a state directory
// moved off the defaults runtimeOwnPaths lists still holds every container's
// writable layer, which a task writes. The question is bounded by
// controlTimeout. It returns every directory the engine named that the Orker
// can hold, and beside them an error, naming the engine settings to check,
// when the engine could not be asked, did not answer in time, or named
// nothing the Orker can hold or something else too.
func (d *DockerRuntime) EngineState(ctx context.Context) ([]OwnPath, error) {
	return d.engineStateWithin(ctx, controlTimeout)
}

// engineStateWithin is EngineState with the whole question — which engine it
// is, and where it keeps its state — bounded by one within.
func (d *DockerRuntime) engineStateWithin(ctx context.Context, within time.Duration) ([]OwnPath, error) {
	check := d.grammar().stateSettings()
	askCtx, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	timedOut := func() bool { return askCtx.Err() != nil && ctx.Err() == nil }
	spoken, overran, err := d.dialectWithin(askCtx, within)
	switch {
	case overran || timedOut():
		return nil, fmt.Errorf("the container engine did not say which engine it is within %s, so where it keeps "+
			"its state is not known (check %s)", within, check)
	case err != nil:
		return nil, fmt.Errorf("ask where the container engine keeps its state (check %s): %w", check, err)
	}
	check = spoken.stateSettings()
	query := spoken.stateQuery()
	answer, overran, err := d.runWithin(askCtx, within, "info", "--format", query)
	switch {
	case overran || timedOut():
		return nil, fmt.Errorf("the container engine did not answer `%s info --format %q` within %s (check %s)",
			spoken.cli, query, within, check)
	case err != nil:
		return nil, fmt.Errorf("ask where the container engine keeps its state (check %s): %w", check, err)
	case answer.code != 0:
		return nil, fmt.Errorf("ask where the container engine keeps its state (check %s): %s info --format %q exited %d: %s",
			check, spoken.cli, query, answer.code, answer.said())
	}
	dirs, refused := statePaths(answer.stdout)
	if len(dirs) == 0 {
		return nil, fmt.Errorf("the container engine named no directory the orker can hold as its state (check %s): "+
			"%s info --format %q answered %q", check, spoken.cli, query, truncateString(strings.TrimSpace(answer.stdout), 200))
	}
	paths := make([]OwnPath, 0, len(dirs))
	for _, dir := range dirs {
		paths = append(paths, OwnPath{Path: dir, Why: engineStateWhy})
	}
	if len(refused) > 0 {
		quoted := make([]string, 0, len(refused))
		for _, line := range refused {
			quoted = append(quoted, strconv.Quote(line))
		}
		return paths, fmt.Errorf("the container engine also named %s, which is no directory the orker can hold "+
			"as its state (check %s)", truncateString(strings.Join(quoted, ", "), 200), check)
	}
	return paths, nil
}

// runtimeOwnPaths are the files the CLI and the engine behind it hold as
// their own, where getenv places them: the CLI's registry credentials (the
// docker CLI's config.json and its older ~/.dockercfg, the podman CLI's
// auth.json, rootful podman's under /run/containers) and its credential
// helpers' cloud credentials and tokens — the gcloud SDK's and the Azure
// CLI's configuration directories wherever CLOUDSDK_CONFIG and
// AZURE_CONFIG_DIR move them, the token and credential files the gcloud
// SDK's CLOUDSDK_AUTH_* settings name, and an Azure client certificate — the
// daemon's TLS client key, the SSH identity a remote engine
// (DOCKER_HOST=ssh://…, a podman connection) authenticates with, and the
// engine's own state — images, layers and every container's log, other
// tasks' among them. The docker CLI's home directory is listed even when
// DOCKER_CONFIG moves it, because the podman CLI falls back to it for
// credentials.
func runtimeOwnPaths(getenv func(string) string) []OwnPath {
	var paths []OwnPath
	add := func(path, why string) {
		if path != "" {
			paths = append(paths, OwnPath{Path: path, Why: why})
		}
	}
	const creds, state = "its container CLI's credentials", engineStateWhy
	for _, name := range []string{"DOCKER_CONFIG", "DOCKER_CERT_PATH", "REGISTRY_AUTH_FILE", "CONTAINER_SSHKEY",
		"AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE", "AWS_WEB_IDENTITY_TOKEN_FILE",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "GOOGLE_APPLICATION_CREDENTIALS", "CLOUDSDK_CONFIG",
		"CLOUDSDK_AUTH_ACCESS_TOKEN_FILE", "CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE",
		"AZURE_FEDERATED_TOKEN_FILE", "AZURE_CONFIG_DIR", "AZURE_CLIENT_CERTIFICATE_PATH"} {
		add(getenv(name), creds)
	}
	add("/run/containers", creds)
	for _, dir := range []string{"/var/lib/docker", "/var/lib/containerd", "/var/lib/containers", "/run/docker", "/run/containerd"} {
		add(dir, state)
	}
	if dir := getenv("XDG_RUNTIME_DIR"); dir != "" {
		add(filepath.Join(dir, "containers"), creds)
	}
	config, data := getenv("XDG_CONFIG_HOME"), getenv("XDG_DATA_HOME")
	if home := getenv("HOME"); home != "" {
		for _, dir := range []string{".docker", ".dockercfg", ".ssh", ".aws", ".azure"} {
			add(filepath.Join(home, dir), creds)
		}
		if config == "" {
			config = filepath.Join(home, ".config")
		}
		if data == "" {
			data = filepath.Join(home, ".local", "share")
		}
	}
	if config != "" {
		add(filepath.Join(config, "containers"), creds)
		add(filepath.Join(config, "gcloud"), creds)
	}
	if data != "" {
		add(filepath.Join(data, "docker"), state)
		add(filepath.Join(data, "containers"), state)
	}
	return paths
}

// Endpoint names, without asking it, the daemon this runtime's commands
// reach: the CLI's grammar and binary, and every variable that points either
// CLI elsewhere. `orkctl task run` keys the containers of a run that is gone
// on it, so one run never settles the leftovers of a run on another daemon.
// A setting that does not parse is named as it was given.
func (d *DockerRuntime) Endpoint() string {
	cli, err := d.cli()
	if err != nil {
		cli = "unparsed:" + d.CLI + "|" + os.Getenv(CLIVar)
	}
	bin, err := d.bin()
	if err != nil {
		bin = "unparsed:" + d.Bin + "|" + os.Getenv(DockerBinVar)
	}
	parts := []string{"cli=" + cli, "bin=" + bin}
	for _, name := range endpointVars {
		parts = append(parts, name+"="+os.Getenv(name))
	}
	return strings.Join(parts, "\n")
}

// Describe reports the runtime's identity for DescribeOrker.
//
// The answer is process-lifetime data — the daemon's version and whether it is
// rootless do not change under a running Orker — and DescribeOrker is the pool
// liveness probe, asked several times per submit. So the first SUCCESSFUL
// answer is kept and every later call returns it without spawning a process. A
// failure is not kept: a daemon that comes up after the Orker did is still seen
// on the next call.
func (d *DockerRuntime) Describe(ctx context.Context) (RuntimeInfo, error) {
	d.mu.Lock()
	if d.described != nil {
		info := *d.described
		d.mu.Unlock()
		return info, nil
	}
	d.mu.Unlock()

	spoken, err := d.dialect(ctx)
	if err != nil {
		// What the CLI setting alone says, so a transient failure does not
		// change what a pool reads about this Orker's posture.
		grammar := d.grammar()
		return RuntimeInfo{Name: grammar.engine, CLI: grammar.cli, Seccomp: grammar.seccompName()}, err
	}
	// The engine's name, not the CLI's: a docker CLI against Podman's socket
	// runs every container on Podman.
	info := RuntimeInfo{Name: spoken.engine, CLI: spoken.cli, Rootless: spoken.rootless, Seccomp: spoken.seccompName()}
	answer, err := d.control(ctx, "version", "--format", "{{.Server.Version}}")
	if err != nil {
		return info, err
	}
	if answer.code != 0 {
		return info, fmt.Errorf("%s version: exited %d: %s", spoken.cli, answer.code, answer.said())
	}
	info.Version = strings.TrimSpace(answer.stdout)
	d.mu.Lock()
	kept := info
	d.described = &kept
	d.mu.Unlock()
	return info, nil
}

// RunBootProbe runs the boot probe's container once, to its end, and hands
// back what it wrote on stdout and the container's name; the exited container
// is the caller's to remove. The spec is built by the dispatcher exactly as a
// task's is (bootProbeSpec), and its flags are rendered by the same function
// a task's `create` is, so what the daemon refuses or weakens here it would
// refuse or weaken for every task. What the output says is judged by the
// caller, not here: that judgement is about Linux, not about this CLI.
//
// It has four ways to fail, each its own thing: the probe's image is not
// available (ErrProbeImageUnavailable); the daemon was too slow
// (ErrProbeTimedOut): it did not answer the image inspect within the probe's
// budget, or did not start the container within it on either of two
// attempts, whether it said nothing or said its own deadline had passed; the
// daemon refused a bind in its own words (ErrNotBindable); and the daemon
// refused the container for any other reason within the budget, or the
// container exited non-zero (ErrPostureRefused). An Orker that is stopped
// meanwhile gets the context's own error.
func (d *DockerRuntime) RunBootProbe(ctx context.Context, spec ContainerSpec) (BootProbeRun, error) {
	// Every step of the probe that waits on the daemon is bounded by the
	// probe's budget and not by controlTimeout, which is meant for
	// bookkeeping: under load a daemon has needed more than 30 s to answer
	// even the cheapest question, and a daemon that is silent has told the
	// probe nothing about the image or the root.
	budget := d.bindProbeTimeout()
	image := spec.Image

	// The engine first, because the argument vector depends on it. A CLI
	// setting that names no CLI, or an engine that cannot be identified, is
	// a runtime that cannot be given a task's posture.
	spoken, overran, err := d.dialectWithin(ctx, budget)
	switch {
	case ctx.Err() != nil:
		return BootProbeRun{}, fmt.Errorf("the boot probe was interrupted: %w", ctx.Err())
	case overran:
		return BootProbeRun{}, probeTimedOut(fmt.Sprintf("say which engine it is and whether it is rootless (`version`, `info`) within %s", budget), nil, nil)
	case err != nil && d.grammar().unreachable(err.Error()):
		return BootProbeRun{}, fmt.Errorf("%w: %w: %w", ErrPostureRefused, errEngineUnreachable, err)
	case err != nil:
		return BootProbeRun{}, fmt.Errorf("%w: %w", ErrPostureRefused, err)
	}
	// A spec this CLI cannot render is refused before anything waits on the
	// daemon: no retry changes it.
	if _, err := dockerContainerFlags(spec, containerName(spec.Labels["ork.task"]), spoken); err != nil {
		return BootProbeRun{}, fmt.Errorf("%w: %w", ErrPostureRefused, err)
	}

	// The probe image is fetched first, under the PULL timeout rather than the
	// probe run's budget an implicit pull would spend, and a failure to fetch
	// it is its own error: a slow or rate-limited registry is not a work
	// root the daemon cannot bind, and naming it as one sends an operator to
	// the wrong fix.
	present, overran, err := d.imagePresent(ctx, budget, image)
	switch {
	case ctx.Err() != nil:
		return BootProbeRun{}, fmt.Errorf("the boot probe was interrupted: %w", ctx.Err())
	case overran:
		return BootProbeRun{}, probeTimedOut(fmt.Sprintf("answer `docker image inspect %s` within %s", image, budget), nil, nil)
	case err != nil:
		return BootProbeRun{}, fmt.Errorf("%w: the bind probe image %s: %w", ErrProbeImageUnavailable, image, err)
	}
	if !present {
		answer, err := d.controlWithin(ctx, d.pullTimeout(), "pull", "--quiet", image)
		if err != nil {
			return BootProbeRun{}, fmt.Errorf("%w: the bind probe image %s could not be pulled: %w",
				ErrProbeImageUnavailable, image, err)
		}
		if answer.code != 0 && spoken.unreachable(answer.said()) {
			return BootProbeRun{}, fmt.Errorf("%w: %w: pull %s: docker exited %d: %s",
				ErrProbeImageUnavailable, errEngineUnreachable, image, answer.code, answer.said())
		}
		if answer.code != 0 {
			return BootProbeRun{}, fmt.Errorf("%w: the bind probe image %s could not be pulled: docker exited %d: %s",
				ErrProbeImageUnavailable, image, answer.code, answer.said())
		}
	}

	return d.runProbeContainer(ctx, spec, spoken, budget, false)
}

// StartBootProbe starts spec's container detached (`run --detach`) and
// hands back its name: the boot probe's SIGTERM container, which the dispatcher
// then cancels as a task's container is cancelled and removes. It runs after
// RunBootProbe has passed, so the engine is known and the image is local, and
// its run has RunBootProbe's budget, retry and classification, and its errors
// are RunBootProbe's. The flags are a task's, rendered by the same function
// `create` uses.
func (d *DockerRuntime) StartBootProbe(ctx context.Context, spec ContainerSpec) (BootProbeRun, error) {
	budget := d.bindProbeTimeout()
	spoken, overran, err := d.dialectWithin(ctx, budget)
	switch {
	case ctx.Err() != nil:
		return BootProbeRun{}, fmt.Errorf("the boot probe was interrupted: %w", ctx.Err())
	case overran:
		return BootProbeRun{}, probeTimedOut(fmt.Sprintf("say which engine it is and whether it is rootless (`version`, `info`) within %s", budget), nil, nil)
	case err != nil:
		return BootProbeRun{}, fmt.Errorf("%w: %w", ErrPostureRefused, err)
	}
	if _, err := dockerContainerFlags(spec, containerName(spec.Labels["ork.task"]), spoken); err != nil {
		return BootProbeRun{}, fmt.Errorf("%w: %w", ErrPostureRefused, err)
	}
	return d.runProbeContainer(ctx, spec, spoken, budget, true)
}

// runProbeContainer runs a boot probe's container, attached to its end or
// detached once it has started, and hands back its name and its stdout
// (empty for one started detached).
//
// The container is never left to the daemon's --rm. A successful run hands it
// to the caller, who removes it. Every other ending removes the attempt's
// container here, whatever the attempt left: a run cut off between the
// daemon's create and its start leaves a container that was created and never
// started, which --rm would never remove because it fires only when a
// container exits. Each removal is best effort, on a context of its own, and
// one the daemon refuses is named in the error, or, when a later attempt
// succeeds, handed back with the run: that container is what an operator
// looks for. A daemon still finishing a create the CLI gave up on
// can make one after the removal; it carries the Orker's identity
// (probeContainerSpec), which the next boot under that identity reaps.
func (d *DockerRuntime) runProbeContainer(
	ctx context.Context, spec ContainerSpec, spoken dialect, budget time.Duration, detached bool,
) (BootProbeRun, error) {
	verb := []string{"run"}
	if detached {
		verb = []string{"run", "--detach"}
	}
	// The daemon quotes the paths it was given, and none of them is a word
	// about the daemon's own deadlines: neither a bind's source nor the probe
	// directory and the work root it lies in.
	var sources []string
	for _, m := range spec.Mounts {
		sources = append(sources, m.Source, filepath.Dir(m.Source), filepath.Dir(filepath.Dir(m.Source)))
	}

	// The run is the one step of the probe that waits on the daemon to create
	// and start a container. An attempt that overruns the budget, or that the
	// daemon ends with a deadline error of its own, is tried once more:
	// whether the daemon is slow is a fact about the moment, and whether the
	// root binds is not. Any other failure within the budget is the daemon's
	// answer, and it is final.
	var attempts []string
	var leftovers []ProbeLeftover
	var failed BootProbeRun
	tries := bindProbeAttempts
	if len(spec.CDIDevices) > 0 {
		// A second run would share the unit with a first that could not be
		// removed; the unit probe's own next pass is the retry.
		tries = 1
	}
	for attempt := 1; attempt <= tries; attempt++ {
		name := containerName(spec.Labels["ork.task"])
		flags, _ := dockerContainerFlags(spec, name, spoken)
		answer, overran, runErr := d.runWithin(ctx, budget, append(verb, flags...)...)
		if runErr == nil && answer.code == 0 {
			run := BootProbeRun{Container: ContainerID(name), Leftovers: leftovers}
			if !detached {
				run.Stdout = answer.stdout
			}
			return run, nil
		}
		// Read before the removal, which takes time of its own: a stop that
		// lands during it does not turn the daemon's answer into one.
		stopped := ctx.Err()
		if err := d.Remove(context.WithoutCancel(ctx), ContainerID(name)); err != nil {
			leftovers = append(leftovers, ProbeLeftover{Container: ContainerID(name), Err: err})
		}
		said := truncateString(answer.said(), 2000)
		var final error
		switch {
		case stopped != nil:
			// The Orker is stopping, which is neither a slow daemon nor an
			// unbindable root; Boot reports it as the interruption it is.
			final = fmt.Errorf("the boot probe was interrupted: %w", stopped)
		case overran:
			attempts = append(attempts, fmt.Sprintf("attempt %d: no answer within %s", attempt, budget))
		case runErr != nil:
			final = fmt.Errorf("%w: run the boot probe's container: %w", ErrPostureRefused, runErr)
		case spoken.unbindable(said):
			final = fmt.Errorf("%w: docker exited %d: %s", ErrNotBindable, answer.code, said)
		case saysDeadline(said, sources...):
			attempts = append(attempts, fmt.Sprintf("attempt %d: the daemon answered %q", attempt, truncateString(said, 300)))
		case spoken.unreachable(said):
			final = fmt.Errorf("%w: %w: docker exited %d: %s", ErrPostureRefused, errEngineUnreachable, answer.code, said)
		default:
			final = fmt.Errorf("%w: the runtime would not run the boot probe's container, which is built as a task's is: "+
				"docker exited %d: %s", ErrPostureRefused, answer.code, said)
		}
		// What the container said before its run ended, for a caller that can
		// tell by it that it did start.
		failed = BootProbeRun{Stdout: answer.stdout, Leftovers: leftovers}
		if final != nil {
			return failed, probeLeftovers(final, leftovers)
		}
	}
	return failed, probeTimedOut(fmt.Sprintf("start the probe container within %s on each of %d attempts", budget, tries),
		attempts, leftoverTexts(leftovers))
}

// probeLeftovers adds to a refusal of the probe the containers it could not
// remove.
func probeLeftovers(err error, leftovers []ProbeLeftover) error {
	if len(leftovers) == 0 {
		return err
	}
	return fmt.Errorf("%w. A probe container could not be removed and may remain: %s", err,
		strings.Join(leftoverTexts(leftovers), "; "))
}

// leftoverTexts is each leftover's removal error, naming its container.
func leftoverTexts(leftovers []ProbeLeftover) []string {
	texts := make([]string, 0, len(leftovers))
	for _, left := range leftovers {
		text := left.Err.Error()
		if !strings.Contains(text, string(left.Container)) {
			text = fmt.Sprintf("%s: %s", left.Container, text)
		}
		texts = append(texts, text)
	}
	return texts
}

// probeTimedOut is the refusal of a daemon that was too slow: what it did not
// do, what each attempt saw, and any container that could not be removed. It
// says in the same breath that the work root is not the finding, and names the
// setting that raises the budget.
func probeTimedOut(didNot string, attempts, leftovers []string) error {
	var msg strings.Builder
	fmt.Fprintf(&msg, "the container daemon did not %s", didNot)
	if len(attempts) > 0 {
		fmt.Fprintf(&msg, " (%s)", strings.Join(attempts, "; "))
	}
	fmt.Fprintf(&msg, ". That does not show that the work root cannot be bound, only that the daemon is slow or unresponsive; "+
		"raise %s if it is only slow", BindProbeTimeoutVar)
	if len(leftovers) > 0 {
		fmt.Fprintf(&msg, ". A probe container could not be removed and may remain: %s", strings.Join(leftovers, "; "))
	}
	return fmt.Errorf("%w: %s", ErrProbeTimedOut, msg.String())
}

// saysDeadline reports whether the daemon's answer to the probe's run says that
// a deadline of its own passed (its containerd could not start the shim in
// time, a socket timed out), which is a slow daemon and not a finding about
// the root. The daemon quotes the paths it was given, so they are cut out
// before the words are looked for: a work root named "timeouts" is not a
// daemon that timed out.
func saysDeadline(answer string, paths ...string) bool {
	for _, path := range paths {
		if path != "" {
			answer = strings.ReplaceAll(answer, path, "")
		}
	}
	lowered := strings.ToLower(answer)
	for _, words := range []string{"deadline exceeded", "timed out", "timeout"} {
		if strings.Contains(lowered, words) {
			return true
		}
	}
	return false
}

// bindProbeAttempts is how many times the boot bind probe runs its container
// when the daemon overruns the probe's budget: the first try and one retry.
const bindProbeAttempts = 2

// BindProbeImage is the image the boot probe runs: alpine 3.24, the base of
// the first-party images, at the index digest they pin.
//
// It is qualified with its registry because a short name is resolved by the
// runtime's own search list, and Podman's enforcing short-name mode with more
// than one search registry refuses one, which refused boot. It is pinned to a
// digest because it is what the probe's checks were measured with: the probe
// needs a POSIX shell, cat, sed and env, and a tag that moved could take any
// of them away. It runs no workload code and produces no commit.
const BindProbeImage = "docker.io/library/alpine:3.24@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf"

func containerName(taskID string) string {
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Sprintf("ork-%s-%d", safeNameComponent(taskID), time.Now().UnixNano())
	}
	return fmt.Sprintf("ork-%s-%s", safeNameComponent(taskID), hex.EncodeToString(suffix[:]))
}

// safeNameComponent renders a task id into Docker's name grammar
// ([a-zA-Z0-9][a-zA-Z0-9_.-]*), so a stray container is traceable to its task.
func safeNameComponent(raw string) string {
	var b strings.Builder
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '.', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('-')
		}
	}
	cleaned := strings.TrimLeft(b.String(), "-._")
	if len(cleaned) > 40 {
		cleaned = cleaned[:40]
	}
	if cleaned == "" {
		return "task"
	}
	return cleaned
}

func isExitErr(err error) bool {
	var exitErr *exec.ExitError
	return errors.As(err, &exitErr)
}

func exitCodeOf(err error) int {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return -1
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// dockerMemory renders a resource quantity in the spelling `docker --memory`
// accepts.
//
// The CONTRACT spells memory the Kubernetes way — "4Gi", "512Mi" (§9.3,
// ResourceRequest) — and Docker does not understand it: `--memory 4Gi` is
// rejected outright with `invalid suffix: 'gi'`. Docker's own suffixes are
// b/k/m/g, and its binary/decimal meanings do not line up with Kubernetes'
// either, so translating suffix-to-suffix would quietly change the number.
//
// Rendering the exact BYTE COUNT avoids both problems: a plain integer is
// unambiguous to Docker and is exactly what the request asked for. Found by
// TestIntegration_DispatcherRunsAReferenceImageEndToEnd, where every container
// was refused before it started.
//
// This translation belongs here and nowhere else. AGENTS.md §5 requires the
// OCI runtime boundary to stay clean, and a runtime's flag grammar is the
// runtime's business: a future Podman or containerd implementation renders the
// same contract quantity its own way.
func dockerMemory(raw string) string {
	bytes, err := quantity.ParseMemory(raw)
	if err != nil || !quantity.ByteCount(bytes) {
		// The policy already validated this, so a parse failure here means
		// the two disagree. Pass it through and let the daemon say so rather
		// than silently substituting a limit nobody asked for.
		return raw
	}
	return strconv.FormatInt(int64(bytes), 10)
}

// dockerCPUs renders a CPU quantity as the decimal `docker --cpus` accepts.
//
// The contract also allows the Kubernetes millicpu spelling ("500m"), which
// Docker does not parse. 500m is 0.5 CPUs.
func dockerCPUs(raw string) string {
	cpus, err := quantity.ParseCPU(raw)
	if err != nil || !quantity.PositiveFinite(cpus) {
		return raw
	}
	return strconv.FormatFloat(cpus, 'f', -1, 64)
}

// cpuReadsAsUnlimited reports whether a cpu quantity parses to a number that
// is no limit to the runtime: zero, negative, NaN or infinite. A quantity
// that does not parse is not judged here; the daemon refuses it by name.
func cpuReadsAsUnlimited(raw string) bool {
	cpus, err := quantity.ParseCPU(raw)
	return err == nil && !quantity.PositiveFinite(cpus)
}

// memoryReadsAsUnlimited is cpuReadsAsUnlimited for memory: a quantity that
// parses to less than one byte, or to more than an int64 holds, is not a
// byte count the runtime can be handed.
func memoryReadsAsUnlimited(raw string) bool {
	bytes, err := quantity.ParseMemory(raw)
	return err == nil && !quantity.ByteCount(bytes)
}

// KillChildren kills every CLI process this runtime started and has not yet
// waited for, with its process group, and reports how many it signalled. It is
// the Orker's last act on a third stop signal; the containers they drove are
// left to the daemon, and the next boot's reap removes them.
func (d *DockerRuntime) KillChildren() int { return d.children.killAll() }

// serviceNetworkIDPattern is a service network's id as the runtime names it.
var serviceNetworkIDPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// dockerNetworkFor is --network's value: the mode, or a service network's id.
func dockerNetworkFor(spec ContainerSpec) string {
	if spec.Network == NetworkService {
		return spec.ServiceNetworkID
	}
	return spec.Network
}

// ServiceNetworkLabel marks every network the Orker makes for a service, so
// its boot reaps what an earlier process left.
const ServiceNetworkLabel = "ork.service"

// serviceNetworkNamePattern is a name the Orker gives a service network.
var serviceNetworkNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,127}$`)

// ServiceBridgePrefix begins the name of every service network's bridge
// interface, so that one host firewall rule on it (iifname "orksvc*")
// closes the host's own listeners to service networks and to nothing else
// (docs/DEPLOY.md, "Source hosts").
const ServiceBridgePrefix = "orksvc"

// serviceBridgeName is a service network's bridge interface: the prefix and
// nine hex digits of its name's hash, 15 bytes, the kernel's limit.
func serviceBridgeName(network string) string {
	sum := sha256.Sum256([]byte(network))
	return ServiceBridgePrefix + hex.EncodeToString(sum[:])[:9]
}

// ErrServiceNetworkUnsupported is a runtime that cannot make a service's
// network cut off from every other: the docker CLI against the Podman
// engine, whose Docker-compatible API does not apply Podman's isolate
// option. Such an Orker hosts no service; the Podman CLI against the same
// engine does.
var ErrServiceNetworkUnsupported = errors.New("service networks on the Podman engine need the podman CLI (" + CLIVar +
	"=podman): its Docker-compatible API does not keep a network apart from the others")

// ReachControlFromInside says where the reach probe's positive control
// asks its listeners from. A rootless engine leaves the host no route to a
// container's address, so the control asks each listener from a container on
// its own network, which the Podman engine does not keep apart from itself;
// otherwise the Orker asks them from the host.
func (d *DockerRuntime) ReachControlFromInside(ctx context.Context) (bool, error) {
	spoken, err := d.dialect(ctx)
	if err != nil {
		return false, err
	}
	return spoken.rootless, nil
}

// HostAlias is the name this runtime gives its containers for the host, ""
// for none (dialect.hostAlias): the reach probe asks the host's listeners at
// it too.
func (d *DockerRuntime) HostAlias(ctx context.Context) (string, error) {
	spoken, err := d.dialect(ctx)
	if err != nil {
		return "", err
	}
	return spoken.hostAlias(), nil
}

// ServiceNetworksRefused is ErrServiceNetworkUnsupported for a runtime that
// cannot make a service's network cut off from the others, nil otherwise.
func (d *DockerRuntime) ServiceNetworksRefused(ctx context.Context) error {
	spoken, err := d.dialect(ctx)
	if err != nil {
		return err
	}
	if spoken.cli != CLIPodman && spoken.engine == CLIPodman {
		return ErrServiceNetworkUnsupported
	}
	return nil
}

// serviceNetworkIDArgs reads a network's id by its name: the podman CLI
// answers `network create` with the name.
func serviceNetworkIDArgs(name string) []string {
	return []string{"network", "inspect", "--format", "{{.Id}}", name}
}

// serviceNetworkArgs is `network create` for a network of a service's own
// (14 §7). It is a bridge that routes out through the host's address
// translation, because a service reaches its broker, wherever the host can
// route; it is never internal and never the host's. It is cut off from
// every other network: Docker separates its bridges from each other and
// from its default one by itself, and is also told to keep containers on
// one network apart; Podman separates nothing unless told, so it is told
// strictly, which keeps it from its default network too. What the host
// itself exposes at the network's gateway is not assumed either way: the
// reach probe's second and third questions measure it.
func serviceNetworkArgs(x dialect, name string, labels map[string]string) ([]string, error) {
	if !serviceNetworkNamePattern.MatchString(name) {
		return nil, fmt.Errorf("create service network: %q is not a name", name)
	}
	if x.cli != CLIPodman && x.engine == CLIPodman {
		return nil, ErrServiceNetworkUnsupported
	}
	args := []string{"network", "create", "--driver", "bridge", "--ipv6=false"}
	if x.cli == CLIPodman {
		args = append(args, "--interface-name", serviceBridgeName(name))
	} else {
		args = append(args, "-o", "com.docker.network.bridge.name="+serviceBridgeName(name))
	}
	if x.engine == CLIPodman {
		args = append(args, "-o", "isolate=strict")
	} else {
		args = append(args, "-o", "com.docker.network.bridge.enable_icc=false")
	}
	args = append(args, "--label", ServiceNetworkLabel+"=1")
	for _, key := range sortedKeys(labels) {
		if !plainArgument(key) || !plainArgument(labels[key]) || strings.Contains(key, "=") {
			return nil, fmt.Errorf("create service network %s: label %q is not plain", name, key)
		}
		args = append(args, "--label", key+"="+labels[key])
	}
	return append(args, name), nil
}

// CreateServiceNetwork makes a network of a service's own
// (serviceNetworkArgs); labels mark it. It returns the network's id.
func (d *DockerRuntime) CreateServiceNetwork(ctx context.Context, name string, labels map[string]string) (string, error) {
	spoken, err := d.dialect(ctx)
	if err != nil {
		return "", fmt.Errorf("create service network %s: %w", name, err)
	}
	args, err := serviceNetworkArgs(spoken, name, labels)
	if err != nil {
		return "", err
	}
	answer, err := d.control(ctx, args...)
	if err == nil {
		err = refusedBy(answer)
	}
	if err != nil {
		return "", fmt.Errorf("create service network %s: %w", name, err)
	}
	id := strings.TrimSpace(answer.stdout)
	if spoken.cli == CLIPodman {
		// The podman CLI answers with the name it was given; the id is read
		// back, so everything after this names the network by id.
		byName, err := d.control(ctx, serviceNetworkIDArgs(name)...)
		if err == nil {
			err = refusedBy(byName)
		}
		if err != nil {
			return "", fmt.Errorf("create service network %s: read its id: %w", name, err)
		}
		id = strings.TrimSpace(byName.stdout)
	}
	if !serviceNetworkIDPattern.MatchString(id) {
		return "", fmt.Errorf("create service network %s: the runtime answered %q, not a network id", name, terminalSafeShort(id))
	}
	// An engine may ignore an option rather than refuse it: the network is
	// read back, and one that is not what was asked for is removed.
	inspected, err := d.control(ctx, serviceNetworkInspectArgs(spoken, id)...)
	if err == nil {
		err = refusedBy(inspected)
	}
	if err == nil {
		err = verifyServiceNetwork(spoken, inspected.stdout)
	}
	if err != nil {
		if rmErr := d.RemoveServiceNetwork(context.WithoutCancel(ctx), id); rmErr != nil {
			err = errors.Join(err, rmErr)
		}
		return "", fmt.Errorf("create service network %s: %w", name, err)
	}
	return id, nil
}

// serviceNetworkInspectArgs reads back what makes a service network cut
// off: its options, whether it is internal, whether it has IPv6. The two
// CLIs name the last field differently.
func serviceNetworkInspectArgs(x dialect, id string) []string {
	ipv6 := "{{.EnableIPv6}}"
	if x.cli == CLIPodman {
		ipv6 = "{{.IPv6Enabled}}"
	}
	return []string{"network", "inspect", "--format", "{{json .Options}}|{{.Internal}}|" + ipv6, id}
}

// verifyServiceNetwork checks what serviceNetworkInspectArgs read: the
// isolation option the engine was given, not internal, no IPv6.
func verifyServiceNetwork(x dialect, raw string) error {
	parts := strings.Split(strings.TrimSpace(raw), "|")
	if len(parts) != 3 {
		return fmt.Errorf("the runtime's account of the network did not read")
	}
	var options map[string]string
	if err := json.Unmarshal([]byte(parts[0]), &options); err != nil {
		return fmt.Errorf("the runtime's account of the network's options did not read")
	}
	key, want := "com.docker.network.bridge.enable_icc", "false"
	if x.engine == CLIPodman {
		key, want = "isolate", "strict"
	}
	switch {
	case options[key] != want:
		return fmt.Errorf("the runtime did not keep %s=%s, so the network would not be cut off", key, want)
	case x.engine != CLIPodman && !strings.HasPrefix(options["com.docker.network.bridge.name"], ServiceBridgePrefix):
		return fmt.Errorf("the runtime did not name the network's bridge %s…, which the host's firewall rule matches", ServiceBridgePrefix)
	case parts[1] != "false":
		return fmt.Errorf("the network is internal: a service could reach nothing outside it")
	case parts[2] != "false":
		return fmt.Errorf("the network has IPv6, which nothing of a service network accounts for")
	}
	return nil
}

// ErrNoContainerAddress is a container on its runtime's default network
// that has no address another container could dial (rootless Podman's
// user-mode network): nothing there can be reached, or asked, by address.
var ErrNoContainerAddress = errors.New("the container has no address on its default network")

// ContainerAddress is a running container's IPv4 address on one network:
// a service network by its id, or a runtime network by its name ("bridge"
// for the default one). The reach probe dials its canaries at it.
func (d *DockerRuntime) ContainerAddress(ctx context.Context, id ContainerID, network string) (string, error) {
	if !plainArgument(string(id)) || (network != "" && !plainArgument(network)) {
		return "", fmt.Errorf("inspect container: %q on %q is not a container and a network", id, network)
	}
	answer, err := d.control(ctx, "inspect", "--type", "container", "--format", "{{json .NetworkSettings.Networks}}", string(id))
	if err == nil {
		err = refusedBy(answer)
	}
	if err != nil {
		return "", fmt.Errorf("inspect container %s: %w", id, err)
	}
	return parseContainerAddress(answer.stdout, network)
}

// parseContainerAddress reads `.NetworkSettings.Networks` for one network,
// matched by its id or its name.
func parseContainerAddress(raw, network string) (string, error) {
	var nets map[string]struct {
		NetworkID string `json:"NetworkID"`
		IPAddress string `json:"IPAddress"`
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "null" || trimmed == "{}" {
		// A container on a runtime's user-mode network (rootless Podman's
		// default) is on no network another container can reach.
		return "", ErrNoContainerAddress
	}
	if err := json.Unmarshal([]byte(trimmed), &nets); err != nil || nets == nil {
		return "", fmt.Errorf("the runtime's networks of a container did not decode")
	}
	for name, n := range nets {
		// "" is the container's only network: the default one, whatever the
		// runtime calls it ("bridge" on Docker, "podman" on Podman).
		if network == "" && len(nets) != 1 {
			return "", fmt.Errorf("the container is on %d networks, not one", len(nets))
		}
		if network != "" && name != network && n.NetworkID != network {
			continue
		}
		if network == "" && n.IPAddress == "" {
			return "", ErrNoContainerAddress
		}
		ip := net.ParseIP(n.IPAddress)
		if ip == nil || ip.To4() == nil || ip.IsUnspecified() || ip.IsLoopback() {
			return "", fmt.Errorf("the container has no IPv4 address on network %s", terminalSafeShort(network))
		}
		return ip.String(), nil
	}
	return "", fmt.Errorf("the container is not on network %s", terminalSafeShort(network))
}

// NetworkGateway is a network's IPv4 gateway: the address by which its
// containers reach their host. A network with more than one IPv4 range
// answers with its first; a service network has one.
func (d *DockerRuntime) NetworkGateway(ctx context.Context, network string) (string, error) {
	if !plainArgument(network) {
		return "", fmt.Errorf("inspect network: %q is not a network", network)
	}
	spoken, err := d.dialect(ctx)
	if err != nil {
		return "", fmt.Errorf("inspect network %s: %w", terminalSafeShort(network), err)
	}
	answer, err := d.control(ctx, "network", "inspect", "--format", networkGatewayFormat(spoken), network)
	if err == nil {
		err = refusedBy(answer)
	}
	if err != nil {
		return "", fmt.Errorf("inspect network %s: %w", terminalSafeShort(network), err)
	}
	return parseNetworkGateway(answer.stdout)
}

// networkGatewayFormat reads a network's gateways: the docker CLI names
// them under IPAM, the podman CLI under its subnets.
func networkGatewayFormat(x dialect) string {
	if x.cli == CLIPodman {
		return "{{range .Subnets}}{{.Gateway}} {{end}}"
	}
	return "{{range .IPAM.Config}}{{.Gateway}} {{end}}"
}

func parseNetworkGateway(raw string) (string, error) {
	for _, f := range strings.Fields(raw) {
		if ip := net.ParseIP(f); ip != nil && ip.To4() != nil && !ip.IsUnspecified() && !ip.IsLoopback() {
			return ip.String(), nil
		}
	}
	return "", fmt.Errorf("the network has no IPv4 gateway")
}

// RemoveServiceNetwork removes a service network; one already gone is
// removed.
func (d *DockerRuntime) RemoveServiceNetwork(ctx context.Context, id string) error {
	if !serviceNetworkIDPattern.MatchString(id) {
		return fmt.Errorf("remove service network: %q is not a network id", id)
	}
	answer, err := d.control(ctx, "network", "rm", id)
	switch {
	case err != nil:
		return fmt.Errorf("remove service network %s: %w", id, err)
	case answer.code == 0, networkGone(id, answer.said()):
		return nil
	}
	return fmt.Errorf("remove service network %s: %w", id, refusedBy(answer))
}

// networkGone recognizes the engine's word that network id itself no longer
// exists, and nothing else a refusal might also say was not found: Docker's
// "No such network: id" and "network id not found", Podman's "unable to find
// network with name or ID id: network not found".
func networkGone(id, said string) bool {
	said = strings.TrimSpace(said)
	return containsFold(said, "no such network") ||
		containsFold(said, "network "+id+" not found") ||
		containsFold(said, "unable to find network with name or id "+id)
}

// ListServiceNetworks lists the ids of the service networks carrying label
// (key=value).
func (d *DockerRuntime) ListServiceNetworks(ctx context.Context, label string) ([]string, error) {
	answer, err := d.control(ctx, "network", "ls", "-q", "--no-trunc", "--filter", "label="+ServiceNetworkLabel, "--filter", "label="+label)
	if err == nil {
		err = refusedBy(answer)
	}
	if err != nil {
		return nil, fmt.Errorf("list service networks: %w", err)
	}
	var ids []string
	for _, line := range strings.Fields(answer.stdout) {
		if serviceNetworkIDPattern.MatchString(line) {
			ids = append(ids, line)
		}
	}
	return ids, nil
}

// ContainerPid is the host pid of a running container's first process,
// which the Orker opens a process handle on before it opens the container's
// answer filesystem.
func (d *DockerRuntime) ContainerPid(ctx context.Context, id ContainerID) (int, error) {
	answer, err := d.control(ctx, "inspect", "--type", "container", "--format", "{{.State.Pid}}", string(id))
	if err != nil {
		return 0, fmt.Errorf("inspect container %s: %w", id, err)
	}
	if answer.code != 0 {
		// Gone is the engine's answer about the container; any other
		// refusal is an engine that did not answer, which says nothing of it.
		if d.grammar().inspectGone(answer.said()) {
			return 0, fmt.Errorf("inspect container %s: %w: %s", id, errNoRunningProcess, terminalSafeShort(strings.TrimSpace(answer.said())))
		}
		return 0, fmt.Errorf("inspect container %s: exit %d: %s", id, answer.code, terminalSafeShort(strings.TrimSpace(answer.said())))
	}
	pid, err := strconv.Atoi(strings.TrimSpace(answer.stdout))
	if err != nil {
		return 0, fmt.Errorf("inspect container %s: an unreadable process id %q", id, terminalSafeShort(answer.stdout))
	}
	if pid <= 0 {
		return 0, fmt.Errorf("inspect container %s: %w", id, errNoRunningProcess)
	}
	return pid, nil
}

// errNoRunningProcess is a container the engine answered for that has no
// running process: it is gone, or it has stopped.
var errNoRunningProcess = errors.New("no running process")

func terminalSafeShort(s string) string { return terminalSafe(s, 80) }

// refusedBy is the daemon's refusal of a command the CLI ran, quoting its
// words, or nil for an answer it gave. control reports only a CLI that could
// not be run: a refusal is an exit code, which every caller asks here
// rather than read a later step's failure, or a success, in its place.
func refusedBy(answer cliAnswer) error {
	if answer.code == 0 {
		return nil
	}
	return fmt.Errorf("exit %d: %s", answer.code, terminalSafe(answer.said(), 512))
}

// terminalSafe is s cut to n bytes with its control characters replaced.
func terminalSafe(s string, n int) string {
	if len(s) > n {
		s = s[:n]
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return '?'
		}
		return r
	}, s)
}

// DefaultRuntime asks the engine for its default OCI runtime and where its
// binary is (runtimeQuery).
func (d *DockerRuntime) DefaultRuntime(ctx context.Context) (runtimeFacts, error) {
	askCtx, cancel := context.WithTimeout(ctx, controlTimeout)
	defer cancel()
	spoken, _, err := d.dialectWithin(askCtx, controlTimeout)
	if err != nil {
		return runtimeFacts{}, fmt.Errorf("ask the container engine for its default runtime: %w", err)
	}
	query := spoken.runtimeQuery()
	answer, overran, err := d.runWithin(askCtx, controlTimeout, "info", "--format", query)
	switch {
	case overran || askCtx.Err() != nil:
		return runtimeFacts{}, fmt.Errorf("the container engine did not answer `%s info --format %q` within %s", spoken.cli, query, controlTimeout)
	case err != nil:
		return runtimeFacts{}, fmt.Errorf("ask the container engine for its default runtime: %w", err)
	case answer.code != 0:
		return runtimeFacts{}, fmt.Errorf("`%s info --format %q` exited %d: %s", spoken.cli, query, answer.code, answer.said())
	}
	return spoken.parseRuntimeFacts(answer.stdout)
}

var _ defaultRuntimeAsker = (*DockerRuntime)(nil)
var _ cdiSpecDirsAsker = (*DockerRuntime)(nil)

// CDISpecDirs asks the engine which directories it reads CDI specs from. The
// docker CLI reports them; the podman CLI does not, so its documented defaults
// are returned with reported false and the Orker says so.
func (d *DockerRuntime) CDISpecDirs(ctx context.Context) (dirs []string, reported bool, err error) {
	askCtx, cancel := context.WithTimeout(ctx, controlTimeout)
	defer cancel()
	spoken, _, err := d.dialectWithin(askCtx, controlTimeout)
	if err != nil {
		return nil, false, fmt.Errorf("ask the container engine for its CDI spec directories: %w", err)
	}
	if spoken.cli == CLIPodman {
		return slices.Clone(DefaultCDISpecDirs), false, nil
	}
	answer, overran, err := d.runWithin(askCtx, controlTimeout, "info", "--format", "{{json .CDISpecDirs}}")
	switch {
	case overran || askCtx.Err() != nil:
		return nil, false, fmt.Errorf("the container engine did not answer `%s info --format {{json .CDISpecDirs}}` within %s", spoken.cli, controlTimeout)
	case err != nil:
		return nil, false, fmt.Errorf("ask the container engine for its CDI spec directories: %w", err)
	case answer.code != 0:
		// Fails closed: an engine that exits non-zero on the question is not
		// one that reports nothing (that is a null or empty answer, below), and
		// its directories are not known to be the defaults.
		return nil, false, fmt.Errorf("`%s info --format {{json .CDISpecDirs}}` exited %d: %s", spoken.cli, answer.code, answer.said())
	}
	text := strings.TrimSpace(answer.stdout)
	if text == "" || text == "null" || text == "<no value>" {
		return slices.Clone(DefaultCDISpecDirs), false, nil
	}
	if err := json.Unmarshal([]byte(text), &dirs); err != nil {
		return nil, false, fmt.Errorf("the container engine answered %q for its CDI spec directories: %w", truncateString(text, 200), err)
	}
	return dirs, true, nil
}

// StateVolumeLabel marks every state volume the Orker makes for a provider
// session, so the boot reap finds them; StateHolderLabel names, on the
// holder container, the volume it holds.
const (
	StateVolumeLabel = "ork.service.state"
	StateHolderLabel = "ork.state.volume"
)

// stateVolumeNamePattern is a provider volume's name, a session's state
// (ork-state-…) or an operation's answer (ork-answer-…): the Orker makes it,
// so it holds no character a mount's option list or the CLI could read as
// more.
var stateVolumeNamePattern = regexp.MustCompile(`^ork-(state|answer)-[a-z0-9-]{1,100}$`)

// stateVolumeArgs is `volume create` for a provider session's state mount
// (provider-contract.md D1): a tmpfs of the local driver, bounded in bytes
// and inodes, owned by the Orker's uid, and with nothing on it executable.
// Docker mounts such a volume when its first user starts and unmounts it,
// contents and all, when its last user stops (S4's spike, 2026-12-01), so
// a holder container keeps it mounted for the session's life
// (provider_state.go). The podman CLI takes the same options, which it
// passes to mount(8) as Docker's local driver does, with one difference of
// owner (stateVolumeOwner); the podman workflow's tests prove that spelling.
func stateVolumeArgs(x dialect, name string, spec StateVolumeSpec, labels map[string]string) ([]string, error) {
	if !stateVolumeNamePattern.MatchString(name) {
		return nil, fmt.Errorf("create state volume: %q is not a state volume's name", name)
	}
	if spec.Bytes <= 0 || spec.Inodes <= 0 || spec.UID < 0 || spec.GID < 0 {
		return nil, errors.New("create state volume: a state volume has a size, an inode count and an owner")
	}
	args := []string{"volume", "create", "--driver", "local", "--opt", "type=tmpfs", "--opt", "device=tmpfs",
		"--opt", "o=" + stateVolumeOptions(x.stateVolumeOwner(spec)), "--label", StateVolumeLabel + "=1"}
	for _, key := range sortedKeys(labels) {
		if !plainArgument(key) || !plainArgument(labels[key]) || strings.Contains(key, "=") {
			return nil, fmt.Errorf("create state volume %s: label %q is not plain", name, key)
		}
		args = append(args, "--label", key+"="+labels[key])
	}
	return append(args, name), nil
}

func stateVolumeOptions(spec StateVolumeSpec) string {
	return fmt.Sprintf("size=%d,nr_inodes=%d,mode=0700,uid=%d,gid=%d,nosuid,nodev,noexec", spec.Bytes, spec.Inodes, spec.UID, spec.GID)
}

// verifyStateVolume holds what the engine reports of a volume it made
// (`volume inspect --format '{{json .Options}}'`) to what was asked: an
// engine may ignore an option rather than refuse it.
func verifyStateVolume(x dialect, raw string, spec StateVolumeSpec) error {
	spec = x.stateVolumeOwner(spec)
	var opts struct {
		Type   string `json:"type"`
		Device string `json:"device"`
		O      string `json:"o"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(raw)), &opts); err != nil {
		return fmt.Errorf("the state volume's options do not read: %s", terminalSafeShort(raw))
	}
	if opts.Type != "tmpfs" || opts.Device != "tmpfs" || !sameOptions(opts.O, stateVolumeOptions(spec)) {
		return fmt.Errorf("the state volume is not the tmpfs asked for: type %q, device %q, options %q",
			terminalSafeShort(opts.Type), terminalSafeShort(opts.Device), terminalSafeShort(opts.O))
	}
	return nil
}

// sameOptions compares two mount option lists as sets: an engine may write
// back what it was given in another order.
func sameOptions(a, b string) bool {
	as, bs := strings.Split(a, ","), strings.Split(b, ",")
	slices.Sort(as)
	slices.Sort(bs)
	return slices.Equal(as, bs)
}

// CreateStateVolume makes a provider session's state volume and reads it
// back; one that is not what was asked for is removed.
func (d *DockerRuntime) CreateStateVolume(ctx context.Context, name string, spec StateVolumeSpec, labels map[string]string) error {
	spoken, err := d.dialect(ctx)
	if err != nil {
		return fmt.Errorf("create state volume %s: %w", name, err)
	}
	args, err := stateVolumeArgs(spoken, name, spec, labels)
	if err != nil {
		return err
	}
	// control reports only a CLI that could not be run: a refusal is an
	// exit code, and is the daemon's words, never a later step's error.
	created, err := d.control(ctx, args...)
	if err != nil {
		// A create that was not answered may yet have made the volume: it is
		// removed if it was, under a bound of its own, and otherwise carries
		// the Orker's label for the boot reap.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout)
		if rmErr := d.RemoveStateVolume(cleanup, name); rmErr != nil {
			err = errors.Join(err, rmErr)
		}
		cancel()
		return fmt.Errorf("create state volume %s: %w", name, err)
	}
	if err := refusedBy(created); err != nil {
		// Refused: nothing was made, and a volume of that name, if any, is
		// not this create's to remove.
		return fmt.Errorf("create state volume %s: %w", name, err)
	}
	inspected, err := d.control(ctx, "volume", "inspect", "--format", "{{json .Options}}", name)
	switch {
	case err != nil:
	case inspected.code != 0:
		err = fmt.Errorf("inspect it: %w", refusedBy(inspected))
	default:
		err = verifyStateVolume(spoken, inspected.stdout, spec)
	}
	if err != nil {
		if rmErr := d.RemoveStateVolume(context.WithoutCancel(ctx), name); rmErr != nil {
			err = errors.Join(err, rmErr)
		}
		return fmt.Errorf("create state volume %s: %w", name, err)
	}
	return nil
}

// RemoveStateVolume removes a state volume, and everything a session kept
// on it; one already gone is removed. It is never forced: the podman CLI's
// --force also removes the containers that use the volume, and a holder is
// removed by its own call, never as a side effect.
func (d *DockerRuntime) RemoveStateVolume(ctx context.Context, name string) error {
	if !stateVolumeNamePattern.MatchString(name) {
		return fmt.Errorf("remove state volume: %q is not a state volume's name", name)
	}
	answer, err := d.control(ctx, "volume", "rm", name)
	switch {
	case err != nil:
		return fmt.Errorf("remove state volume %s: %w", name, err)
	case answer.code == 0, containsFold(answer.said(), "no such volume"):
		return nil
	}
	return fmt.Errorf("remove state volume %s: %w", name, refusedBy(answer))
}

// ListStateVolumes lists the names of the state volumes carrying label
// (key=value).
func (d *DockerRuntime) ListStateVolumes(ctx context.Context, label string) ([]string, error) {
	answer, err := d.control(ctx, "volume", "ls", "-q", "--filter", "label="+StateVolumeLabel, "--filter", "label="+label)
	if err != nil {
		return nil, fmt.Errorf("list state volumes: %w", err)
	}
	if err := refusedBy(answer); err != nil {
		return nil, fmt.Errorf("list state volumes: %w", err)
	}
	var names []string
	for _, line := range strings.Fields(answer.stdout) {
		if stateVolumeNamePattern.MatchString(line) {
			names = append(names, line)
		}
	}
	return names, nil
}
