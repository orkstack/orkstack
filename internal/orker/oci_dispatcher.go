package orker

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/logstream"
)

// System artifact names. They live in ExecuteTaskResult.system_artifacts,
// which is a SEPARATE field from artifacts, so a workload artifact named
// stdout.log cannot collide with the platform's (§3.6).
const (
	StdoutLogName = "stdout.log"
	StderrLogName = "stderr.log"
)

// undecodableRereadDelay is the backoff before the single in-attempt reread of
// an undecodable commit (§5.4).
//
// The reread needs no cross-attempt state, which is the whole point: the Orker
// is stateless and disposable, a retry may land on a different host, and
// Temporal's attempt counter counts every failure cause rather than
// consecutive undecodable reads. A truncated read is a read-time artifact, so
// one immediate reread separates it from genuine corruption without any
// carrier at all.
const undecodableRereadDelay = 250 * time.Millisecond

// OCIDispatcher runs every activity: there is one implementation, and an
// activity is an image.
type OCIDispatcher struct {
	// Runtime is the only Docker-aware seam in the repository.
	Runtime ContainerRuntime
	// profiles is what this Orker offers and audited (profile_gate.go);
	// nil offers no profile.
	profiles *profileState
	// gpu is this Orker's gpu profile and its held lock (dispatch_units.go);
	// nil offers none.
	gpu atomic.Pointer[gpuOffer]
	// identity is the task identity self-check (identity_support.go), nil
	// for an Orker that reaches no engine: it then serves no identity, and
	// refuses a task that holds one.
	identity atomic.Pointer[IdentitySupport]
	// identityStorage is where this Orker makes identity files, chosen at
	// boot; nil for an Orker that serves no identity.
	identityStorage atomic.Pointer[identityStorageChoice]
	// secretsStorage is where attempts' secrets lie, chosen at boot on
	// every Orker (secrets_storage.go).
	secretsStorage atomic.Pointer[identityStorageChoice]
	// storageProbe reads the host for remakeStorage; nil is the host itself.
	storageProbe func() identityStorageProbe
	// identityMint asks the engine for an attempt's identity tokens, and
	// identityConfig is the Orker's identity settings; both nil for an Orker
	// that reaches no engine.
	identityMint identityMintFunc
	// localIdentity is a local run's stand-ins (UseLocalIdentity). Nil on an
	// Orker.
	localIdentity *LocalIdentity
	// resultCommit is the engine's CommitResult, for a run whose results the
	// engine records (recorded_results.go); recordClockFor and recordDrawFor
	// replace the host's clocks and the retry rule's draw in tests.
	resultCommit   resultCommitFunc
	recordClockFor identityClock
	recordDrawFor  func() float64
	identityConfig *IdentityConfig

	// providers are the providers this Orker declares, with the bounds its
	// attempts share (SetProviders).
	providers           provider.Set
	providerLimiters    map[string]*provider.Limiter
	providerCallTimeout time.Duration
	// providerResults is how this Orker's last call to each provider ended,
	// by name (providerCalled): memory only, gone with the process.
	providerResultsMu sync.Mutex
	providerResults   map[string]*orkstackv1.ProviderResult
	// identityDirMu serialises the making of this Orker's own identity
	// directory by its attempts, should the host have cleared it.
	identityDirMu sync.Mutex
	// LogUnmasked is orker.log.mask_secrets turned off: a task's secrets are
	// not masked in its logs. The zero value masks.
	LogUnmasked bool
	// AllowSecretValues is orker.values.refuse_secrets turned off: a
	// values.json holding one of the task's secrets is not refused. The zero
	// value refuses.
	AllowSecretValues bool
	// valuesFinder, when set, builds the values check's automaton in place of
	// logstream.NewSecretFinder: a test's way to fail it.
	valuesFinder func([]logstream.NamedValue) (*logstream.SecretFinder, error)
	// Store holds artifacts, values.json and the captured streams.
	Store artifacts.Store
	// Commits holds the durable completion records. Its Create is
	// create-if-absent, and that conditional is the arbitration point of the
	// whole protocol.
	Commits artifacts.CommitStore
	// Records is what an awaited or a composed upstream of a run whose results
	// the engine records is staged from. Nil stages none.
	Records RecordReader
	// Refs predicts the ArtifactRef a Put would return, with no I/O, so step 4
	// can bound the projected commit BEFORE any byte is uploaded (§5.4).
	Refs artifacts.RefPredictor
	// Logs is where a task attempt's live output is streamed while it runs.
	Logs artifacts.LogStore
	// Attempts is where the immutable per-attempt record goes at the end of
	// every attempt — the durable answer to "what did attempt 1 do", which
	// Temporal discards when it schedules attempt 2. Nil writes nothing,
	// exactly like Logs and Commits, and the write is best-effort on every
	// path: a record that cannot be stored is logged, never a task failure.
	Attempts artifacts.AttemptStore
	// Claims allocates each attempt's ordinal ({n}.claim) and releases it
	// ({n}.released) beside the records (docs/STORAGE.md, "Attempt
	// ordinals"). Nil numbers attempts as Temporal does and writes neither:
	// orkctl task run and orkctl activity test have no attempt store.
	Claims artifacts.AttemptClaimer
	// Interruptions hears each typed interruption this Orker emitted or
	// declined (ork.orker.interruption_emission). Nil tells nobody.
	Interruptions InterruptionObserver
	// Stopping reports whether this Orker's stop has begun, for the typed
	// interruptions that depend on it (emission.go). Nil is never stopping.
	Stopping func() bool
	// listed overrides how an attempt reads the types its retry policy
	// lists; nil reads activity.Info.RetryPolicy (listedTypes). A test seam:
	// the SDK's test environment leaves the policy out of the info.
	listed func(context.Context) []string
	// inspectDevice overrides what the host says a profile's device path is
	// at the profile check and the rechecks before create and start; nil reads the host
	// (inspectHostDevice). A test seam: a device that changes between the two
	// is a fault no host produces on demand.
	inspectDevice func(string) (hostDevice, error)
	// AttemptRecords hears of every attempt record of an earlier release this
	// Orker meets (ork.orker.attempt_record_legacy). Nil tells nobody.
	AttemptRecords AttemptRecordObserver
	// Identities hears what an attempt of a run that holds an identity met
	// (ork.identity.*, ork.result.*). Nil tells nobody.
	Identities IdentityObserver
	// Memos is where cached tasks' memos live. Nil means this Orker reuses
	// nothing and writes no memo: every cached attempt is a MISS
	// (MEMO_STORE_ABSENT) and runs, exactly like Commits being nil disables
	// adoption.
	Memos artifacts.MemoStore
	// Namespaces is the set this Orker serves (ORK_ORKER_NAMESPACES). Its
	// zero value serves every namespace and checks nothing. Otherwise a task
	// of any other namespace, or whose input names a commit outside
	// CommitRoot or of another namespace, is refused NAMESPACE_NOT_SERVED
	// before the attempt opens its log (refuseNamespace); Commits and Memos
	// are scoped to the same set by the caller (artifacts.ScopeCommits,
	// artifacts.ScopeMemos), so no other read reaches another namespace's.
	Namespaces artifacts.Namespaces
	// CommitRoot is the store root every commit uri this Orker accepts lies
	// under (artifacts.CommitRoot); read only while Namespaces is a list.
	CommitRoot string
	// LogOpts bounds that stream.
	LogOpts LogOptions
	// Policy is the Orker-local half of §9.
	Policy SecurityPolicy
	// WorkRoot is the parent of every per-attempt directory.
	WorkRoot string
	// OrkerID identifies this Orker. It labels every container, and it is the
	// startup reaper's key: it is how an Orker recognizes its own previous
	// life's containers (§5.5).
	OrkerID string
	// BuildID is ORK_BUILD_ID, recorded on every commit.
	BuildID string
	// EnvAllowlist limits which variables the `env` template helper reads.
	EnvAllowlist map[string]struct{}
	// LayoutRoot is where embedded OCI image layouts live (§4.6). Empty
	// disables the embedded-layout fallback; cmd/orker fills it from
	// ORK_ORKER_IMAGE_LAYOUT.
	LayoutRoot string
	// HeartbeatInterval is how often an attempt's heartbeat loop ticks. Zero
	// means DefaultHeartbeatInterval.
	HeartbeatInterval time.Duration
	// UsageSampleInterval is how often an attempt's usage sampler reads its
	// container's cgroup after the ramp (orker.usage_sample_interval). Zero
	// disables measuring: every attempt's usage is then DISABLED.
	UsageSampleInterval time.Duration
	// UsageEngineCgroup is orker.usage_engine_cgroup: where the engine's
	// cgroup parent is mounted for an engine in other PID and cgroup
	// namespaces. Empty reads this host's own /proc and /sys/fs/cgroup.
	UsageEngineCgroup string
	// UsageSource is orker.usage_source: auto (default), cgroup or engine.
	UsageSource UsageSource
	// UsageSamplerFailed hears every usage sampler panic recovered
	// (ork.orker.usage.sampler_failures). Nil counts nothing.
	UsageSamplerFailed func()
	// StopWatchFailures, when set, hears each attempt whose container's event
	// stream could not be opened, with the step that failed
	// (ExitStatus.StopWatchFailure): the count an operator watches, beside the
	// warning the dispatcher logs.
	StopWatchFailures func(stage string)
	// LogSinkObserver is an optional in-process observer of streamed lines.
	LogSinkObserver func(in *orkstackv1.ExecuteTaskInput, line string)
	// TaskLogs exports every framed line of every attempt, beside the durable
	// chunk sink. Nil exports nothing; the chunk store is unaffected either
	// way.
	TaskLogs TaskLogExporter
	// Phases observes one attempt's progress through the §7.1 sequence. Nil
	// observes nothing: the dispatcher never learns what a span or a metric
	// is, only that something wants to be told when a phase starts and how
	// the attempt ended.
	Phases PhaseObserver
	// TraceContext extracts the W3C trace carrier from ctx, for the optional
	// `trace` key in task.json (§3.2). Nil means task.json never carries one
	// — an image that ignores the key loses nothing either way.
	TraceContext func(ctx context.Context) map[string]string
	// Signatures verifies cosign signatures for a task whose image_policy
	// names a signer, with the key that selection carries. Nil means this
	// Orker cannot verify: such a task fails IMAGE_SIGNATURE_UNAVAILABLE
	// (an Orker with no registry client is an infrastructure fact, and
	// another Orker of the pool may have one), never passes.
	Signatures *dsl.SignatureVerifier
	// Logger records lifecycle decisions. Nil uses slog.Default.
	Logger *slog.Logger

	// now is the memo step's clock (a memo's age, a hit's finished_at). Nil
	// means time.Now; tests inject one.
	now func() time.Time
	// taskTimer, when set, replaces the task's timeout_seconds deadline and
	// timer, for a test. It returns the deadline Wait receives, the timeout
	// channel and a stop function. Nil uses time.Now and time.NewTimer.
	taskTimer func(time.Duration) (deadline time.Time, timeout <-chan time.Time, stop func())
	// transfers bounds how many object-store requests one phase of one
	// attempt has in flight; zero means transferParallelism. A test sets 1 for
	// the serial baseline.
	transfers int
	// stage is the process's staging cache, built on first use under the
	// work root.
	stageOnce sync.Once
	stage     *stagingCache
	// EachIndexes is the line-index store the items of a fan-out over an
	// artifact's lines read their index from; nil fails such an item
	// EACH_ITEM_UNAVAILABLE. indexCache is the process's copy of the indexes
	// it read (each_index_cache.go), built on first use.
	EachIndexes    eachIndexReader
	indexCacheOnce sync.Once
	indexCache     *eachIndexCache
	// RunContexts is where a task's run-context object is read from
	// (run_context.go); nil fails a task whose input carries a run context
	// RUN_CONTEXT_UNAVAILABLE. runContexts is the process's copy of the
	// objects it read, built on first use.
	RunContexts RunContextReader
	// LocalRunContext, of a local run of a recorded run's task, is read in
	// place of the object. Nil on an Orker.
	LocalRunContext     *LocalRunContext
	runContextCacheOnce sync.Once
	runContexts         *eachIndexCache
	// runAsOrker is the boot probe's finding about the §3.1 escape hatch on
	// this host: nil until a probe ran (`orkctl activity test` and `task run`
	// run none, and render the hatch as before), then what the probe found.
	runAsOrker atomic.Pointer[runAsOrkerFinding]
	// signalProbeGrace is the boot probe's grace between SIGTERM and SIGKILL;
	// zero is DefaultCancellationGrace, the grace a task that sets none gets.
	// Tests shorten it.
	signalProbeGrace time.Duration
	// metadataTargets are the addresses the metadata probe asks; nil is
	// defaultMetadataTargets. Tests point it at a stand-in.
	metadataTargets []metadataTarget
	// heartbeaters builds an attempt's heartbeat loop. Nil means NewHeartbeater;
	// a test plays the cluster through it.
	heartbeaters func(context.Context) *Heartbeater
	// completers builds an attempt's own report to the cluster, for an
	// attempt the stop hands back (stop.go). Nil means activityCompleter; a
	// test plays the cluster through it.
	completers func(context.Context) completer
	// reportPause waits between a report's tries. Nil means sleepCtx.
	reportPause func(context.Context, time.Duration) bool
	// unremoved is the removals this process still owes (removal.go).
	unremoved unremovedContainers
	// attempts is what DescribeOrker lists as running (running_attempts.go).
	attempts runningAttempts
}

// transferLimit is the per-phase bound on concurrent object-store requests.
func (d *OCIDispatcher) transferLimit() int {
	if d.transfers > 0 {
		return d.transfers
	}
	return transferParallelism
}

// stagingCache is the process's staging cache (staging_cache.go).
func (d *OCIDispatcher) stagingCache() *stagingCache {
	d.stageOnce.Do(func() {
		root := d.WorkRoot
		if root == "" {
			root = os.TempDir()
		}
		d.stage = newStagingCache(d.scratchDir(root, StageDirName))
	})
	return d.stage
}

// PhaseObserver watches one attempt's progress through the §7.1 sequence: it
// is told when the attempt begins, each time it enters a phase, and how it
// ended. It is the seam spans and phase timings hang on; the Orker never
// learns what is done with them. Implementations must not block.
type PhaseObserver interface {
	Begin(ctx context.Context, in *orkstackv1.ExecuteTaskInput, attempt int32) (context.Context, AttemptObserver)
}

// AttemptObserver is one attempt's observation. Phase is called from the
// dispatcher's own sequence; End exactly once, with the failure reason (empty
// on success or cancellation), whether the result was an adopted commit, and
// the error the activity returns.
type AttemptObserver interface {
	Phase(name string)
	End(outcome AttemptOutcome)
}

// AttemptOutcome is what one attempt ended with, as reported to
// AttemptObserver.End.
type AttemptOutcome struct {
	Reason        string // Failure.Reason, or "" when none
	Canceled      bool
	CommitAdopted bool
	ExitCode      int32 // when known
	Err           error
	// Cache is the attempt's memo decision (key_components included), for an
	// attempt of a cached task that reached the memo step; nil otherwise.
	Cache *orkstackv1.CacheResult
	// CleanupErr is why the attempt's own directory, or its secrets, could
	// not be removed after it ended; nil when both were. It changes nothing
	// about the outcome: the attempt's result is already decided, and what
	// is left behind is a disk to reclaim, not a task to fail.
	CleanupErr error
	// Mask is how much the attempt's masker replaced, and the size of its set.
	Mask MaskStats
	// Usage is what the attempt's container used, as its record carries it
	// (E94), and Reserved what this Orker reserved for the attempt.
	Usage    *orkstackv1.MeasuredUsage
	Reserved *orkstackv1.ReservedResources
	// UsageEngineFallback is whether orker.usage_source auto moved this
	// attempt from cgroup to engine stats; UsageEngineReadsSkipped counts
	// engine stats samples skipped while a previous read was still running.
	UsageEngineFallback     bool
	UsageEngineReadsSkipped int64
}

// attemptCleanup collects what removing one attempt's own directories left
// behind. The removals are deferred inside execute; Execute's end hands the
// result to the observer.
type attemptCleanup struct {
	err error
}

// record logs a removal that failed and keeps it for the observer. A removal
// that succeeded records nothing.
func (c *attemptCleanup) record(
	logger *slog.Logger, in *orkstackv1.ExecuteTaskInput, attempt int32, what, path string, err error,
) {
	if err == nil {
		return
	}
	attrs := []any{
		"run", in.GetRunId(), "task", in.GetTaskId(), "attempt", attempt,
		"directory", what, "path", path, "error", err,
	}
	// Which directory refused it, in what mode and whose: the error names a
	// file, and what refused its unlink is the directory that holds it.
	refused := removalRefusal(err)
	if refused != "" {
		attrs = append(attrs, "refused_by", refused)
		err = fmt.Errorf("%w; %s", err, refused)
	}
	logger.Warn("attempt cleanup: a directory could not be removed and is left on disk", attrs...)
	c.err = errors.Join(c.err, fmt.Errorf("remove the attempt's %s %s: %w", what, path, err))
}

// TaskLogExporter receives every framed line of one attempt, beside the
// durable chunk sink. It is the seam an OpenTelemetry (or any other) log
// forwarder plugs into; the Orker never learns where the lines go. It must
// never block the container's streams and must never fail a task.
type TaskLogExporter interface {
	// Open begins one attempt's export stream.
	Open(ctx context.Context, in *orkstackv1.ExecuteTaskInput, attempt int32) TaskLogWriter
}

// TaskLogWriter is one attempt's export stream. Close is called after the
// last line, including the Orker's own [ork] teardown lines.
type TaskLogWriter interface {
	Write(line string)
	Close()
}

// TaskLogExporterFunc adapts a function to TaskLogExporter.
type TaskLogExporterFunc func(ctx context.Context, in *orkstackv1.ExecuteTaskInput, attempt int32) TaskLogWriter

// Open calls f.
func (f TaskLogExporterFunc) Open(
	ctx context.Context, in *orkstackv1.ExecuteTaskInput, attempt int32,
) TaskLogWriter {
	return f(ctx, in, attempt)
}

// Execute runs one activity end to end, in the §7.1 order.
//
// The sequence is not a suggestion. Two orderings are load-bearing:
//
//   - The LOG SINK opens before anything else and closes before return, so
//     even a workdir failure is visible to somebody watching the task, and
//     every chunk is durable before Temporal records the terminal event.
//   - IMAGE comes before RENDER. task.json carries image.platformDigest,
//     image.platform and image.delivery, and none of those exists until the
//     image is resolved — under the opposite order all three keys were always
//     absent. Rendering first and rewriting task.json afterwards is worse: it
//     makes an input file mutable during setup, and §3.1's permission model
//     depends on input/ being sealed before the container starts.
func (d *OCIDispatcher) Execute(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
) (*orkstackv1.ExecuteTaskResult, error) {
	// An attempt of an Orker outlives the task worker's Stop, which the
	// Orker's own stop calls right after its sweep so that it polls no more
	// (stop.go): an unpinned attempt always, and a pinned member while it is
	// committing; a running pinned member keeps the worker's Stop as its end,
	// and its pin fails PIN_HOST_LOST. Every outcome reached once the stop has
	// begun is reported by the Orker itself, heartbeating until it lands.
	stage := stageFrom(ctx)
	if stage == nil {
		return d.executeAttempt(ctx, in, nil)
	}
	attemptCtx, release := detachFromWorkerStop(ctx, func() bool {
		return in.GetPin() == nil || stage.committing()
	})
	defer release()
	settle := func(beat *Heartbeater, result *orkstackv1.ExecuteTaskResult, err error) (*orkstackv1.ExecuteTaskResult, error) {
		// A panic leaves both nil, and so does nothing else: it is never
		// reported as a success.
		if errors.Is(err, activity.ErrResultPending) || result == nil && err == nil {
			return result, err
		}
		if !workerStopped(ctx) && !stage.reg.isStopping() {
			return result, err
		}
		// A server's cancel that reached the attempt after the worker
		// stopped is still a cancel.
		if beat != nil && beat.serverCanceled.Load() {
			result, err = nil, temporal.NewCanceledError()
		}
		if sent, _ := d.report(attemptCtx, in, result, err); sent {
			return nil, activity.ErrResultPending
		}
		return result, err
	}
	return d.executeAttempt(attemptCtx, in, settle)
}

// executeAttempt is one attempt, on the context its outcome is decided on.
// settle, when set, has the last word on what it returns, while its heartbeats
// still run.
func (d *OCIDispatcher) executeAttempt(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	settle func(*Heartbeater, *orkstackv1.ExecuteTaskResult, error) (*orkstackv1.ExecuteTaskResult, error),
) (retResult *orkstackv1.ExecuteTaskResult, retErr error) {
	startedAt := timestamppb.New(time.Now().UTC())
	attempt := attemptOf(ctx)

	// STEP 0. The attempt's stage (stop.go). A pinned member says so before
	// anything can move its stage, so a stop's sweep that sees its container
	// started sees it pinned. An attempt that reached an Orker already
	// stopping starts nothing: no log, no heartbeat, no claim, no record.
	stage := stageFrom(ctx)
	stage.setLabel(fmt.Sprintf("run %s task %s attempt %d", in.GetRunId(), in.GetTaskId(), attempt))
	if in.GetPin() != nil {
		stage.setPinned()
	}
	if stage.handedBack() {
		return d.handBackUnstarted(ctx, in, attempt)
	}
	// STEP 0′. The namespace guard: a task this Orker may not touch is
	// refused before its log, heartbeat, claim or any read, so nothing of it
	// is written and a commit already there is not read (AGENTS.md §5). It
	// comes after the hand-back above on purpose: a stopping Orker starts
	// nothing either way, and the Orker the task goes to next decides.
	if failure := d.refuseNamespace(in); failure != nil {
		d.logger().Warn("refused a task of a namespace this orker does not serve",
			"orker", d.OrkerID, "served", d.Namespaces.Names(),
			"run", in.GetRunId(), "task", in.GetTaskId(), "namespace", artifacts.ResolveNamespace(in.GetNamespace()),
			"pool", in.GetPool(), "reason", failure.Reason, "detail", failure.Message)
		return nil, d.emit(ctx, in, failure)
	}

	// STEP 1. The live log sink, first and always. Its Close is deferred
	// IMMEDIATELY, before anything that could return or panic between here
	// and the matching defer further down used to sit — a workdir failure,
	// a panic out of d.execute — used to leave the sink open. sink is the
	// durability barrier §7.1 STEP 1 promises, so it closing is not
	// optional on any exit path.
	// The attempt's log waits for its ordinal (attempt_ordinal.go): the
	// claim opens it, and lines written before are written first. Its Close
	// is the durability barrier, deferred before anything can return.
	sink := d.newAttemptOrdinal(ctx, in, attempt)
	defer sink.Close()
	// The attempt's masker (mask.go): every [ork] line, every failure and,
	// once a secret is registered, both streams pass it.
	mask := d.newAttemptMask(nil)
	sink.mask = mask
	// STEP 1.5. The phase observer, before the task-log export and the
	// heartbeater: its returned ctx (which may carry the attempt's span) is
	// what the rest of Execute uses, so the export's records, child work and
	// the trace-context file all carry it.
	var attemptObs AttemptObserver
	if d.Phases != nil {
		ctx, attemptObs = d.Phases.Begin(ctx, in, attempt)
	}
	var export TaskLogWriter
	if d.TaskLogs != nil {
		export = d.TaskLogs.Open(ctx, in, attempt)
		// export's Close is deferred separately, right after Open succeeds,
		// for the same reason: it must run on every exit path, panic
		// included. Defer's LIFO stack then closes export BEFORE sink, the
		// opposite of what an earlier version of this comment claimed — and
		// that is fine. The exporter is a best-effort MIRROR of the chunk
		// sink, not a second durability barrier: every line, including the
		// [ork] teardown lines, is written to both by emit() before any
		// defer runs, so by the time either Close runs there is nothing left
		// for either one to lose. Closing export first only stops it from
		// accepting lines sooner; it is never seen to outlive what it
		// mirrors, because nothing more is written to either after this
		// point.
		if export != nil {
			defer export.Close()
		}
	}
	// emit fans one framed line out to three places: the durable chunk sink,
	// the optional export seam, and the in-process observer. The observer is
	// what lets a caller inside this process watch a container's output while
	// it runs — `orkctl activity test` uses it to cancel exactly when the
	// workload is live, rather than sleeping and hoping. It fires whether or
	// not a LogStore is configured, because openLogSink returns nil without
	// one and an observer that went silent in that case would be a seam only
	// production could use.
	emit := func(line string) {
		line = mask.line(line)
		sink.Write(line)
		if export != nil {
			export.Write(line)
		}
		if d.LogSinkObserver != nil {
			d.LogSinkObserver(in, line)
		}
	}
	stdoutLine := logstream.NewLineWriter(func(format string, args ...any) {
		emit(fmt.Sprintf(format, args...))
	}, "")
	stderrLine := logstream.NewLineWriter(func(format string, args ...any) {
		emit(fmt.Sprintf(format, args...))
	}, logstream.StderrMarker)
	mask.note = emit
	// stored is emit for a line that must be in the store before the next
	// step: a provider image's trace (docs/PROVIDER_CONTRACT.md).
	mask.stored = func(line string) error {
		line = mask.line(line)
		if export != nil {
			export.Write(line)
		}
		if d.LogSinkObserver != nil {
			d.LogSinkObserver(in, line)
		}
		return sink.WriteStored(line)
	}

	// beat, result and failure are DECLARED here and assigned below, so end can
	// read all three. end is defined before them because the panic recovery
	// that calls it must be the outermost thing in this function; nothing
	// between this declaration and the assignments can panic.
	var (
		beat    *Heartbeater
		result  *orkstackv1.ExecuteTaskResult
		failure *Failure
		// trace is the memo step's decision, for a cached task. Declared here
		// so the attempt record and the observer see it on every exit path —
		// a miss whose container then failed still records its miss.
		trace = &memoTrace{emit: emit}
		// cleanup is what removing the attempt's own directories left
		// behind. execute's deferred removals have run by the time end
		// reads it, on every exit path, a panic's included.
		cleanup = &attemptCleanup{}
	)

	// end is the ONLY thing in Execute allowed to call attemptObs.End, and it
	// enforces the AttemptObserver contract's "exactly once": the ended guard
	// makes every call after the first a no-op, so the three ordinary exit
	// sites below and the panic recovery immediately after this can each call
	// it unconditionally without coordinating who got there first.
	//
	// It has a SECOND consumer: the durable attempt record. Both hang off this
	// one seam because it is the exactly-once-per-attempt point — the observer
	// is the optional, in-process one (a span, a metric) and the record is the
	// always-on, durable one. The record is written INSIDE the guard, so a
	// panic path writes exactly one record and the three ordinary exits write
	// exactly one each.
	ended := false
	end := func(outcome AttemptOutcome) {
		if ended {
			return
		}
		ended = true
		outcome.Cache = trace.result
		outcome.CleanupErr = cleanup.err
		outcome.Mask = mask.stats()
		measured := measuredOf(beat)
		outcome.Usage = measuredProtoOf(measured)
		outcome.UsageEngineFallback = measured.engineFallback
		outcome.UsageEngineReadsSkipped = int64(measured.engineReadsSkipped)
		outcome.Reserved = d.Policy.ReservedResources(in.GetResources())
		if attemptObs != nil {
			attemptObs.End(outcome)
		}
		if outcome.Reason == ReasonUpstreamNotRecorded {
			identityObserverOr(d.Identities).UpstreamUnrecorded()
		}
		// An attempt that reached an outcome of its own without a claim (an
		// adopted commit, a refusal) takes an ordinal now to record it under.
		// One aborted before its claim (cancelled, its heartbeat lost, its
		// Orker stopping, the store refusing the claim) takes none and leaves
		// nothing (resume/design.md §26.2).
		if !abortedBeforeClaim(outcome) {
			sink.ClaimBestEffort(ctx)
		}
		if ordinal := sink.Ordinal(); ordinal != 0 {
			d.recordAttempt(ctx, in, ordinal, startedAt, beat, result, failure, outcome)
		}
		sink.Release(ctx)
	}
	// A panic out of d.execute — a runtime library panicking instead of
	// returning an error, say — must still produce exactly one End call
	// before it propagates, or an observer wired to metrics/tracing loses the
	// attempt with no terminal event at all. Re-panicking after end leaves
	// Temporal's own activity panic handling exactly as it was; this defer
	// only ensures the observer hears about it first.
	defer func() {
		if r := recover(); r != nil {
			// A panic's value can quote what it was handling: it reaches the
			// record and the cluster masked, like every failure.
			text := fmt.Sprint(r)
			if raw, ok := r.([]byte); ok {
				text = string(raw)
			}
			masked := mask.text(text)
			end(AttemptOutcome{Reason: ReasonPanic, Err: fmt.Errorf("panic: %s", masked)})
			// Once a secret is registered, only the masked text goes on: a
			// value that prints as fields or numbers could hold one unseen.
			if mask.active() {
				panic(masked)
			}
			panic(r)
		}
	}()

	// STEP 2. The heartbeat loop, for the ENTIRE attempt.
	//
	// Temporal delivers cancellation to an activity only through a heartbeat
	// response: an activity that never heartbeats never observes ctx.Done(). A
	// loop that only beat between phases could not deliver cancellation to a
	// container that is running, which is exactly when somebody presses cancel.
	//
	// The attempt's context is one of its own, which the loop can end when
	// nothing has been acknowledged for the heartbeat timeout. The SDK's own
	// context stays uncancelled then, so the failure goes out as a failure.
	ctx, stopAttempt := context.WithCancelCause(ctx)
	defer stopAttempt(nil)
	if d.heartbeaters != nil {
		beat = d.heartbeaters(ctx)
	} else {
		beat = NewHeartbeater(ctx)
	}
	if d.HeartbeatInterval > 0 {
		beat.interval = d.HeartbeatInterval
	}
	beat.orkerID = d.OrkerID
	beat.onLost = stopAttempt
	beat.logger = d.logger().With("run", in.GetRunId(), "task", in.GetTaskId())
	if attemptObs != nil {
		beat.onPhase = attemptObs.Phase
	}
	// A server's decision (a cancel, a reset, a run terminated) ends the
	// attempt through the SDK, which cancels the context the attempt was
	// given. Once the worker has stopped, that context ended already and the
	// attempt no longer follows it, so the decision ends it here.
	beat.onServerDecision = func(err error) {
		if sdk := sdkContextOf(ctx); sdk != nil && workerStopped(sdk) {
			stopAttempt(err)
		}
	}
	sink.setBeat(beat)
	beat.Start(ctx)
	defer beat.Stop()
	// An unpinned attempt's loop sends the t0 beat when its Orker begins to
	// stop; it is taken away before the loop stops (a deferred call runs
	// before the one registered above it). A pinned member needs none: a lost
	// pin host is PIN_HOST_LOST, never an interruption.
	if in.GetPin() == nil {
		stage.setStoppingBeat(func(since time.Time) error {
			if err := beat.beatStopping(since); err != nil {
				return fmt.Errorf("run %s task %s attempt %d: %w", in.GetRunId(), in.GetTaskId(), attempt, err)
			}
			return nil
		})
		defer stage.setStoppingBeat(nil)
	}
	// Before a failure goes to the SDK to report, the loop is stopped and one
	// beat says the attempt is reporting, so no beat of the loop lands after
	// it (E92 §4.2). Registered before settle, so it runs after settle decided:
	// a report the Orker makes itself (ErrResultPending) heartbeats until it
	// lands, and a cancel is no failure.
	defer func() {
		if retErr == nil || errors.Is(retErr, activity.ErrResultPending) || temporal.IsCanceledError(retErr) {
			return
		}
		if err := beat.beatReported(); err != nil {
			d.logger().Warn("the beat saying this attempt is reporting its failure was not acknowledged",
				"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "error", err)
		}
	}()
	// Registered after the loop's Stop, so it runs first: the outcome is
	// settled while the attempt still beats.
	if settle != nil {
		defer func() { retResult, retErr = settle(beat, retResult, retErr) }()
	}
	beat.Phase("start")

	// The work runs on a context the stop's sweep also cancels, with
	// errHandBack; the heartbeats run on ctx, which it never does, so a
	// handed-back attempt beats through its container's cancellation sequence
	// and its own report.
	work, endWork := handBackWork(ctx, stage)
	defer endWork()
	result, failure = d.execute(work, in, attempt, startedAt, beat, stdoutLine, stderrLine, sink, trace, cleanup)
	// Every failure leaves masked: a runtime's own words can quote a task's
	// stderr, and so can a scan note.
	failure = mask.failure(failure)

	// The line writers are flushed before the sink closes, so a workload's
	// last unterminated line is not lost.
	stdoutLine.Close()
	stderrLine.Close()

	// CANCELLATION IS CHECKED FIRST, before any failure this attempt
	// collected.
	//
	// A cancelled attempt is Cancelled, whatever else was in flight. Checking
	// the failure first reports the WRONG terminal reason: a container killed
	// mid-run has necessarily written no values.json, so the attempt would
	// fail with ContractViolation/VALUES_MISSING — blaming the image for not
	// finishing work that was deliberately taken away from it, and doing so
	// NON-RETRYABLY. Found by TestIntegration_CancellationSignalsThenKills.
	//
	// Returning nil here would be worse still: it would report success for
	// work that was torn down, which §6.3 forbids outright.
	if err := ctx.Err(); err != nil {
		if orkerStopping(ctx) && result != nil {
			// The worker's Stop cancelled an attempt whose commit is written:
			// its work is done, and the retry a failure would ask for would
			// only adopt it. Its result is reported, by the Orker itself,
			// because the SDK reports nothing for an attempt its Stop
			// cancelled (§6.3).
			d.logger().Warn("the orker stopped after this attempt committed; reporting its result",
				"run", in.GetRunId(), "task", in.GetTaskId())
			end(AttemptOutcome{CommitAdopted: result.GetCommitAdopted(), ExitCode: result.GetExitCode()})
			if sent, _ := d.report(ctx, in, result, nil); !sent {
				return result, nil
			}
			return nil, activity.ErrResultPending
		}
		if orkerStopping(ctx) {
			// Nobody cancelled the task: this Orker is stopping, and the
			// worker's Stop cancelled an attempt it runs: a pinned member,
			// whose pin fails PIN_HOST_LOST once the worker stops, or one that
			// reached the Orker as it stopped. The record says so, and
			// Temporal is told nothing — ErrResultPending is the SDK's one way
			// to send no completion — so it sees what it sees of an Orker that
			// died: no heartbeat, ORKER_HEARTBEAT_TIMEOUT, a retry elsewhere
			// under the task's policy (§6.3).
			failure = Fail(ReasonOrkerStopped,
				"orker %s was stopped while this attempt ran: it stopped the attempt as it stops a "+
					"cancelled one (SIGTERM to a running container, SIGKILL after the task's %ds grace) "+
					"and reported nothing to the run, which sees the attempt as lost "+
					"(ORKER_HEARTBEAT_TIMEOUT) and retries it on another Orker if its retry policy allows",
				d.OrkerID, graceSecondsOf(in)).StampStart(startedAt)
			failure = mask.failure(failure)
			end(AttemptOutcome{Reason: failure.Reason, Err: failure.TemporalError()})
			return nil, activity.ErrResultPending
		}
		lost, cause := heartbeatLost(ctx)
		switch {
		case !lost:
			end(AttemptOutcome{Canceled: true, Err: err})
			return nil, err
		case beat.serverCanceled.Load():
			// The server asked for this, and a new stall ate the heartbeat that
			// would have told the SDK, so the SDK cancelled with the stall as its
			// cause. The task was cancelled all the same, but the SDK would now
			// report a returned cancel as a failure, "unexpected activity cancel
			// error". So the Orker reports it, and tells the SDK it has nothing
			// to send.
			end(AttemptOutcome{Canceled: true, Err: temporal.NewCanceledError()})
			beat.reportCanceled(ctx)
			return nil, activity.ErrResultPending
		case result != nil:
			// Nobody cancelled the task and its commit is written, so the work
			// is done: the retry a failure would ask for would only adopt it,
			// and a task with no retry would fail with its work done.
			d.logger().Warn("a heartbeat was lost after this attempt committed; reporting its result",
				"run", in.GetRunId(), "task", in.GetTaskId(), "error", cause)
		case failure != nil && containersOwnEnding(failure.Reason):
			// The container ended by itself before the loss stopped anything (the
			// Orker signals nothing it has not been asked to, and these reasons
			// come only from a container it did not signal), so how it ended is
			// this attempt's failure, not the loss that came after it.
			d.logger().Warn("a heartbeat was lost after this attempt's container ended; reporting how it ended",
				"run", in.GetRunId(), "task", in.GetTaskId(), "reason", failure.Reason, "error", cause)
		default:
			// Nobody cancelled the task here either, so it is not Cancelled,
			// which would never be retried and which names something nobody
			// did. This takes the place of any failure collected: the teardown
			// that followed the loss is what produced it (VALUES_MISSING from
			// a container killed mid-run, say).
			failure = Fail(ReasonHeartbeatLost,
				"orker %s stopped this attempt as it stops a cancelled one (SIGTERM to a running container, "+
					"SIGKILL after the task's %ds grace): the cluster did not answer its heartbeat (%v). "+
					"Nobody cancelled the task. By then the cluster has timed the attempt out, or will when "+
					"it can, so it runs again if its retry policy allows",
				d.OrkerID, graceSecondsOf(in), cause)
		}
	}
	// A failure collected before the sweep took the attempt back (a
	// refusal, say) is replaced too: the retry meets it again on its own.
	// An unpinned attempt's RUNTIME_STATE_UNKNOWN is not: a hand-back would
	// say whether the container ran, which is exactly what nobody knows, so
	// it spends the never-started fault budget even while this Orker stops
	// (E92 R8-1). A pinned member keeps its pin's path.
	unknown := failure != nil && failure.Reason == ReasonRuntimeStateUnknown && in.GetPin() == nil
	if ctx.Err() == nil && stage.handedBack() && !unknown {
		return d.handBackStarted(ctx, in, startedAt, end)
	}
	if failure != nil {
		// Masked again: the cancellation branches above can build a failure
		// of their own after the first pass.
		failure = mask.failure(failure)
		// Every failure carries the attempt's start, detail or not, so the
		// engine projects TaskRun.started_at for a failed task exactly as for
		// a succeeded one (ExecuteTaskResult.started_at).
		failure.StampStart(startedAt)
		// Whether its container ran, from the stage or, with no stop
		// registry, the beat that said so; and the ordinal it claimed. After
		// the masking, so a store's error it quotes is masked.
		failure.stampFor(d.listedTypes(ctx), stage.startedContainer() || beat.started.Load(), sink.Ordinal())
		outcome := AttemptOutcome{Reason: failure.Reason, Err: failure.TemporalError()}
		if failure.Detail != nil {
			outcome.ExitCode = failure.Detail.GetExitCode()
		}
		end(outcome)
		// The engine that listed the cluster's heartbeat timeout classifies a
		// lost attempt from it: this one reports nothing (E92 §4.7).
		if failure.Reason == ReasonHeartbeatLost && leaveHeartbeatLossUnreported(d.listedTypes(ctx), heartbeatTimeoutOf(ctx)) {
			d.logger().Warn("this attempt lost its heartbeat and reports nothing: the engine reads the loss from the cluster's heartbeat timeout",
				"run", in.GetRunId(), "task", in.GetTaskId(), "error", failure.Error())
			return nil, activity.ErrResultPending
		}
		return nil, d.emit(ctx, in, failure)
	}
	end(AttemptOutcome{
		CommitAdopted: result.GetCommitAdopted(),
		ExitCode:      result.GetExitCode(),
	})
	return result, nil
}

// Validate is the pure, I/O-free half of the contract check: the task's own
// shape and this Orker's cap, secret scheme, secret floor and run-as-Orker
// policy, reading no commit, memo, registry or upstream value. It is separate
// so the engine's own tests, the
// activity test suite and orkctl task run can assert the refusals without a
// daemon.
//
// execute does not call it whole. It asks its two halves at their own steps:
// validateTask, whose answer is the same on every Orker, first; and
// checkOrkerPolicy, whose answer depends on this Orker's configuration, only
// after the commit check and, for a cached task, after the memo step.
func (d *OCIDispatcher) Validate(in *orkstackv1.ExecuteTaskInput) *Failure {
	if failure := d.validateTask(in); failure != nil {
		return failure
	}
	return d.checkOrkerPolicy(in)
}

// validateTask refuses what no Orker would run: a missing input, an image
// that is not pinned to a digest, a network mode that does not exist, a
// malformed, zero or non-finite resource request, a secret name outside the
// contract. None of it reads this Orker's configuration, so execute asks it
// before the commit check.
//
// The network mode stays here although ResolveNetwork hangs off the policy:
// it reads none of it, and a cached task's memo key folds every mode but none
// into one component, so a mode asked only after the memo step would let a
// hit succeed for a mode no Orker offers.
func (d *OCIDispatcher) validateTask(in *orkstackv1.ExecuteTaskInput) *Failure {
	if in == nil {
		return Fail(ReasonInputTooLarge, "the activity received no input")
	}
	pinned := in.GetImage().GetPinned()
	switch {
	case pinned == "":
		return Fail(ReasonImageNotPinned,
			"task %q: image.pinned is empty; the engine resolves a reference to a digest at apply "+
				"time and a run executes what that digest names", in.GetTaskId())
	case !strings.Contains(pinned, "@sha256:"):
		return Fail(ReasonImageNotPinned,
			"task %q: image.pinned %q is not {registry}/{repository}@sha256:<64 hex>; a running "+
				"execution must never silently switch images because a tag moved", in.GetTaskId(), pinned)
	}
	if _, failure := d.Policy.ResolveNetwork(in.GetNetwork()); failure != nil {
		return failure
	}
	if failure := requestShapeFailure(in.GetResources()); failure != nil {
		return failure
	}
	for _, secret := range in.GetSecrets() {
		if !ValidSecretName(secret.GetName()) {
			return Fail(ReasonSecretSchemeForbid,
				"secret name %s must match ^[A-Za-z0-9._-]{1,128}$", dsl.QuoteSecretSource(secret.GetName()))
		}
	}
	return nil
}

// checkOrkerPolicy refuses what THIS Orker will not run: a request above its
// cap (or any request, when its cap is unreadable), a secret scheme it does
// not resolve, a secret source outside its floor, and a task that runs as the
// Orker's own user where its boot probe found that does not land. Two Orkers
// of one pool may answer differently, so execute asks it only where the
// attempt is about to do work of its own: after the commit check, so a result
// another Orker committed is adopted rather than refused, and for a cached
// task after the memo step, so a hit is reused. It still comes before any
// secret is resolved or staged, any image is pulled, and any config.json is
// written.
func (d *OCIDispatcher) checkOrkerPolicy(in *orkstackv1.ExecuteTaskInput) *Failure {
	if _, _, failure := d.Policy.ResolveResources(in.GetResources()); failure != nil {
		return failure
	}
	for _, secret := range in.GetSecrets() {
		// One read through a grant is providerUseOf's, below.
		if provider.ReadByGrant(secret.GetSource(), secret.GetGrant()) {
			continue
		}
		scheme, _ := SplitSecretSource(secret.GetSource())
		if !d.Policy.AllowsSecretScheme(scheme) {
			return Fail(ReasonSecretSchemeForbid,
				"secret %q uses source scheme %s, which this orker does not resolve (allowed: %s); "+
					"an unknown scheme is refused rather than ignored",
				secret.GetName(), dsl.QuoteSecretSource(scheme), strings.Join(d.Policy.SecretSchemes, ", "))
		}
		if failure := d.secretFloorFailure(secret); failure != nil {
			return failure
		}
	}
	if failure := d.secretsStorageFailure(in); failure != nil {
		return failure
	}
	if _, failure := d.providerUseOf(in); failure != nil {
		return failure
	}
	if failure := d.identityFailure(in); failure != nil {
		return failure
	}
	return d.runAsOrkerFailure(in)
}

// identityFailure refuses a task that holds an identity on an Orker that
// does not serve task identity now: one that reaches no engine, or whose
// self-check does not find it serves it. Submit asks the same of every
// Orker of the pool that answers; this is the guard for one that did not
// answer, or that lost support since.
func (d *OCIDispatcher) identityFailure(in *orkstackv1.ExecuteTaskInput) *Failure {
	if in.GetIdentity() == nil {
		return nil
	}
	if in.GetIdentity().GetAdmissionSha256() == "" {
		return Fail(identity.ReasonNotAdmitted,
			"task %q holds an identity, a credential or a secret through a grant, and its run was not admitted with one, so nothing may issue it",
			in.GetTaskId())
	}
	check := d.identity.Load()
	if check == nil {
		return Fail(ReasonIdentityNotConfigured,
			"task %q holds an identity, and this Orker reaches no engine (orker.engine is unset), so nothing can issue its token",
			in.GetTaskId())
	}
	if supported, reason := check.Report(); !supported {
		return Fail(ReasonIdentityNotServed,
			"task %q holds an identity, and this Orker does not serve task identity now: %s", in.GetTaskId(), reason)
	}
	return nil
}

// runsAsOrkerUser is whether in's container runs as the Orker's own user: the
// task asked for it, or this Orker forces it for every task.
func (d *OCIDispatcher) runsAsOrkerUser(in *orkstackv1.ExecuteTaskInput) bool {
	return in.GetRunAsOrkerUser() || d.Policy.ForceUser
}

// runAsOrkerFailure refuses a task that runs as the Orker's own user on an
// Orker whose boot probe found that does not land (§3.1).
func (d *OCIDispatcher) runAsOrkerFailure(in *orkstackv1.ExecuteTaskInput) *Failure {
	if !d.runsAsOrkerUser(in) {
		return nil
	}
	if err := d.runAsOrkerUnavailable(); err != nil {
		return FailCause(ReasonRunAsOrkerUnavailable, err,
			"task %q runs as the Orker's own user (runAsOrkerUser or %s), which does not work on this Orker: %v",
			in.GetTaskId(), ForceUserVar, err)
	}
	return nil
}

// checkImagePolicy is execute's STEP 3b: the pure rule, then the signature,
// against the selection the run pinned at submit. A task with no selection
// walks exactly today's sequence — no phase, no request.
func (d *OCIDispatcher) checkImagePolicy(ctx context.Context, in *orkstackv1.ExecuteTaskInput, beat *Heartbeater) *Failure {
	sel := in.GetImagePolicy()
	if sel == nil {
		return nil
	}
	beat.Phase("image-policy")
	if refusal := task.CheckImage(sel, 0, in.GetTaskId(), in.GetImage()); refusal != nil {
		return Fail(refusal.Code, "%v; the run pinned this policy at submit and an image "+
			"outside it is refused before anything is pulled", refusal)
	}
	return d.checkSignature(ctx, sel, fmt.Sprintf("task %q", in.GetTaskId()), in.GetNamespace(), in.GetImage())
}

// checkSignature is the signature half of an image policy: the signer the
// selection requires, if it requires one, over the image's digest. what names
// what runs the image.
func (d *OCIDispatcher) checkSignature(ctx context.Context, sel *orkstackv1.ImagePolicySelection, what, namespace string, image *orkstackv1.ImageRef) *Failure {
	signer := sel.GetRequireSignedBy()
	if signer == "" {
		return nil
	}
	if d.Signatures == nil {
		return Fail(ReasonImageSignatureUnavailable,
			"%s: namespace policy requires %s but this orker has no registry client "+
				"to verify signatures with (set %s)", what, signer, RegistryAuthFileVar)
	}
	if err := d.Signatures.Verify(ctx, image, signer, sel.GetSigningKeyPem()); err != nil {
		var sig *dsl.SignatureError
		if errors.As(err, &sig) {
			return FailCause(sig.Code, err, "%s: %v; namespace %q requires %s", what, err, namespace, signer)
		}
		return FailCause(ReasonImageSignatureUnavailable, err, "%s: %v", what, err)
	}
	return nil
}

// secretFloorFailure holds one secret's source against this Orker's floor
// (SecurityPolicy.AllowsSecretSource): the path rule, the Orker's own
// sources, and ORK_ORKER_SECRET_ALLOW. It names the source and the rule that
// refused it — the floor only when the floor did — and never what the source
// resolves to, which nothing on this path has read.
func (d *OCIDispatcher) secretFloorFailure(secret *orkstackv1.SecretRef) *Failure {
	err := d.Policy.AllowsSecretSource(secret.GetSource())
	if err == nil {
		return nil
	}
	var own *OwnSourceRefusal
	var refusal *dsl.SecretSourceRefusal
	switch {
	case errors.As(err, &own):
		return FailCause(ReasonSecretNotPermitted, err,
			"secret %q: %v; it is refused before anything runs, whatever this orker's %s says",
			secret.GetName(), err, SecretAllowVar)
	case errors.As(err, &refusal) && len(refusal.Patterns) == 0:
		// dsl.CheckSecretPath's refusal, which carries no floor.
		return FailCause(ReasonSecretNotPermitted, err,
			"secret %q: %v; a file source is read by a plain absolute name of at most %d bytes, under every "+
				"floor, and is refused before anything runs", secret.GetName(), err, dsl.MaxSecretPathBytes)
	}
	return FailCause(ReasonSecretNotPermitted, err,
		"secret %q: %v (this orker's %s); a source outside that floor is refused before anything runs",
		secret.GetName(), err, SecretAllowVar)
}

// stopCauseUnknownWords end each CONTAINER_EXIT_NONZERO message whose status
// does not say whether the runtime stopped the container (ExitStatus.StopCauseUnknown).
const stopCauseUnknownWords = "whether the workload exited on its own or the runtime stopped it is unknown"

// execute is Execute's body, split out so Execute owns only the two lifecycles
// that must wrap everything (§7.1 steps 1-2 and 15).
func (d *OCIDispatcher) execute(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	attempt int32,
	startedAt *timestamppb.Timestamp,
	beat *Heartbeater,
	stdoutLine, stderrLine io.Writer,
	sink *attemptOrdinal,
	trace *memoTrace,
	cleanup *attemptCleanup,
) (*orkstackv1.ExecuteTaskResult, *Failure) {
	// The checks whose answer is the same on every Orker. This Orker's own
	// policy waits for STEP 3a (or 5b′ for a cached task).
	if failure := d.validateTask(in); failure != nil {
		return nil, failure
	}

	// STEP 3. The retry-start commit check, before anything expensive and
	// before any container starts.
	beat.Phase("commit-check")
	if adopted, failure := d.adopt(ctx, in, attempt); adopted != nil || failure != nil {
		// An adoption is committing from its successful read: the stop's
		// sweep no longer takes it back. One the sweep took first adopts
		// nothing here; its retry adopts the same commit.
		if adopted != nil && !stageFrom(ctx).toCommitting() {
			return nil, nil
		}
		return adopted, failure
	}

	// STEP 3′. The first heartbeat, awaited (resume/design.md §26.2), for a
	// task with no memo step: before the policies ask a registry, before the
	// workspace, the pin, the claim, any staging and the pull. A run that was
	// terminated or cancelled ends the attempt here with nothing made. A
	// cached task waits after its memo step instead, which never waits on the
	// cluster (AGENTS.md §4.1).
	cached := cachedInput(in)
	if !cached {
		if err := beat.AwaitFirstAnswer(ctx); err != nil {
			return nil, beforeClaimStopped(err)
		}
	}

	// STEP 3a. This Orker's own policy, for a task with no memo step (an
	// uncached or a pinned one; a pinned task is never cached).
	//
	// AFTER the commit check: a result another Orker of the pool committed
	// is adopted above, never refused for a cap or a policy this Orker holds
	// more narrowly (AGENTS.md §15). BEFORE the image policy, which asks a
	// registry, and before the workspace, the pin directory, the staged
	// secrets and the pull: a refused task leaves nothing on disk.
	if !cached {
		if failure := d.checkOrkerPolicy(in); failure != nil {
			return nil, failure
		}
	}

	// STEP 3b. The image policy the run pinned at submit.
	//
	// AFTER the commit check: an attempt whose commit.json exists returned
	// above and is never judged again, by the rule or by the registry — a
	// signature removed or rotated after the commit must not turn a durably
	// committed result back into work (AGENTS.md §15). BEFORE the workspace,
	// the pin directory, the staged secrets and the pull: a refused image
	// leaves nothing on disk and is never fetched.
	//
	// NOT in validateTask, which runs before the commit check.
	if failure := d.checkImagePolicy(ctx, in, beat); failure != nil {
		return nil, failure
	}

	// STEP 3c. The profiles the task names (profile_gate.go): offered here,
	// as its run pinned them, every device as audited. Before the workspace
	// and the pull: a refused task leaves nothing on disk.
	devices, failure := d.profileGate(in, beat)
	if failure != nil {
		return nil, failure
	}

	// STEP 3d. The preflight (recorded_results.go): an attempt of a run
	// whose results the engine records asks the engine whether it may
	// commit before anything of it is made, so an attempt the engine would
	// refuse runs nothing. A task that holds an identity is asked the same
	// at its mint (step 6a), and one that holds a credential alone at the
	// mint of its logins' tokens (step 6a′): every grant it uses is logged in
	// to before its container is created, and a login asks for a token. Both
	// are asked here as well when they stage an artifact their run received:
	// what they may stage is in the answer.
	var preflight *orkstackv1.CommitResultResponse
	if recordedRun(in) && (!holdsIdentity(in) || receives(in)) {
		beat.Phase("commit-preflight")
		if preflight, failure = d.preflightCommit(ctx, in, attempt); failure != nil {
			return nil, failure
		}
	}

	// STEP 4. The workspace.
	beat.Phase("workspace")
	root, err := d.makeAttemptDir(in, attempt)
	if err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err,
			"task %q: create the per-attempt workspace: %v", in.GetTaskId(), err)
	}
	ws, err := NewWorkspace(root)
	if err != nil {
		_ = os.RemoveAll(root)
		return nil, FailCause(ReasonWorkdirFailed, err,
			"task %q: build the workspace tree: %v", in.GetTaskId(), err)
	}
	// Scratch space for exactly this attempt: removed on success, failure,
	// panic and cancellation alike.
	//
	// Workspace.Remove, not os.RemoveAll: Seal leaves input/ at 0555 and
	// unlinking needs write on the DIRECTORY, so a plain RemoveAll would fail
	// and leave the attempt's tree — staged secrets included — on disk.
	//
	// A removal that fails anyway is reported, never discarded: a workload
	// running as a uid other than the Orker's can leave a directory or a file
	// the Orker cannot remove, and a tree left behind is a disk that fills
	// with no sign of why.
	defer func() { cleanup.record(d.logger(), in, attempt, "workspace", ws.Root, ws.Remove()) }()
	// Secret bytes must not outlive the attempt that needed them, on ANY exit
	// path (§9.4): wherever stageSecrets placed them (placeAttemptSecrets),
	// the work root or the secrets storage.
	defer func() { cleanup.record(d.logger(), in, attempt, "secrets", ws.Secrets, ws.RemoveSecrets()) }()

	// STEP 4b. The pin's shared directory, for a pinned attempt only (§3.1).
	//
	// There is NO defer beside the two above, and that is the whole difference
	// between this directory and the attempt's own: it must outlive this
	// attempt, because the next task of the pin — and the next attempt of this
	// one — is entitled to find what this container wrote. It ends by
	// ReleasePin, a boot reap or its lease, never by an attempt (§6.4).
	//
	// A failure here fails the attempt exactly as a workspace failure does,
	// because it is the same class of failure: the Orker could not build the
	// filesystem the contract promises the workload.
	if pin := in.GetPin(); pin != nil {
		pinWS, err := AcquirePin(
			d.WorkRoot, in.GetRunId(), pin.GetName(), pin.GetInstanceId(), pin.GetTimeoutSeconds(), d.OrkerID)
		if err != nil {
			return nil, FailCause(ReasonWorkdirFailed, err,
				"task %q: acquire the shared directory of pin %q: %v", in.GetTaskId(), pin.GetName(), err)
		}
		// Set BEFORE containerSpec builds the mount set, which is the only
		// thing that reads it. Mounts() appends /orkstack/shared exactly when
		// this field is non-empty.
		ws.Shared = pinWS.Shared
	}

	// STEP 4c. The claim, for a task with no memo step: the attempt's
	// ordinal, before anything is fetched and before any container
	// (docs/OCI_ACTIVITY_CONTRACT.md §7.1). A cached task claims after its
	// memo step.
	if !cached {
		if failure := sink.Claim(ctx); failure != nil {
			return nil, failure
		}
	}

	// STEP 5. Input staging. A cached task stages only what its memo key
	// and its render need — the upstream values.json files, verified, and the
	// fan-in item commits — and RECORDS the artifact fetches and secrets
	// (deferBytes): a hit needs neither.
	beat.Phase("stage-inputs")
	staged, failure := d.stageInputs(ctx, in, ws, cached, sink.mask, preflight)
	if failure != nil {
		return nil, failure
	}
	// The attempt's holds on the staging cache last as long as the attempt.
	defer staged.releaseStaging()

	// STEP 5b. The memo step, for a cached task only (docs/OCI_ACTIVITY_
	// CONTRACT.md §5.4 "Memoized completion"). The render happens here, with
	// the renderer STEP 7 uses, so the key hashes the exact config.json the
	// container would read; STEP 7 then writes that value and does not
	// render twice.
	var (
		eachItem    stablejson.RawJSON
		eachLines   *taskJSONEachLines
		rendered    map[string]any
		preRendered bool
		// runContext is the run's context object, read for a task that needs
		// it (STEP 5b for a cached task that templates it, STEP 5d otherwise).
		runContext      *artifacts.RunContextObject
		readsRunContext = dsl.ReadsRunRoot(in.GetWith().AsMap())
	)
	if cached {
		beat.Phase("memo")
		var item *resolvedEachItem
		if in.GetEach() != nil {
			eachItem, item, eachLines, failure = d.eachItemOf(ctx, in, ws)
			if failure != nil {
				return nil, failure
			}
		}
		// A cached task whose with: reads the run context reads its object
		// here, before its key: the values it templates are in the key, and an
		// object it cannot read refuses even a would-be hit.
		var views *templateViews
		if readsRunContext {
			if d.LocalRunContext == nil {
				if runContext, failure = d.runContextObject(ctx, in); failure != nil {
					return nil, failure
				}
			}
			if views, failure = d.templateViewsOf(ctx, in, runContext, attempt, startedAt); failure != nil {
				return nil, failure
			}
		}
		rendered, failure = d.render(ctx, in, staged, eachItem, views)
		if failure != nil {
			return nil, failure
		}
		preRendered = true
		config, err := encodeInputFile(configValue(rendered))
		if err != nil {
			return nil, FailCause(ReasonWorkdirFailed, err, "encode config.json: %v", err)
		}
		runJSON, err := encodeInputFile(payloadMapOf(in.GetRunInput()))
		if err != nil {
			return nil, FailCause(ReasonWorkdirFailed, err, "encode run.json: %v", err)
		}
		key, ok := computeMemoKey(in, config, runJSON, staged, item, d.profileMemoEntries(in))
		// note is the miss's log line, written only once STEP 5b′ lets the
		// container run, so a task this Orker refuses never logs that it is
		// running one.
		var note string
		switch {
		case !ok:
			// Even under refresh: nothing can be keyed, and no memo is written.
			trace.miss(memoKey{}, MemoMissInputUnhashed,
				"an input reference of task %q carries no sha256, so no memo key can be computed", in.GetTaskId())
			note = fmt.Sprintf("[ork] cache miss (%s): %s; running the container", MemoMissInputUnhashed, trace.result.GetMissDetail())
		case in.GetCache().GetRefresh():
			trace.result = &orkstackv1.CacheResult{
				Outcome:       orkstackv1.CacheOutcome_CACHE_OUTCOME_BYPASSED,
				Key:           key.Key,
				KeyComponents: key.Components,
			}
			note = "[ork] cache bypassed: the run was submitted with no_cache; running the container"
		default:
			if hit := d.lookupMemo(ctx, in, attempt, startedAt, key, trace); hit != nil {
				// A hit is committing before it writes anything; one the
				// stop's sweep took first writes nothing.
				if !stageFrom(ctx).toCommitting() {
					return nil, nil
				}
				// A hit runs no container and never waits on the cluster: its
				// ordinal is best-effort, and this run's commit carries it.
				// Without one (the store refused the claim), the commit keeps
				// Temporal's count, as it did before ordinals: never 0.
				sink.ClaimBestEffort(ctx)
				committing := sink.Ordinal()
				if committing == 0 {
					committing = attempt
				}
				hit.commit.Attempt = committing
				return d.commitHit(ctx, in, committing, startedAt, key, hit, trace)
			}
			note = fmt.Sprintf("[ork] cache miss (%s): %s; running the container",
				trace.result.GetMissReason(), trace.result.GetMissDetail())
		}

		// STEP 5b′. This Orker's own policy, for a cached task: STEP 3a's
		// check, asked only once the memo step did not hit (a miss, a
		// bypass, or no key at all), so a hit is never refused for a cap or
		// a policy this Orker holds more narrowly. BEFORE STEP 5c: no secret
		// is resolved or staged, and no artifact is fetched, for a task this
		// Orker refuses. The workspace exists by now; its deferred removal
		// cleans it up as it does after any other failure here.
		if failure := d.checkOrkerPolicy(in); failure != nil {
			return nil, failure
		}
		// STEP 5b″. The first heartbeat, awaited, then the claim: after the
		// memo step did not hit, before any artifact is fetched or secret
		// resolved (resume/design.md §27.7).
		if err := beat.AwaitFirstAnswer(ctx); err != nil {
			return nil, beforeClaimStopped(err)
		}
		if failure := sink.Claim(ctx); failure != nil {
			return nil, failure
		}
		trace.log("%s", note)

		// STEP 5c. What a hit did not need: the recorded artifact fetches,
		// then the secrets.
		beat.Phase("stage-artifacts")
		if failure := d.completeStaging(ctx, in, ws, staged); failure != nil {
			return nil, failure
		}
	}

	// STEP 5d. The run's context, read only for a task whose run-describing
	// keys task.json carries: after the commit check and the memo, so neither
	// a commit nor a hit is ever refused for it, and before the image, so a
	// read that fails pulls nothing.
	contextCached := cached || (d.LocalRunContext != nil && d.LocalRunContext.Cached)
	if !contextCached && d.LocalRunContext == nil {
		if runContext, failure = d.runContextObject(ctx, in); failure != nil {
			return nil, failure
		}
	}

	// STEP 6. The image — BEFORE the render, so task.json can carry what the
	// pull resolved.
	beat.Phase("image")
	image, failure := d.resolveImage(ctx, in)
	if failure != nil {
		return nil, failure
	}
	// STEP 6′. The image's declared device contracts against what its run
	// pinned, read from the image just pulled (checkDeclarations).
	if failure := d.checkDeclarations(ctx, in, image.GetPinned()); failure != nil {
		return nil, failure
	}

	// STEP 6b. The gpu units the task asks for, bound from its admission
	// under the held GPU host lock (dispatch_units.go); freed when its
	// container is removed.
	units, failure := d.bindUnits(ctx, in, admissionFrom(ctx))
	if failure != nil {
		return nil, failure
	}
	beat.setUnits(units.profile, units.indices)

	// STEP 6a. The task's identity tokens, for a task that declares one:
	// after the commit check and the memo step, so neither a committed result
	// nor a memo hit mints, and before the render (identity_attempt.go). The
	// files are removed with the attempt on every exit path.
	setupDeadline := d.identitySetupDeadline()
	var ids *identityAttempt
	identityIn := d.identityInput(in)
	if len(identityIn.GetIdentity().GetIdentities()) > 0 {
		beat.Phase("identity")
		var failure *Failure
		if ids, failure = d.setupIdentities(ctx, identityIn, attempt, ws.Root, sink.mask); failure != nil {
			return nil, failure
		}
		defer func() { cleanup.record(d.logger(), in, attempt, "identity", ids.dir, ids.remove()) }()
		beat.setIdentities(ids.refresher.liveIdentities)
		beat.setIssued(ids.refresher.attemptIdentities)
	}

	// STEP 6a′. The task's logins through its grants, its granted secrets and
	// its credentials (provider_attempt.go), in the same setup budget. The
	// logins are closed and the files removed on every exit path.
	use, failure := d.providerUseOf(in)
	if failure != nil {
		return nil, failure
	}
	var logins *providerAttempt
	if use != nil {
		beat.Phase("credentials")
		if logins, failure = d.setupProviders(ctx, setupDeadline, in, attempt, use, ids, ws, staged, beat); failure != nil {
			return nil, failure
		}
		defer func() { cleanup.record(d.logger(), in, attempt, "credentials", logins.dir, logins.close()) }()
	}

	localCreds, failure := d.setupLocalCredentials(in, ws.Root, sink.mask)
	if failure != nil {
		return nil, failure
	}
	if localCreds != nil {
		defer func() {
			cleanup.record(d.logger(), in, attempt, "credentials", localCreds.dir, localCreds.remove())
		}()
	}

	// STEP 7. Render, then compose and SEAL the input tree.
	beat.Phase("render")
	effectiveCPU, effectiveMem, resFailure := d.Policy.ResolveResources(in.GetResources())
	if resFailure != nil {
		return nil, resFailure
	}
	network, netFailure := d.Policy.ResolveNetwork(in.GetNetwork())
	if netFailure != nil {
		return nil, netFailure
	}
	// The hatch was refused, where this Orker cannot run it, by
	// checkOrkerPolicy at STEP 3a or 5b′: after the commit check and the memo
	// step, so a task that runs no container is never refused for it, and
	// before any secret, pull or render for a container that will not run.
	// Asked again here, beside its use, as the resources and network are: the
	// guard holds whatever a later step order skips.
	if failure := d.runAsOrkerFailure(in); failure != nil {
		return nil, failure
	}
	runAsOrkerUser := d.runsAsOrkerUser(in)

	// An item of a fan-out resolves its own element of the array the engine
	// counted, after staging (a task source is read from the staged
	// values.json) and before render (.each reads it).
	if !preRendered {
		if in.GetEach() != nil {
			eachItem, _, eachLines, failure = d.eachItemOf(ctx, in, ws)
			if failure != nil {
				return nil, failure
			}
		}
		var views *templateViews
		if readsRunContext {
			if views, failure = d.templateViewsOf(ctx, in, runContext, attempt, startedAt); failure != nil {
				return nil, failure
			}
		}
		rendered, failure = d.render(ctx, in, staged, eachItem, views)
		if failure != nil {
			return nil, failure
		}
	}
	if err := ws.WriteConfigJSON(rendered); err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "write config.json: %v", err)
	}
	if err := ws.WriteRunJSON(payloadMapOf(in.GetRunInput())); err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "write run.json: %v", err)
	}
	// The trace key is optional (§3.2): d.TraceContext is nil in every
	// deployment that does not trace, and ctx here is the one Phases.Begin
	// returned, which is what may carry a span.
	var traceCarrier map[string]string
	if d.TraceContext != nil {
		traceCarrier = d.TraceContext(ctx)
	}
	credentials, failure := credentialsOf(logins, in)
	if failure != nil {
		return nil, failure
	}
	if localCreds != nil {
		credentials = localCreds.refs
	}
	lineage := objectLineage(in, runContext)
	if d.LocalRunContext != nil {
		lineage = fixedLineage(d.LocalRunContext.Lineage)
	}
	contextRun, contextTask, failure := runContextTaskJSON(in, lineage, contextCached, attempt, attemptStart(ctx, startedAt))
	if failure != nil {
		return nil, failure
	}
	if err := ws.WriteTaskJSON(in, TaskContext{
		RunContext:     contextRun,
		TaskContext:    contextTask,
		Identities:     identitiesOf(ids, identityIn),
		Credentials:    credentials,
		Attempt:        attempt,
		Pool:           resolvedPool(in.GetPool()),
		Namespace:      artifacts.ResolveNamespace(in.GetNamespace()),
		RunAsOrkerUser: runAsOrkerUser,
		EffectiveCPU:   effectiveCPU,
		EffectiveMem:   effectiveMem,
		Network:        network,
		Image:          image,
		StagedInputs:   staged.artifacts,
		StagedUpstream: staged.upstream,
		StagedSecrets:  staged.secrets,
		Trace:          traceCarrier,
		// Nil for an unpinned task, which is what keeps paths.shared and
		// task.pin out of its task.json entirely (§3.2).
		Pin: in.GetPin(),
		// Nil for an attempt that is not an item of a fan-out, which keeps
		// the `each` key out of its task.json entirely.
		Each:               in.GetEach(),
		EachItem:           eachItem,
		EachLines:          eachLines,
		StagedEachUpstream: staged.eachUpstream,
	}); err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "write task.json: %v", err)
	}
	if err := ws.Seal(); err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "seal the input tree: %v", err)
	}
	if err := ws.SealSecrets(); err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "seal the secrets directory: %v", err)
	}

	// STEP 8. Create.
	beat.Phase("create")
	spec, failure := d.containerSpec(in, ws, image, sink.Ordinal(), network, effectiveCPU, effectiveMem, runAsOrkerUser)
	if failure != nil {
		return nil, failure
	}
	spec.Devices = devices
	spec.CDIDevices = units.cdi
	// The identity directory is a mount of its own, read-only, so a refresh
	// is seen inside the container and the sealed input tree never changes.
	if ids != nil {
		spec.Mounts = append(spec.Mounts, Mount{Source: ids.dir, Destination: identityMountPath, ReadOnly: true})
	}
	// The credentials likewise, and for the same reason.
	if logins != nil && logins.dir != "" {
		spec.Mounts = append(spec.Mounts, Mount{Source: logins.dir, Destination: credentialsMountPath, ReadOnly: true})
	}
	if localCreds != nil {
		spec.Mounts = append(spec.Mounts, Mount{Source: localCreds.dir, Destination: credentialsMountPath, ReadOnly: true})
	}
	for key, value := range units.labels {
		spec.Labels[key] = value
	}
	// Nothing is created for an attempt that is being stopped: a run
	// terminated during the pull leaves no container (resume/design.md
	// §26.2). Execute says how it was stopped.
	if err := ctx.Err(); err != nil {
		return nil, beforeClaimStopped(context.Cause(ctx))
	}
	// The devices again, just before create (profile_gate.go).
	if failure := d.profileRecheck(ctx, in, true); failure != nil {
		return nil, failure
	}
	// The ordinal is held from before the create: a create that failed may
	// still have made a container the daemon did not name, so an attempt
	// whose create failed keeps its claim unreleased, and the boot reap
	// releases it once it removes what the create left.
	sink.ContainerCreated()
	id, err := d.Runtime.Create(ctx, spec)
	if err != nil {
		if id != "" {
			sink.Container(id)
			d.removeFailedCreate(ctx, id, err)
		}
		return nil, d.runtimeFailure(err, "create the container")
	}
	beat.Container(id)
	sink.Container(id)
	// A declared capacity frees this attempt's reservation when the
	// container is removed, never before (capacity.go).
	admission := admissionFrom(ctx)
	admission.ContainerCreated(id)
	// Remove runs on a DETACHED context: cleanup must survive the
	// cancellation that caused it (§6.3).
	defer func() {
		removeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout)
		defer cancel()
		err := d.Runtime.Remove(removeCtx, id)
		if err != nil {
			sink.Write(fmt.Sprintf("[ork] container %s could not be removed: %v", id, err))
			d.logger().Warn("a container could not be removed; its removal will be tried again",
				"container", id, "run_id", in.GetRunId(), "task_id", in.GetTaskId(), "error", err)
			// A declared capacity tries again itself, so that the reservation
			// goes when the container does.
			if admission == nil {
				d.unremoved.owe(id, time.Time{})
			}
		}
		admission.ContainerRemoved(err)
		sink.ContainerRemoved(err)
	}()

	// STEP 9-10. Run, stream, and wait for exit, cancellation or the task
	// timeout.
	beat.Phase("run")
	// The refresher runs beside the container; a token that cannot be kept
	// stops it through the attempt's own cancellation, SIGTERM then SIGKILL
	// after the grace, and the attempt fails with the identity's reason.
	runCtx := ctx
	if ids != nil || logins != nil {
		var stopRun context.CancelCauseFunc
		runCtx, stopRun = context.WithCancelCause(ctx)
		defer stopRun(nil)
		onStop := func(f *Failure) { stopRun(errIdentityStopped{f}) }
		if ids != nil {
			ids.start(ctx, onStop)
		}
		if logins != nil {
			logins.start(ctx, onStop)
		}
	}
	capture, failure := d.runContainer(runCtx, in, ws, id, beat, stdoutLine, stderrLine, sink.mask)
	if ids != nil || logins != nil {
		byIdentity := stoppedByIdentity(ctx, runCtx, capture, failure)
		var stopped *Failure
		if logins != nil {
			stopped = logins.halt()
		}
		if ids != nil {
			if f := ids.stop(); f != nil {
				stopped = f
			}
		}
		switch {
		case byIdentity != nil:
			return nil, d.attachFailureDetail(context.WithoutCancel(ctx), in, ws, capture, image, sink.Ordinal(), byIdentity)
		case stopped != nil:
			d.logger().Warn("an identity token or a credential could not be kept after the container had ended; the container's own outcome stands",
				"run", in.GetRunId(), "task", in.GetTaskId(), "attempt", attempt, "reason", stopped.Reason)
		}
	}
	// A container that ended without this Orker taking it back (by itself, or
	// at the task's own timeout) is committing: its attempt reports how it
	// ended. One the stop's sweep took first is handed back, and nothing it
	// left is committed, even an exit 0 from a workload that traps SIGTERM.
	if ctx.Err() == nil && !stageFrom(ctx).toCommitting() {
		return nil, nil
	}
	if failure != nil {
		// Even a failure publishes what it produced.
		return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
	}

	// A cancelled attempt stops here. runContainer has already signalled,
	// waited out the grace period, killed and let the deferred Remove run;
	// continuing into validation would only produce a misleading
	// VALUES_MISSING for a container that was never allowed to finish.
	// One exception: a container that ended by itself, non-zero or stopped
	// through its runtime, before a lost heartbeat stopped the attempt. Nothing
	// was taken away from it, so how it ended is still its failure.
	if err := ctx.Err(); err != nil {
		lost, _ := heartbeatLost(ctx)
		if !lost || capture.status.Code == 0 && !capture.status.StoppedFromOutside {
			return nil, nil
		}
	}

	// STEP 11. Exit capture.
	beat.Phase("exit")
	// Before the code, because the code says nothing here: a container stopped
	// from outside exits with whatever the stop made of it, and one whose handler
	// exits 0 must not have what it left committed as this task's result.
	// runContainer reaches here only for a container this Orker did not signal.
	if capture.status.StoppedFromOutside {
		format := "task %q: the container exited %d after its runtime was stopping it: its daemon shut down or " +
			"restarted, or someone stopped or signalled the container through it. So the exit says " +
			"nothing about the workload"
		if capture.status.WaitFailed {
			format = "task %q: the Orker's wait for the container could not reach its runtime; " +
				"the runtime's events said it stopped the container, which then exited %d"
		}
		failure := Fail(ReasonContainerStoppedByRuntime, format, in.GetTaskId(), capture.status.Code)
		// Whether this Orker was stopping when the exit was observed: only
		// then may the runtime's stop be typed as the stop's (emission.go).
		failure.DuringStop = d.Stopping != nil && d.Stopping()
		if capture.status.RuntimeWentAway {
			failure.RuntimeWentAway = true
			failure.Message += "; its connection to the runtime then ended, so the runtime itself went away as it stopped the container"
		}
		if capture.status.LogsIncomplete != "" {
			failure.Message += ". The attempt's logs may be incomplete: " + capture.status.LogsIncomplete
		}
		return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
	}
	if capture.status.Code != 0 {
		failure := Fail(ReasonContainerExitNonzero,
			"task %q: the container exited %d", in.GetTaskId(), capture.status.Code)
		switch {
		case capture.status.OOMKilled:
			failure = Fail(ReasonContainerOOMKilled,
				"task %q: the container exited %d after the kernel killed a process in it for exceeding its "+
					"memory limit of %s; raise `resources.memory` to give it more memory",
				in.GetTaskId(), capture.status.Code, effectiveMem)
		case capture.status.OOMUnknown != "":
			// Said, never read as "not killed for memory"; the category is the
			// exit's, as ever. It says what the runtime could not tell, which
			// the attempt's usage may yet know from the container's cgroup.
			failure.Message += fmt.Sprintf("; the runtime could not say whether the kernel killed it for exceeding its memory limit (it answered: %s)",
				capture.status.OOMUnknown)
		default:
			// The reason rests on the runtime's word only (E170-D4). When it
			// answered false but the cgroup counted kills, the exit keeps
			// CONTAINER_EXIT_NONZERO and says what the cgroup saw, so a host
			// that measures usage does not change the reason.
			if kills := measuredOf(beat).cgroupOOMKills; kills > 0 {
				failure.Message += fmt.Sprintf("; the container's cgroup counted %d kills for memory, which the runtime did not report", kills)
				d.logger().Warn("the container runtime did not report the container as OOM-killed, but its cgroup counted kills for memory",
					"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "oom_kills", kills)
			}
		}
		// Not guessed at: the status stands as the workload's, and says what it
		// rests on.
		switch {
		case capture.status.StopCauseUnrecorded:
			failure.Message += ". This container runtime does not record whether it stopped a container, so " +
				stopCauseUnknownWords
		case capture.status.StopCauseUnknown && capture.status.StopWatchFailure != nil:
			failure.Message += fmt.Sprintf(". The container runtime's events could not be followed (%s: %v), so ",
				capture.status.StopWatchFailure.Stage, capture.status.StopWatchFailure.Err) + stopCauseUnknownWords
		case capture.status.StopCauseUnknown:
			failure.Message += ". The container runtime's events ended before they said how the container ended, so " +
				stopCauseUnknownWords
		}
		if capture.status.LogsIncomplete != "" {
			failure.Message += ". The attempt's logs may be incomplete: " + capture.status.LogsIncomplete
		}
		return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
	}

	// STEP 12. Validate — INCLUDING readability — and bound the projected
	// commit before any byte is uploaded.
	beat.Phase("validate")
	// Every read of what the workload left goes through the confined tree,
	// never a host path, so no link it wrote reaches outside it (OutputTree).
	output, failure := OpenOutputTree(ws.Output)
	if failure != nil {
		return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
	}
	defer func() { _ = output.Close() }()
	values, failure := output.ReadValues(in.GetLimits())
	if failure != nil {
		return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
	}
	// Before any byte is uploaded: a result holding one of the task's
	// secrets fails the attempt, so no object and no history event holds it.
	if failure := sink.mask.checkValues(values); failure != nil {
		return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
	}
	scanned, failure := output.ScanArtifacts(in.GetLimits())
	if failure != nil {
		return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
	}
	for _, artifact := range scanned {
		if _, failure := artifact.Open(); failure != nil {
			return nil, d.attachFailureDetail(ctx, in, ws, capture, image, sink.Ordinal(), failure)
		}
	}

	// STEP 13. Hash, bound, upload, commit.
	beat.Phase("commit")
	return d.commit(ctx, in, ws, capture, image, scanned, values, sink.Ordinal(), startedAt, trace)
}

// ---------------------------------------------------------------- step 0

// adopt implements the §5.4 retry-start check.
//
// A commit that exists and matches means this activity already finished
// durably. Adopting it is what makes "Orker died after commit.json, before
// Temporal completion" a container that ran ONCE rather than twice.
func (d *OCIDispatcher) adopt(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	attempt int32,
) (*orkstackv1.ExecuteTaskResult, *Failure) {
	uri := in.GetCommitUri()
	if recordedRun(in) && (uri == "" || d.Commits == nil) {
		return nil, Fail(ReasonCommitIdentity, "task %q is of a run whose results the engine records, and its input names no commit key or this Orker has no commit store", in.GetTaskId())
	}
	if uri == "" || d.Commits == nil {
		return nil, nil
	}
	// A run whose results the engine records reads its engine's record and
	// nothing under metadata/commits/: a commit there, whoever wrote it, is
	// not this task's result (docs/TASK_IDENTITY.md, "Results the engine
	// records").
	recorded := recordedRun(in)
	if recorded {
		attested, err := artifacts.AttestedCommitURI(uri)
		if err != nil {
			return nil, FailCause(ReasonCommitIdentity, err, "the task's commit uri %s names no commit key: %v", uri, err)
		}
		uri = attested
	}
	record, err := d.Commits.Get(ctx, uri)
	switch {
	case err == nil:
	case errors.Is(err, artifacts.ErrNotFound):
		return nil, nil
	case errors.Is(err, artifacts.ErrCommitUndecodable):
		// One immediate reread, within this attempt. If it decodes, continue
		// at the matching branch; if it does not, the stored bytes are
		// corrupt rather than in flight.
		select {
		case <-ctx.Done():
			return nil, nil
		case <-time.After(undecodableRereadDelay):
		}
		record, err = d.Commits.Get(ctx, uri)
		if err != nil {
			if errors.Is(err, artifacts.ErrNotFound) {
				return nil, nil
			}
			if errors.Is(err, artifacts.ErrCommitUndecodable) {
				return nil, FailCause(ReasonCommitUndecodable, err,
					"an object exists at %s but is still not a valid ActivityCommit after an "+
						"in-attempt reread (%d bytes); the stored bytes are corrupt, not in flight: %v",
					uri, record.Bytes, err)
			}
			return nil, FailCause(ReasonCommitReadFailed, err, "read the commit at %s: %v", uri, err)
		}
	default:
		// Execution NEVER proceeds on an unknown commit state: running the
		// container blind could duplicate a durably committed result.
		return nil, FailCause(ReasonCommitReadFailed, err,
			"the commit store at %s could not be read: %v", uri, err)
	}

	commit := record.Commit
	if commit.GetSchemaVersion() != artifacts.CommitSchemaVersion {
		return nil, Fail(ReasonCommitSchema,
			"the commit at %s has schema_version %d; this orker understands %d, and an orker that "+
				"cannot read a commit must neither overwrite it nor re-run past it",
			uri, commit.GetSchemaVersion(), artifacts.CommitSchemaVersion)
	}
	if mismatch := commitIdentityMismatch(commit, in); mismatch != "" {
		return nil, Fail(ReasonCommitIdentity,
			"the commit at %s is for a different activity: %s", uri, mismatch)
	}
	if recorded && commit.GetRecorded() == nil {
		return nil, Fail(ReasonCommitIdentity,
			"the record at %s carries no engine's recording, so no engine wrote it", uri)
	}

	d.logger().Info("adopted durable activity commit",
		"commit_uri", uri,
		"run_id", in.GetRunId(),
		"task_id", in.GetTaskId(),
		"committing_attempt", commit.GetAttempt(),
		"retry_attempt", attempt)

	result := &orkstackv1.ExecuteTaskResult{
		TaskId:          in.GetTaskId(),
		ExitCode:        commit.GetExitCode(),
		Commit:          &orkstackv1.CommitRef{Uri: uri, Sha256: record.SHA256, Etag: record.ETag, CreatedAt: commit.GetFinishedAt()},
		Artifacts:       commit.GetArtifacts(),
		SystemArtifacts: commit.GetSystemArtifacts(),
		ValuesRef:       commit.GetValues(),
		Image:           commit.GetImage(),
		CommitAdopted:   true,
		StartedAt:       commit.GetStartedAt(),
		FinishedAt:      commit.GetFinishedAt(),
		OrkerId:         d.OrkerID,
		// The attempt is the COMMITTING attempt's, not this one's. Without it
		// the engine could not populate TaskRun.attempt identically for fresh
		// and adopted results, and a read-model difference would be decided by
		// nothing but which Orker happened to crash.
		Attempt: commit.GetAttempt(),
	}
	// A cached task's adopted result carries the committing attempt's memo
	// decision: a retry after a hit's commit returns the hit, never a fresh
	// run. memo_written is never reconstructed (the commit cannot know it).
	if cachedInput(in) {
		result.Cache = commit.GetCache()
	}

	// Adoption reconstructs the FULL result, including the inline copy.
	// Otherwise the same task would produce a populated TaskRun.output on a
	// fresh attempt and an empty one on an adopted attempt.
	values := commit.GetValues()
	if values.GetSizeBytes() > 0 && values.GetSizeBytes() <= InlineValuesLimit {
		raw, failure := d.refetchValues(ctx, values)
		if failure != nil {
			return nil, failure
		}
		result.ValuesJson = raw
		result.ValuesInlined = true
	}
	return result, nil
}

func (d *OCIDispatcher) logger() *slog.Logger {
	if d.Logger != nil {
		return d.Logger
	}
	return slog.Default()
}

// refetchValues re-reads a small committed values.json so an adopted result
// carries the same inline bytes a fresh one would.
//
// Adoption does NOT re-verify artifact bytes — they may have been expired by a
// lifecycle rule, and a commit is a record of what happened, not a live
// guarantee that every byte still exists. values is the one exception, because
// it is being COPIED into the result rather than merely referenced.
func (d *OCIDispatcher) refetchValues(ctx context.Context, ref *orkstackv1.ArtifactRef) ([]byte, *Failure) {
	return d.refetchCommittedValues(ctx, ref, InlineValuesLimit)
}

// commitIdentityMismatch compares exactly the seven identity fields of §5.4.
//
// image.platform_digest and image.platform are deliberately NOT compared. They
// are audit data recorded by the winning attempt: the engine leaves both empty
// in ExecuteTaskInput, so comparing them would reject EVERY adoption, and on a
// mixed-architecture pool it would additionally reject two well-formed
// attempts of the same activity for differing on a fact that is allowed to
// differ. The index digest is the identity because it is what was pinned, what
// was pulled, and what does not vary by host.
func commitIdentityMismatch(commit *orkstackv1.ActivityCommit, in *orkstackv1.ExecuteTaskInput) string {
	checks := []struct {
		field, stored, wanted string
	}{
		{"namespace", commit.GetNamespace(), artifacts.ResolveNamespace(in.GetNamespace())},
		{"run_id", commit.GetRunId(), in.GetRunId()},
		{"task_id", commit.GetTaskId(), in.GetTaskId()},
		{"orkflow_definition_digest", commit.GetOrkflowDefinitionDigest(), in.GetOrkflowDefinitionDigest()},
		{"idempotency_key", commit.GetIdempotencyKey(), in.GetIdempotencyKey()},
		{"image.index_digest", commit.GetImage().GetIndexDigest(), in.GetImage().GetIndexDigest()},
	}
	for _, check := range checks {
		if check.stored != check.wanted {
			return fmt.Sprintf("%s is %q, this activity's is %q", check.field, check.stored, check.wanted)
		}
	}
	return ""
}

// ---------------------------------------------------------------- steps 5-8

// stagedInputs is what input staging produced, in the shape task.json needs.
type stagedInputs struct {
	// mask is the attempt's masker, which every resolved secret is
	// registered with before the container can print it.
	mask      *attemptMask
	artifacts []taskJSONInputArtifact
	upstream  []taskJSONUpstream
	secrets   []taskJSONSecret
	// paths maps "<producer>/<name>" to the CONTAINER path, for the render's
	// `artifact` helper. The helper returns a container path because that is
	// the only path the workload can open.
	paths map[string]string
	// upstreamValues maps a task id to its decoded values.json, for the
	// render's .tasks.<id>.output.
	upstreamValues map[string]map[string]any
	// upstreamArtifacts maps a task id to its refs, for .tasks.<id>.artifacts.
	upstreamArtifacts map[string][]*orkstackv1.ArtifactRef
	// eachUpstream lists every fan-out upstream staged for a direct
	// dependent, for task.json inputs.eachUpstream — and for a cached task's
	// memo key, because a zero-item fan-in stages no file.
	eachUpstream []taskJSONEachUpstream

	// inputFiles is every staged-or-deferred input file, by container path,
	// task.json name and reference digest: what a cached task's memo key
	// covers. Built in both modes.
	inputFiles []memoInputFile
	// inputUnhashed is set when any staged reference carried no sha256: no
	// memo key can be computed (INPUT_UNHASHED).
	inputUnhashed bool
	// deferred lists the artifact fetches stageInputs recorded instead of
	// performing (deferBytes), in order; completeStaging performs them.
	deferred []deferredFetch
	// secretsDeferred is set when stageInputs skipped secret resolution
	// (deferBytes); completeStaging resolves them.
	secretsDeferred bool

	// leases are this attempt's holds on staging-cache entries, released
	// when the attempt ends (releaseStaging) so a concurrent attempt staging
	// the same digest links the same download instead of fetching it again.
	leaseMu sync.Mutex
	leases  []*stageLease
}

func (s *stagedInputs) hold(lease *stageLease) {
	s.leaseMu.Lock()
	s.leases = append(s.leases, lease)
	s.leaseMu.Unlock()
}

// releaseStaging drops every staging-cache hold this attempt took. Safe on a
// nil receiver and safe to call twice.
func (s *stagedInputs) releaseStaging() {
	if s == nil {
		return
	}
	s.leaseMu.Lock()
	leases := s.leases
	s.leases = nil
	s.leaseMu.Unlock()
	for _, lease := range leases {
		lease.Release()
	}
}

// noteInputFile records one input file for the memo key.
func (s *stagedInputs) noteInputFile(containerPath, name, sha string) {
	if sha == "" {
		s.inputUnhashed = true
	}
	s.inputFiles = append(s.inputFiles, memoInputFile{
		Path:    containerPath,
		NameB64: EncodeArtifactName(name),
		SHA256:  sha,
	})
}

// fetchOrDefer queues ref for download into hostPath now (into now, which
// fetchAll performs), or — with deferBytes — records it for completeStaging.
func fetchOrDefer(staged *stagedInputs, now *[]deferredFetch, deferBytes bool,
	ref *orkstackv1.ArtifactRef, hostPath string) {
	if deferBytes {
		staged.deferred = append(staged.deferred, deferredFetch{ref: ref, hostPath: hostPath})
		return
	}
	*now = append(*now, deferredFetch{ref: ref, hostPath: hostPath})
}

// fetchAll downloads every fetch, transferLimit at a time, each digest-verified
// into its own path (creating its directory). The tree it builds is the same
// whatever order the downloads finish in, because every fetch owns its path;
// the failure it reports is the lowest-index one, which is the one a serial
// loop would have reported.
func (d *OCIDispatcher) fetchAll(ctx context.Context, staged *stagedInputs, fetches []deferredFetch) *Failure {
	failures := make([]*Failure, len(fetches))
	at, err := eachBounded(ctx, len(fetches), d.transferLimit(), func(ctx context.Context, i int) error {
		fetch := fetches[i]
		if err := os.MkdirAll(filepath.Dir(fetch.hostPath), 0o755); err != nil {
			failures[i] = FailCause(ReasonWorkdirFailed, err, "stage input artifact %q: %v", fetch.ref.GetName(), err)
			return err
		}
		if failure := d.fetchInto(ctx, staged, fetch.ref, fetch.hostPath); failure != nil {
			failures[i] = failure
			return failure
		}
		return nil
	})
	if err == nil {
		return nil
	}
	if failures[at] != nil {
		return failures[at]
	}
	return FailCause(ReasonInputUnavailable, err, "stage input artifacts: %v", err)
}

// stageInputs stages every upstream contribution and the secrets. With
// deferBytes false every download happens here; with deferBytes true — a
// cached task's attempt — everything is built the same way, upstream
// values.json objects are still fetched and verified (the render reads them),
// but every artifact download, and the secrets, are recorded for
// completeStaging instead of performed.
//
// The walk that builds task.json's lists is serial and in today's order; only
// the downloads it queues run in parallel (fetchAll), so task.json, the memo
// key and the render are byte-identical to a serial staging.
func (d *OCIDispatcher) stageInputs(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	ws *Workspace,
	deferBytes bool,
	mask *attemptMask,
	preflight *orkstackv1.CommitResultResponse,
) (result *stagedInputs, failure *Failure) {
	staged := &stagedInputs{
		mask:              mask,
		artifacts:         []taskJSONInputArtifact{},
		upstream:          []taskJSONUpstream{},
		secrets:           []taskJSONSecret{},
		paths:             map[string]string{},
		upstreamValues:    map[string]map[string]any{},
		upstreamArtifacts: map[string][]*orkstackv1.ArtifactRef{},
	}
	// A failed staging hands back no stagedInputs, so it drops its own holds.
	defer func() {
		if failure != nil {
			staged.releaseStaging()
		}
	}()

	var (
		now []deferredFetch
		// decode lists the plain upstreams' values.json to decode for the
		// render once they are on disk.
		decode []struct{ producer, hostPath string }
	)
	for _, up := range in.GetUpstream() {
		producer := up.GetTaskId()
		// A fan-out upstream carries no commit of its own: its items do, and
		// they are staged one directory per item (§3.1).
		if up.GetEach() != nil {
			if failure := d.stageEachUpstream(ctx, in, ws, up, staged, &now, deferBytes); failure != nil {
				return nil, failure
			}
			continue
		}
		// A run whose results the engine records stages an upstream only
		// from its engine record (recorded_results.go): a container's commit,
		// an awaited or a composed task's own (record_uri), and what the run
		// received as the engine answered it. A ref with none is a failed
		// need's, given to a failure handler: it has no result, so no record.
		if recordedRun(in) {
			check := d.checkUpstreamRecord
			switch {
			case producer == dsl.InputsProducer:
				check = func(_ context.Context, in *orkstackv1.ExecuteTaskInput, up *orkstackv1.UpstreamRef) *Failure {
					return checkReceived(in, up, preflight)
				}
			case up.GetRecordUri() != "":
				check = d.checkUpstreamValues
			}
			if failure := check(ctx, in, up); failure != nil {
				return nil, failure
			}
		}
		staged.upstreamArtifacts[producer] = up.GetArtifacts()

		for _, ref := range up.GetArtifacts() {
			hostDir := filepath.Join(ws.Input, "artifacts", safeComponent(producer))
			if err := os.MkdirAll(hostDir, 0o755); err != nil {
				return nil, FailCause(ReasonWorkdirFailed, err,
					"stage input artifacts for %q: %v", producer, err)
			}
			safe := safeComponent(ref.GetName())
			hostPath := filepath.Join(hostDir, safe)
			containerPath := ContainerInputArtifacts + "/" + safeComponent(producer) + "/" + safe

			fetchOrDefer(staged, &now, deferBytes, ref, hostPath)
			staged.noteInputFile(containerPath, ref.GetName(), ref.GetSha256())
			entry := taskJSONInputArtifact{
				Producer:    producer,
				NameB64:     EncodeArtifactName(ref.GetName()),
				Path:        containerPath,
				SizeBytes:   ref.GetSizeBytes(),
				SHA256:      ref.GetSha256(),
				ContentType: ref.GetContentType(),
			}
			// name is present only when the exact name is valid UTF-8;
			// nameB64 is always present and authoritative (§3.2).
			if utf8.ValidString(ref.GetName()) {
				entry.Name = ref.GetName()
			}
			staged.artifacts = append(staged.artifacts, entry)
			staged.paths[producer+"/"+ref.GetName()] = containerPath
		}

		// The ancestor's committed values.json, fetched by reference. Fan-in
		// is O(ancestors) small records, never a transitive copy of every
		// ancestor's payload (OQ-2). Always fetched now, even under
		// deferBytes: the render reads it.
		if values := up.GetValues(); values.GetUri() != "" {
			hostDir := filepath.Join(ws.Input, "upstream", safeComponent(producer))
			if err := os.MkdirAll(hostDir, 0o755); err != nil {
				return nil, FailCause(ReasonWorkdirFailed, err,
					"stage upstream values for %q: %v", producer, err)
			}
			hostPath := filepath.Join(hostDir, "values.json")
			now = append(now, deferredFetch{ref: values, hostPath: hostPath})
			valuesPath := ContainerUpstream + "/" + safeComponent(producer) + "/values.json"
			staged.noteInputFile(valuesPath, "values.json", values.GetSha256())
			staged.upstream = append(staged.upstream, taskJSONUpstream{
				TaskID:     producer,
				ValuesPath: valuesPath,
			})
			decode = append(decode, struct{ producer, hostPath string }{producer, hostPath})
		}
	}

	if failure := d.fetchAll(ctx, staged, now); failure != nil {
		return nil, failure
	}
	for _, values := range decode {
		if raw, err := os.ReadFile(values.hostPath); err == nil {
			decoded := map[string]any{}
			if json.Unmarshal(raw, &decoded) == nil {
				staged.upstreamValues[values.producer] = decoded
			}
		}
	}

	// A cached task's secrets wait for its memo step: a hit reads none.
	if deferBytes {
		staged.secretsDeferred = len(in.GetSecrets()) > 0
		return staged, nil
	}
	if failure := d.stageSecrets(in, ws, staged); failure != nil {
		return nil, failure
	}
	return staged, nil
}

// stageSecrets resolves and writes every secret. The value never appears in
// a proto message, in Temporal history, in the archive, in a log chunk, or in
// task.json — task.json carries only names and paths (§9.4).
func (d *OCIDispatcher) stageSecrets(in *orkstackv1.ExecuteTaskInput, ws *Workspace, staged *stagedInputs) *Failure {
	// Their directory first, on the secrets storage: only now, so a memo
	// hit, which reads none, never asks for it.
	if failure := d.placeAttemptSecrets(in, ws); failure != nil {
		return failure
	}
	resolved := make([]secretValue, 0, len(in.GetSecrets()))
	for _, secret := range in.GetSecrets() {
		// One read through a grant is written once the attempt has logged in
		// (setupProviders).
		if provider.ReadByGrant(secret.GetSource(), secret.GetGrant()) {
			continue
		}
		value, failure := d.resolveSecret(secret)
		if failure != nil {
			return failure
		}
		resolved = append(resolved, secretValue{name: secret.GetName(), value: value, unmasked: secret.GetUnmasked()})
		if failure := writeSecret(ws, staged, secret.GetName(), value); failure != nil {
			return failure
		}
	}
	// Registered once every value is read and before the container exists,
	// so nothing can print one the masker has not heard of.
	return staged.mask.register(resolved)
}

// writeSecret writes one secret's value into the input tree, before it is
// sealed, and names it for task.json.
func writeSecret(ws *Workspace, staged *stagedInputs, name string, value []byte) *Failure {
	if err := os.WriteFile(filepath.Join(ws.Secrets, name), value, 0o600); err != nil {
		return FailCause(ReasonSecretUnresolved, err, "write secret %q: %v", name, err)
	}
	staged.secrets = append(staged.secrets, taskJSONSecret{Name: name, Path: ContainerSecrets + "/" + name})
	return nil
}

// fetchInto puts one referenced artifact's verified bytes at dest.
//
// A reference with a sha256 goes through the staging cache: the bytes are
// downloaded and verified once per digest for every attempt staging them at
// the same time, and hard-linked into each attempt's input tree, with this
// attempt holding the entry (staged.hold) until it ends. When the cache cannot
// serve — its directory cannot be made, or the link fails (EXDEV, a filesystem
// without hard links) — the bytes are downloaded straight to dest, as they
// always were. A reference with no sha256 cannot be keyed, so it is always
// downloaded directly.
func (d *OCIDispatcher) fetchInto(ctx context.Context, staged *stagedInputs, ref *orkstackv1.ArtifactRef, dest string) *Failure {
	if d.Store == nil {
		return Fail(ReasonInputUnavailable, "this orker has no artifact store")
	}
	if ref.GetSha256() == "" || staged == nil {
		return d.downloadInto(ctx, ref, dest)
	}
	cache := d.stagingCache()
	path, lease, failure := cache.acquire(ctx, ref, d.downloadInto)
	if failure != nil {
		if failure.Reason == ReasonWorkdirFailed {
			// The cache's own disk work failed; the download itself may not.
			return d.downloadInto(ctx, ref, dest)
		}
		return failure
	}
	if err := cache.linkInto(path, dest); err != nil {
		lease.Release()
		return d.downloadInto(ctx, ref, dest)
	}
	staged.hold(lease)
	return nil
}

// downloadInto downloads one referenced artifact to dest and verifies its
// digest.
func (d *OCIDispatcher) downloadInto(ctx context.Context, ref *orkstackv1.ArtifactRef, dest string) *Failure {
	if d.Store == nil {
		return Fail(ReasonInputUnavailable, "this orker has no artifact store")
	}
	reader, err := d.Store.Get(ctx, ref.GetUri())
	if err != nil {
		return FailCause(ReasonInputUnavailable, err,
			"fetch input artifact %q from %s: %v", ref.GetName(), ref.GetUri(), err)
	}
	defer func() { _ = reader.Close() }()

	file, err := os.Create(dest)
	if err != nil {
		return FailCause(ReasonWorkdirFailed, err, "stage input artifact %q: %v", ref.GetName(), err)
	}
	if _, err := io.Copy(file, reader); err != nil {
		_ = file.Close()
		return FailCause(ReasonInputUnavailable, err,
			"fetch input artifact %q from %s: %v", ref.GetName(), ref.GetUri(), err)
	}
	if err := file.Close(); err != nil {
		return FailCause(ReasonWorkdirFailed, err, "stage input artifact %q: %v", ref.GetName(), err)
	}

	// A recorded digest that does not match the fetched bytes is the store
	// contradicting the commit that referenced it. It is terminal: no retry
	// makes corrupt bytes correct.
	if want := ref.GetSha256(); want != "" {
		got, _, err := HashFile(dest)
		if err != nil {
			return FailCause(ReasonInputUnavailable, err,
				"hash the staged input artifact %q: %v", ref.GetName(), err)
		}
		if got != want {
			return Fail(ReasonInputCorrupt,
				"input artifact %q from %s hashes to %s but its reference records %s",
				ref.GetName(), ref.GetUri(), got, want)
		}
	}
	return nil
}

func (d *OCIDispatcher) resolveSecret(ref *orkstackv1.SecretRef) ([]byte, *Failure) {
	scheme, locator := SplitSecretSource(ref.GetSource())
	if !d.Policy.AllowsSecretScheme(scheme) {
		return nil, Fail(ReasonSecretSchemeForbid,
			"secret %q uses source scheme %s, which this orker does not resolve (allowed: %s)",
			ref.GetName(), dsl.QuoteSecretSource(scheme), strings.Join(d.Policy.SecretSchemes, ", "))
	}
	// The floor again, beside the read: this is the function that reads the
	// value, and the check that protects the value lives here whatever a
	// caller checked first.
	if failure := d.secretFloorFailure(ref); failure != nil {
		return nil, failure
	}
	switch scheme {
	case "env":
		value, ok := os.LookupEnv(locator)
		if !ok {
			return nil, Fail(ReasonSecretUnresolved,
				"secret %q: environment variable %s is not set on this orker", ref.GetName(), dsl.QuoteSecretSource(locator))
		}
		return []byte(value), nil
	case "file":
		value, err := os.ReadFile(locator)
		if err != nil {
			return nil, FailCause(ReasonSecretUnresolved, err,
				"secret %q: read %s: %v", ref.GetName(), locator, err)
		}
		return value, nil
	default:
		return nil, Fail(ReasonSecretSchemeForbid,
			"secret %q: source scheme %s is unknown", ref.GetName(), dsl.QuoteSecretSource(scheme))
	}
}

// ReasonProfileDeclarationMismatch: the image the attempt pulled declares,
// in its own interface label, a contract of a profile the task names other
// than the one its run pinned as the image's need, or declares one where the
// run pinned the profile as undeclared. Create pinned the
// declaration from this very image, so a difference is a definition that
// does not hold: a ContractViolation, never retried, and no container is
// created.
const ReasonProfileDeclarationMismatch = "PROFILE_DECLARATION_MISMATCH"

// ReasonGPUCountRequired: the task names this Orker's gpu profile and asks
// for no unit (resources.gpu unset). A gpu profile passes a task nothing but
// its units, so the definition does not hold: a ContractViolation, never
// retried, found at step 3c before any container.
const ReasonGPUCountRequired = "GPU_COUNT_REQUIRED"

// profileGate is execute's STEP 3c (profile_gate.go, profile_contracts.go):
// each profile the task names offered here, its devices as audited, and the
// contract that serves the run. It returns that contract's devices, and
// beat records the selection for the attempt record. A task naming no
// profile passes with no device and no read of the host.
func (d *OCIDispatcher) profileGate(in *orkstackv1.ExecuteTaskInput, beat *Heartbeater) ([]DeviceMapping, *Failure) {
	if len(in.GetDevices()) == 0 {
		return nil, nil
	}
	beat.Phase("profiles")
	// A gpu profile passes a task only its units, so a task naming the
	// declared one with no count is a definition that cannot hold, whatever
	// the profile's state on this Orker (offered, waiting for the host lock,
	// drifted): checked before the drift check and the contract.
	if d.profiles != nil && in.GetResources().GetGpu() == 0 {
		if p, ok := gpuProfileOf(d.profiles.declared); ok &&
			slices.ContainsFunc(in.GetDevices(), func(r *orkstackv1.ProfileRef) bool { return r.GetName() == p.Name }) {
			return nil, Fail(ReasonGPUCountRequired,
				"task %q names the gpu profile %q and asks for no unit; set resources.gpu to the units it needs", in.GetTaskId(), p.Name)
		}
	}
	if d.profiles == nil {
		return nil, Fail(ReasonProfileNotOffered, "task %q names profiles, and this Orker offers none", in.GetTaskId())
	}
	devices, picked, failure := d.profiles.gateSelect(in.GetDevices(), d.deviceInspector(), time.Now())
	if failure != nil {
		return nil, failure
	}
	beat.setProfiles(d.effectiveProfiles(in.GetDevices(), picked))
	return devices, nil
}

// profileRecheck is the device comparison just before the container is
// created (beforeCreate, which also asks the engine's runtime once and rescans
// the spec directories) and again just before it is started.
func (d *OCIDispatcher) profileRecheck(ctx context.Context, in *orkstackv1.ExecuteTaskInput, beforeCreate bool) *Failure {
	if len(in.GetDevices()) == 0 {
		return nil
	}
	if d.profiles == nil {
		return Fail(ReasonProfileNotOffered, "task %q names profiles, and this Orker offers none", in.GetTaskId())
	}
	return d.profiles.recheck(ctx, in.GetDevices(), d.deviceInspector(), time.Now(), beforeCreate)
}

// effectiveProfiles is what the attempt record says each profile ran under:
// the contract step 3c selected, the labels the run pinned, and whether the
// task's image chose the contract. picked holds one selection per ref, in
// the refs' order.
func (d *OCIDispatcher) effectiveProfiles(refs []*orkstackv1.ProfileRef, picked []contractSelection) []*orkstackv1.EffectiveProfile {
	kinds := map[string]orkstackv1.ProfileKind{}
	for _, p := range d.profiles.declared.List {
		kinds[p.Name] = p.Kind
	}
	out := make([]*orkstackv1.EffectiveProfile, 0, len(picked))
	for i, sel := range picked {
		ref := refs[i]
		pinned := ref.GetIdentityDigest() != ""
		labels := make([]string, 0, len(ref.GetContracts()))
		for _, c := range ref.GetContracts() {
			labels = append(labels, c.GetLabel())
			pinned = pinned || len(c.GetIdentityDigests()) > 0
		}
		out = append(out, &orkstackv1.EffectiveProfile{
			Name:           sel.Name,
			Kind:           kinds[sel.Name],
			IdentityPinned: pinned,
			Contract:       sel.Label,
			RunContracts:   labels,
			Declared:       sel.Declared,
		})
	}
	return out
}

// checkDeclarations is the declaration check after STEP 6 (design
// rollout-revision §2.3): the pulled image's own interface label, read
// locally, compared with what the run pinned for each profile the task
// names. It compares only where the label declares the profile, so an image
// silent about it (no label, one without devices:, or one that does not
// read; an `@label` override on an image that cannot declare) runs on the
// run's pin. A ref that carries no contracts has no declaration
// to compare, and a task with no such ref reads no label.
func (d *OCIDispatcher) checkDeclarations(ctx context.Context, in *orkstackv1.ExecuteTaskInput, pinned string) *Failure {
	var refs []*orkstackv1.ProfileRef
	for _, ref := range in.GetDevices() {
		if len(ref.GetContracts()) > 0 || ref.GetDeclared() {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	raw, ok, err := d.Runtime.ImageLabel(ctx, pinned, dsl.InterfaceLabel)
	if err != nil {
		// Not a pass and not the image's fault: the runtime could not say.
		// The attempt never started, so it runs again within the run's
		// never-started budget.
		return neverStarted(FailCause(ReasonRuntimeStateUnknown, err,
			"task %q: read the interface label of %s to check its device contracts: %v", in.GetTaskId(), pinned, err))
	}
	var declared map[string]string
	if ok {
		iface, parseErr := dsl.ParseInterfaceLabel(raw)
		if parseErr != nil {
			// A label that does not read declares nothing, as create judged
			// it: a task naming a profile of such an image was created only
			// with its contract written out, which is the run's pin.
			d.logger().Warn("the image's interface label cannot be read; its device contracts are not compared",
				"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "image", pinned, "error", parseErr)
			return nil
		}
		declared = iface.GetDevices()
	}
	for _, ref := range refs {
		label, says := declared[ref.GetName()]
		if !says {
			continue
		}
		switch {
		case !ref.GetDeclared():
			return Fail(ReasonProfileDeclarationMismatch,
				"task %q: profile %q: the image declares contract %q, and the run pinned the profile as undeclared",
				in.GetTaskId(), ref.GetName(), label)
		case len(ref.GetContracts()) != 1 || ref.GetContracts()[0].GetLabel() != label:
			var want []string
			for _, c := range ref.GetContracts() {
				want = append(want, c.GetLabel())
			}
			return Fail(ReasonProfileDeclarationMismatch,
				"task %q: profile %q: the image declares contract %q, and the run pinned %q",
				in.GetTaskId(), ref.GetName(), label, strings.Join(want, ", "))
		}
	}
	return nil
}

// resolveImage pulls the pinned image, or loads it from an embedded OCI layout.
func (d *OCIDispatcher) resolveImage(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
) (*orkstackv1.ImageRef, *Failure) {
	pinned := in.GetImage().GetPinned()
	info, err := d.Runtime.Pull(ctx, pinned)
	if err != nil && d.LayoutRoot != "" {
		// Docker load trusts blob filenames. Verify the descriptor and the exact
		// root bytes before allowing the runtime to import anything (§14.15).
		layout := filepath.Join(d.LayoutRoot, layoutFileName(in.GetImage().GetIndexDigest()))
		verified, verifyErr := verifyLayoutRoot(layout, in.GetImage().GetIndexDigest())
		switch {
		case errors.Is(verifyErr, errLayoutDigestMismatch):
			return nil, FailCause(ReasonImageDigestMismatch, verifyErr,
				"embedded image layout %s does not match %s: %v", layout, in.GetImage().GetIndexDigest(), verifyErr)
		case verifyErr == nil && verified:
			if loaded, loadErr := d.Runtime.LoadLayout(ctx, layout, in.GetImage().GetIndexDigest()); loadErr == nil {
				info = loaded
				err = nil
			}
		}
	}
	if err != nil {
		return nil, FailCause(ReasonImagePullFailed, err,
			"task %q: pull %s: %v", in.GetTaskId(), pinned, err)
	}

	// Clone rather than mutate: the input belongs to Temporal's decoded
	// payload, and an activity that edited its own argument would make a
	// retry's input differ from the recorded one.
	image := &orkstackv1.ImageRef{
		Reference:      in.GetImage().GetReference(),
		Registry:       in.GetImage().GetRegistry(),
		Repository:     in.GetImage().GetRepository(),
		IndexDigest:    in.GetImage().GetIndexDigest(),
		Pinned:         pinned,
		MediaType:      in.GetImage().GetMediaType(),
		Platforms:      in.GetImage().GetPlatforms(),
		PlatformDigest: info.PlatformDigest,
		Platform:       info.Platform,
		Delivery:       info.Delivery,
	}
	return image, nil
}

// layoutFileName renders the embedded layout tarball's name from a digest.
func layoutFileName(digest string) string {
	return strings.ReplaceAll(digest, ":", "-") + ".tar"
}

var errLayoutDigestMismatch = errors.New("embedded layout digest mismatch")

// verifyLayoutRoot checks both links the runtime does not: index.json must
// name digest, and blobs/sha256/<hex> must hash to that digest. It intentionally
// runs before LoadLayout.
func verifyLayoutRoot(layout, digest string) (bool, error) {
	const prefix = "sha256:"
	if !strings.HasPrefix(digest, prefix) || len(digest) != len(prefix)+64 {
		return false, nil
	}
	wantedBlob := "blobs/sha256/" + strings.TrimPrefix(digest, prefix)
	f, err := os.Open(layout)
	if err != nil {
		return false, nil
	}
	defer f.Close()
	tr := tar.NewReader(f)
	foundDescriptor := false
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return false, fmt.Errorf("read embedded layout %s: %w", layout, err)
		}
		if filepath.ToSlash(h.Name) != "index.json" {
			continue
		}
		var index struct {
			Manifests []struct {
				Digest string `json:"digest"`
			} `json:"manifests"`
		}
		if err := json.UnmarshalRead(io.LimitReader(tr, 4<<20), &index); err != nil {
			return false, fmt.Errorf("decode embedded layout index: %w", err)
		}
		for _, descriptor := range index.Manifests {
			if descriptor.Digest == digest {
				foundDescriptor = true
			}
		}
		break
	}
	if !foundDescriptor {
		return false, nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	tr = tar.NewReader(f)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if filepath.ToSlash(h.Name) != wantedBlob {
			continue
		}
		hash := sha256.New()
		if _, err := io.Copy(hash, tr); err != nil {
			return false, err
		}
		got := hex.EncodeToString(hash.Sum(nil))
		if got != strings.TrimPrefix(digest, prefix) {
			return false, fmt.Errorf("%w: blob claims %s, bytes hash to sha256:%s", errLayoutDigestMismatch, digest, got)
		}
		return true, nil
	}
}

func (d *OCIDispatcher) containerSpec(
	in *orkstackv1.ExecuteTaskInput,
	ws *Workspace,
	image *orkstackv1.ImageRef,
	attempt int32,
	network, cpu, memory string,
	runAsOrkerUser bool,
) (ContainerSpec, *Failure) {
	spec := ContainerSpec{
		Image:   image.GetPinned(),
		Command: in.GetCommand(),
		Env:     in.GetEnv(),
		WorkDir: ContainerRoot,
		Mounts:  ws.Mounts(),

		TmpfsPath:  ContainerScratchTmp,
		TmpfsBytes: d.Policy.TmpfsBytes,

		Network:   network,
		CPUs:      cpu,
		Memory:    memory,
		PidsLimit: d.Policy.PidsLimit,

		Labels: containerLabels(in, attempt, d.OrkerID),

		ReadOnlyRootfs:      true,
		DropAllCapabilities: true,
		NoNewPrivileges:     true,
		SeccompProfile:      SeccompBuiltin,
		Init:                true,

		// The runtime-owned lifetime bound of §5.5 measure 3: a reaper cannot
		// reach the containers of an Orker that never comes back, so the
		// container's own budget has to be enforced by something inside its
		// own lifetime.
		StopTimeoutSeconds: int(graceSecondsOf(in)),
	}
	// ork.pin names the opening of the pin this container belongs to, for a
	// pinned attempt only. It is not a reaper key — ork.orker already is — but
	// it is what lets an operator ask the runtime which containers are sharing
	// one directory, which is exactly the question a pin raises.
	if pin := in.GetPin(); pin != nil {
		spec.Labels["ork.pin"] = pin.GetInstanceId()
	}
	// ork.item names the item of a fan-out this container runs, beside
	// ork.task, so an operator can ask the runtime for one item's container.
	if each := in.GetEach(); each != nil {
		spec.Labels["ork.item"] = fmt.Sprintf("%d", each.GetIndex())
	}
	// The intent, not a uid: the runtime renders "as the Orker" in its own
	// spelling, and the boot probe checked that rendering on this host.
	spec.RunAsOrker = runAsOrkerUser
	return spec, nil
}

// ---------------------------------------------------------------- steps 9-11

// runCapture is what one container run produced.
type runCapture struct {
	status     ExitStatus
	stdoutPath string
	stderrPath string
	finishedAt *timestamppb.Timestamp
	// cancelled is set when the attempt's cancellation, not the container,
	// ended the run: the container was signalled and killed.
	cancelled bool
}

func (d *OCIDispatcher) runContainer(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	ws *Workspace,
	id ContainerID,
	beat *Heartbeater,
	stdoutLine, stderrLine io.Writer,
	mask *attemptMask,
) (*runCapture, *Failure) {
	logDir := filepath.Join(ws.Root, "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "create the log capture directory: %v", err)
	}
	capture := &runCapture{
		stdoutPath: filepath.Join(logDir, StdoutLogName),
		stderrPath: filepath.Join(logDir, StderrLogName),
	}

	// The two streams go to two places each: live to the sink with the
	// existing framing, and byte-exact to their own file for the durable
	// system artifact. They are never merged on disk (§3.6).
	stdoutFile, err := os.Create(capture.stdoutPath)
	if err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "create %s: %v", StdoutLogName, err)
	}
	defer func() { _ = stdoutFile.Close() }()
	stderrFile, err := os.Create(capture.stderrPath)
	if err != nil {
		return nil, FailCause(ReasonWorkdirFailed, err, "create %s: %v", StderrLogName, err)
	}
	defer func() { _ = stderrFile.Close() }()

	logMax := in.GetLimits().GetLogMaxBytes()
	// One masker in front of both places each stream goes, each stream with
	// its own match state, so the live chunks, the export, the observer and
	// the stored file all see the same masked bytes. Closed on the way out,
	// before the files: what a stream still holds is masked, not released.
	stdout := mask.writer(StreamStdout, io.MultiWriter(stdoutLine, newCappedWriter(stdoutFile, logMax, beat)))
	stderr := mask.writer(StreamStderr, io.MultiWriter(stderrLine, newCappedWriter(stderrFile, logMax, beat)))
	defer func() {
		if err := mask.closeStreams(); err != nil {
			// Said in the task's own log too: its last line may be missing.
			// What was held is lost, never released unmasked.
			d.logger().Warn("the end of a task's masked output could not be written",
				"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "error", err)
			mask.note(mask.text(fmt.Sprintf("[ork] the end of this task's output could not be written, so its last line may be missing: %v", err)))
		}
	}()

	// An attempt the stop's sweep took back after its create and before its
	// start starts nothing: it is a never-started hand-back, and the deferred
	// removal takes the created container (E92 §4.2). A sweep that lands
	// once the start is in flight is the CAS's to decide, below.
	if stageFrom(ctx).handedBack() || ctx.Err() != nil {
		beat.setUsage(unmeasuredSampler(reasonNotRun))
		cause := context.Cause(ctx)
		if cause == nil {
			// The sweep's flag is set before its cancellation reaches this
			// context; the flag is what decides.
			cause = errHandBack
		}
		return capture, FailCause(ReasonHeartbeatLost, cause,
			"the attempt was stopped after it created its container and before it started it: %v", cause)
	}
	// The profiles once more, just before the start (profile_gate.go): the
	// runtime resolves a CDI device when it starts the container, not when it
	// creates it (design Q18), so a spec or node changed since the create is
	// drift here. Start is never called, so the attempt never started; the
	// deferred removal frees the container and its units.
	if failure := d.profileRecheck(ctx, in, false); failure != nil {
		beat.setUsage(unmeasuredSampler(reasonNotRun))
		return capture, failure
	}
	// The start runs on a context the stop's sweep never cancels: a start in
	// flight returns, and the CAS below decides. A container the sweep took
	// back as it started is stopped by the cancellation sequence, below.
	if err := d.Runtime.Start(startContext(ctx), id, stdout, stderr); err != nil {
		// A start that failed may still have started the container, so its
		// usage is START_FAILED, never NOT_RUN.
		beat.setUsage(unmeasuredSampler(reasonStartFailed))
		if errors.Is(err, ErrRuntimeStateUnknown) {
			return capture, d.startStateUnknown(ctx, in, id, err)
		}
		// Started as far as anyone can tell: a start that failed, timed out
		// or was cut off may still have started the container, and a false
		// "started" only spends one of the task's own attempts, where a false
		// "never started" would re-dispatch work that ran (E92 §4.2).
		stageFrom(ctx).markStarted()
		return capture, d.runtimeFailure(err, "start the container")
	}
	stageFrom(ctx).markStarted()
	// The start returned, so the container ran, whatever the CAS below says:
	// the attempt did work. Its answer is not needed here: a start the sweep
	// took back has its work context cancelled, and the select below then
	// runs the cancellation sequence.
	stageFrom(ctx).toRevocable()
	// Its usage is measured from here, apart from the task: nothing the
	// sampler does decides the attempt. Every later beat carries its latest
	// reading; its final read, bounded, follows the container's end, and the
	// attempt record reads the result off the heartbeater (E94).
	usage := d.startUsage(ctx, in, id)
	beat.setUsage(usage)
	// Deferred as a closure: OOMKilled is the Wait's answer, known only at
	// the end.
	defer func() { usage.finishWith(capture.status.OOMKilled, capture.status.OOMUnknown) }()
	// One beat at once that says so, outside the loop's throttle, so the
	// cluster's record shows it even if the Orker dies the next instant
	// (E92 §4.2 R7E92-M1).
	if err := beat.beatStarted(); err != nil {
		d.logger().Warn("the beat saying this attempt's container started was not acknowledged; later beats carry it",
			"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "error", err)
	}

	// Wait runs on a context of its OWN, not the activity's, so cancellation
	// does not abort the wait before the kill sequence has finished. The
	// select below is what observes cancellation. timeout_seconds is the TASK's
	// own wall clock and fires first. It is not StartToCloseTimeout and not
	// HeartbeatTimeout; confusing the three is how a system ends up with a
	// container nobody kills. Its deadline travels as a context value so a
	// runtime's diagnostic wait (the late-OOM grace) can stop before it, never
	// as a cancellation of Wait itself.
	waitCtx, cancelWait := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWait()

	var timeout <-chan time.Time
	if seconds := in.GetTimeoutSeconds(); seconds > 0 {
		span := time.Duration(seconds) * time.Second
		var deadline time.Time
		var stop func()
		if d.taskTimer != nil {
			deadline, timeout, stop = d.taskTimer(span)
		} else {
			now := time.Now()
			deadline = now.Add(span)
			timer := time.NewTimer(time.Until(deadline))
			timeout = timer.C
			stop = func() { timer.Stop() }
		}
		if stop != nil {
			defer stop()
		}
		waitCtx = withTaskDeadline(waitCtx, deadline)
	}

	exited := make(chan struct{})
	var status ExitStatus
	var waitErr error
	go func() {
		defer close(exited)
		status, waitErr = d.Runtime.Wait(waitCtx, id)
	}()

	grace := time.Duration(graceSecondsOf(in)) * time.Second

	select {
	case <-exited:
		capture.finishedAt = timestamppb.New(time.Now().UTC())
		if waitErr != nil {
			return capture, FailCause(ReasonRuntimeRefused, waitErr,
				"wait for the container: %v", waitErr)
		}
		capture.status = status
		if status.LogsIncomplete != "" {
			mask.note(mask.text(fmt.Sprintf("[ork] this attempt's logs may be incomplete: %s", status.LogsIncomplete)))
		}
		if failure := status.StopWatchFailure; failure != nil {
			d.logger().Warn("the container runtime's events for this attempt's container could not be followed",
				"run_id", in.GetRunId(), "task_id", in.GetTaskId(),
				"container", string(id), "stage", failure.Stage, "error", failure.Err,
				"stop_cause_unknown", status.StopCauseUnknown)
			if d.StopWatchFailures != nil {
				d.StopWatchFailures(failure.Stage)
			}
		}
		return capture, nil

	case <-timeout:
		beat.Phase("timeout")
		TerminateContainer(ctx, d.Runtime, id, grace, exited)
		<-exited
		capture.finishedAt = timestamppb.New(time.Now().UTC())
		return capture, Fail(ReasonContainerTimeout,
			"task %q: the container exceeded its timeout of %d seconds and was terminated "+
				"(SIGTERM, then SIGKILL after a %s grace period)",
			in.GetTaskId(), in.GetTimeoutSeconds(), grace)

	case <-ctx.Done():
		// Cancellation arrived through a heartbeat response. The sequence is
		// signal, wait the grace, kill, then let the deferred Remove run on a
		// detached context.
		beat.Phase("cancel")
		TerminateContainer(ctx, d.Runtime, id, grace, exited)
		<-exited
		capture.finishedAt = timestamppb.New(time.Now().UTC())
		capture.cancelled = true
		// A canceled activity produces neither an ExecuteTaskResult nor an
		// ActivityCommit — Temporal permits only CanceledError details on
		// that path. What survives is the live log stream, which the sink has
		// been writing as numbered chunks throughout the run and which the
		// CLI and UI already read by (run, task, attempt) with no dependence
		// on a result (§3.6).
		return capture, nil
	}
}

// startStateUnknown ends an attempt whose start failed and whose runtime then
// could not say whether the container started (E92 R8-1). The container may
// be running, so it gets the cancellation sequence (SIGTERM, the task's
// grace, SIGKILL), and the caller's deferred removal, mandatory, follows; what
// it holds is freed only once that removal succeeds. The attempt is a
// never-started fault, never "started": a daemon that keeps failing so must
// not reset the never-started count on every attempt, or it would re-dispatch
// the task forever. If it did run, its re-run repeats its side effects, under
// the same idempotency key.
func (d *OCIDispatcher) startStateUnknown(
	ctx context.Context, in *orkstackv1.ExecuteTaskInput, id ContainerID, err error,
) *Failure {
	// No exit is ever taken as proof here: a daemon that cannot say whether
	// the container started cannot say that it ended either, and a wait on a
	// container still created answers at once. So the task's whole grace
	// passes before SIGKILL, whatever the signals answer.
	TerminateContainer(ctx, d.Runtime, id, time.Duration(graceSecondsOf(in))*time.Second, nil)
	d.logger().Warn("a container's start failed and its runtime could not say whether it started; "+
		"it was signalled and its removal follows, which the daemon may also refuse",
		"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "container", id, "error", err)
	return neverStarted(FailCause(ReasonRuntimeStateUnknown, err,
		"start the container: the start failed and the container runtime could not then say whether the "+
			"container started (%v). The Orker signalled it (SIGTERM, then SIGKILL after the task's grace) and "+
			"removes it, but it may have run, and while its daemon does not answer it may still be running, "+
			"so running the task again can repeat an external side effect", err))
}

// removeFailedCreate settles what a create that failed may have made, under the
// name it asked for. A create the daemon never answered is only owed: a removal
// now would find nothing and say nothing, because the daemon may finish it after,
// so the retries carry it through the settle window. Where nothing retries
// (orkctl task run), the owner's next scan finds it by label instead. An answer
// the daemon gave ends with this one removal, on a context the failure's own
// cancellation does not reach, unless the removal itself fails.
func (d *OCIDispatcher) removeFailedCreate(ctx context.Context, id ContainerID, createErr error) {
	if errors.Is(createErr, ErrCreateUnanswered) {
		d.unremoved.owe(id, d.clock().Add(createSettleWindow))
		return
	}
	removeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), controlTimeout)
	defer cancel()
	if err := d.Runtime.Remove(removeCtx, id); err != nil {
		d.unremoved.owe(id, time.Time{})
		d.logger().Warn("what a failed create may have left could not be removed; its removal will be tried again",
			"container", id, "error", err)
	}
}

// runtimeFailure separates "the runtime refused" from "the host cannot bind
// the workspace". The distinction is drawn from the runtime error, never from
// an exit code.
func (d *OCIDispatcher) runtimeFailure(err error, what string) *Failure {
	if errors.Is(err, ErrNotBindable) {
		return FailCause(ReasonWorkspaceNotBindable, err,
			"%s: the container daemon cannot bind-mount this orker's workspace root %q. "+
				"On macOS with a VM-hosted daemon $HOME is shared and /var/folders is not; point "+
				"%s at a shared path. Retrying will not fix a host misconfiguration: %v",
			what, d.WorkRoot, WorkRootVar, err)
	}
	return FailCause(ReasonRuntimeRefused, err, "%s: %v", what, err)
}

// ---------------------------------------------------------------- steps 12-13

func (d *OCIDispatcher) commit(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	ws *Workspace,
	capture *runCapture,
	image *orkstackv1.ImageRef,
	scanned []ScannedArtifact,
	values []byte,
	attempt int32,
	startedAt *timestamppb.Timestamp,
	trace *memoTrace,
) (*orkstackv1.ExecuteTaskResult, *Failure) {
	provenance := artifacts.Provenance{
		Orkflow: in.GetOrkflowName(),
		TaskID:  in.GetTaskId(),
		RunID:   in.GetRunId(),
	}

	// Step 3: hash everything, streaming.
	type pending struct {
		artifact    ScannedArtifact
		name        string
		sha         string
		size        int64
		contentType string
	}
	items := make([]pending, 0, len(scanned))
	for _, artifact := range scanned {
		sha, size, contentType, failure := digestArtifact(artifact)
		if failure != nil {
			return nil, failure
		}
		items = append(items, pending{
			artifact: artifact, name: artifact.Name,
			sha: sha, size: size, contentType: contentType,
		})
	}
	valuesSHA := HashBytes(values)

	// Step 4: BOUND the commit before uploading a byte.
	//
	// The commit is the only thing a conforming workload can overflow without
	// breaking any workload-facing limit. Measuring it here, with refs that
	// are byte-identical to the ones step 8 will commit, means a violation
	// costs no bandwidth and produces no orphans — and the only code available
	// at step 8 would be retryable, so discovering it there would loop.
	projected := &orkstackv1.ActivityCommit{
		SchemaVersion:           artifacts.CommitSchemaVersion,
		Namespace:               artifacts.ResolveNamespace(in.GetNamespace()),
		RunId:                   in.GetRunId(),
		TaskId:                  in.GetTaskId(),
		OrkflowName:             in.GetOrkflowName(),
		OrkflowVersion:          in.GetOrkflowVersion(),
		OrkflowDefinitionDigest: in.GetOrkflowDefinitionDigest(),
		IdempotencyKey:          in.GetIdempotencyKey(),
		Image:                   image,
		ExitCode:                capture.status.Code,
		StartedAt:               startedAt,
		FinishedAt:              capture.finishedAt,
		Attempt:                 attempt,
		OrkerId:                 d.OrkerID,
		BuildId:                 d.BuildID,
		// A cached task's commit records its memo decision — set here, so the
		// step-4 projection measures it. Nil for every other task, which
		// keeps its commit byte-identical.
		Cache: commitCache(trace.decision()),
	}
	if d.Refs != nil {
		projected.Values = refPtr(d.Refs.RefFor(provenance, "values.json", valuesSHA, int64(len(values)), "application/json"))
		for _, item := range items {
			projected.Artifacts = append(projected.Artifacts,
				refPtr(d.Refs.RefFor(provenance, item.name, item.sha, item.size, item.contentType)))
		}
		for _, name := range []string{StdoutLogName, StderrLogName} {
			projected.SystemArtifacts = append(projected.SystemArtifacts,
				refPtr(d.Refs.RefFor(provenance, name, strings.Repeat("0", 64), 0, "text/plain")))
		}
		document, err := artifacts.MarshalCommit(projected)
		if err != nil {
			return nil, FailCause(ReasonCommitWriteFailed, err, "project the commit: %v", err)
		}
		if max := in.GetLimits().GetCommitMaxBytes(); max > 0 && int64(len(document)) > max {
			return nil, Fail(ReasonCommitTooLarge,
				"the completion manifest for task %q would be %d bytes, over the %d-byte limit; "+
					"measured before any upload, so no bandwidth was spent and no orphan objects exist",
				in.GetTaskId(), len(document), max)
		}
	}

	// Steps 5-7: upload artifacts, then values.json, then the streams. The
	// artifacts go up transferLimit at a time, each into its own slot, so the
	// commit lists them in scan order whatever order they finish in, and a
	// failure names the lowest-index artifact that failed.
	uploaded := make([]*orkstackv1.ArtifactRef, len(items))
	uploadFailures := make([]*Failure, len(items))
	if at, err := eachBounded(ctx, len(items), d.transferLimit(), func(ctx context.Context, i int) error {
		item := items[i]
		body, failure := item.artifact.Open()
		if failure != nil {
			uploadFailures[i] = failure
			return failure
		}
		ref, failure := d.upload(ctx, provenance, item.name, body, item.contentType, item.sha, item.size)
		if failure != nil {
			uploadFailures[i] = failure
			return failure
		}
		uploaded[i] = ref
		return nil
	}); err != nil {
		if uploadFailures[at] != nil {
			return nil, uploadFailures[at]
		}
		return nil, FailCause(ReasonArtifactUploadFailed, err, "upload output artifacts: %v", err)
	}
	valuesRef, failure := d.uploadBytes(ctx, provenance, "values.json", values, "application/json")
	if failure != nil {
		return nil, failure
	}
	systemRefs, failure := d.uploadStreams(ctx, provenance, capture)
	if failure != nil {
		return nil, failure
	}

	// Step 8: the conditional create. This is the completion boundary;
	// nothing after it can change the outcome.
	commit := projected
	commit.Values = valuesRef
	commit.Artifacts = uploaded
	commit.SystemArtifacts = systemRefs

	result := &orkstackv1.ExecuteTaskResult{
		TaskId:          in.GetTaskId(),
		ExitCode:        capture.status.Code,
		Artifacts:       uploaded,
		SystemArtifacts: systemRefs,
		ValuesRef:       valuesRef,
		Image:           image,
		StartedAt:       startedAt,
		FinishedAt:      capture.finishedAt,
		OrkerId:         d.OrkerID,
		Attempt:         attempt,
	}
	if len(values) <= InlineValuesLimit {
		result.ValuesJson = values
		result.ValuesInlined = true
	}
	// The line indexes the engine asked for, from the files just committed,
	// written before the commit that the result referencing them follows.
	if len(in.GetIndexLines()) > 0 {
		produced := make([]producedArtifact, len(items))
		for i := range items {
			produced[i] = producedArtifact{ref: uploaded[i], open: items[i].artifact.Open}
		}
		result.LineIndexes = d.buildLineIndexes(ctx, in, produced)
	}

	if recordedRun(in) && (d.Commits == nil || in.GetCommitUri() == "") {
		// Never success without an engine's record.
		return nil, Fail(ReasonCommitIdentity, "task %q is of a run whose results the engine records, and its input names no commit key or this Orker has no commit store", in.GetTaskId())
	}
	if d.Commits == nil || in.GetCommitUri() == "" {
		result.Cache = resultCache(trace.decision())
		return result, nil
	}
	if recordedRun(in) {
		return d.recordThroughEngine(ctx, in, attempt, commit, result, trace)
	}
	record, err := d.Commits.Create(ctx, in.GetCommitUri(), commit)
	switch {
	case err == nil:
		result.Commit = &orkstackv1.CommitRef{
			Uri:       in.GetCommitUri(),
			Sha256:    record.SHA256,
			Etag:      record.ETag,
			CreatedAt: capture.finishedAt,
		}
		// The memo is written only here, after THIS attempt's commit was
		// created — never after the conflict branch's adoption below — so a
		// memo always points at a commit that already exists.
		if decision := trace.decision(); shouldWriteMemo(decision) {
			d.writeMemo(ctx, in, memoKey{Key: decision.GetKey(), Components: decision.GetKeyComponents()},
				commit, record, trace)
		}
		result.Cache = resultCache(trace.decision())
		return result, nil

	case errors.Is(err, artifacts.ErrPreconditionFailed):
		// Another Orker committed the same logical activity while this one was
		// working — possible whenever Temporal delivers a retry to a second
		// worker before the first finished. Read the winner, apply the same
		// identity checks as step 0, and return THAT commit's result.
		//
		// The loser's uploaded artifacts are inert: with content-addressed
		// keys they are either byte-identical to the winner's (same key, same
		// bytes) or unreferenced by any commit, and in neither case can they
		// corrupt what the winner recorded.
		adopted, failure := d.adopt(ctx, in, attempt)
		if failure != nil {
			return nil, failure
		}
		if adopted == nil {
			return nil, FailCause(ReasonCommitWriteFailed, err,
				"the commit at %s was refused as already present, but reading it found nothing",
				in.GetCommitUri())
		}
		return adopted, nil

	default:
		// A storage failure can never look like success (AGENTS.md §15).
		return nil, FailCause(ReasonCommitWriteFailed, err,
			"write the commit at %s: %v", in.GetCommitUri(), err)
	}
}

// digestArtifact is step 3 for one artifact: its sha256, size and content
// type, read through the descriptor the scan opened, so the hash, the type
// and the upload describe the same bytes.
func digestArtifact(artifact ScannedArtifact) (sha string, size int64, contentType string, failure *Failure) {
	body, failure := artifact.Open()
	if failure != nil {
		return "", 0, "", failure
	}
	sha, size, err := hashReader(body)
	if err != nil {
		return "", 0, "", FailCause(ReasonOutputNotReadable, err,
			"hash output artifact %q: %v", artifact.Name, err)
	}
	// Resolve the content type HERE, from the same bytes and the same rule
	// the store will use, so the step-4 projection and the step-5 upload
	// agree on the field. Leaving it empty made RefFor project "" while Put
	// sniffed a real type, so the bound understated the manifest it claimed
	// to measure byte-for-byte.
	contentType, err = sniffContentType(body)
	if err != nil {
		return "", 0, "", FailCause(ReasonOutputNotReadable, err,
			"read output artifact %q to resolve its content type: %v", artifact.Name, err)
	}
	return sha, size, contentType, nil
}

// upload sends a file's bytes from its start: an open file, or an output
// artifact's reader (ScannedArtifact.Open), which reads through the descriptor
// the scan opened. sha and size are the digest step 3 already computed, or ""
// when nothing has hashed it yet: a known digest lets the store upload
// straight from the file, once, with the digest as a checksum the server
// verifies, instead of spooling and hashing it again.
//
// It takes a reader, not a path, because an output artifact is read only
// through the descriptor its confined scan opened.
func (d *OCIDispatcher) upload(
	ctx context.Context,
	prov artifacts.Provenance,
	name string,
	body io.ReadSeeker,
	contentType, sha string,
	size int64,
) (*orkstackv1.ArtifactRef, *Failure) {
	return d.put(ctx, prov, name, body, contentType, sha, size)
}

func (d *OCIDispatcher) uploadBytes(
	ctx context.Context,
	prov artifacts.Provenance,
	name string,
	data []byte,
	contentType string,
) (*orkstackv1.ArtifactRef, *Failure) {
	return d.put(ctx, prov, name, strings.NewReader(string(data)), contentType, HashBytes(data), int64(len(data)))
}

func (d *OCIDispatcher) put(
	ctx context.Context,
	prov artifacts.Provenance,
	name string,
	r io.Reader,
	contentType, sha string,
	size int64,
) (*orkstackv1.ArtifactRef, *Failure) {
	if d.Store == nil {
		return nil, Fail(ReasonArtifactUploadFailed, "this orker has no artifact store")
	}
	metadata := prov.Metadata(nil)
	metadata["artifact"] = name
	ref, err := d.Store.Put(ctx, name, r, artifacts.PutOptions{
		ContentType:    contentType,
		Metadata:       metadata,
		ExpectedSHA256: sha,
		ExpectedSize:   size,
		SpoolDir:       d.spoolDir(),
	})
	if err != nil {
		return nil, FailCause(ReasonArtifactUploadFailed, err, "upload %q: %v", name, err)
	}
	return refPtr(ref), nil
}

// SpoolDirName is the directory under the work root where a store spools a
// reader it cannot seek. Boot empties this identity's part of it: a spool file
// outlives its upload only when the process was killed mid-upload, and nothing
// will ever read it.
const SpoolDirName = "ork-spool"

// scratchDir is this Orker's own part of a scratch directory under root, named as
// an attempt directory's owner is (attemptOwner), so that a boot's reap of it
// reaches no peer's on a shared work root. A dispatcher with no identity (orkctl
// task run) has no boot and no peer, and uses the directory itself.
func (d *OCIDispatcher) scratchDir(root, name string) string {
	if d.OrkerID == "" {
		return filepath.Join(root, name)
	}
	return filepath.Join(root, name, attemptOwner(d.OrkerID))
}

func (d *OCIDispatcher) spoolDir() string {
	root := d.WorkRoot
	if root == "" {
		root = os.TempDir()
	}
	return d.scratchDir(root, SpoolDirName)
}

// uploadStreams publishes stdout.log and stderr.log as system artifacts.
func (d *OCIDispatcher) uploadStreams(
	ctx context.Context,
	prov artifacts.Provenance,
	capture *runCapture,
) ([]*orkstackv1.ArtifactRef, *Failure) {
	refs := make([]*orkstackv1.ArtifactRef, 0, 2)
	for _, stream := range []struct{ name, path string }{
		{StdoutLogName, capture.stdoutPath},
		{StderrLogName, capture.stderrPath},
	} {
		if stream.path == "" {
			continue
		}
		if _, err := os.Stat(stream.path); err != nil {
			continue
		}
		// By host path, because the capture is the Orker's own: it lives in
		// the attempt's logs/, which no container mounts.
		file, err := os.Open(stream.path)
		if err != nil {
			return nil, FailCause(ReasonOutputNotReadable, err, "open %s: %v", stream.name, err)
		}
		// No digest yet: a stream capture is hashed by the store in one pass
		// and uploaded from the same file.
		ref, failure := d.upload(ctx, prov, stream.name, file, "text/plain; charset=utf-8", "", 0)
		_ = file.Close()
		if failure != nil {
			return nil, failure
		}
		refs = append(refs, ref)
	}
	return refs, nil
}

// ---------------------------------------------------------------- step 14

// attachFailureDetail is the §7.1 step-14 failure path.
//
// A FAILED TASK STILL PUBLISHES WHAT IT PRODUCED. The compiler errors, test
// reports and core dumps a failing task produces are exactly what somebody
// opens the run to read, and they live in a workdir that is about to be
// deleted.
//
// The failure path SCANS TOO, under the same §3.5 rules — an earlier draft
// left them unenforced on exactly the path a broken or hostile image is most
// likely to take. What differs is the consequence: a violation here is a NOTE
// attached to the workload's error, never a replacement for it. A task that
// exited 1 and wrote a symlink into output/artifacts/ is reported as exit 1,
// with the symlink named in the details and not uploaded.
//
// An upload failure on this path is swallowed, deliberately: the workload's
// error is WHY the task failed, and replacing it with a storage error would
// tell the author their build failed because of the bucket.
func (d *OCIDispatcher) attachFailureDetail(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	ws *Workspace,
	capture *runCapture,
	image *orkstackv1.ImageRef,
	attempt int32,
	failure *Failure,
) *Failure {
	detail := &orkstackv1.ActivityFailureDetail{
		ExitCode: capture.exitCode(),
		Image:    image,
		Attempt:  attempt,
		OrkerId:  d.OrkerID,
	}
	prov := artifacts.Provenance{
		Orkflow: in.GetOrkflowName(),
		TaskID:  in.GetTaskId(),
		RunID:   in.GetRunId(),
	}
	// Uploads on the failure path run on a detached context: the activity may
	// already be past its deadline, and losing the evidence is the outcome
	// this path exists to prevent.
	upCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()

	if ws != nil {
		d.publishFailedOutput(upCtx, in, ws, prov, detail)
	}
	if capture != nil {
		if refs, upFailure := d.uploadStreams(upCtx, prov, capture); upFailure == nil {
			detail.SystemArtifacts = refs
		} else {
			detail.ScanNotes = append(detail.ScanNotes,
				"the captured streams could not be stored: "+upFailure.Message)
		}
	}
	return failure.WithDetail(detail)
}

// publishFailedOutput scans a failed attempt's artifacts through the same
// confined tree the success path reads (OutputTree) and uploads each that
// passes; every refusal and every upload failure becomes a scan note.
func (d *OCIDispatcher) publishFailedOutput(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	ws *Workspace,
	prov artifacts.Provenance,
	detail *orkstackv1.ActivityFailureDetail,
) {
	output, failure := OpenOutputTree(ws.Output)
	if failure != nil {
		detail.ScanNotes = append(detail.ScanNotes, failure.Error())
		return
	}
	defer func() { _ = output.Close() }()
	scanned, scanFailure := output.ScanArtifacts(in.GetLimits())
	if scanFailure != nil {
		detail.ScanNotes = append(detail.ScanNotes, scanFailure.Error())
	}
	for _, artifact := range scanned {
		body, readFailure := artifact.Open()
		if readFailure != nil {
			detail.ScanNotes = append(detail.ScanNotes, readFailure.Error())
			continue
		}
		ref, upFailure := d.upload(ctx, prov, artifact.Name, body, "", "", 0)
		if upFailure != nil {
			detail.ScanNotes = append(detail.ScanNotes,
				fmt.Sprintf("artifact %q could not be stored: %s", artifact.Name, upFailure.Message))
			continue
		}
		detail.Artifacts = append(detail.Artifacts, ref)
	}
}

func (c *runCapture) exitCode() int32 {
	if c == nil {
		return 0
	}
	return c.status.Code
}

// ---------------------------------------------------------------- step 16

// attemptRecordTimeout bounds the one small PUT the attempt record costs.
//
// It is short on purpose. The record is written after the attempt's outcome is
// already decided, on a context that has usually just been cancelled or has
// just passed its deadline — so the only question is whether the store answers
// promptly, and a slow store must not hold an activity's worker slot open. A
// write that does not finish in this window is logged and dropped, which is
// the same trade every other best-effort path in this file makes.
const attemptRecordTimeout = 5 * time.Second

// recordAttempt writes the immutable record of ONE attempt (§7.1 step 16).
//
// WHY IT EXISTS. Temporal owns retries, so the workflow only ever sees a task's
// final outcome: when attempt 1 fails, its ApplicationError is consumed by the
// scheduler for attempt 2 and nothing durable is left behind. The Orker is the
// only process that observes every attempt, and end() is its exactly-once
// per-attempt seam, so this is the one place a complete retry timeline can be
// written from. SUCCEEDED and adopted attempts get a record too: a timeline
// with no final row would force every reader to synthesize one from TaskRun and
// commit.json, and two producers of one row is how they come to disagree.
//
// IT IS BEST-EFFORT, ALWAYS. A record that cannot be written is a Warn and
// nothing else. This function returns nothing and touches neither the result
// nor the failure, because an observability write that could fail a task would
// make retry visibility a new way for work to fail — the same projection-not-
// orchestration rule the engine's emit() already applies to PublishEvent.
//
// THE CONTEXT IS DETACHED. A CANCELED attempt is exactly the attempt somebody
// most wants the record of, and its ctx is already done; attachFailureDetail
// detaches for the same reason one step earlier.
func (d *OCIDispatcher) recordAttempt(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	attempt int32,
	startedAt *timestamppb.Timestamp,
	beat *Heartbeater,
	result *orkstackv1.ExecuteTaskResult,
	failure *Failure,
	outcome AttemptOutcome,
) {
	if d.Attempts == nil || in == nil {
		return
	}
	record := d.attemptRecord(in, attempt, startedAt, beat, result, failure, outcome)
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), attemptRecordTimeout)
	defer cancel()
	err := d.Attempts.PutAttempt(writeCtx, record)
	if d.AttemptRecords != nil {
		d.AttemptRecords.AttemptRecordWritten(in.GetPool(), err == nil)
	}
	if err != nil {
		if errors.Is(err, artifacts.ErrAttemptExists) {
			// Only an Orker that numbers attempts as Temporal does writes a
			// record under an ordinal this one claimed: the pool runs two
			// releases (docs/DEPLOY.md, "Upgrading a pool's Orkers").
			d.logger().Warn("task attempt record not written: an Orker of an earlier release already wrote "+
				"one under this attempt's number; roll every Orker of the pool to one release",
				"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "attempt", attempt)
			if d.AttemptRecords != nil {
				d.AttemptRecords.LegacyRecordKept()
			}
			return
		}
		d.logger().Warn("task attempt record not written",
			"run_id", in.GetRunId(),
			"task_id", in.GetTaskId(),
			"attempt", attempt,
			"outcome", record.GetOutcome().String(),
			"error", err)
	}
}

// attemptRecord projects one attempt onto the TaskAttempt message. It is split
// from recordAttempt so a test can assert the projection without a store.
func (d *OCIDispatcher) attemptRecord(
	in *orkstackv1.ExecuteTaskInput,
	attempt int32,
	startedAt *timestamppb.Timestamp,
	beat *Heartbeater,
	result *orkstackv1.ExecuteTaskResult,
	failure *Failure,
	outcome AttemptOutcome,
) *orkstackv1.TaskAttempt {
	record := &orkstackv1.TaskAttempt{
		SchemaVersion: artifacts.AttemptSchemaVersion,
		RunId:         in.GetRunId(),
		TaskId:        in.GetTaskId(),
		Attempt:       attempt,
		ExitCode:      outcome.ExitCode,
		StartedAt:     startedAt,
		FinishedAt:    timestamppb.New(time.Now().UTC()),
		OrkerId:       d.OrkerID,
		BuildId:       d.BuildID,
		// The routing REQUEST, as TaskRun.pool spells it — resolvedPool is the
		// same helper task.json is composed with, so the record names the pool
		// the workload was told it ran in.
		Pool:          resolvedPool(in.GetPool()),
		CommitAdopted: outcome.CommitAdopted,
		// How many runs of bytes the masker replaced: a count, never which
		// secret or where.
		MaskedOccurrences: outcome.Mask.Occurrences,
	}
	// An item's record carries its index and is keyed by it
	// (metadata/attempts/{run}/{task}/{item}/{attempt}.json).
	if each := in.GetEach(); each != nil {
		index := each.GetIndex()
		record.Item = &index
	}
	// What this Orker reserved for the attempt — the same effective values
	// execute() gave the container and task.json — so usage can be derived
	// from the record alone (docs/STATS.md, "Usage").
	record.Resources = d.Policy.ReservedResources(in.GetResources())
	if beat != nil {
		// The phase the attempt ENDED in, straight off the heartbeater rather
		// than a second copy of the sequence: "run" and "commit" are different
		// stories about the same non-zero exit code.
		record.Phase = beat.progress().Phase
		// Every phase it passed through, closed at the record's own
		// finished_at: the same sequence, so the last span's name IS Phase.
		record.Phases = beat.PhaseSpans(record.FinishedAt.AsTime())
	}
	// What the container's cgroup reported, or why nothing was measured
	// (E94; usage_record.go).
	recordMeasured(record, measuredOf(beat))
	// The contract each profile ran under, as step 3c selected it; none for
	// an attempt that never reached it.
	if beat != nil {
		record.Profiles = beat.effectiveProfiles()
		// What each identity was issued, as this Orker saw it: never a token.
		record.Identities = beat.attemptIdentities()
		// And each credential: never a value, a lease or a session.
		record.Credentials = beat.attemptCredentials()
	}

	// The branch order is Execute's own, and it is load-bearing there for the
	// reason §6.3 gives: a cancelled attempt is CANCELED whatever failure was
	// in flight when the teardown reached it.
	switch {
	case outcome.Canceled:
		record.Outcome = orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_CANCELED
	case failure != nil:
		record.Outcome = orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_FAILED
		record.Error = failure.ErrorProto(in.GetTaskId())
	case outcome.Err != nil:
		// The panic path: Execute recovers, calls end with ReasonPanic and
		// re-panics, so there is no *Failure to read. A record with no error at
		// all would report the one exit path that is not a normal return as
		// indistinguishable from a clean one.
		record.Outcome = orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_FAILED
		record.Error = (&Failure{
			Reason:  outcome.Reason,
			Message: outcome.Err.Error(),
		}).ErrorProto(in.GetTaskId())
	case result != nil:
		record.Outcome = orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCEEDED
	}

	// The image AS EXECUTED and the streams this attempt managed to upload,
	// from whichever of the two carriers exists. Neither is reachable from
	// Execute's own scope: the image is resolved inside execute(), and a
	// failure's stream refs are attached by attachFailureDetail.
	switch {
	case result != nil:
		record.Image = result.GetImage()
		record.SystemArtifacts = result.GetSystemArtifacts()
		if record.ExitCode == 0 {
			record.ExitCode = result.GetExitCode()
		}
		record.CommitAdopted = record.CommitAdopted || result.GetCommitAdopted()
	case failure.GetDetail() != nil:
		record.Image = failure.Detail.GetImage()
		record.SystemArtifacts = failure.Detail.GetSystemArtifacts()
		if record.ExitCode == 0 {
			record.ExitCode = failure.Detail.GetExitCode()
		}
	}

	// A cached task's memo decision, key_components included: how an
	// operator sees which input changed between a miss and the run whose memo
	// it no longer matches. A HIT pulled nothing and uploaded nothing, so its
	// image is the input's pinned reference (no platform) and it carries no
	// system artifacts — the result's are the producer's.
	if outcome.Cache != nil {
		record.Cache = proto.Clone(outcome.Cache).(*orkstackv1.CacheResult)
		if result != nil && !result.GetCommitAdopted() &&
			outcome.Cache.GetOutcome() == orkstackv1.CacheOutcome_CACHE_OUTCOME_HIT {
			record.Image = in.GetImage()
			record.SystemArtifacts = nil
		}
	}
	return record
}

// ---------------------------------------------------------------- helpers

func (d *OCIDispatcher) makeAttemptDir(in *orkstackv1.ExecuteTaskInput, attempt int32) (string, error) {
	root := d.WorkRoot
	if root == "" {
		root = os.TempDir()
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return "", fmt.Errorf("create workdir root %s: %w", root, err)
	}
	pattern := fmt.Sprintf("ork-%s-%s-%d-",
		safeComponent(in.GetRunId()), safeComponent(in.GetTaskId()), attempt)
	// An item's directory names it, for an operator reading the work root:
	// ork-{run}-{task}-i00097-{attempt}-*.
	if each := in.GetEach(); each != nil {
		pattern = fmt.Sprintf("ork-%s-%s-i%s-%d-",
			safeComponent(in.GetRunId()), safeComponent(in.GetTaskId()), itemSegmentOf(each.GetIndex()), attempt)
	}
	// The name says whose it is, which is how a boot under this identity knows
	// a dead attempt's directory for its own (ReapAttemptDirectories).
	if d.OrkerID != "" {
		pattern += attemptOwner(d.OrkerID) + "-"
	}
	dir, err := os.MkdirTemp(root, pattern+"*")
	if err != nil {
		return "", err
	}
	// 0700 is what makes the 1777 children safe: no other host user can
	// traverse into them (§3.1).
	if err := os.Chmod(dir, ModeAttempt); err != nil {
		return "", err
	}
	return dir, nil
}

func (d *OCIDispatcher) openLogSink(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	attempt int32,
) *logChunkSink {
	item := artifacts.NoItem
	if each := in.GetEach(); each != nil {
		item = artifacts.ItemAt(each.GetIndex())
	}
	return newLogChunkSink(ctx, d.Logs, artifacts.LogRef{
		RunID:   in.GetRunId(),
		TaskID:  in.GetTaskId(),
		Item:    item,
		Attempt: attempt,
	}, d.LogOpts).withErrorReporter(func(err error) {
		if activity.IsActivity(ctx) {
			activity.GetLogger(ctx).Warn("task log chunk lost",
				"run_id", in.GetRunId(), "task_id", in.GetTaskId(), "error", err)
		}
	})
}

// cappedWriter bounds one captured stream at limits.logMaxBytes.
type cappedWriter struct {
	w       io.Writer
	limit   int64
	written int64
	beat    *Heartbeater
}

func newCappedWriter(w io.Writer, limit int64, beat *Heartbeater) io.Writer {
	return &cappedWriter{w: w, limit: limit, beat: beat}
}

func (c *cappedWriter) Write(p []byte) (int, error) {
	if c.beat != nil {
		c.beat.Logged(int64(len(p)))
	}
	if c.limit > 0 && c.written >= c.limit {
		// The bytes are dropped rather than the write failing: a workload
		// that logs too much has still done its work, and the live stream
		// already carries a truncation notice.
		return len(p), nil
	}
	allowed := p
	if c.limit > 0 && c.written+int64(len(p)) > c.limit {
		allowed = p[:c.limit-c.written]
	}
	n, err := c.w.Write(allowed)
	c.written += int64(n)
	return len(p), err
}

func attemptOf(ctx context.Context) int32 {
	if activity.IsActivity(ctx) {
		return activity.GetInfo(ctx).Attempt
	}
	return 1
}

// orkerStopping reports whether ctx was cancelled because this process's
// worker is stopping, rather than by Temporal (a cancelled run, a failing
// run's running siblings) or by a deadline: the SDK cancels every running
// activity with worker.ErrWorkerShutdown as the cause when its worker stops.
func orkerStopping(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), worker.ErrWorkerShutdown)
}

// containersOwnEnding reports whether reason is how a container ended by
// itself, which runContainer reports only for one this Orker did not signal.
func containersOwnEnding(reason string) bool {
	return reason == ReasonContainerExitNonzero || reason == ReasonContainerOOMKilled || reason == ReasonContainerStoppedByRuntime
}

// heartbeatLost reports whether ctx ended because a heartbeat went unanswered,
// and with what: the loop's own stop (Heartbeater.report), or the SDK's cancel
// when the one heartbeat it was handed fails a status it counts as retryable.
// Either way the server has decided nothing and nobody asked for the task to stop.
//
// It is the complement of the causes that do carry a decision, so a cause the
// SDK adds later is a retryable failure a person can read rather than a cancel
// that is never retried: a decision of the server's, a plain parent cancel and a
// stopping worker.
func heartbeatLost(ctx context.Context) (bool, error) {
	if !errors.Is(ctx.Err(), context.Canceled) {
		return false, nil
	}
	cause := context.Cause(ctx)
	var unanswered *heartbeatUnanswered
	if errors.As(cause, &unanswered) {
		return true, cause
	}
	if serverDecided(cause) || errors.Is(cause, context.Canceled) || errors.Is(cause, worker.ErrWorkerShutdown) {
		return false, nil
	}
	return true, cause
}

// serverDecided reports whether err is a decision of the server's about this
// attempt rather than a failure to reach it: its cancel, a pause or a reset, and
// an activity or namespace it no longer knows, for which no completion can land.
func serverDecided(err error) bool {
	var (
		notFound    *serviceerror.NotFound
		notActive   *serviceerror.NamespaceNotActive
		noNamespace *serviceerror.NamespaceNotFound
	)
	return temporal.IsCanceledError(err) ||
		errors.Is(err, activity.ErrActivityPaused) ||
		errors.Is(err, activity.ErrActivityReset) ||
		errors.As(err, &notFound) ||
		errors.As(err, &notActive) ||
		errors.As(err, &noNamespace)
}

func graceSecondsOf(in *orkstackv1.ExecuteTaskInput) int32 {
	if seconds := in.GetCancellationGracePeriodSeconds(); seconds > 0 {
		return seconds
	}
	return int32(DefaultCancellationGrace / time.Second)
}

func resolvedPool(pool string) string {
	if pool == "" {
		return "main"
	}
	return pool
}

// render turns the RAW `with:` block into config.json.
//
// A render failure is ContractViolation/RENDER_FAILED and is never retried: a
// missing key, a template parse error and a rendered "<no value>" are all
// facts about the definition, and the definition does not change between
// attempts (§3.3).
func (d *OCIDispatcher) render(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
	staged *stagedInputs,
	eachItem stablejson.RawJSON,
	views *templateViews,
) (map[string]any, *Failure) {
	with := map[string]any{}
	if in.GetWith() != nil {
		with = in.GetWith().AsMap()
	}
	eachData, err := eachRenderData(in.GetEach(), eachItem)
	if err != nil {
		return nil, FailCause(ReasonEachItemUnavailable, err, "task %q item %d: %v",
			in.GetTaskId(), in.GetEach().GetIndex(), err)
	}
	rendered, err := newRenderer(
		in.GetTaskId(),
		payloadMapOf(in.GetRunInput()),
		staged.upstreamValues,
		staged.upstreamArtifacts,
		staged.paths,
		d.EnvAllowlist,
		eachData,
		views,
	).render(ctx, with)
	if err != nil {
		if dsl.IsBudgetError(err) {
			return nil, FailCause(ReasonTemplateBudgetExceeded, err, "%v", err)
		}
		return nil, FailCause(ReasonRenderFailed, err, "%v", err)
	}
	return rendered, nil
}
func refPtr(ref artifacts.ArtifactRef) *orkstackv1.ArtifactRef {
	return &orkstackv1.ArtifactRef{
		Name:        ref.Name,
		Uri:         ref.URI,
		SizeBytes:   ref.SizeBytes,
		Sha256:      ref.SHA256,
		ContentType: ref.ContentType,
	}
}

// payloadMapOf decodes a Payload into the plain map run.json is written from
// and templates address as .inputs.
func payloadMapOf(p *orkstackv1.Payload) map[string]any {
	if p.GetData() == nil {
		return map[string]any{}
	}
	return p.GetData().AsMap()
}

// containerLabels are what an attempt's container is found and released by:
// its run, task, item and ordinal, and the Orker that made it. ork.orker is how
// an Orker recognizes its own previous life's containers, which is what the
// startup reaper keys on (§5.5); the rest is what that reaper releases
// (OwnContainer).
func containerLabels(in *orkstackv1.ExecuteTaskInput, ordinal int32, orkerID string) map[string]string {
	labels := map[string]string{
		"ork.run":     in.GetRunId(),
		"ork.task":    in.GetTaskId(),
		"ork.attempt": fmt.Sprintf("%d", ordinal),
		"ork.orker":   orkerID,
	}
	if each := in.GetEach(); each != nil {
		labels["ork.item"] = fmt.Sprintf("%d", each.GetIndex())
	}
	return labels
}

// recordedRun reports whether in is a task of a run whose results the
// engine records: a run tree that holds a task identity, whose every
// container task's input carries its identity context.
func recordedRun(in *orkstackv1.ExecuteTaskInput) bool { return in.GetIdentity() != nil }

// holdsIdentity reports whether in's task declares an identity or a
// credential, which its mint asks for.
func holdsIdentity(in *orkstackv1.ExecuteTaskInput) bool {
	return len(in.GetIdentity().GetIdentities()) > 0 || len(in.GetIdentity().GetCredentials()) > 0
}
