package orker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/task"
)

// WorkRootVar overrides the parent directory for per-attempt workspaces.
//
// It MUST name a path the container daemon can bind-mount. On macOS with a
// VM-hosted daemon $HOME is shared and /var/folders is not, which is why
// `make up` points this at .data/work — and why an Orker probes the root at
// boot rather than failing every task later (§3.1).
const WorkRootVar = "ORK_ORKER_WORKDIR"

// OrkerIDVar overrides this Orker's identity. It labels every container the
// Orker creates and is the startup reaper's key, so two Orkers sharing an id
// would reap each other's live work (§5.5).
const OrkerIDVar = "ORK_ORKER_ID"

// BuildIDVar is the Worker Deployment build id recorded on every commit.
const BuildIDVar = "ORK_BUILD_ID"

// Options configures an Activities instance. The zero value reads the
// environment for everything.
type Options struct {
	// WorkRoot is the parent directory for per-attempt workspaces. Empty
	// means ORK_ORKER_WORKDIR, then the OS temp directory.
	WorkRoot string
	// EnvAllowlist limits which variables the `env` template helper reads.
	// Nil means ORK_ORKER_ENV_ALLOWLIST.
	EnvAllowlist []string
	// Logs is where a task attempt's output is streamed while it runs. Nil
	// leaves an Orker that executes tasks and streams nothing: logging is
	// observability, and losing it must never lose the work.
	Logs artifacts.LogStore
	// Log bounds that stream — flush size, flush interval and the per-attempt
	// cap. The zero value is the documented default in every field.
	Log LogOptions
	// Attempts is where the immutable per-attempt record is written at the end
	// of every attempt. Nil leaves an Orker that executes tasks and records no
	// retry history: like Logs, it is observability, and losing it must never
	// lose the work.
	Attempts artifacts.AttemptStore
	// Records is what an awaited or a composed upstream of a run whose results
	// the engine records is staged from. Nil stages none.
	Records RecordReader
	// Commits is the durable completion store. Nil disables the commit
	// protocol, which is a TEST-ONLY configuration: a deployment without it
	// cannot honor "a durably committed activity result cannot become pending
	// again" (AGENTS.md §15).
	Commits artifacts.CommitStore
	// Refs predicts upload URIs for the step-4 commit bound.
	Refs artifacts.RefPredictor
	// Memos is where cached tasks' memos live. Nil means this Orker reuses
	// nothing and writes no memo: every cached attempt is a MISS
	// (MEMO_STORE_ABSENT) and runs, exactly like Commits being nil disables
	// adoption.
	Memos artifacts.MemoStore
	// Namespaces is the set this Orker serves (NamespacesFromEnv); the zero
	// value serves every namespace. With a list, Commits and Memos are
	// scoped to it and the dispatcher refuses a task of any other namespace
	// (OCIDispatcher.Namespaces).
	Namespaces artifacts.Namespaces
	// CommitRoot is the root every commit uri this Orker accepts lies under
	// (artifacts.CommitRoot). With a Namespaces list it must be set: without
	// it every commit is refused, closed rather than open.
	CommitRoot string
	// Runtime is the OCI runtime. Nil means DockerRuntime.
	Runtime ContainerRuntime
	// Policy is the Orker-local security and resource policy. The zero value
	// means SecurityPolicyFromEnv.
	Policy *SecurityPolicy
	// OrkerID and BuildID identify this Orker. Empty reads the environment.
	OrkerID string
	BuildID string
	// Pool is the pool this Orker serves, reported by DescribeOrker.
	Pool string
	// MaxConcurrent is how many tasks this Orker runs at once: the size of the
	// task worker's activity slot supplier (WorkerTuner), and what
	// DescribeOrker reports. Zero means DefaultMaxConcurrent.
	MaxConcurrent int32
	// MaxPins is reported by DescribeOrker. Zero — the default — means this
	// Orker hosts no pins, and a submit that pins a task to its pool is refused
	// at submit rather than left waiting for a slot that does not exist
	// (docs/DEPLOY.md "Pin hosting is a pool-wide setting").
	MaxPins int32
	// SourceHost is orker.event_sources.* and orker.services.*: whether this
	// Orker hosts event-source instances, and how.
	SourceHost SourceHostSettings
	// MetricsExported is whether the default sink's metric exporter is
	// configured, where the operator twins and the drop counts go; a source host
	// says so in DescribeOrker.
	MetricsExported bool
	// MetadataProbe is orker.metadata_probe: whether Boot asks the host's
	// instance metadata endpoints from a container on the default network,
	// and what an answer does (metadata_probe.go). Empty is off.
	MetadataProbe MetadataProbeMode
	// Identity is the Orker's task identity settings, set when it reaches an
	// engine (orker.engine.url); nil, it serves no identity and chooses no
	// identity storage.
	Identity *IdentityConfig
	// SecretsDir is orker.secrets.dir: memory or an absolute path, where
	// attempts' secrets lie. "" keeps them in each attempt's work root: an
	// embedder's or a test's; the orker binary always sets it.
	SecretsDir string
	// Profiles is orker.profiles (profiles.go): what this Orker offers tasks
	// by name. Boot refuses a profile of a kind this build does not
	// implement.
	Profiles Profiles
	// Build is the commit this binary was built from (buildinfo.Commit),
	// which a device profile's probe image must carry.
	Build string
	// ReleaseProbe is this release's own probe image, used when
	// Profiles.ProbeImage is empty (probe_image.go); nil on a build with
	// none.
	ReleaseProbe *ReleaseProbe
	// LogUnmasked is orker.log.mask_secrets: false; AllowSecretValues is
	// orker.values.refuse_secrets: false (mask.go). The zero values mask
	// and refuse.
	LogUnmasked       bool
	AllowSecretValues bool
	// CapacityCPU and CapacityMemory are orker.capacity.cpu and
	// orker.capacity.memory, in the Kubernetes spelling: what this Orker
	// admits tasks within (capacity.go). Both empty — the default — declare
	// no capacity, and the Orker admits by MaxConcurrent alone.
	CapacityCPU    string
	CapacityMemory string
	// UsageGauges, when set, is handed a read of what every running
	// attempt's container uses now (the containers.memory and .cpu gauges),
	// called whenever it is collected.
	UsageGauges func(read func() UsageTotals)
	// CapacityObserver, when set, is told what the ledger does, for the
	// capacity metrics. Nil — metrics off, the default — observes nothing.
	CapacityObserver CapacityObserver
	// TaskQueue is the pool channel the task worker polls. A declared
	// capacity needs it to tell a task polled there, which holds a permit's
	// reservation, from a pinned member, which does not.
	TaskQueue string
	// SourceQueue is the source channel, where this Orker hosts event sources
	// (SourceHost).
	SourceQueue string
	// LayoutRoot is where embedded OCI image layouts live (§4.6).
	LayoutRoot string
	// Signatures verifies a task's cosign signature when its image policy
	// names a signer (docs/DEPLOY.md "Image supply-chain policy"). cmd/orker always
	// builds one; nil only in tests, where such a task fails
	// IMAGE_SIGNATURE_UNAVAILABLE rather than passing.
	Signatures *dsl.SignatureVerifier
	// HeartbeatInterval is how often an attempt's heartbeat loop ticks, and
	// therefore how long a running container waits to observe a cancellation.
	// Zero means DefaultHeartbeatInterval.
	HeartbeatInterval time.Duration
	// UsageSampleInterval is how often an attempt's usage sampler reads its
	// container's cgroup after the ramp; zero disables measuring
	// (OCIDispatcher.UsageSampleInterval).
	UsageSampleInterval time.Duration
	// UsageEngineCgroup is orker.usage_engine_cgroup
	// (OCIDispatcher.UsageEngineCgroup).
	UsageEngineCgroup string
	// UsageSource is orker.usage_source: which route measures each attempt
	// (OCIDispatcher.UsageSource).
	UsageSource UsageSource
	// UsageSamplerFailed hears every usage sampler panic recovered.
	UsageSamplerFailed func()
	// TaskLogs exports every framed log line of every attempt, beside the
	// durable chunk store. Nil exports nothing.
	TaskLogs TaskLogExporter
	// Phases observes one attempt's progress through the §7.1 sequence — the
	// seam a tracer or a metrics recorder plugs into. Nil observes nothing.
	Phases PhaseObserver
	// TraceContext extracts the W3C trace carrier for the optional `trace`
	// key in task.json (§3.2). Nil means task.json never carries one.
	TraceContext func(ctx context.Context) map[string]string
	// Logger records Orker lifecycle decisions such as durable commit adoption.
	// Nil uses slog.Default.
	Logger *slog.Logger
	// EachIndexes is the line-index store a fan-out over an artifact's lines
	// writes its index to (IndexEachLines) and its items read it from. Nil
	// fails such an index EACH_EXPANSION_FAILED and such an item
	// EACH_ITEM_UNAVAILABLE; cmd/orker always builds one.
	EachIndexes *artifacts.EachIndexStore
	// RunContexts is where a task's run-context object is read from. Nil
	// fails a task whose input carries a run context RUN_CONTEXT_UNAVAILABLE;
	// cmd/orker always builds one.
	RunContexts RunContextReader
	// LocalRunContext is a local run's own (LocalRunContext). Nil on an Orker.
	LocalRunContext *LocalRunContext
}

// Activities implements the engine<->Orker activity seam.
//
// It wraps one OCIDispatcher: any OCI image is an activity, and there is
// exactly one implementation that runs one (§6.1).
type Activities struct {
	// taskKeys is the source of the run keys a sealed task needs
	// (payload.go); nil runs no sealed task.
	taskKeys   TaskKeys
	dispatcher *OCIDispatcher
	// gpuWait is the GPU host lock Boot found held (gpu_boot.go); nil when it
	// took it, or offers no gpu profile.
	gpuWait *gpuWaiting
	// usage is this process's running samplers, for the usage gauges.
	usage   *UsageRegistry
	pool    string
	maxConc int32
	maxPins int32
	// sourceHost is orker.event_sources.* and orker.services.*; services is
	// what DescribeOrker reports of hosting services.
	sourceHost SourceHostSettings
	// metricsExported is Options.MetricsExported.
	metricsExported bool
	// reachImage is where the reach probe's image comes from: the operator's
	// orker.services.probe_image, or this release's own orker image, judged
	// as the profile probes' is (probe_image.go); build is this Orker's
	// commit, which the image's label must carry.
	reachImage *probeImageSource
	// reachProbe, where a test sets it, runs one reach probe in place of resolving
	// the image and running it on the runtime; nil in every Orker that is run.
	reachProbe func(context.Context, ReachProbeConfig) ReachProbeRun
	// reachImageResolve, where a test sets it, resolves the reach probe's image
	// in place of resolveReachImage; nil in every Orker that is run.
	reachImageResolve func(context.Context) (image, refused string, err error)
	build             string
	services          serviceHostState
	// hosting is what this Orker hosts event sources with, and answers opens a
	// started container's answer filesystem where a test does it otherwise.
	hosting *SourceHosting
	answers func(ctx context.Context, pid int, path string) (*servicehost.AnswerDir, error)
	// engine answers who this Orker's credential is; nil where it hosts no source.
	engine Whoamier
	// metadataProbe is orker.metadata_probe; metadata is what Boot's probe
	// found, nil until it ran, which DescribeOrker reports.
	metadataProbe MetadataProbeMode
	// identityConfig is Options.Identity.
	identityConfig *IdentityConfig
	// storageProbe is where the boot looks for memory-backed storage
	// (hostIdentityStorage; a test's directories).
	storageProbe func(readable func(ctx context.Context, dir string) error) identityStorageProbe
	// secretsDir is orker.secrets.dir (Options.SecretsDir).
	secretsDir string
	metadata   atomic.Pointer[[]MetadataFinding]
	// identityLock is held for the process's lifetime once Boot claims this
	// Orker's identity, so no second live Orker can reap by the same label.
	identityLock *os.File
	// cordon is this process's cordon flag (cordon.go): the only place it
	// exists.
	cordon *Cordon
	// running counts the ExecuteTask activities in flight, measured by the
	// cordon interceptor at the SDK seam (running_tasks), and is what a
	// stopping Orker waits on (WaitForTasks).
	running taskCount
	// instances is the instances of event sources in flight, counted as running
	// is.
	instances taskCount
	// reports is every ExecuteTask result the SDK still owes the cluster:
	// owed when the attempt returns, settled when the cluster answers its
	// report (owed_reports.go). A stopping Orker waits on it before it exits.
	reports owedReports
	// stops is every ExecuteTask attempt in flight with its stage, which this
	// Orker's own stop hands back (stop.go).
	stops *stopRegistry
	// pins is the set of sessions this Orker accepted and has not completed
	// (open_pins), maintained by the same interceptor.
	pins *openPins
	// capacity is the admission ledger (capacity.go), nil when this Orker
	// declares no capacity; capacityErr is a capacity Boot refuses, and
	// taskQueue the pool channel whose polls hold its permits.
	capacity    *Capacity
	capacityErr error
	taskQueue   string
	sourceQueue string
	// stopReap ends the periodic retry of containers it could not
	// remove; nil until Boot starts one.
	stopReap context.CancelFunc
	// removalRetryEvery overrides removalRetryInterval, for a test.
	removalRetryEvery time.Duration
	// profiles is what this Orker offers and the profile causes that hold
	// its cordon (profile_state.go).
	profiles *profileState
	// unitEngine is what the gpu unit probes know of the engine (gpu_boot.go).
	unitEngine unitEngine
	// scope is the storage scope watch (scope_watch.go), nil until
	// WatchStoreScope starts one: DescribeOrker then leaves its fields unset.
	scope atomic.Pointer[ScopeWatch]
	// eachIndexes is Options.EachIndexes, as an interface so a test can
	// write indexes elsewhere; nil when none was given.
	eachIndexes eachIndexStore
}

// WatchIdentitySupport records the self-check DescribeOrker reports and
// dispatch asks of a task that holds an identity.
func (a *Activities) WatchIdentitySupport(s *IdentitySupport) *IdentitySupport {
	s.CordonOnRefusal(a.cordon)
	s.mu.Lock()
	s.storage = func() string {
		if c := a.dispatcher.identityStorage.Load(); c != nil && c.Kind == identityStorageNone {
			return noMemoryStorage
		}
		return ""
	}
	s.mu.Unlock()
	a.dispatcher.identity.Store(s)
	return s
}

// StoreScopeNow is the storage scope verdict now: unknown until the watch
// has one.
func (a *Activities) StoreScopeNow() orkstackv1.StoreScope {
	if w := a.scope.Load(); w != nil {
		return w.Report().Scope
	}
	return orkstackv1.StoreScope_STORE_SCOPE_UNKNOWN
}

// NewActivitiesWithOptions builds the activity set with explicit options.
func NewActivitiesWithOptions(store artifacts.Store, opts Options) *Activities {
	workRoot := opts.WorkRoot
	if workRoot == "" {
		workRoot = os.Getenv(WorkRootVar)
	}
	allowlist := map[string]struct{}{}
	if opts.EnvAllowlist == nil {
		allowlist = parseAllowlist(os.Getenv(EnvAllowlistVar))
	} else {
		for _, name := range opts.EnvAllowlist {
			allowlist[name] = struct{}{}
		}
	}
	runtime := opts.Runtime
	if runtime == nil {
		runtime = NewDockerRuntime()
	}
	policy := SecurityPolicyFromEnv()
	if opts.Policy != nil {
		policy = *opts.Policy
	}
	// Every attempt's workspace is under the work root, so it is this
	// Orker's own whoever built the policy.
	policy = policy.WithWorkRoot(workRoot)
	orkerID := opts.OrkerID
	if orkerID == "" {
		orkerID = defaultOrkerID(workRoot)
	}
	buildID := opts.BuildID
	if buildID == "" {
		buildID = os.Getenv(BuildIDVar)
	}
	maxConc := opts.MaxConcurrent
	if maxConc <= 0 {
		maxConc = DefaultMaxConcurrent
	}
	capacity, capacityErr := newCapacityFor(policy, opts, int(maxConc))
	if capacity != nil && opts.CapacityObserver != nil {
		opts.CapacityObserver.Watch(orkerID, capacity.reading)
	}

	usage := NewUsageRegistry()
	if opts.UsageGauges != nil {
		opts.UsageGauges(usage.Totals)
	}
	a := &Activities{
		usage:       usage,
		eachIndexes: eachIndexStoreOf(opts.EachIndexes),
		dispatcher: &OCIDispatcher{
			identityConfig:      opts.Identity,
			Runtime:             runtime,
			Store:               store,
			Records:             opts.Records,
			Commits:             scopeCommits(opts.Commits, opts.CommitRoot, opts.Namespaces),
			Refs:                opts.Refs,
			Logs:                opts.Logs,
			LogOpts:             opts.Log,
			Attempts:            opts.Attempts,
			Claims:              claimerOf(opts.Attempts),
			Memos:               scopeMemos(opts.Memos, opts.Namespaces),
			Namespaces:          opts.Namespaces,
			CommitRoot:          strings.TrimSuffix(opts.CommitRoot, "/"),
			EachIndexes:         eachIndexReaderOf(opts.EachIndexes),
			RunContexts:         opts.RunContexts,
			LocalRunContext:     opts.LocalRunContext,
			Policy:              policy,
			WorkRoot:            workRoot,
			OrkerID:             orkerID,
			BuildID:             buildID,
			EnvAllowlist:        allowlist,
			LayoutRoot:          opts.LayoutRoot,
			Signatures:          opts.Signatures,
			HeartbeatInterval:   opts.HeartbeatInterval,
			UsageSampleInterval: opts.UsageSampleInterval,
			UsageEngineCgroup:   opts.UsageEngineCgroup,
			UsageSource:         opts.UsageSource,
			UsageSamplerFailed:  opts.UsageSamplerFailed,
			TaskLogs:            opts.TaskLogs,
			Phases:              opts.Phases,
			TraceContext:        opts.TraceContext,
			Logger:              opts.Logger,
			LogUnmasked:         opts.LogUnmasked,
			AllowSecretValues:   opts.AllowSecretValues,
		},
		pool:            opts.Pool,
		maxConc:         maxConc,
		maxPins:         opts.MaxPins,
		sourceHost:      opts.SourceHost,
		metricsExported: opts.MetricsExported,
		metadataProbe:   opts.MetadataProbe,
		identityConfig:  opts.Identity,
		secretsDir:      opts.SecretsDir,
		profiles:        newProfileState(opts.Profiles, opts.Build).withProbe(opts.ReleaseProbe, opts.Logger),
		build:           opts.Build,
		reachImage:      newReachImageSource(opts.SourceHost.ProbeImage, opts.ReleaseProbe, opts.Logger),
		cordon:          NewCordon(),
		pins:            newOpenPins(),
		stops:           newStopRegistry(),
		capacity:        capacity,
		capacityErr:     capacityErr,
		taskQueue:       opts.TaskQueue,
		sourceQueue:     opts.SourceQueue,
	}
	// A typed interruption that depends on the stop (CONTAINER_STOPPED_BY_RUNTIME)
	// asks the cordon whether this Orker is stopping (emission.go).
	a.dispatcher.Stopping = func() bool {
		_, stopping := a.cordon.Stopping()
		return stopping
	}
	// The gpu profile's units, all usable until a probe says otherwise
	// (capacity_units.go); their health holds the profile's unit reasons.
	if p, ok := gpuProfileOf(opts.Profiles); ok && a.capacity != nil {
		warnGPUCeiling(opts.Logger, p.Name, int(policy.MaxGPU), len(p.GPU.Units))
		a.capacity.useUnits(p.Name, len(p.GPU.Units), int(policy.MaxGPU), unitHealthReporter(a.profiles, p.Name, time.Now))
	}
	// A profile cause holds this Orker's cordon (profile_state.go).
	a.profiles.attach(a.cordon)
	a.dispatcher.profiles = a.profiles
	return a
}

// maxRequest is DescribeOrker's max_request: the per-task cap, with the gpu
// profile's fixed ceiling (min(max_gpu, units)) on an Orker with units. Nil
// when the cap cannot be read.
func (a *Activities) maxRequest() *orkstackv1.ResourceQuantity {
	ceiling, err := a.dispatcher.Policy.ceiling()
	if err != nil {
		return nil
	}
	q := ceiling.proto()
	if a.capacity != nil {
		a.capacity.mu.Lock()
		if a.capacity.units != nil {
			gpu := a.capacity.ceiling.gpu
			q.Gpu = &gpu
		}
		a.capacity.mu.Unlock()
	}
	return q
}

// warnAboutInstances says that this Orker's event-source instances, which hold
// their reservations for as long as they run, can leave no room for a task's
// poll.
func (a *Activities) warnAboutInstances(limit amount) {
	source := a.capacity.source
	if source == nil {
		return
	}
	var all amount
	for range source.slots {
		all = all.add(source.ceiling)
	}
	if !a.capacity.ceiling.cpuMemory().add(all).within(limit) {
		a.dispatcher.logger().Warn("this Orker's event-source instances can fill the capacity its tasks need: "+
			"while they do, it polls for no task",
			"capacity", limit.String(), "per_task_cap", a.capacity.ceiling.String(), "instances_at_most", all.String())
	}
}

// newCapacityFor builds the admission ledger an Orker declaring a capacity
// runs with: the capacity as its limit, and the per-task cap as what each poll
// reserves. No capacity declared is (nil, nil). An unreadable cap is left to
// SecurityPolicy.Validate, which Boot runs first.
func newCapacityFor(policy SecurityPolicy, opts Options, slots int) (*Capacity, error) {
	limit, declared, err := parseCapacity(opts.CapacityCPU, opts.CapacityMemory)
	if err != nil {
		return nil, err
	}
	// A gpu profile builds the ledger even with no capacity declared: its
	// units are counted whatever the cpu and memory (capacity_units.go).
	// A gpu profile of a build that does not implement the kind refuses the
	// boot instead (CheckSupported), so it builds nothing here.
	_, gpu := gpuProfileOf(opts.Profiles)
	gpu = gpu && slices.Contains(SupportedProfileKinds(), orkstackv1.ProfileKind_PROFILE_KIND_GPU)
	if !declared && !gpu {
		return nil, nil
	}
	ceiling, err := policy.ceiling()
	if err != nil {
		return nil, nil
	}
	if !ceiling.within(limit) {
		return nil, fmt.Errorf("the per-task cap (%s=%s, %s=%s) does not fit within the declared capacity "+
			"(%s=%q, %s=%q), so no poll could ever be granted; lower the cap or raise the capacity",
			MaxCPUVar, policy.MaxCPU, MaxMemoryVar, policy.MaxMemory,
			CapacityCPUVar, opts.CapacityCPU, CapacityMemoryVar, opts.CapacityMemory)
	}
	if opts.TaskQueue == "" {
		return nil, fmt.Errorf("a declared capacity needs the task worker's channel (Options.TaskQueue) " +
			"to tell a polled task from a pinned member")
	}
	c := newCapacity(limit, ceiling, slots)
	c.observer = opts.CapacityObserver
	if opts.SourceHost.HostsSources() {
		if opts.SourceQueue == "" || opts.SourceQueue == opts.TaskQueue {
			return nil, errors.New("hosting event sources within a declared capacity needs a source channel of its own (Options.SourceQueue)")
		}
		source, err := opts.SourceHost.ceiling()
		if err != nil {
			return nil, err
		}
		// A source host with room keeps one instance's request reserved for
		// its poll, so a pool whose cap does not fit beside it polls for no
		// task until the last instance slot is taken.
		if !ceiling.add(source).within(limit) {
			return nil, fmt.Errorf("the per-task cap (%s=%s, %s=%s) does not fit within the declared capacity (%s=%q, %s=%q) beside "+
				"the largest event-source instance (%s=%s, %s=%s), so no task could be polled for while this Orker waits for an instance; "+
				"lower either cap or raise the capacity",
				MaxCPUVar, policy.MaxCPU, MaxMemoryVar, policy.MaxMemory, CapacityCPUVar, opts.CapacityCPU, CapacityMemoryVar, opts.CapacityMemory,
				SourceHostMaxRequestCPUVar, opts.SourceHost.MaxRequestCPU, SourceHostMaxRequestMemoryVar, opts.SourceHost.MaxRequestMemory)
		}
		c.source = &channelLedger{ceiling: source, slots: opts.SourceHost.MaxInstances, polls: 1}
	}
	return c, nil
}

// Dispatcher exposes the dispatcher for boot-time work — the container reaper
// and the bind probe — and for tests.
func (a *Activities) Dispatcher() *OCIDispatcher { return a.dispatcher }

// RunningTasks is how many ExecuteTask activities are in flight
// (running_tasks).
func (a *Activities) RunningTasks() int32 { return a.running.load() }

// WaitForTasks returns once no ExecuteTask activity is in flight, or when ctx
// is done.
//
// A stopping Orker calls it after the task worker's Stop, which cancels every
// running attempt and returns at once. What each attempt still owes before the
// process exits happens on its own goroutine: its container's SIGTERM and,
// after the task's grace, SIGKILL — sent by this process, so a container that
// ignores SIGTERM would otherwise outlive the Orker — then its attempt record
// and its last log chunk (docs/DEPLOY.md "Removing an Orker safely").
func (a *Activities) WaitForTasks(ctx context.Context) error {
	select {
	case <-a.running.idle():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// HandBack begins this Orker's stop (docs/OCI_ACTIVITY_CONTRACT.md §6.3).
// Every attempt that has not started its container, and every running one
// that is not a pinned member, is taken back: its work is cancelled, its
// container gets the cancellation sequence while its heartbeats go on, and it
// reports itself ORKER_STOPPED. An attempt with a result of its own (an
// adopted commit, a memo hit, a container that ended by itself) completes and
// reports first. An attempt that reaches the Orker after this starts nothing.
// It returns how many attempts it took back.
func (a *Activities) HandBack() int { return a.stops.handBack() }

// AwaitIdle returns once this Orker runs no task and no instance of an event
// source and holds no open pin, or
// when ctx is done: a stopping Orker with nothing in flight need not wait out
// its grace.
func (a *Activities) AwaitIdle(ctx context.Context) error {
	for {
		// Idle is read first, so an idle Orker answers so even on a done
		// context: a stop with no grace and nothing in flight ends idle.
		if a.running.load() == 0 && a.pins.count() == 0 && a.instances.load() == 0 {
			return nil
		}
		select {
		case <-a.running.idle():
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-a.pins.idle():
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-a.instances.idle():
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// AwaitHandedBack returns once every attempt HandBack waits for has reported
// itself: every unpinned attempt, and every pinned member not running a
// container. A running pinned member is left to the task worker's Stop, which
// ends it, and its pin fails PIN_HOST_LOST. It returns early when ctx is done.
func (a *Activities) AwaitHandedBack(ctx context.Context) error { return a.stops.awaitReported(ctx) }

// KillRuntimeChildren kills every process this Orker started to drive its
// container runtime, with its process group, and reports how many it
// signalled: the Orker's last act on a third stop signal, so no CLI outlives
// it. What those processes drove is left to the daemon; the next boot's reap
// removes what this Orker labelled.
func (a *Activities) KillRuntimeChildren() int {
	if killer, ok := a.dispatcher.Runtime.(interface{ KillChildren() int }); ok {
		return killer.KillChildren()
	}
	return 0
}

// taskCount is a count that can be waited on until it is zero. The zero value
// is zero.
type taskCount struct {
	mu sync.Mutex
	n  int32
	// zero is closed when n returns to 0, and replaced when n leaves it.
	zero chan struct{}
}

func (c *taskCount) add() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == 0 {
		c.zero = make(chan struct{})
	}
	c.n++
}

func (c *taskCount) done() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n--
	if c.n == 0 {
		close(c.zero)
	}
}

func (c *taskCount) load() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// idle is closed once the count is zero: already, or when it next gets there.
func (c *taskCount) idle() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == 0 {
		return closedChan
	}
	return c.zero
}

var closedChan = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// ExecuteTask runs one activity: check the commit, build the workspace, stage
// inputs, pull the image, run the container, validate its outputs, upload
// them, and write the completion manifest.
//
// The argument is the proto message, not a Go struct. That is deliberate:
// Temporal's converter encodes a top-level protobuf message with protojson and
// everything else with encoding/json, so the recorded payload encoding is
// protojson and the base replay fixture pins it
// (internal/engine/testdata/history/README.md).
func (a *Activities) ExecuteTask(
	ctx context.Context,
	in *orkstackv1.ExecuteTaskInput,
) (*orkstackv1.ExecuteTaskResult, error) {
	return a.dispatcher.Execute(withUsageRegistry(ctx, a.usage), in)
}

// DescribeOrker reports this Orker's identity.
//
// It is the pool-liveness probe (§6.5): a successful call is how a pool
// proves it is alive, so it must answer even when there is nothing else to
// report.
func (a *Activities) DescribeOrker(ctx context.Context) (*orkstackv1.DescribeOrkerResult, error) {
	result := &orkstackv1.DescribeOrkerResult{
		OrkerId:           a.dispatcher.OrkerID,
		BuildId:           a.dispatcher.BuildID,
		Pool:              a.pool,
		SecurityProfile:   a.dispatcher.Policy.ProfileID(""),
		MaxConcurrent:     a.maxConc,
		MaxConcurrentPins: a.maxPins,
		RunningTasks:      a.running.load(),
		// The namespaces it serves, none when it serves every one: the engine
		// reads it to say why an instance waits (NAMESPACE_NOT_SERVED).
		Namespaces: a.dispatcher.Namespaces.Names(),
		// This build implements fan-out items and their fan-in staging; an
		// Orker built before it answers false, and submit refuses a fan-out
		// on its pool (docs/DEPLOY.md §1).
		EachSupported: true,
		// The memo step (§5.4.1): this Orker reads
		// ExecuteTaskInput.cache, so submit may send a cached task to its pool.
		CacheSupported: true,
		// Join policies (docs/DSL.md "Joins and failure handlers"): this Orker reads
		// ExecuteTaskInput.join, so submit may send a failure handler to its
		// pool.
		JoinSupported: true,
		// Attempt ordinals (docs/STORAGE.md, "Attempt ordinals"): this Orker
		// claims each attempt's number, so submit may send any task to its
		// pool beside other Orkers that do.
		AttemptOrdinalsSupported: true,
		// Whether this Orker masks a task's secrets in its logs
		// (orker.log.mask_secrets); it reads secrets[].unmasked either way.
		MasksSecrets: !a.dispatcher.LogUnmasked,
		// This build reads a secret's `unmasked` whatever the setting, so
		// submit may send a `mask: false` secret to its pool.
		SecretMaskingSupported: true,
		// A fan-out over an artifact's lines (IndexEachLines and its items)
		// needs the line-index store, which cmd/orker always gives.
		EachLinesSupported: a.eachIndexes != nil,
		// A task of an encrypted run needs its run's key, which only an
		// Orker with a source of run keys can have.
		PayloadEncryptionSupported: a.taskKeys != nil,
	}
	result.MaxRequest = a.maxRequest()
	if defaults, err := a.dispatcher.Policy.defaults(); err == nil {
		result.DefaultRequest = defaults.proto()
	}
	if a.capacity != nil {
		limit, reserved := a.capacity.snapshot()
		result.Capacity, result.Reserved = limit.proto(), reserved.proto()
	}
	// The cordon and the load: one lock read, one atomic load and — only when
	// a pin is open — one ReadDir of the work root.
	operator, outage := a.cordon.Causes()
	if operator != nil {
		result.Cordoned = true
		result.CordonReason = operator.Reason
		result.CordonedAt = timestamppb.New(operator.Since)
	}
	if outage != nil {
		result.Cordoned = true
		result.StoreOutage = &orkstackv1.StoreOutage{Reason: outage.Reason, Since: timestamppb.New(outage.Since)}
	}
	// Stopping is its own cause, never an operator's reason: the census keeps
	// the pool live while only it, or a store outage, holds.
	if stop, stopping := a.cordon.Stopping(); stopping {
		result.Cordoned = true
		result.Stopping = &orkstackv1.OrkerStopping{
			Since:       timestamppb.New(stop.Since),
			GraceEndsAt: timestamppb.New(stop.GraceEndsAt),
		}
	}
	if w := a.scope.Load(); w != nil {
		scope := w.Report()
		result.StoreScope = scope.Scope
		result.StoreScopeDetail = scope.Detail
		result.StoreScopeConfirmedAt = scope.ConfirmedAt
		result.ResultsScope = scope.Results
	}
	if id := a.dispatcher.identity.Load(); id != nil {
		result.IdentitySupported, result.IdentityUnsupportedReason = id.Report()
		if attestor, principal, answered := id.Credential(); answered {
			result.EngineAttestor, result.PrincipalId = attestor, principal
		}
	}
	if c := a.cordon.CredentialRefused(); c != nil {
		result.Cordoned = true
		result.CredentialRefused = &orkstackv1.CredentialRefused{Reason: c.Reason, Since: timestamppb.New(c.Since)}
	}
	result.Providers = a.dispatcher.describeProviders()
	result.IdentityStorage = identityStorageReport(a.dispatcher.identityStorage.Load())
	result.SecretsStorageUnavailableReason = a.dispatcher.secretsStorageUnavailable()
	a.describeMetadata(result)
	a.describeServiceHost(result)
	a.profiles.report(result)
	result.Pins = a.describePins()
	result.OpenPins = int32(len(result.Pins))
	result.Running, result.RunningTruncated = a.dispatcher.describeRunning(a.capacity)
	if a.dispatcher.Runtime != nil {
		info, err := a.dispatcher.Runtime.Describe(ctx)
		if err != nil {
			// The probe's job is to prove the Orker is ALIVE. An Orker whose
			// runtime cannot be described is still polling and still able to
			// answer, so the identity is returned with the runtime fields it
			// could not fill rather than failing the pool.
			result.RuntimeName = info.Name
			result.SecurityProfile = a.dispatcher.Policy.ProfileID(info.Seccomp)
			return result, nil
		}
		result.RuntimeName = info.Name
		result.RuntimeVersion = info.Version
		result.Rootless = info.Rootless
		result.SecurityProfile = a.dispatcher.Policy.ProfileID(info.Seccomp)
	}
	return result, nil
}

// SecurityProfile names the posture this Orker enforces, with the seccomp
// profile as its runtime spells it (SecurityPolicy.ProfileID).
func (a *Activities) SecurityProfile(ctx context.Context) string {
	if a.dispatcher.Runtime == nil {
		return a.dispatcher.Policy.ProfileID("")
	}
	// A runtime that could not describe itself still says what it spells.
	info, _ := a.dispatcher.Runtime.Describe(ctx)
	return a.dispatcher.Policy.ProfileID(info.Seccomp)
}

// ReleasePin removes one pin's shared directory (§6.4).
//
// The engine schedules it on the pin's OWN session, so it lands on the host
// that owns the directory or nowhere at all — there is no branch here that
// could remove another host's anything. It is idempotent: an absent directory
// is a success, because release genuinely races the other two ways a pin ends
// (a replacement Orker's boot reap, the lease sweep), and its failure is logged
// by the engine's coroutine rather than failing the run. Cleanup is not
// orchestration.
//
// The instance id is validated before any filesystem call, inside
// ReleasePinDirectory: a malformed one is refused rather than rewritten, and it
// is refused BEFORE anything is stat'ed, so a bad id can never be an
// accidental removal.
func (a *Activities) ReleasePin(ctx context.Context, in *orkstackv1.ReleasePinInput) error {
	removed, err := ReleasePinDirectory(
		a.dispatcher.WorkRoot, in.GetRunId(), in.GetPin().GetName(), in.GetPin().GetInstanceId())
	if err != nil {
		return err
	}
	if removed == "" {
		// The boring path. Nothing happened, so nothing is logged: an absent
		// directory is the expected outcome whenever a reap or a sweep got
		// there first, and logging it would make the common case look like an
		// event.
		return nil
	}
	a.dispatcher.logger().Info("pin released",
		"run", in.GetRunId(),
		"pin", in.GetPin().GetName(),
		"instance", in.GetPin().GetInstanceId(),
		"path", removed)
	return nil
}

// PinLeaseSweepInterval is how often SweepPinLeases ticks (§6.4).
const PinLeaseSweepInterval = time.Minute

// SweepPinLeases removes expired pin directories until ctx is done, and is the
// third and last of §6.4's three ways a pin's directory ends.
//
// It runs UNCONDITIONALLY — whether or not this Orker hosts pins. Three reasons,
// and the third is the one that makes it more than tidiness:
//
//   - It is cheap: one ReadDir of a directory the Orker already owns, once a
//     minute, and on a non-pin-hosting Orker it finds nothing every time.
//   - An operator who sets ORK_ORKER_MAX_PINS back to 0 restarts the process,
//     and the boot reap (which is also unconditional) has already removed the
//     previous life's directories — but a sweep gated on max_pins would be the
//     one piece of that story that silently stopped, for no gain.
//   - AcquirePin is driven by ExecuteTaskInput.pin, not by this Orker's own
//     setting. A pinned input that reaches a max_pins=0 Orker's ORDINARY queue
//     — which the engine will not send, but which nothing in the Orker refuses
//     — still creates a directory, and a gated sweeper would be the only thing
//     that could have collected it.
//
// The caller passes the process's own cancellable context, so the loop stops at
// shutdown rather than outliving it.
func (a *Activities) SweepPinLeases(ctx context.Context) {
	ticker := time.NewTicker(PinLeaseSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			a.sweepPinLeasesOnce(now)
		}
	}
}

// sweepPinLeasesOnce is one tick, split out so a test can drive it without a
// clock.
func (a *Activities) sweepPinLeasesOnce(now time.Time) {
	root := a.dispatcher.WorkRoot
	if root == "" {
		root = os.TempDir()
	}
	removed, err := SweepExpiredPinLeases(root, now)
	for _, path := range removed {
		a.dispatcher.logger().Info("pin lease expired", "path", path)
	}
	if err != nil {
		// Warn, never fatal: the sweep is a backstop for a directory nothing
		// will read again, and the next tick tries the same paths.
		a.dispatcher.logger().Warn("pin lease sweep", "error", err)
	}
}

// reapPinDirectories removes the pin directories this identity's previous life
// left (§6.4), and says what it left because nothing says it is this identity's.
//
// It is UNCONDITIONAL, and deliberately so: a directory left behind by a
// PREVIOUS life that did host pins must still be cleaned up by a boot that does
// not, or turning ORK_ORKER_MAX_PINS back to 0 would strand the last run's
// shared trees on disk with nothing left that would ever look for them.
//
// A removal failure is logged and does NOT fail Boot. The directory is dead by
// construction — a fresh session-resource id is minted per worker start, so no
// pin survives a restart — and refusing to accept work over a tree nothing will
// ever read again is worse than starting; the lease sweep will try again.
func (a *Activities) reapPinDirectories(root string) {
	report, err := ReapPinDirectories(root, a.dispatcher.OrkerID)
	for _, path := range report.Removed {
		a.dispatcher.logger().Info("pin reaped", "path", path)
	}
	if len(report.Others) > 0 {
		a.dispatcher.logger().Info("pin directories under this work root are not this identity's; "+
			"their leases collect them", "count", len(report.Others), "paths", firstOf(report.Others, reapLogLimit))
	}
	if err != nil {
		a.dispatcher.logger().Warn("pin boot reap", "error", err)
	}
}

// reapAttemptDirectories removes the attempt directories this Orker's previous
// life left (ReapAttemptDirectories), and says what it removed, what it could
// not, and what it left because nothing says it is this identity's. A failure is
// logged and does not fail Boot, as reapPinDirectories' does: nothing will read
// what is left, and its next boot tries again.
func (a *Activities) reapAttemptDirectories(root string) {
	logger := a.dispatcher.logger()
	report, err := ReapAttemptDirectories(root, a.dispatcher.OrkerID)
	for _, path := range report.Removed {
		logger.Info("attempt directory reaped", "path", path)
	}
	for _, path := range report.SecretsLeft {
		logger.Error("a dead attempt's secrets could not be removed and are still on this host; remove them by hand",
			"path", path)
	}
	if err != nil {
		logger.Warn("what a dead attempt left could not all be removed; its next boot under this identity tries again",
			"error", err)
	}
	if count := len(report.Others); count > 0 {
		logger.Warn("attempt directories under this work root are not this identity's, so they stay: "+
			"each is a live orker's on this work root, or holds what a dead attempt left, secrets included, "+
			"until an operator removes it (docs/DEPLOY.md, \"What removes a task's container\")",
			"count", count, "paths", firstOf(report.Others, reapLogLimit))
	}
}

// reapLogLimit bounds how many paths one boot's log line names; the count beside
// them is the whole.
const reapLogLimit = 20

// firstOf is the first limit items of list.
func firstOf[T any](list []T, limit int) []T {
	if len(list) > limit {
		return list[:limit]
	}
	return list
}

// reapContainers runs the runtime's Reap and logs what it removed and each
// orphan it could not remove. Only a failure to list is returned.
func (a *Activities) reapContainers(ctx context.Context) error {
	// What each container ran, read before they go, so the attempts of the
	// ones removed are released (resume/design.md §26.7).
	var own []OwnContainer
	unlisted := false
	if lister, ok := a.dispatcher.Runtime.(ownContainerLister); ok && (a.dispatcher.Claims != nil || a.sourceHost.HostsSources()) {
		listed, err := lister.OwnContainers(ctx, a.dispatcher.OrkerID)
		if err != nil {
			a.dispatcher.logger().Warn("own containers could not be listed; their attempts are not released", "error", err)
			unlisted = true
		}
		own = listed
	}
	removed, err := a.dispatcher.Runtime.Reap(ctx, a.dispatcher.OrkerID)
	defer func() { a.releaseReaped(ctx, own, err) }()
	if removed > 0 {
		a.dispatcher.logger().Info("orphaned containers reaped", "removed", removed)
	}
	var partial *ReapIncompleteError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &partial):
		for _, failure := range partial.Failures {
			a.dispatcher.logger().Warn("orphan container reap", "error", failure)
		}
		// Each orphan that stayed was admitted within the cap by this
		// Orker's previous life and still holds the host, so a declared
		// capacity starts with it reserved, until a later reap removes it.
		// Either way it is tried again while this Orker runs, not left for its
		// next boot.
		a.keepReaped(own, unlisted, partial.Containers)
		for _, id := range partial.Containers {
			if a.capacity != nil {
				a.capacity.seed(id)
			} else {
				a.dispatcher.unremoved.owe(id, time.Time{})
			}
		}
		a.keepStuckAtBoot(own, unlisted, partial.Containers)
		return nil
	default:
		return fmt.Errorf("reap orphaned containers: %w", err)
	}
}

// keepReaped lists, as still running, the attempts of the containers a reap
// left; one that cannot be named makes every list of this process incomplete.
func (a *Activities) keepReaped(own []OwnContainer, unlisted bool, stayed []ContainerID) {
	byID := make(map[ContainerID]OwnContainer, len(own))
	for _, c := range own {
		byID[ContainerID(c.ID)] = c
	}
	for _, id := range stayed {
		c, listed := byID[id]
		if ref, ok := reapedAttempt(c); ok {
			a.dispatcher.attempts.orphan(ref, id)
		} else if unlisted || !listed || c.RunID+c.TaskID+c.Item+c.Attempt != "" {
			// A container with no attempt's label, such as a probe's, ran none.
			a.dispatcher.attempts.incomplete()
		}
	}
}

// ownContainerLister is the runtime capability the boot reap asks what each of
// this Orker's containers ran. A runtime without it releases nothing.
type ownContainerLister interface {
	OwnContainers(ctx context.Context, orkerID string) ([]OwnContainer, error)
}

// releaseReaped writes the release marker of every attempt whose container
// the reap removed: the attempt ended with this Orker's previous life, and
// nothing of it runs. A container that stayed keeps its attempt claimed until
// a later reap removes it. Best-effort, as every marker is.
func (a *Activities) releaseReaped(ctx context.Context, own []OwnContainer, reapErr error) {
	if a.dispatcher.Claims == nil {
		return
	}
	stayed := map[string]bool{}
	var partial *ReapIncompleteError
	if errors.As(reapErr, &partial) {
		for _, id := range partial.Containers {
			stayed[string(id)] = true
		}
	} else if reapErr != nil {
		return
	}
	for _, c := range own {
		if stayed[c.ID] {
			continue
		}
		ref, ok := reapedAttempt(c)
		if !ok {
			continue
		}
		call, cancel := context.WithTimeout(context.WithoutCancel(ctx), claimTimeout)
		err := a.dispatcher.Claims.ReleaseAttempt(call, ref, a.dispatcher.OrkerID)
		cancel()
		if err != nil {
			a.dispatcher.logger().Warn("a reaped attempt's release marker was not written",
				"run_id", c.RunID, "task_id", c.TaskID, "attempt", c.Attempt, "error", err)
		}
	}
}

// reapedAttempt reads the attempt a reaped container's labels name. A label
// that does not parse names none: nothing is released for it.
func reapedAttempt(c OwnContainer) (artifacts.AttemptRef, bool) {
	n, err := strconv.ParseInt(c.Attempt, 10, 32)
	if err != nil || n < 1 || c.RunID == "" || c.TaskID == "" {
		return artifacts.AttemptRef{}, false
	}
	ref := artifacts.AttemptRef{RunID: c.RunID, TaskID: c.TaskID, Item: artifacts.NoItem, Attempt: int32(n)}
	if c.Item != "" {
		index, err := strconv.ParseInt(c.Item, 10, 32)
		if err != nil || index < 0 {
			return artifacts.AttemptRef{}, false
		}
		ref.Item = artifacts.ItemAt(int32(index))
	}
	return ref, true
}

// otherOrkerLister is the runtime capability Boot asks what other identities
// hold. A runtime without it has nothing to say.
type otherOrkerLister interface {
	OtherOrkersContainers(ctx context.Context, orkerID string) ([]OtherOrkerContainer, error)
}

// warnAboutOtherOrkers says what other identities' containers are on this
// runtime, and never stops or removes one. An Orker that never returned leaves
// its container running with no time limit, because the task's timeout is the
// Orker's own clock, and no other Orker can reap it: nothing proves its identity
// is dead, since another Orker can share the daemon. The operator can tell, so
// the operator is told. It is a courtesy: a listing that fails says so and never
// fails boot.
func (a *Activities) warnAboutOtherOrkers(ctx context.Context) {
	lister, ok := a.dispatcher.Runtime.(otherOrkerLister)
	if !ok {
		return
	}
	logger := a.dispatcher.logger()
	others, err := lister.OtherOrkersContainers(ctx, a.dispatcher.OrkerID)
	if err != nil {
		// An Orker told to stop has found nothing wrong with its runtime.
		if ctx.Err() != nil {
			return
		}
		logger.Warn("could not list containers of other orker identities on this container runtime, "+
			"so any an orker that never returned left there goes unmentioned", "error", err)
		return
	}
	if len(others) == 0 {
		return
	}
	running := 0
	orkers := map[string]struct{}{}
	containers := make([]string, 0, min(len(others), reapLogLimit))
	for _, other := range others {
		if other.State == "running" {
			running++
		}
		orkers[other.Orker] = struct{}{}
		if len(containers) < reapLogLimit {
			containers = append(containers, other.ID+" "+other.State+" "+other.Orker)
		}
	}
	names := slices.Sorted(maps.Keys(orkers))
	logger.Warn("containers of other orker identities are on this container runtime, and this orker touches none: "+
		"each is a live orker's sharing it, or was left by an orker that never returned and runs until its workload "+
		"exits; compare with `orkctl orker list`, and remove a dead identity's by its label "+
		"(docs/DEPLOY.md, \"What removes a task's container\")",
		"count", len(others), "running", running, "orkers", firstOf(names, reapLogLimit), "containers", containers)
}

// engineStater is the runtime capability Boot asks where the engine keeps
// its state. A runtime without it keeps the default paths alone, and Boot
// says so.
type engineStater interface {
	EngineState(ctx context.Context) ([]OwnPath, error)
}

// defaultRuntimeAsker is the runtime capability Boot, the periodic audit and
// the gate ask which OCI runtime the engine runs containers with by default,
// and where its binary is.
type defaultRuntimeAsker interface {
	DefaultRuntime(ctx context.Context) (runtimeFacts, error)
}

// cdiSpecDirsAsker is the runtime capability Boot asks which directories the
// engine reads CDI specs from.
type cdiSpecDirsAsker interface {
	CDISpecDirs(ctx context.Context) (dirs []string, reported bool, err error)
}

// The ORKER_PROFILE_INVALID details of the runtime checks.
const (
	// DetailDefaultRuntimeRefused: the engine's default runtime is not runc or
	// crun (by name or by binary), or cannot be asked.
	DetailDefaultRuntimeRefused = "DEFAULT_RUNTIME_REFUSED"
	// DetailCDISpecDirsMismatch: the engine reads CDI specs from a directory
	// orker.cdi.spec_dirs does not hold, so a spec the audit never read
	// could be resolved.
	DetailCDISpecDirsMismatch = "CDI_SPEC_DIRS_MISMATCH"
)

// auditDefaultRuntime refuses, for an Orker with any profile, an engine whose
// default OCI runtime is not runc or crun (design §4.10 item 2): the hooks and
// devices a profile passes run under it. An engine that cannot say is refused
// too, and so is a runtime that cannot be asked at all: the check fails closed.
// An Orker with no profile asks nothing. It returns what it found, which the
// periodic audit and the gate compare with.
func auditDefaultRuntime(ctx context.Context, profiles *profileState, runtime any) (runtimeFacts, error) {
	if profiles == nil || len(profiles.declared.List) == 0 {
		return runtimeFacts{}, nil
	}
	asker, ok := runtime.(defaultRuntimeAsker)
	if !ok {
		return runtimeFacts{}, fmt.Errorf("%s: %s: this container runtime cannot say which OCI runtime it uses by default, "+
			"so a profile's hooks and devices could not be held to runc or crun", ReasonProfileInvalid, DetailDefaultRuntimeRefused)
	}
	facts, err := asker.DefaultRuntime(ctx)
	if err == nil {
		err = checkDefaultRuntime(facts)
	}
	if err != nil {
		return runtimeFacts{}, fmt.Errorf("%s: %s: %w", ReasonProfileInvalid, DetailDefaultRuntimeRefused, err)
	}
	return facts, nil
}

// auditCDISpecDirs refuses a gpu profile whose engine reads CDI specs from a
// directory orker.cdi.spec_dirs does not hold: a spec there would resolve
// though the audit never read it. An engine that cannot report its
// directories is held to its documented defaults, and that is said once.
func (a *Activities) auditCDISpecDirs(ctx context.Context) error {
	if _, ok := gpuProfileOf(a.profiles.declared); !ok {
		return nil
	}
	asker, ok := a.dispatcher.Runtime.(cdiSpecDirsAsker)
	if !ok {
		return fmt.Errorf("%s: %s: this container runtime cannot say which directories it reads CDI specs from", ReasonProfileInvalid, DetailCDISpecDirsMismatch)
	}
	engine, reported, err := asker.CDISpecDirs(ctx)
	if err != nil {
		return fmt.Errorf("%s: %s: %w", ReasonProfileInvalid, DetailCDISpecDirsMismatch, err)
	}
	if !reported {
		a.dispatcher.logger().Warn("the container engine does not report the directories it reads CDI specs from; "+
			"holding it to its documented defaults", "directories", engine)
	}
	ours := a.dispatcher.Policy.CDISpecDirs
	for _, dir := range engine {
		if !slices.Contains(ours, filepath.Clean(dir)) {
			return fmt.Errorf("%s: %s: the container engine reads CDI specs from %s, which orker.cdi.spec_dirs (%s) does not hold; "+
				"add it, so every spec the engine can resolve is one the audit reads", ReasonProfileInvalid, DetailCDISpecDirsMismatch, dir, strings.Join(ours, ", "))
		}
	}
	return nil
}

// ownEngineState adds the directories the engine keeps its state in to the
// Orker's own paths. Whatever the engine could not say — nothing at all, or
// something beside what it named — leaves the default paths in force and is
// no reason to refuse boot: it is said once, with what to check and the
// floor that bounds what a task may name meanwhile. A floor entry that admits
// only such directories refuses boot, as one under the defaults does.
func (a *Activities) ownEngineState(ctx context.Context) error {
	var paths []OwnPath
	err := errors.New("this runtime cannot say where its engine keeps its state")
	if stater, ok := a.dispatcher.Runtime.(engineStater); ok {
		paths, err = stater.EngineState(ctx)
	}
	if err != nil && ctx.Err() != nil {
		return fmt.Errorf("boot interrupted while asking where the container engine keeps its state: %w (%v)",
			ctx.Err(), err)
	}
	if len(paths) > 0 {
		policy := a.dispatcher.Policy.WithOwnPaths(paths...)
		if err := policy.Validate(); err != nil {
			return fmt.Errorf("%s: %w", ReasonResourceRefused, err)
		}
		a.dispatcher.Policy = policy
		dirs := make([]string, 0, len(paths))
		for _, path := range paths {
			dirs = append(dirs, path.Path)
		}
		a.dispatcher.logger().Info("container engine state is this orker's own", "dirs", dirs)
	}
	if err != nil {
		a.dispatcher.logger().Warn("container engine did not say where it keeps its state: a state directory "+
			"kept off the defaults is not among this orker's own; check what the error names, and set "+
			SecretAllowVar+" to directories of the tasks' own", "error", err, "setting", SecretAllowVar)
	}
	return nil
}

// Boot performs the checks an Orker must pass before it accepts work.
//
// Refusing to start is the only honest response to any of these failures. An
// Orker that starts anyway would fail every task later with an error naming
// the container rather than the cause, or — worse, for the conditional-write
// probe — would run a deployment that silently lost the immutability
// guarantee (§3.1, §5.3).
func (a *Activities) Boot(ctx context.Context) error {
	// An operator typo in a resource cap must stop the process here rather
	// than surface per request at dispatch time: a cap that cannot be read is
	// not a ceiling, and a workload must never be granted a size nobody set
	// (§9.3, AGENTS.md §6).
	if err := a.dispatcher.Policy.Validate(); err != nil {
		return fmt.Errorf("%s: %w", ReasonResourceRefused, err)
	}
	// An empty floor is the default, not an error: it admits every source of
	// an allowed scheme except the Orker's own. On a pool several namespaces
	// share that is rarely meant, so say it once, naming the setting.
	if len(a.dispatcher.Policy.SecretAllow) == 0 {
		a.dispatcher.logger().Warn("secret floor is empty: a task may name any env or file source on this orker "+
			"except the orker's own; set "+SecretAllowVar+" on every orker of a shared pool",
			"setting", SecretAllowVar)
	}
	// Measured usage needs a host that can verify a container's cgroup;
	// one that cannot measures nothing, every attempt CGROUP_UNVERIFIED.
	// Said once here, so an operator learns it from the boot and not from
	// each attempt. It refuses nothing: usage never decides an attempt.
	sayUsageAtBoot(a.dispatcher.logger(), a.dispatcher.UsageSampleInterval, a.dispatcher.UsageEngineCgroup, probeCgroupIdentity)
	if err := bootUsageEngine(ctx, a.dispatcher.logger(), a.dispatcher.UsageSampleInterval, a.dispatcher.UsageSource, a.dispatcher.Runtime); err != nil {
		return err
	}
	// A capacity that cannot be read, or that the per-task cap does not fit
	// in, would be an Orker that admits nothing or admits blindly; either
	// refuses here, naming the setting.
	if a.capacityErr != nil {
		return fmt.Errorf("%s: %w", ReasonCapacityInvalid, a.capacityErr)
	}
	// A declared profile is never silently ignored: one of a kind this build
	// does not implement refuses the boot, naming it.
	if a.profiles == nil {
		return fmt.Errorf("%s: this Orker was built without its profile state", ReasonProfileInvalid)
	}
	if err := a.profiles.declared.CheckSupported(SupportedProfileKinds()); err != nil {
		return fmt.Errorf("%s: %w", ReasonProfileInvalid, err)
	}
	if err := checkGPUSettings(a.dispatcher.Policy, a.profiles.declared); err != nil {
		return fmt.Errorf("%s: %w", ReasonProfileInvalid, err)
	}
	// A profile is probed with probe_image, or with this release's own
	// image; a build with neither cannot show what a container sees.
	if len(a.profiles.declared.List) > 0 {
		if err := a.profiles.probeSource().configured(); err != nil {
			return fmt.Errorf("%s: %w", ReasonProfileInvalid, err)
		}
	}
	// The boot audit (profile_audit.go): every device classified on this
	// host and recorded, which every later check compares with.
	a.profiles.useCDI(a.dispatcher.Policy.CDISpecDirs, runtimeSocketPath())
	if err := a.profiles.bootAuditProfiles(); err != nil {
		return fmt.Errorf("%s: %w", ReasonProfileInvalid, err)
	}
	facts, err := auditDefaultRuntime(ctx, a.profiles, a.dispatcher.Runtime)
	if err != nil {
		return err
	}
	if err := a.auditCDISpecDirs(ctx); err != nil {
		return err
	}
	if asker, ok := a.dispatcher.Runtime.(defaultRuntimeAsker); ok && len(a.profiles.declared.List) > 0 {
		a.profiles.useRuntime(asker, facts)
	}
	// An id is what names this Orker's control channel (task.QueueForOrker),
	// so an id that cannot name one refuses boot here, naming the variable,
	// rather than leaving an Orker nobody can cordon.
	if err := task.ValidOrkerID(a.dispatcher.OrkerID); err != nil {
		return fmt.Errorf("ORKER_ID_INVALID: %s=%q must be 1–200 bytes of UTF-8 with no whitespace "+
			"or control characters: %w", OrkerIDVar, a.dispatcher.OrkerID, err)
	}
	if err := a.storageIDFailure(); err != nil {
		return err
	}
	root := a.dispatcher.WorkRoot
	if root == "" {
		root = os.TempDir()
	}
	// The root is the source of every bind mount, and a mount is a
	// comma-separated option list: say so once, here, not per attempt.
	if !plainMountPath(root) {
		return fmt.Errorf("%s: %s=%q holds a comma or a control character, which a container "+
			"mount cannot carry; point it at a plain path", ReasonWorkdirNotBindable, WorkRootVar, root)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return fmt.Errorf("%s: create the workspace root %s: %w", ReasonWorkdirFailed, root, err)
	}
	// The boot probe: one container built as a task's is, judged from inside
	// and from the host (boot_probe.go).
	if err := a.dispatcher.ProbeRuntime(ctx, root); err != nil {
		switch {
		case ctx.Err() != nil:
			// An Orker told to stop while it probes has found nothing
			// wrong with its work root or its daemon.
			return fmt.Errorf("boot interrupted during the bind probe: %w (%v)", ctx.Err(), err)
		case errors.Is(err, ErrProbeImageUnavailable):
			return fmt.Errorf("%s: %w", ReasonBindProbeImageUnavailable, err)
		case errors.Is(err, ErrProbeTimedOut):
			return fmt.Errorf("%s: %w", ReasonBindProbeTimedOut, err)
		case errors.Is(err, ErrPostureRefused):
			return fmt.Errorf("%s: %w", ReasonRuntimePostureRefused, err)
		default:
			return fmt.Errorf("%s: %w", ReasonWorkdirNotBindable, err)
		}
	}
	// The host-native rule (host_view_probe.go): a container must see the
	// devices the boot audit found, on a daemon of this host.
	if err := a.bootHostView(ctx, root); err != nil {
		return err
	}
	// Which engine the probe ran on, said out loud: the CLI is configured, the
	// engine behind it is asked, and the probe above is what verified the
	// two agree on a task's posture.
	if info, err := a.dispatcher.Runtime.Describe(ctx); err != nil {
		a.dispatcher.logger().Warn("container runtime could not describe itself", "error", err)
	} else {
		a.dispatcher.logger().Info("container runtime", "engine", info.Name, "cli", info.CLI,
			"version", info.Version, "rootless", info.Rootless, "seccomp", info.Seccomp)
	}
	// The engine's state, where the engine's own settings put it: one kept
	// off the defaults still holds every container's writable layer, which a
	// task writes, so it is this Orker's own as the defaults are.
	if err := a.ownEngineState(ctx); err != nil {
		return err
	}
	// An escape hatch that does not land as the Orker is a boot refusal only
	// where every task would use it; elsewhere it fails only the tasks that
	// ask for it, and says so here first.
	if err := a.dispatcher.runAsOrkerUnavailable(); err != nil {
		if a.dispatcher.Policy.ForceUser {
			return fmt.Errorf("%s: %s is set, so every task runs as the Orker's user, and %w",
				ReasonRunAsOrkerUnavailable, ForceUserVar, err)
		}
		a.dispatcher.logger().Warn("boot probe: running a task as the Orker's user does not work on this host; "+
			"a task that sets runAsOrkerUser fails "+ReasonRunAsOrkerUnavailable, "error", err)
	}
	// The metadata probe, when asked: a container on the default network
	// asks the host's instance metadata endpoints as a task would
	// (metadata_probe.go). Its containers carry this Orker's identity, as the
	// boot probe's do, so the reap below meets one it could not remove.
	mode, err := ParseMetadataProbeMode(string(a.metadataProbe))
	if err != nil {
		return err
	}
	if mode != MetadataProbeOff {
		findings := a.dispatcher.ProbeMetadata(ctx, root)
		if ctx.Err() != nil {
			return fmt.Errorf("boot interrupted during the metadata probe: %w", ctx.Err())
		}
		a.metadata.Store(&findings)
		if err := a.dispatcher.metadataVerdict(mode, findings); err != nil {
			return err
		}
	}
	// Claim the identity before reaping by it.
	//
	// The reaper force-removes every container labelled with this Orker's id,
	// on the premise that they belong to its own dead predecessor. That
	// premise only holds while no OTHER live process answers to the same id —
	// and a stable identity makes sharing one possible, where the old
	// pid-derived identity made it impossible by making reaping useless. An
	// exclusive lock decides the question instead of assuming it: if the
	// lock is free, any previous holder is gone and its containers really are
	// orphans; if it is held, a peer is alive and this Orker refuses rather
	// than destroying that peer's running work.
	if err := a.claimIdentity(); err != nil {
		return err
	}
	// Where identity tokens live, chosen once the runtime is known to run a
	// task's container, and only under the identity lock: the choice reaps
	// what an earlier process under this id left, which a live peer's would
	// otherwise be (identity_probe.go).
	// A test's probe, set on the Activities, is what each attempt's
	// remakeStorage reads too, so boot and use judge one host.
	if a.storageProbe != nil && a.dispatcher.storageProbe == nil {
		probe := a.storageProbe
		a.dispatcher.storageProbe = func() identityStorageProbe { return probe(nil) }
	}
	if err := a.bootIdentityStorage(ctx, root); err != nil {
		return err
	}
	if err := a.bootSecretsStorage(ctx, root); err != nil {
		return err
	}
	a.bootServiceStorage(ctx, root)
	// Reap this Orker's own previous life's containers. An Orker crash does
	// not stop its containers (§14.17), so a restarted Orker inherits them.
	//
	// Every orphan is tried. One that cannot be removed is logged, by the same
	// policy as reapPinDirectories below, and does not stop boot: refusing to
	// start over one container stuck in removal would leave the pool short an
	// Orker for a container the next boot tries again. Only a reap that could
	// not even LIST the containers refuses, because then this Orker cannot
	// account for any of them.
	if err := a.reapContainers(ctx); err != nil {
		return err
	}
	a.reapServiceNetworks(ctx)
	a.reapStateVolumes(ctx)
	// The GPU host lock and the lock-scoped reap (gpu_boot.go), after the
	// by-id reap and before any device-bearing probe.
	if err := a.bootGPU(ctx); err != nil {
		return err
	}
	a.startRemovalRetry()
	// And what no reap may touch, said out loud (warnAboutOtherOrkers).
	a.warnAboutOtherOrkers(ctx)
	if a.capacity != nil {
		limit, reserved := a.capacity.snapshot()
		a.dispatcher.logger().Info("capacity declared",
			"capacity", limit.String(), "per_task_cap", a.capacity.ceiling.String(),
			"reserved_by_orphans", reserved.String(), "orphans_pending_removal", a.capacity.pendingRemovals())
		a.warnAboutInstances(limit)
	} else {
		// Said out loud rather than left to be inferred from an absent line:
		// max_concurrent counts tasks, not their size, so nothing holds the
		// requests of the tasks this Orker runs at once to what its host has
		// (docs/DEPLOY.md, "Declaring an Orker's capacity").
		// The policy's own Validate, above, parsed these caps, so this
		// cannot fail.
		ceiling, _ := a.dispatcher.Policy.ceiling()
		a.dispatcher.logger().Info("capacity not declared: admission is best effort, bounded only by max_concurrent",
			"max_concurrent", a.maxConc, "per_task_cap", ceiling.String())
	}
	// And its own previous life's pin directories, beside the containers, for
	// the same reason and with a stronger guarantee: a pin cannot outlive the
	// worker process that opened its session, so a directory this identity opened
	// is dead by construction rather than by heuristic (§6.4).
	a.reapPinDirectories(root)
	// And its own previous life's attempt directories, whose secrets a killed
	// process had no exit path to remove. Only after the claim above: the lock
	// is what says no live process answers to this identity.
	a.reapAttemptDirectories(root)
	// And the upload spool and the staging cache, for the same reason: a
	// spool file outlives its upload, and a staging entry the attempts that
	// held it, only when the process died.
	a.reapScratch(root, SpoolDirName)
	a.reapScratch(root, StageDirName)
	return nil
}

// reapScratch removes this identity's part of one of the work root's
// process-scoped scratch directories at boot, and only that: a peer on a shared
// work root is using its own. Like reapPinDirectories, a failure is logged and
// does not fail Boot: nothing will ever read what is left there.
func (a *Activities) reapScratch(root, name string) {
	dir := a.dispatcher.scratchDir(root, name)
	if _, err := os.Lstat(dir); err == nil {
		if err := removeSealedTree(dir); err != nil {
			a.dispatcher.logger().Warn("boot reap", "path", dir, "error", err)
		} else {
			a.dispatcher.logger().Info("scratch reaped", "path", dir)
		}
	}
	if left := ownerlessScratch(filepath.Join(root, name)); len(left) > 0 {
		a.dispatcher.logger().Warn("scratch files from a release that kept them per work root rather than "+
			"per identity stay, because nothing says whose they are; once no Orker of that release uses "+
			"this work root, remove them", "count", len(left), "paths", firstOf(left, reapLogLimit))
	}
}

// ownerlessScratch lists what a scratch directory holds outside any identity's
// own part of it.
func ownerlessScratch(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var left []string
	for _, entry := range entries {
		if !entry.IsDir() || !isAttemptOwner(entry.Name()) {
			left = append(left, filepath.Join(dir, entry.Name()))
		}
	}
	return left
}

// claimIdentity takes the process-lifetime lock that makes reaping by a stable
// identity safe. The lock lives in a host directory independent of the
// workspace: one identity must have one holder even when two processes use
// different work roots. Otherwise two Orkers explicitly given the same
// ORK_ORKER_ID could each acquire a different lock and force-remove the other's
// running containers at boot.
func (a *Activities) claimIdentity() error {
	dir := filepath.Join(os.TempDir(), "orkstack-orker-identity-locks")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("%s: create the orker identity lock directory %s: %w", ReasonWorkdirFailed, dir, err)
	}
	sum := sha256.Sum256([]byte(a.dispatcher.OrkerID))
	path := filepath.Join(dir, hex.EncodeToString(sum[:])+".lock")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("%s: open the orker identity lock %s: %w", ReasonWorkdirFailed, path, err)
	}
	if err := lockIdentity(file); err != nil {
		_ = file.Close()
		if !errors.Is(err, errIdentityHeld) {
			return err
		}
		return fmt.Errorf(
			"another live orker already holds the identity %q; a second orker sharing one identity "+
				"would force-remove the first one's RUNNING containers at boot (§5.5). "+
				"Give this orker its own identity with %s",
			a.dispatcher.OrkerID, OrkerIDVar)
	}
	a.identityLock = file
	return nil
}

// Close releases the identity claim. A process that exits releases it anyway —
// that is the point of a lock rather than a pid file — so this exists for tests
// and for an embedded Orker that outlives one Activities.
func (a *Activities) Close() {
	if a.stopReap != nil {
		a.stopReap()
		a.stopReap = nil
	}
	if a.identityLock != nil {
		unlockIdentity(a.identityLock)
		_ = a.identityLock.Close()
		a.identityLock = nil
	}
}

// startRemovalRetry tries again, every removalRetryInterval, to remove the
// containers this Orker owes a removal: orphans its boot could not remove,
// attempts' containers the daemon would not let go or that a daemon restart
// left, creates it never heard the end of, and those a declared capacity holds
// a reservation for. With nothing owed it asks the daemon nothing.
func (a *Activities) startRemovalRetry() {
	if a.stopReap != nil {
		return
	}
	interval := a.removalRetryEvery
	if interval <= 0 {
		interval = removalRetryInterval
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.stopReap = cancel
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				a.retryRemovals(ctx)
			}
		}
	}()
}

// retryRemovals is one pass of startRemovalRetry.
func (a *Activities) retryRemovals(ctx context.Context) {
	defer a.settleStuckServices()
	if a.capacity != nil && a.capacity.pendingRemovals() > 0 {
		reapCtx, done := context.WithTimeout(ctx, controlTimeout)
		for _, err := range a.capacity.reap(reapCtx, a.dispatcher.Runtime.Remove) {
			// Each still holds its reservation, and so still keeps
			// this Orker from polling for that much work.
			a.dispatcher.logger().Warn("capacity: a container could not be removed, so it "+
				"keeps its reservation", "error", err, "pending", a.capacity.pendingRemovals())
		}
		done()
	}
	if a.dispatcher.unremoved.pending() == 0 {
		return
	}
	settled, failed := a.dispatcher.unremoved.retry(ctx, a.dispatcher.clock, a.dispatcher.Runtime.Remove)
	if settled > 0 {
		a.dispatcher.logger().Info("containers that could not be removed earlier are gone", "removed", settled)
	}
	for _, err := range failed {
		a.dispatcher.logger().Warn("a container could not be removed; trying again in "+removalRetryInterval.String(),
			"error", err, "pending", a.dispatcher.unremoved.pending())
	}
}

// defaultOrkerID derives an identity that is STABLE across a restart on the
// same host, because the startup reaper's only key is this string.
//
// It deliberately carries no os.Getpid(): an identity ending in the pid would
// make every restart a different Orker — the replacement would filter
// `label=ork.orker=<new id>`, match none of its dead predecessor's containers,
// and reap nothing — exactly the scenario §5.5 measure 2 exists for.
//
// The work root is the discriminator instead. It is what makes two Orkers
// deliberately run side by side on one host distinct — they cannot share
// per-attempt execution directories anyway (§6.4) — while a restart of the SAME
// Orker keeps its configured root and therefore its identity. Two Orkers that
// do share a root are caught by the boot lock rather than silently reaping each
// other.
// ProcessOrkerID is the id an Orker built from the environment takes
// (ORK_ORKER_ID, or one derived from its host and work root), so a binary
// can name itself before it builds its activities.
func ProcessOrkerID() string { return defaultOrkerID(os.Getenv(WorkRootVar)) }

func defaultOrkerID(workRoot string) string {
	if explicit := strings.TrimSpace(os.Getenv(OrkerIDVar)); explicit != "" {
		return explicit
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "orker"
	}
	root := strings.TrimSpace(workRoot)
	if root == "" {
		root = os.TempDir()
	}
	abs, err := filepath.Abs(root)
	if err == nil {
		root = abs
		// A restart may spell one existing directory through a symlink. Resolve
		// that alias before hashing so it retains the predecessor's reaper key.
		// EvalSymlinks legitimately fails before Boot creates a new root, so the
		// absolute path remains the deterministic fallback.
		if canonical, evalErr := filepath.EvalSymlinks(abs); evalErr == nil {
			root = canonical
		}
	}
	sum := sha256.Sum256([]byte(root))
	return fmt.Sprintf("%s-%s", safeNameComponent(host), hex.EncodeToString(sum[:4]))
}

// claimerOf is the attempt store's own claimer: claims, release markers and
// records share one prefix and one store (artifacts.AttemptClaimer). A store
// that cannot claim (a test's) numbers attempts as Temporal does.
func claimerOf(store artifacts.AttemptStore) artifacts.AttemptClaimer {
	if claimer, ok := store.(artifacts.AttemptClaimer); ok {
		return claimer
	}
	return nil
}

// warnGPUCeiling logs, once at boot, a max_gpu above half the gpu profile's
// units: one unit out of service then leaves fewer usable units than the cap,
// and the Orker polls for no task until it returns (docs/DEPLOY.md, "Running a
// GPU Orker"). A host of one unit never warns: one task holding its only
// GPU is inherent there, not a misconfiguration. It decides nothing. A nil logger is slog.Default.
func warnGPUCeiling(logger *slog.Logger, profile string, maxGPU, units int) {
	if units < 2 || maxGPU == 0 || 2*maxGPU <= units {
		return
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn("max_gpu is more than half the gpu profile's units: one unit out of service stops this Orker's gpu work until it returns",
		"profile", profile, "max_gpu", maxGPU, "units", units, "setting", MaxGPUVar)
}
