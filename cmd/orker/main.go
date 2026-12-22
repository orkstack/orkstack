// Command orker runs an OrkStack Orker: a Temporal worker that executes tasks
// as OCI images. It polls its pool's execution channel for the ExecuteTask
// activity, materializes upstream artifacts, runs the image under the security
// profile, streams its log, and commits produced artifacts through
// pkg/artifacts.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/buildinfo"
	cfgfile "github.com/orkstack/orkstack/internal/config"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/healthcheck"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/procguard"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/types"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/internal/temporalconn"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// version is the orker release. Release builds override it with
// -ldflags "-X main.version=vX.Y.Z" (see the Makefile's build target, which
// stamps every binary's own main.version with the same flag); a plain
// `go build ./cmd/orker` reports "dev". Same pattern, and the same variable
// name, as cmd/ork.
var version = "dev"

// commit is the commit this binary was built from: -ldflags
// "-X main.commit=<sha>" on a release build, empty otherwise. `orker --version`
// reports it (internal/buildinfo). Same variable name as cmd/ork.
var commit string

// releaseKey is the release's cosign public key, deploy/cosign.pub
// base64-encoded: -ldflags "-X main.releaseKey=<base64>" on a release build
// (internal/dist, Target.BuildArgs), empty otherwise. A device profile's
// default probe image is verified with it (internal/orker probe_image.go).
var releaseKey string

type config struct {
	temporalAddress   string
	temporalNamespace string
	// pool is the OrkStack name for the set of Orkers this process joins
	// (ORK_ORKER_POOL); queue is the raw execution channel it polls, which an
	// operator can pin directly with ORK_ORKER_QUEUE. The five ways the two
	// combine, and the one that is refused, live in task.ResolvePoolBinding —
	// both binaries resolve them there, or an Orker listens to one channel
	// while the engine dispatches to another and every run strands in RUNNING.
	pool  string
	queue string
	// rawOverride reports that queue was pinned by hand rather than derived
	// from pool, so the boot log can say which of the two was believed.
	rawOverride bool
	// poolErr is a refused pool/channel pair, reported at boot.
	poolErr error
	// deployment is this release's Worker Deployment identity. It MUST match
	// the engine's, or a pinned run's tasks are not routed to this Orker's
	// version at all — see workerOptions.
	deployment task.Deployment
	// imageLayoutRoot is ORK_ORKER_IMAGE_LAYOUT (§4.6): the OCI image layouts
	// this Orker may serve a PINNED digest from when a pull fails. It is a
	// cache with a proof, not a second source of truth — an image can only be
	// served from it if its digest was already resolved from a registry at
	// apply time.
	imageLayoutRoot string
	// registryAuthFile is ORK_ORKER_REGISTRY_AUTH_FILE: a docker config.json
	// used only for the manifest and blob GETs that verify a cosign signature
	// when a run's image policy names a signer. Empty verifies anonymously,
	// which public registries allow. Never mounted into a container.
	registryAuthFile string
	// taskLogExport is TaskLogExportVar: whether a task's stdout/stderr lines
	// are additionally exported as OTel log records, beside the durable chunk
	// store every attempt already writes to.
	taskLogExport bool
	// telemetryErr is a malformed TaskLogExportVar, reported at boot rather
	// than silently treated as false — the same rule this config applies to
	// poolErr.
	telemetryErr error
	// heartbeatInterval is orker.HeartbeatIntervalVar: how often a running
	// task's heartbeat actually reaches Temporal, and therefore how long a
	// cancellation waits before the Orker acts on it. It is used TWICE, and
	// both uses must carry the same number — see workerOptions.
	heartbeatInterval time.Duration
	// heartbeatErr is a malformed or out-of-range heartbeat interval, refused
	// at boot rather than clamped, by the same rule as the two errors above.
	heartbeatErr error
	// maxPins is MaxPinsVar: how many task pins this Orker hosts at once, and
	// therefore whether it is a PIN HOST at all. Zero — the default — leaves an
	// Orker that runs exactly as it did before pins existed: no session
	// pollers, no extra task queue, and DescribeOrker reporting that a pinned
	// submit to its pool must be refused rather than left waiting (§7.1, §7.2).
	maxPins int32
	// maxPinsErr is a malformed or negative pin cap, refused at boot by the
	// same rule as the three errors above.
	maxPinsErr error
	// metadataProbe is orker.metadata_probe (orker.MetadataProbeVar);
	// metadataProbeErr is a value other than off, warn or refuse, refused at
	// boot naming the setting.
	metadataProbe    orker.MetadataProbeMode
	metadataProbeErr error
	// maskSecrets and refuseSecretValues are orker.log.mask_secrets and
	// orker.values.refuse_secrets; maskErr is either one set to a value that
	// is not a boolean, refused at boot naming it.
	maskSecrets        bool
	refuseSecretValues bool
	maskErr            error
	// maxConcurrent is MaxConcurrentVar: how many tasks this Orker runs at
	// once. It sizes the task worker's activity slot supplier and is what
	// DescribeOrker reports, through orker.Options.MaxConcurrent.
	maxConcurrent int32
	// maxConcurrentErr is a malformed or non-positive ceiling, refused at boot
	// by the same rule as the errors above.
	maxConcurrentErr error
	// storeWatch is orker.store_check: how this Orker checks object storage,
	// and when it cordons itself over what it finds.
	storeWatch orker.StoreWatchConfig
	// storeWatchErr is a malformed or out-of-range setting of it, refused at
	// boot by the same rule as the errors above.
	storeWatchErr error
	// storeScope is orker.store_scope_recheck: how often the storage scope
	// check runs; storeScopeErr is a value refused at boot.
	storeScope    orker.ScopeWatchConfig
	storeScopeErr error
	// capacityCPU and capacityMemory are orker.capacity: what this Orker
	// admits tasks within, read and refused by orker.Activities.Boot. Both
	// empty declare none.
	capacityCPU    string
	capacityMemory string
	// usageSource is orker.usage_source: auto, cgroup or engine.
	usageSource    orker.UsageSource
	usageSourceErr error
	// usageSampleInterval is orker.usage_sample_interval: how often an
	// attempt's container's cgroup is read; 0 measures nothing.
	usageSampleInterval time.Duration
	// usageSampleErr is a malformed or out-of-range interval, refused at boot.
	usageSampleErr error
	// usageEngineCgroup is orker.usage_engine_cgroup: the engine's cgroup
	// parent, mounted where this Orker reads it; "" is this host's own view.
	usageEngineCgroup    string
	usageEngineCgroupErr error
	// usageLogInterval is orker.usage_log_interval: how often a running
	// attempt's usage is logged; 0 logs only each attempt's summary.
	usageLogInterval time.Duration
	usageLogErr      error
	// stopGrace is orker.stop.grace: how long a stopping Orker lets running
	// tasks and open pins finish before it hands back what remains.
	stopGrace time.Duration
	// stopGraceErr is a malformed or out-of-range grace, refused at boot by
	// the same rule as the errors above.
	stopGraceErr error
	// profiles is orker.profiles (orker.ProfilesVar); profilesErr is a
	// document that does not parse, refused at boot naming the setting.
	profiles    orker.Profiles
	profilesErr error
	// releaseProbe and releaseProbeKey are the profiles' default probe
	// image and the key it is verified with, when profiles are declared and
	// probe_image is not.
	releaseProbe    string
	releaseProbeKey string
	// providers is the providers document (ORK_PROVIDERS), the same text
	// the engine is given; providersErr refuses the boot, naming it.
	providers    provider.Set
	providersErr error
	// configFiles is the configuration file this process was started with
	// and every {file:} it read (config.Document.Files): the Orker's own,
	// which its secret floor admits as no task's source (orkerPolicy).
	configFiles []string
	// keyFiles are the files every setting marked as naming one names, in
	// the configuration file (those of the engine's settings, which this
	// Orker does not read) and in the environment: the Orker's own, and an
	// engine's it must not be able to open (checkEngineKeyFiles).
	keyFiles []cfgfile.FileSetting
	// refuseReadableEngineKeys is orker.refuse_readable_engine_keys.
	refuseReadableEngineKeys bool
	// engine is orker.engine.*: how this Orker reaches the engine's API as
	// itself. Empty, it reaches none.
	engine orker.EngineSettings
	// sourceHost is orker.event_sources.* and orker.services.*; a value
	// that cannot be read is sourceHostErr, refused at boot.
	sourceHost    orker.SourceHostSettings
	sourceHostErr error
	// identity is the Orker's task identity settings; identityErr a value
	// refused at boot.
	identity    orker.IdentityConfig
	identityErr error
	// secretsDir is orker.secrets.dir; secretsDirErr a value refused.
	secretsDir    string
	secretsDirErr error
}

// TaskLogExportVar turns on the OTel log export path for a task's
// stdout/stderr, over and above the durable chunk store every attempt
// already writes to (pkg/artifacts, via LogStore). It has no effect unless
// OTEL_LOGS_EXPORTER=otlp is also set — telemetry.NewTaskLogExporter answers
// nil otherwise, and this Orker logs that combination rather than silently
// exporting nothing.
const TaskLogExportVar = "ORK_ORKER_TASK_LOG_EXPORT"

// MaxPinsVar is orker.pins.max_concurrent: how many task pins this Orker hosts
// at once (docs/DEPLOY.md §1). Unset is orker.DefaultMaxPins, one, so a pool
// of Orkers that set nothing can run a document that pins. 0 hosts none and
// acquires none of the two pollers and two task queues EnableSessionWorker
// adds to the process (the SDK's session creation worker and its per-host
// session activity worker).
const MaxPinsVar = "ORK_ORKER_MAX_PINS"

// MaxConcurrentVar is orker.max_concurrent: how many tasks this Orker runs at
// once (docs/DEPLOY.md §1).
const MaxConcurrentVar = orker.MaxConcurrentVar

func loadConfig() config {
	binding, err := task.ResolvePoolBinding(env("ORK_ORKER_POOL", ""), env("ORK_ORKER_QUEUE", ""))
	taskLogExport, taskLogExportErr := envBool(TaskLogExportVar, false)
	heartbeatInterval, heartbeatErr := envHeartbeatInterval()
	maxPins, maxPinsErr := envMaxPins()
	metadataProbe, metadataProbeErr := orker.ParseMetadataProbeMode(os.Getenv(orker.MetadataProbeVar))
	maskSecrets, maskSecretsErr := envBool(orker.MaskSecretsVar, orker.DefaultMaskSecrets)
	refuseReadable, refuseReadableErr := envBool(orker.RefuseReadableEngineKeysVar, orker.DefaultRefuseReadableEngineKeys)
	refuseSecretValues, refuseErr := envBool(orker.RefuseSecretValuesVar, orker.DefaultRefuseSecretVals)
	maxConcurrent, maxConcurrentErr := envMaxConcurrent()
	storeWatch, storeWatchErr := envStoreWatch()
	storeScope, storeScopeErr := envStoreScope()
	identity, identityErr := orker.IdentityConfigFromEnv(os.Getenv)
	secretsDir, secretsDirErr := orker.SecretsDirFromEnv(os.Getenv)
	stopGrace, stopGraceErr := orker.ParseStopGrace(env(orker.StopGraceVar, ""))
	usageSource, usageSourceErr := orker.ParseUsageSource(env(orker.UsageSourceVar, ""))
	usageSampleInterval, usageSampleErr := orker.ParseUsageSampleInterval(env(orker.UsageSampleIntervalVar, ""))
	usageEngineCgroup, usageEngineCgroupErr := orker.ParseUsageEngineCgroup(env(orker.UsageEngineCgroupVar, ""))
	usageLogInterval, usageLogErr := orker.ParseUsageLogInterval(env(orker.UsageLogIntervalVar, ""))
	profiles, profilesErr := orker.ParseProfiles([]byte(os.Getenv(orker.ProfilesVar)))
	var releaseProbe, releaseProbeKey string
	if profilesErr == nil && len(profiles.List) > 0 && profiles.ProbeImage == "" {
		releaseProbe, releaseProbeKey, profilesErr = orker.DefaultProbeImage(version, commit, releaseKey)
	}
	providers, providersErr := provider.FromEnv(os.LookupEnv, types.All())
	if profilesErr != nil {
		profilesErr = fmt.Errorf("%s: orker.profiles (%s): %w", orker.ReasonProfileInvalid, orker.ProfilesVar, profilesErr)
	}
	c := config{
		imageLayoutRoot:    env("ORK_ORKER_IMAGE_LAYOUT", orker.DefaultImageLayoutRoot),
		registryAuthFile:   env(orker.RegistryAuthFileVar, ""),
		temporalAddress:    env("ORK_TEMPORAL_ADDRESS", client.DefaultHostPort),
		temporalNamespace:  env("ORK_TEMPORAL_NAMESPACE", task.DefaultNamespace),
		pool:               binding.Pool,
		queue:              binding.Queue,
		rawOverride:        binding.RawOverride,
		poolErr:            err,
		taskLogExport:      taskLogExport,
		telemetryErr:       taskLogExportErr,
		heartbeatInterval:  heartbeatInterval,
		heartbeatErr:       heartbeatErr,
		maxPins:            maxPins,
		maxPinsErr:         maxPinsErr,
		metadataProbe:      metadataProbe,
		metadataProbeErr:   metadataProbeErr,
		maskSecrets:        maskSecrets,
		refuseSecretValues: refuseSecretValues,
		maskErr:            errors.Join(maskSecretsErr, refuseErr, refuseReadableErr),
		keyFiles:           cfgfile.FileSettings(os.Getenv),

		refuseReadableEngineKeys: refuseReadable,
		maxConcurrent:            maxConcurrent,
		maxConcurrentErr:         maxConcurrentErr,
		storeWatch:               storeWatch,
		storeWatchErr:            storeWatchErr,
		storeScope:               storeScope,
		storeScopeErr:            storeScopeErr,
		stopGrace:                stopGrace,
		usageSource:              usageSource,
		usageSourceErr:           usageSourceErr,
		usageSampleInterval:      usageSampleInterval,
		usageSampleErr:           usageSampleErr,
		usageEngineCgroup:        usageEngineCgroup,
		usageEngineCgroupErr:     usageEngineCgroupErr,
		usageLogInterval:         usageLogInterval,
		usageLogErr:              usageLogErr,
		stopGraceErr:             stopGraceErr,
		profiles:                 profiles,
		profilesErr:              profilesErr,
		releaseProbe:             releaseProbe,
		releaseProbeKey:          releaseProbeKey,
		providers:                providers,
		providersErr:             providersErr,
		capacityCPU:              env(orker.CapacityCPUVar, ""),
		capacityMemory:           env(orker.CapacityMemoryVar, ""),
		deployment:               task.DeploymentFromEnv(),
		engine:                   orker.EngineSettingsFromEnv(os.Getenv),
		identity:                 identity,
		identityErr:              identityErr,
		secretsDir:               secretsDir,
		secretsDirErr:            secretsDirErr,
	}
	c.sourceHost, c.sourceHostErr = orker.SourceHostSettingsFromEnv(os.Getenv, c.engine.URL)
	// The default of two instances is taken only where one fits beside the
	// per-task cap in a declared capacity; otherwise the Orker hosts none and
	// says why, rather than refusing a boot it never asked to host for.
	c.sourceHost = c.sourceHost.FitDefault(orker.SecurityPolicyFromEnv(), c.capacityCPU, c.capacityMemory)
	return c
}

// envMaxPins reads ORK_ORKER_MAX_PINS.
//
// Unset is the documented default, orker.DefaultMaxPins. A value
// this process cannot read, or a negative one, comes back as an error for run()
// to refuse boot with, by the same rule envHeartbeatInterval applies: an
// operator who wrote `two` or `-1` believing they had opted a pool into pins
// must not get a silent 0, because every pinned submit to that pool would then
// be refused with a message about no pin host existing — the one error that
// would not name the cause.
func envMaxPins() (int32, error) {
	raw := env(MaxPinsVar, "")
	if raw == "" {
		return orker.DefaultMaxPins, nil
	}
	parsed, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf(
			"%s=%q is not a whole number of pins (want e.g. 0, 1, 4)", MaxPinsVar, raw)
	}
	if parsed < 0 {
		return 0, fmt.Errorf(
			"%s=%q must be zero or more; 0 hosts no pins", MaxPinsVar, raw)
	}
	return int32(parsed), nil
}

// envMaxConcurrent reads ORK_ORKER_MAX_CONCURRENT.
//
// Unset is orker.DefaultMaxConcurrent. A value this process cannot read, or
// one below 1, comes back as an error for run() to refuse boot with: a ceiling
// of zero would be an Orker that polls for nothing, and a typo silently read as
// the default would leave an operator who sized a host believing it was capped.
func envMaxConcurrent() (int32, error) {
	raw := env(MaxConcurrentVar, "")
	if raw == "" {
		return orker.DefaultMaxConcurrent, nil
	}
	parsed, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || parsed < 1 {
		return orker.DefaultMaxConcurrent, fmt.Errorf(
			"%s=%q must be a whole number of tasks, 1 or more (default %d)",
			MaxConcurrentVar, raw, orker.DefaultMaxConcurrent)
	}
	return int32(parsed), nil
}

// envStoreScope reads orker.store_scope_recheck; unset is its default, and a
// value that is no duration or out of range is refused at boot.
func envStoreScope() (orker.ScopeWatchConfig, error) {
	cfg := orker.DefaultScopeWatchConfig()
	if raw := env(orker.StoreScopeRecheckVar, ""); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return cfg, fmt.Errorf("%s=%q is not a duration (want e.g. 1h, 30m)", orker.StoreScopeRecheckVar, raw)
		}
		cfg.Recheck = parsed
	}
	return cfg, cfg.Validate()
}

// envStoreWatch reads orker.store_check. Unset is the default for each. A value
// this process cannot read, or one the watch could not honor, comes back as an
// error for run() to refuse boot with: a typo silently read as the default
// would leave an operator who turned the check off with an Orker that can still
// cordon itself.
func envStoreWatch() (orker.StoreWatchConfig, error) {
	cfg := orker.DefaultStoreWatchConfig()
	enabled, err := envBool(orker.StoreCheckEnabledVar, cfg.Enabled)
	if err != nil {
		return cfg, err
	}
	cfg.Enabled = enabled
	for _, setting := range []struct {
		name string
		into *time.Duration
	}{
		{orker.StoreCheckIntervalVar, &cfg.Interval},
		{orker.StoreCheckTimeoutVar, &cfg.Timeout},
	} {
		raw := env(setting.name, "")
		if raw == "" {
			continue
		}
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return cfg, fmt.Errorf("%s=%q is not a duration (want e.g. 15s, 1m)", setting.name, raw)
		}
		*setting.into = parsed
	}
	for _, setting := range []struct {
		name string
		into *int
	}{
		{orker.StoreCheckFailuresVar, &cfg.FailureThreshold},
		{orker.StoreCheckRecoveriesVar, &cfg.RecoveryThreshold},
	} {
		raw := env(setting.name, "")
		if raw == "" {
			continue
		}
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			return cfg, fmt.Errorf("%s=%q must be a whole number of checks, 1 or more", setting.name, raw)
		}
		*setting.into = parsed
	}
	return cfg, cfg.Validate()
}

// envHeartbeatInterval reads ORK_ORKER_HEARTBEAT_INTERVAL.
//
// Unset is the documented default. A value this process cannot read, or one
// outside the bounds the heartbeat contract can honor, comes back as an error
// for run() to refuse boot with: an operator who wrote `500ms` believing they
// had bought a half-second cancellation must not get a silently clamped 5 s
// instead, and one who wrote `1h` must not get an Orker Temporal declares dead
// on every task.
func envHeartbeatInterval() (time.Duration, error) {
	raw := env(orker.HeartbeatIntervalVar, "")
	if raw == "" {
		return orker.DefaultHeartbeatInterval, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return orker.DefaultHeartbeatInterval, fmt.Errorf(
			"%s=%q is not a duration (want e.g. 5s, 2s, 1500ms)", orker.HeartbeatIntervalVar, raw)
	}
	// A written-out zero is not "unset": orker.ValidateHeartbeatInterval reads
	// zero as "the caller filled in no field", which is the right answer for a
	// Go struct and the wrong one for a variable somebody typed.
	if parsed <= 0 {
		return orker.DefaultHeartbeatInterval, fmt.Errorf(
			"%s=%q must be a positive duration between %s and %s",
			orker.HeartbeatIntervalVar, raw, orker.MinHeartbeatInterval, orker.MaxHeartbeatInterval)
	}
	if err := orker.ValidateHeartbeatInterval(parsed); err != nil {
		return orker.DefaultHeartbeatInterval, err
	}
	return parsed, nil
}

// tick is the heartbeat interval this Orker runs at, normalized. A zero field
// — a config nobody filled in — is the documented default, so the two places
// that must carry the SAME number (the worker's throttle cap and the
// dispatcher's loop) can never disagree about what "unset" means.
func (c config) tick() time.Duration {
	if c.heartbeatInterval <= 0 {
		return orker.DefaultHeartbeatInterval
	}
	return c.heartbeatInterval
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

// envBool reads a boolean switch. An unset variable is fallback with no
// error; a set-but-unparsable one is fallback WITH an error naming the
// variable, for the caller to refuse boot with rather than silently treat as
// off.
func envBool(key string, fallback bool) (bool, error) {
	raw := env(key, "")
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q must be true or false", key, raw)
	}
	return parsed, nil
}

// applyConfigFile is main()'s entire configuration-file mechanism, which
// configure runs (docs/DEPLOY.md §1); see cmd/ork's function of the same
// name for the full rationale (shared design, one package each side of it
// can Setenv/LookupEnv through fakes in a test rather than the real process
// environment).
func applyConfigFile(
	args []string, binary cfgfile.Binary,
	lookup func(string) (string, bool), setenv func(string, string) error,
) (doc *cfgfile.Document, path string, check bool, set []string, err error) {
	var parsed cfgfile.Args
	parsed, err = cfgfile.ParseArgs(args, lookup)
	path, check = parsed.Path, parsed.Check
	if err != nil {
		return nil, "", check, nil, err
	}
	if path == "" {
		if check {
			return nil, "", true, nil, fmt.Errorf("--check requires --config or %s", cfgfile.ConfigFileVar)
		}
		return nil, "", false, nil, nil
	}
	doc, err = cfgfile.Load(path, binary)
	if err != nil {
		return nil, path, check, nil, err
	}
	if check {
		return doc, path, true, nil, nil
	}
	set, err = doc.Apply(lookup, setenv)
	if err != nil {
		return doc, path, false, nil, err
	}
	return doc, path, false, set, nil
}

// hardenErr is what main's procguard.Harden returned, for start to log once
// a logger exists.
var hardenErr error

func main() {
	// Undumpable first, before the configuration file, which may name secret
	// files, is read (internal/procguard).
	hardenErr = procguard.Harden()
	os.Exit(start(os.Args[1:], os.LookupEnv, os.Setenv, os.Stdout, os.Stderr, run))
}

// start is main's whole body, with what main hands it: the arguments made into
// a configuration (configure), then telemetry and the process logger, then
// serve — run, from main — given all three. It returns the status the process
// exits with. A test hands it a serve of its own, so what it is served is what
// a real boot of the same arguments serves.
func start(
	args []string,
	lookup func(string) (string, bool),
	setenv func(string, string) error,
	stdout, stderr io.Writer,
	serve func(*slog.Logger, telemetry.Config, *telemetry.Sinks, config) error,
) int {
	// `orker probe` runs inside a probe container (design §2.1), which holds
	// none of the Orker's configuration, credentials or environment: it reads
	// none of them and serves nothing.
	if len(args) > 0 && args[0] == "probe" {
		return orker.Probe(args[1:], stdout, stderr)
	}
	cfg, cfgPath, cfgSet, exit, stop := configure(args, lookup, setenv, stdout, stderr)
	if stop {
		return exit
	}
	// Telemetry configuration is resolved before the process logger exists,
	// for the same reason as cmd/ork: the logger's own encoding is itself a
	// telemetry setting, so building it first would mean rebuilding it the
	// moment ORK_LOG_FORMAT or ORK_LOG_LEVEL turned out to say otherwise.
	tcfg, sinks, err := telemetry.Boot(telemetry.ServiceOrker, append(
		telemetry.ResourceAttrs(version, cfg.deployment.Name, cfg.deployment.BuildID, cfg.temporalNamespace),
		attribute.String(telemetry.AttrPool, cfg.pool),
		attribute.String(telemetry.AttrOrkerID, orker.ProcessOrkerID()))...)
	if err != nil {
		fallback := slog.New(slog.NewTextHandler(stderr, nil))
		fallback.Error("orker stopped", "error", err)
		return 1
	}
	logger := telemetry.NewLogger(tcfg, sinks.Default(), stderr)
	// Attached as soon as the logger exists, so a task naming a sink
	// ORK_TELEMETRY_SINKS never declared logs a Warn from the very first
	// call, rather than only from whichever caller happens to attach one.
	sinks.WithLogger(logger)
	// ork.store.requests, .request.duration and .bytes: every call this
	// process makes to the bucket, on the default sink when it exports metrics.
	telemetry.ObserveStoreRequests(sinks.Default(), logger)
	// Logged only when a file was actually given, so a zero-config boot's
	// log is unchanged from before this package existed.
	if cfgPath != "" {
		logger.Info("configuration file applied", "path", cfgPath, "applied", len(cfgSet))
	}
	getenv := func(k string) string { v, _ := lookup(k); return v }
	if err := procguard.Settle(getenv, logger, hardenErr); err != nil {
		logger.Error("orker stopped", "error", err)
		return 1
	}
	if err := serve(logger, tcfg, sinks, cfg); err != nil {
		logger.Error("orker stopped", "error", err)
		return 1
	}
	return 0
}

// workerOptions mirror the engine's expectation: an Orker is activity-only, so
// it never competes for workflow tasks on the shared queue.
//
// The deployment identity is the load-bearing half. Temporal sends a PINNED
// workflow's activities to the workflow's own Deployment Version, EXCEPT when
// no worker of that version polls the activity's task queue — then they go to
// the current version of that queue instead. So an Orker that does not carry
// the engine's exact (ORK_DEPLOYMENT_NAME, ORK_BUILD_ID) is invisible to a
// pinned run's routing, and a rollout would move an in-flight run's tasks onto
// a newer Orker build. `ork` and `orker` ship as one version: docs/DEPLOY.md.
//
// MaxHeartbeatThrottleInterval is left to the SDK, on purpose. The Orker's own
// loop sends a task's heartbeats (internal/orker, heartbeat.go), so the only
// heartbeat that takes the SDK's route is a pin's session. For that one the
// window is the RPC's deadline, and a deadline outlasted ends the session for
// good (session.go in go.temporal.io/sdk): left alone it is 0.8 × 30 s, so a pin
// rides out 24 s of silence from the frontend, where a cap at the tick would
// have it rides out 5.
// EnableSessionWorker is what makes this Orker a pin host, and it is what
// ORK_ORKER_MAX_PINS=0 turns off. With it set the SDK starts two more pollers
// beside the ordinary activity worker — a creation worker on
// <queue>__internal_session_creation and a session activity worker on
// <uuid>@<hostname> — and the second of those queue names is why no pin can
// survive a restart: the uuid is minted fresh per worker start. With it unset
// the SDK builds no session worker at all, so an Orker told 0 acquires no
// poller and no queue for pins.
func workerOptions(cfg config) worker.Options {
	return cfg.deployment.Apply(worker.Options{
		DisableRegistrationAliasing: true,
		DisableWorkflowWorker:       true,
		// Explicit, so a namespace's poller autoscaling cannot enrol this
		// worker and its session worker (orker.TaskPollers).
		MaxConcurrentActivityTaskPollers: orker.TaskPollers,

		EnableSessionWorker:               cfg.maxPins > 0,
		MaxConcurrentSessionExecutionSize: int(cfg.maxPins),
	})
}

// taskWorkerOptions is workerOptions plus the three things only a booted
// Orker knows:
//
//   - Identity is the orker id, so the poller identity Temporal records for
//     every worker of this process — and therefore the presence channel's
//     poller list — is a list of Orker ids;
//   - Tuner is the cordon's: the SDK's default sizes, except the activity
//     slot supplier, which is orker.max_concurrent and refuses to reserve
//     while cordoned;
//   - Interceptors carries the cordon interceptor, which counts running tasks
//     and open pins and refuses a new pin while cordoned.
//
// checkTunerCompatible runs first, so a future edit that sets a size the SDK
// refuses beside a Tuner is a named refusal and not a panic in worker.New.
func taskWorkerOptions(cfg config, activities *orker.Activities) (worker.Options, error) {
	options := workerOptions(cfg)
	if err := checkTunerCompatible(options); err != nil {
		return worker.Options{}, err
	}
	tuner, err := activities.WorkerTuner()
	if err != nil {
		return worker.Options{}, fmt.Errorf("build the cordon's worker tuner: %w", err)
	}
	options.Identity = activities.Dispatcher().OrkerID
	options.Tuner = tuner
	options.Interceptors = []interceptor.WorkerInterceptor{activities.WorkerInterceptor()}
	return options, nil
}

// checkTunerCompatible refuses the options worker.New would PANIC on beside a
// Tuner (go.temporal.io/sdk internal_worker.go setWorkerOptionsDefaults,
// v1.50.0). MaxConcurrentSessionExecutionSize is not in that set and stays.
func checkTunerCompatible(opts worker.Options) error {
	for _, field := range []struct {
		name string
		set  bool
	}{
		{"MaxConcurrentWorkflowTaskExecutionSize", opts.MaxConcurrentWorkflowTaskExecutionSize != 0},
		{"MaxConcurrentActivityExecutionSize", opts.MaxConcurrentActivityExecutionSize != 0},
		{"MaxConcurrentLocalActivityExecutionSize", opts.MaxConcurrentLocalActivityExecutionSize != 0},
		{"MaxConcurrentNexusTaskExecutionSize", opts.MaxConcurrentNexusTaskExecutionSize != 0},
	} {
		if field.set {
			return fmt.Errorf("ORKER_WORKER_OPTIONS_INVALID: workerOptions sets %s, which the SDK refuses "+
				"beside a Tuner; the cordon's slot supplier IS the Tuner", field.name)
		}
	}
	return nil
}

// temporalSecurity reads the connection's TLS and API key settings, checks
// them as boot does and builds what the client dials with
// (internal/temporalconn): the zero Security, plaintext, when none is set.
// With TLS on it watches the files for the process's life, so a rotation or
// an approaching end is seen on a connection that stays up.
func temporalSecurity(ctx context.Context, address string, sinks *telemetry.Sinks, logger *slog.Logger) (temporalconn.Security, error) {
	settings, err := temporalconn.SettingsFromEnv(os.Getenv)
	if err != nil {
		return temporalconn.Security{}, err
	}
	metrics, err := telemetry.NewTLSMetrics(sinks.Default(), logger)
	if err != nil {
		return temporalconn.Security{}, err
	}
	sec, err := temporalconn.New(settings, address, temporalconn.Options{Logger: logger, Observer: metrics})
	if err != nil {
		return temporalconn.Security{}, err
	}
	if sec.Enabled() {
		go sec.Watch(ctx)
	}
	logger.Info("temporal connection", "tls", sec.Enabled(),
		"client_certificate", settings.CertFile != "", "api_key", settings.APIKeyFile != "")
	return sec, nil
}

// orkerDataConverter is the SDK default under payload encryption's
// converter, which holds no key in this release: every payload that is not
// sealed passes through untouched, so the Orker stays as strict as the SDK
// default on what it is sent. orkerFailureConverter writes a failure's
// details with it, as the SDK default does.
var (
	orkerDataConverter    = payloadcrypt.NewConverter(converter.GetDefaultDataConverter(), nil)
	orkerFailureConverter = payloadcrypt.NewFailureConverter(orkerDataConverter, false)
)

// connectTemporal dials the cluster with the options this process runs on:
// the telemetry package's (telemetry.ClientOptions is the one way a client's
// options are built, TestClientOptions_IsHowOrkAndOrkerDialTemporal). Its
// identity is the Orker id, as its workers' are (taskWorkerOptions), so what
// the client sends itself, a task's heartbeats above all (heartbeat.go), names
// this Orker in the cluster's records rather than the SDK's pid@host. An Orker
// id holds no whitespace (task.ValidOrkerID), so it advertises no engine
// capability.
//
// reports, when set, is the Orker's report interceptor
// (orker.Activities.ReportInterceptor): it tells a stopping Orker when the
// cluster has the results its attempts returned, so it does not exit with
// one unsent.
//
// dialing, when set, is told the options just before the dial: a test's way
// to see exactly what this process dials with, without a cluster to dial. It
// is nil in production.
func connectTemporal(ctx context.Context, cfg config, orkerID string, sinks *telemetry.Sinks, logger *slog.Logger,
	reports grpc.UnaryClientInterceptor, dialing func(client.Options),
) (client.Client, error) {
	sec, err := temporalSecurity(ctx, cfg.temporalAddress, sinks, logger)
	if err != nil {
		return nil, err
	}
	temporalOptions, err := telemetry.ClientOptions(cfg.temporalAddress, cfg.temporalNamespace, sinks.Default(), logger, sec)
	if err != nil {
		return nil, err
	}
	temporalOptions.Identity = orkerID
	temporalOptions.DataConverter = orkerDataConverter
	temporalOptions.FailureConverter = orkerFailureConverter
	if reports != nil {
		temporalOptions.ConnectionOptions.DialOptions = append(temporalOptions.ConnectionOptions.DialOptions,
			grpc.WithChainUnaryInterceptor(reports))
	}
	if dialing != nil {
		dialing(temporalOptions)
	}
	return client.DialContext(ctx, temporalOptions)
}

// checkStoreCredentials stops the boot on object-store credentials this Orker
// could never sign with, rather than a task failing on them later. Half a key
// is refused whatever the backend. Only an S3 backend needs a credential at all,
// so only it asks the default credential chain. Only the credential's source is
// logged, never the credential.
func checkStoreCredentials(ctx context.Context, store artifacts.Config, logger *slog.Logger) error {
	if err := store.CheckS3Keys(); err != nil {
		return err
	}
	if store.Backend != artifacts.BackendS3 {
		return nil
	}
	source, err := artifacts.ResolveS3Credentials(ctx, store)
	if err != nil {
		return err
	}
	logger.Info("object store credentials resolved", "source", source)
	return nil
}

func run(logger *slog.Logger, tcfg telemetry.Config, sinks *telemetry.Sinks, cfg config) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// The admin listener opens before the Temporal dial, so /healthz answers
	// during boot rather than only once the task worker is polling. It is
	// wired to the default sink only, like every other process-level signal.
	adminAddr, stopAdmin, err := telemetry.StartAdmin(tcfg, sinks.Default(), logger)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), telemetry.ShutdownTimeout)
		defer cancel()
		if err := stopAdmin(shutdownCtx); err != nil {
			logger.Warn("admin listener shutdown", "error", err)
		}
	}()
	// Registered here, before the taskWorker.Stop defer below, so it runs
	// AFTER it: defers are LIFO, and every sink must keep flushing while the
	// worker still holds in-flight spans, metrics and task log records, not
	// before.
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), telemetry.ShutdownTimeout)
		defer cancel()
		if err := sinks.Shutdown(shutdownCtx); err != nil {
			logger.Warn("telemetry shutdown", "error", err)
		}
	}()
	telemetry.LogBoot(logger, tcfg, sinks, adminAddr)

	// Fail on a deployment identity the cluster would reject later, while the
	// error can still name the variable that caused it.
	if err := cfg.deployment.Validate(); err != nil {
		return err
	}
	// Fail on a pool and a raw channel that disagree, before this Orker starts
	// polling somewhere the engine does not dispatch to.
	if cfg.poolErr != nil {
		return cfg.poolErr
	}
	// Fail on a malformed ORK_ORKER_TASK_LOG_EXPORT for the same reason: a
	// value this process cannot read is a configuration error, not a quiet
	// "task logs are not exported".
	if cfg.telemetryErr != nil {
		return cfg.telemetryErr
	}
	// Same rule again for the heartbeat tick. It is refused rather than
	// clamped because both the cancellation latency and the frontend-outage
	// tolerance an operator is choosing depend on it, and a silently corrected
	// value would make the boot log below disagree with what they asked for.
	if cfg.heartbeatErr != nil {
		return cfg.heartbeatErr
	}
	// And for the source host's settings: a source host without an engine
	// to call, or a setting this process cannot read, is refused naming it.
	if cfg.sourceHostErr != nil {
		return cfg.sourceHostErr
	}
	cfg.sourceHost.LogAllowances(logger)
	// And once more for the pin cap. An operator who asked for pins and got a
	// silently-zero cap would have an Orker that refuses every pinned submit to
	// its pool with a message about no pin host existing, which names the
	// symptom and not the typo.
	if cfg.maxPinsErr != nil {
		return cfg.maxPinsErr
	}
	if cfg.metadataProbeErr != nil {
		return cfg.metadataProbeErr
	}
	if cfg.maskErr != nil {
		return cfg.maskErr
	}
	// And for the task ceiling.
	if cfg.maxConcurrentErr != nil {
		return cfg.maxConcurrentErr
	}
	if cfg.profilesErr != nil {
		return cfg.profilesErr
	}
	if cfg.providersErr != nil {
		return cfg.providersErr
	}
	if cfg.stopGraceErr != nil {
		return cfg.stopGraceErr
	}
	if cfg.usageSourceErr != nil {
		return cfg.usageSourceErr
	}
	if cfg.usageSampleErr != nil {
		return cfg.usageSampleErr
	}
	if cfg.usageEngineCgroupErr != nil {
		return cfg.usageEngineCgroupErr
	}
	if cfg.usageLogErr != nil {
		return cfg.usageLogErr
	}
	if err := checkEngineKeyFiles(cfg.keyFiles, cfg.refuseReadableEngineKeys, logger); err != nil {
		return err
	}

	// And for the store check, and the storage scope check.
	if cfg.storeWatchErr != nil {
		return cfg.storeWatchErr
	}
	if cfg.identityErr != nil {
		return cfg.identityErr
	}
	if cfg.secretsDirErr != nil {
		return cfg.secretsDirErr
	}
	if cfg.storeScopeErr != nil {
		return cfg.storeScopeErr
	}

	cfg.engine.Pool = cfg.pool // the boot check refuses a pool the engine refuses this Orker
	credentialOrker, err := checkEngineCredential(ctx, cfg.engine, logger)
	if err != nil {
		return err
	}
	if err := checkStoreCredentials(ctx, artifacts.ConfigFromEnv(), logger); err != nil {
		return err
	}
	store, err := artifacts.NewFromEnv()
	if err != nil {
		return err
	}
	commitStore, err := artifacts.NewCommitStoreFromEnv(ctx)
	if err != nil {
		return err
	}
	// Prove the backend's conditional create with simultaneous writers before
	// accepting activity work; "S3-compatible" alone does not promise this.
	if err := artifacts.ProbeCommitStore(ctx, commitStore); err != nil {
		return commitProbeRefusal(err)
	}
	refPredictor, ok := store.(artifacts.RefPredictor)
	if !ok {
		return fmt.Errorf("artifact backend %T cannot predict content-addressed references", store)
	}

	// The live log sink's destination. It is the SAME backend the artifacts go
	// to, so an engine replica reading a task's log reads the bucket this
	// process wrote it into — no side channel between the two, and therefore
	// no run whose logs only one replica can serve.
	logStore, err := artifacts.NewLogStoreFromEnv()
	if err != nil {
		return err
	}
	logOptions := orker.LogOptionsFromEnv()

	// The per-attempt records, in the SAME backend as everything else — one
	// ORK_ARTIFACT_BACKEND, no setting of its own. An engine replica reading a
	// task's retry history reads the bucket this process wrote it into.
	attemptStore, err := artifacts.NewAttemptStoreFromEnv()
	if err != nil {
		return err
	}
	// Cached tasks' memos, in the same backend again: a memo one Orker wrote
	// is one any Orker of the deployment can read (docs/DSL.md "Caching").
	memoStore, err := artifacts.NewMemoStoreFromEnv()
	if err != nil {
		return err
	}

	opts := orkerOptions(cfg, tcfg, sinks, logStore, logOptions, attemptStore, commitStore, refPredictor, logger)
	// The engine's records of awaited and composed tasks, which this Orker
	// only reads.
	if opts.Records, err = artifacts.NewRecordStore(ctx, artifacts.ConfigFromEnv()); err != nil {
		return err
	}
	// The line indexes of fan-outs over an artifact's lines: written beside
	// the fan-out's commit, under the same prefix, by IndexEachLines.
	eachIndexes, err := artifacts.NewEachIndexStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return err
	}
	opts.EachIndexes = eachIndexes
	if opts.SourceQueue, err = sourceQueue(cfg); err != nil {
		return err
	}
	// Each run tree's run-context object, which a task's task.json is
	// filled from: written at submit by an engine, and read by key alone.
	runContexts, err := artifacts.NewRunContextStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return err
	}
	opts.RunContexts = runContexts
	opts.Memos = memoStore
	// The namespaces this Orker serves. It is read after the commit store's
	// probe, which writes a probe key no namespace owns, and scopes every
	// commit and memo read or write from here on.
	if opts.Namespaces, opts.CommitRoot, err = servedNamespaces(logger); err != nil {
		return err
	}
	logger.Info("task log export ready", "enabled", opts.TaskLogs != nil)

	// One dispatcher runs every activity. There is no registry and no name
	// lookup: an activity is an OCI image (§6.1). Built before the dial, which
	// names the Orker id it resolves.
	activities := orker.NewActivitiesWithOptions(store, opts)
	activities.WarnSourceHostBlind(logger)
	if err := checkCredentialOrker(activities.Dispatcher().OrkerID, credentialOrker, cfg.engine.Configured(), logger); err != nil {
		return err
	}

	manageNamespace, err := task.ManageNamespaceFromEnv(os.Getenv)
	if err != nil {
		return err
	}
	temporalClient, err := connectTemporal(ctx, cfg, activities.Dispatcher().OrkerID, sinks, logger,
		activities.ReportInterceptor(), nil)
	if err != nil {
		return err
	}
	defer temporalClient.Close()
	// An Orker registers nothing on a cluster OrkStack does not administer,
	// so its credential needs no right to (docs/DEPLOY.md, "A narrower
	// credential for Orkers").
	if manageNamespace {
		err = task.EnsureNamespace(ctx, temporalClient, cfg.temporalNamespace)
	} else {
		err = task.CheckNamespace(ctx, temporalClient, cfg.temporalNamespace)
	}
	if err != nil {
		return err
	}
	logger.Info("connected to temporal",
		"address", cfg.temporalAddress, "namespace", cfg.temporalNamespace)
	// Refusing to start is the only honest response to an unbindable
	// workspace root or an orphaned container this Orker cannot account for:
	// starting anyway would fail every task later with an error naming the
	// container rather than the cause (§3.1, §5.5).
	// What a task's grants log in to (docs/PROVIDERS.md), before boot: an
	// Orker that declares a provider image hosts services, which its boot
	// prepares (docs/PROVIDER_CONTRACT.md).
	activities.Dispatcher().SetProviders(cfg.providers, cfg.identity.ProviderMaxConcurrent, cfg.identity.ProviderCallTimeout)
	if err := activities.Boot(ctx); err != nil {
		return fmt.Errorf("orker boot checks failed: %w", err)
	}
	if err := activities.BindImageProviders(cfg.deployment.Name); err != nil {
		return fmt.Errorf("orker boot checks failed: %w", err)
	}
	// The pin lease sweep: the backstop for a pin directory whose run was
	// terminated from outside, where Temporal frees the session and no OrkStack
	// code ever runs (§6.4). It ticks on ctx — the process's own signal context
	// — so it stops at shutdown rather than outliving run(), and it never
	// blocks this function's return.
	//
	// Started unconditionally, not only for a pin host. See
	// orker.Activities.SweepPinLeases for why: it is one ReadDir a minute, the
	// boot reap above is unconditional for the same reason, and gating it would
	// leave the one case nothing else collects — a pinned input that reached a
	// non-pin-hosting Orker's ordinary queue — with no collector at all.
	go activities.SweepPinLeases(ctx)
	// The store watch: while object storage does not answer this Orker it holds
	// its own cordon, so tasks wait for it without using an attempt. It ticks on
	// the same signal context, and it is one goroutine and one small request
	// pair per tick (docs/DEPLOY.md "When object storage goes away").
	// A pool that runs two releases is counted where an Orker meets the
	// earlier one's attempt records (docs/DEPLOY.md, "Upgrading a pool's
	// Orkers").
	if tcfg.MetricsEnabled() {
		if metrics, err := telemetry.NewAttemptRecordMetrics(sinks.Default(), activities.Dispatcher().OrkerID); err != nil {
			logger.Warn("telemetry: the Orker's attempt record metric could not be built; it is not exported", "error", err)
		} else {
			activities.Dispatcher().AttemptRecords = metrics
		}
		// Each typed interruption emitted or declined
		// (ork.orker.interruption_emission).
		if metrics, err := telemetry.NewInterruptionMetrics(sinks.Default(), activities.Dispatcher().OrkerID); err != nil {
			logger.Warn("telemetry: the Orker's interruption metric could not be built; it is not exported", "error", err)
		} else {
			activities.Dispatcher().Interruptions = metrics
		}
		// What the attempts of runs that hold an identity meet
		// (ork.identity.*, ork.result.*).
		if metrics, err := telemetry.NewOrkerIdentityMetrics(sinks.Default(), activities.Dispatcher().OrkerID); err != nil {
			logger.Warn("telemetry: the Orker's identity metrics could not be built; they are not exported", "error", err)
		} else {
			activities.Dispatcher().Identities = metrics
		}
		if metrics, err := telemetry.NewStopWatchMetrics(sinks.Default(), activities.Dispatcher().OrkerID); err != nil {
			logger.Warn("telemetry: the Orker's stop-watch failure metric could not be built; it is not exported", "error", err)
		} else {
			activities.Dispatcher().StopWatchFailures = metrics.StopWatchFailure
		}
	}
	if cfg.storeWatch.Enabled {
		check := func(ctx context.Context) error { return artifacts.CheckCommitStore(ctx, commitStore) }
		go activities.NewStoreWatch(check, cfg.storeWatch, storeOutageObserver(tcfg, sinks, activities, logger)).Run(ctx)
	}
	// The storage scope check: its first round runs now, beside the first
	// polls, and its verdict decides nothing this Orker does (docs/DEPLOY.md,
	// "An Orker's own storage credential").
	orkerID := activities.Dispatcher().OrkerID
	scopeCheck := func(ctx context.Context) artifacts.ScopeRound {
		return artifacts.CheckStoreScopeOf(ctx, commitStore, orkerID)
	}
	go activities.WatchStoreScope(scopeCheck, cfg.storeScope).Run(ctx)
	// The task identity self-check: with an engine configured, this Orker
	// serves task identity only while the engine says it may, at its pool,
	// and its storage credential is scoped (docs/TASK_IDENTITY.md, "Which
	// Orkers serve it"). With none it serves none.
	if cfg.engine.Configured() {
		engine, err := orker.NewEngineClient(cfg.engine)
		if err != nil {
			return err
		}
		defer engine.Close()
		support := orker.NewIdentitySupport(engine, orkerID, cfg.pool, activities.StoreScopeNow, logger, nil)
		support.SetMaxClockSkew(cfg.identity.MaxClockSkew)
		go activities.WatchIdentitySupport(support).Run(ctx)
		// The mint every attempt asks, at most max_concurrent at once.
		activities.Dispatcher().SetIdentityMint(orker.NewIdentityMinter(engine, cfg.identity.MaxConcurrent))
		activities.Dispatcher().SetResultCommit(orker.NewResultCommitter(engine))
		// The key of an encrypted run whose task this Orker holds, asked of
		// the engine (docs/PAYLOAD_ENCRYPTION.md, "How an Orker gets a run's
		// key"). An Orker with an engine says it can run such a task.
		activities.WithTaskKeys(orker.NewEngineTaskKeys(engine))
		// What its instances of event sources converse with the engine through
		// and leave in the store (docs/EVENT_SOURCES.md).
		if cfg.sourceHost.HostsSources() {
			hosting, done, err := sourceHosting(ctx, cfg, engine, logStore, attemptStore)
			if err != nil {
				return err
			}
			defer done()
			// What its instances measure (docs/DEPLOY.md, "Event-source metrics"):
			// each namespace's records go to its own sink, the twins to the
			// default one. With no sink exporting metrics nothing is measured; with
			// only a named one, only the namespaces that select it are.
			if sinks.AnyMetrics() {
				hosting.Observer = telemetry.NewSourceObserver(sinks, logger)
			}
			hosting.InstanceLog = func(sel *orkstackv1.TelemetrySelection) *slog.Logger {
				return namespaceInstanceLogger(tcfg, sinks, sel, os.Stderr)
			}
			activities.SetHosting(hosting)
			go activities.RunHostPermissionCheck(ctx, engine)
		}
	}
	// The reach probe of an Orker that hosts services: until it has answered
	// clean the Orker reports itself unfit, and it asks again every hour at an
	// offset of its own (docs/DEPLOY.md, "Source hosts"). It asks the engine, set
	// above, what its image is held to.
	// Shutdown waits for it, so its canaries, which listen for ever, are
	// removed before the process exits.
	waitReachProbes := activities.StartReachProbes(ctx, adminAddr, cfg.temporalAddress)
	// Every way out of run waits for it too, a worker that failed to start
	// included: stop ends the probe's context first, and a second wait after
	// the one below returns at once.
	defer func() {
		stop()
		if !waitReachProbes(orker.ReachProbeStopBound) {
			logger.Warn("the reach probe did not finish removing its containers; the next boot reaps them", "waited", orker.ReachProbeStopBound)
		}
	}()
	// The periodic profile audit: every audit_interval, each device of an
	// audited profile again; a difference is drift (docs/DEPLOY.md,
	// "Running a device Orker"). With no profile it returns at once.
	go activities.RunProfileAudit(ctx)
	// The load gauges (ork.orker.running_tasks, open_pins, max_concurrent,
	// cordoned): a process-level signal, so the default sink's, and only when
	// metrics are exported at all.
	if tcfg.MetricsEnabled() {
		telemetry.WatchOrkerLoad(sinks.Default(), activities.Dispatcher().OrkerID, cfg.pool, activities.Load, logger)
		telemetry.WatchOrkerPresence(sinks.Default(), activities.Dispatcher().OrkerID, cfg.pool, cfg.taskLogExport, logger)
	}
	taskOptions, err := taskWorkerOptions(cfg, activities)
	if err != nil {
		return err
	}
	taskWorker := worker.New(temporalClient, cfg.queue, taskOptions)
	activities.RegisterTaskActivities(taskWorker)

	// The source worker, of an Orker that hosts event sources: it polls the
	// pool's source channel and runs its instances.
	stopSources := func() {}
	var sourceWorker worker.Worker
	if opts.SourceQueue != "" {
		options, err := activities.SourceWorkerOptions(cfg.deployment.Apply(worker.Options{}))
		if err != nil {
			return fmt.Errorf("build the source worker's options: %w", err)
		}
		sourceWorker = worker.New(temporalClient, opts.SourceQueue, options)
		activities.RegisterSourceActivities(sourceWorker)
	}
	// The control and presence workers are built before anything starts, so a
	// refusal leaves nothing polling.
	controlWorker, presenceWorker, err := orker.NewChannelWorkers(temporalClient, activities)
	if err != nil {
		return err
	}
	if err := taskWorker.Start(); err != nil {
		return err
	}
	// Started after the task worker; stopped AFTER it too, in one defer, so the
	// control channel keeps answering DescribeOrker (and the presence channel
	// keeps this Orker in the inventory) while the task worker stops and
	// drains its in-flight work on SIGTERM.
	// stopTasks stops the task worker once, from the stop sequence below or
	// from this defer, whichever comes first.
	stopTasks := sync.OnceFunc(taskWorker.Stop)
	// endGrace is closed by a second stop signal, once.
	endGrace := make(chan struct{})
	closeEndGrace := sync.OnceFunc(func() { close(endGrace) })
	var controlStarted, presenceStarted bool
	defer func() {
		// Stop cancels every running task and returns at once; the tasks then
		// stop on their own goroutines, and the process must outlive them.
		stopSources()
		stopTasks()
		awaitStoppedTasks(logger, activities)
		awaitOwedReports(logger, activities)
		if controlStarted {
			controlWorker.Stop()
		}
		if presenceStarted {
			presenceWorker.Stop()
		}
	}()
	// The source worker asks for event-source instances only once a reach probe
	// has let this Orker host services (docs/DEPLOY.md, "Source hosts"): until
	// then an instance waits for a host that may, instead of being handed back
	// to this one once a second. A worker that cannot start then stops the Orker.
	var sourceGate *orker.SourceWorkerGate
	if sourceWorker != nil {
		sourceGate = orker.NewSourceWorkerGate(sourceWorker)
		stopSources = sourceGate.Stop
		logger.Info("taking no event-source instance until a reach probe lets this Orker host services")
		go func() {
			if err := sourceGate.Run(ctx, activities.SourcesReady()); err != nil {
				logger.Error("the source worker could not start; this Orker stops", "error", err)
				stop()
				return
			}
			if sourceGate.Started() {
				logger.Info("taking event-source instances: a reach probe let this Orker host services")
			}
		}()
	}
	if err := controlWorker.Start(); err != nil {
		return err
	}
	controlStarted = true
	if err := presenceWorker.Start(); err != nil {
		return err
	}
	presenceStarted = true
	// /readyz flips to 200 only once all three workers are actually polling —
	// the point past which this replica should be counted on to pick up work
	// and to answer on its own channel.
	sinks.Default().Ready.Set(true)

	logger.Info("orker started",
		"pool", cfg.pool, "task_queue", cfg.queue,
		"activity", task.ActivityExecuteTask,
		"probe", task.ActivityDescribeOrker,
		"orker_id", activities.Dispatcher().OrkerID,
		// Every Orker boots ready; a cordon is process-local and does not
		// survive a restart.
		"cordon", false,
		"security_profile", activities.SecurityProfile(ctx),
		// Whether this Orker is a pin host, and for how many pins at once. 0 is
		// said out loud rather than omitted: it is the answer to "why was my
		// pinned run refused at submit".
		"max_pins", cfg.maxPins,
		// How many tasks this Orker runs at once (orker.max_concurrent).
		"max_concurrent", cfg.maxConcurrent,
		// How many instances of event sources it hosts at once; 0 is none.
		"max_instances", cfg.sourceHost.MaxInstances,
		// Whether this Orker cordons itself while object storage does not
		// answer, and how soon.
		"store_check", cfg.storeWatch.Enabled,
		"store_check_interval", cfg.storeWatch.Interval,
		"store_check_failures", cfg.storeWatch.FailureThreshold,
		"store_check_recoveries", cfg.storeWatch.RecoveryThreshold,
		// How long a stopping Orker lets its running tasks finish.
		"stop_grace", cfg.stopGrace,
		"usage_source", string(cfg.usageSource),
		"usage_sample_interval", cfg.usageSampleInterval,
		"usage_log_interval", cfg.usageLogInterval,
		// The cancellation latency an operator is running with, said out loud:
		// this is how long a running container can keep running after the
		// engine asks for it to stop, and the longest Temporal outage one
		// survives.
		"heartbeat_interval", cfg.tick())
	// A defaulted Orker that hosts no event source says why.
	cfg.sourceHost.LogNotHosting(logger)
	// Where the platform's stop timeout is readable, a timeout too short for
	// the stop grace is said now, and again when a stop begins; it never
	// changes what the Orker does.
	stopWarnings := orker.StopTimeoutWarnings(ctx, cfg.stopGrace)
	for _, warning := range stopWarnings {
		logger.Warn(warning)
	}
	logger.Info("task log streaming ready",
		"flush_bytes", logOptions.FlushBytes,
		"flush_interval", logOptions.FlushInterval,
		"max_bytes_per_attempt", logOptions.MaxBytes)
	if cfg.rawOverride {
		// The channel was pinned by hand. Say so, because a raw channel this
		// process did not derive from a pool name is not necessarily any
		// pool's, and "pool" above is then a label rather than an answer.
		logger.Info("execution channel pinned by ORK_ORKER_QUEUE",
			"task_queue", cfg.queue, "reported_pool", cfg.pool)
	}
	// The engine prints the same pair. They must match, or this Orker is not
	// in a pinned run's deployment version and its tasks are routed elsewhere.
	logger.Info("worker deployment versioning",
		"enabled", cfg.deployment.Versioned(),
		"deployment", cfg.deployment.Name,
		"build_id", cfg.deployment.BuildID,
		"version", cfg.deployment.String())

	<-ctx.Done()
	// When the first signal came, read before anything else, so a second one
	// sent while the stop begins is counted from it.
	firstSignal := time.Now()
	// The first SIGINT or SIGTERM stops this Orker carefully
	// (docs/OCI_ACTIVITY_CONTRACT.md §6.3, docs/DEPLOY.md "Removing an Orker
	// safely"). Later ones are counted from here, registered before the first
	// one's handler is removed so none takes the default action meanwhile: a
	// second ends the grace, and a third ends the process at once, killing the
	// runtime CLIs it started.
	later := make(chan os.Signal, 4)
	signal.Notify(later, syscall.SIGINT, syscall.SIGTERM)
	arrivals := stampSignals(later, time.Now)
	stop()
	sinks.Default().Ready.Set(false)
	// t0: the stopping cordon, so the Orker asks for no new task and opens no
	// new pin, while running tasks and pins opened before the signal carry on
	// for the grace.
	stopping := activities.BeginStop(orker.StopSequence{
		Grace:       cfg.stopGrace,
		EndGrace:    endGrace,
		StopWorker:  stopTasks,
		StopSources: stopSources,
		Warnings:    stopWarnings,
	})
	go countStopSignals(arrivals, firstSignal, func() {
		logger.Info("a stop signal within a second of the last one is the same stop; send another to end the grace")
	}, func() {
		logger.Warn("a second stop signal: the grace ends now and running tasks are handed back; a third exits at once")
		closeEndGrace()
	}, func() {
		killed := activities.KillRuntimeChildren()
		logger.Warn("a third stop signal: exiting at once", "runtime_processes_killed", killed,
			"running_tasks", activities.RunningTasks())
		os.Exit(1)
	})
	outcome := stopping.Finish()
	// The probe's context ended with the first signal; it removes what it made
	// on a context of its own, within a bound.
	if !waitReachProbes(orker.ReachProbeStopBound) {
		logger.Warn("the reach probe did not finish removing its containers; the next boot reaps them", "waited", orker.ReachProbeStopBound)
	}
	// The gate's own wait: a start that failed, as the stop began or as what
	// began it, is still this Orker's error. It ends once the stop above ended
	// a start in hand.
	var sourceStart error
	if sourceGate != nil {
		sourceStart = sourceGate.Wait()
	}
	logStopped(logger, outcome, sourceStart)
	if sourceStart != nil {
		return fmt.Errorf("start the source worker: %w", sourceStart)
	}
	return nil
}

// logStopped says the Orker has stopped, what stopped it and how its grace
// ended: a stop signal, at INFO, or a source worker that could not start,
// at ERROR with that start's error, which stopped it as a signal would.
func logStopped(logger *slog.Logger, outcome orker.StopOutcome, sourceStart error) {
	if sourceStart != nil {
		logger.Error("stopped", "why", "the source worker could not start", "error", sourceStart,
			"grace", outcome.Ended.String(), "handed_back", outcome.HandedBack)
		return
	}
	logger.Info("stopped", "why", "a stop signal", "grace", outcome.Ended.String(), "handed_back", outcome.HandedBack)
}

// stopSignalDebounce is how close together two stop signals count as one: a
// process manager that sends SIGTERM to a process and its group, or SIGINT and
// SIGTERM together, means one stop.
const stopSignalDebounce = time.Second

// stampSignals stamps each signal when it arrives, so a signal read late (the
// stop's first steps can take seconds) is still judged by when it was sent.
func stampSignals(signals <-chan os.Signal, now func() time.Time) <-chan time.Time {
	stamps := make(chan time.Time, cap(signals))
	go func() {
		defer close(stamps)
		for range signals {
			stamps <- now()
		}
	}()
	return stamps
}

// countStopSignals counts the stop signals that follow the first, which came
// at first, by when each arrived: onSecond runs on the second, and onThird on
// the third, which does not return. A signal within stopSignalDebounce of the
// last one counted is the same stop, and onMerged says so.
func countStopSignals(arrivals <-chan time.Time, first time.Time, onMerged, onSecond, onThird func()) {
	n := 1
	last := first
	for at := range arrivals {
		if at.Sub(last) < stopSignalDebounce {
			if onMerged != nil {
				onMerged()
			}
			continue
		}
		last = at
		n++
		switch n {
		case 2:
			onSecond()
		case 3:
			onThird()
			return
		}
	}
}

// commitProbeRefusal names why the Orker will not start after its boot probe of
// the commit store. It exits either way, and it neither waits nor retries: the
// stack's own start order decides when the store is ready, and a store that is
// wrong must say so. But a probe that got no answer proves nothing about
// conditional writes, so it is not reported as if it had.
func commitProbeRefusal(err error) error {
	if errors.Is(err, artifacts.ErrCommitStoreUnavailable) {
		return fmt.Errorf("%s: %w", orker.ReasonCommitStoreUnavailable, err)
	}
	return fmt.Errorf("%s: %w", orker.ReasonCommitNotConditional, err)
}

// awaitStoppedTasks waits until every task the task worker's Stop cancelled
// has finished stopping: its container sent SIGTERM and, after the task's
// grace, SIGKILL — by this process, so a container that ignores SIGTERM would
// outlive an Orker that exited first — then its attempt record written and its
// last log lines uploaded. Each of those is bounded by the task's own grace
// and the Orker's fixed control timeouts, and the process manager's own stop
// timeout bounds the whole; nothing here adds a clock of its own.
func awaitStoppedTasks(logger *slog.Logger, activities *orker.Activities) {
	running := activities.RunningTasks()
	if running == 0 {
		return
	}
	logger.Info("waiting for cancelled tasks to stop", "running_tasks", running)
	started := time.Now()
	_ = activities.WaitForTasks(context.Background())
	logger.Info("cancelled tasks stopped", "took", time.Since(started).Round(time.Millisecond))
}

// awaitOwedReports waits, at most orker.ReportDrainBound, until the cluster
// has the result of every attempt that returned: the SDK sends a result after
// its attempt returns, so an Orker that exits as soon as nothing runs can
// leave one unsent, and the cluster would run that task again
// (orker/owed_reports.go).
func awaitOwedReports(logger *slog.Logger, activities *orker.Activities) {
	owed := activities.OwedReports()
	if len(owed) == 0 {
		return
	}
	logger.Info("waiting for the cluster to take the results of finished tasks", "owed", len(owed))
	lapsedBefore, _ := activities.LapsedReports()
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), orker.ReportDrainBound+time.Second)
	defer cancel()
	if err := activities.AwaitReports(ctx); err != nil {
		left := activities.OwedReports()
		logger.Warn("exiting before the cluster took these finished tasks' results: each runs again, "+
			"with the same idempotency key, once the cluster times its attempt out",
			"attempts", left, "waited", time.Since(started).Round(time.Millisecond))
		return
	}
	if lapsed, recent := activities.LapsedReports(); lapsed > lapsedBefore {
		logger.Warn("the cluster did not answer some finished tasks' results in time: each runs again, "+
			"with the same idempotency key, once the cluster times its attempt out",
			"unanswered", lapsed-lapsedBefore, "most_recent", recent, "waited", time.Since(started).Round(time.Millisecond))
		return
	}
	logger.Info("the cluster took every finished task's result", "took", time.Since(started).Round(time.Millisecond))
}

// configure is start's first step, everything it decides before telemetry
// boots: the arguments and the environment made into the configuration this
// process runs with, the file it came from and the keys that file set — or,
// with stop set, the status the process exits with, having said why on
// stdout or stderr.
func configure(
	args []string, lookup func(string) (string, bool), setenv func(string, string) error, stdout, stderr io.Writer,
) (cfg config, path string, set []string, exit int, stop bool) {
	// --defaults needs no config file, no environment, and nothing else
	// this func does below: print config.RenderDefaults() and stop — see
	// cmd/ork's main for the full rationale (shared design).
	requested, argsErr := cfgfile.ParseArgs(args, lookup)
	if argsErr == nil && requested.Defaults {
		fmt.Fprint(stdout, cfgfile.RenderDefaults())
		return config{}, "", nil, 0, true
	}
	// --version asks nothing of the configuration or the cluster, for the
	// same reason.
	if argsErr == nil && requested.Version {
		if err := buildinfo.Write(stdout, "orker", version, commit); err != nil {
			fmt.Fprintf(stderr, "orker: %v\n", err)
			return config{}, "", nil, 1, true
		}
		return config{}, "", nil, 0, true
	}

	// The configuration file, if any, is resolved before loadConfig reads a
	// single environment variable — see applyConfigFile — so every existing
	// *FromEnv reader below (loadConfig included) works unchanged whether its
	// value came from a file or, as always, straight from the environment.
	doc, path, check, set, err := applyConfigFile(args, cfgfile.BinaryOrker, lookup, setenv)
	if err != nil {
		if doc == nil && path == "" {
			fmt.Fprintln(stderr, err)
			return config{}, "", nil, 2, true
		}
		fmt.Fprintf(stderr, "orker: %v\n", err)
		return config{}, "", nil, 1, true
	}
	if check {
		fmt.Fprint(stdout, doc.Effective(cfgfile.BinaryOrker, lookup))
		return config{}, "", nil, 0, true
	}

	// --healthcheck asks this process's own running copy, over the admin
	// listener, whether it is ready (docs/DEPLOY.md, "Health checks"). It comes
	// after the configuration file is applied, because ORK_ADMIN_ADDR may have
	// come from the file, and before loadConfig or any boot step: it starts
	// nothing, and the exit status is the answer.
	if argsErr == nil && requested.Healthcheck {
		getenv := func(key string) string {
			value, _ := lookup(key)
			return value
		}
		return config{}, "", nil, healthcheck.Run(context.Background(), "orker", getenv, stdout, stderr), true
	}
	return configFrom(doc), path, set, 0, false
}

// configFrom is loadConfig, with the files the configuration document doc
// read (nil when the process was given none) among this Orker's own.
func configFrom(doc *cfgfile.Document) config {
	cfg := loadConfig()
	if doc != nil {
		cfg.configFiles = doc.Files()
		cfg.keyFiles = append(cfg.keyFiles, doc.ForeignFiles()...)
	}
	return cfg
}

// engineCheckTimeout bounds the boot's one question of the engine.
const engineCheckTimeout = 15 * time.Second

// checkEngineCredential refuses a boot whose orker.engine.* the Orker could
// not use: settings that do not validate, or a credential the engine does
// not accept. It asks the engine once (AuthService.GetSignin) and logs the
// principal the engine verified, returning the Orker id its credential
// names (empty for none). With no orker.engine.url it asks nothing.
func checkEngineCredential(ctx context.Context, s orker.EngineSettings, logger *slog.Logger) (string, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	if !s.Configured() {
		return "", nil
	}
	client, err := orker.NewEngineClient(s)
	if err != nil {
		return "", err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, engineCheckTimeout)
	defer cancel()
	who, err := client.Whoami(ctx)
	if err != nil {
		return "", fmt.Errorf("orker.engine: the engine at %s did not accept this Orker's credential (%s): %w", s.URL, s.Method, err)
	}
	logger.Info("the engine verified this Orker's credential", "principal", who.GetPrincipalId(), "method", who.GetMethod(),
		"orker_id", who.GetOrkerId(), "bindings", len(who.GetBindings()), "attestor", who.GetAttestor())
	if err := checkAttestor(s, who, logger); err != nil {
		return "", err
	}
	return who.GetOrkerId(), nil
}

// checkCredentialOrker refuses an Orker whose credential names another
// Orker: the id is taken from the credential, never from the Orker's own
// configuration (docs/ACCESS.md, "An Orker's credential"). A credential that
// names none, for a pool whose Orkers share one bound with orker_ids: any,
// lets the Orker keep its own id.
func checkCredentialOrker(orkerID, named string, configured bool, logger *slog.Logger) error {
	switch {
	case !configured:
		return nil
	case named == "":
		logger.Info("this Orker's credential names no Orker; its binding must say orker_ids: any", "orker_id", orkerID)
		return nil
	case named != orkerID:
		return fmt.Errorf("orker.id is %q and this Orker's credential names the Orker %q: set orker.id (ORK_ORKER_ID) to %q, or give this Orker its own credential",
			orkerID, named, named)
	}
	return nil
}

// orkerPolicy is the policy this Orker enforces: the environment's, with what
// its own configuration read — the configuration file, every {file:} in it,
// every telemetry sink header's file or variable — among the sources its
// secret floor never admits (docs/SECURITY_MODEL.md, "The Orker's own
// sources").
func orkerPolicy(cfg config, tcfg telemetry.Config) orker.SecurityPolicy {
	var paths []orker.OwnPath
	for _, path := range cfg.configFiles {
		paths = append(paths, orker.OwnPath{Path: path, Why: "its configuration"})
	}
	for _, path := range tcfg.Sinks.SourceFiles() {
		paths = append(paths, orker.OwnPath{Path: path, Why: "its telemetry credentials"})
	}
	// Where it keeps identity files and tasks' secrets: other attempts'
	// secrets are never a task's source.
	paths = append(paths, orker.StorageOwnPaths(os.Getenv("XDG_RUNTIME_DIR"), cfg.identity.Dir, cfg.secretsDir)...)
	for _, path := range cfg.engine.CredentialFiles() {
		paths = append(paths, orker.OwnPath{Path: path, Why: "its credential to the engine"})
	}
	if cfg.engine.Attestor != "" && cfg.engine.TokenFile != "" {
		// An attestor projects its token into a directory of its own and swaps
		// it there by a link: the whole directory is the Orker's.
		paths = append(paths, orker.OwnPath{Path: filepath.Dir(cfg.engine.TokenFile), Why: "its attested token's directory"})
	}
	for _, f := range cfg.keyFiles {
		if f.Path != "" {
			paths = append(paths, orker.OwnPath{Path: f.Path, Why: "a file " + f.Setting + " names"})
		}
	}
	var vars []orker.OwnVar
	for _, name := range tcfg.Sinks.SourceVars() {
		vars = append(vars, orker.OwnVar{Name: name, Why: "its telemetry credentials"})
	}
	return orker.SecurityPolicyFromEnv().WithOwnPaths(paths...).WithOwnVars(vars...)
}

// sourceQueue is the channel this Orker polls for instances of event sources, ""
// where it hosts none.
func sourceQueue(cfg config) (string, error) {
	if !cfg.sourceHost.HostsSources() {
		return "", nil
	}
	queue, err := task.QueueForSource("", cfg.queue)
	if err != nil {
		return "", fmt.Errorf("this Orker's source channel: %w", err)
	}
	return queue, nil
}

// namespaceInstanceLogger builds the logger for a source instance's
// namespace-bearing process records: the named sink its telemetry selection
// chose when that sink exports logs, else local output only on w. It never
// falls back to the process logger's default-sink OTLP bridge.
func namespaceInstanceLogger(tcfg telemetry.Config, sinks *telemetry.Sinks, sel *orkstackv1.TelemetrySelection, w io.Writer) *slog.Logger {
	p, ok := sinks.ForNamespaced(sel.GetSink())
	if !ok || p == nil {
		return telemetry.NewLogger(tcfg, nil, w)
	}
	return telemetry.NewLogger(p.Config(), p, w)
}

// sourceHosting is what an Orker that hosts event sources hosts them with, and
// what closes it.
func sourceHosting(ctx context.Context, cfg config, engine *orker.EngineClient, logs artifacts.LogStore, attempts artifacts.AttemptStore) (orker.SourceHosting, func(), error) {
	records, err := artifacts.NewEventSourceRecordStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return orker.SourceHosting{}, nil, err
	}
	instanceLogs, ok := logs.(orker.InstanceLogStore)
	if !ok {
		return orker.SourceHosting{}, nil, fmt.Errorf("the log store %T keeps no instance's log", logs)
	}
	instanceAttempts, ok := attempts.(orker.InstanceAttemptStore)
	if !ok {
		return orker.SourceHosting{}, nil, fmt.Errorf("the attempt store %T keeps no instance's record", attempts)
	}
	conn := sourcehost.NewHostConn(engine.DialHost)
	return orker.SourceHosting{Engine: engine, Conn: conn, Records: records, Logs: instanceLogs, Attempts: instanceAttempts, Deployment: cfg.deployment.Name}, conn.Close, nil
}

// storeOutageObserver is the store watch's metrics
// (ork.orker.store_outage.*): the default sink's, and only when metrics are
// exported at all. Nil exports nothing, and a metric that could not be built is
// logged and leaves the watch running.
func storeOutageObserver(
	tcfg telemetry.Config, sinks *telemetry.Sinks, activities *orker.Activities, logger *slog.Logger,
) orker.StoreOutageObserver {
	if !tcfg.MetricsEnabled() {
		return nil
	}
	active := func() bool {
		_, outage := activities.Cordon().Causes()
		return outage != nil
	}
	metrics, err := telemetry.NewStoreOutageMetrics(sinks.Default(), activities.Dispatcher().OrkerID, active, logger)
	if err != nil {
		logger.Warn("telemetry: the Orker's store outage metrics could not be built; they are not exported", "error", err)
		return nil
	}
	return metrics
}

// orkerOptions builds the orker.Options this Orker's activities run with,
// including the three telemetry-derived seams: TaskLogs, Phases and
// TraceContext. It is a single seam so a test can assert what those three
// fields would be for a given (cfg, tcfg) without booting Temporal, the
// artifact stores or the container runtime.
func orkerOptions(
	cfg config, tcfg telemetry.Config, sinks *telemetry.Sinks,
	logStore artifacts.LogStore, logOptions orker.LogOptions,
	attemptStore artifacts.AttemptStore,
	commitStore artifacts.CommitStore, refPredictor artifacts.RefPredictor,
	logger *slog.Logger,
) orker.Options {
	opts := orker.Options{
		Logs:     logStore,
		Log:      logOptions,
		Attempts: attemptStore,
		Commits:  commitStore,
		Refs:     refPredictor,
		Pool:     cfg.pool,
		BuildID:  cfg.deployment.BuildID,
		// What DescribeOrker reports, and therefore what submit reads to decide
		// whether a pinned task's pool could ever open its pin. It
		// is the SAME number workerOptions turns EnableSessionWorker on with, so
		// an Orker cannot advertise a capacity its worker does not poll for.
		MaxPins: cfg.maxPins,
		// Whether this Orker hosts event-source instances, and how
		// (docs/ORKER_SERVICE_CONTRACT.md).
		SourceHost: cfg.sourceHost,
		// Whether the default sink exports metrics: a source host says so, and
		// warns where it does not, because the operator twins, the receipts and
		// every namespace that selects no sink live there
		// (docs/DEPLOY.md, "Event-source metrics").
		MetricsExported: sinks.DefaultMetrics(),
		// Whether Boot asks the host's instance metadata endpoints
		// (docs/DEPLOY.md, "Keeping tasks away from the host's identity").
		MetadataProbe: cfg.metadataProbe,
		Identity:      identityOptions(cfg),
		SecretsDir:    cfg.secretsDir,
		// What this Orker offers tasks by name; Boot refuses a kind this
		// build does not implement.
		Profiles: cfg.profiles,
		// The commit this binary was built from, which a device profile's
		// probe image must carry (internal/orker/host_view_probe.go).
		Build: buildinfo.Commit(commit),
		// Secret masking and the values.json check (docs/DEPLOY.md, "Every
		// Orker of a pool has the same settings").
		LogUnmasked:       !cfg.maskSecrets,
		AllowSecretValues: !cfg.refuseSecretValues,
		// The task ceiling: one number sizes the task worker's activity slot
		// supplier (Activities.WorkerTuner) and is what DescribeOrker reports.
		MaxConcurrent: cfg.maxConcurrent,
		// The capacity admission ledger (orker capacity.go), and the channel
		// whose polls hold its permits.
		CapacityCPU:    cfg.capacityCPU,
		CapacityMemory: cfg.capacityMemory,
		TaskQueue:      cfg.queue,
		// The embedded OCI-layout fallback (§4.6). It is used ONLY when a
		// pull of an already-pinned digest fails, and only after OrkStack has
		// hashed the layout's root blob itself and matched it against the
		// pinned index digest — `docker load` verifies nothing about the root
		// (§14.15), so a filename is a claim rather than a digest. An absent
		// directory simply disables the fallback.
		LayoutRoot: cfg.imageLayoutRoot,
		// The image policy's signature check (docs/DEPLOY.md "Image
		// supply-chain policy"): always built — an empty auth file is anonymous access,
		// which is what a public registry needs — over the engine's one
		// resolver, so the Orker reads a signature exactly as apply did.
		Signatures: &dsl.SignatureVerifier{
			Resolver:    dsl.NewResolver(cfg.registryAuthFile),
			AuthFileVar: orker.RegistryAuthFileVar,
		},
		HeartbeatInterval: cfg.tick(),
		// Measured usage (E94); 0 measures nothing.
		UsageSource:         cfg.usageSource,
		UsageSampleInterval: cfg.usageSampleInterval,
		UsageEngineCgroup:   cfg.usageEngineCgroup,
		Logger:              logger,
	}
	policy := orkerPolicy(cfg, tcfg)
	opts.Policy = &policy
	if cfg.releaseProbe != "" {
		// The profiles' default probe image, asked through the same resolver
		// and verifier as the image policy's signatures.
		opts.ReleaseProbe = orker.NewReleaseProbe(cfg.releaseProbe, cfg.releaseProbeKey, opts.Signatures)
	}

	// Task log export: an ADDITIONAL best-effort path from a task's
	// stdout/stderr to a log provider, beside the durable chunk store above.
	// Built whenever logs are on globally OR a named sink exists at all —
	// NewTaskLogExporterForSinks always returns non-nil, because a
	// namespace's own TelemetrySelection.TaskLogs can turn logs on for its
	// own runs on a named sink even with the deployment-wide switch off, or
	// the reverse, and only Open (per attempt) can tell which. cfg.taskLogExport
	// is carried through as globalExport — the switch Open falls back to when
	// an attempt names no selection of its own.
	if tcfg.LogsEnabled() || tcfg.Sinks.Len() > 0 {
		exporter := telemetry.NewTaskLogExporterForSinks(sinks, logOptions.MaxLineBytes, cfg.taskLogExport)
		opts.TaskLogs = orker.TaskLogExporterFunc(
			func(ctx context.Context, in *orkstackv1.ExecuteTaskInput, attempt int32) orker.TaskLogWriter {
				return exporter.Open(ctx, in, attempt)
			})
	} else if cfg.taskLogExport {
		// The switch was asked for, but nothing is configured to carry it:
		// neither the deployment-wide OTLP logs exporter nor a single named
		// sink. Say so — an operator who set ORK_ORKER_TASK_LOG_EXPORT=true
		// believing it worked would otherwise never learn it silently did
		// nothing.
		logger.Warn(TaskLogExportVar + "=true but OTEL_LOGS_EXPORTER is not otlp and no sink is configured; task logs are not exported")
	}

	// Traces and metrics: an Orker attempt's spans and ork.orker.* metrics,
	// routed per-attempt to whatever sink ExecuteTaskInput.GetTelemetry()
	// names (OrkerObserver.Begin). TraceContext is wired only under tracing,
	// because it is what writes the optional `trace` key into task.json —
	// a key naming a span nobody collects is worse than an absent key.
	if tcfg.TracesEnabled() || tcfg.MetricsEnabled() {
		obs := telemetry.NewOrkerObserverForSinks(sinks, logger)
		opts.Phases = obs
		if tcfg.TracesEnabled() {
			opts.TraceContext = obs.TraceContext
		}
	}
	// Measured usage (E94): each attempt's container's cgroup figures and its
	// reservation as metrics on its run's sink, its ork.record=usage records
	// on that sink whenever it exports logs, task logs or not, and the
	// process's running totals and recovered sampler panics on the default
	// sink.
	if tcfg.MetricsEnabled() || tcfg.LogsEnabled() || tcfg.Sinks.Len() > 0 {
		opts.Phases = telemetry.NewUsageObserver(opts.Phases, sinks, logger).WithLogInterval(cfg.usageLogInterval)
	}
	if tcfg.MetricsEnabled() {
		if usage, err := telemetry.NewUsageInstruments(sinks.Default()); err != nil {
			logger.Warn("telemetry: the usage sampler failure counter could not be built", "error", err)
		} else {
			opts.UsageSamplerFailed = usage.SamplerFailed
		}
		if gauges, err := telemetry.NewUsageGauges(sinks.Default(), logger); err != nil {
			logger.Warn("telemetry: the usage gauges could not be built", "error", err)
		} else {
			opts.UsageGauges = gauges
		}
	}

	// The capacity metrics (ork.orker.capacity.*, ork.orker.admission.*): a
	// process-level signal, so the default sink's, and only when metrics are
	// exported at all. An Orker declaring no capacity builds no ledger, and
	// the observer then records nothing.
	if tcfg.MetricsEnabled() {
		capacity, err := telemetry.NewCapacityMetrics(sinks.Default(), logger)
		if err != nil {
			logger.Warn("telemetry: the Orker's capacity metrics could not be built; capacity is not exported", "error", err)
		} else {
			opts.CapacityObserver = capacity
		}
	}

	return opts
}

// checkEngineKeyFiles reports every file of an engine-only setting this
// process can open: a task's secret can no longer name one, but the Orker
// should not be able to read the engine's keys at all (docs/DEPLOY.md, "An
// engine's key files and an Orker on one host"). It fails closed: a setting
// whose files could not be told is reported the same way. Each is an error
// in the log, and with orker.refuse_readable_engine_keys the boot is
// refused.
func checkEngineKeyFiles(files []cfgfile.FileSetting, refuse bool, logger *slog.Logger) error {
	var problems []string
	for _, f := range files {
		if !f.EngineOnly {
			continue
		}
		if f.Unresolved != "" {
			logger.Error("this Orker cannot tell which file one of the engine's key settings names, so it cannot check that it cannot read it",
				"setting", f.Setting, "path", f.Path, "reason", f.Unresolved)
			problems = append(problems, f.Setting+" (cannot tell: "+f.Unresolved+")")
			continue
		}
		info, err := os.Stat(f.Path)
		if err == nil && info.IsDir() {
			continue // not a key a task could read as one file
		}
		file, err := os.Open(f.Path)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, fs.ErrPermission) {
				logger.Warn("could not check whether this Orker can read an engine key file", "setting", f.Setting, "path", f.Path, "err", err)
			}
			continue
		}
		_ = file.Close() // opened only to learn that it could be
		logger.Error("this Orker can read a file one of the engine's key settings names; run it as a user that cannot, or on another host",
			"setting", f.Setting, "path", f.Path)
		problems = append(problems, f.Setting+" ("+f.Path+")")
	}
	if refuse && len(problems) > 0 {
		return fmt.Errorf("%s is true and this Orker can read, or cannot check, the engine's key files: %s", orker.RefuseReadableEngineKeysVar, strings.Join(problems, ", "))
	}
	return nil
}

// servedNamespaces reads orker.namespaces and the commit root it is checked
// against. An empty list serves every namespace, which the boot says once; a
// bad name refuses the boot.
func servedNamespaces(logger *slog.Logger) (artifacts.Namespaces, string, error) {
	served, err := orker.NamespacesFromEnv()
	if err != nil {
		return artifacts.Namespaces{}, "", err
	}
	if served.Every() {
		logger.Info("orker serves every namespace: set " + orker.NamespacesVar +
			" to the namespaces it may run tasks of (docs/DEPLOY.md, \"Trust zones: a deployment per zone\")")
		return served, "", nil
	}
	root, err := artifacts.CommitRoot(artifacts.ConfigFromEnv())
	if err != nil {
		return artifacts.Namespaces{}, "", fmt.Errorf("%s: the commit root: %w", orker.NamespacesVar, err)
	}
	logger.Info("orker serves only the listed namespaces", "namespaces", served.Names(), "commit_root", root)
	return served, root, nil
}

// identityOptions is the identity settings for an Orker that reaches an
// engine, and nil for one that does not: it serves no identity, so it
// chooses no identity storage.
func identityOptions(cfg config) *orker.IdentityConfig {
	if !cfg.engine.Configured() {
		return nil
	}
	id := cfg.identity
	return &id
}
