// Command ork runs the OrkStack control plane: the Temporal worker hosting
// RunWorkflow, the engine's event projection worker, and the Connect API plus
// WebSocket event bridge.
//
// State lives outside the process. Runs live in Temporal; orkflow definitions
// live in the S3 bucket (metadata/orkflows/{namespace}/{name}/{version}.json),
// read on every call. Restarting ork therefore loses nothing.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	archivecleanup "github.com/orkstack/orkstack/internal/archive"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/buildinfo"
	cfgfile "github.com/orkstack/orkstack/internal/config"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/internal/healthcheck"
	"github.com/orkstack/orkstack/internal/held"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/procguard"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/provider/types"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/internal/temporalconn"
	"github.com/orkstack/orkstack/internal/tlsfiles"
	"github.com/orkstack/orkstack/internal/webui"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

const (
	shutdownTimeout = 10 * time.Second
	// webhookDrainTimeout bounds how long shutdown waits for webhook
	// deliveries this process is still matching or queuing. A queued delivery
	// is a workflow of its own and needs no wait: another replica, or this one
	// after a restart, carries it on.
	webhookDrainTimeout = 15 * time.Second
)

type config struct {
	temporalAddress   string
	temporalNamespace string
	// manageNamespace is temporal.manage_namespace: off, the engine registers
	// nothing on the cluster and checks what it finds instead.
	manageNamespace bool
	httpAddr        string
	allowedOrigins  []string
	// ui is engine.ui.* (uiFromEnv): whether, and from where, the API
	// listener serves the web UI. uiErr is a refused pair, reported at boot.
	ui    uiConfig
	uiErr error
	// listener is the API listener's own settings (listenerFromEnv), and
	// listenerErr a refused one, reported at boot.
	listener    listenerConfig
	listenerErr error
	// pool is the OrkStack name for where this engine dispatches a task that
	// names no pool of its own; orkerQueue is the raw execution channel that
	// pool resolves to. See task.ResolvePoolBinding for the five ways the two
	// environment variables combine, and for the one that is refused.
	pool       string
	orkerQueue string
	// defaultRouteOverride is the channel an operator pinned the default route
	// to, or empty when neither variable was set. Empty is what keeps a
	// namespace's own default_pool meaningful: with no override, the default
	// pool resolves to its own channel like every other pool.
	defaultRouteOverride string
	// limitsErr is malformed contract-limit configuration, reported at boot
	// rather than silently replaced with a default.
	limitsErr error
	// poolErr is a refused ORK_ORKER_POOL/ORK_ORKER_QUEUE pair, reported at
	// boot rather than resolved by picking a winner.
	poolErr        error
	idempotencyTTL time.Duration
	contractLimits engine.WorkspaceLimits
	// eachMaxItems is ORK_EACH_MAX_ITEMS: a deployment default of 1000,
	// which a deployment lowers, or raises up to the built-in 10000
	// (dsl.MaxEachItems) with continuation on; refused at boot otherwise
	// (docs/DEPLOY.md §1).
	eachMaxItems int32
	// orkflowMaxTasks is ORK_ORKFLOW_MAX_TASKS: the most tasks one Orkflow
	// may declare, any whole number 1 or more, N (the largest size the task
	// soak measured) by default; with continuation off, at most
	// history.max_events / 50, and that quotient when unset; refused at boot
	// otherwise. taskCeiling is how the boot decided it, with what it warns
	// (taskCeilingFromEnv, docs/DEPLOY.md §1 and §5).
	orkflowMaxTasks int32
	taskCeiling     taskCeiling
	// historyMaxEvents and historyMaxBytes are ORK_HISTORY_MAX_EVENTS and
	// ORK_HISTORY_MAX_BYTES: the cluster's per-execution history limits a
	// run stops RUN_HISTORY_LIMIT before reaching. At least
	// minHistoryMaxEvents and minHistoryMaxBytes, refused at boot otherwise
	// (docs/DEPLOY.md §1).
	historyMaxEvents, historyMaxBytes int64
	// continuation is engine.continuation.* (continuationFromEnv), and
	// runMaxInFlight ORK_RUN_MAX_IN_FLIGHT (inFlightCapFromEnv): both refused
	// at boot outside their bounds (docs/DEPLOY.md §1).
	continuation   continuationConfig
	runMaxInFlight int32
	// resume is engine.resume.*, refused at boot when malformed.
	resume api.ResumeSettings
	// pinCreationTimeout is ORK_PIN_CREATION_TIMEOUT (pinCreationTimeoutFromEnv):
	// how long a pin waits for a free pin slot before its first task fails
	// PIN_UNAVAILABLE. Whole seconds, 1s to 24h, refused at boot otherwise
	// (docs/DEPLOY.md §1).
	pinCreationTimeout time.Duration
	// interruptions are engine.interruptions.*, pinned into every run's
	// plan at submit.
	interruptions engine.InterruptionBudgets
	// poolMetrics is engine.pool_metrics.*: the pools whose backlog this
	// replica reads for the ork.pool.* gauges, and how often.
	poolMetrics poolMetricsSettings
	// runTimeoutHandlerGrace is ORK_RUN_TIMEOUT_HANDLER_GRACE
	// (runTimeoutHandlerGraceFromEnv): how long after a run's deadline its
	// failure handlers may still run. Whole seconds, 0s to 24h, refused at
	// boot otherwise (docs/DEPLOY.md §1).
	runTimeoutHandlerGrace time.Duration
	// runPauseTimeout and runPauseTimeoutMax are ORK_RUN_PAUSE_TIMEOUT and
	// ORK_RUN_PAUSE_TIMEOUT_MAX (runPauseTimeoutsFromEnv): a pause's default
	// length and its longest. Refused at boot outside their bounds
	// (docs/DEPLOY.md §1).
	runPauseTimeout, runPauseTimeoutMax time.Duration
	// gateTunables, censusSettings and concurrency are
	// engine.concurrency.* (concurrencySettingsFromEnv): what a concurrency
	// gate this engine starts runs on, the census schedule's settings, and
	// what a run's submit and plan read.
	gateTunables   engine.GateTunables
	censusSettings engine.CensusSettings
	concurrency    engine.ConcurrencySettings
	// forceCancel is engine.runs.force_cancel_* (forceCancelSettingsFromEnv).
	forceCancel engine.ForceCancelSettings
	// bulkCancel is engine.runs.bulk_cancel_* (bulkCancelSettingsFromEnv).
	bulkCancel api.BulkCancelSettings
	// definitionByReference is engine.definition_by_reference's effective
	// value (definitionByReferenceFromEnv), and definitionByReferenceSet
	// whether the key was set; the boot logs both.
	definitionByReference, definitionByReferenceSet bool
	// snapshotOverlays is engine.snapshot_overlays (snapshotOverlaysFromEnv).
	snapshotOverlays bool
	// composeMaxDepth is ORK_COMPOSE_MAX_DEPTH: 1 … engine.MaxComposeDepth,
	// refused at boot outside that range (docs/DEPLOY.md §1).
	composeMaxDepth int32
	// cacheMaxTTL is ORK_CACHE_MAX_TTL: at least 1s, refused at boot
	// otherwise — it bounds how old a memoized result a cached task may
	// reuse, so a malformed value is never silently replaced.
	cacheMaxTTL                   time.Duration
	transferBudgetSeconds         int32
	floorThroughputBytesPerSecond int64
	// deployment is this release's Worker Deployment identity. It carries no
	// build id unless an operator configures one, which leaves versioning off
	// and the workers unversioned.
	deployment task.Deployment
	cleanup    archivecleanup.CleanupConfig

	// activityCatalog is the deployment's §4.2 table, from
	// ORK_ACTIVITY_CATALOG. catalogErr is a malformed one, reported at boot
	// rather than at the first apply — a catalog this process cannot read is
	// a configuration error, and discovering it when an author applies makes
	// it look like their document is wrong.
	activityCatalog dsl.Catalog
	catalogErr      error
	// sourceCatalog is where a first-party source name resolves, from
	// ORK_SOURCE_CATALOG; a malformed one is catalogErr too.
	sourceCatalog dsl.Catalog
	// webhookNetworks are the networks besides public addresses webhooks may
	// call (webhooks.allowed_networks). webhookNetworksErr is a malformed
	// entry, reported at boot.
	webhookNetworks    []netip.Prefix
	webhookNetworksErr error

	// registryAuthFile is ORK_REGISTRY_AUTH_FILE (§4.5): a docker
	// config.json used ONLY for manifest GETs during apply-time resolution.
	// It grants no push and no execution.
	registryAuthFile string

	// auth is the auth.* settings; authErr refuses the boot, naming the
	// setting.
	auth    authConfig
	authErr error
	// providers is the providers document (ORK_PROVIDERS); providersErr
	// refuses the boot, naming the setting.
	providers    provider.Set
	providersErr error
	// sessionTags are the audiences whose tokens carry session tags, as the
	// providers ask.
	sessionTags map[string]artifacts.SessionTagging
	// identity is identity.* (identityFromEnv): the task identity issuer.
	identity    identityConfig
	identityErr error
	// payload is payload_encryption.*; payloadErr refuses the boot.
	payload    payloadEncryptionConfig
	payloadErr error
}

func loadConfig() config {
	valuesMaxBytes, valuesErr := envInt64("ORK_VALUES_MAX_BYTES", engine.DefaultValuesMaxBytes)
	artifactMaxCount, artifactCountErr := envInt32("ORK_ARTIFACT_MAX_COUNT", engine.DefaultArtifactMaxCount)
	artifactMaxBytes, artifactBytesErr := envInt64("ORK_ARTIFACT_MAX_BYTES", engine.DefaultArtifactMaxBytes)
	logMaxBytes, logErr := envInt64("ORK_LOG_MAX_BYTES", engine.DefaultLogMaxBytes)
	commitMaxBytes, commitErr := envInt64("ORK_COMMIT_MAX_BYTES", engine.DefaultCommitMaxBytes)
	transferBudgetSeconds, transferErr := envInt32AllowZero("ORK_TRANSFER_BUDGET_SECONDS", 0)
	floorThroughput, throughputErr := envInt64AllowZero("ORK_FLOOR_THROUGHPUT_BYTES_PER_SEC", api.DefaultFloorThroughputBytesPerSecond)
	composeMaxDepth, composeErr := composeMaxDepthFromEnv()
	historyMaxEvents, historyMaxBytes, historyErr := historyLimitFromEnv()
	continuation, continuationErr := continuationFromEnv(historyMaxEvents, historyMaxBytes)
	eachMaxItems, eachErr := eachMaxItemsFromEnv(continuation.enabled)
	byReference, byReferenceSet, byReferenceErr := definitionByReferenceFromEnv(continuation.enabled,
		engine.DefaultDefinitionByReference)
	runMaxInFlight, inFlightErr := inFlightCapFromEnv()
	pinCreationTimeout, pinCreationErr := pinCreationTimeoutFromEnv()
	interruptions, interruptionsErr := interruptionBudgetsFromEnv()
	resumeSettings, resumeErr := resumeSettingsFromEnv()
	poolMetrics, poolMetricsErr := poolMetricsFromEnv()
	runTimeoutGrace, runTimeoutGraceErr := runTimeoutHandlerGraceFromEnv()
	runPauseTimeout, runPauseTimeoutMax, runPauseErr := runPauseTimeoutsFromEnv()
	gateTunables, censusSettings, concurrencySettings, concurrencyErr := concurrencySettingsFromEnv()
	forceCancel, forceCancelErr := forceCancelSettingsFromEnv()
	bulkCancel, bulkCancelErr := bulkCancelSettingsFromEnv()
	// Encryption is settled first: the task ceiling follows whether it is in
	// force, which rests on the build id, the auth mode and the issuer.
	auth, authErr := authFromEnv(os.LookupEnv)
	ident, identErr := identityFromEnv(os.LookupEnv)
	payload, payloadErr := payloadEncryptionFromEnv(os.LookupEnv)
	payload = payload.settle(task.DeploymentFromEnv().BuildID, auth.mode, ident.issuer)
	tasks, tasksErr := taskCeilingFromEnv(historyMaxEvents, historyMaxBytes, continuation, runMaxInFlight, payload.on())
	snapshotOverlays, overlaysErr := snapshotOverlaysFromEnv()
	cacheMaxTTL, cacheErr := envPositiveDuration("ORK_CACHE_MAX_TTL", engine.DefaultCacheMaxTTL)

	cfg := config{
		temporalAddress:   env("ORK_TEMPORAL_ADDRESS", client.DefaultHostPort),
		temporalNamespace: env("ORK_TEMPORAL_NAMESPACE", task.DefaultNamespace),
		httpAddr:          env("ORK_HTTP_ADDR", api.DefaultHTTPAddr),
		idempotencyTTL:    envDuration("ORK_IDEMPOTENCY_TTL", engine.DefaultClaimTTL),
		contractLimits: engine.WorkspaceLimits{
			ValuesMaxBytes:   valuesMaxBytes,
			ArtifactMaxCount: artifactMaxCount,
			ArtifactMaxBytes: artifactMaxBytes,
			LogMaxBytes:      logMaxBytes,
			CommitMaxBytes:   commitMaxBytes,
		},
		transferBudgetSeconds:         transferBudgetSeconds,
		floorThroughputBytesPerSecond: floorThroughput,
		eachMaxItems:                  eachMaxItems,
		orkflowMaxTasks:               tasks.value,
		taskCeiling:                   tasks,
		historyMaxEvents:              historyMaxEvents,
		historyMaxBytes:               historyMaxBytes,
		continuation:                  continuation,
		runMaxInFlight:                runMaxInFlight,
		pinCreationTimeout:            pinCreationTimeout,
		interruptions:                 interruptions,
		poolMetrics:                   poolMetrics,
		runTimeoutHandlerGrace:        runTimeoutGrace,
		runPauseTimeout:               runPauseTimeout,
		runPauseTimeoutMax:            runPauseTimeoutMax,
		gateTunables:                  gateTunables,
		censusSettings:                censusSettings,
		concurrency:                   concurrencySettings,
		forceCancel:                   forceCancel,
		bulkCancel:                    bulkCancel,
		definitionByReference:         byReference,
		definitionByReferenceSet:      byReferenceSet,
		snapshotOverlays:              snapshotOverlays,
		composeMaxDepth:               composeMaxDepth,
		cacheMaxTTL:                   cacheMaxTTL,
		resume:                        resumeSettings,
		limitsErr: errors.Join(resumeErr, valuesErr, artifactCountErr, artifactBytesErr,
			logErr, commitErr, transferErr, throughputErr, eachErr, tasksErr, composeErr, cacheErr, historyErr,
			continuationErr, inFlightErr, pinCreationErr, runTimeoutGraceErr, runPauseErr, byReferenceErr, overlaysErr,
			interruptionsErr, poolMetricsErr, concurrencyErr, forceCancelErr, bulkCancelErr),
		deployment:       task.DeploymentFromEnv(),
		registryAuthFile: env("ORK_REGISTRY_AUTH_FILE", ""),
		cleanup:          archivecleanup.CleanupConfigFromEnv(),
	}
	cfg.cleanup.TemporalNamespace = cfg.temporalNamespace
	manageNamespace, manageErr := task.ManageNamespaceFromEnv(os.Getenv)
	cfg.manageNamespace = manageNamespace
	cfg.limitsErr = errors.Join(cfg.limitsErr, manageErr)
	if manageErr == nil && !manageNamespace {
		cfg.limitsErr = errors.Join(cfg.limitsErr, archivecleanup.CheckUnmanagedInterval(cfg.cleanup))
	}
	// The artifact GC's settings are refused at boot rather than read as a
	// safe default: an operator who wrote `delete` wrong should hear so.
	if _, err := archivecleanup.ParseReclaimMode(os.Getenv("ORK_CLEANUP_ARTIFACT_GC")); err != nil {
		cfg.limitsErr = errors.Join(cfg.limitsErr, fmt.Errorf("ORK_CLEANUP_ARTIFACT_GC: %w", err))
	}
	if raw := os.Getenv("ORK_CLEANUP_ARTIFACT_GC_BATCH"); raw != "" {
		if n, err := strconv.Atoi(raw); err != nil || n <= 0 {
			cfg.limitsErr = errors.Join(cfg.limitsErr, fmt.Errorf("ORK_CLEANUP_ARTIFACT_GC_BATCH %q: must be a positive number of objects", raw))
		}
	}
	if raw := os.Getenv("ORK_CLEANUP_ARTIFACT_GC_GRACE"); raw != "" {
		if grace, err := time.ParseDuration(raw); err != nil || grace < archivecleanup.MinReclaimGrace {
			cfg.limitsErr = errors.Join(cfg.limitsErr, fmt.Errorf("ORK_CLEANUP_ARTIFACT_GC_GRACE %q: must be a duration of at least %s", raw, archivecleanup.MinReclaimGrace))
		}
	}
	cfg.activityCatalog, cfg.catalogErr = dsl.ParseCatalog([]byte(env("ORK_ACTIVITY_CATALOG", "")))
	if cfg.catalogErr == nil {
		cfg.sourceCatalog, cfg.catalogErr = dsl.ParseSourceCatalog([]byte(env("ORK_SOURCE_CATALOG", "")))
	}
	cfg.webhookNetworks, cfg.webhookNetworksErr = webhooks.ParseNetworks(strings.FieldsFunc(
		env("ORK_WEBHOOK_ALLOWED_NETWORKS", ""), func(r rune) bool { return r == ',' || r == ' ' }))
	if cfg.webhookNetworksErr != nil {
		cfg.webhookNetworksErr = fmt.Errorf("ORK_WEBHOOK_ALLOWED_NETWORKS (webhooks.allowed_networks): %w", cfg.webhookNetworksErr)
	}
	rawPool := env("ORK_ORKER_POOL", "")
	rawQueue := env("ORK_ORKER_QUEUE", "")
	binding, err := task.ResolvePoolBinding(rawPool, rawQueue)
	cfg.pool, cfg.orkerQueue, cfg.poolErr = binding.Pool, binding.Queue, err
	if err == nil && (rawPool != "" || rawQueue != "") {
		cfg.defaultRouteOverride = binding.Queue
	}
	if origins := env("ORK_WS_ALLOWED_ORIGINS", ""); origins != "" {
		cfg.allowedOrigins = strings.Split(origins, ",")
	}
	cfg.auth, cfg.authErr = auth, authErr
	cfg.providers, cfg.providersErr = provider.FromEnv(os.LookupEnv, types.All())
	if cfg.providersErr == nil {
		cfg.sessionTags, cfg.providersErr = identity.SessionTagSettings(cfg.providers)
		if cfg.providersErr != nil {
			cfg.providersErr = fmt.Errorf("%s (%s): %w", provider.Setting, provider.Var, cfg.providersErr)
		}
	}
	cfg.identity, cfg.identityErr = ident, identErr
	cfg.payload, cfg.payloadErr = payload, payloadErr
	cfg.ui, cfg.uiErr = uiFromEnv()
	cfg.listener, cfg.listenerErr = listenerFromEnv(tasks.value)
	return cfg
}

// envDuration reads a Go duration ("24h", "30m"). An unparsable value falls
// back rather than failing boot: the engine still runs correctly with the
// default, and a refused start would be a worse answer to a typo.
func envDuration(key string, fallback time.Duration) time.Duration {
	raw := env(key, "")
	if raw == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

// envPositiveDuration reads a Go duration that bounds something, and so must
// be at least one second. Unlike envDuration it refuses a malformed or
// too-small value at boot: silently falling back would change what a bound
// means without anyone being told.
func envPositiveDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw := env(key, "")
	if raw == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q is not a duration (e.g. 168h): %w", key, raw, err)
	}
	if parsed < time.Second {
		return fallback, fmt.Errorf("%s=%s must be at least 1s: it bounds how old a memoized result "+
			"a cached task may reuse", key, raw)
	}
	return parsed, nil
}

func envInt64(key string, fallback int64) (int64, error) {
	raw := env(key, "")
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q must be a positive base-10 integer: %w", key, raw, err)
	}
	if parsed <= 0 {
		return fallback, fmt.Errorf("%s=%q must be a positive base-10 integer", key, raw)
	}
	return parsed, nil
}

func envInt32(key string, fallback int32) (int32, error) {
	parsed, err := envInt64(key, int64(fallback))
	if err != nil {
		return fallback, err
	}
	if parsed > math.MaxInt32 {
		raw := env(key, "")
		return fallback, fmt.Errorf("%s=%q exceeds the maximum value %d", key, raw, int64(math.MaxInt32))
	}
	return int32(parsed), nil
}

// envInt64AllowZero reads limits whose zero value means "derive". Negative
// and malformed values remain configuration errors; only the explicit zero
// spelling differs from envInt64.
func envInt64AllowZero(key string, fallback int64) (int64, error) {
	raw := env(key, "")
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fallback, fmt.Errorf("%s=%q must be a non-negative base-10 integer: %w", key, raw, err)
	}
	if parsed < 0 {
		return fallback, fmt.Errorf("%s=%q must be a non-negative base-10 integer", key, raw)
	}
	return parsed, nil
}

func envInt32AllowZero(key string, fallback int32) (int32, error) {
	parsed, err := envInt64AllowZero(key, int64(fallback))
	if err != nil {
		return fallback, err
	}
	if parsed > math.MaxInt32 {
		raw := env(key, "")
		return fallback, fmt.Errorf("%s=%q exceeds the maximum value %d", key, raw, int64(math.MaxInt32))
	}
	return int32(parsed), nil
}

// eachMaxItemsFromEnv reads ORK_EACH_MAX_ITEMS: a positive integer, with a
// deployment default of 1000 (engine.DefaultEachMaxItems), which a deployment
// lowers, or raises up to the built-in 10000 (dsl.MaxEachItems) with
// continuation on. Above the deployment default a run's items need more than
// one history, so a raise without engine.continuation.enabled is refused,
// naming both keys.
func eachMaxItemsFromEnv(continuationEnabled bool) (int32, error) {
	value, err := envInt32("ORK_EACH_MAX_ITEMS", engine.DefaultEachMaxItems)
	if err != nil {
		return engine.DefaultEachMaxItems, err
	}
	if value > dsl.MaxEachItems {
		return engine.DefaultEachMaxItems, fmt.Errorf(
			"ORK_EACH_MAX_ITEMS=%d is above the built-in maximum of %d", value, dsl.MaxEachItems)
	}
	if value > engine.DefaultEachMaxItems && !continuationEnabled {
		return engine.DefaultEachMaxItems, fmt.Errorf(
			"ORK_EACH_MAX_ITEMS=%d is above %d, which needs ORK_CONTINUATION_ENABLED=true "+
				"(engine.each_max_items above %d needs engine.continuation.enabled): a run's items "+
				"then span more than one history", value, engine.DefaultEachMaxItems, engine.DefaultEachMaxItems)
	}
	return value, nil
}

// The smallest history limits historyLimitFromEnv accepts. Small values exist
// for tests and fixture recording; below these a run's own failure path could
// not fit at all.
const (
	minHistoryMaxEvents int64 = 100
	minHistoryMaxBytes  int64 = 64 << 10
)

// historyLimitFromEnv reads ORK_HISTORY_MAX_EVENTS and ORK_HISTORY_MAX_BYTES:
// the cluster's per-execution history limits, which every new run's plan
// carries (the history guard, docs/DEPLOY.md §1). It always refuses a value
// below minHistoryMaxEvents or minHistoryMaxBytes, naming the variable.
func historyLimitFromEnv() (events, bytes int64, err error) {
	events, eventsErr := envInt64("ORK_HISTORY_MAX_EVENTS", engine.DefaultHistoryMaxEvents)
	if eventsErr == nil && events < minHistoryMaxEvents {
		eventsErr = fmt.Errorf("ORK_HISTORY_MAX_EVENTS=%d is below the minimum %d: a run's own failure path "+
			"needs that much history to end cleanly", events, minHistoryMaxEvents)
		events = engine.DefaultHistoryMaxEvents
	}
	bytes, bytesErr := envInt64("ORK_HISTORY_MAX_BYTES", engine.DefaultHistoryMaxBytes)
	if bytesErr == nil && bytes < minHistoryMaxBytes {
		bytesErr = fmt.Errorf("ORK_HISTORY_MAX_BYTES=%d is below the minimum %d (64 KiB): a run's own failure "+
			"path needs that much history to end cleanly", bytes, minHistoryMaxBytes)
		bytes = engine.DefaultHistoryMaxBytes
	}
	return events, bytes, errors.Join(eventsErr, bytesErr)
}

// composeMaxDepthFromEnv reads ORK_COMPOSE_MAX_DEPTH: how many levels of
// child runs one run may start, a positive integer no greater than the
// built-in ceiling, which it may lower and never raise.
func composeMaxDepthFromEnv() (int32, error) {
	value, err := envInt32("ORK_COMPOSE_MAX_DEPTH", engine.DefaultComposeMaxDepth)
	if err != nil {
		return engine.DefaultComposeMaxDepth, err
	}
	if value > engine.MaxComposeDepth {
		return engine.DefaultComposeMaxDepth, fmt.Errorf(
			"ORK_COMPOSE_MAX_DEPTH=%d is above the %d ceiling; it may only lower it", value, engine.MaxComposeDepth)
	}
	return value, nil
}

// apiListenerTLS reads the API listener's engine.tls.* settings, checks them
// as boot does and builds its TLS: nil, plaintext, when no certificate is
// set. With TLS on it watches the files for the process's life.
func apiListenerTLS(ctx context.Context, sinks *telemetry.Sinks, logger *slog.Logger) (*api.ListenerTLS, error) {
	settings, err := api.ListenerTLSSettingsFromEnv(os.Getenv)
	if err != nil {
		return nil, err
	}
	metrics, err := telemetry.NewTLSMetrics(sinks.Default(), logger)
	if err != nil {
		return nil, err
	}
	l, err := api.NewListenerTLS(settings, tlsfiles.Options{Logger: logger, Observer: metrics})
	if err != nil || l == nil {
		return nil, err
	}
	go l.Watch(ctx)
	return l, nil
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

// connectTemporal dials the cluster with the options this process runs on:
// the telemetry package's (telemetry.ClientOptions is the one way a client's
// options are built, TestClientOptions_IsHowOrkAndOrkerDialTemporal), under
// the identity an engine advertises its capabilities in.
//
// The run worker and the projection worker share this client, so both poll
// with its identity: the SDK's own, followed by the engine capabilities this
// build advertises. A submit that needs a capability checks the cluster's
// poller list for a process without it (engine.MissingCapability,
// docs/DEPLOY.md §5).
//
// It returns the client and the identity it was dialed with, which a
// cancellation that records who asked names on the cluster itself
// (TemporalStarter.CancelRun), and, with payload encryption, the RunKeys its
// converter opens a run's sealed payloads with outside workflow code: an
// engine activity's (PublishEvent's) arguments, and the reader's.
//
// dialing, when set, is told the options just before the dial: a test's way
// to see exactly what this process dials with, without a cluster to dial. It
// is nil in production.
func connectTemporal(ctx context.Context, cfg config, sinks *telemetry.Sinks, logger *slog.Logger,
	dialing func(client.Options),
) (temporalClient client.Client, identity string, runKeys *engine.RunKeys, err error) {
	sec, err := temporalSecurity(ctx, cfg.temporalAddress, sinks, logger)
	if err != nil {
		return nil, "", nil, err
	}
	temporalOptions, err := telemetry.ClientOptions(cfg.temporalAddress, cfg.temporalNamespace, sinks.Default(), logger, sec)
	if err != nil {
		return nil, "", nil, err
	}
	// The identity says what this build can run, then what this engine is:
	// the engines' presence channel lists it (engine.EngineDescription).
	described := engineDescription(cfg)
	if unsaid := described.Unsaid(); len(unsaid) > 0 {
		logger.Warn("the engines' presence channel cannot carry these settings, so this engine does not say them: keep them under 100 bytes with no space, comma, = or control character",
			"settings", unsaid)
	}
	// The engine decodes an Orker's answer leniently (engine.DataConverter);
	// the Orker's own converter stays strict (orkerDataConverter).
	// With payload encryption the engines' keys open what a run's memo
	// wraps; without, nothing is sealed and nothing is opened.
	temporalOptions = engine.ClientOptions(temporalOptions, cfg.payload.engineKeys())
	runKeys = engine.ReadRunsWith(&temporalOptions, cfg.payload.engineKeys())
	// An engine with payload encryption says so, and names each engines' key
	// it holds, so a submit admits a run sealed only under a key every
	// process that could read it holds.
	caps := append(cfg.auth.capabilities(), described.Tokens()...)
	caps = append(caps, engine.PayloadEncryptionCapabilities(cfg.payload.engineKeys())...)
	temporalOptions.Identity = engine.EngineIdentityWith(sdkIdentity(), caps...)
	if dialing != nil {
		dialing(temporalOptions)
	}
	temporalClient, err = client.DialContext(ctx, temporalOptions)
	if err == nil && runKeys != nil {
		runKeys.Bind(temporalClient)
	}
	return temporalClient, temporalOptions.Identity, runKeys, err
}

// sdkIdentity is the identity the Temporal SDK gives a client that names
// none: `pid@host@` (go.temporal.io/sdk internal getWorkerIdentity("")).
func sdkIdentity() string {
	host, err := os.Hostname()
	if err != nil {
		host = "Unknown"
	}
	return fmt.Sprintf("%d@%s@", os.Getpid(), host)
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	return fallback
}

// archiveLocation renders where archived runs land, for the boot log.
func archiveLocation(cfg artifacts.Config) string {
	if cfg.Backend == artifacts.BackendS3 {
		return "s3://" + cfg.S3Bucket + "/" + artifacts.RunArchiveNamespace
	}
	return cfg.LocalDir + "/" + artifacts.RunArchiveNamespace
}

// logLocation renders where task log chunks land, for the boot log.
func logLocation(cfg artifacts.Config) string {
	if cfg.Backend == artifacts.BackendS3 {
		return "s3://" + cfg.S3Bucket + "/" + artifacts.LogPrefix
	}
	return cfg.LocalDir + "/" + artifacts.LogPrefix
}

// artifactLocation renders the root of the artifact backend — the bucket or
// the directory, and never a credential.
//
// It is what the admin surface reports (api.SystemInfo.ArtifactLocation), so
// it names the store itself rather than one of its prefixes: archiveLocation
// and logLocation above answer "where does THIS kind of object land", which
// is a different question and one an operator asks of a log line, not of a
// deployment summary.
func artifactLocation(cfg artifacts.Config) string {
	if cfg.Backend == artifacts.BackendS3 {
		return "s3://" + cfg.S3Bucket
	}
	return cfg.LocalDir
}

// version is the ork release. Release builds override it with
// -ldflags "-X main.version=vX.Y.Z" (see the Makefile's build target); a
// plain `go build ./cmd/ork` reports "dev". Same pattern, and the same
// variable name, as cmd/orkctl/version.go.
var version = "dev"

// commit is the commit this binary was built from: -ldflags
// "-X main.commit=<sha>" on a release build, empty otherwise. `ork --version`
// reports it (internal/buildinfo). Same variable name as cmd/orkctl/version.go.
var commit string

// engineVersion resolves what this binary calls itself, most deliberate
// first: the ldflags stamp, then the version the module was built as (set for
// `go install module@version`), then the source revision a VCS-stamped build
// carries, and finally "dev".
//
// The fallbacks matter because the admin surface reports this to an operator
// judging a rollout: "dev" for a binary that WAS built from a known commit
// would make two different builds look like the same one.
func engineVersion() string {
	if version != "" && version != "dev" {
		return version
	}
	build, ok := debug.ReadBuildInfo()
	if !ok {
		return version
	}
	if main := build.Main.Version; main != "" && main != "(devel)" {
		return main
	}
	for _, setting := range build.Settings {
		if setting.Key == "vcs.revision" && setting.Value != "" {
			return setting.Value
		}
	}
	return version
}

// systemInfo is the admin surface's view of this process: what it was built
// as, and what it was configured with.
//
// It is assembled ONCE, here, from configuration that is already loaded — the
// API handler then reads no environment of its own and is a pure function of
// this struct (internal/api/system.go). Nothing in it is observed from the
// cluster: an operator reading `deployment` or `artifacts` is reading what
// this replica was told, which is exactly what they need when two replicas
// disagree.
func systemInfo(cfg config, artifactCfg artifacts.Config) api.SystemInfo {
	return api.SystemInfo{
		EngineVersion:                engineVersion(),
		GoVersion:                    runtime.Version(),
		DeploymentName:               cfg.deployment.Name,
		BuildID:                      cfg.deployment.BuildID,
		PayloadEncryptionEnabled:     cfg.payload.on(),
		PayloadEncryptionUnavailable: cfg.payload.status(),
		ArtifactBackend:              artifactCfg.Backend,
		ArtifactLocation:             artifactLocation(artifactCfg),
		TemporalAddress:              cfg.temporalAddress,
	}
}

// engine.TemporalRunReader satisfies both cluster seams archive's retention
// machinery needs, over the same Temporal client every other read on it
// already uses — never a second, parallel connection.
var (
	_ archivecleanup.RetentionAdmin = (*engine.TemporalRunReader)(nil)
	_ archivecleanup.RunRetirer     = (*engine.TemporalRunReader)(nil)
)

// applyConfigFile is main()'s entire configuration-file mechanism
// (docs/DEPLOY.md §1), factored out so a test can drive it against fake
// lookup/setenv maps instead of the real process environment —
// cfgfile.Document.Apply calls setenv, and this must not leak into other
// tests' environment. It parses args the same way cfgfile.ParseArgs does,
// loads the file for binary when one was named, and — unless --check was
// given — applies it via setenv before returning, so loadConfig(), called
// right after, sees exactly what the file set with the environment's own
// values always winning (cfgfile.Document.Apply's whole precedence rule).
// --check itself never calls Apply: it reports origins against the
// environment as main found it, matching cfgfile.Document.Effective's own
// tests (internal/config/effective_test.go), never against an environment
// this call had already mutated.
//
// The two error shapes main must tell apart are distinguished by the
// returned doc and path: doc == nil && path == "" is a usage error (a bad
// flag, or --check with no file named) — exit 2, print err.Error() verbatim.
// Anything else is a bad file or a setenv failure — exit 1, prefixed
// "ork: " (the loader already prefixes "config:").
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

func main() {
	// Undumpable first, before the configuration file, which may name secret
	// files, is read (internal/procguard). process.allow_debug undoes it once
	// the configuration is applied.
	hardenErr := procguard.Harden()
	// --defaults needs no config file, no environment, and nothing else
	// this func does below: print config.RenderDefaults() and stop, before
	// applyConfigFile's own cfgfile.ParseArgs call (which also sees this
	// flag but, per its own doc, otherwise ignores it) does anything that
	// could fail on a bad --config path irrelevant to this request.
	// `ork --set-mode-record MODE --reason TEXT [--force] [--orker-attestation RUNG]` is the way back
	// from a mode record no engine can read (docs/AUTHENTICATION.md); its
	// arguments are taken out before the configuration's are parsed.
	modeArgs, args, modeArgsErr := splitSetModeRecord(os.Args[1:])
	if modeArgsErr != nil {
		fmt.Fprintf(os.Stderr, "ork: %v\n", modeArgsErr)
		os.Exit(2)
	}
	activateArgs, args, activateArgsErr := splitActivateClaimProtocol(args)
	if activateArgsErr != nil {
		fmt.Fprintf(os.Stderr, "ork: %v\n", activateArgsErr)
		os.Exit(2)
	}
	requested, argsErr := cfgfile.ParseArgs(args, os.LookupEnv)
	if argsErr == nil && requested.Defaults {
		fmt.Print(cfgfile.RenderDefaults())
		os.Exit(0)
	}
	// --version asks nothing of the configuration or the cluster, for the
	// same reason.
	if argsErr == nil && requested.Version {
		if err := buildinfo.Write(os.Stdout, "ork", engineVersion(), commit); err != nil {
			fmt.Fprintf(os.Stderr, "ork: %v\n", err)
			os.Exit(1)
		}
		os.Exit(0)
	}

	// The configuration file, if any, is resolved before loadConfig reads a
	// single environment variable — see applyConfigFile — so every existing
	// *FromEnv reader below (loadConfig included) works unchanged whether its
	// value came from a file or, as always, straight from the environment.
	cfgDoc, cfgPath, cfgCheck, cfgSet, err := applyConfigFile(
		args, cfgfile.BinaryOrk, os.LookupEnv, os.Setenv)
	if err != nil {
		if cfgDoc == nil && cfgPath == "" {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Fprintf(os.Stderr, "ork: %v\n", err)
		os.Exit(1)
	}
	if cfgCheck {
		fmt.Print(cfgDoc.Effective(cfgfile.BinaryOrk, os.LookupEnv))
		sources, err := eventSourceSettingsFor(cfgDoc.Apply, os.LookupEnv)
		if err != nil {
			fmt.Fprintf(os.Stderr, "ork: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(eventSourceCheckLines(sources))
		os.Exit(0)
	}

	// --healthcheck asks this process's own running copy, over the admin
	// listener, whether it is ready (docs/DEPLOY.md, "Health checks"). It comes
	// after the configuration file is applied, because ORK_ADMIN_ADDR may have
	// come from the file, and before loadConfig or any boot step: it starts
	// nothing, and the exit status is the answer.
	if argsErr == nil && requested.Healthcheck {
		os.Exit(healthcheck.Run(context.Background(), "ork", os.Getenv, os.Stdout, os.Stderr))
	}

	cfg := loadConfig()
	// Telemetry configuration is resolved BEFORE the process logger exists,
	// even though every other config error is reported through that logger:
	// the logger's own encoding (text vs json, its level, whether OTLP logs
	// are bridged in) is itself a telemetry setting. Building the logger
	// first would mean rebuilding it the moment telemetry config turned out
	// to say otherwise, and a malformed OTEL_* variable would then be
	// reported through a logger that config never actually asked for.
	tcfg, sinks, err := telemetry.Boot(telemetry.ServiceEngine, telemetry.ResourceAttrs(
		engineVersion(), cfg.deployment.Name, cfg.deployment.BuildID, cfg.temporalNamespace)...)
	if err != nil {
		fallback := slog.New(slog.NewTextHandler(os.Stderr, nil))
		fallback.Error("ork stopped", "error", err)
		os.Exit(1)
	}
	logger := telemetry.NewLogger(tcfg, sinks.Default(), os.Stderr)
	// Attached as soon as the logger exists, so a namespace naming a sink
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
	if err := procguard.Settle(os.Getenv, logger, hardenErr); err != nil {
		logger.Error("ork stopped", "error", err)
		os.Exit(1)
	}
	if modeArgs.requested {
		if err := runSetModeRecord(modeArgs, cfg.auth, logger); err != nil {
			logger.Error("ork --set-mode-record changed nothing", "error", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if activateArgs.requested {
		if err := runActivateClaimProtocol(context.Background(), activateArgs, cfg, sinks, logger); err != nil {
			logger.Error("ork --activate-idempotency-protocol changed nothing", "error", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if err := run(logger, tcfg, sinks, cfg); err != nil {
		logger.Error("ork stopped", "error", err)
		os.Exit(1)
	}
}

// runSetModeRecord opens only what the command needs: the engine's own
// bucket, for the record and its audit trail.
func runSetModeRecord(a setModeRecordArgs, auth authConfig, logger *slog.Logger) error {
	ctx := context.Background()
	storeCfg := artifacts.ConfigFromEnv()
	auditStore, err := artifacts.NewAuditStore(ctx, storeCfg)
	if err != nil {
		return fmt.Errorf("open audit store: %w", err)
	}
	compile := func(rung string) (*artifacts.OrkerAttestationMember, error) {
		m, _, err := authn.CompileAttestationMember(rung, auth.orkers, auth.issuers, engine.ConfigDigest)
		return m, err
	}
	return setModeRecord(ctx, a, storeCfg, api.NewAuditRecorder(auditStore, nil, logger, nil), os.Stdout, logger, compile)
}

// queues names every Temporal queue this engine touches. It exists because
// which queue carries what is an operational claim (docs/DEPLOY.md §2), and a
// claim that lives only in a comment and a log line can be wrong unnoticed:
// the run worker polls task.DefaultQueue, ALWAYS, and ORK_ORKER_QUEUE moves
// task EXECUTION only. Naming the split lets a test hold the runbook to it.
type queues struct {
	// run carries RunWorkflow, the idempotency claims and schedule fires: the
	// engine's own workflows, hosted by every replica of a release. Fixed, because a run
	// belongs to the engine, not to whichever Orker pool executes its tasks.
	run string
	// events carries PublishEvent, engine-internal so no Orker receives it.
	events string
	// orker is where task activities are dispatched — the one an operator
	// moves with ORK_ORKER_QUEUE to reach a dedicated Orker pool.
	orker string
	// binding is a refused ORK_ORKER_POOL/ORK_ORKER_QUEUE pair, carried here
	// so one call answers "may this process boot on these channels".
	binding error
}

func queuesFor(cfg config) queues {
	return queues{
		run:     task.DefaultQueue,
		events:  engine.EventQueue,
		orker:   cfg.orkerQueue,
		binding: cfg.poolErr,
	}
}

// validate refuses a configuration whose task execution channel is a queue the
// engine keeps for itself, or whose two variables disagree about which channel
// that is.
//
// Only the event queue qualifies as reserved. ORK_ORKER_QUEUE=ork-tasks is the
// ordinary default, where one queue carries the engine's workflows and its
// tasks; but ORK_ORKER_QUEUE=ork-engine-events points every task activity at
// the queue that carries PublishEvent, so tasks would be dispatched to the
// projection worker and `pool: main` would name the engine's own internals.
// Refusing at boot is what makes task.QueueForPool's promise — no pool reaches
// the event queue — true of a running deployment and not just of a named pool:
// the function is handed the channel, it does not choose it.
//
// task.ResolvePoolBinding refuses the same channel one layer earlier, which is
// what catches it when ORK_ORKER_POOL is how the operator spelled it. Both are
// kept: the resolution refuses what it can name, and this refuses the channel
// whatever produced it.
func (q queues) validate() error {
	if q.binding != nil {
		return q.binding
	}
	if q.orker == q.events {
		return fmt.Errorf("ORK_ORKER_QUEUE=%q is the engine's own event queue, "+
			"which carries %s; point it at a queue Orkers poll for task execution",
			q.orker, engine.ActivityPublishEvent)
	}
	return nil
}

// runWorkerOptions configures the worker that hosts RunWorkflow and the
// idempotency claims. It carries the deployment identity, because the run
// workflow is what a version pins: an in-flight run must keep executing on the
// build that started it.
func runWorkerOptions(cfg config) worker.Options {
	return cfg.deployment.Apply(worker.Options{
		DisableRegistrationAliasing: true,
		LocalActivityWorkerOnly:     true,
		// A pin's creation request carries its run's fairness key only
		// through these (engine.RunWorkerInterceptors).
		Interceptors: engine.RunWorkerInterceptors(),
	})
}

// eventWorkerOptions configures the projection worker, and deliberately does
// NOT version it — which is why it ignores the config it is handed.
//
// PublishEvent carries no run semantics: it writes the read model and the
// archive from arguments the workflow already computed. It must stay
// executable by ANY live replica whatever version that replica is, which is
// what keeps a run readable from every replica. With no versioned
// poller on ork-engine-events, Temporal's pinned-activity exception clause
// routes these activities to that queue's own current version — the
// unversioned pollers. The rollout integration test asserts exactly this: a
// v1-pinned run's remaining events are published by a replica that came up
// after v1 stopped projecting.
func eventWorkerOptions(config) worker.Options {
	return worker.Options{
		DisableRegistrationAliasing: true,
		DisableWorkflowWorker:       true,
	}
}

// installServerShutdownContext gives all HTTP handlers a shared lifetime and
// cancels it when Shutdown begins. Long-lived Connect and WebSocket streams
// then return before http.Server waits for active connections to drain, and
// the cause tells them to answer that the replica is stopping, not that they
// reached their end.
func installServerShutdownContext(server *http.Server) context.CancelFunc {
	handlerCtx, cancel := context.WithCancelCause(context.Background())
	server.BaseContext = func(net.Listener) context.Context { return handlerCtx }
	server.RegisterOnShutdown(func() { cancel(api.ErrEngineStopping) })
	return func() { cancel(nil) }
}

// bindAndServe binds server.Addr synchronously — so a port already in use,
// or any other bind failure, comes back as an error naming the address
// before the caller can act on it — then serves on a background goroutine
// exactly as server.ListenAndServe would, reporting its outcome onto
// serverErr the same way ListenAndServe's error would have. It exists so a
// caller can safely mark the process ready immediately after it returns: the
// listener already holds the port by then, which a bare `go
// server.ListenAndServe()` never guaranteed.
func bindAndServe(server *http.Server, logger *slog.Logger, serverErr chan<- error) (net.Listener, error) {
	ln, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", server.Addr, err)
	}
	// The address the listener holds, which a port of 0 leaves to the kernel:
	// whoever started this process reads where it listens from its own log.
	bound := ln.Addr().String()
	logger.Info("api listener ready", "addr", bound)
	go func() {
		logger.Info("serving connect api, websocket bridge, webhooks and triggers",
			"addr", bound, "tls", server.TLSConfig != nil, "webhooks", api.WebhookCollectionPath,
			"triggers", api.TriggerInvokePath)
		if err := api.Serve(server, ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
			return
		}
		serverErr <- nil
	}()
	return ln, nil
}

// checkStoreCredentials stops the boot on object-store credentials the engine
// could never sign with: half a key, or no key and nothing in the default
// credential chain. The engine's store is S3 whatever the artifact backend says
// (openOrkflowStore), so it is always asked. Only the credential's source is
// logged, never the credential.
func checkStoreCredentials(ctx context.Context, logger *slog.Logger) error {
	source, err := artifacts.ResolveS3Credentials(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return err
	}
	logger.Info("object store credentials resolved", "source", source)
	return nil
}

// openOrkflowStore connects the engine to the bucket that holds orkflow
// definitions and reloads the catalog from it.
//
// The reload is the restart path: the store keeps no cache, so listing it here
// both proves the bucket is reachable before the API accepts an apply and logs
// exactly which orkflows this engine came up with. An unreachable bucket is
// fatal — an engine that cannot read orkflows cannot run them, and there is no
// in-memory copy to answer from.
func openOrkflowStore(ctx context.Context, logger *slog.Logger) (*artifacts.S3OrkflowStore, error) {
	cfg := artifacts.ConfigFromEnv()
	store, err := artifacts.NewS3OrkflowStore(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open orkflow store: %w", err)
	}
	// The list is the whole of a boot's wait on the bucket, so its duration is
	// logged: a slow boot then names the read that stalled, not just "slow".
	listStart := time.Now()
	stored, err := store.List(ctx, artifacts.DefaultNamespace)
	if err != nil {
		return nil, fmt.Errorf("reload orkflows from %s (endpoint %s): %w",
			store.Location(), cfg.S3Endpoint, err)
	}
	listTook := time.Since(listStart)
	// A refused apply's rollback and a promotion run here, and rely on two
	// conditional answers of the store (docs/STORAGE.md, "What the store must
	// honour"). They are asked before the API accepts an apply, as every Orker
	// asks them at its boot: a store that answers one wrongly would let a
	// rollback remove another apply's version.
	if err := store.ProbeConditionalAnswers(ctx); err != nil {
		return nil, fmt.Errorf("the object store at %s (endpoint %s) cannot keep orkflows: %w",
			store.Location(), cfg.S3Endpoint, err)
	}
	// The one object an Orker's storage scope check tries to read
	// (docs/DEPLOY.md, "An Orker's own storage credential"): a credential that
	// can read it reaches the control plane.
	// It decides nothing, so a store that will not take it is a warning: the
	// Orkers' checks then skip the read, and say nothing of a reader.
	if err := store.EnsureScopeSentinel(ctx); err != nil {
		logger.Warn("the storage scope check's sentinel could not be written; Orkers' checks skip the read it serves",
			"store", store.Location(), "error", err)
	}
	// The boot log names the default namespace's catalog. It is a reachability
	// check and a human breadcrumb, not an inventory: listing every namespace
	// at boot would scan the whole prefix to log something nobody reads.
	logger.Info("reloaded orkflows from durable store",
		"store", store.Location(),
		"endpoint", cfg.S3Endpoint,
		"namespace", artifacts.DefaultNamespace,
		"orkflows", len(stored),
		"names", orkflowNames(stored),
		"list_took", listTook.Round(time.Millisecond).String())
	return store, nil
}

// orkflowNames renders a catalog as name@version, for the boot log line.
func orkflowNames(stored []*orkstackv1.Orkflow) []string {
	names := make([]string, 0, len(stored))
	for _, wf := range stored {
		names = append(names, wf.GetName()+"@"+wf.GetVersion())
	}
	return names
}

// openNamespaceStore connects the engine to the registry that holds namespace
// documents: pool defaults and allow-lists.
//
// It is opened at boot for the same reason the orkflow store is — an engine
// that cannot read a namespace cannot decide where a task runs, and answering
// from a built-in default would silently ignore an operator's allow-list. The
// default namespace resolves whether or not a document was ever written, so a
// fresh deployment needs no bootstrap step.
func openNamespaceStore(ctx context.Context, logger *slog.Logger) (*artifacts.S3NamespaceStore, error) {
	cfg := artifacts.ConfigFromEnv()
	store, err := artifacts.NewS3NamespaceStore(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open namespace registry: %w", err)
	}
	// Timed for the same reason as the Orkflow store's list above.
	listStart := time.Now()
	registered, err := store.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("read namespaces from %s (endpoint %s): %w",
			store.Location(), cfg.S3Endpoint, err)
	}
	listTook := time.Since(listStart)
	names := make([]string, 0, len(registered))
	for _, ns := range registered {
		names = append(names, ns.GetName())
	}
	logger.Info("namespace registry ready",
		"store", store.Location(), "namespaces", len(registered), "names", names,
		"list_took", listTook.Round(time.Millisecond).String())
	return store, nil
}

// The refusal counter's seam is satisfied by shape (internal/telemetry does
// not import internal/engine), so a signature drift must fail the build here
// rather than a test.
var _ engine.AdmissionObserver = (*telemetry.EngineObserver)(nil)

// wireEventObserver decides whether the engine's telemetry observer is wired
// into the projection worker and the API. It is gated on SignalsEnabled, not
// Enabled: ORK_ADMIN_ADDR alone must not change a single thing about
// lifecycle logging, only whether /healthz, /readyz and /metrics answer.
func wireEventObserver(tcfg telemetry.Config) bool {
	return tcfg.SignalsEnabled()
}

// warnUndeclaredNamespaceSinks cross-checks every registered namespace's
// telemetry policy against the sinks this deployment actually declared: a
// namespace naming a sink ORK_TELEMETRY_SINKS does not carry is not a boot
// failure — its records are dropped and counted at run time
// (ork.telemetry.records_dropped, reason sink_unknown) — but it is a
// misconfiguration an operator should learn about before a run's telemetry
// goes nowhere, so one Warn is logged per such namespace.
//
// A store error here is itself only a Warn: this check is a best-effort
// cross-reference, and telemetry must never fail the deployment (§11).
func warnUndeclaredNamespaceSinks(
	ctx context.Context, logger *slog.Logger, namespaces artifacts.NamespaceStore, sinks *telemetry.Sinks,
) {
	registered, err := namespaces.List(ctx)
	if err != nil {
		logger.Warn("cross-check namespace telemetry sinks: list namespaces failed", "error", err)
		return
	}
	known := sinks.Names()
	for _, ns := range registered {
		sink := ns.GetTelemetry().GetSink()
		if sink == "" || sinks.Has(sink) {
			continue
		}
		logger.Warn("namespace names a telemetry sink this deployment does not declare; its records are dropped",
			"namespace", ns.GetName(), "sink", sink, "known_sinks", known)
	}
}

// traceAPIRequest is apiHandler's otelhttp filter: it reports whether a
// request should carry a span and an http.server.request.duration sample.
// Only the API's own request/response routes are traced — the paths
// webui.Reserved claims for it — minus the WebSocket routes:
//
//   - a WebSocket upgrade's ServeHTTP blocks for the life of the connection,
//     so tracing it would produce a span, and a duration sample, as long as
//     the viewer keeps the run's log stream open, describing a browsing
//     session, not a request;
//   - the web UI's files (everything else on this listener) are not API
//     requests: one page load's thirty asset fetches would swamp the API's
//     latency metrics with static-file timings.
func traceAPIRequest(r *http.Request) bool {
	return webui.Reserved(r.URL.Path) && !strings.HasPrefix(r.URL.Path, wsPathPrefix)
}

// wsPathPrefix is the prefix common to every WebSocket upgrade route NewMux
// registers (internal/api/server.go): "/ws/runs/{id}" and
// api.TaskLogSocketPath ("/ws/runs/{id}/tasks/{task}/logs") both start with
// it. internal/api exports no constant naming just the prefix, so this
// literal has to stay in lockstep with NewMux's own routes by hand.
const wsPathPrefix = "/ws/"

// apiHandler wraps mux with OpenTelemetry HTTP instrumentation when traces or
// metrics are on, so a request into the Connect API and WebSocket bridge
// carries a span and RED metrics on the same default-sink providers every
// other process-level signal uses. With both off it returns mux itself,
// unchanged — the zero-config path serves the exact *http.ServeMux this
// binary always served, not a handler wrapping one. traceAPIRequest keeps the
// two long-lived WebSocket routes and the web UI's files out of tracing and
// metrics regardless: see its doc comment.
func apiHandler(tcfg telemetry.Config, sinks *telemetry.Sinks, mux *http.ServeMux) http.Handler {
	if !tcfg.TracesEnabled() && !tcfg.MetricsEnabled() {
		return mux
	}
	return otelhttp.NewHandler(mux, "orkstack.api",
		append(telemetry.InboundHTTPOptions(sinks.Default()), otelhttp.WithFilter(traceAPIRequest))...)
}

func run(logger *slog.Logger, tcfg telemetry.Config, sinks *telemetry.Sinks, cfg config) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// The admin listener opens before the Temporal dial, so /healthz answers
	// during boot rather than only once the workers and the API are up —
	// exactly when a slow S3 or Temporal endpoint most needs a liveness probe
	// that already responds. It is wired to the default sink only: /healthz,
	// /readyz and /metrics describe this process, never a namespace's own
	// destination.
	adminAddr, stopAdmin, err := telemetry.StartAdmin(tcfg, sinks.Default(), logger)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := stopAdmin(shutdownCtx); err != nil {
			logger.Warn("admin listener shutdown", "error", err)
		}
	}()
	// Registered here, before the worker Stop defers below, so it runs AFTER
	// them: defers are LIFO, and every sink must keep flushing while the
	// workers still hold in-flight spans and metrics, not before.
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := sinks.Shutdown(shutdownCtx); err != nil {
			logger.Warn("telemetry shutdown", "error", err)
		}
	}()
	telemetry.LogBoot(logger, tcfg, sinks, adminAddr)

	// Refuse malformed contract-limit configuration before opening any
	// infrastructure. Silently substituting a default would make an operator
	// believe a ceiling is active when the process discarded it.
	if cfg.limitsErr != nil {
		return cfg.limitsErr
	}
	if cfg.authErr != nil {
		return cfg.authErr
	}
	if cfg.providersErr != nil {
		return cfg.providersErr
	}
	if err := cfg.auth.checkBoot(tcfg.AdminAddr, tcfg.PprofEnabled); err != nil {
		return err
	}
	if cfg.identityErr != nil {
		return cfg.identityErr
	}
	if err := cfg.identity.checkBoot(artifacts.ConfigFromEnv().Backend, cfg.auth.mode); err != nil {
		return err
	}
	if err := checkAttesting(cfg.auth, cfg.identity); err != nil {
		return err
	}
	if err := cfg.identity.checkCopyFile(); err != nil {
		return err
	}
	if cfg.payloadErr != nil {
		return cfg.payloadErr
	}
	if keys := cfg.payload.engineKeys(); keys != nil {
		logger.Info("payload encryption is enabled: this engine holds the engines' payload keys", "key_ids", keys.IDs())
		// The text of an error withheld from the cluster stays on this host.
		payloadcrypt.SetErrorLog(telemetry.NewLocalLogger(tcfg, os.Stderr))
	}
	// Fail on a deployment identity the cluster would reject later, while the
	// error can still name the variable that caused it.
	if err := cfg.deployment.Validate(); err != nil {
		return err
	}
	// Fail on a pool and a raw execution channel that disagree, for the same
	// reason: an engine dispatching to one channel while its Orkers poll
	// another strands every run in RUNNING with nothing to say why
	// (AGENTS.md §11.1).
	if cfg.poolErr != nil {
		return cfg.poolErr
	}
	// A malformed ORK_ACTIVITY_CATALOG is a boot failure for the same reason:
	// an engine that cannot read its catalog would refuse every `uses: shell`
	// as an unknown activity, which reads as the author's mistake rather than
	// the operator's.
	if cfg.catalogErr != nil {
		return cfg.catalogErr
	}
	// The UI is resolved before anything dials out, so a directory that is
	// not a UI build stops the boot with the variable named, rather than an
	// engine that answers every page with a 404.
	if cfg.uiErr != nil {
		return cfg.uiErr
	}
	if cfg.listenerErr != nil {
		return cfg.listenerErr
	}
	switch why := cfg.payload.status(); {
	case !cfg.payload.enabled || why == "":
	case cfg.payload.on():
		logger.Info("payload encryption is on, and no namespace may select a key", "reason", why)
	case cfg.payload.engineKeys() != nil:
		logger.Warn("payload encryption is unavailable: no run starts encrypted and no namespace may select a key; this engine holds its keys only to read runs already encrypted", "reason", why)
	default:
		logger.Warn("payload encryption is unavailable: no run starts encrypted and no namespace may select a key", "reason", why)
	}
	ui, uiSource, err := uiHandler(cfg.ui)
	if err != nil {
		return err
	}
	logger.Info("web UI", "source", uiSource, "dir", cfg.ui.dir)

	if err := checkStoreCredentials(ctx, logger); err != nil {
		return err
	}
	namespaces, err := openNamespaceStore(ctx, logger)
	if err != nil {
		return err
	}
	// Cheap, so it always runs rather than only when a sink is configured:
	// a namespace's stored policy can name a sink this deployment dropped
	// from ORK_TELEMETRY_SINKS since it was set, and that should surface
	// even on a deployment that otherwise declares none at all.
	warnUndeclaredNamespaceSinks(ctx, logger, namespaces, sinks)

	// Same reason: an execution channel that is one of the engine's own queues
	// is refused here, where the error can name the variable, rather than at
	// the first task dispatch.
	if err := queuesFor(cfg).validate(); err != nil {
		return err
	}

	orkflows, err := openOrkflowStore(ctx, logger)
	if err != nil {
		return err
	}

	temporalClient, clusterIdentity, dialedKeys, err := connectTemporal(ctx, cfg, sinks, logger, nil)
	if err != nil {
		return err
	}
	defer temporalClient.Close()
	if !cfg.manageNamespace {
		if err := task.CheckNamespace(ctx, temporalClient, cfg.temporalNamespace); err != nil {
			return err
		}
	} else if err := task.EnsureNamespace(ctx, temporalClient, cfg.temporalNamespace); err != nil {
		return err
	}
	// A namespace registered a moment ago is not yet seen by the cluster's
	// operator service. Registering the index against it then fails, and an
	// engine that boots unindexed starts runs without the namespace attribute
	// that every indexed replica's scoped reads select on. The wait and the
	// three registrations share one deadline: with several frontends, one may
	// still answer NotFound after another saw the namespace, and each
	// registration keeps asking under it.
	indexCtx, cancelIndex := context.WithTimeout(ctx, task.NamespaceVisibleTimeout)
	defer cancelIndex()
	if err := task.WaitNamespaceVisible(indexCtx, temporalClient, cfg.temporalNamespace); err != nil {
		return err
	}
	ensureIndex := task.EnsureSearchAttributes
	if !cfg.manageNamespace {
		ensureIndex = task.CheckSearchAttributes
	}
	// Payload encryption's required attribute is asked for once its setting
	// is wired (E105); until then no engine needs it.
	// With payload encryption on, the engines' key attribute is required:
	// open sealed runs are counted by it (docs/PAYLOAD_ENCRYPTION.md).
	index, err := ensureIndex(indexCtx, temporalClient, cfg.temporalNamespace, logger, task.IndexOptions{PayloadEncryption: cfg.payload.engineKeys() != nil})
	if err != nil {
		return err
	}
	// The concurrency census schedule: created by any replica that finds it
	// absent, updated only when its settings differ (E88 §22.6). It only
	// reports, so a failure here never stops the boot: it is retried in the
	// background until it succeeds or the engine stops.
	go ensureCensusSchedule(ctx, logger, temporalClient, cfg.censusSettings)
	logger.Info("connected to temporal",
		"address", cfg.temporalAddress, "namespace", cfg.temporalNamespace,
		"run_namespace_index", index.Namespace,
		"run_origin_index", index.Origin,
		"run_root_index", index.Root,
		"run_paused_index", index.Paused,
		"results_recorded_index", index.ResultsRecorded,
		"payload_engine_key_index", index.PayloadEngineKey,
		"concurrency_index", index.Limits())

	// Every read is answered by Temporal and the archive (AGENTS.md §7), so
	// the bus and the store are write-side helpers here: each forgets a run
	// a while after it finished instead of holding it until restart.
	bus := engine.NewEventBus().WithTerminalRetention(engine.ProjectionRetention)
	runs := engine.NewRunStore().WithTerminalRetention(engine.ProjectionRetention)

	// Webhooks: registrations live in the same shared object store as every
	// other control-plane record. The registry reads that store on every
	// management operation and delivery lookup, so replicas and restarts see
	// the same subscriptions without a startup cache.
	webhookStore, err := artifacts.NewWebhookStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open webhook store: %w", err)
	}
	// Webhooks call public addresses only, besides the networks the operator
	// lists (webhooks.allowed_networks): checked when a subscription is
	// registered and again at every connection a delivery makes.
	if cfg.webhookNetworksErr != nil {
		return cfg.webhookNetworksErr
	}
	webhookPolicy := webhooks.NewDestinationPolicy(cfg.webhookNetworks)
	for _, wide := range webhooks.WholeFamilyNetworks(cfg.webhookNetworks) {
		logger.Warn("ORK_WEBHOOK_ALLOWED_NETWORKS (webhooks.allowed_networks) admits a whole address family, "+
			"so webhooks can reach loopback, link-local and private addresses of it", "entry", wide.String())
	}
	webhookRegistry := webhooks.NewDurableRegistry(webhookStore, webhooks.WithDestinationPolicy(webhookPolicy))
	// Delivery records: one immutable object per SETTLED delivery, written by
	// the delivery's settle step, in the same shared object store, so any
	// replica lists a delivery another replica made. It is a log, never a
	// queue: nothing reads a record to decide what to send. A store that
	// cannot be opened stops the boot; a write that keeps failing is retried
	// under the delivery's policy and then only logged, and never changes a
	// delivery's outcome.
	deliveryStore, err := artifacts.NewDeliveryStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open delivery record store: %w", err)
	}
	deliveryRecorder := api.NewDeliveryRecorder(deliveryStore, logger)
	var webhookMetrics atomic.Pointer[telemetry.WebhookMetrics]
	// Delivery bodies: the signed body of each delivery still being sent, so
	// whichever replica runs an attempt sends the bytes the queuing replica
	// signed. The delivery's last step deletes its body.
	deliveryBodies, err := artifacts.NewDeliveryBodyStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open webhook delivery body store: %w", err)
	}
	// Each delivery is a workflow of its own, so Temporal retries it and it
	// outlives this replica (engine.WebhookDeliveryWorkflow).
	webhookDispatcher := webhooks.NewDispatcher(webhooks.DispatcherOptions{Policy: webhookPolicy})
	// The launcher's fleet check (Capabilities) is set once the release
	// cluster is built, below, before any worker or listener starts.
	webhookLauncher := engine.NewWebhookLauncher(temporalClient, task.DefaultQueue, deliveryBodies,
		engine.DefaultWebhookDeliveryPolicy())
	webhookLauncher.Logger = logger
	webhookNotifier := webhooks.NewNotifier(
		webhookRegistry,
		webhookDispatcher,
		webhooks.NotifierOptions{
			Logger:   logger,
			Launcher: webhookLauncher,
			Record:   deliveryRecorder.RecordContext,
			// The webhook metrics are built once the policy cache is, below;
			// until then a delivery not queued is logged only.
			OnNotQueued: func(ctx context.Context, namespace, reason string) {
				webhookMetrics.Load().NotQueued(ctx, namespace, reason)
			},
			OnWithheld: func(ctx context.Context, namespace, reason string) {
				webhookMetrics.Load().Withheld(ctx, namespace, reason)
			},
		},
	)
	webhookActivities := engine.NewWebhookDeliveryActivities(deliveryBodies, webhookRegistry, webhookDispatcher,
		webhookNotifier, logger)
	runNotifier := api.NewWebhookNotifier(webhookNotifier, logger)

	// Triggers: the inbound mirror of the webhooks above, in the same shared
	// object store and read on every management call and every invoke, so a
	// trigger created through one replica starts runs through any of them.
	triggerStore, err := artifacts.NewTriggerStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open trigger store: %w", err)
	}
	// Event sources: their documents in the same shared store, and the
	// deployment's event_sources.* settings, refused at boot when one is
	// out of its range.
	eventSourceSettings, err := eventsources.SettingsFromEnv(os.LookupEnv)
	if err != nil {
		return err
	}
	warnEventSourceOptIn(logger, eventSourceSettings)
	sourceIdentityWhy := sourceIdentityUnavailable(cfg.identity, eventSourceSettings)
	if sourceIdentityWhy != "" {
		logger.Error("event sources that declare identities cannot run on this deployment; every other source runs",
			"reason", eventsources.ReasonSourceIdentityUnavailable, "why", sourceIdentityWhy)
	}
	eventSourceStore, err := artifacts.NewEventSourceStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open event source store: %w", err)
	}
	// What only engines record about a source's instances: the attempts that
	// confirmed, and that a source was deleted.
	eventSourceInstances, err := artifacts.NewEventSourceInstanceStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open event source instance store: %w", err)
	}
	// Which run each message of a source has, and what Orkers staged for
	// one that has none yet.
	messageClaims, err := artifacts.NewMessageClaimStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open message claim store: %w", err)
	}
	eventSourceRecords, err := artifacts.NewEventSourceRecordStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open event source record store: %w", err)
	}
	// Schedule records: who bound each schedule and the consent they gave,
	// beside what the cluster's schedule submits. Configuration the API
	// keeps; the schedule itself is the cluster's.
	scheduleBindings, err := artifacts.NewScheduleBindingStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open schedule record store: %w", err)
	}
	// The immutable ids of namespaces and Orkflows, each bound to one
	// incarnation, that a binding is pinned to (docs/ACCESS.md, "Pinned
	// bindings").
	incarnations, err := artifacts.NewIncarnationStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open the id store: %w", err)
	}
	// The identity signing keys: published, the document read each minute
	// (docs/TASK_IDENTITY.md). Nil when identity.signing.key_files is empty;
	// with no identity.issuer they sign no token and serve nothing.
	// ork.identity.keys_copy_stale: each refresh after which the keys'
	// copy is too old to decide from.
	identityMetrics, err := telemetry.NewIdentityMetrics(sinks.Default())
	if err != nil {
		return err
	}
	issuer, err := setupIssuer(ctx, cfg.identity, artifacts.ConfigFromEnv(), sdkIdentity(), cfg.auth.clockSkew, identityMetrics, logger)
	if err != nil {
		return err
	}
	// The control-plane audit trail: one immutable record per write RPC, in
	// the same shared object store, so any replica lists a write another
	// replica recorded. A deployment that cannot open it does not boot — the
	// same footing as the trigger store above. A failed WRITE later is only
	// logged and counted (internal/api/audit.go).
	auditStore, err := artifacts.NewAuditStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open audit store: %w", err)
	}
	defer func() {
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), webhookDrainTimeout)
		defer cancelDrain()
		if err := webhookNotifier.Wait(drainCtx); err != nil {
			logger.Warn("webhook deliveries still in flight at shutdown", "error", err)
		}
	}()

	// Run archive: the record for a finished run. Temporal is the record for a
	// live one (engine.TemporalRunReader below), and the archive outlives its
	// retention, so between them nothing durable lives in this process.
	archiveConfig := artifacts.ConfigFromEnv()
	archiveStore, err := artifacts.NewRunArchive(archiveConfig)
	if err != nil {
		return err
	}
	// A run has an archive for each of its endings; every store
	// NewRunArchive opens keeps them.
	endings, ok := archiveStore.(artifacts.RunEndingStore)
	if !ok {
		return fmt.Errorf("the run archive %T keeps one ending a run", archiveStore)
	}
	// What signs and verifies force cancels, and the authentication mode that
	// says what an unsigned record of one counts as.
	deployed := newDeployedMode()
	publishedKeys, err := artifacts.NewPublishedKeysStore(ctx, archiveConfig)
	if err != nil {
		return fmt.Errorf("open the published signing keys: %w", err)
	}
	forceCancels := forceCancelKeys(issuer, publishedKeys, deployed.Mode)
	archive := engine.NewRunArchiver(archiveStore).WithForceCancelVerifier(forceCancels, deployed.Mode)
	logger.Info("run archive ready",
		"backend", archiveConfig.Backend, "location", archiveLocation(archiveConfig))
	// Run snapshots are a platform record, filed under metadata/snapshots
	// beside commits, logs and run bodies — never in the workload artifact
	// namespace — so run-scoped cleanup reclaims them by prefix.
	snapshots, err := artifacts.NewRunSnapshotStore(archiveConfig)
	if err != nil {
		return fmt.Errorf("open snapshot store: %w", err)
	}
	// ResumeRun lists a run's snapshots; every store NewRunSnapshotStore opens
	// can.
	resumeSnapshots, ok := snapshots.(api.ResumeSnapshots)
	if !ok {
		return fmt.Errorf("the snapshot store %T lists no snapshots", snapshots)
	}
	// Each run tree's run-context object is under a prefix of its own in the
	// same store, the one prefix of the two an Orker may read.
	runContexts, err := artifacts.NewRunContextStore(ctx, archiveConfig)
	if err != nil {
		return fmt.Errorf("open run context store: %w", err)
	}
	// engine.definition_by_reference's effective value: on, unset, only
	// where continuation is (docs/DEPLOY.md §1).
	logger.Info("definition by reference", "definition_by_reference", cfg.definitionByReference,
		"explicit", cfg.definitionByReferenceSet, "continuation", cfg.continuation.enabled)
	logger.Info("snapshot overlays", "snapshot_overlays", cfg.snapshotOverlays)
	// The task ceiling as the boot decided it, and what it warns about: a
	// value above the measured maximum, or above the flat-stage bound
	// (docs/DEPLOY.md §5, "Task ceiling and the flat-stage bound").
	logger.Info("task ceiling", "orkflow_max_tasks", cfg.taskCeiling.value, "explicit", cfg.taskCeiling.explicit,
		"measured_max", engine.DefaultOrkflowMaxTasks, "flat_stage_bound", cfg.taskCeiling.flatBound,
		"continuation", cfg.continuation.enabled)
	for _, warning := range cfg.taskCeiling.warnings {
		logger.Warn(warning)
	}
	// The process's one cache of the full snapshots overlays are written
	// against, shared by the activity that writes them, the projection
	// worker and the run reader (docs/DEPLOY.md §5): at most 8 bases or
	// 128 MiB.
	snapshotBases := engine.NewSnapshotBaseCache()

	// Task logs: the chunks an Orker wrote while a task ran. They live in the
	// same bucket, so this engine serves the logs of a run it never started
	// and of one whose Orker has long exited — the same reason the archive is
	// not in this process either.
	logStore, err := artifacts.NewLogStore(archiveConfig)
	if err != nil {
		return err
	}
	logger.Info("task log store ready",
		"backend", archiveConfig.Backend, "location", logLocation(archiveConfig))

	// Task attempts: the record an Orker filed for every try of a task,
	// including the ones Temporal retried away. Same bucket, same
	// ORK_ARTIFACT_BACKEND, no setting of its own — and read here rather than
	// written, so this engine serves the retry history of a run it never
	// started and of an Orker that has long exited.
	attemptStore, err := artifacts.NewAttemptStore(archiveConfig)
	if err != nil {
		return fmt.Errorf("open task attempt store: %w", err)
	}
	// Cached tasks' memos: read (stats) and deleted (purge) here, written by
	// Orkers. Same bucket and backend, no setting of its own.
	memoStore, err := artifacts.NewMemoStore(archiveConfig)
	if err != nil {
		return fmt.Errorf("open cache memo store: %w", err)
	}
	artifactStore, err := artifacts.New(archiveConfig)
	if err != nil {
		return fmt.Errorf("open artifact store: %w", err)
	}
	// The completion records, READ by ExportRunEvidence at the uri a run
	// snapshot recorded, and by a resumed run's read-back (AdoptRecorded). Same bucket and backend the Orker writes
	// them through; the conditional-create boot probe is the Orker's concern
	// and is not run here, because the engine never writes a commit.
	commitStore, err := artifacts.NewCommitStore(ctx, archiveConfig)
	if err != nil {
		return fmt.Errorf("open commit store: %w", err)
	}
	// The idempotency claim-head and activation records (metadata/idempotency/):
	// permanent CAS objects in the deployment's shared bucket, reachable only
	// with an engine credential.
	claimHeads, err := artifacts.NewS3ClaimHeadStore(ctx, archiveConfig)
	if err != nil {
		return fmt.Errorf("open claim head store: %w", err)
	}

	// The read model. Every run read leaves this process: a run's history is
	// its event log, and Temporal hands the same answer to every replica, for
	// runs this one neither started nor projected.
	reader := engine.NewTemporalRunReader(temporalClient).
		WithSnapshotStore(snapshots).
		WithBaseCache(snapshotBases).
		WithEndings(archive).
		WithNamespaceIndex(index.Namespace).
		WithOriginIndex(index.Origin).
		WithRootIndex(index.Root).
		WithPausedIndex(index.Paused).
		WithQueuedIndex(index.Limits()).
		WithResultsRecordedIndex(index.ResultsRecorded).
		WithPayloadEngineKeyIndex(index.PayloadEngineKey).
		// An engine with payload encryption off did not register the attribute;
		// whether another has is asked of the cluster when a count is wanted.
		WithPayloadEngineKeyProbe(func(ctx context.Context) (bool, error) {
			return task.PayloadEngineKeyPresent(ctx, temporalClient, cfg.temporalNamespace)
		}).
		WithForceCancelVerifier(forceCancels, deployed.Mode)
	// An encrypted run is read with its own key, which its memo wraps under
	// the engines' keys (docs/PAYLOAD_ENCRYPTION.md): the keys the client's
	// own converter opens an engine activity's arguments with, one cache.
	var runKeys engine.RunKeySource
	if dialedKeys != nil {
		runKeys = dialedKeys
		reader.WithPayloadKeys(runKeys)
	}

	// The retention policy store and controller: the deployment's maximum run
	// retention (never a user-facing Temporal setting, AGENTS.md §7) and the
	// invariant that keeps the cluster's own retention TTL pinned to that
	// maximum plus an enforcement margin, always at least as generous as any
	// namespace's own run_retention. Built over the same reader as every
	// other cluster read — never a second connection.
	retentionPolicies, err := artifacts.NewS3RetentionPolicyStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open retention policy store: %w", err)
	}
	retention := archivecleanup.NewRetentionController(
		retentionPolicies, reader, cfg.temporalNamespace, cfg.cleanup.RetentionBuffer, logger).
		WithKeyLife(backstopLife(cfg.idempotencyTTL, cfg.gateTunables)).WithObserver(telemetry.NewRetentionObserver(sinks.Default(), logger))
	if !cfg.manageNamespace {
		retention.Unmanaged()
	}
	policy, err := retention.Ensure(ctx)
	if err != nil {
		// Fail closed: an engine that cannot establish the ceiling must not
		// start deleting run history under one it never confirmed.
		var short *archivecleanup.RetentionShortError
		if errors.As(err, &short) {
			return fmt.Errorf("establish retention policy: %w (%s)", err, short.Hint())
		}
		return fmt.Errorf("establish retention policy: %w", err)
	}
	// The image supply-chain floor (docs/DEPLOY.md "Image supply-chain policy"): one settings
	// document beside the retention policy, read at apply, validate and
	// submit. Nothing is materialized at boot — a deployment that never
	// wrote one has the empty policy, which permits what it always did.
	imagePolicies, err := artifacts.NewS3ImagePolicyStore(ctx, artifacts.ConfigFromEnv())
	if err != nil {
		return fmt.Errorf("open image policy store: %w", err)
	}
	logger.Info("retention policy ready",
		"max_run_retention", policy.GetMaxRunRetention().AsDuration(),
		"namespace_retention_enforced", cfg.cleanup.Enabled)

	// Workflow worker: hosts RunWorkflow and the idempotency claims on the
	// engine's own queue — NOT ORK_ORKER_QUEUE, which moves task execution
	// only. Under versioning the two show up separately in
	// `temporal worker deployment describe-version`: this queue as the
	// version's workflow poller, the Orker's as its activity poller.
	q := queuesFor(cfg)
	runWorker := worker.New(temporalClient, q.run, runWorkerOptions(cfg))
	engine.RegisterWorkflows(runWorker)
	snapshotActivities := engine.NewSnapshotActivities(snapshots).WithBaseCache(snapshotBases).
		// A reset run whose base ended with no terminal snapshot ends from
		// the base's archived ending (WriteResumeEnding).
		WithArchivedEndings(archive)
	// The run's own local activities are registered together, once every
	// part exists (engine.RegisterRunActivities, below): its snapshots and
	// continuation objects; a fan-out's count, over the same store
	// internal/api reads artifacts with; a resumed run's reads; a composed
	// task's values; the claims a run tree writes; and the records of a run
	// whose results the engine records.
	// The two local activities of a resumed run (E85): the plan a reset run
	// loads at R, and the read-back of its kept results. Both read what the
	// Orkers committed and ResumeRun recorded; neither writes.
	resumeRecords, err := artifacts.NewRecordStore(ctx, archiveConfig)
	if err != nil {
		return fmt.Errorf("open the resume record store: %w", err)
	}
	resume := engine.NewResumeActivities(commitStore, artifactStore).
		WithHistory(temporalClient.WorkflowService(), cfg.temporalNamespace, resumeRecords).
		WithRecordReads(resumeRecords)
	// The two local activities a composed task and declared outputs use:
	// render engine-side templates over upstream values.json, and store a
	// composed task's values.
	compose := engine.NewComposeActivities(artifactStore)
	// The claims a run tree writes for artifacts its runs pass each other:
	// stat'd in the artifact store, held as markers in the run archive.
	claimer, ok := archiveStore.(engine.ObjectClaimer)
	if !ok {
		return fmt.Errorf("the run archive (%T) cannot write claim markers, so a run tree could pass an "+
			"artifact no marker holds", archiveStore)
	}
	claims := engine.NewArtifactClaimActivities(artifactStore, claimer)
	// The concurrency gates' reads of the cluster, and the census's pass, as
	// local activities of the worker that runs their workflow tasks (E88
	// §5.1.8). The census reports nowhere until the telemetry gauges read it.
	gateActivities := engine.NewGateActivities(temporalClient)
	auditVerified := func() bool { return cfg.auth.enabled() }
	gateActivities.WithResetRecords(auditStore, auditVerified, nil)
	engine.RegisterGateActivities(runWorker, gateActivities)
	// The claim-head release local activity of ClaimHeadWorkflow; the Orker
	// never runs it and its credential cannot reach metadata/idempotency/.
	engine.RegisterClaimActivities(runWorker, claimHeads)
	policyCache := telemetry.NewPolicyCache(ctx, sinks, telemetry.PolicySource{
		List:       namespaces.List,
		Names:      namespaces.ListNames,
		Get:        namespaces.Get,
		IsNotFound: func(err error) bool { return errors.Is(err, artifacts.ErrNotFound) },
	}, logger)
	// The event sources' engine-side metrics: the host service's answers,
	// the pass, the pauses OrkStack writes and what a source's load finds
	// (docs/DEPLOY.md, "Event-source metrics"). Nil records nothing.
	var eventSourceMetrics *telemetry.EventSourceEngineMetrics
	if wireEventObserver(tcfg) {
		eventSourceMetrics = telemetry.NewEventSourceEngineMetrics(sinks.Default(), func(ctx context.Context, namespace string) (*telemetry.Providers, bool) {
			return policyCache.For(ctx, namespace, telemetry.SignalMetrics)
		}, logger)
	}
	// What event sources' workflows ask of the engine that runs their tasks.
	sourcePin := eventsource.Pin(eventSourceSettings.InstanceMaxAge, eventSourceSettings.RestartMaxInterval, eventSourceSettings.Readmit)
	sourceStarter := &engine.SourceStarter{Client: temporalClient, Tombstoned: eventSourceInstances.Tombstoned, Namespaces: namespaces, DefaultQueue: cfg.orkerQueue,
		Pin: sourcePin, Versioned: cfg.deployment.BuildID != "", Runs: sourcesRun(eventSourceSettings, cfg), Logger: logger}
	// Its hold-down check is set below, once the instance mint is wired,
	// before the worker starts.
	sourceWorker := &engine.SourceWorker{Documents: eventSourceStore, Records: eventSourceInstances, Namespaces: namespaces,
		DefaultQueue: cfg.orkerQueue, MaxEvents: cfg.historyMaxEvents, MaxBytes: cfg.historyMaxBytes, Now: time.Now, Logger: logger,
		Pin: sourcePin, Observer: eventSourceMetrics}
	engine.RegisterSourceActivities(runWorker, sourceWorker)
	concurrencyGauges := telemetry.NewConcurrencyGauges(sinks.Default(), cfg.censusSettings.Interval,
		cfg.censusSettings.Timeout, !index.Limits(), logger)
	engine.RegisterCensusActivities(runWorker, engine.NewCensusActivities(temporalClient, censusSink{gauges: concurrencyGauges}))

	// The engine's telemetry observer: a run's spans, metrics and one log
	// line per lifecycle event, routed per-run to whatever sink
	// run.GetTelemetry() names. Built unconditionally — SetupSinks' own
	// zero-config Sinks builds it against noop instruments at no real cost —
	// but wired into the projection worker and the API only when telemetry
	// is actually on, so the byte-identical zero-config activity wiring this
	// binary always had is untouched.
	observer, err := telemetry.NewEngineObserverForSinks(sinks, logger)
	if err != nil {
		return err
	}
	// The policy cache: which sink each namespace's records go to, for the
	// namespaced records no run selection names (a continuation). It loads
	// before this engine serves, bounded; past the bound the engine starts
	// and those records are dropped as unrouted until a refresh succeeds
	// (docs/DEPLOY.md, "Where a namespace's records go").
	observer.WithPolicyCache(policyCache)
	// Snapshot degradation and base-check metrics are deployment-level, read
	// from the same default sink whether or not a run's own sink is wired.
	reader.WithSnapshotObserver(snapshotObserver{observer})
	snapshotActivities.WithSnapshotObserver(snapshotObserver{observer})
	if wireEventObserver(tcfg) {
		if err := policyCache.Load(ctx, telemetry.PolicyLoadBound); err != nil {
			logger.Warn("telemetry: the namespace policy cache did not load; namespaced records are dropped as unrouted until it does",
				"bound", telemetry.PolicyLoadBound, "error", err)
		}
	}
	var eventObserver engine.EventObserver
	var admissionObserver engine.AdmissionObserver
	if wireEventObserver(tcfg) {
		eventObserver = observer
		admissionObserver = observer
		// The continuation metrics, measured by the run worker's own local
		// activities (registered above, on this same instance).
		snapshotActivities.WithContinuationObserver(continuationObserver{observer})
		resume.WithObserver(continuationObserver{observer})
	}
	// The archive sweep: a finished run that did not archive itself gets its
	// archive from its history. It only writes, and the cluster's own
	// retention fires whether or not cleanup is enabled, so it always runs.
	var archiveSweepObserver archivecleanup.SweepObserver
	if wireEventObserver(tcfg) {
		archiveSweepObserver = sweepObserver{o: observer, now: time.Now}
	}
	forceCancelInstruments, err := telemetry.NewForceCancelInstruments(sinks.Default())
	if err != nil {
		return fmt.Errorf("force cancel metrics: %w", err)
	}
	bulkCancelInstruments, err := telemetry.NewBulkCancelInstruments(sinks.Default())
	if err != nil {
		return fmt.Errorf("bulk cancel metrics: %w", err)
	}
	// What a force cancel could not record through an outage is written as its
	// run is archived.
	forceCancelRecords := engine.NewForceCancelActivities(engine.ForceCancelDeps{Client: temporalClient, ClusterNamespace: cfg.temporalNamespace,
		Reader: reader, Keys: forceCancels, Mode: deployed.Mode, Audit: auditStore, Settings: cfg.forceCancel, Counter: forceCancelInstruments,
		ResumePlans: resumeRecords, ResetKeys: engine.NewTemporalStarter(temporalClient, "").WithPayloads(reader.PayloadsOf)})
	historyArchiver := engine.NewHistoryArchiver(reader, archive).WithForceCancelBackfill(forceCancelRecords.Backfill)
	if runNotifier != nil {
		// A run that closed failed with no ending of its own has it queued to
		// its webhooks by the sweep that archives it.
		historyArchiver = historyArchiver.WithEndingNotifier(runNotifier)
	}
	newestEndings := archivecleanup.NewNewestEndings(endings, reader, cfg.temporalNamespace)
	sweeper := archivecleanup.NewSweeper(cfg.cleanup, reader, archiveStore, historyArchiver,
		reader, archiveSweepObserver, logger).WithEndings(endings, newestEndings).
		WithRetentionCheck(func(ctx context.Context) (time.Duration, error) {
			policy, err := retention.Policy(ctx)
			if err != nil {
				return 0, err
			}
			return retention.Enforced(policy.GetMaxRunRetention().AsDuration()), nil
		})
	// Not before the deployment's mode is known: an archive is written once,
	// and a force cancel's unsigned record is judged by it.
	go func() {
		if deployed.wait(ctx) {
			sweeper.Run(ctx)
		}
	}()
	// The artifact GC runs beside retention cleanup, only when it does, and
	// never in the cleanup worker's own loop: it never delays a retirement
	// (docs/STORAGE.md, "Reclaiming space").
	var reclaimer *archivecleanup.Reclaimer
	acceptedRuns := &archivecleanup.AcceptedRunTracker{}
	reclaimStore, reclaimable := archiveStore.(archivecleanup.ReclaimStore)
	// The mode in force: the GC runs only beside retention cleanup, on a
	// store it can reclaim from. ork.gc.mode reports it from boot, off
	// included, so an operator can tell a GC that is off from one that is
	// silent (docs/DEPLOY.md, "The artifact GC's metrics").
	gcMode := gcModeInForce(cfg.cleanup.Enabled, reclaimable, cfg.cleanup.ArtifactGC)
	var gcObserver *telemetry.GCObserver
	if wireEventObserver(tcfg) {
		// A namespace's series go where its telemetry policy says, and are
		// dropped, never sent to the default sink, while it is unknown.
		gcObserver = telemetry.NewGCObserver(sinks.Default(), func(ctx context.Context, namespace string) (*telemetry.Providers, bool) {
			return policyCache.For(ctx, namespace, telemetry.SignalMetrics)
		}, gcMode, cfg.cleanup.ArtifactGCGrace, logger)
	}
	// The area metrics: retention cleanup, webhooks, schedules and triggers.
	// Each namespace's series go where its telemetry policy says, and are
	// dropped while it is unknown; cleanup's settings are reported from boot,
	// cleanup off included (docs/DEPLOY.md, "Retention cleanup").
	var (
		cleanupMetrics  *telemetry.CleanupObserver
		triggerMetrics  *telemetry.TriggerMetrics
		scheduleMetrics *telemetry.ScheduleMetrics
		awaitMetrics    *telemetry.AwaitMetrics
		concMetrics     *telemetry.ConcurrencyMetrics
		resetMetrics    engine.ResetObserver
	)
	if wireEventObserver(tcfg) {
		route := func(ctx context.Context, namespace string) (*telemetry.Providers, bool) {
			return policyCache.For(ctx, namespace, telemetry.SignalMetrics)
		}
		objectLabels, err := telemetry.ObjectLabelsFromEnv()
		if err != nil {
			return err
		}
		cleanupMetrics = telemetry.NewCleanupObserver(sinks.Default(), route, telemetry.CleanupSettings{
			Enabled: cfg.cleanup.Enabled, Interval: cfg.cleanup.Interval, RetentionBuffer: cfg.cleanup.RetentionBuffer,
		}, logger)
		triggerMetrics = telemetry.NewTriggerMetrics(sinks.Default(), route, logger)
		scheduleMetrics = telemetry.NewScheduleMetrics(sinks.Default(), route, objectLabels, logger)
		if awaitMetrics, err = telemetry.NewAwaitMetrics(sinks.Default()); err != nil {
			return err
		}
		concMetrics = telemetry.NewConcurrencyMetrics(sinks.Default(), route, tcfg.OrkflowLabel, logger)
		gateActivities.WithArrivalObserver(arrivalObserver{concMetrics}).WithGateReportObserver(gateReportObserver{concMetrics})
		resetMetrics = resetObserver{concMetrics}
		gateActivities.WithResetRecords(auditStore, auditVerified, resetMetrics)
		observer.WithConcurrencyMetrics(concMetrics)
		hooks := telemetry.NewWebhookMetrics(sinks.Default(), route, objectLabels, logger)
		webhookMetrics.Store(hooks)
		webhookActivities.WithObserver(webhookObserver{hooks})
	}
	if cfg.cleanup.Enabled {
		// A run whose execution is missing is dated from its archive body
		// before cleanup retires it (docs/DEPLOY.md, "Retention cleanup").
		cleaner := archivecleanup.NewCleaner(cfg.cleanup, archiveStore, reader, namespaces, retention, logger)
		cleaner.WithFinishReader(archive).WithBodies(newestEndings)
		if wireEventObserver(tcfg) {
			cleaner.WithObserver(cleanupMetrics)
		}
		go cleaner.Run(ctx)
		logger.Info("artifact cleanup worker started",
			"interval", cfg.cleanup.Interval,
			"retention_buffer", cfg.cleanup.RetentionBuffer,
			"batch_size", cfg.cleanup.BatchSize,
			"artifact_gc", cfg.cleanup.ArtifactGC)
		if gcMode != archivecleanup.ReclaimOff {
			reclaimer = archivecleanup.NewReclaimer(archivecleanup.ReclaimConfig{
				Mode: gcMode, Grace: cfg.cleanup.ArtifactGCGrace,
				Batch: cfg.cleanup.ArtifactGCBatch, Interval: cfg.cleanup.Interval,
			}, newestEndings.Reclaim(reclaimStore), archive, reader, sweeper, namespaces, retention, cfg.temporalNamespace, logger).
				WithMissingHold(cleaner).
				WithResumes(archivecleanup.NewEndingRecords(endings)).
				WithAcceptedRuns(acceptedRuns)
			if gcObserver != nil {
				reclaimer.WithObserver(gcObserver)
			}
			go reclaimer.Run(ctx)
			// The composed-artifacts hold comes with E87, where no composed
			// reference exists before it; say so rather than be silent.
			logger.Info("artifact gc started", "mode", reclaimer.Mode(), "grace", reclaimer.Grace(),
				"batch", cfg.cleanup.ArtifactGCBatch, "composed_artifacts_hold", "inactive: no engine passes artifacts between runs")
		}
	}
	// ork.store.clock_skew: this engine's clock against the store's, probed
	// once per cleanup interval whether or not cleanup is enabled
	// (docs/DEPLOY.md, "The store clock"). Only when metrics export: the
	// gauge is the probe's one reader.
	if tcfg.MetricsEnabled() {
		if clock, err := artifacts.NewStoreClock(ctx, artifacts.ConfigFromEnv()); err != nil {
			logger.Warn("the store clock probe could not be opened; ork.store.clock_skew is not reported", "error", err)
		} else {
			go telemetry.RunStoreClockProbe(ctx, cfg.cleanup.Interval, clock.Skew, telemetry.NewStoreClockGauge(sinks.Default(), logger))
		}
	}
	// The censuses: periodic reads that feed gauges (ork.runs.open), under one
	// budget of requests per minute per replica (docs/DEPLOY.md, "Censuses").
	// They start when any telemetry is on: the policy cache's refresh serves
	// every signal it routes. ork.runs.open, a default-sink gauge, only when
	// the default sink exports metrics.
	if !tcfg.MetricsEnabled() && len(cfg.poolMetrics.pools) > 0 {
		logger.Info("engine.pool_metrics.pools is set but the default sink exports no metrics; ork.pool.* is not read",
			"pools", cfg.poolMetrics.pools)
	}
	if wireEventObserver(tcfg) || sinks.AnyMetrics() {
		sources := telemetry.CensusSources{Policy: policyCache}
		if tcfg.MetricsEnabled() {
			// The census reads through a client that counts its requests, so
			// the budget is charged what each pass really made.
			censusClient, censusRequests := telemetry.CountingTemporalClient(temporalClient)
			censusReader := engine.NewTemporalRunReader(censusClient).WithSnapshotStore(snapshots)
			if runKeys != nil {
				censusReader.WithPayloadKeys(runKeys)
			}
			sources.OpenRuns, sources.OpenRunsRequests = censusReader.RunningRuns, censusRequests
			// The pool gauges (ork.pool.*): each pool's channel read
			// directly, outside the budget (docs/DEPLOY.md, "A pool's
			// backlog, as metrics").
			if backlog, err := engine.NewTemporalPoolBacklog(temporalClient, cfg.temporalNamespace, cfg.orkerQueue, cfg.poolMetrics.pools); err != nil {
				logger.Warn("the pool backlog gauges could not be set up; ork.pool.* is not reported", "error", err)
			} else {
				// The breakdown by release (ork.pool.release.backlog.*), only
				// where versioning is on.
				if cfg.deployment.Versioned() {
					backlog.WithTemporalReleases(cfg.deployment.Name)
				}
				sources.PoolBacklog = &telemetry.PoolBacklogSource{
					Pools:    backlog.Pools(),
					Interval: cfg.poolMetrics.interval,
					Read: func(ctx context.Context, pool string) (telemetry.PoolReading, error) {
						r, err := backlog.Read(ctx, pool)
						reading := telemetry.PoolReading{Backlog: r.Backlog, BacklogAge: r.BacklogAge,
							AddRate: r.AddRate, DispatchRate: r.DispatchRate, Pollers: int64(r.Pollers)}
						if err != nil {
							return reading, err
						}
						releases, rerr := backlog.Releases(ctx, pool, r.Backlog)
						reading.ReleasesErr = rerr
						for _, rb := range releases {
							reading.Releases = append(reading.Releases, telemetry.PoolReleaseReading{
								Release: rb.Release, Backlog: rb.Backlog, BacklogAge: rb.BacklogAge, HasAge: rb.HasAge})
						}
						return reading, nil
					},
				}
			}
			// Pending webhook deliveries: a deployment gauge, on the default sink.
			sources.WebhookPending = engine.PendingWebhookDeliveries(censusClient, time.Now)
			// The paused-run census reads through a counting client of its own,
			// so each census is charged only what it made.
			pausedClient, pausedRequests := telemetry.CountingTemporalClient(temporalClient)
			pausedReader := engine.NewTemporalRunReader(pausedClient).WithPausedIndex(index.Paused)
			if runKeys != nil {
				pausedReader.WithPayloadKeys(runKeys)
			}
			sources.PausedRunsRequests = pausedRequests
			sources.PausedRuns = func(ctx context.Context) (map[string]telemetry.PausedSummary, error) {
				read, err := pausedReader.PausedRuns(ctx)
				out := make(map[string]telemetry.PausedSummary, len(read))
				for ns, p := range read {
					out[ns] = telemetry.PausedSummary{Count: p.Count, Soonest: p.Soonest}
				}
				return out, err
			}
		}
		// The schedule census: each namespace's series go where its policy
		// says, like every other namespaced record.
		objectLabels, err := telemetry.ObjectLabelsFromEnv()
		if err != nil {
			return err
		}
		censusScheduler := engine.NewTemporalScheduler(temporalClient, "").WithLogger(logger).WithPayloadKeys(cfg.payload.engineKeys())
		sources.Schedules = &telemetry.ScheduleCensusSource{
			Read: func(ctx context.Context, maxDescribes int) ([]telemetry.ScheduleSample, error) {
				census, err := censusScheduler.Census(ctx, maxDescribes)
				if err != nil {
					return nil, err
				}
				samples := make([]telemetry.ScheduleSample, 0, len(census.Entries))
				for _, e := range census.Entries {
					samples = append(samples, telemetry.ScheduleSample(e))
				}
				return samples, nil
			},
			Requests: censusScheduler.CensusRequests,
			Route: func(ctx context.Context, namespace string) (*telemetry.Providers, bool) {
				return policyCache.For(ctx, namespace, telemetry.SignalMetrics)
			},
			ObjectLabels: objectLabels,
		}
		telemetry.StartCensuses(ctx, sinks.Default(), tcfg.CensusRequestsPerMinute, sources, logger)
	}
	// The audit counter: ork.audit.records on the default providers, a no-op
	// when telemetry is off.
	auditInstruments, err := telemetry.NewAuditInstruments(sinks.Default())
	if err != nil {
		return err
	}
	// ork.idempotency.legacy_pending: a key claimed by an earlier release
	// answered with a pending run that was not found.
	idempotencyInstruments, err := telemetry.NewIdempotencyInstruments(sinks.Default())
	if err != nil {
		return err
	}

	// Projection worker: engine-internal activities on a dedicated queue so
	// Orkers never receive them. The archive body's event log is read back
	// from Temporal, because with more than one replica polling this queue no
	// single process executes all of a run's events.
	eventActivities := engine.NewArchivingEventActivities(bus, runs, archive).
		WithRunNotifier(runNotifier).
		WithEventSource(reader).
		WithSnapshotStore(snapshots).
		WithBaseCache(snapshotBases)
	if eventObserver != nil {
		eventActivities = eventActivities.WithEventObserver(eventObserver)
	}
	eventWorker := worker.New(temporalClient, q.events, eventWorkerOptions(cfg))
	eventWorker.RegisterActivityWithOptions(
		eventActivities.PublishEvent,
		activity.RegisterOptions{Name: engine.ActivityPublishEvent},
	)
	engine.RegisterWebhookDeliveryActivities(eventWorker, webhookActivities)

	starter := engine.NewTemporalStarterWithOrkerQueue(temporalClient, q.run, q.orker).
		WithNamespaceIndex(index.Namespace).
		WithOriginIndex(index.Origin).
		WithRootIndex(index.Root).
		// A gate is rebuilt from the limit's attributes and the namespace's.
		WithConcurrencyIndex(index.Limits()).
		// What the client was dialed with: a cancellation that records who
		// asked names them on the cluster itself (TemporalStarter.CancelRun).
		WithClusterIdentity(cfg.temporalNamespace, clusterIdentity).
		// A resume reads a run's history with the run's own payloads, so a
		// sealed run's start opens with its key.
		WithPayloads(reader.PayloadsOf).
		// What the API signals an encrypted run (an await's resolution, a
		// pause request) is sealed under the run's key; with no keys, the
		// starter reads an encrypted run as one it cannot signal.
		WithSignalKeys(runKeys)
	forceCancelDeps := engine.ForceCancelDeps{
		Counter: forceCancelInstruments,
		Client:  temporalClient, ClusterNamespace: cfg.temporalNamespace, Starter: starter, Reader: reader,
		Snapshots: snapshots, Keys: forceCancels, Mode: deployed.Mode, Audit: auditStore, Settings: cfg.forceCancel,
		ResumePlans: resumeRecords,
	}
	forceCancelSteps := engine.NewForceCancelActivities(forceCancelDeps)
	engine.RegisterForceCancelActivities(runWorker, forceCancelSteps)
	engine.RegisterForceCancelPublish(eventWorker, forceCancelSteps)
	// Every minute, each live Orker whose storage credential is not
	// confirmed scoped is logged at error (docs/DEPLOY.md, "An Orker's own
	// storage credential"). It decides nothing.
	go engine.RunStoreScopeReport(ctx, starter, logger)

	// Pool routing: the cluster answers whether a pool has Orkers, so a submit
	// onto a pool nothing serves fails at submit rather than leaving a run in
	// RUNNING forever. The engine never guesses this — it asks.
	pools := engine.NewTemporalPoolProbe(temporalClient)
	if cfg.defaultRouteOverride != "" {
		logger.Info("default pool route overridden",
			"pool", cfg.pool, "orker_queue", cfg.defaultRouteOverride)
	}

	// Idempotency: the cluster decides which run a key names, so every replica
	// behind this address gets the same answer. Nothing about dedupe lives in
	// this process.
	idempotency := engine.NewTemporalIdempotency(temporalClient, q.run, cfg.idempotencyTTL)
	logger.Info("idempotency claims ready",
		"workflow", engine.ClaimWorkflowType, "ttl", cfg.idempotencyTTL)

	// The admin surface's view of this replica: assembled from configuration
	// that is already loaded, so the handler reads no environment of its own.
	system := systemInfo(cfg, archiveConfig)
	logger.Info("system information ready",
		"engine_version", system.EngineVersion,
		"go", system.GoVersion,
		"deployment", system.DeploymentName,
		"build_id", system.BuildID,
		"versioning_active", system.VersioningActive(),
		"artifact_backend", system.ArtifactBackend,
		"artifact_location", system.ArtifactLocation)

	// The two halves of §4.1, built once: the catalog turns a short name into
	// a reference, and the resolver turns a reference into a digest. The
	// lister shares the resolver so `orkctl activity list` reports the same
	// digests an apply would pin.
	resolver := dsl.NewResolver(cfg.registryAuthFile)
	activities := &api.CatalogLister{Catalog: cfg.activityCatalog, Resolver: resolver}

	// Releases: which build of this deployment takes new runs, read from and
	// written to the cluster's own routing on every call (docs/DEPLOY.md §3).
	// Built over the client this engine already holds — never a second
	// connection — and called only inside the three release RPCs, so a
	// deployment that never asks behaves exactly as before.
	releases, err := engine.NewTemporalReleaseCluster(temporalClient, reader,
		cfg.temporalNamespace, cfg.deployment.Name, q.run, q.orker)
	if err != nil {
		return err
	}
	releases.Logger = logger
	// A delivery leaves its URL out of the cluster once every engine process
	// that could make its attempts reads it from the registry.
	webhookLauncher.Capabilities = releases

	// Schedules: every field lives in a Temporal Schedule on this cluster,
	// and each fire starts on the engine's own run channel.
	scheduler := engine.NewTemporalScheduler(temporalClient, q.run).WithLogger(logger).WithPayloadKeys(cfg.payload.engineKeys())

	// A nil *Reclaimer must reach the API as no reclaimer at all.
	var artifactReclaim api.ArtifactReclaimer
	if reclaimer != nil {
		artifactReclaim = reclaimer
	}
	// A restore reconcile reads the run archive's cleanup records and the
	// cluster (docs/RUNBOOKS.md, "Backup and disaster recovery").
	var restoreReconciler api.RestoreReconciler
	if store, ok := archiveStore.(archivecleanup.RestoreStore); ok {
		restoreReconciler = archivecleanup.NewRestoreReconciler(newestEndings.Restore(store), reader, cfg.temporalNamespace)
	} else {
		logger.Warn("the run archive cannot be listed for a restore reconcile; ReconcileRestore answers FAILED_PRECONDITION")
	}
	minter, checks, issuedRecords, err := newMinter(ctx, cfg, issuer, temporalClient, namespaces, incarnations, runKeys)
	if err != nil {
		return err
	}
	// A run's key is released to an Orker that holds an attempt of it by the
	// mint's own checks, where both task identity and payload encryption are
	// on (docs/PAYLOAD_ENCRYPTION.md).
	keyRelease := payloadKeyRelease(checks, runKeys)
	// A switch of an admitted root run completes its chain record, as a
	// mint does, before the run's first history can be let go.
	if issuedRecords != nil {
		snapshotActivities.WithChainCompleter(chainCompleter(issuedRecords, temporalClient, runKeys))
	}
	var issued api.IssuedLister
	if issuedRecords != nil {
		issued = issuedRecords
	}
	// The build the recorder names is the one an admission records, by the
	// same rule, so the two compare.
	recorder := newRecorder(checks, issuedRecords, orkflows.Get, engineBuild(cfg.deployment.BuildID))
	// The two local activities that record a child run's outputs and a
	// composed task's values, of a run whose results the engine records.
	valuesRecorder := newValuesRecorder(minter, issuedRecords, orkflows.Get, compose, engineBuild(cfg.deployment.BuildID))
	if err := engine.RegisterRunActivities(runWorker, engine.RunActivities{
		Snapshots: snapshotActivities, Each: engine.NewEachActivities(artifactStore), Resume: resume,
		Compose: compose, Claims: claims, ValueRecords: engine.NewValueRecordActivities(valuesRecorder),
		// The read of an await's record, of such a run.
		Resolutions: engine.NewResolutionReadActivities(resolutionReader(issuedRecords)),
	}); err != nil {
		return err
	}
	// The engines' pass over event sources, and the hand-over listing, which
	// reads by the same walk.
	sourcePass := &engine.SourcePass{Starter: sourceStarter, Documents: eventSourceStore, Confirmed: eventSourceInstances.Confirmed,
		Interval: eventSourceSettings.Reconcile, Readmit: eventSourceSettings.Readmit, Logger: logger,
		Did: func(d engine.PassDid) {
			// A withheld hand-over is counted with its cause, below; a
			// removal is no rule of the contract's.
			if d != engine.PassHandoverWithheld && d != engine.PassRemoved {
				eventSourceMetrics.ReconcileAction(string(d), "")
			}
		},
		Walked: eventSourceMetrics.Walked,
		Gauges: func(g engine.PassGauges) { eventSourceMetrics.Gauges(telemetry.EventSourceGauges(g)) },
		Hosts:  eventSourceMetrics.SourceHosts,
		Handover: &engine.SourceHandover{BuildID: cfg.deployment.BuildID, Releases: releases, Fleet: starter, Index: engine.SourceIndex(temporalClient, cfg.temporalNamespace),
			Spec: eventSourceStore.ReadSpec, MaxSources: eventSourceSettings.Limits.MaxSources,
			Withheld: func(cause string, _ []string) {
				eventSourceMetrics.ReconcileAction(string(engine.PassHandoverWithheld), cause)
			}}}
	svc := api.NewService(api.Config{
		ReservedAudiences:      cfg.auth.reservedAudiences(),
		Minter:                 minter,
		MintObserver:           identityMetrics,
		Recorder:               recorder,
		IdentityCommitWait:     cfg.identity.commitWait,
		CommitObserver:         identityMetrics,
		IdentityUnscopedOrkers: cfg.identity.unscopedOrkers,
		IssuedRecords:          issued,
		Orkflows:               orkflows,
		Namespaces:             namespaces,
		Reader:                 reader,
		Runs:                   runs,
		Bus:                    bus,
		Starter:                starter,
		Resume:                 resumeSeam(starter),
		ResumeRecords:          resumeRecords,
		ResumeSettings:         cfg.resume,
		ResumeObserver:         observer,
		ResumeClaims:           engine.NewTemporalIdempotency(temporalClient, q.run, api.ResumeClaimTTL),
		ResumeSnapshots:        resumeSnapshots,
		ResumeEndings:          endings,
		ResumeArchiver:         historyArchiver,
		ResumeForceCancels:     forceCancels,
		ResumeAuthMode:         deployed.Mode,
		NewestEndings:          newestEndings,
		Pools:                  pools,
		Orkers:                 starter,
		Fleet:                  starter,
		Releases:               releases,
		// The fleet check reads the same cluster seam (docs/DEPLOY.md §5).
		Capabilities: releases,
		// engine.concurrency.*: what a run's limit is planned with.
		Concurrency:       cfg.concurrency,
		GateTunables:      cfg.gateTunables,
		ConcurrencyReader: engine.NewTemporalConcurrencyReader(temporalClient, 0),
		ConcurrencyResetter: engine.NewTemporalConcurrencyResetter(temporalClient, cfg.temporalNamespace, clusterIdentity, task.DefaultQueue,
			engine.ConcurrencyResetSettings{Tunables: cfg.gateTunables, FreezeMargin: cfg.concurrency.FreezeMargin}, resetMetrics, logger),
		Catalog:       cfg.activityCatalog,
		SourceCatalog: cfg.sourceCatalog,
		Resolver:      resolver,
		// The image policy store and the signature verifier, over the same
		// resolver: one registry client, one credential file.
		ImagePolicies:     imagePolicies,
		Signatures:        &dsl.SignatureVerifier{Resolver: resolver},
		Activities:        activities,
		RawQueue:          cfg.defaultRouteOverride,
		Archive:           archive,
		Logs:              logStore,
		ArtifactStore:     artifactStore,
		InputClaims:       claims,
		Attempts:          attemptStore,
		Commits:           commitStore,
		Idempotency:       idempotency,
		ClaimHeads:        claimHeads,
		DeploymentID:      cfg.deployment.Name,
		TemporalNamespace: cfg.temporalNamespace,
		OnLegacyPending:   idempotencyInstruments.CountLegacyPending,
		OnPeekReadFailure: idempotencyInstruments.CountPeekReadFailure,
		ClaimMetrics: api.ClaimMetricHooks{
			HeadCAS:         idempotencyInstruments.CountHeadCAS,
			PoisonedSlot:    idempotencyInstruments.CountPoisonedSlot,
			RetiredHead:     idempotencyInstruments.CountRetiredHead,
			StartPending:    idempotencyInstruments.CountStartPending,
			StartPendingAge: idempotencyInstruments.RecordStartPendingAge,
			HeadCreated:     idempotencyInstruments.CountHeadCreated,
			HeadUnscoped:    idempotencyInstruments.CountHeadUnscoped,
			StaleSlots:      idempotencyInstruments.RecordStaleSlots,
		},
		Webhooks:                  webhookRegistry,
		Redelivery:                webhookDispatcher,
		Deliveries:                deliveryStore,
		Triggers:                  triggerStore,
		EventSources:              eventSourceStore,
		EventSourceSettings:       eventSourceSettings,
		SourceIdentityUnavailable: sourceIdentityWhy,
		SourceWorkflows:           sourceStarter,
		SourceRecords:             eventSourceInstances,
		SourceStatus:              sourceStarter,
		SourceConfirms:            eventSourceInstances.Confirmed,
		SourceReceipts:            eventSourceRecords,
		SourceHandovers:           sourcePass,
		Schedules:                 scheduler,
		ScheduleBindings:          scheduleBindings,
		Incarnations:              incarnations,
		NamespacePolicies:         incarnations,
		IdentityAttemptsMaxExtra:  cfg.identity.attemptsMaxExtra,
		PayloadEncryptionEnabled:  cfg.payload.on(),
		AllowedPayloadKeys:        cfg.payload.allowedKeys,
		// The namespaces' wrapped data keys, beside the other identity
		// records (metadata/identity/payload-keys).
		PayloadKeyStore:    resumeRecords,
		PayloadKeyRotation: cfg.payload.rotateEvery,
		// The engines' keys a sealed run's key is wrapped under, and whether
		// a sealed run is stamped with the key's id.
		PayloadEngineKeys:       cfg.payload.engineKeys(),
		PayloadEngineKeyIndexed: index.PayloadEngineKey,
		PayloadKeyRelease:       keyRelease,
		IdentityAttemptsExtra:   cfg.identity.attemptsExtra,
		IdentityAttemptsMax:     cfg.identity.attemptsMax,
		IdentityTokenTTL:        cfg.identity.tokenTTL.Default,
		IdentityAdmissions:      admissionRecords(issuedRecords),
		Providers:               cfg.providers,
		SessionTags:             cfg.sessionTags,
		AwaitRecords:            awaitRecords(minter, issuedRecords),
		AwaitChecks:             awaitChecks(minter),
		RecordedResults:         recordedResults(issuedRecords),
		ComposedRecords:         composedRecords(valuesRecorder),
		ClockSkew:               cfg.auth.clockSkew,
		EngineBuild:             engineBuild(cfg.deployment.BuildID),
		Issuer:                  issuer,
		ServeDiscovery:          cfg.identity.serveDiscovery,
		EnginePresence:          releases,
		AuditStore:              auditStore,
		AuditCounter:            auditInstruments,
		Notifier:                runNotifier,
		Logger:                  logger,
		System:                  system,
		// Retention backs SystemService's
		// GetRetentionPolicy/UpdateRetentionPolicy, and also validates a
		// namespace's own run_retention against the ceiling
		// (NamespaceService). RetentionEnforced mirrors whether the cleanup
		// worker above was actually started: without it, a namespace's own
		// value has no effect yet, and GetRetentionPolicy says so.
		Retention:         retention,
		RetentionEnforced: cfg.cleanup.Enabled,
		RetentionWarning: func() string {
			check, ok := sweeper.LastRetentionCheck()
			if !ok {
				return ""
			}
			interval := cfg.cleanup.Interval
			if interval <= 0 {
				interval = archivecleanup.DefaultCleanupInterval
			}
			return check.WarningAt(time.Now(), interval)
		},
		ArtifactReclaim:               artifactReclaim,
		RestoreReconciler:             restoreReconciler,
		AcceptedRuns:                  acceptedRuns,
		Artifacts:                     archiveConfig,
		Limits:                        cfg.contractLimits,
		EachMaxItems:                  cfg.eachMaxItems,
		OrkflowMaxTasks:               cfg.orkflowMaxTasks,
		HistoryMaxEvents:              cfg.historyMaxEvents,
		HistoryMaxBytes:               cfg.historyMaxBytes,
		ContinuationEnabled:           cfg.continuation.enabled,
		ContinuationEvents:            cfg.continuation.events,
		ContinuationBytes:             cfg.continuation.bytes,
		ContinuationRestoreTimeout:    cfg.continuation.restoreTimeout,
		RunMaxInFlight:                cfg.runMaxInFlight,
		PinCreationTimeout:            cfg.pinCreationTimeout,
		Interruptions:                 &cfg.interruptions,
		RunTimeoutHandlerGrace:        cfg.runTimeoutHandlerGrace,
		RunPauseTimeout:               cfg.runPauseTimeout,
		RunPauseTimeoutMax:            cfg.runPauseTimeoutMax,
		ForceCancels:                  engine.NewForceCancelStarter(forceCancelDeps, cfg.forceCancel),
		BulkCancel:                    cfg.bulkCancel,
		BulkCancelCounter:             bulkCancelInstruments,
		RunPauseIndexed:               index.Paused,
		ResultsRecordedIndexed:        index.ResultsRecorded,
		DefinitionByReference:         cfg.definitionByReference,
		DefinitionObjects:             snapshots,
		RunContexts:                   runContexts,
		SnapshotOverlays:              cfg.snapshotOverlays,
		ComposeMaxDepth:               cfg.composeMaxDepth,
		CacheMaxTTL:                   cfg.cacheMaxTTL,
		Memos:                         memoStore,
		TransferBudgetSeconds:         cfg.transferBudgetSeconds,
		FloorThroughputBytesPerSecond: cfg.floorThroughputBytesPerSecond,
		Observer:                      eventObserver,
		Admissions:                    admissionObserver,
		SnapshotObserver:              snapshotObserver{observer},
		TriggerMetrics:                triggerMetrics,
		ScheduleMetrics:               scheduleMetrics,
		AwaitMetrics:                  awaitMetrics,
		ConcurrencyMetrics:            concMetrics,
		EventSourceMetrics:            eventSourceMetrics,
		// One usage measurement is shared by GetUsage and an enforced
		// budget's admission check, reused for ORK_USAGE_CACHE_TTL.
		UsageCacheTTL:  api.UsageCacheTTLFromEnv(),
		TelemetrySinks: tcfg.Sinks.Names(),

		// ListPayloadKeys counts the runs sealed under each engine key from
		// the cluster's index, and asks only where it has the attribute.
		PayloadKeyRuns: func(ctx context.Context, engineKeyID string) (int64, bool, error) {
			if !index.PayloadEngineKey {
				return 0, false, nil
			}
			n, err := reader.RunsUnderPayloadEngineKey(ctx, engineKeyID)
			return n, true, err
		},
	})
	// The schedule fire's one activity IS the submit preparation, so it needs
	// the service; it is registered before the run worker starts, which is
	// why both workers start here rather than where they were built. Nothing
	// between their construction and this point needs a started worker: each
	// is a client-side object over temporalClient.
	runWorker.RegisterActivityWithOptions(
		api.NewScheduleActivities(svc, starter, engine.NewScheduleMatchingTimes(temporalClient, cfg.temporalNamespace)).PrepareScheduledRun,
		activity.RegisterOptions{Name: engine.ActivityPrepareScheduledRun},
	)
	// Authentication, before any worker polls: the mode record first,
	// whatever the mode (an engine never starts beneath it), then, in
	// observe or enforce mode, the access document and the trusted issuers.
	authInstruments, err := telemetry.NewAuthInstruments(sinks.Default())
	if err != nil {
		return err
	}
	auth, err := setupAccess(ctx, cfg.auth, logger, artifacts.ConfigFromEnv(), cfg.listener.hosts.Allows,
		cfg.idempotencyTTL, releases, releases, engineDescription(cfg), svc.AuditRecorder(), authInstruments)
	if err != nil {
		return err
	}
	deployed.follow(auth.mode)
	// The read-only stale-slot inventory: one gauge pass at boot and every
	// five minutes. It lists and reads claim heads and describes their claim
	// executions; it never writes, CASes or poisons a head.
	go func() {
		sweep := func() {
			if _, err := svc.RefreshStaleClaimSlots(ctx); err != nil {
				logger.Debug("read-only claim-head stale-slot sweep did not complete", "error", err)
			}
		}
		sweep()
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sweep()
			}
		}
	}()
	// An event source's instance's mint reads what a task's does not: wired
	// here, where the access document's cache exists, before the API serves.
	if auth.access != nil {
		stillReads := sourceStillReads{specs: eventSourceStore, records: issuedRecords, namespaces: namespaces,
			policies: incarnations, access: auth.access.Policies, now: time.Now}
		wireInstanceMint(logger, minter, cfg, eventSourceSettings.Enabled, stillReads)
		// A save of a source that declares an identity is admitted on the
		// same reads, before its document names the spec.
		if issuedRecords != nil {
			svc.AdmitEventSources(sourceAdmitStore{stillReads})
		}
		// The hold-down asks the checker the mint asks: one copy of what was
		// verified, and the same reads.
		if minter != nil && minter.Sources != nil {
			sourceWorker.Check = holdDownCheck(minter.Sources, eventSourceStore, time.Now)
		}
	}
	if cfg.auth.orkerAttestation == authz.AttestationEnforce && cfg.auth.attestMember != nil {
		// §5 step 7: name each Orker of an attested pool that is not
		// attested. A warning, best effort: nothing waits for it.
		pools := slices.Sorted(maps.Keys(cfg.auth.attestMember.Pools))
		go func() {
			warnCtx, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			if _, err := svc.WarnUnattestedOrkers(warnCtx, pools); err != nil {
				logger.Warn("auth.orker_attestation is enforce and the Orker inventory could not be read to name the Orkers that are not attested",
					"pools", pools, "error", err)
			}
		}()
	}
	// This replica's one reader of the held check (internal/held), where
	// callers are verified: the door's and the mint's reads, what is kept of
	// them and their caps are one.
	if auth.access != nil {
		if err := svc.ServeSourceHosts(api.SourceHosts{Instances: eventSourceInstances, Claims: messageClaims, Parts: eventSourceRecords, Artifacts: artifactStore, Reader: held.NewReader(held.Clients{
			Describe:   engine.SourceReads{Client: temporalClient}.Describe,
			Tombstoned: eventSourceInstances.Tombstoned,
			Document:   api.HeldDocument(eventSourceStore, namespaces),
			Confirmed:  eventSourceInstances.Confirmed,
			Orker:      api.HeldOrkerRow(starter),
			Access:     api.HeldAccess(auth.access.Policies, auth.access),
		}, held.Options{InventoryAge: eventSourceSettings.Reconcile})}); err != nil {
			return err
		}
	}
	if err := runWorker.Start(); err != nil {
		return err
	}
	defer runWorker.Stop()
	if err := eventWorker.Start(); err != nil {
		return err
	}
	defer eventWorker.Stop()
	// The engines' presence channel: every ork process polls it, so the
	// fleet check and the mode record's lowering see this one whatever it
	// serves.
	presenceWorker := engine.NewPresenceWorker(temporalClient)
	if err := presenceWorker.Start(); err != nil {
		return err
	}
	defer presenceWorker.Stop()
	logger.Info("temporal workers started",
		"task_queue", q.run, "event_queue", q.events, "presence_queue", task.EnginesQueue,
		"orker_queue", q.orker, "pool", cfg.pool)
	// A fresh deployment (make up, CI, a new deployment) initializes its
	// claim protocol record active before the API serves keyed submissions;
	// an existing record (any state) and a legacy namespace are left to the
	// operator's activation tool.
	if err := ensureFreshClaimProtocol(ctx, logger, claimHeads, temporalClient, releases,
		cfg.deployment.Name, cfg.temporalNamespace); err != nil {
		return err
	}
	// Each walk's sources are told to the service, which derives their
	// states for the gauges as it derives a status.
	sourcePass.Sources = func(ctx context.Context, sources []engine.PassSource) {
		states, err := svc.GaugeStates(ctx, sources)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				logger.Warn("the event sources' states could not be derived in time; their gauges keep the last walk's", "error", err)
			}
			return
		}
		eventSourceMetrics.States(ctx, states)
	}
	// What a signal to a source's workflow missed is made good here.
	go sourcePass.Run(ctx)
	// The versioning line is separate and always printed, because "which
	// version am I" is the first question of any rollout. The Orker must
	// report the same pair, or a pinned run's tasks fall through to the task
	// queue's current version and land on a different build's activity code.
	logger.Info("worker deployment versioning",
		"enabled", cfg.deployment.Versioned(),
		"deployment", cfg.deployment.Name,
		"build_id", cfg.deployment.BuildID,
		"version", cfg.deployment.String(),
		"run_workflow_behavior", "Pinned",
		"claim_workflow_behavior", "AutoUpgrade",
		"schedule_fire_workflow_behavior", "Pinned",
		"event_worker", "unversioned")

	// rpc.server.call.duration and ork.api.streams, on the default sink when
	// it exports metrics; nil records nothing.
	var rpcMetrics *telemetry.RPCMetrics
	if tcfg.MetricsEnabled() && sinks.Default() != nil {
		if rpcMetrics, err = telemetry.NewRPCMetrics(sinks.Default().Meter); err != nil {
			logger.Warn("telemetry: API call metrics could not be built; they are not exported", "error", err)
			rpcMetrics = nil
		}
	}
	mux := api.NewMux(svc, api.MuxOptions{
		RPCMetrics:      rpcMetrics,
		AllowedOrigins:  cfg.allowedOrigins,
		RequestMaxBytes: cfg.listener.requestMaxBytes,
		UI:              ui,
		Access:          auth.access,
		BreakGlassUsed:  auth.breakGlass,
	})
	// The Host allowlist is outermost: a request it refuses reaches no route,
	// the UI and the sockets included, and is not traced.
	listenerTLS, err := apiListenerTLS(ctx, sinks, logger)
	if err != nil {
		return err
	}
	serverOptions := api.ServerOptions{IdleTimeout: cfg.listener.idleTimeout}
	if listenerTLS != nil {
		serverOptions.TLS = listenerTLS.Config
	}
	server := api.NewServerWith(cfg.httpAddr, cfg.listener.hosts.Guard(apiHandler(tcfg, sinks, mux), logger), serverOptions)
	logger.Info("API listener",
		"addr", cfg.httpAddr,
		"tls", listenerTLS != nil,
		"idle_timeout", cfg.listener.idleTimeout,
		"request_max_bytes", cfg.listener.requestMaxBytes,
		"allowed_hosts", cfg.listener.allowedHosts)
	for _, warning := range cfg.listener.warnings {
		logger.Warn(warning)
	}
	cancelServerHandlers := installServerShutdownContext(server)
	defer cancelServerHandlers()

	serverErr := make(chan error, 1)
	if _, err := bindAndServe(server, logger, serverErr); err != nil {
		return err
	}
	// /readyz flips to 200 only once the API is actually serving — the point
	// past which a load balancer should send this replica traffic.
	// bindAndServe binds the port synchronously before returning, so this can
	// never race an EADDRINUSE (or any other bind failure) that hasn't
	// happened yet: by the time we get here, the listener already holds
	// cfg.httpAddr.
	sinks.Default().Ready.Set(true)

	select {
	case err := <-serverErr:
		return err
	case <-ctx.Done():
		sinks.Default().Ready.Set(false)
		logger.Info("shutting down")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return err
	}
	return <-serverErr
}

// gcModeInForce is the artifact GC's mode as it runs: off unless retention
// cleanup is enabled on a store the GC can reclaim from.
func gcModeInForce(cleanupEnabled, reclaimable bool, configured archivecleanup.ReclaimMode) archivecleanup.ReclaimMode {
	if !cleanupEnabled || !reclaimable {
		return archivecleanup.ReclaimOff
	}
	return configured
}

// censusEnsureAttempt bounds one try at the census schedule, and
// censusEnsureRetry spaces the tries after a failure.
const (
	censusEnsureAttempt = 30 * time.Second
	censusEnsureRetry   = time.Minute
)

// ensureCensusSchedule ensures the census schedule, retrying a failure every
// censusEnsureRetry until it succeeds or ctx ends. An update the cluster
// reports applied and then reads back as the old one is left to the next
// boot, as the design says.
func ensureCensusSchedule(ctx context.Context, logger *slog.Logger, c client.Client, s engine.CensusSettings) {
	for {
		attempt, cancel := context.WithTimeout(ctx, censusEnsureAttempt)
		outcome, err := engine.EnsureCensusSchedule(attempt, c, task.DefaultQueue, s)
		cancel()
		switch {
		case err == nil && outcome == engine.CensusUpdateLost:
			logger.Warn("the concurrency census schedule was updated and still reads back its old settings; the next boot updates it again",
				"schedule", engine.ConcurrencyCensusScheduleID)
			return
		case err == nil:
			logger.Info("concurrency census schedule", "schedule", engine.ConcurrencyCensusScheduleID, "outcome", string(outcome))
			return
		}
		logger.Warn("the concurrency census schedule could not be ensured; retrying",
			"schedule", engine.ConcurrencyCensusScheduleID, "retry_in", censusEnsureRetry, "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(censusEnsureRetry):
		}
	}
}

// admissionRecords is the store a run's admission records are written to:
// the identity record store, when this engine issues task identity.
func admissionRecords(records *artifacts.RecordStore) api.AdmissionRecords {
	if records == nil {
		return nil
	}
	return records
}

// engineBuild is the build an admission records: ORK_BUILD_ID, or, when it
// is unset, the commit the binary was built from, so two different binaries
// never compare equal for want of a name.
func engineBuild(buildID string) string {
	if buildID != "" {
		return buildID
	}
	return buildinfo.Commit(commit)
}
