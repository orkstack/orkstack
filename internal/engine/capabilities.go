package engine

import (
	"context"
	"sort"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"

	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/task"
)

// Engine capabilities (docs/DEPLOY.md §5, "Engine capabilities and the fleet
// check"): what this build of `ork` can run that an older build could not,
// advertised where the cluster already lists every poller — the Temporal
// identity each process polls with — so a submit that needs a capability can
// ask the cluster's own poller list whether every process that could decide
// the run has it. Nothing is registered and nothing is stored: the list is
// read on the submit that needs it, never cached.
//
// The identity is an operator surface. It is `pid@host@` plus the suffix, and
// AGENTS.md §7.1 keeps host names off user surfaces, so a refusal names how
// many processes lack a capability, never which; the identities go to the
// engine's own log.

// CapabilityEachItems10k is what a run whose fan-outs declare more than
// LegacyEachMaxItems items needs: the per-item input floor (eachBounds), which
// an older build does not apply, so it would refuse an item this build
// schedules and the two would replay the run differently.
const CapabilityEachItems10k = "each-items-10k"

// LegacyEachMaxItems is the most items one Orkflow's fan-outs could declare
// before CapabilityEachItems10k: every build, of every release, runs that
// many. A run tree with a run declaring more needs the capability.
const LegacyEachMaxItems int32 = 1000

// CapabilityDefinitionRef is what a run whose planned definition travels by
// reference needs (RunPlan.Definition): a build that reads the definition
// object into its history before deciding anything. An older build ignores
// the plan field, finds a start definition with no tasks and ends the run
// INVALID_ORKFLOW, so a run it decides first can never be carried on.
const CapabilityDefinitionRef = "definition-ref"

// CapabilitySnapshotOverlay is what a run whose plan enables snapshot
// overlays needs (RunPlan.SnapshotOverlay) of every process that could decide
// it AND of every process polling the projection channel: an older build
// would refuse a {seq}.ovl snapshot reference, so its publish of that event
// would fail and be lost. Unlike the two above it never refuses a submit:
// without it the run writes full snapshots, as it always has.
const CapabilitySnapshotOverlay = "snapshot-overlay"

// CapabilityWebhookByID is what a webhook delivery queued without its URL
// needs of every process that could run its attempts: a build whose attempt
// reads the subscription's URL from the registry by the webhook's id. An
// older build sends to the URL in the delivery's input, so without one it
// would send nowhere. Like snapshot overlays it never refuses anything: while
// a process lacks it, deliveries carry the URL as they always have
// (WebhookLauncher).
const CapabilityWebhookByID = "webhook-by-id"

// CapabilityRunTimeout is what a run whose definition declares a run timeout
// (`timeout:`) needs of every process that could decide it: an older build
// ignores the definition's timeout_seconds and the plan's RunTimeout, so it
// would run the run with no deadline and the two builds would replay it
// differently.
const CapabilityRunTimeout = "run-timeout"

// CapabilityEachLines is what a run whose definition declares a fan-out
// over an artifact's lines (each.over_artifact) needs of every process that
// could decide it: an older build cannot expand one, and would fail the node
// as a definition it refuses.
const CapabilityEachLines = "each-lines"

// CapabilityRunPause is what PauseRun and UnpauseRun need of every process
// that could decide the run: an older build drops a pause request it does
// not know, or a pause it would not carry across a continuation, so the
// request would read as recorded and never apply.
const CapabilityRunPause = "run-pause"

// CapabilityConcurrency is what a run whose definition declares a
// concurrency limit (`concurrency:`) needs of every process that polls the
// engine's own channel: an older build ignores the plan's Concurrency, so it
// would start the run without its slot, and it runs no concurrency gate
// (docs/DSL.md "Concurrency limits"). Submit refuses CONCURRENCY_UNSUPPORTED
// (cause=fleet) while one polls without it.
const CapabilityConcurrency = "concurrency-1"

// CapabilityWorkloadIdentity is what a run that uses task identity needs of
// the engine that continues it: an older build would issue the SDK's own
// activity ids and fail the run's workflow tasks. "orkctl release promote"
// and "rollback" refuse a release whose engines lack it while such runs are
// open (docs/DEPLOY.md §4).
const CapabilityWorkloadIdentity = "workload-identity"

// CapabilityRunTemplateRoots is what a run whose definition reads .run in a
// template the engine renders (a condition, a composed task's with:, its
// outputs:) needs of every process that could decide it: an older build
// renders those with no .run, so the run would fail its condition or render
// where this build would not.
const CapabilityRunTemplateRoots = "run-template-roots"

// CapabilityOrkerAttestation is what `orkctl admin auth raise
// --orker-attestation` asks of every process that polls the engine's own
// channel: a build without it neither reads the mode record's attestation
// member nor holds itself to it (e63-design.md §5).
const CapabilityOrkerAttestation = "orker-attestation"

// CapabilityIdempotencyHead is what every keyed submission needs of every
// live engine of its deployment, on the engine's workflow channel and on the
// engines' presence channel: a build that writes and inspects the CAS
// claim-head record for idempotency (E140-CP, design.md §7). Unlike the
// capabilities above, which gate one run's shape or a feature that falls back
// while absent, it gates every keyed submission during rollout. While any
// fresh poller of the deployment lacks it, a keyed submission is refused
// CLAIM_PROTOCOL_UNAVAILABLE before minting a run ID, writing an admission or
// touching the claim head; an older build could otherwise start under a key
// without consulting the head. MissingEngineCapability checks the fleet.
const CapabilityIdempotencyHead = "idempotency-head-1"

// EngineCapabilities is what this build can run, in the order it advertises
// them. A later stage appends its own token; a token is never removed while a
// release that relies on it may still poll.
var EngineCapabilities = []string{CapabilityEachItems10k, CapabilityDefinitionRef, CapabilitySnapshotOverlay,
	CapabilityWebhookByID, CapabilityRunTimeout, CapabilityEachLines, CapabilityRunPause, CapabilityConcurrency, CapabilityWorkloadIdentity,
	CapabilityRunTemplateRoots, CapabilityOrkerAttestation, CapabilityIdempotencyHead}

// capabilitySuffix separates a process's SDK identity from what it advertises.
const capabilitySuffix = " ork-caps="

// EngineIdentity is the Temporal client identity an `ork` process polls with:
// base, the SDK's default identity (`pid@host@`), followed by
// " ork-caps=<comma-separated EngineCapabilities>". The run worker and the
// projection worker share the client, so both advertise it, and each process
// keeps one distinct identity, so the releases page's per-process count is
// unchanged.
func EngineIdentity(base string) string {
	return EngineIdentityWith(base)
}

// CapabilityAuthnEnforce is advertised by an engine running in enforce
// mode. Every enforcing engine asks for it each minute and reports a fresh
// poller that lacks it (the fleet report, docs/ACCESS.md); it refuses
// nothing, since a mode is not a build capability.
const CapabilityAuthnEnforce = "authn-enforce"

// CapabilityPayloadEncryption is advertised by an engine with payload
// encryption on (docs/PAYLOAD_ENCRYPTION.md), beside one PayloadKeyCapability
// per engines' key it holds. A run is admitted sealed only when every process
// that could take its workflow tasks or its event publishes advertises both
// the capability and the key its memo is wrapped under. It is a setting of
// the process, not of the build, as CapabilityAuthnEnforce is.
const CapabilityPayloadEncryption = "payload-encryption"

// PayloadKeyCapability is the token of an engines' key id an engine holds.
func PayloadKeyCapability(id string) string { return "payload-key-" + id }

// PayloadEncryptionCapabilities is what an engine holding keys advertises:
// the capability, then each key's token in the keys' own order. Nil for none.
func PayloadEncryptionCapabilities(keys *payloadcrypt.EngineKeys) []string {
	if keys == nil {
		return nil
	}
	out := []string{CapabilityPayloadEncryption}
	for _, id := range keys.IDs() {
		out = append(out, PayloadKeyCapability(id))
	}
	return out
}

// EngineIdentityWith is EngineIdentity advertising extra capabilities of
// this process's configuration beside the build's own.
func EngineIdentityWith(base string, extra ...string) string {
	caps := append(append([]string(nil), EngineCapabilities...), extra...)
	return base + capabilitySuffix + strings.Join(caps, ",")
}

// IdentityCapabilities parses what identity advertises: the tokens after its
// last " ork-caps=", or none when it advertises nothing (an older release, an
// Orker, a test worker).
func IdentityCapabilities(identity string) []string {
	at := strings.LastIndex(identity, capabilitySuffix)
	if at < 0 {
		return nil
	}
	var out []string
	for _, token := range strings.Split(identity[at+len(capabilitySuffix):], ",") {
		if token = strings.TrimSpace(token); token != "" {
			out = append(out, token)
		}
	}
	return out
}

// identityHas reports whether identity advertises capability.
func identityHas(identity, capability string) bool {
	for _, token := range IdentityCapabilities(identity) {
		if token == capability {
			return true
		}
	}
	return false
}

// CapabilityScope is which pollers can decide a run that needs a capability.
type CapabilityScope int

const (
	// ScopeWorkflow is the engine's workflow channel: the builds a run started
	// now can land on. Its risk is a workflow task decided by an older build.
	ScopeWorkflow CapabilityScope = iota
	// ScopeWorkflowAndEvents also reads every poller of the projection
	// channel, whatever its build: the projection worker is unversioned, so
	// any process polling it may take this run's publish.
	ScopeWorkflowAndEvents
)

// CapabilityChecker answers the fleet check (internal/api's submit): which
// processes that could decide a run started now lack capability.
type CapabilityChecker interface {
	MissingCapability(ctx context.Context, capability string, scope CapabilityScope) ([]string, error)
}

var _ CapabilityChecker = (*TemporalReleaseCluster)(nil)

// MissingCapability returns the identity of every fresh poller that could
// decide a run started now and does not advertise capability; a checked
// poller with no identity is returned as "" and counts as lacking it. A
// failed describe is an error: the caller fails closed.
//
// Which pollers decide a run started now: those of the engine's workflow
// channel (the read engineReplicas makes, with its filters — fresh pollers
// only, another deployment's skipped). When the channel's routing names a
// current or a ramping version, only pollers of the current build (the
// unversioned ones when no current version is set) and of the ramping build
// are checked: a new run starts only there, and RunWorkflow is Pinned
// (AGENTS.md §7.2), so an older build still polling to drain its pinned runs
// never decides it. With no current or ramping version, every fresh poller is
// checked, because any of them may decide any workflow task.
//
// ScopeWorkflowAndEvents also describes the projection channel, as an
// ACTIVITY channel — it registers only PublishEvent, so a workflow-type
// describe of it lists no pollers and would pass vacuously — and checks every
// fresh poller there, whatever its build or deployment.
func (c *TemporalReleaseCluster) MissingCapability(ctx context.Context, capability string, scope CapabilityScope) ([]string, error) {
	described, err := c.describeChannel(ctx, c.engineQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, false)
	if err != nil {
		return nil, c.fail(ReleaseOpRead, "describe the engine's channel for the fleet check", "", err)
	}
	now, within := c.now(), c.freshness()
	builds, versioned := c.newRunBuilds(described.GetVersioningInfo())
	missing := map[string]bool{}
	var anonymous int
	note := func(poller *taskqueuepb.PollerInfo) {
		identity := poller.GetIdentity()
		if identity == "" {
			anonymous++
			return
		}
		if !identityHas(identity, capability) {
			missing[identity] = true
		}
	}
	for _, poller := range described.GetPollers() {
		if !freshPoller(poller, now, within) {
			continue
		}
		build := ""
		if opts := poller.GetDeploymentOptions(); opts != nil && opts.GetBuildId() != "" &&
			opts.GetWorkerVersioningMode() != enumspb.WORKER_VERSIONING_MODE_UNVERSIONED {
			if opts.GetDeploymentName() != c.deployment {
				continue // another deployment's engine shares this namespace
			}
			build = opts.GetBuildId()
		}
		if versioned && !builds[build] {
			continue // a draining build: it never decides a run started now
		}
		note(poller)
	}
	if scope == ScopeWorkflowAndEvents {
		events, err := c.describeChannel(ctx, EventQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, false)
		if err != nil {
			return nil, c.fail(ReleaseOpRead, "describe the projection channel for the fleet check", "", err)
		}
		for _, poller := range events.GetPollers() {
			if freshPoller(poller, now, within) {
				note(poller)
			}
		}
	}
	out := make([]string, 0, len(missing)+anonymous)
	for identity := range missing {
		out = append(out, identity)
	}
	sort.Strings(out)
	for i := 0; i < anonymous; i++ {
		out = append(out, "")
	}
	return out, nil
}

// MissingEngineCapability returns the identity of every fresh poller of this
// deployment, on the engine workflow channel and on the engines' presence
// channel, that does not advertise capability; an empty/identity-less poller
// counts as missing (returned as ""). Pollers of another deployment are
// skipped. Any channel/describe error is returned (caller fails closed).
//
// Unlike MissingCapability, this checks every fresh poller of the deployment
// whatever its build or the channel's routing, and never narrows the workflow
// channel to the current and ramping builds: a keyed submission is decided by
// the claim protocol wherever an engine polls, so an old engine still
// registered on any draining build refuses the whole deployment. Presence
// pollers are filtered by the deployment their identity describes
// (ParseEngineDescription): one naming no deployment (an old release) is
// checked and one naming another deployment is skipped.
func (c *TemporalReleaseCluster) MissingEngineCapability(ctx context.Context, capability string) ([]string, error) {
	described, err := c.describeChannel(ctx, c.engineQueue, enumspb.TASK_QUEUE_TYPE_WORKFLOW, false)
	if err != nil {
		return nil, c.fail(ReleaseOpRead, "describe the engine's channel for the keyed capability check", "", err)
	}
	now, within := c.now(), c.freshness()
	missing := map[string]bool{}
	var anonymous int
	note := func(poller *taskqueuepb.PollerInfo) {
		identity := poller.GetIdentity()
		if identity == "" {
			anonymous++
			return
		}
		if !identityHas(identity, capability) {
			missing[identity] = true
		}
	}
	for _, poller := range described.GetPollers() {
		if !freshPoller(poller, now, within) {
			continue
		}
		if opts := poller.GetDeploymentOptions(); opts != nil &&
			opts.GetDeploymentName() != "" && opts.GetDeploymentName() != c.deployment {
			continue // another deployment's engine shares this namespace
		}
		note(poller)
	}
	presence, err := c.describeChannel(ctx, task.EnginesQueue, enumspb.TASK_QUEUE_TYPE_ACTIVITY, false)
	if err != nil {
		return nil, c.fail(ReleaseOpRead, "describe the engines' presence channel for the keyed capability check", "", err)
	}
	for _, poller := range presence.GetPollers() {
		if !freshPoller(poller, now, within) {
			continue
		}
		if d := ParseEngineDescription(poller.GetIdentity()); d.Deployment != "" && d.Deployment != c.deployment {
			continue // another deployment's engine shares the presence channel
		}
		note(poller)
	}
	out := make([]string, 0, len(missing)+anonymous)
	for identity := range missing {
		out = append(out, identity)
	}
	sort.Strings(out)
	for i := 0; i < anonymous; i++ {
		out = append(out, "")
	}
	return out, nil
}

// newRunBuilds is the set of builds a run started now lands on, and whether
// the channel's routing names one at all. A current version names its build;
// none names the unversioned pollers (""); a ramping version adds its build.
func (c *TemporalReleaseCluster) newRunBuilds(info *taskqueuepb.TaskQueueVersioningInfo) (map[string]bool, bool) {
	current := info.GetCurrentDeploymentVersion().GetBuildId()
	ramping := info.GetRampingDeploymentVersion().GetBuildId()
	if current == "" && ramping == "" {
		return nil, false
	}
	builds := map[string]bool{current: true}
	if ramping != "" {
		builds[ramping] = true
	}
	return builds, true
}
