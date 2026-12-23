package orker

import (
	"errors"
	"fmt"
	"strings"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/eachlines"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The five failure categories of the OCI Activity Contract (§8.1).
//
// They are re-exported from internal/task rather than redeclared. The Orker
// constructs them and the engine reads them back as the exact Temporal
// ApplicationError type strings, so a second spelling on this side would
// silently misclassify a failure. One owner, one string.
const (
	CategoryActivityFailed      = task.CategoryActivityFailed
	CategoryInfrastructureError = task.CategoryInfrastructureError
	CategoryContractViolation   = task.CategoryContractViolation
	CategoryTimedOut            = task.CategoryTimedOut
	CategoryCancelled           = task.CategoryCancelled
)

// Reason codes — the exhaustive §8.2 table. Every terminal failure names one,
// so a failure is machine-readable as well as human-readable (AGENTS.md §15).
//
// There is deliberately NO exit-code table. An earlier draft classified 126 as
// "not executable" and 127 as "command not found", both permanent — but a
// workload choosing `exit 126` produces a byte-identical status to the CLI's
// own diagnostic (§14.13), and POSIX makes 127 an ordinary shell "command not
// found", so a routine activity-shell failure would have been permanently
// un-retryable. The signal that genuinely separates "the runtime refused" from
// "the workload failed" is which runtime call failed, not a number: Create and
// Start returning an error means the container never ran.
const (
	ReasonContainerExitNonzero = "CONTAINER_EXIT_NONZERO"
	// ReasonContainerOOMKilled is a container the runtime reports was killed
	// by the kernel for exceeding its memory limit (its OOMKilled state or
	// oom event, which covers any process in the container). It is
	// ActivityFailed and retried under the task's policy, as an OOM-killed
	// exit was today.
	ReasonContainerOOMKilled = "CONTAINER_OOM_KILLED"
	ReasonContainerTimeout   = "CONTAINER_TIMEOUT"
	ReasonRuntimeRefused     = "RUNTIME_REFUSED"
	// ReasonContainerStoppedByRuntime is a container that ran and did not end on
	// its own: the runtime reports it was stopped from outside, by its daemon
	// shutting down or by someone asking the runtime to. Whatever code it exited
	// with is what the stop made of it, so it says nothing about the workload.
	ReasonContainerStoppedByRuntime = "CONTAINER_STOPPED_BY_RUNTIME"
	ReasonWorkspaceNotBindable      = "WORKSPACE_NOT_BINDABLE"
	ReasonWorkdirNotBindable        = "WORKDIR_NOT_BINDABLE"
	ReasonImagePullFailed           = "IMAGE_PULL_FAILED"
	ReasonImageDigestMismatch       = "IMAGE_DIGEST_MISMATCH"
	ReasonImageNotPinned            = "IMAGE_NOT_PINNED"
	ReasonValuesMissing             = "VALUES_MISSING"
	ReasonValuesMalformed           = "VALUES_MALFORMED"
	ReasonValuesTooLarge            = "VALUES_TOO_LARGE"
	// ReasonValuesContainSecret is a values.json that holds one of the
	// attempt's own secrets, in any spelling the masker knows. Not masked in
	// place: a result is data a dependent reads, and its bytes are hashed.
	ReasonValuesContainSecret = "VALUES_CONTAIN_SECRET"
	// ReasonMaskCapacityExceeded is an attempt whose secrets have more
	// masking forms than one masker holds: refused before its container
	// runs, since it could not be masked for its whole life.
	ReasonMaskCapacityExceeded = "MASK_CAPACITY_EXCEEDED"
	ReasonArtifactNotAFile     = "ARTIFACT_NOT_A_FILE"
	ReasonArtifactLimit        = "ARTIFACT_LIMIT_EXCEEDED"
	ReasonArtifactNameNotUTF8  = "ARTIFACT_NAME_NOT_UTF8"
	ReasonArtifactUploadFailed = "ARTIFACT_UPLOAD_FAILED"
	ReasonInputUnavailable     = "INPUT_ARTIFACT_UNAVAILABLE"
	ReasonInputCorrupt         = "INPUT_ARTIFACT_CORRUPT"
	ReasonInputTooLarge        = "INPUT_TOO_LARGE"
	ReasonRenderFailed         = "RENDER_FAILED"
	// ReasonTemplateBudgetExceeded is a template that went past its work or
	// output limits (dsl.TemplateBudgetExceededCode).
	ReasonTemplateBudgetExceeded = dsl.TemplateBudgetExceededCode
	ReasonWorkdirFailed          = "WORKDIR_FAILED"
	ReasonSecretUnresolved       = "SECRET_UNRESOLVED"
	ReasonSecretSchemeForbid     = "SECRET_SCHEME_FORBIDDEN"
	// ReasonSecretNotPermitted is a source outside this Orker's
	// ORK_ORKER_SECRET_ALLOW floor, or one of the Orker's own sources, which
	// no floor admits (SecurityPolicy.AllowsSecretSource). A policy refusal
	// refuses identically forever, so it is a ContractViolation and never
	// retried.
	ReasonSecretNotPermitted = "SECRET_NOT_PERMITTED"
	// ReasonNamespaceNotServed is a task of a namespace this Orker does not
	// serve (ORK_ORKER_NAMESPACES), or one whose input names a commit or memo
	// of a namespace other than its own, refused before anything of it is
	// read or written. Every Orker of a pool serves the same list, so it is
	// a ContractViolation and never retried.
	ReasonNamespaceNotServed = "NAMESPACE_NOT_SERVED"
	ReasonCommitReadFailed   = "COMMIT_READ_FAILED"
	ReasonCommitWriteFailed  = "COMMIT_WRITE_FAILED"
	ReasonCommitSchema       = "COMMIT_SCHEMA_UNSUPPORTED"
	ReasonCommitIdentity     = "COMMIT_IDENTITY_MISMATCH"
	ReasonCommitUndecodable  = "COMMIT_UNDECODABLE"
	// ReasonPayloadEncryptionNotConfigured: a sealed task reached an Orker
	// that has no source of run keys. Every Orker of a pool has the same
	// settings, so trying again would meet the same; never retried.
	ReasonPayloadEncryptionNotConfigured = "PAYLOAD_ENCRYPTION_NOT_CONFIGURED"
	// ReasonPayloadKeyUnavailable: the Orker could not get the key of the
	// task's run tree; retried under the task's policy.
	ReasonPayloadKeyUnavailable = "PAYLOAD_KEY_UNAVAILABLE"
	// ReasonPayloadUnreadable: a sealed task input does not open under its
	// run tree's key, or names another run than it is sealed for.
	ReasonPayloadUnreadable = "PAYLOAD_UNREADABLE"
	// ReasonPayloadKeyNotAdmitted: the engine refused the key of the task's
	// run, which it would refuse again (docs/PAYLOAD_ENCRYPTION.md, "How an
	// Orker gets a run's key"); never retried.
	ReasonPayloadKeyNotAdmitted = "PAYLOAD_KEY_NOT_ADMITTED"
	ReasonCommitTooLarge        = "COMMIT_TOO_LARGE"
	ReasonCommitNotConditional  = "COMMIT_STORE_NOT_CONDITIONAL"
	// ReasonCommitStoreUnavailable refuses boot: the conditional-create probe
	// got no answer, because the store could not be used at all. It says nothing
	// about conditional writes, which is what ReasonCommitNotConditional reports.
	ReasonCommitStoreUnavailable = "COMMIT_STORE_UNAVAILABLE"
	ReasonOutputNotReadable      = "OUTPUT_NOT_READABLE"
	ReasonValuesCorrupt          = "VALUES_CORRUPT"
	ReasonValuesRefetchFailed    = "VALUES_REFETCH_FAILED"
	ReasonResourceRefused        = "RESOURCE_REQUEST_REFUSED"
	// ReasonCapacityInvalid refuses boot: orker.capacity cannot be read, or
	// the per-task cap does not fit within it.
	ReasonCapacityInvalid    = "ORKER_CAPACITY_INVALID"
	ReasonNetworkModeRefused = "NETWORK_MODE_REFUSED"
	// ReasonRunAsOrkerUnavailable is a task that asks to run as the Orker's
	// own user (runAsOrkerUser, or ORK_ORKER_FORCE_USER) on an Orker whose
	// boot probe found that doing so does not land as the Orker: a user
	// namespace maps the uid to another host user, so the hatch would not
	// make the workload's files readable. A host fact a retry on the same
	// Orker cannot change, so it is not retried; under ORK_ORKER_FORCE_USER
	// it is a boot refusal instead.
	ReasonRunAsOrkerUnavailable = "RUN_AS_ORKER_UNAVAILABLE"
	// ReasonIdentityNotConfigured is a task that holds an identity on an
	// Orker that reaches no engine (orker.engine unset), so nothing can
	// issue its token. A host fact, not retried, on the precedent of
	// RUN_AS_ORKER_UNAVAILABLE.
	ReasonIdentityNotConfigured = "IDENTITY_NOT_CONFIGURED"
	// ReasonSecretsStorageUnavailable is a task that names a secret on an
	// Orker of orker.secrets.dir memory whose boot found no memory-backed
	// directory for secrets: a secret is never written to disk. Refused
	// after the commit check and the memo step, so a committed result or a
	// memo hit is never refused for it. A host fact, not retried, on the
	// precedent of RUN_AS_ORKER_UNAVAILABLE.
	ReasonSecretsStorageUnavailable = "SECRETS_STORAGE_UNAVAILABLE"
	// ReasonIdentityNotServed is a task that holds an identity on an Orker
	// whose self-check does not now find it serves task identity: its
	// engine did not answer, does not grant it the mint at its pool, or its
	// storage credential is not confirmed scoped, or the check has not
	// answered yet since boot. Retryable, but only under the task's own
	// retry policy: it is no interruption, so a task without retry: fails.
	ReasonIdentityNotServed = "IDENTITY_NOT_SERVED"
	// ReasonEachItemUnavailable is a fan-out item whose array no longer
	// resolves to the one the engine counted:
	// unreachable while the store honours its digests, stated rather than
	// guessed at.
	ReasonEachItemUnavailable = "EACH_ITEM_UNAVAILABLE"
	// ReasonOrkerStopped is an attempt this Orker took back because the
	// process itself was stopping (SIGTERM, SIGINT): its container, if it had
	// one, got the cancellation sequence, and the Orker reports the attempt
	// itself before it exits (stop.go). A pinned member it stopped is
	// recorded so and not reported: its pin fails PIN_HOST_LOST. Retried under
	// the task's policy.
	ReasonOrkerStopped = "ORKER_STOPPED"
	// ReasonReportUndelivered is a handed-back attempt whose report the
	// cluster never took before the Orker's report deadline. It is written to
	// the attempt's record only: the cluster, which never heard of it, times
	// the attempt out once its heartbeats stop.
	ReasonReportUndelivered = "REPORT_UNDELIVERED"
	// ReasonHeartbeatLost is an attempt stopped because its heartbeat could not
	// reach the cluster within the heartbeat interval. Nobody cancelled the
	// task: the SDK cancels the attempt locally when a heartbeat RPC keeps
	// failing a retryable status. Retried under the task's policy.
	ReasonHeartbeatLost = "ORKER_HEARTBEAT_LOST"
	// ReasonAttemptStoreUnavailable is an attempt that could not claim its
	// ordinal: the attempt store refused or did not answer the claim on every
	// try (attempt_ordinal.go). The attempt did nothing: it created no
	// container, wrote no record and streamed no log. Retried under the
	// task's policy.
	ReasonAttemptStoreUnavailable = "ATTEMPT_STORE_UNAVAILABLE"
	// ReasonRuntimeStateUnknown is an attempt whose container start failed
	// and whose runtime could not then say whether the container started: the
	// inspect that decides it failed too (E92 R8-1). The container was stopped
	// and removed, but it may have run, so a re-run can repeat an external side
	// effect. A never-started fault: it resets no never-started count, so a
	// broken daemon cannot re-dispatch a task forever.
	ReasonRuntimeStateUnknown = "RUNTIME_STATE_UNKNOWN"
	// ReasonRunContextUnavailable is an attempt whose run-context object the
	// store did not answer for (or that this Orker has no store for), so its
	// task.json could not be written. Retried under the task's policy.
	ReasonRunContextUnavailable = "RUN_CONTEXT_UNAVAILABLE"
	// ReasonRunContextMissing is an attempt whose run-context object the
	// store says is not there. Retried under the task's policy.
	ReasonRunContextMissing = "RUN_CONTEXT_MISSING"
	// ReasonRunContextInvalid is an attempt whose run-context object is not
	// what its name says: other bytes, no object, or no entry for the run.
	// Never retried: its bytes cannot change.
	ReasonRunContextInvalid = "RUN_CONTEXT_INVALID"

	// Image supply-chain policy (docs/DEPLOY.md "Image supply-chain policy"), re-exported
	// from internal/task so the engine and the Orker spell one refusal one
	// way. The first three refuse identically forever; the fourth is a
	// registry that could not be asked, classified as IMAGE_PULL_FAILED is.
	ReasonImageNotPermitted         = task.ReasonImageNotPermitted
	ReasonImageNotSigned            = task.ReasonImageNotSigned
	ReasonImageSignatureInvalid     = task.ReasonImageSignatureInvalid
	ReasonImageSignatureUnavailable = task.ReasonImageSignatureUnavailable

	// ReasonPanic is not a Failure the Orker constructs and reports to the
	// engine — a panic unwinds through Execute's own re-panic, and Temporal's
	// activity worker turns that into its own error, never a Failure.
	// AttemptObserver.End still needs a code for it: an observer wired to
	// per-reason metrics must see something for the one exit path that isn't
	// a normal return, rather than a blank Reason indistinguishable from
	// success.
	ReasonPanic = "PANIC"
)

// ReasonBindProbeImageUnavailable is a boot refusal: the bind probe's own image
// could not be pulled, which says nothing about whether the work root can be
// bound (WORKDIR_NOT_BINDABLE).
const ReasonBindProbeImageUnavailable = "BIND_PROBE_IMAGE_UNAVAILABLE"

// ReasonBindProbeTimedOut is a boot refusal: the container daemon was too slow
// for the bind probe — it did not answer the probe's image inspect within the
// probe's budget, or it did not start the probe's container within it on two
// attempts, whether it said nothing or said its own deadline had passed. A
// daemon too slow to start a container says nothing about whether the work
// root can be bound (WORKDIR_NOT_BINDABLE), and naming it as unbindable sends
// an operator to the wrong fix.
const ReasonBindProbeTimedOut = "BIND_PROBE_TIMED_OUT"

// ReasonRuntimePostureRefused is a boot refusal: the container runtime did not
// give the boot probe's container, which is built exactly as a task's is, the
// posture §9.2 enforces. It refused to run it for a reason that is neither an
// unbindable path nor a deadline, or the container exited non-zero, or what
// the container saw from inside was weaker: privileges it could gain,
// capabilities, no seccomp filter, a writable /run, /var/tmp or root, a /tmp
// it could execute from, a proxy variable it was never given, or cgroup
// limits other than the ones it asked for.
const ReasonRuntimePostureRefused = "RUNTIME_POSTURE_REFUSED"

// reasonCategory is the §8.2 table, as data.
//
// It is a map rather than a switch so a code with no row is a detectable
// programming error rather than a silent default. categoryFor panics on a
// miss in tests via TestReasonCodes_AllHaveCategories; at runtime an unknown
// code degrades to InfrastructureError, which is retryable — the safe
// direction, because the alternative is refusing to retry something nobody
// classified.
var reasonCategory = map[string]string{
	ReasonContainerExitNonzero:           CategoryActivityFailed,
	ReasonContainerOOMKilled:             CategoryActivityFailed,
	ReasonContainerTimeout:               CategoryTimedOut,
	ReasonRuntimeRefused:                 CategoryInfrastructureError,
	ReasonContainerStoppedByRuntime:      CategoryInfrastructureError,
	ReasonWorkspaceNotBindable:           CategoryInfrastructureError,
	ReasonWorkdirNotBindable:             CategoryInfrastructureError,
	ReasonImagePullFailed:                CategoryInfrastructureError,
	ReasonImageDigestMismatch:            CategoryContractViolation,
	ReasonImageNotPinned:                 CategoryContractViolation,
	ReasonValuesMissing:                  CategoryContractViolation,
	ReasonValuesMalformed:                CategoryContractViolation,
	ReasonValuesTooLarge:                 CategoryContractViolation,
	ReasonValuesContainSecret:            CategoryContractViolation,
	ReasonMaskCapacityExceeded:           CategoryContractViolation,
	ReasonArtifactNotAFile:               CategoryContractViolation,
	ReasonArtifactLimit:                  CategoryContractViolation,
	ReasonArtifactNameNotUTF8:            CategoryContractViolation,
	ReasonArtifactUploadFailed:           CategoryInfrastructureError,
	ReasonInputUnavailable:               CategoryInfrastructureError,
	ReasonInputCorrupt:                   CategoryContractViolation,
	ReasonInputTooLarge:                  CategoryContractViolation,
	ReasonRenderFailed:                   CategoryContractViolation,
	ReasonTemplateBudgetExceeded:         CategoryContractViolation,
	ReasonWorkdirFailed:                  CategoryInfrastructureError,
	ReasonProfileNotOffered:              CategoryInfrastructureError,
	ReasonProfileChanged:                 CategoryInfrastructureError,
	ReasonProfileDrifted:                 CategoryInfrastructureError,
	ReasonProfileContractNotServed:       CategoryInfrastructureError,
	ReasonProfileDeclarationMismatch:     CategoryContractViolation,
	ReasonGPUCountRequired:               CategoryContractViolation,
	ReasonGPUUnitsUnavailable:            CategoryInfrastructureError,
	ReasonSecretUnresolved:               CategoryInfrastructureError,
	ReasonSecretSchemeForbid:             CategoryContractViolation,
	ReasonSecretNotPermitted:             CategoryContractViolation,
	ReasonNamespaceNotServed:             CategoryContractViolation,
	ReasonCommitReadFailed:               CategoryInfrastructureError,
	ReasonCommitWriteFailed:              CategoryInfrastructureError,
	ReasonCommitSchema:                   CategoryContractViolation,
	ReasonCommitIdentity:                 CategoryContractViolation,
	ReasonCommitUndecodable:              CategoryContractViolation,
	ReasonPayloadEncryptionNotConfigured: CategoryInfrastructureError,
	ReasonPayloadKeyUnavailable:          CategoryInfrastructureError,
	ReasonPayloadUnreadable:              CategoryContractViolation,
	ReasonPayloadKeyNotAdmitted:          CategoryInfrastructureError,
	ReasonCommitTooLarge:                 CategoryContractViolation,
	ReasonCommitNotConditional:           CategoryInfrastructureError,
	ReasonCommitStoreUnavailable:         CategoryInfrastructureError,
	ReasonOutputNotReadable:              CategoryContractViolation,
	ReasonValuesCorrupt:                  CategoryContractViolation,
	ReasonValuesRefetchFailed:            CategoryInfrastructureError,
	ReasonResourceRefused:                CategoryContractViolation,
	ReasonResourceAdmissionMismatch:      CategoryContractViolation,
	ReasonNetworkModeRefused:             CategoryContractViolation,
	ReasonEachItemUnavailable:            CategoryContractViolation,
	// The line indexer's refusals (IndexEachLines): the source decides them.
	eachlines.ReasonLineInvalid:     CategoryContractViolation,
	eachlines.ReasonTooManyItems:    CategoryContractViolation,
	eachlines.ReasonSourceTooLarge:  CategoryContractViolation,
	eachlines.ReasonBatchTooLarge:   CategoryContractViolation,
	eachlines.ReasonExpansionFailed: CategoryInfrastructureError,
	ReasonOrkerStopped:              CategoryInfrastructureError,
	ReasonReportUndelivered:         CategoryInfrastructureError,
	ReasonHeartbeatLost:             CategoryInfrastructureError,
	ReasonAttemptStoreUnavailable:   CategoryInfrastructureError,
	ReasonRuntimeStateUnknown:       CategoryInfrastructureError,
	ReasonRunContextUnavailable:     CategoryInfrastructureError,
	ReasonRunContextMissing:         CategoryInfrastructureError,
	ReasonRunContextInvalid:         CategoryContractViolation,

	ReasonRunAsOrkerUnavailable:     CategoryInfrastructureError,
	ReasonIdentityNotConfigured:     CategoryInfrastructureError,
	ReasonSecretsStorageUnavailable: CategoryInfrastructureError,
	ReasonIdentityNotServed:         CategoryInfrastructureError,
	// What a mint's answer ends an attempt with (identity_mint.go).
	identity.ReasonUnavailable:       CategoryInfrastructureError,
	identity.ReasonEngineRefused:     CategoryInfrastructureError,
	identity.ReasonAttemptNotHeld:    CategoryInfrastructureError,
	identity.ReasonNotAdmitted:       CategoryContractViolation,
	identity.ReasonTaskNotAsAdmitted: CategoryInfrastructureError,
	identity.ReasonAttemptsExhausted: CategoryInfrastructureError,
	identity.ReasonAttemptExpired:    CategoryInfrastructureError,
	identity.ReasonRevoked:           CategoryContractViolation,
	ReasonIdentitySpecSkew:           CategoryInfrastructureError,
	ReasonIdentityClockSkew:          CategoryInfrastructureError,
	ReasonIdentityRefreshFailed:      CategoryInfrastructureError,
	// What a provider's answer ends an attempt with (provider.Classify and
	// its fixed outcomes; held equal by a test).
	provider.ReasonProviderUnavailable:       CategoryInfrastructureError,
	provider.ReasonCredentialRefreshFailed:   CategoryInfrastructureError,
	provider.ReasonCredentialRefused:         CategoryContractViolation,
	provider.ReasonSecretAccessDenied:        CategoryContractViolation,
	provider.ReasonSecretNotFound:            CategoryContractViolation,
	provider.ReasonProviderRequestInvalid:    CategoryContractViolation,
	provider.ReasonSecretTooLarge:            CategoryContractViolation,
	provider.ReasonProviderNotConfigured:     CategoryInfrastructureError,
	provider.ReasonProviderContractViolation: CategoryInfrastructureError,
	ReasonProviderSetup:                      CategoryInfrastructureError,
	// What the engine's answer to a commit ends an attempt with
	// (recorded_results.go).
	ReasonCommitEngineUnavailable:   CategoryInfrastructureError,
	ReasonCommitEngineRefused:       CategoryInfrastructureError,
	ReasonUpstreamNotRecorded:       CategoryInfrastructureError,
	ReasonRequiredResultNotRecorded: CategoryInfrastructureError,

	ReasonImageNotPermitted:         CategoryContractViolation,
	ReasonImageNotSigned:            CategoryContractViolation,
	ReasonImageSignatureInvalid:     CategoryContractViolation,
	ReasonImageSignatureUnavailable: CategoryInfrastructureError,
	ReasonBindProbeImageUnavailable: CategoryInfrastructureError,
	ReasonBindProbeTimedOut:         CategoryInfrastructureError,
	ReasonRuntimePostureRefused:     CategoryInfrastructureError,
	ReasonMetadataEndpointReachable: CategoryInfrastructureError,
	ReasonMetadataProbeFailed:       CategoryInfrastructureError,
}

// retryableReason overrides the category's own default for the five codes
// where they differ (§8.2).
//
// WORKSPACE_NOT_BINDABLE, WORKDIR_NOT_BINDABLE, COMMIT_STORE_NOT_CONDITIONAL
// and RUN_AS_ORKER_UNAVAILABLE are InfrastructureError — the category whose
// default is "retry" — but all four are host misconfigurations that retrying
// cannot fix. Retrying them would loop against a deterministic fact, which
// AGENTS.md §11 forbids as loudly as it forbids a stuck state.
// COMMIT_STORE_UNAVAILABLE refuses boot, so no attempt exists to retry: the
// Orker exits, and whatever supervises it decides whether to start it again.
var retryableReason = map[string]bool{
	ReasonWorkspaceNotBindable:   false,
	ReasonWorkdirNotBindable:     false,
	ReasonCommitNotConditional:   false,
	ReasonCommitStoreUnavailable: false,
	// Every Orker of a pool has the same settings (AGENTS.md §5).
	ReasonPayloadEncryptionNotConfigured: false,
	// The engine's answer would be given again identically.
	ReasonPayloadKeyNotAdmitted: false,
	// The boot probe's finding, which is the host's and not the moment's.
	ReasonRunAsOrkerUnavailable: false,
	// orker.engine is unset on this Orker, which a retry here cannot change.
	ReasonIdentityNotConfigured:     false,
	ReasonSecretsStorageUnavailable: false,
	// The mint's answers that would be given again identically: the task
	// the Orker was dispatched is not the one admitted, or the attempt may
	// hold no identity (identity_mint.go).
	identity.ReasonTaskNotAsAdmitted: false,
	identity.ReasonAttemptsExhausted: false,
	identity.ReasonAttemptExpired:    false,
	// A provider this Orker does not declare, and one that broke its
	// contract at setup, would be the same again.
	provider.ReasonProviderNotConfigured:     false,
	provider.ReasonProviderContractViolation: false,
	// No retry of the dependent makes an upstream's record appear, and a
	// task a record it follows lacks is refused again (recorded_results.go).
	ReasonUpstreamNotRecorded:       false,
	ReasonRequiredResultNotRecorded: false,
}

// CategoryFor answers which of the five categories a reason code belongs to.
func CategoryFor(reason string) string {
	if category, ok := reasonCategory[reason]; ok {
		return category
	}
	return CategoryInfrastructureError
}

// RetryableReason answers whether Temporal should try a reason code again.
//
// The category supplies the default and the override table supplies the four
// exceptions. ContractViolation and TimedOut are never retryable (the same
// statement task.NonRetryableCategories makes); the answer becomes the
// non-retryable flag on the ApplicationError, which wins over any policy.
func RetryableReason(reason string) bool {
	if explicit, ok := retryableReason[reason]; ok {
		return explicit
	}
	switch CategoryFor(reason) {
	case CategoryContractViolation, CategoryTimedOut, CategoryCancelled:
		return false
	default:
		return true
	}
}

// CategoryEnum maps a category string to the proto enum the engine records on
// Error.category, so the UI can say "contract violation — this image did not
// write values.json" instead of rendering a Go error string (§8.3).
func CategoryEnum(category string) orkstackv1.FailureCategory {
	switch category {
	case CategoryActivityFailed:
		return orkstackv1.FailureCategory_FAILURE_CATEGORY_ACTIVITY_FAILED
	case CategoryInfrastructureError:
		return orkstackv1.FailureCategory_FAILURE_CATEGORY_INFRASTRUCTURE_ERROR
	case CategoryContractViolation:
		return orkstackv1.FailureCategory_FAILURE_CATEGORY_CONTRACT_VIOLATION
	case CategoryTimedOut:
		return orkstackv1.FailureCategory_FAILURE_CATEGORY_TIMED_OUT
	case CategoryCancelled:
		return orkstackv1.FailureCategory_FAILURE_CATEGORY_CANCELLED
	default:
		return orkstackv1.FailureCategory_FAILURE_CATEGORY_UNSPECIFIED
	}
}

// Failure is one terminal activity failure, before it becomes a Temporal
// error. It pairs the machine-readable reason with the human-readable message
// AGENTS.md §15 requires of every terminal failure, and carries the detail
// message that makes a failed attempt as inspectable as a successful one.
type Failure struct {
	// Reason is the §8.2 code.
	Reason string
	// Message is the human-readable explanation. It names the specific thing:
	// the file and its mode for OUTPUT_NOT_READABLE, the uri and its size for
	// COMMIT_UNDECODABLE.
	Message string
	// Detail is the transport for everything a failed attempt produced —
	// uploaded artifacts, stream references, scan notes. Nil when the failure
	// happened before there was anything to report.
	Detail *orkstackv1.ActivityFailureDetail
	// Cause is the underlying error, kept for %w chains and for the Orker's
	// own logs. It is never what the engine reports: the reason and message
	// are.
	Cause error
	// NeverStarted: the attempt started no container, so it did no work (E92
	// §4.2): an attempt handed back before it began, or one whose claim the
	// store refused. It decides whether a never-started reason may be
	// emitted as a typed interruption (emission.go).
	NeverStarted bool
	// DuringStop: this Orker's stop had begun when the failure was observed,
	// read then and not when it is reported, so a container its runtime
	// stopped just before the stop is not taken for the stop's doing.
	DuringStop bool
	// RuntimeWentAway: the container was stopped from outside as its runtime
	// went away (ExitStatus.RuntimeWentAway). Named in its message, and it
	// makes CONTAINER_STOPPED_BY_RUNTIME an interruption the Orker may emit
	// though it was not stopping (mayEmit).
	RuntimeWentAway bool
	// UnrecordedUpstream is, for REQUIRED_RESULT_NOT_RECORDED, the task the
	// engine named, a task id; TemporalError puts it on the detail.
	UnrecordedUpstream string
}

// Error implements error.
func (f *Failure) Error() string {
	if f.Message == "" {
		return f.Reason
	}
	return f.Reason + ": " + f.Message
}

// Unwrap exposes the cause to errors.Is / errors.As.
func (f *Failure) Unwrap() error { return f.Cause }

// Category is the §8.1 category this failure's reason belongs to.
func (f *Failure) Category() string { return CategoryFor(f.Reason) }

// GetDetail is the nil-safe accessor, spelled the way the generated proto
// getters are: a Failure is nil on the success and panic paths, and a caller
// projecting an attempt reads the detail without first asking which path it is
// on.
func (f *Failure) GetDetail() *orkstackv1.ActivityFailureDetail {
	if f == nil {
		return nil
	}
	return f.Detail
}

// Fail builds a Failure with a formatted message.
func Fail(reason string, format string, args ...any) *Failure {
	return &Failure{Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// FailCause builds a Failure that wraps an underlying error.
//
// A cause the namespace guard refused (artifacts.ErrNamespaceNotServed) is
// NAMESPACE_NOT_SERVED whatever step met it: the store was never asked, and
// a retry is refused the same way, so it is never that step's retryable
// store failure.
func FailCause(reason string, cause error, format string, args ...any) *Failure {
	if errors.Is(cause, artifacts.ErrNamespaceNotServed) {
		reason = ReasonNamespaceNotServed
	}
	return &Failure{Reason: reason, Message: fmt.Sprintf(format, args...), Cause: cause}
}

// WithDetail attaches the failure transport and returns the same Failure, so a
// construction site can stay one expression.
func (f *Failure) WithDetail(detail *orkstackv1.ActivityFailureDetail) *Failure {
	if detail != nil {
		detail.ReasonCode = f.Reason
		detail.Category = CategoryEnum(f.Category())
	}
	f.Detail = detail
	return f
}

// ErrorProto renders this failure as the shared Error message, in exactly the
// shape the engine's recordFailure produces for the same failure once it has
// crossed Temporal: code is the §8.2 reason, category the §8.1 category,
// retryable comes from RetryableReason, message from Error(), and details are
// the scan notes attached to the task's own name.
//
// It exists so the attempt record (§7.1, pkg/artifacts/attempts.go) says
// exactly what TaskRun.error will say for the LAST attempt — a timeline whose
// intermediate rows were spelled differently from its final row would make an
// operator compare two vocabularies. The engine cannot call this: by the time
// it records a failure, the Failure is gone and what it holds is a Temporal
// ApplicationError carrying an ActivityFailureDetail. Two producers of one
// shape, kept in step by TestFailureErrorProto_MatchesTheEngineShape.
//
// taskID is a parameter rather than a field because a Failure names the reason
// and the message, not the coordinates: every construction site would have had
// to remember to fill one.
func (f *Failure) ErrorProto(taskID string) *orkstackv1.Error {
	if f == nil {
		return nil
	}
	details := fmt.Sprintf("task %q", taskID)
	if notes := f.Detail.GetScanNotes(); len(notes) > 0 {
		// Scan notes are notes ON the workload's error, never a replacement
		// for it (§7.1 step 14).
		details = details + "; " + strings.Join(notes, "; ")
	}
	return &orkstackv1.Error{
		Code:      f.Reason,
		Message:   f.Error(),
		Details:   details,
		Retryable: RetryableReason(f.Reason),
		Category:  CategoryEnum(f.Category()),
	}
}

// TemporalError converts a Failure into the error an activity returns.
//
// The category is the ApplicationError TYPE, because that is what
// NonRetryableErrorTypes matches. The reason code is not the type: it is far
// more granular than a retry policy should have to enumerate, and it travels
// in the detail instead, where the engine reads it into Error.code.
//
// A non-retryable category is additionally constructed with
// NewNonRetryableApplicationError. The constructor's flag always wins over the
// policy list, so a task whose retry: policy forgot to list the category still
// cannot loop on a contract violation.
//
// f.Cause does not cross: the message already says what it knows, and the SDK
// would send the cause as a second ApplicationError named after its Go type and
// marked retryable, whatever RetryableReason answers for this failure.
func (f *Failure) TemporalError() error {
	detail := f.Detail
	if detail == nil {
		detail = &orkstackv1.ActivityFailureDetail{
			ReasonCode: f.Reason,
			Category:   CategoryEnum(f.Category()),
		}
	}
	if f.UnrecordedUpstream != "" {
		detail = proto.CloneOf(detail)
		detail.UnrecordedUpstream = f.UnrecordedUpstream
	}
	category := f.Category()
	message := f.Error()
	if !RetryableReason(f.Reason) {
		return temporal.NewNonRetryableApplicationError(message, category, nil, detail)
	}
	// The detail is the only argument after the type: the engine's
	// Details(&detail) reads the first slot, and a failed attempt's artifacts,
	// exit code and scan notes are in it
	// (TestIntegration_AFailedTaskStillPublishesWhatItProduced).
	return temporal.NewApplicationError(message, category, detail)
}

// StampStart records when the attempt began on the failure's transport, so
// TaskRun.started_at is filled for a failed task exactly as for a succeeded
// one. A failure that reached here without a detail — a Validate refusal, a
// workdir error — gets the same minimal detail TemporalError would have
// built for it, with the start added.
func (f *Failure) StampStart(startedAt *timestamppb.Timestamp) *Failure {
	if f == nil {
		return nil
	}
	if f.Detail == nil {
		f.Detail = &orkstackv1.ActivityFailureDetail{
			ReasonCode: f.Reason,
			Category:   CategoryEnum(f.Category()),
		}
	}
	f.Detail.StartedAt = startedAt
	return f
}
