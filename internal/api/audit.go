package api

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/enumname"
	"github.com/orkstack/orkstack/internal/listfilter"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// The control-plane audit trail records one immutable object per call of a
// control-plane WRITE RPC, succeeded or refused, from one Connect interceptor
// over every handler NewMux mounts — so no handler can forget to record
// itself — plus two explicit calls in the legacy webhook HTTP adapter, which
// the interceptor cannot see.
//
// Two rules keep it from becoming something else. It records writes only: a
// read is never an audit event, or the volume becomes a log pipeline and
// telemetry already is one (AGENTS.md §11). And a failed audit write is logged
// and counted, never fatal to the operation: an audit-store outage must not
// stop an operator holding a namespace during an incident.

// AuditPrincipalHeader is the request header a deployment's gateway asserts
// the caller's identity in. In asserted mode OrkStack records its value and
// does not verify it; it is read only by authn.Recorded.
const AuditPrincipalHeader = authn.PrincipalHeader

// auditWriteTimeout bounds the synchronous store write after a handler
// returns. It runs on a context detached from the request's cancellation
// (context.WithoutCancel): a caller that hangs up after its write landed must
// not be the reason the write went unrecorded.
const auditWriteTimeout = 5 * time.Second

const (
	// DefaultAuditLookback is the window a listing with no `since` covers,
	// counted back from `until`.
	DefaultAuditLookback = 7 * 24 * time.Hour
	// DefaultAuditPageSize is the page size a listing with page_size 0 gets.
	DefaultAuditPageSize = 50
	// MaxAuditPageSize is the largest page a listing may ask for. A larger
	// request is refused, not clamped.
	MaxAuditPageSize = 200

	// auditOutcomeWritten and auditOutcomeDropped are the two outcomes an
	// AuditCounter is told.
	auditOutcomeWritten = "written"
	auditOutcomeDropped = "dropped"

	// auditCreateAttempts bounds retries of a create-only put whose freshly
	// drawn id collided — 64 random bits within one nanosecond stamp, so in
	// practice never.
	auditCreateAttempts = 3

	// auditNoTarget is the target of a refused write whose object was never
	// resolved (a document that did not compile, a webhook never created).
	auditNoTarget = "-"
)

// AuditCounter is the telemetry seam. Nil is a no-op.
type AuditCounter interface {
	// CountAudit records one attempt to write an audit record: outcome is
	// "written" or "dropped".
	CountAudit(ctx context.Context, action, outcome string)
}

// AuditRecorder writes one record per audited call. Beside it, only what a
// concurrency limit does with a reset is recorded (engine.RecordConcurrencyReset).
type AuditRecorder struct {
	store   artifacts.AuditStore
	counter AuditCounter
	logger  *slog.Logger
	now     func() time.Time
}

// NewAuditRecorder builds a recorder over store. A nil store yields a nil
// recorder, whose Record is a no-op.
func NewAuditRecorder(store artifacts.AuditStore, counter AuditCounter, logger *slog.Logger, now func() time.Time) *AuditRecorder {
	if store == nil {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	return &AuditRecorder{store: store, counter: counter, logger: logger, now: now}
}

// Record writes rec, best-effort. It never returns an error to a handler:
// a store failure is logged (warn: action, target, principal, error) and
// counted (outcome "dropped"), and the caller's own response is unchanged.
//
// The write is synchronous — a test, an operator and a second replica can read
// the record the moment the response arrives — on a context detached from the
// caller's cancellation and bounded by auditWriteTimeout. A record with no id
// or time is stamped here from the recorder's clock.
func (r *AuditRecorder) Record(ctx context.Context, rec *orkstackv1.AuditRecord) {
	_ = r.RecordErr(ctx, rec)
}

// RecordErr is Record that also returns the store's failure, for the few
// records that are not best-effort: a break-glass use is logged whole when
// it fails, and `ork --set-mode-record` changes nothing without its record.
func (r *AuditRecorder) RecordErr(ctx context.Context, rec *orkstackv1.AuditRecord) error {
	if r == nil || rec == nil {
		return errors.New("no audit store is configured")
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), auditWriteTimeout)
	defer cancel()
	if rec.GetSchemaVersion() != artifacts.AuditSchemaVersionVerified {
		rec.SchemaVersion = artifacts.AuditSchemaVersion
	}
	if rec.GetAt() == nil {
		rec.At = timestamppb.New(r.now().UTC())
	}
	if rec.GetId() == "" {
		rec.Id = artifacts.NewAuditID(rec.GetAt().AsTime())
	}
	var err error
	for attempt := 0; attempt < auditCreateAttempts; attempt++ {
		err = r.store.PutAuditRecord(ctx, rec)
		if !errors.Is(err, artifacts.ErrAuditRecordExists) {
			break
		}
		rec.Id = artifacts.NewAuditID(rec.GetAt().AsTime())
	}
	outcome := auditOutcomeWritten
	if err != nil {
		outcome = auditOutcomeDropped
		r.logger.Warn("audit record dropped",
			"action", rec.GetAction(),
			"target", rec.GetTarget(),
			"principal", rec.GetPrincipal(),
			"error", err)
	}
	if r.counter != nil {
		r.counter.CountAudit(ctx, rec.GetAction(), outcome)
	}
	return err
}

// auditEntry is what an extractor derives from one call.
type auditEntry struct {
	Action, Namespace, Target, Detail string
}

// auditNote is what a handler adds to its own record's detail, such as the
// access revision a write produced, which neither its request nor its
// response carries.
type auditNote struct{ detail, always string }

type auditNoteKey struct{}

// noteAudit adds detail to the record the audit interceptor writes for this
// request; outside an audited write it does nothing.
func noteAudit(ctx context.Context, detail string) {
	if n, ok := ctx.Value(auditNoteKey{}).(*auditNote); ok {
		n.detail = strings.TrimSpace(n.detail + " " + detail)
	}
}

// noteAuditAlways adds detail to the record whether or not the call
// succeeds: what a destructive call did before it failed.
func noteAuditAlways(ctx context.Context, detail string) {
	if n, ok := ctx.Value(auditNoteKey{}).(*auditNote); ok {
		n.always = strings.TrimSpace(n.always + " " + detail)
	}
}

// auditExtractor derives the entry from the request and, on success, the
// response. resp is nil when the handler returned an error. An entry with no
// Action records nothing: the request wrote nothing (a PauseRun dry run).
type auditExtractor func(req, resp proto.Message) auditEntry

// auditedProcedures is the complete classification of the audited writes: one
// row per control-plane write RPC. The extractors below are the ONLY readers
// of request fields for the trail, and none of them reads a webhook signing
// secret or a trigger token (RegisterWebhookRequest.secret,
// RegisterWebhookResponse.secret, CreateTriggerResponse.secret).
//
// A refused call records the request's namespace resolved ("" is spelled
// "default"), because the handler never resolved anything; a successful one
// reads the resolved coordinate from the response where it carries one.
var auditedProcedures = map[string]auditExtractor{
	// Access changes: every AccessService write, with the revision it
	// produced (the handler notes it); the diff is the revision itself.
	orkstackv1connect.AccessServiceCreateRoleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CreateRoleRequest)
		return auditEntry{Action: "access.role.create", Target: in.GetRole().GetName()}
	},
	orkstackv1connect.AccessServiceUpdateRoleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateRoleRequest)
		return auditEntry{Action: "access.role.update", Target: in.GetRole().GetName()}
	},
	orkstackv1connect.AccessServiceDeleteRoleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteRoleRequest)
		return auditEntry{Action: "access.role.delete", Target: in.GetName()}
	},
	orkstackv1connect.AccessServiceCreateBindingProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CreateBindingRequest)
		b := in.GetBinding()
		return auditEntry{Action: "access.binding.create", Target: b.GetName(), Detail: "role=" + b.GetRole() + " scope=" + b.GetScope()}
	},
	orkstackv1connect.AccessServiceUpdateBindingProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateBindingRequest)
		b := in.GetBinding()
		return auditEntry{Action: "access.binding.update", Target: b.GetName(), Detail: "role=" + b.GetRole() + " scope=" + b.GetScope()}
	},
	orkstackv1connect.AccessServiceDeleteBindingProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteBindingRequest)
		return auditEntry{Action: "access.binding.delete", Target: in.GetName()}
	},
	orkstackv1connect.AccessServiceCreateServiceAccountProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CreateServiceAccountRequest)
		return auditEntry{Action: "access.service-account.create", Target: in.GetServiceAccount().GetName()}
	},
	orkstackv1connect.AccessServiceUpdateServiceAccountProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateServiceAccountRequest)
		return auditEntry{Action: "access.service-account.update", Target: in.GetServiceAccount().GetName()}
	},
	orkstackv1connect.AccessServiceDeleteServiceAccountProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteServiceAccountRequest)
		return auditEntry{Action: "access.service-account.delete", Target: in.GetName()}
	},
	orkstackv1connect.AccessServiceSetPrincipalDisabledProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.SetPrincipalDisabledRequest)
		action := "access.principal.enable"
		if in.GetDisabled() {
			action = "access.principal.disable"
		}
		return auditEntry{Action: action, Target: in.GetPrincipalId()}
	},
	orkstackv1connect.AccessServiceRevokeSigninsProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RevokeSigninsRequest)
		detail := "all"
		if len(in.GetPublicIds()) > 0 {
			detail = "public_ids=" + strings.Join(in.GetPublicIds(), ",")
		}
		if out, ok := resp.(*orkstackv1.RevokeSigninsResponse); ok && out != nil {
			detail += " revoked=" + strconv.Itoa(int(out.GetRevoked()))
		}
		return auditEntry{Action: "access.signins.revoke", Target: in.GetPrincipalId(), Detail: detail}
	},
	orkstackv1connect.AccessServiceAcknowledgeAccessRevisionProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.AcknowledgeAccessRevisionRequest)
		return auditEntry{Action: "access.revision.acknowledge", Target: strconv.FormatInt(in.GetRevision(), 10), Detail: "sha256=" + in.GetSha256()}
	},
	// The mode record comes down by this command, never by one replica's
	// configuration: its record names the mode it replaced and whether the
	// wait for duplicate retries was skipped.
	orkstackv1connect.AccessServiceLowerAuthModeProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.LowerAuthModeRequest)
		entry := auditEntry{Action: "auth.mode.lowered", Target: in.GetMode(),
			Detail: fmt.Sprintf("accept_duplicate_retries=%t", in.GetAcceptDuplicateRetries())}
		if out, ok := resp.(*orkstackv1.LowerAuthModeResponse); ok && out != nil {
			entry.Detail = "from=" + out.GetPreviousMode() + " " + entry.Detail
		}
		return entry
	},
	// The mode record's Orker attestation is raised and lowered only by these
	// commands (E63b): a raise that changes a recorded pool's subjects is a
	// replacement, named as one.
	orkstackv1connect.AccessServiceRaiseOrkerAttestationProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RaiseOrkerAttestationRequest)
		entry := auditEntry{Action: "auth.orker_attestation.raised"}
		if len(in.GetReplacePools()) > 0 {
			entry.Action, entry.Detail = "auth.orker_attestation.replaced", "pools="+strings.Join(in.GetReplacePools(), ",")
		}
		if out, ok := resp.(*orkstackv1.RaiseOrkerAttestationResponse); ok && out != nil {
			entry.Target = out.GetRung()
			entry.Detail = strings.TrimSpace("from=" + out.GetPreviousRung() + " " + entry.Detail)
		}
		return entry
	},
	orkstackv1connect.AccessServiceLowerOrkerAttestationProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.LowerOrkerAttestationRequest)
		entry := auditEntry{Action: "auth.orker_attestation.lowered", Target: in.GetRung()}
		if len(in.GetDropPools()) > 0 {
			entry.Detail = "drop_pools=" + strings.Join(in.GetDropPools(), ",")
		}
		if out, ok := resp.(*orkstackv1.LowerOrkerAttestationResponse); ok && out != nil {
			entry.Detail = strings.TrimSpace("from=" + out.GetPreviousRung() + " " + entry.Detail)
		}
		return entry
	},
	// A reset's record is of the call that started it, or was refused one: a
	// dry run changes nothing, and a poll, which says no consequence, finds
	// what it did. What the
	// limit then does it records itself (concurrency.reset.applied,
	// .completed, .failed).
	orkstackv1connect.ConcurrencyAdminServiceResetConcurrencyLimitProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ResetConcurrencyLimitRequest)
		out, answered := resp.(*orkstackv1.ResetConcurrencyLimitResponse)
		answered = answered && out != nil
		if in.GetDryRun() || (answered && out.GetConsequenceCode() == orkstackv1.ConcurrencyResetConsequence_CONCURRENCY_RESET_CONSEQUENCE_UNSPECIFIED) {
			return auditEntry{}
		}
		expected := "any"
		if in.ExpectedEpoch != nil {
			expected = strconv.FormatInt(in.GetExpectedEpoch(), 10)
		}
		entry := auditEntry{Action: "concurrency.reset.requested", Namespace: artifacts.ResolveNamespace(in.GetNamespace()), Target: in.GetKey(),
			Detail: fmt.Sprintf("request %s: force_unanswered=%t expected_epoch=%s", in.GetRequestId(), in.GetForceUnanswered(), expected)}
		if answered {
			entry.Detail += fmt.Sprintf(" epoch=%d new_epoch=%d holders=%d queued=%d dropped=%d", out.GetEpoch(), out.GetNewEpoch(),
				out.GetHolders(), out.GetQueued(), out.GetDropped())
		}
		return entry
	},
	// A purge deletes memos and nothing else: no run, commit, attempt, log
	// or artifact. Its fact is how many memos it deleted and kept.
	orkstackv1connect.CacheServicePurgeCacheProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.PurgeCacheRequest)
		entry := auditEntry{
			Action:    "cache.purge",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
		}
		switch {
		case in.GetOrkflowName() != "":
			entry.Target = "orkflow/" + in.GetOrkflowName()
		case in.GetNamespaceScoped():
			entry.Target = "namespace-scoped"
		case in.GetAll():
			entry.Target = "all"
		default:
			entry.Target = auditNoTarget
		}
		if task := in.GetTaskId(); task != "" {
			entry.Target += "/" + task
		}
		olderThan := "-"
		if d := in.GetOlderThan(); d != nil && d.AsDuration() > 0 {
			olderThan = d.AsDuration().String()
		}
		entry.Detail = "older_than=" + olderThan
		if out, ok := resp.(*orkstackv1.PurgeCacheResponse); ok && out != nil {
			if out.GetNamespace() != "" {
				entry.Namespace = out.GetNamespace()
			}
			entry.Detail += fmt.Sprintf(" deleted=%d kept=%d more=%t", out.GetDeleted(), out.GetKept(), out.GetMore())
		}
		return entry
	},
	orkstackv1connect.OrkflowServiceApplyOrkflowProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ApplyOrkflowRequest)
		entry := auditEntry{
			Action:    "orkflow.apply",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    auditNoTarget,
		}
		var parts []string
		if out, ok := resp.(*orkstackv1.ApplyOrkflowResponse); ok && out != nil {
			wf := out.GetOrkflow()
			if wf.GetNamespace() != "" {
				entry.Namespace = wf.GetNamespace()
			}
			entry.Target = wf.GetName() + "@" + wf.GetVersion()
			if out.GetCreated() {
				parts = append(parts, "created digest="+wf.GetDefinitionDigest())
			} else {
				parts = append(parts, "no-op: version already stored")
			}
		}
		if base := in.GetBaseVersion(); base != "" {
			parts = append(parts, "base="+base)
		}
		if head := in.GetExpectedHeadVersion(); head != "" {
			parts = append(parts, "expected_head="+head)
		}
		entry.Detail = strings.Join(parts, " ")
		return entry
	},
	orkstackv1connect.OrkflowServiceSetCurrentOrkflowVersionProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.SetCurrentOrkflowVersionRequest)
		entry := auditEntry{
			Action:    "orkflow.promote",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
			Detail:    "requested " + in.GetVersion(),
		}
		if in.GetAcknowledgeBreaking() {
			entry.Detail += " acknowledge_breaking"
		}
		if out, ok := resp.(*orkstackv1.SetCurrentOrkflowVersionResponse); ok && out != nil {
			previous := out.GetPreviousVersion()
			if previous == "" {
				previous = "-"
			}
			entry.Detail = "current " + previous + " -> " + out.GetCurrentVersion()
			// The interface verdict makes a breaking promotion attributable
			// to whoever acknowledged it (docs/UI_CLI_PARITY.md "Interface compatibility").
			if verdict := out.GetInterfaceVerdict(); verdict != orkstackv1.InterfaceVerdict_INTERFACE_VERDICT_UNSPECIFIED {
				entry.Detail += " interface=" + auditVerdictWord(verdict) + " vs " + out.GetComparedVersion()
				if verdict == orkstackv1.InterfaceVerdict_INTERFACE_VERDICT_BREAKING {
					entry.Detail += " acknowledged"
				}
			}
		}
		return entry
	},
	orkstackv1connect.OrkflowServiceDeleteOrkflowProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteOrkflowRequest)
		return auditEntry{
			Action:    "orkflow.delete",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
		}
	},
	orkstackv1connect.RunServiceCancelRunProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CancelRunRequest)
		return auditEntry{
			Action:    "run.cancel",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetRunId(),
			Detail:    "reason=" + in.GetReason(),
		}
	},
	// A preview lists and writes nothing. A confirm's run.cancel.bulk record
	// is written by the handler before any run is asked; this one is what
	// became of it, or of its refusal: the counts the handler notes. Each run
	// asked has a run.cancel record of its own naming the request.
	orkstackv1connect.RunServiceCancelRunsProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CancelRunsRequest)
		if !in.GetConfirm() {
			return auditEntry{}
		}
		return auditEntry{
			Action:    "run.cancel.bulk.completed",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    auditNoTarget,
			Detail:    fmt.Sprintf("filter=%q runs=%d", filterTexts(in.GetFilters()), len(in.GetRunIds())),
		}
	},
	// Who asked, and what became of asking. What a force cancel does it
	// records itself (run.cancel.force.requested and .completed).
	orkstackv1connect.RunServiceForceCancelRunProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ForceCancelRunRequest)
		entry := auditEntry{
			Action:    "run.cancel.force",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetRunId(),
		}
		if in.GetPreview() {
			return auditEntry{} // it lists, and writes nothing
		}
		out, _ := resp.(*orkstackv1.ForceCancelRunResponse)
		switch {
		case in.GetStop():
			entry.Action = "run.cancel.force.stopped"
		case out.GetDirect():
			entry.Action = "run.cancel.force.direct"
		case out.GetAttached():
			entry.Action = "run.cancel.force.attached"
		}
		if out != nil {
			entry.Detail = fmt.Sprintf("state=%s request_id=%s ", enumname.Of(out.GetState()), orDashAudit(out.GetRequestId()))
		}
		if in.GetCascade() {
			entry.Detail += "cascade=true "
		}
		entry.Detail += fmt.Sprintf("reason=%q", in.GetReason())
		return entry
	},
	// One record per request that passed the checks, its request id in the
	// detail (noted by sendPause): "recorded" means delivered, not applied —
	// the RUN_PAUSED or RUN_UNPAUSED event carrying that id says what the
	// run did. A cascaded child pause has no record of its own.
	orkstackv1connect.RunServicePauseRunProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.PauseRunRequest)
		if in.GetDryRun() {
			return auditEntry{}
		}
		detail := "reason=" + in.GetReason()
		if timeout := in.GetTimeout(); timeout != nil {
			detail += " timeout=" + timeout.AsDuration().String()
		}
		return auditEntry{
			Action:    "run.pause",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetRunId(),
			Detail:    detail,
		}
	},
	orkstackv1connect.RunServiceUnpauseRunProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UnpauseRunRequest)
		return auditEntry{
			Action:    "run.unpause",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetRunId(),
			Detail:    "reason=" + in.GetReason(),
		}
	},
	// A preview is recorded too: it is how a resume was decided (E85 §12.1).
	orkstackv1connect.RunServiceResumeRunProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ResumeRunRequest)
		entry := auditEntry{
			Action:    "run.resume",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetRunId(),
			Detail: fmt.Sprintf("dry_run=%t from=%q reason=%q",
				in.GetDryRun(), in.GetFromTaskId(), in.GetReason()),
		}
		// What only run.resume.accept_gap may accept is an action of its own.
		if !in.GetDryRun() && in.GetAcceptSequenceGap() {
			entry.Action = "run.resume.sequence_gap_accepted"
			entry.Detail += fmt.Sprintf(" accepted_highest_seq=%d", in.GetAcceptedHighestSeq())
		}
		if !in.GetDryRun() && in.GetAcceptUnverifiedStop() {
			if !in.GetAcceptSequenceGap() {
				entry.Action = "run.resume.unverified_stop_accepted"
			}
			entry.Detail += " accept_unverified_stop"
		}
		if n := len(in.GetAcknowledgedUnknownAttempts()); n > 0 {
			entry.Detail += fmt.Sprintf(" acknowledged_unknown_attempts=%d", n)
		}
		if out, ok := resp.(*orkstackv1.ResumeRunResponse); ok && out != nil {
			entry.Detail += fmt.Sprintf(" already=%t plan=%s seq_base=%d", out.GetAlreadyResumed(), out.GetPlanDigest(), out.GetSeqBase())
			if r := out.GetResume(); r != nil {
				entry.Detail += fmt.Sprintf(" record_principal=%q scope=%d from_state=%s", r.GetPrincipal(), r.GetScope(),
					strings.ToLower(strings.TrimPrefix(r.GetFromState().String(), "RESUME_FROM_STATE_")))
				if id := r.GetForceCanceledBy().GetRequestId(); id != "" {
					entry.Detail += fmt.Sprintf(" force_cancel_request=%q", id)
				}
			}
			if kinds := resumeWarningKinds(out.GetWarnings()); kinds != "" {
				entry.Detail += " warnings=" + kinds
			}
		}
		return entry
	},
	// The values themselves are never recorded — only their digest — and the
	// callback door is outside Connect and not audited, on the trigger door's
	// grounds: its fact is the run's own record (TaskRun.await.resolved_via).
	orkstackv1connect.RunServiceResolveAwaitProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ResolveAwaitRequest)
		entry := auditEntry{
			Action:    "run.await.resolve",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetRunId() + "/" + in.GetTaskId(),
		}
		if in.GetReject() {
			entry.Detail = fmt.Sprintf("reject reason=%q", in.GetReason())
		} else if out, ok := resp.(*orkstackv1.ResolveAwaitResponse); ok && out != nil {
			entry.Detail = "complete values_sha256=" + out.GetValuesSha256()
		}
		return entry
	},
	orkstackv1connect.WebhookServiceRegisterWebhookProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RegisterWebhookRequest)
		names := make([]string, 0, len(in.GetEvents()))
		for _, event := range in.GetEvents() {
			names = append(names, event.String())
		}
		entry := auditEntry{
			Action: "webhook.register",
			Target: auditNoTarget,
			Detail: webhookAuditDetail(in.GetUrl(), names, in.GetNamespace(), in.GetOrkflowName(), in.GetTaskId()) +
				auditNameSuffix(in.GetName()) +
				plaintextAckAudit(in.GetAcknowledgePlaintextRuns(), in.GetAcknowledgePlaintextRuns(), false, in.GetUrl(), in.GetNamespace(), in.GetOrkflowName(), in.GetTaskId()),
		}
		if out, ok := resp.(*orkstackv1.RegisterWebhookResponse); ok && out != nil && out.GetWebhook().GetId() != "" {
			entry.Target = out.GetWebhook().GetId()
		}
		return entry
	},
	orkstackv1connect.WebhookServiceUpdateWebhookProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateWebhookRequest)
		// Deployment-wide, as webhook.register is. The request carries no
		// secret, and none could reach this detail.
		names := make([]string, 0, len(in.GetEvents()))
		for _, event := range in.GetEvents() {
			names = append(names, enumname.Of(event))
		}
		events := "all"
		if len(names) > 0 {
			events = "[" + strings.Join(names, " ") + "]"
		}
		shown := in.GetUrl()
		if parsed, err := url.Parse(shown); err == nil {
			shown = parsed.Redacted()
		}
		part := func(value string) string {
			if value == "" {
				return "*"
			}
			return value
		}
		return auditEntry{
			Action: "webhook.update",
			Target: in.GetId(),
			Detail: fmt.Sprintf("name=%s url=%s events=%s scope=%s/%s/%s", in.GetName(), shown, events,
				part(in.GetNamespace()), part(in.GetOrkflowName()), part(in.GetTaskId())) +
				plaintextAckAudit(in.GetAcknowledgePlaintextRuns(), (in.AcknowledgePlaintextRuns != nil), resp == nil, in.GetUrl(), in.GetNamespace(), in.GetOrkflowName(), in.GetTaskId()),
		}
	},
	orkstackv1connect.WebhookServiceDeleteWebhookProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteWebhookRequest)
		return auditEntry{Action: "webhook.delete", Target: in.GetId()}
	},
	orkstackv1connect.WebhookServiceRedeliverWebhookProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RedeliverWebhookRequest)
		entry := auditEntry{Action: "webhook.redeliver", Target: in.GetId()}
		if out, ok := resp.(*orkstackv1.RedeliverWebhookResponse); ok && out != nil && out.GetDelivery() != nil {
			d := out.GetDelivery()
			status := int32(0)
			if attempts := d.GetAttempts(); len(attempts) > 0 {
				status = attempts[len(attempts)-1].GetStatusCode()
			}
			// Coordinates and outcome only: never the signature, never a
			// secret, never the body.
			entry.Detail = fmt.Sprintf("webhook=%s run=%s event=%s -> %s delivered=%t status=%d",
				d.GetWebhookId(), d.GetRunId(), enumname.Of(d.GetEvent()),
				d.GetId(), d.GetDelivered(), status)
		}
		return entry
	},
	// Event sources: every write, its target the source by namespace and
	// name; the handler notes the id and the SHA-256 of the stored document.
	orkstackv1connect.EventSourceServiceCreateEventSourceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CreateEventSourceRequest)
		return eventSourceAudit("eventsource.create", in.GetEventSource().GetNamespace(), in.GetEventSource().GetName())
	},
	orkstackv1connect.EventSourceServiceUpdateEventSourceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateEventSourceRequest)
		entry := eventSourceAudit("eventsource.update", in.GetEventSource().GetNamespace(), in.GetEventSource().GetName())
		if in.GetRebind() {
			entry.Detail = "rebind=true"
		}
		return entry
	},
	orkstackv1connect.EventSourceServiceDeleteEventSourceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteEventSourceRequest)
		return eventSourceAudit("eventsource.delete", in.GetNamespace(), in.GetName())
	},
	orkstackv1connect.EventSourceServicePauseEventSourceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.PauseEventSourceRequest)
		return eventSourceAudit("eventsource.pause", in.GetNamespace(), in.GetName())
	},
	orkstackv1connect.EventSourceServiceResumeEventSourceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ResumeEventSourceRequest)
		return eventSourceAudit("eventsource.resume", in.GetNamespace(), in.GetName())
	},
	orkstackv1connect.EventSourceServiceRestartEventSourceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RestartEventSourceRequest)
		return eventSourceAudit("eventsource.restart", in.GetNamespace(), in.GetName())
	},
	orkstackv1connect.TriggerServiceCreateTriggerProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CreateTriggerRequest)
		version := in.GetOrkflowVersion()
		if version == "" {
			version = "current"
		}
		entry := auditEntry{
			Action:    "trigger.create",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    auditNoTarget,
			Detail:    in.GetOrkflowName() + "@" + version,
		}
		if description := in.GetDescription(); description != "" {
			entry.Detail += fmt.Sprintf(" description=%q", description)
		}
		entry.Detail += auditNameSuffix(in.GetName())
		if out, ok := resp.(*orkstackv1.CreateTriggerResponse); ok && out != nil && out.GetTrigger().GetId() != "" {
			entry.Target = out.GetTrigger().GetId()
		}
		return entry
	},
	orkstackv1connect.TriggerServiceUpdateTriggerProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateTriggerRequest)
		version := in.GetOrkflowVersion()
		if version == "" {
			version = "current"
		}
		// The request carries no token; an update never re-issues one.
		return auditEntry{
			Action:    "trigger.update",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetId(),
			Detail:    fmt.Sprintf("name=%s %s description=%q", in.GetName(), version, in.GetDescription()),
		}
	},
	orkstackv1connect.TriggerServiceDeleteTriggerProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteTriggerRequest)
		return auditEntry{
			Action:    "trigger.delete",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetId(),
		}
	},
	orkstackv1connect.ScheduleServiceCreateScheduleProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CreateScheduleRequest)
		entry := auditEntry{
			Action:    "schedule.create",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    auditNoTarget,
			// Coordinates and the spec summary only: never the input.
			Detail: fmt.Sprintf("name=%s %s@%s %s paused=%t", in.GetName(), in.GetOrkflowName(),
				scheduleVersionLabel(in.GetOrkflowVersion()), scheduleSpecSummary(in.GetSpec()), in.GetPaused()),
		}
		if out, ok := resp.(*orkstackv1.CreateScheduleResponse); ok && out != nil && out.GetSchedule().GetId() != "" {
			entry.Target = out.GetSchedule().GetId()
			if ns := out.GetSchedule().GetNamespace(); ns != "" {
				entry.Namespace = ns
			}
		}
		return entry
	},
	orkstackv1connect.ScheduleServiceUpdateScheduleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateScheduleRequest)
		return auditEntry{
			Action:    "schedule.update",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
			Detail:    scheduleVersionLabel(in.GetOrkflowVersion()) + " " + scheduleSpecSummary(in.GetSpec()),
		}
	},
	orkstackv1connect.ScheduleServicePauseScheduleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.PauseScheduleRequest)
		return auditEntry{
			Action:    "schedule.pause",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
			Detail:    "reason=" + in.GetReason(),
		}
	},
	orkstackv1connect.ScheduleServiceResumeScheduleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ResumeScheduleRequest)
		return auditEntry{
			Action:    "schedule.resume",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
		}
	},
	orkstackv1connect.ScheduleServiceFireScheduleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.FireScheduleRequest)
		return auditEntry{
			Action:    "schedule.fire",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
			Detail:    "overlap=" + scheduleOverrideLabel(in.GetOverlap()),
		}
	},
	orkstackv1connect.ScheduleServiceBackfillScheduleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.BackfillScheduleRequest)
		return auditEntry{
			Action:    "schedule.backfill",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
			Detail: fmt.Sprintf("start=%s end=%s overlap=%s", auditTimestamp(in.GetStart()),
				auditTimestamp(in.GetEnd()), scheduleOverrideLabel(in.GetOverlap())),
		}
	},
	orkstackv1connect.ScheduleServiceDeleteScheduleProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteScheduleRequest)
		return auditEntry{
			Action:    "schedule.delete",
			Namespace: artifacts.ResolveNamespace(in.GetNamespace()),
			Target:    in.GetName(),
		}
	},
	orkstackv1connect.NamespaceServiceCreateNamespaceProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CreateNamespaceRequest)
		name := artifacts.ResolveNamespace(in.GetNamespace().GetName())
		entry := auditEntry{
			Action:    "namespace.create",
			Namespace: name,
			Target:    name,
			Detail:    namespaceSpecSummary(in.GetNamespace()),
		}
		if out, ok := resp.(*orkstackv1.CreateNamespaceResponse); ok && out != nil {
			outcome := "no-op: identical"
			if out.GetCreated() {
				outcome = "created"
			}
			entry.Detail = strings.TrimSpace(outcome + " " + entry.Detail)
		}
		return entry
	},
	orkstackv1connect.NamespaceServiceUpdateNamespaceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateNamespaceRequest)
		name := artifacts.ResolveNamespace(in.GetNamespace().GetName())
		return auditEntry{
			Action:    "namespace.update",
			Namespace: name,
			Target:    name,
			Detail:    namespaceSpecSummary(in.GetNamespace()),
		}
	},
	orkstackv1connect.NamespaceServiceDeleteNamespaceProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.DeleteNamespaceRequest)
		name := artifacts.ResolveNamespace(in.GetName())
		return auditEntry{Action: "namespace.delete", Namespace: name, Target: name}
	},
	orkstackv1connect.ActivityServiceCordonOrkerProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.CordonOrkerRequest)
		// Deployment-wide, as webhook.register and retention.update are: an
		// Orker belongs to no namespace.
		entry := auditEntry{Action: "orker.uncordon", Target: in.GetOrkerId()}
		var parts []string
		if in.GetCordoned() {
			entry.Action = "orker.cordon"
			parts = append(parts, "reason="+strconv.Quote(in.GetReason()))
		}
		if out, ok := resp.(*orkstackv1.CordonOrkerResponse); ok && out != nil && out.GetOrker().GetPool() != "" {
			parts = append(parts, "pool="+out.GetOrker().GetPool())
		}
		entry.Detail = strings.Join(parts, " ")
		return entry
	},
	orkstackv1connect.SystemServiceUpdateRetentionPolicyProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateRetentionPolicyRequest)
		requested := "-"
		if d := in.GetMaxRunRetention(); d != nil {
			requested = d.AsDuration().String()
		}
		return auditEntry{
			Action: "retention.update",
			Target: "deployment",
			Detail: "max_run_retention=" + requested,
		}
	},
	orkstackv1connect.SystemServiceReconcileRestoreProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.ReconcileRestoreRequest)
		deleted := 0
		if out, ok := resp.(*orkstackv1.ReconcileRestoreResponse); ok && out != nil {
			for _, r := range out.GetRetired() {
				if r.GetDeleted() {
					deleted++
				}
			}
		}
		return auditEntry{
			Action: "restore.reconcile",
			Target: "deployment",
			Detail: fmt.Sprintf("temporal_restored_at=%s dry_run=%t deleted=%d",
				in.GetTemporalRestoredAt().AsTime().UTC().Format(time.RFC3339), in.GetDryRun(), deleted),
		}
	},
	// A namespace's payload keys: a rotation, and each rewrap with what it
	// moved and what it left. A refused call records the namespace as any
	// refused write does. Never a key: the response holds none.
	orkstackv1connect.IdentityServiceRotatePayloadKeyProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RotatePayloadKeyRequest)
		entry := auditEntry{Action: "payload.key.rotate", Namespace: artifacts.ResolveNamespace(in.GetNamespace()), Target: artifacts.ResolveNamespace(in.GetNamespace())}
		if out, ok := resp.(*orkstackv1.RotatePayloadKeyResponse); ok && out != nil {
			entry.Detail = "rotate_after=" + out.GetRotateAfter().AsTime().UTC().Format(time.RFC3339Nano)
		}
		return entry
	},
	orkstackv1connect.IdentityServiceRewrapPayloadKeysProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RewrapPayloadKeysRequest)
		entry := auditEntry{Action: "payload.key.rewrap", Namespace: artifacts.ResolveNamespace(in.GetNamespace()), Target: artifacts.ResolveNamespace(in.GetNamespace())}
		if out, ok := resp.(*orkstackv1.RewrapPayloadKeysResponse); ok && out != nil {
			entry.Detail = fmt.Sprintf("rewrapped=%d current=%d remaining=%d", out.GetRewrapped(), out.GetCurrent(), len(out.GetRemaining()))
		}
		return entry
	},
	orkstackv1connect.IdentityServiceRewrapScheduleKeysProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RewrapScheduleKeysRequest)
		entry := auditEntry{Action: "payload.key.rewrap_schedules", Namespace: artifacts.ResolveNamespace(in.GetNamespace()), Target: artifacts.ResolveNamespace(in.GetNamespace())}
		if out, ok := resp.(*orkstackv1.RewrapScheduleKeysResponse); ok && out != nil {
			entry.Detail = fmt.Sprintf("rewrapped=%d current=%d remaining=%d", out.GetRewrapped(), out.GetCurrent(), len(out.GetRemaining()))
		}
		return entry
	},
	orkstackv1connect.IdentityServiceRetireSigningKeyProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RetireSigningKeyRequest)
		// Deployment-wide: the key id is a public thumbprint.
		// The id as the handler reads it, bounded: a kid is a 43-byte
		// thumbprint.
		kid := strings.TrimSpace(in.GetKeyId())
		if len(kid) > 128 {
			kid = kid[:128]
		}
		detail := ""
		if ts := in.GetCompromisedFrom(); ts != nil && ts.IsValid() {
			detail = "compromised from " + ts.AsTime().UTC().Format(time.RFC3339)
		}
		return auditEntry{Action: "identity.key.retire", Target: "signing key " + kid, Detail: detail}
	},
	orkstackv1connect.SystemServiceUpdateImagePolicyProcedure: func(req, _ proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.UpdateImagePolicyRequest)
		// Deployment-wide, as retention.update is. Keys are rendered by
		// fingerprint, never as PEM (imagePolicySummary).
		return auditEntry{
			Action: "image_policy.update",
			Target: "deployment",
			Detail: imagePolicySummary(in.GetPolicy()),
		}
	},
	// The release writes (docs/DEPLOY.md §3). Deployment-wide, as
	// retention.update is: a release belongs to no namespace.
	orkstackv1connect.SystemServicePromoteReleaseProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.PromoteReleaseRequest)
		entry := auditEntry{Action: "release.promote", Target: in.GetBuildId(), Detail: "refused"}
		if out, ok := resp.(*orkstackv1.PromoteReleaseResponse); ok && out != nil {
			if out.GetChanged() {
				entry.Detail = fmt.Sprintf("current %s -> %s", orDashAudit(out.GetPreviousBuildId()), in.GetBuildId())
			} else {
				entry.Detail = "unchanged: already current"
			}
		}
		return entry
	},
	orkstackv1connect.SystemServiceRampReleaseProcedure: func(req, resp proto.Message) auditEntry {
		in, _ := req.(*orkstackv1.RampReleaseRequest)
		entry := auditEntry{Action: "release.ramp", Target: in.GetBuildId(),
			Detail: fmt.Sprintf("percent=%d", in.GetPercent())}
		if out, ok := resp.(*orkstackv1.RampReleaseResponse); ok && out != nil {
			entry.Detail += fmt.Sprintf(" was %s@%s", orDashAudit(out.GetPreviousBuildId()),
				strconv.FormatFloat(float64(out.GetPreviousPercent()), 'g', -1, 32))
		}
		return entry
	},
}

// orDashAudit renders an empty release as "-" in an audit detail.
func orDashAudit(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// unauditedWrites are write RPCs deliberately NOT recorded, each with the
// reason a reader will look for. Adding a name here is a contract decision.
var unauditedWrites = map[string]string{
	orkstackv1connect.RunServiceSubmitRunProcedure:      "a run's own record is the durable fact; provenance is run-origin's",
	orkstackv1connect.AuthServiceRefreshSigninProcedure: signinRecorded,
	orkstackv1connect.AuthServiceSignOutProcedure:       signinRecorded,
	// A granted mint writes its own record of what it issued
	// (ListIssuedTokens), and a refused one its own audit record
	// (identity.token.refused): one a token, never one a refresh's call.
	orkstackv1connect.IdentityServiceMintAttemptTokensProcedure: "a mint records what it issued, and audits a refusal itself",
	orkstackv1connect.AttemptServiceCommitResultProcedure:       "a commit is itself a record, and audits a refusal itself",
	orkstackv1connect.AttemptServiceGetPayloadKeyProcedure:      "a key release audits a refusal itself (payload.key.refused), and records no key",

	orkstackv1connect.EventSourceHostServiceConfirmInstanceProcedure:         "an attempt's confirm record is its own",
	orkstackv1connect.EventSourceHostServiceReportInstanceProcedure:          "an instance's state, not an action of anyone's",
	orkstackv1connect.EventSourceHostServiceOfferMessageProcedure:            "it starts nothing; the Orker's receipt records what was decided",
	orkstackv1connect.EventSourceHostServiceStartMessageRunProcedure:         "a run's own record is the durable fact, and the Orker's receipt the message's",
	orkstackv1connect.EventSourceHostServiceProbeEventSourceProcedure:        "it changes nothing",
	orkstackv1connect.EventSourceHostServiceRequestEventSourcePauseProcedure: "the pause is recorded on the source, with the Orker that asked for it",
}

// signinRecorded is why a sign-in's own calls are not recorded by the
// interceptor: the sign-in writes its own record (auth.signin.*) as it
// changes, with the issuer's answer the interceptor never sees.
const signinRecorded = "the sign-in records itself (auth.signin.created, .refreshed, .ended)"

// auditNameSuffix is the " name=NAME" a create or register detail gains when
// the object was given a name, and nothing otherwise.
func auditNameSuffix(name string) string {
	if name == "" {
		return ""
	}
	return " name=" + name
}

// plaintextAckAudit is what a webhook write said of the acknowledgment of
// plaintext, for its audit detail, which already names the scope:
// acknowledged, with the digest of the URL (redacted) it is given for, or
// withdrawn; for a write that failed, what was requested. An
// update that failed without saying it, which may be the refusal of one
// that would have moved it, is recorded "not said", with the digest of where
// to. A write that said nothing and was not refused adds nothing.
func plaintextAckAudit(value, set, failed bool, rawURL, namespace, orkflow, task string) string {
	// The digest names where, by the URL as the detail shows it, with any
	// password redacted: a digest of the URL itself would let a reader of the
	// audit test guesses of a password the detail hides.
	shown := rawURL
	if parsed, err := url.Parse(rawURL); err == nil {
		shown = parsed.Redacted()
	}
	ack := webhooks.AcknowledgmentOf(webhooks.Webhook{URL: shown, Namespace: namespace, OrkflowName: orkflow, TaskID: task})
	verb := map[bool]string{true: "acknowledged", false: "withdrawn"}[value]
	if failed {
		// Asked for, and the write did not happen.
		verb = map[bool]string{true: "acknowledgment_requested", false: "withdrawal_requested"}[value]
	}
	switch {
	case set && value:
		return fmt.Sprintf(" plaintext_runs=%s url_sha256=%s", verb, ack.URLSHA256)
	case set:
		return " plaintext_runs=" + verb
	case failed:
		// Perhaps refused for not saying it: where it would have moved it.
		return fmt.Sprintf(" plaintext_runs=not_said url_sha256=%s", ack.URLSHA256)
	default:
		return ""
	}
}

// webhookAuditDetail renders a registration's detail from the fields that are
// not secret: the URL (its userinfo password redacted), the event names and,
// for a scoped subscription, its scope as `orkctl webhook list` renders it
// (namespace/orkflow/task, "*" per unset component). The signing secret is
// never an argument, so it cannot reach a record.
func webhookAuditDetail(rawURL string, events []string, namespace, orkflowName, taskID string) string {
	shown := rawURL
	if parsed, err := url.Parse(rawURL); err == nil {
		shown = parsed.Redacted()
	}
	names := make([]string, 0, len(events))
	for _, event := range events {
		names = append(names, strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(event)), "EVENT_TYPE_"))
	}
	rendered := "all"
	if len(names) > 0 {
		rendered = "[" + strings.Join(names, " ") + "]"
	}
	detail := "url=" + shown + " events=" + rendered
	if namespace == "" && orkflowName == "" && taskID == "" {
		return detail
	}
	part := func(value string) string {
		if value == "" {
			return "*"
		}
		return value
	}
	return detail + " scope=" + part(namespace) + "/" + part(orkflowName) + "/" + part(taskID)
}

// OverlapPolicySlug is the user-facing spelling of an overlap policy: the
// value's name after OVERLAP_POLICY_, lowercased, "_" as "-". UNSPECIFIED and
// any undeclared number have none.
func OverlapPolicySlug(p orkstackv1.OverlapPolicy) (string, bool) {
	name, ok := orkstackv1.OverlapPolicy_name[int32(p)]
	if !ok || p == orkstackv1.OverlapPolicy_OVERLAP_POLICY_UNSPECIFIED {
		return "", false
	}
	return strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(name, "OVERLAP_POLICY_")), "_", "-"), true
}

// scheduleVersionLabel spells an unpinned schedule's version as "current".
func scheduleVersionLabel(version string) string {
	if version == "" {
		return "current"
	}
	return version
}

// scheduleOverrideLabel spells a per-call overlap override: "schedule" when
// there is none, so the schedule's own policy applied.
func scheduleOverrideLabel(p orkstackv1.OverlapPolicy) string {
	if slug, ok := OverlapPolicySlug(p); ok {
		return slug
	}
	if p == orkstackv1.OverlapPolicy_OVERLAP_POLICY_UNSPECIFIED {
		return "schedule"
	}
	return fmt.Sprintf("%d", int32(p))
}

// scheduleSpecSummary is an audit detail's summary of an authored spec. An
// UNSPECIFIED overlap is spelled as what it is recorded as: skip.
func scheduleSpecSummary(spec *orkstackv1.ScheduleSpec) string {
	interval := "-"
	if iv := spec.GetInterval(); iv != nil {
		interval = iv.AsDuration().String()
	}
	timezone := spec.GetTimezone()
	if timezone == "" {
		timezone = "UTC"
	}
	overlap := spec.GetOverlap()
	if overlap == orkstackv1.OverlapPolicy_OVERLAP_POLICY_UNSPECIFIED {
		overlap = orkstackv1.OverlapPolicy_OVERLAP_POLICY_SKIP
	}
	return fmt.Sprintf("cron=[%s] interval=%s timezone=%s overlap=%s",
		strings.Join(spec.GetCron(), " | "), interval, timezone, scheduleOverrideLabel(overlap))
}

// auditTimestamp spells a timestamp in an audit detail, "-" when unset.
func auditTimestamp(ts *timestamppb.Timestamp) string {
	if ts == nil {
		return "-"
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}

// namespaceSpecSummary renders the requested spec's mutable fields as
// space-separated key=value pairs. It is the one place a later Namespace
// field is added to the audit detail.
func namespaceSpecSummary(ns *orkstackv1.Namespace) string {
	if ns == nil {
		return ""
	}
	parts := []string{
		"default_pool=" + engine.DefaultPoolFor(ns),
		"allowed_pools=[" + strings.Join(ns.GetAllowedPools(), " ") + "]",
	}
	// Secret policy (docs/DEPLOY.md "Secrets on a shared pool"): allowed_secrets= only when
	// the list is non-empty, so an unrestricted namespace's summary is
	// byte-identical to what it was before the field existed; clearing the
	// list is the record with no key. Entries are in stored order, the
	// allowed_pools rendering, and ahead of run_retention= so a truncation
	// cuts a long labels map, never a pattern. Names only: a pattern is a
	// locator the operator wrote, never a value.
	if allowed := ns.GetAllowedSecrets(); len(allowed) > 0 {
		parts = append(parts, "allowed_secrets=["+strings.Join(allowed, " ")+"]")
	}
	parts = append(parts, "run_retention="+retentionLabel(ns.GetRunRetention()))
	// Image policy (docs/DEPLOY.md "Image supply-chain policy"): require_signed_by= only when
	// set, on the rule allowed_secrets= and hold= follow, so an unrestricted
	// namespace's summary is byte-identical to before the field existed.
	if signer := ns.GetRequireSignedBy(); signer != "" {
		parts = append(parts, "require_signed_by="+signer)
	}
	// Admission (docs/DEPLOY.md "Namespace admission"): hold= only when a hold is
	// requested — released is the absence, as an accepting namespace is
	// hold == nil — quoted so a reason can never end its own value early;
	// since is the registry's and the record's own at says when. max_running
	// is always rendered: max_running=0 on an update is the line that shows a
	// cap was lifted.
	if hold := ns.GetHold(); hold != nil {
		parts = append(parts, "hold="+strconv.Quote(hold.GetReason()))
	}
	parts = append(parts, "max_running="+strconv.FormatInt(int64(ns.GetMaxRunning()), 10))
	// The weight only when set, so a namespace that never set one audits
	// byte-identically to before it existed.
	if w := ns.GetFairShareWeight(); w != 0 {
		parts = append(parts, "fair_share_weight="+strconv.FormatFloat(w, 'f', -1, 64))
	}
	// Budget (docs/DEPLOY.md "Namespace budgets"): budget={…} only when set, on the hold= rule,
	// so a namespace with no budget summarizes byte-identically to before the
	// field existed and a cleared budget is the record with no key.
	if budget := ns.GetBudget(); budget != nil {
		parts = append(parts, "budget="+budgetLabel(budget))
	}
	sink := "inherited"
	if telemetry := ns.GetTelemetry(); telemetry != nil {
		sink = telemetry.GetSink()
		if sink == "" {
			sink = "default"
		}
	}
	parts = append(parts, "telemetry.sink="+sink, "labels="+renderLabels(ns.GetLabels()))
	if description := ns.GetDescription(); description != "" {
		parts = append(parts, fmt.Sprintf("description=%q", description))
	}
	return strings.Join(parts, " ")
}

// auditInterceptor records every call of an audited procedure. Streaming
// handlers pass through untouched by construction — every streaming RPC in the
// API is a read, which TestAudit_EveryUnaryRPCIsClassified also asserts.
func (s *Service) auditInterceptor() connect.Interceptor {
	return connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			return s.auditUnary(ctx, req.Spec().Procedure, req, next)
		}
	})
}

// auditUnary is the interceptor's body with the procedure passed explicitly.
// Whatever next returns is what the caller gets: the interceptor never alters
// a response or an error.
func (s *Service) auditUnary(
	ctx context.Context,
	procedure string,
	req connect.AnyRequest,
	next connect.UnaryFunc,
) (connect.AnyResponse, error) {
	extract, audited := auditedProcedures[procedure]
	if !audited || s.audit == nil {
		return next(ctx, req)
	}
	note := &auditNote{}
	resp, err := next(context.WithValue(ctx, auditNoteKey{}, note), req)
	reqMsg, _ := req.Any().(proto.Message)
	var respMsg proto.Message
	if err == nil && resp != nil {
		respMsg, _ = resp.Any().(proto.Message)
	}
	entry := extract(reqMsg, respMsg)
	if entry.Action == "" {
		// The extractor says this request writes nothing (a dry run).
		return resp, err
	}
	if err == nil && note.detail != "" {
		entry.Detail = strings.TrimSpace(entry.Detail + " " + note.detail)
	}
	if note.always != "" {
		entry.Detail = strings.TrimSpace(entry.Detail + " " + note.always)
	}
	at := s.audit.now().UTC()
	rec := &orkstackv1.AuditRecord{
		SchemaVersion: artifacts.AuditSchemaVersion,
		Id:            artifacts.NewAuditID(at),
		At:            timestamppb.New(at),
		Principal:     authn.Recorded(ctx, req.Header()).ID,
		SourceAddress: req.Peer().Addr,
		Action:        entry.Action,
		Procedure:     procedure,
		Namespace:     entry.Namespace,
		Target:        entry.Target,
		Detail:        entry.Detail,
		Succeeded:     err == nil,
	}
	if err != nil {
		rec.ErrorCode = connect.CodeOf(err).String()
	}
	stampDecision(ctx, rec, decisionFrom(ctx))
	s.audit.Record(ctx, rec)
	return resp, err
}

// auditCursor is the decoded page token: the canonical filter set's key, the
// window as the first page resolved it — so every page of one listing covers
// the same instants even though an unbounded end means "now" and now moves —
// and the key to continue before.
type auditCursor struct {
	Filters     string `json:"filters"`
	WindowSince string `json:"window_since"`
	WindowUntil string `json:"window_until"`
	BeforeKey   string `json:"before_key"`
}

// auditCursorVersion is "v2:": a "v1:" token carried the removed typed
// filters and fails the prefix check, as invalid page_token.
const auditCursorVersion = "v2:"

func encodeAuditCursor(c auditCursor) (string, error) {
	raw, err := stablejson.Marshal(c)
	if err != nil {
		return "", err
	}
	return auditCursorVersion + base64.RawURLEncoding.EncodeToString(raw), nil
}

// decodeAuditCursor reads a page token issued under set, returning the window
// it carries and the key to continue before.
func decodeAuditCursor(token string, set listfilter.Set) (since, until time.Time, beforeKey string, err error) {
	invalid := connect.NewError(connect.CodeInvalidArgument, errors.New("invalid page_token"))
	body, ok := strings.CutPrefix(token, auditCursorVersion)
	if !ok {
		return time.Time{}, time.Time{}, "", invalid
	}
	raw, decodeErr := base64.RawURLEncoding.DecodeString(body)
	if decodeErr != nil {
		return time.Time{}, time.Time{}, "", invalid
	}
	var c auditCursor
	if json.Unmarshal(raw, &c) != nil {
		return time.Time{}, time.Time{}, "", invalid
	}
	if _, _, ok := artifacts.ParseAuditKey(c.BeforeKey); !ok {
		return time.Time{}, time.Time{}, "", invalid
	}
	since, sinceErr := time.Parse(time.RFC3339Nano, c.WindowSince)
	until, untilErr := time.Parse(time.RFC3339Nano, c.WindowUntil)
	if sinceErr != nil || untilErr != nil {
		return time.Time{}, time.Time{}, "", invalid
	}
	if err := checkFilterKey(c.Filters, set); err != nil {
		return time.Time{}, time.Time{}, "", err
	}
	return since.UTC(), until.UTC(), c.BeforeKey, nil
}

// ListAuditRecords reads the trail back from the shared store, newest first.
// It is answered from the store on every call and never from process memory,
// so a replica that recorded nothing answers identically.
//
// It is a deployment-wide listing narrowed by filters, decided on each
// record's body (the key holds only the day and the id). The window is the
// `at` interval the filters bound: its end defaults to now on the engine's
// clock and its start to seven days before the end.
func (s *Service) ListAuditRecords(
	ctx context.Context,
	req *connect.Request[orkstackv1.ListAuditRecordsRequest],
) (*connect.Response[orkstackv1.ListAuditRecordsResponse], error) {
	msg := req.Msg
	set, err := compileFilters(msg)
	if err != nil {
		return nil, err
	}
	pageSize := int(msg.GetPageSize())
	switch {
	case pageSize == 0:
		pageSize = DefaultAuditPageSize
	case pageSize < 0 || pageSize > MaxAuditPageSize:
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("page_size %d is outside 1..%d", msg.GetPageSize(), MaxAuditPageSize))
	}
	if s.auditStore == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition,
			errors.New("audit store is not configured"))
	}

	var since, until time.Time
	var beforeKey string
	if token := msg.GetPageToken(); token != "" {
		if since, until, beforeKey, err = decodeAuditCursor(token, set); err != nil {
			return nil, err
		}
	} else {
		atOrAfter, before := set.Interval("at")
		until = s.now().UTC()
		if !before.IsZero() {
			until = before.UTC()
		}
		since = until.Add(-DefaultAuditLookback)
		if !atOrAfter.IsZero() {
			since = atOrAfter.UTC()
		}
		if !until.After(since) {
			return nil, emptyWindow("at", since, until)
		}
	}

	var keep func(*orkstackv1.AuditRecord) bool
	if !set.Empty() {
		keep = func(rec *orkstackv1.AuditRecord) bool { return set.Match(rec) }
	}
	page, err := s.auditStore.ListAuditRecords(ctx, artifacts.AuditQuery{
		Since:     since,
		Until:     until,
		Keep:      keep,
		BeforeKey: beforeKey,
		Limit:     pageSize,
	})
	if err != nil {
		if errors.Is(err, artifacts.ErrAuditScanBudget) {
			return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
				"scan examined more than %d records before filling a page; narrow the at window or add filters",
				artifacts.AuditScanMaxObjects))
		}
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("read audit records: %w", err))
	}
	out := &orkstackv1.ListAuditRecordsResponse{
		Records: page.Records,
		Since:   timestamppb.New(since),
		Until:   timestamppb.New(until),
	}
	if out.Records == nil {
		out.Records = []*orkstackv1.AuditRecord{}
	}
	if page.NextKey != "" {
		token, err := encodeAuditCursor(auditCursor{
			Filters:     set.Key(),
			WindowSince: since.Format(time.RFC3339Nano),
			WindowUntil: until.Format(time.RFC3339Nano),
			BeforeKey:   page.NextKey,
		})
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("encode page_token: %w", err))
		}
		out.NextPageToken = token
	}
	return connect.NewResponse(out), nil
}

// auditVerdictWord renders an interface verdict in the audit detail's
// lower-case words.
func auditVerdictWord(verdict orkstackv1.InterfaceVerdict) string {
	switch verdict {
	case orkstackv1.InterfaceVerdict_INTERFACE_VERDICT_COMPATIBLE:
		return "compatible"
	case orkstackv1.InterfaceVerdict_INTERFACE_VERDICT_BREAKING:
		return "breaking"
	case orkstackv1.InterfaceVerdict_INTERFACE_VERDICT_UNKNOWN:
		return "unknown"
	default:
		return "unspecified"
	}
}

// eventSourceAudit is an event-source write's entry: the source by its
// namespace, "default" when the request names none, and its name.
func eventSourceAudit(action, namespace, name string) auditEntry {
	if namespace == "" {
		namespace = artifacts.DefaultNamespace
	}
	return auditEntry{Action: action, Namespace: namespace, Target: name}
}
