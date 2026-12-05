package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// IndexAnswerer reports the engine's boot answers about the run search
// attributes: engine.TemporalStarter.IndexAnswers.
type IndexAnswerer interface {
	IndexAnswers() (namespaceIndexed, originIndexed bool)
}

// ScheduleMatcher lists a schedule's matching times as the cluster evaluates
// its spec: engine.ScheduleMatchingTimes.
type ScheduleMatcher interface {
	MatchingTimes(ctx context.Context, namespace, name string, start, end time.Time) ([]time.Time, error)
}

// ScheduleActivities is the one engine activity a fire runs. It lives in
// internal/api because it IS the submit preparation, and internal/engine
// cannot import internal/api.
type ScheduleActivities struct {
	svc      *Service
	indexes  IndexAnswerer
	matching ScheduleMatcher
}

// NewScheduleActivities returns the fire's activities over svc, stamping the
// starter's boot answers onto every preparation and reading each fire's
// matching times from matching.
func NewScheduleActivities(svc *Service, indexes IndexAnswerer, matching ScheduleMatcher) *ScheduleActivities {
	return &ScheduleActivities{svc: svc, indexes: indexes, matching: matching}
}

// PrepareScheduledRun runs the ordinary submit preparation for one fire and
// returns everything the fire needs to start the run as its child. It starts
// nothing, and writes nothing but — last, for a definition passed by
// reference — that definition's object: a refusal leaves nothing behind, on
// prepare's own promise.
func (a *ScheduleActivities) PrepareScheduledRun(
	ctx context.Context,
	rec *orkstackv1.ScheduleRecord,
	scheduledAt time.Time,
	firedAt time.Time,
) (*orkstackv1.ScheduledRunPreparation, error) {
	prep, reason, err := a.prepareScheduledRun(ctx, rec, scheduledAt, firedAt)
	// Each try is counted: a preparation the local activity retries is
	// counted at least once, never less.
	outcome := telemetry.ScheduleFireStarted
	switch {
	case err == nil:
	case reason == engine.FireSkippedConcurrencyCode:
		outcome = telemetry.ScheduleFireSkipped
	case reason == engine.FireNotStartedConcurrencyCode:
		outcome = telemetry.ScheduleFireNotStarted
	case reason != "" && reason != engine.FireConcurrencyUnavailableCode:
		outcome = telemetry.ScheduleFireRefused
	default:
		outcome = telemetry.ScheduleFireUnavailable
	}
	a.svc.scheduleMetrics.Fire(ctx, artifacts.ResolveNamespace(rec.GetNamespace()), rec.GetName(), outcome, reason,
		a.svc.now().Sub(scheduledAt))
	return prep, err
}

// prepareScheduledRun is PrepareScheduledRun, also returning a refusal's
// reason: "" for a preparation that did not refuse.
func (a *ScheduleActivities) prepareScheduledRun(
	ctx context.Context,
	rec *orkstackv1.ScheduleRecord,
	scheduledAt time.Time,
	firedAt time.Time,
) (*orkstackv1.ScheduledRunPreparation, string, error) {
	// What the fire tells its run (docs/ORKFLOW_SCHEDULES.md, "What a fire
	// tells its run"), from the cluster's matching times. A lookup that
	// fails is retried by the local activity's policy within its budget,
	// and the fire is then refused, saying it could not read them.
	fire, err := a.scheduleFire(ctx, rec, scheduledAt, firedAt)
	if err != nil {
		return nil, "", err
	}
	// The SCHEDULE origin (docs/UI_CLI_PARITY.md "Run origin"), with its open
	// cell decided: the
	// reference is the nominal fire time in RFC 3339 UTC, so a backfilled run
	// says which night it stood in for.
	origin := &orkstackv1.RunOrigin{
		Kind:        orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SCHEDULE,
		Id:          rec.GetScheduleId(),
		Reference:   scheduledAt.UTC().Format(time.RFC3339),
		Description: boundOriginAssertion(rec.GetName()),
		Schedule:    fire,
	}
	sub, err := a.svc.prepare(ctx, &orkstackv1.SubmitRunRequest{
		OrkflowName:    rec.GetOrkflowName(),
		OrkflowVersion: rec.GetOrkflowVersion(),
		Namespace:      rec.GetNamespace(),
		Input:          rec.GetInput(),
		AllowEmptyPool: false,
	}, origin)
	if err != nil {
		reason, err := a.fireError(err)
		return nil, reason, err
	}

	// The pending run is NOT saved: a scheduled run's pending window is
	// served from the child's own start event, and a process-memory row
	// would exist only on the replica that ran this activity.
	// A census too old to pin profile contracts on is Unavailable: the
	// local activity's policy retries the fire, which plans again.
	if err := a.svc.profileCensusFresh(sub); err != nil {
		reason, err := a.fireError(err)
		return nil, reason, err
	}
	run := a.svc.newPendingRun(a.svc.newRunID(), sub.wf, sub.input, origin)
	plan, err := stablejson.Marshal(sub.plan)
	if err != nil {
		return nil, fireRefusedInternal, refusedFire(fmt.Sprintf("encode the run plan: %v", err))
	}
	var nsIdx, orIdx bool
	if a.indexes != nil {
		nsIdx, orIdx = a.indexes.IndexAnswers()
	}
	prep := &orkstackv1.ScheduledRunPreparation{
		Run:              run,
		Orkflow:          sub.startDefinition(),
		Input:            sub.input,
		Plan:             plan,
		NamespaceIndexed: nsIdx,
		OriginIndexed:    orIdx,
	}
	// prepare has already bounded each start payload — input, definition and
	// plan — separately, as a submission is. This bounds the preparation the
	// local activity hands back as ONE record, so a fire can refuse a run
	// whose payloads each fit but whose sum does not; a submission would
	// start it.
	if proto.Size(prep) > task.MaxActivityInputBytes {
		return nil, fireRefusedInternal, refusedFire("prepared run exceeds 256 KiB")
	}
	// After every refusal, a run whose tree holds an identity is admitted
	// under its id, with the fire that prepared it as its starter: the run
	// is started as the fire's child, so its start is checked against this
	// execution. Its plan was measured above with a digest of the same
	// length. A failed write is returned as it is, and the local activity's
	// policy tries again under a new id (rule 10); what this try created is
	// deleted on every way out that hands the fire no run.
	if sub.admission != nil {
		fire, err := fireExecution(ctx)
		if err != nil {
			return nil, fireRefusedInternal, err
		}
		admitted, err := a.svc.admitRun(ctx, &sub, run.GetId(), fire)
		if err != nil {
			if connect.CodeOf(err) == connect.CodeInternal {
				return nil, fireRefusedInternal, refusedFire(err.Error())
			}
			return nil, "", err
		}
		if prep.Plan, err = stablejson.Marshal(sub.plan); err != nil {
			a.svc.deleteAdmissions(ctx, admitted)
			return nil, fireRefusedInternal, refusedFire(fmt.Sprintf("encode the run plan: %v", err))
		}
		if sub.sealing != nil {
			if reason, err := a.sealPreparation(ctx, prep, sub); err != nil {
				a.svc.deleteAdmissions(ctx, admitted)
				return nil, reason, err
			}
		}
		if err := a.svc.writeRunObjects(ctx, run.GetId(), sub); err != nil {
			a.svc.deleteAdmissions(ctx, admitted)
			return nil, "", err
		}
		return prep, "", nil
	}
	// A sealed tree is an admitted tree, so it never comes this way; if it
	// did, its start would leave here in plaintext.
	if sub.sealing != nil {
		return nil, fireRefusedInternal, refusedFire("an encrypted run's fire was prepared without its admission")
	}
	// Last, after the run id is minted and after every refusal: a definition
	// passed by reference is written under that id, so the fire's start
	// finds it. A failed write is retried by the local activity's policy; a
	// retry mints a new id, leaving at most one object no run reads
	// (docs/DEPLOY.md §5).
	if err := a.svc.writeRunObjects(ctx, run.GetId(), sub); err != nil {
		return nil, "", err
	}
	return prep, "", nil
}

// sealPreparation hands the fire its run's start sealed, for a run of an
// encrypting namespace (payload-encryption.md §5): sealed_start replaces the
// definition, input and plan, which the fire never holds in plaintext, and
// the run limit's strategy travels beside it. The whole preparation stays
// within the payload bound, or the fire is refused, by name.
func (a *ScheduleActivities) sealPreparation(ctx context.Context, prep *orkstackv1.ScheduledRunPreparation, sub submission) (string, error) {
	start, err := sub.sealing.sealedStart(ctx, prep.GetRun().GetId(), sub.startDefinition(), sub.input, sub.plan, a.svc.payloadEngineKeyIndexed)
	if err != nil {
		return fireRefusedInternal, refusedFire(err.Error())
	}
	prep.SealedStart = start
	prep.Orkflow, prep.Input, prep.Plan = nil, nil, nil
	prep.RunConcurrencyStrategy = engine.RunConcurrencyStrategy(sub.plan)
	// The run holds only its id and what its memo says: never its input or
	// its tasks, which the fire would record in plaintext.
	run := prep.GetRun()
	prep.Run = &orkstackv1.Run{Id: run.GetId(), OrkflowName: run.GetOrkflowName(), OrkflowVersion: run.GetOrkflowVersion(),
		Namespace: run.GetNamespace(), OrkflowNamespace: run.GetOrkflowNamespace(), Origin: run.GetOrigin(),
		CreatedAt: run.GetCreatedAt(), ResultsRecorded: sub.plan.Identity != nil, PayloadEncrypted: true}
	if proto.Size(prep) > task.MaxActivityInputBytes {
		return fireRefusedInternal, refusedFire("prepared run exceeds 256 KiB once encrypted")
	}
	return "", nil
}

// fireRefusedInternal is the reason of a refusal this engine made itself:
// a preparation it could not encode or bound.
const fireRefusedInternal = "internal"

// refusedFire is a final refusal: the fire started no run, and retrying the
// same preparation would refuse again.
func refusedFire(msg string) error {
	return temporal.NewNonRetryableApplicationError(msg, engine.ScheduleFireRefusedType, nil)
}

// fireError sorts a preparation failure. A concurrency limit's refusal
// starts no run without failing the fire (E88 §7.2): a skip limit's full
// key is skipped, a full line or a max_running filled by queued runs is not
// started, and a limit that cannot be checked is asked again for
// fire_unavailable_retry first; its reason is the fire's code. Any other
// caller-shaped Connect code is a refusal and is final, and its reason is
// the code's name; anything else — an unreachable store or cluster — is
// returned as-is, with no reason, and retried by the local activity's
// policy within its budget.
func (a *ScheduleActivities) fireError(err error) (string, error) {
	notStarted := func(code, msg string, retry time.Duration) (string, error) {
		return code, engine.NewFireNotStarted(engine.FireNotStarted{Code: code, Message: msg, RetryFor: retry})
	}
	if l := limitReachedOf(err); l != nil && l.strategy == engine.ConcurrencyStrategySkip {
		return notStarted(engine.FireSkippedConcurrencyCode,
			fmt.Sprintf("key %s was full; this fire started no run (%s)", l.key, connectMessage(err)), 0)
	}
	if isBusy(err) {
		return notStarted(engine.FireNotStartedConcurrencyCode, "this fire started no run: "+connectMessage(err), 0)
	}
	if isCheckUnavailable(err) {
		retry := a.svc.concurrency.FireUnavailableRetry
		if retry <= 0 {
			retry = engine.DefaultConcurrencySettings().FireUnavailableRetry
		}
		return notStarted(engine.FireConcurrencyUnavailableCode, connectMessage(err), retry)
	}
	var ce *connect.Error
	if errors.As(err, &ce) {
		switch ce.Code() {
		case connect.CodeInvalidArgument, connect.CodeNotFound, connect.CodeFailedPrecondition,
			connect.CodeResourceExhausted, connect.CodePermissionDenied:
			return ce.Code().String(), refusedFire(ce.Message())
		}
	}
	return "", err
}

// scheduleFire is what the fire tells its run: its kind and data interval,
// read from the schedule's spec and the cluster's matching times.
func (a *ScheduleActivities) scheduleFire(ctx context.Context, rec *orkstackv1.ScheduleRecord, scheduledAt, firedAt time.Time) (*orkstackv1.RunScheduleFire, error) {
	if a.matching == nil {
		return nil, refusedFire("this engine cannot read a schedule's matching times")
	}
	spec := rec.GetSpec()
	facts := fireFacts{
		Nominal:  scheduledAt.UTC(),
		FiredAt:  firedAt.UTC(),
		Jitter:   spec.GetJitter().AsDuration(),
		Interval: spec.GetInterval().AsDuration(),
		TimeZone: spec.GetTimezone(),
	}
	if spec.GetStartAt() != nil {
		facts.StartAt = spec.GetStartAt().AsTime()
	}
	if _, err := time.LoadLocation(cmp.Or(facts.TimeZone, "UTC")); err != nil {
		return nil, refusedFire(fmt.Sprintf("the schedule's time zone %q cannot be loaded: %v", facts.TimeZone, err))
	}
	// The cluster's schedule id is made from the record's own namespace, as
	// stored (engine.TemporalScheduler.Create).
	namespace, name := rec.GetNamespace(), rec.GetName()
	fire, err := deriveScheduleFire(ctx, facts, func(ctx context.Context, start, end time.Time) ([]time.Time, error) {
		return a.matching.MatchingTimes(ctx, namespace, name, start, end)
	})
	// A schedule the cluster no longer has, or a request it calls invalid,
	// is no better on a retry: the fire is refused at once.
	var notFound *serviceerror.NotFound
	var invalid *serviceerror.InvalidArgument
	if errors.As(err, &notFound) || errors.As(err, &invalid) {
		return nil, refusedFire(err.Error())
	}
	return fire, err
}

// fireExecution is the starter of a run a fire prepares: the fire's own
// workflow and execution, read from the local activity the preparation runs
// in.
func fireExecution(ctx context.Context) (artifacts.Starter, error) {
	if !activity.IsActivity(ctx) {
		return artifacts.Starter{}, refusedFire("a fired run that holds an identity is prepared only inside its fire")
	}
	e := activity.GetInfo(ctx).WorkflowExecution
	if e.ID == "" || e.RunID == "" {
		return artifacts.Starter{}, refusedFire("the fire's own execution is not known to its preparation")
	}
	return artifacts.Starter{Kind: artifacts.StarterFire, WorkflowID: e.ID, ExecutionID: e.RunID}, nil
}
