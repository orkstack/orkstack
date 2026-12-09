package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// ErrRunIDTaken reports that a run id is already the workflow id of an
// execution on this cluster, running or finished. It is the server's answer,
// not a guess, and it is what lets a caller reissue the id instead of
// treating the collision as a failed submission.
var ErrRunIDTaken = errors.New("run id already taken")

// TemporalStarter starts and cancels runs on a Temporal cluster and probes
// pool liveness. It is the production implementation of the API's run starter
// and Orker-describer seams.
type TemporalStarter struct {
	client client.Client
	queue  string
	// orkerQueue is the queue Orkers poll for task activities. It defaults to
	// queue (normally task.DefaultQueue) and can be overridden so both the
	// liveness probe and task dispatch follow Orkers on a custom queue.
	orkerQueue string

	// namespaceIndexed reports that this cluster has the OrkflowNamespace
	// search attribute, so a run may be stamped with the namespace it belongs
	// to and listed by it. Stamping an attribute a cluster does not have fails
	// the start, so it is off until a boot says otherwise.
	namespaceIndexed bool

	// rootIndexed reports that this cluster has OrkflowOriginRootRunId
	// (task.EnsureRunRootSearchAttribute). StartRun starts no run with a root,
	// so this only decides what a plan asks of a child start (RootIndexAnswer).
	rootIndexed bool
	// originIndexed reports that this cluster has the OrkflowOriginKind and
	// OrkflowOriginId search attributes (task.EnsureRunOriginSearchAttributes).
	// It is a separate answer from namespaceIndexed: a cluster may have
	// accepted the namespace attribute in an earlier release and refuse the
	// two origin attributes now, and stamping one it does not have fails
	// every submit.
	originIndexed bool
	// concurrencyIndexed reports that this cluster indexes the concurrency
	// limit's attributes and OrkflowNamespace
	// (task.EnsureConcurrencySearchAttributes): a gate is rebuilt from them,
	// so without them submit refuses a limit (ConcurrencyIndexAnswer).
	concurrencyIndexed bool

	// clusterNamespace and clusterIdentity are what a cancellation that
	// records its principal names on the cluster (CancelRun): the client's
	// own Temporal namespace and identity, which the SDK client does not
	// expose. Empty until WithClusterIdentity; a principal cancel is then
	// refused (ErrCancelNotWired).
	clusterNamespace string
	clusterIdentity  string
	// cancelBound and cancelWait replace the clock CancelRun's retry runs on
	// when set: the context that ends with the retry budget, and the wait
	// between two tries. A test's, never production's
	// (WithCancelClockForTest); nil is context.WithTimeout and time.After.
	cancelBound func(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc)
	cancelWait  func(interval time.Duration) <-chan time.Time
	// payloads opens a run's history for the resume seam; nil reads it plain.
	payloads func(context.Context, string, *historypb.HistoryEvent) (converter.DataConverter, error)
	// signalKeys is where a signal to a run finds the run's key
	// (WithSignalKeys).
	signalKeys RunKeySource
}

// NewTemporalStarter returns a starter that dispatches RunWorkflow onto queue.
// An empty queue means task.DefaultQueue.
func NewTemporalStarter(c client.Client, queue string) *TemporalStarter {
	if queue == "" {
		queue = task.DefaultQueue
	}
	return &TemporalStarter{client: c, queue: queue, orkerQueue: queue}
}

// NewTemporalStarterWithOrkerQueue is NewTemporalStarter with an explicit
// orker queue for the liveness probe, used when Orkers poll a custom queue.
func NewTemporalStarterWithOrkerQueue(c client.Client, runQueue, orkerQueue string) *TemporalStarter {
	s := NewTemporalStarter(c, runQueue)
	if orkerQueue != "" {
		s.orkerQueue = orkerQueue
	}
	return s
}

// WithNamespaceIndex records whether the cluster indexes a run's OrkStack
// namespace (task.EnsureRunSearchAttributes). The engine's boot is what knows,
// because it is what registered it.
func (s *TemporalStarter) WithNamespaceIndex(indexed bool) *TemporalStarter {
	s.namespaceIndexed = indexed
	return s
}

// WithRootIndex records whether the cluster indexes a run's root.
func (s *TemporalStarter) WithRootIndex(indexed bool) *TemporalStarter {
	s.rootIndexed = indexed
	return s
}

// RootIndexAnswer reports the boot answer a plan pins for its child starts.
func (s *TemporalStarter) RootIndexAnswer() bool { return s.rootIndexed }

// WithOriginIndex records whether the cluster indexes a run's origin
// (task.EnsureRunOriginSearchAttributes), on the terms WithNamespaceIndex
// records the namespace answer.
func (s *TemporalStarter) WithOriginIndex(indexed bool) *TemporalStarter {
	s.originIndexed = indexed
	return s
}

// WithConcurrencyIndex records whether the cluster indexes what a
// concurrency limit needs (task.EnsureConcurrencySearchAttributes, with the
// namespace attribute), on the terms WithNamespaceIndex records its answer.
func (s *TemporalStarter) WithConcurrencyIndex(indexed bool) *TemporalStarter {
	s.concurrencyIndexed = indexed
	return s
}

// ConcurrencyIndexAnswer reports the boot answer submit decides a limit's
// support from.
func (s *TemporalStarter) ConcurrencyIndexAnswer() bool { return s.concurrencyIndexed }

// WithClusterIdentity records the Temporal namespace this starter's client is
// bound to and the identity it reports, which CancelRun names when it asks the
// cluster for a cancellation that records who asked. cmd/ork passes the
// values it dialed the client with.
func (s *TemporalStarter) WithClusterIdentity(namespace, identity string) *TemporalStarter {
	s.clusterNamespace, s.clusterIdentity = namespace, identity
	return s
}

// WithSignalKeys is where the starter finds a run's key to seal what it
// signals the run: the engine's own RunKeys, which the client it signals
// through was dialed with (ReadRunsWith).
//
// Pass a nil interface, never a nil *RunKeys, when the engine has no payload
// keys: the starter then reads each run with no engines' key.
func (s *TemporalStarter) WithSignalKeys(keys RunKeySource) *TemporalStarter {
	s.signalKeys = keys
	return s
}

// StartRun starts RunWorkflow with the run id as the Temporal workflow id.
//
// The run's routing is bound into the workflow input here, before the workflow
// starts, because this is the last place that may read process configuration:
// workflow code must be deterministic, so it cannot consult a namespace
// document, the environment, or the cluster for where a task should run. The
// plan carries the answer — every pool this run uses, mapped to the channel
// that carries it — so the routing is recorded in the run's history. Every
// replay dispatches where the original run did, and a second engine can finish
// a run this one started without redirecting its tasks onto its own defaults.
//
// The orkflow travels as the plan resolved it: a clone of the stored document
// with every task's pool filled in (its own, its namespace's default, or the
// built-in "main"). The stored document is untouched.
//
// The three start policies make the run id single use for all time, which is
// the half of run identity that entropy cannot provide (see NewRunID):
//
//   - REJECT_DUPLICATE refuses an id a finished run already used;
//   - CONFLICT_POLICY_FAIL refuses an id a running run already holds;
//   - WorkflowExecutionErrorWhenAlreadyStarted turns both into an error.
//
// That last one defaults to false, and its default is a live hazard: the SDK
// then swallows the server's already-started error and hands back a handle to
// whichever execution holds the id (v1.50.0
// internal/internal_workflow_client.go:2238), so a replica whose id collided
// would report someone else's run as its own.
func (s *TemporalStarter) StartRun(
	ctx context.Context,
	runID string,
	wf *orkstackv1.Orkflow,
	input *orkstackv1.Payload,
	plan RunPlan,
) error {
	_, err := s.StartRunExecution(ctx, runID, wf, input, plan)
	return err
}

// StartRunExecution is StartRun, answering the id of the execution the start
// opened: the first execution of the run's chain, which a root's chain
// record names (docs/TASK_IDENTITY.md, "The start").
func (s *TemporalStarter) StartRunExecution(
	ctx context.Context,
	runID string,
	wf *orkstackv1.Orkflow,
	input *orkstackv1.Payload,
	plan RunPlan,
) (string, error) {
	return s.startRun(ctx, runID, plan, nil, []any{runID, wf, input, plan}, wf)
}

// SealedStart is what a sealed run is started with beside its plan: the
// scope of its tree's key for its own run id, and the memo field that
// carries that key wrapped under an engines' key.
type SealedStart struct {
	Scope *payloadcrypt.Scope
	Memo  payloadcrypt.KeyMemo
}

// ErrSealedStartMismatch is a sealed start whose plan, memo and key do not
// name the same run and keys: nothing is started.
var ErrSealedStartMismatch = errors.New("engine: a sealed start whose plan, memo and key disagree")

// StartSealedRunExecution is StartRunExecution for a run of a sealed tree:
// each of its four start arguments is sealed under its tree's key for its
// own run id, and its memo carries the key's wrap. Its plan must name the
// memo's data and engines' keys, and the scope must be the run's own.
func (s *TemporalStarter) StartSealedRunExecution(
	ctx context.Context,
	runID string,
	wf *orkstackv1.Orkflow,
	input *orkstackv1.Payload,
	plan RunPlan,
	sealed SealedStart,
) (string, error) {
	pk := plan.PayloadKey
	switch {
	case !sealed.Scope.Sealed() || sealed.Scope.Context() != payloadcrypt.RunContext(runID):
		return "", fmt.Errorf("start run %s: a key that is not this run's: %w", runID, ErrSealedStartMismatch)
	case pk == nil:
		return "", fmt.Errorf("start run %s: a plan that names no payload key: %w", runID, ErrSealedStartMismatch)
	case pk.DataKeyID != sealed.Memo.DataKeyID || pk.EngineKeyID != sealed.Memo.EngineKeyID || sealed.Memo.Kind != payloadcrypt.KindRun:
		return "", fmt.Errorf("start run %s: the plan's payload key is not its memo's: %w", runID, ErrSealedStartMismatch)
	}
	args := []any{runID, wf, input, plan}
	for i := range args {
		args[i] = payloadcrypt.Seal(sealed.Scope, args[i])
	}
	return s.startRun(ctx, runID, plan, &sealed.Memo, args, wf)
}

// startRun starts RunWorkflow with args, its memo carrying field when the
// run is sealed.
func (s *TemporalStarter) startRun(ctx context.Context, runID string, plan RunPlan, field *payloadcrypt.KeyMemo, args []any, wf *orkstackv1.Orkflow) (string, error) {
	if field == nil && plan.PayloadKey != nil {
		return "", fmt.Errorf("start run %s: a plan that names a payload key, started without it: %w", runID, ErrSealedStartMismatch)
	}
	options := client.StartWorkflowOptions{
		ID:                                       runID,
		TaskQueue:                                s.queue,
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
		WorkflowIDConflictPolicy:                 enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}
	// Stamped just before the start, so it is never later than the
	// execution's own start time, which is the run's created_at.
	options.Memo = RunStartMemoAt(wf, plan, time.Now())
	if field != nil {
		options.Memo[payloadcrypt.MemoField] = *field
	}
	if attrs := RunStartSearchAttributes(wf, plan, s.namespaceIndexed, s.originIndexed); len(attrs) > 0 {
		options.TypedSearchAttributes = temporal.NewSearchAttributes(attrs...)
	}
	run, err := s.client.ExecuteWorkflow(ctx, options, RunWorkflowType, args...)
	if err != nil {
		var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &alreadyStarted) {
			// Joined rather than wrapped: the caller matches ErrRunIDTaken to
			// decide whether to reissue, and the server's error stays readable
			// because it names the execution that holds the id.
			return "", fmt.Errorf("start run %s: %w", runID, errors.Join(ErrRunIDTaken, err))
		}
		return "", fmt.Errorf("start run %s: %w", runID, err)
	}
	if run == nil {
		// A client that answers no handle names no execution: the chain
		// record is then left to the first engine that needs it.
		return "", nil
	}
	return run.GetRunID(), nil
}

// RunStartMemo is the memo every run is started with — top-level by StartRun,
// or as a child by ScheduleFireWorkflow — so a listing names a run the same
// way whatever started it. Pure: it reads only its arguments.
//
// The memo is how `run list` names an orkflow without reading a history per
// run: visibility returns it with the execution, on every replica. It is a
// copy of the definition's identity, never a second source of truth for it.
// The origin's kind and id ride it for the same reason: a listing row can say
// "trigger trg-…" without a history read per run.
func RunStartMemo(wf *orkstackv1.Orkflow, plan RunPlan) map[string]any {
	memo := map[string]any{
		MemoOrkflowName:    wf.GetName(),
		MemoOrkflowVersion: wf.GetVersion(),
		MemoNamespace:      wf.GetNamespace(),
	}
	// A shared child names its owner; a definition of its own namespace keeps
	// the memo it always had.
	if owner := wf.GetDefinitionNamespace(); owner != "" {
		memo[MemoOrkflowOwner] = owner
	}
	if plan.Identity != nil {
		memo[MemoResultsRecorded] = "true"
	}
	if originSlug, ok := artifacts.OriginKindSlug(plan.Origin.Proto().GetKind()); ok {
		memo[MemoOriginKind] = originSlug
		memo[MemoOriginID] = plan.Origin.ID
		if plan.Origin.RootRunID != "" {
			memo[MemoOriginRootRunID] = plan.Origin.RootRunID
		}
	}
	return memo
}

// RunStartMemoAt is RunStartMemo with MemoStartStamp: an instant no later
// than the start it is given to, so never later than the run's created_at
// (its first execution's start time). Every start of a run carries it, so the artifact
// GC dates a run from its record alone (docs/STORAGE.md, "Reclaiming
// space"); a run started before this release has none, and is dated by
// asking the cluster how many executions of it there are.
func RunStartMemoAt(wf *orkstackv1.Orkflow, plan RunPlan, createdAt time.Time) map[string]any {
	memo := RunStartMemo(wf, plan)
	memo[MemoStartStamp] = createdAt.UTC().Format(time.RFC3339Nano)
	return memo
}

// RunStartSearchAttributes is the search-attribute set for the same two
// callers, gated by the engine's boot answers exactly as StartRun gates them.
// Pure.
//
// Search attributes are collected and set ONCE: NewSearchAttributes takes
// every update in one call. The namespace is stamped a second time, as a
// search attribute, because a memo is returned with a record and cannot
// select one. A tenant listing its runs needs the cluster to do the selecting
// — see ListRuns — and this is the value it selects on. It is resolved, so
// the built-in default is spelled one way whether the document named it or
// left it empty. The origin goes in under its own boot-time answer, because a
// cluster may have accepted OrkflowNamespace last release and refuse the two
// new attributes now.
func RunStartSearchAttributes(
	wf *orkstackv1.Orkflow,
	plan RunPlan,
	namespaceIndexed, originIndexed bool,
) []temporal.SearchAttributeUpdate {
	var attrs []temporal.SearchAttributeUpdate
	if namespaceIndexed {
		attrs = append(attrs, task.SearchKeyOrkflowNamespace.ValueSet(
			artifacts.ResolveNamespace(wf.GetNamespace())))
	}
	if originSlug, ok := artifacts.OriginKindSlug(plan.Origin.Proto().GetKind()); ok && originIndexed {
		attrs = append(attrs,
			task.SearchKeyOrkflowOriginKind.ValueSet(originSlug),
			task.SearchKeyOrkflowOriginID.ValueSet(plan.Origin.ID))
	}
	// The plan's own answer, not an argument: only a child start gets here with
	// a root, and it reads this from the plan its parent pinned.
	if plan.RootRunIndexed && plan.Origin != nil && plan.Origin.RootRunID != "" {
		attrs = append(attrs, task.SearchKeyOrkflowOriginRootRunID.ValueSet(plan.Origin.RootRunID))
	}
	// A run whose results the engine records says so where the cluster can
	// count it, under the plan's own answer: a child's from its own plan, and
	// a continuation keeps what its first start stamped.
	if plan.Identity != nil && plan.Identity.Indexed {
		attrs = append(attrs, task.SearchKeyOrkflowResultsRecorded.ValueSet("true"))
	}
	// A sealed run names the engines' key its memo's wrap was made with, so
	// open sealed runs can be counted by key with an index read.
	if plan.PayloadKey != nil && plan.PayloadKey.Indexed {
		attrs = append(attrs, task.SearchKeyOrkflowPayloadEngineKey.ValueSet(plan.PayloadKey.EngineKeyID))
	}
	return attrs
}

// IndexAnswers reports the boot answers this starter stamps with, for the
// activity that prepares a scheduled run to carry onto the fire.
func (s *TemporalStarter) IndexAnswers() (namespaceIndexed, originIndexed bool) {
	return s.namespaceIndexed, s.originIndexed
}

// CancelRun requests cancellation of a running workflow.
//
// A request with a principal carries it in the cancellation itself: the
// cluster's cancel request takes a reason, which it keeps on the run's own
// record of that request, so the run says who canceled it with the request
// that did — one call, nothing to reconcile, and a second request on a run
// whose cancellation is already requested records nothing, so the name is
// always the one that took effect. The reader reads it back
// (cancelPrincipal, applyCanceledBy). request.Reason is not sent: the audit
// trail records it.
//
// The SDK's CancelWorkflow takes no reason (go.temporal.io/sdk 1.47; 1.50's
// CancelWorkflowWithOptions takes one, under the SDK's own retries), so that
// request goes to the service directly, naming the namespace and identity the
// client was dialed with (WithClusterIdentity). The SDK's own retry of a
// transient refusal is reached only through the SDK's calls, so this call
// asks again itself, on the refusals the SDK retries (cancelRetryable), under
// one request id the cluster dedupes on, for at most 10 s — shorter than the
// SDK's 60 s, so an operator is answered while the incident is still on. A
// request with no principal is today's CancelWorkflow, retries included.
func (s *TemporalStarter) CancelRun(ctx context.Context, runID string, request CancelRequest) error {
	if request.Principal == "" {
		if err := s.client.CancelWorkflow(ctx, runID, ""); err != nil {
			return fmt.Errorf("cancel run %s: %w", runID, err)
		}
		return nil
	}
	if s.clusterNamespace == "" {
		return fmt.Errorf("cancel run %s: %w", runID, ErrCancelNotWired)
	}
	reason, err := encodeCancelRequest(CanceledBy{Principal: request.Principal, Verified: request.Verified})
	if err != nil {
		return fmt.Errorf("cancel run %s: %w", runID, err)
	}
	cancel := &workflowservice.RequestCancelWorkflowExecutionRequest{
		Namespace:         s.clusterNamespace,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: runID},
		Identity:          s.clusterIdentity,
		// A collision-free token (activityid.go), serving what the SDK's own
		// uuid does: the cluster dedupes a request asked again under it.
		RequestId: newActivityID("cancel-run"),
		Reason:    reason,
	}
	return s.askAgain(ctx, "cancel run "+runID, func(ctx context.Context) error {
		_, err := s.client.WorkflowService().RequestCancelWorkflowExecution(ctx, cancel)
		return err
	})
}

// askAgain makes one call to the cluster and asks again, under the same
// request (and so the same request id the cluster dedupes on), on the
// refusals the SDK retries (cancelRetryable), for at most cancelRetryBudget.
// The caller giving up is the answer; a budget that runs out answers with
// the refusal that made it ask again. CancelRun and SignalPause share it.
func (s *TemporalStarter) askAgain(ctx context.Context, what string, call func(context.Context) error) error {
	bound, wait := context.WithTimeout, time.After
	if s.cancelBound != nil {
		bound, wait = s.cancelBound, s.cancelWait
	}
	interval := cancelRetryInterval
	budgetCtx, done := bound(ctx, cancelRetryBudget)
	defer done()
	var refused error // the cluster's last transient refusal
	for {
		err := call(budgetCtx)
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			// The caller gave up, during the call or before it: that is the
			// answer, the cluster's own the context.
			return fmt.Errorf("%s: %w (the cluster last answered: %v)", what, ctx.Err(), err)
		case budgetCtx.Err() != nil && refused != nil:
			// The budget ran out under this call: the answer is the refusal
			// that made it ask again.
			return fmt.Errorf("%s: %w", what, refused)
		case !cancelRetryable(err):
			return fmt.Errorf("%s: %w", what, err)
		}
		refused = err
		select {
		case <-budgetCtx.Done():
			if ctx.Err() != nil {
				// The caller gave up: that is the answer, the cluster's last
				// refusal only its context.
				return fmt.Errorf("%s: %w (the cluster last answered: %v)", what, ctx.Err(), err)
			}
			return fmt.Errorf("%s: %w", what, err)
		case <-wait(interval):
		}
		interval = min(2*interval, cancelRetryMaxInterval)
	}
}

// ErrPauseNotWired: the starter was built without the cluster namespace and
// identity a signal names (WithClusterIdentity), so no pause request is sent.
var ErrPauseNotWired = errors.New("this engine was started without what it needs to signal a run, so the pause request was not sent")

// SignalPause delivers one pause or unpause request to a running run: one
// signal of PauseSignal, under the request's id, so a retried delivery is
// recorded once. It returns when the cluster has recorded the request in the
// run's history, not when the run has applied it: the RUN_PAUSED or
// RUN_UNPAUSED event carrying that id says it did. A transient refusal is
// asked again under the same id, for at most cancelRetryBudget (askAgain);
// a closed execution is ErrRunEnded; anything else is returned wrapped.
func (s *TemporalStarter) SignalPause(ctx context.Context, runID string, signal *orkstackv1.RunPauseSignal) error {
	if signal.GetRequestId() == "" {
		return fmt.Errorf("signal run %s: a pause request needs a request id", runID)
	}
	if s.clusterNamespace == "" {
		return fmt.Errorf("signal run %s: %w", runID, ErrPauseNotWired)
	}
	scope, err := s.signalScope(ctx, runID)
	if err != nil {
		return fmt.Errorf("signal run %s: %w", runID, err)
	}
	input, err := DataConverter().ToPayloads(payloadcrypt.Seal(scope, signal))
	if err != nil {
		return fmt.Errorf("signal run %s: encode the pause request: %w", runID, err)
	}
	request := &workflowservice.SignalWorkflowExecutionRequest{
		Namespace:         s.clusterNamespace,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: runID},
		SignalName:        PauseSignal,
		Input:             input,
		Identity:          s.clusterIdentity,
		RequestId:         signal.GetRequestId(),
	}
	err = s.askAgain(ctx, "signal run "+runID, func(ctx context.Context) error {
		_, err := s.client.WorkflowService().SignalWorkflowExecution(ctx, request)
		return err
	})
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return errors.Join(ErrRunEnded, err)
	}
	return err
}

// cancelRetryable is the refusals the SDK's own CancelWorkflow asks again on
// that a cancellation can be: the cluster unavailable, rate-limited, or
// aborting the call. Every other answer — the run already closed included —
// is the answer.
func cancelRetryable(err error) bool {
	var (
		unavailable *serviceerror.Unavailable
		exhausted   *serviceerror.ResourceExhausted
		aborted     *serviceerror.Aborted
	)
	return errors.As(err, &unavailable) || errors.As(err, &exhausted) || errors.As(err, &aborted)
}

// cancelRetryInterval, cancelRetryMaxInterval and cancelRetryBudget: 200 ms
// between the first tries, as the SDK waits, doubling to at most 1 s, for at
// most 10 s in all — the SDK's per-call timeout rather than its 60 s retry
// budget — so an unreachable frontend is an answer rather than a hung request.
const (
	cancelRetryInterval    = 200 * time.Millisecond
	cancelRetryMaxInterval = time.Second
	cancelRetryBudget      = 10 * time.Second
)

// signalScope is what a signal to runID is sealed under: the run's own key
// for a run that is encrypted, Unsealed for one that is not. A run whose key
// cannot be had now is ErrSignalNotSent, and nothing is sent: an encrypted
// run's signal never reaches the cluster in plaintext. A key this engine can
// never have of the run is ErrSignalKeyRefused too. A run the cluster no
// longer has is ErrRunEnded. Without WithSignalKeys the run is read with no
// engines' key, so an encrypted run is refused and a plain one is not.
func (s *TemporalStarter) signalScope(ctx context.Context, runID string) (*payloadcrypt.Scope, error) {
	keys := s.signalKeys
	if keys == nil {
		keys = NewRunKeys(s.client, nil)
	}
	c := payloadcrypt.RunContext(runID)
	held, err := keys.RunKeyFor(ctx, c)
	var notFound *serviceerror.NotFound
	switch {
	case errors.Is(err, ErrRunNotEncrypted):
		return payloadcrypt.Unsealed(), nil
	case errors.As(err, &notFound):
		return nil, errors.Join(ErrRunEnded, err)
	case errors.Is(err, payloadcrypt.ErrKeyless), errors.Is(err, payloadcrypt.ErrUnreadable),
		errors.Is(err, payloadcrypt.ErrEngineKeyMissing):
		return nil, fmt.Errorf("%w: %w: the run's payload key: %w", ErrSignalNotSent, ErrSignalKeyRefused, err)
	case err != nil:
		return nil, fmt.Errorf("%w: the run's payload key: %w", ErrSignalNotSent, err)
	case held.Key == nil:
		return nil, fmt.Errorf("%w: %w: the run's payload key: none was given", ErrSignalNotSent, ErrSignalKeyRefused)
	}
	return payloadcrypt.NewScope(held.Key, c), nil
}

// ErrSignalNotSent reports that a signal was refused before it was sent:
// the run is encrypted and its key could not be had to seal it.
var ErrSignalNotSent = errors.New("the signal was not sent: the run's payload key could not be had to encrypt it")

// ErrSignalKeyRefused is ErrSignalNotSent for a key this engine cannot have
// of the run however often it asks: it lacks the engines' key the run's memo
// names, or the run's key field does not open.
var ErrSignalKeyRefused = errors.New("this engine cannot have the run's payload key")

// ErrRunEnded reports that a run's execution has already closed, so nothing
// can be delivered to it.
var ErrRunEnded = errors.New("run has ended")

// SignalAwait delivers one resolution to a running run: exactly one
// client.SignalWorkflow call with ResolveAwaitSignal. It returns when the
// cluster has durably recorded it in the run's history, not when the run has
// applied it. A closed execution (serviceerror.NotFound) is ErrRunEnded,
// joined with the server's error; anything else is returned wrapped.
//
// It queues nothing and retries nothing: the caller is answered with the
// outcome of this one call (docs/DSL.md "Awaited tasks").
// An encrypted run's resolution is sealed under its key (signalScope).
func (s *TemporalStarter) SignalAwait(ctx context.Context, runID string, signal *orkstackv1.AwaitSignal) error {
	scope, err := s.signalScope(ctx, runID)
	if err != nil {
		return fmt.Errorf("signal run %s: %w", runID, err)
	}
	if err := s.client.SignalWorkflow(ctx, runID, "", ResolveAwaitSignal, payloadcrypt.Seal(scope, signal)); err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return fmt.Errorf("signal run %s: %w", runID, errors.Join(ErrRunEnded, err))
		}
		return fmt.Errorf("signal run %s: %w", runID, err)
	}
	return nil
}

// DescribeOrker executes the Orker's DescribeOrker activity on this engine's
// default execution channel and returns the identity of whichever Orker
// answered.
//
// A successful answer is how a pool proves it is alive; which images exist is
// engine configuration (§4.2), so the probe returns identity only.
func (s *TemporalStarter) DescribeOrker(ctx context.Context) (*orkstackv1.DescribeOrkerResult, error) {
	return s.describeOrkerOn(ctx, s.orkerQueue, 10*time.Second)
}

// describeOrkerOn asks one channel's Orkers who they are. It is the shared
// half of DescribeOrker and DescribeOrkerByID: the question is the same
// activity, the channel is what differs.
func (s *TemporalStarter) describeOrkerOn(
	ctx context.Context,
	queue string,
	within time.Duration,
) (*orkstackv1.DescribeOrkerResult, error) {
	result := &orkstackv1.DescribeOrkerResult{}
	handle, err := s.client.ExecuteActivity(ctx, client.StartActivityOptions{
		// The id is a collision-free token, not a clock reading: this call is
		// made concurrently by the admin inventory's pool fan-out
		// (`activityid.go`).
		ID:                     newActivityID("describe-orker"),
		TaskQueue:              queue,
		ScheduleToCloseTimeout: within,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2,
		},
	}, task.ActivityDescribeOrker)
	if err != nil {
		return nil, fmt.Errorf("describe orker: %w", err)
	}
	if err := handle.Get(ctx, result); err != nil {
		return nil, fmt.Errorf("describe orker: %w", err)
	}
	return result, nil
}
