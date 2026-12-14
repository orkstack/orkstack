package engine

import (
	"context"
	"testing"
	"time"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// The interpreter's shared skip-reason helpers, exported to the external test
// package so TestClassify_UsesTheSharedSkipReasons can compare RunWorkflow's
// emitted events against them without a second harness.
var (
	SkipReasonUpstream  = skipReasonUpstream
	SkipReasonCondition = skipReasonCondition
)

// DeadlockBudgetForTest holds a test's workflow code to the deadlock
// detector's budget on thread CPU time (deadlockBudget).
type DeadlockBudgetForTest struct{ budget *deadlockBudget }

// NewDeadlockBudgetForTest is a budget over every run of the test.
func NewDeadlockBudgetForTest(t testing.TB) *DeadlockBudgetForTest {
	t.Helper()
	return &DeadlockBudgetForTest{budget: newDeadlockBudget(t)}
}

// Options is options with the budget (deadlockBudget.options).
func (b *DeadlockBudgetForTest) Options(options worker.Options) worker.Options {
	return b.budget.options(options)
}

// Check fails t when a stretch of workflow code ran over the budget.
func (b *DeadlockBudgetForTest) Check(t testing.TB) {
	t.Helper()
	b.budget.check(t)
}

// PassGuardForTest fails a run whose main loop passes more than limit times
// over the test (passGuard).
func PassGuardForTest(t testing.TB, limit int) {
	t.Helper()
	passGuard(t, limit)
}

// DropCacheContextForTest sets the test-only switch that makes cacheContextFor
// return nil, and returns the function that clears it.
func DropCacheContextForTest() (restore func()) {
	dropCacheContextForTest = true
	return func() { dropCacheContextForTest = false }
}

// JoinHandlersOnRunContextForTest sets the test-only switch that makes
// dispatchContext return runCtx for a failure handler, and returns the
// function that clears it.
func JoinHandlersOnRunContextForTest() (restore func()) {
	joinHandlersOnRunContextForTest = true
	return func() { joinHandlersOnRunContextForTest = false }
}

// SetRetentionClockForTest makes the store's terminal retention read now.
func (s *RunStore) SetRetentionClockForTest(now func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retention.now = now
}

// SetRetentionClockForTest makes the bus's terminal retention read now.
func (b *EventBus) SetRetentionClockForTest(now func() time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.retention.now = now
}

// RetainedRunsForTest is how many runs the store and the bus hold: the
// store's entries and order, and the bus's logs and dedupe maps.
func RetainedRunsForTest(s *RunStore, b *EventBus) (runs, order, logs, seen int) {
	s.mu.RLock()
	runs, order = len(s.runs), len(s.order)
	s.mu.RUnlock()
	b.mu.Lock()
	logs, seen = len(b.log), len(b.seen)
	b.mu.Unlock()
	return runs, order, logs, seen
}

// CompactRunResultForTest is compactRunResult: the projection of a recorded
// top-level result onto what current code returns, which is what the replay
// payload tests compare a re-executed result with.
func CompactRunResultForTest(run *orkstackv1.Run) *orkstackv1.Run {
	return compactRunResult(run)
}

// DisableHistoryGuardForTest sets the test-only switch that makes the history
// guard never check, and returns the function that clears it: the payload
// half of the history-limit fixture re-executes its prefix with it, so the
// guard never crosses in a test environment whose history length is static.
func DisableHistoryGuardForTest() (restore func()) {
	historyGuardDisabledForTest = true
	return func() { historyGuardDisabledForTest = false }
}

// SetHistoryGuardProbeForTest installs the guard's test-only probe, which
// reports at every guard check the history as the guard counts it and the
// reserve it kept back for the run's failure path, and returns the function
// that removes it. One test at a time may hold it.
func SetHistoryGuardProbeForTest(probe func(runID string, events, reserve int64)) (restore func()) {
	historyGuardProbeForTest = probe
	return func() { historyGuardProbeForTest = nil }
}

// IsHistoryLimitTerminationForTest is isHistoryLimitTermination: whether a
// termination reason is the cluster's own at its history limit, the text the
// reader's backstop matches (TestIntegration_ContinueAsNewServerContract, h).
func IsHistoryLimitTerminationForTest(reason string) bool { return isHistoryLimitTermination(reason) }

// ObserveDecisionStatesForTest sets the test-only hook that sees a run's
// decision state at each switch and after each restore, and returns the
// function that clears it.
func ObserveDecisionStatesForTest(fn func(phase string, state DecisionState)) (restore func()) {
	continuationStateHookForTest = fn
	return func() { continuationStateHookForTest = nil }
}

// ContinueAtEveryIdleForTest sets the test-only switch that makes every
// natural idle point after a generation's first command due, and returns the
// function that clears it.
func ContinueAtEveryIdleForTest() (restore func()) {
	continuationAtEveryIdleForTest = true
	return func() { continuationAtEveryIdleForTest = false }
}

// WithContinuationHooksForTest sets this instance's test-only hooks, run at
// the start of every continuation write (kind "events", "snapshot" or
// "checkpoint") and every saved-state read, in the local activity's own
// goroutine. A hook blocks on a channel its test owns and never returns
// because of its context.
func (a *SnapshotActivities) WithContinuationHooksForTest(
	beforeWrite func(ctx context.Context, kind string) error,
	beforeRead func(ctx context.Context, offset int64) error,
) *SnapshotActivities {
	a.beforeContinuationWrite = beforeWrite
	a.beforeContinuationRead = beforeRead
	return a
}

// ForceContinuationForTest makes every run decide with budget and limit
// instead of its plan's, and take the continue-as-new version WITHOUT
// asking workflow.GetVersion, and returns the function that clears it: a
// negative replay test proves a committed history replays only because of
// the gate.
func ForceContinuationForTest(budget ContinuationBudget, limit HistoryLimit) (restore func()) {
	continuationPlanForTest = &budget
	historyGuardPlanForTest = &limit
	continueAsNewForcedForTest = true
	return func() {
		continuationPlanForTest = nil
		historyGuardPlanForTest = nil
		continueAsNewForcedForTest = false
	}
}

// DisableCancelBeforeDispatchForTest sets the test-only switch that makes a
// canceled run dispatch as builds before the cancel-before-dispatch check
// did, WITHOUT asking its version, and returns the function that clears it.
func DisableCancelBeforeDispatchForTest() (restore func()) {
	cancelBeforeDispatchDisabledForTest.Store(true)
	return func() { cancelBeforeDispatchDisabledForTest.Store(false) }
}

// DisableHistoryGuardLookaheadForTest sets the test-only switch that skips
// the guard's lookahead at a dispatch WITHOUT asking its version, and returns
// the function that clears it.
func DisableHistoryGuardLookaheadForTest() (restore func()) {
	historyGuardLookaheadDisabledForTest.Store(true)
	return func() { historyGuardLookaheadDisabledForTest.Store(false) }
}

// DisableRefusedRouteGateForTest sets the test-only switch that makes a
// refused route behave as the builds before refused-route-task-failed did,
// WITHOUT asking its version, and returns the function that clears it.
func DisableRefusedRouteGateForTest() (restore func()) {
	refusedRouteGateDisabledForTest.Store(true)
	return func() { refusedRouteGateDisabledForTest.Store(false) }
}

// DisableRunCreatedFirstGateForTest sets the test-only switch that makes an
// ending before start write its terminal event past a RUN_CREATED it could
// not write, as the builds before run-created-first did, WITHOUT asking its
// version, and returns the function that clears it.
func DisableRunCreatedFirstGateForTest() (restore func()) {
	runCreatedFirstGateDisabledForTest.Store(true)
	return func() { runCreatedFirstGateDisabledForTest.Store(false) }
}

// DisablePinCreationTimeoutGateForTest sets the test-only switch that makes a
// pin's creation wait the five minutes the builds before pin-creation-timeout
// did, WITHOUT asking its version, and returns the function that clears it.
func DisablePinCreationTimeoutGateForTest() (restore func()) {
	pinCreationTimeoutGateDisabledForTest.Store(true)
	return func() { pinCreationTimeoutGateDisabledForTest.Store(false) }
}

// SetSnapshotBaseHookForTest makes every snapshot write that moves a run's
// overlay base hand the new base to f, and returns the function that clears
// it.
func SetSnapshotBaseHookForTest(f func(SnapshotBase)) (restore func()) {
	snapshotBaseHookForTest = f
	return func() { snapshotBaseHookForTest = nil }
}

// OverlayDiffsForTest is how many overlay diffs this process has run.
func OverlayDiffsForTest() int64 { return overlayDiffs.Load() }

// MaterializeSnapshotForTest reads the snapshot at uri as the run it stands
// for, uncached: what every reader does (materializeSnapshot).
func MaterializeSnapshotForTest(ctx context.Context, store SnapshotStore, uri string) (*orkstackv1.Run, error) {
	return materializeSnapshot(ctx, store, nil, uri)
}

// DisableFairnessKeysGateForTest makes priorityFor take its DefaultVersion
// branch without asking the fairness-keys version, so a recorder can write a
// history in the shape of the builds before the gate. It returns the
// function that restores the gate.
func DisableFairnessKeysGateForTest() (restore func()) {
	fairnessKeysGateDisabledForTest.Store(true)
	return func() { fairnessKeysGateDisabledForTest.Store(false) }
}

// DisableFairnessPinCreationGateForTest makes a pin's creation request take
// its DefaultVersion branch without asking the fairness-pin-creation version.
func DisableFairnessPinCreationGateForTest() (restore func()) {
	fairnessPinCreationGateDisabledForTest.Store(true)
	return func() { fairnessPinCreationGateDisabledForTest.Store(false) }
}

// DisableRetryMaxIntervalGateForTest makes a task's retry policy take its
// DefaultVersion branch without asking the retry-max-interval version.
func DisableRetryMaxIntervalGateForTest() (restore func()) {
	retryMaxIntervalGateDisabledForTest.Store(true)
	return func() { retryMaxIntervalGateDisabledForTest.Store(false) }
}

// DisableTaskPublishGateForTest makes every plain task take the awaited
// publish path without asking TaskPublishChange, the command sequence of the
// builds before it, until restore is called.
func DisableTaskPublishGateForTest() (restore func()) {
	taskPublishGateDisabledForTest.Store(true)
	return func() { taskPublishGateDisabledForTest.Store(false) }
}

// DisableEmitPastCancelGateForTest makes every emit take the path of the
// builds before EmitPastCancelChange WITHOUT asking its version, until the
// returned func restores it: a recorder writes the legacy fixture with it, and
// the negative replay test proves the gated fixture needs the gate.
func DisableEmitPastCancelGateForTest() (restore func()) {
	emitPastCancelGateDisabledForTest.Store(true)
	return func() { emitPastCancelGateDisabledForTest.Store(false) }
}

// WithCancelClockForTest puts CancelRun's retry on a clock the test drives:
// bound makes the context that ends with the retry budget (given the caller's
// context and the budget), and wait the channel that fires after a spacing.
// A test of it then waits for nothing and ends the budget when it chooses.
func (s *TemporalStarter) WithCancelClockForTest(
	bound func(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc),
	wait func(interval time.Duration) <-chan time.Time,
) *TemporalStarter {
	s.cancelBound, s.cancelWait = bound, wait
	return s
}

// UnsentWebhookResultForTest is unsentWebhookResult, for the external test
// that holds the record of a delivery whose last attempt never reported.
var UnsentWebhookResultForTest = unsentWebhookResult

// ReplayWebhookDeliveryHistory replays a recorded delivery history against
// the current WebhookDeliveryWorkflow, as the command half of its fixture
// test does.
func ReplayWebhookDeliveryHistory(recorded *historypb.History) error {
	return replayWebhookDeliveryWith(recorded, WebhookDeliveryWorkflow)
}

// ReplayWebhookDeliveryHistoryWith replays it against another function
// registered under the workflow's name, for the negative test.
func ReplayWebhookDeliveryHistoryWith(recorded *historypb.History, fn func(workflow.Context, WebhookDeliveryInput) error) error {
	return replayWebhookDeliveryWith(recorded, fn)
}

func replayWebhookDeliveryWith(recorded *historypb.History, fn func(workflow.Context, WebhookDeliveryInput) error) error {
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{})
	if err != nil {
		return err
	}
	replayer.RegisterWorkflowWithOptions(fn, workflow.RegisterOptions{Name: WebhookDeliveryWorkflowType})
	return replayer.ReplayWorkflowHistory(nil, recorded)
}

// DisableCrossNamespaceGateForTest makes decideSharedOwner take the
// cross-namespace gate's DefaultVersion branch without asking.
func DisableCrossNamespaceGateForTest() (restore func()) {
	crossNamespaceGateDisabledForTest.Store(true)
	return func() { crossNamespaceGateDisabledForTest.Store(false) }
}

// SetWebhookLauncherClockForTest makes l read the time from clock.
func SetWebhookLauncherClockForTest(l *WebhookLauncher, clock func() time.Time) { l.clock = clock }

// DisableInterruptionRetryGateForTest sets the test-only switch that makes a
// run take the interruption-retry DefaultVersion branch without asking it.
// Restore with the returned function.
func DisableInterruptionRetryGateForTest() (restore func()) {
	interruptionRetryGateDisabledForTest.Store(true)
	return func() { interruptionRetryGateDisabledForTest.Store(false) }
}

// SetCascadeSendForTest replaces the send of a pause to a child run, so a
// test can fail it; it returns what puts the real send back.
func SetCascadeSendForTest(fn func(workflow.Context, string, *orkstackv1.RunPauseSignal) error) (restore func()) {
	old := cascadeSendForTest
	cascadeSendForTest = fn
	return func() { cascadeSendForTest = old }
}
