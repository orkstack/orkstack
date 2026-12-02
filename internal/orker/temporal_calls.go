package orker

// TemporalCalls are the Temporal API names an Orker calls, and the only ones,
// each with why. A self-hosted cluster's authorizer can hold an Orker's
// credential to exactly these (docs/DEPLOY.md, "A narrower credential for
// Orkers"); TestIntegration_AnOrkerCallsOnlyItsList runs every Orker path under
// such an authorizer and fails on any call this list does not name, and on any
// it names that no path made.
var TemporalCalls = []string{
	// The SDK asks the cluster's capabilities before its first call.
	"/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",
	// With temporal.manage_namespace false the Orker checks its namespace at boot.
	"/temporal.api.workflowservice.v1.WorkflowService/DescribeNamespace",
	// Its pool's, control, presence and pin channels: activity tasks only.
	"/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue",
	// A running attempt's heartbeat, which also carries a cancellation to it.
	"/temporal.api.workflowservice.v1.WorkflowService/RecordActivityTaskHeartbeat",
	// An attempt's three answers: done, failed, and cancelled.
	"/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCompleted",
	"/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskFailed",
	"/temporal.api.workflowservice.v1.WorkflowService/RespondActivityTaskCanceled",
	// The SDK's worker heartbeat and its shutdown notice: liveness only.
	"/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat",
	"/temporal.api.workflowservice.v1.WorkflowService/ShutdownWorker",
}

// SessionSignalOnly ends an entry of PinHostTemporalCalls that an authorizer
// admits only as the SDK's session creation makes it: a Signal named by the
// session id (a UUID), never one of OrkStack's own signals, which are named in
// words.
const SessionSignalOnly = "?signal=session"

// PinHostTemporalCalls are what a pin host (ORK_ORKER_MAX_PINS above zero)
// calls: TemporalCalls and one more. The SDK's session creation answers the
// run that asked for the pin by a Signal named for the session
// (go.temporal.io/sdk internal/session.go, SignalCreationResponse). An Orker
// that hosts no pin never makes it.
var PinHostTemporalCalls = append(append([]string(nil), TemporalCalls...),
	"/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution"+SessionSignalOnly)
