package api

import (
	"context"
	"net/http"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
)

// SpecDifferenceForTest exposes specDifference to the external test package,
// so the automation planner's settings comparison can be held to it.
var SpecDifferenceForTest = specDifference

// NewRunIDForTest issues the next run id from the service's generator, so a
// test can prove a refused submission minted none.
func (s *Service) NewRunIDForTest() string { return s.newRunID() }

// TaskIsTerminalForTest asks taskIsTerminal for one task, the question a
// quiet log follower asks on every backoff step.
func (s *Service) TaskIsTerminalForTest(ctx context.Context, runID, namespace, taskID string) (bool, error) {
	return s.taskIsTerminal(ctx, TaskLogQuery{RunID: runID, Namespace: namespace, TaskID: taskID})
}

// EachMaxItemsOfForTest exposes eachMaxItemsOf: Config.EachMaxItems as the
// service reads it.
var EachMaxItemsOfForTest = eachMaxItemsOf

// MountReservedForTest mounts pattern the way NewMux mounts every API route.
func MountReservedForTest(mux *http.ServeMux, pattern string) {
	reservedMux{serveMux: mux}.Handle(pattern, http.NotFoundHandler())
}

// CapacityInventoryTTLForTest and CapacityWaitAfterForTest are the two
// durations InspectRun's capacity answer is bounded by, so a test can stand
// on either side of one without restating its value.
const (
	CapacityInventoryTTLForTest = capacityInventoryTTL
	CapacityWaitAfterForTest    = capacityWaitAfter
)

// SetInventoryTimerForTest replaces the timer that ends one read of the
// Orker inventory at its bound with one the test fires itself, so a read the
// fleet never finishes can be ended without waiting out the real bound. Call
// it before the first InspectRun.
func (s *Service) SetInventoryTimerForTest(afterFunc func(d time.Duration, f func()) (stop func() bool)) {
	s.inventory.afterFunc = afterFunc
}

// MostFailingForTest is GetStats' most-failing table, from a tally.
var MostFailingForTest = mostFailing

// SetAccessForTest installs access control on a service built without a
// mux, so an external test can call a handler as an authenticated caller.
func (s *Service) SetAccessForTest(a *AccessControl) { s.access = a }

// SpendRecordedReads takes n of run's reads of this minute.
func (s *Service) SpendRecordedReads(run string, n int) bool { return s.recordedReads.spend(run, n) }

// ResumeAuditDetailForTest is the detail the audit record of a ResumeRun
// answer carries.
func ResumeAuditDetailForTest(req *orkstackv1.ResumeRunRequest, resp *orkstackv1.ResumeRunResponse) string {
	return auditedProcedures[orkstackv1connect.RunServiceResumeRunProcedure](req, resp).Detail
}

// SubmissionFingerprintForTest exposes submissionFingerprint to the external
// test package, so a test seeding a head slot or claim can bind the exact
// submission fingerprint the API computes.
func SubmissionFingerprintForTest(msg *orkstackv1.SubmitRunRequest) (string, error) {
	return submissionFingerprint(msg)
}

// TestMemoryClaimer is the in-memory ClaimHeadWorkflow lifecycle double,
// exposed only to package api_test tests.
type TestMemoryClaimer = inMemoryClaimer

// NewTestMemoryClaimer returns a fresh in-memory claimer.
func NewTestMemoryClaimer() *TestMemoryClaimer { return newInMemoryClaimer() }

// SetClockForTest sets the in-memory claimer's clock.
func (c *inMemoryClaimer) SetClockForTest(now func() time.Time) { c.setClock(now) }
