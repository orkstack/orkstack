package api_test

import (
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// evidenceAwaitRun archives a finished run with an awaited task, whose result
// names a record even when its results_recorded flag is unset.
func evidenceAwaitRun(t *testing.T, f *evidenceFixture, id string) *orkstackv1.Run {
	t.Helper()
	values := f.put("values.json", []byte(`{"approved":true}`))
	return f.finish(&orkstackv1.Run{Id: id, Status: orkstackv1.Status_STATUS_SUCCEEDED, TaskRuns: []*orkstackv1.TaskRun{{
		TaskId: "approval", Status: orkstackv1.Status_STATUS_SUCCEEDED, ValuesRef: values,
		Await: &orkstackv1.TaskAwait{ResolvedVia: orkstackv1.AwaitResolvedVia_AWAIT_RESOLVED_VIA_API, ResolvedBy: "alice"},
	}}})
}

// TestExportRunEvidence_ARecordsLessEngineRefusesAResultsRecordedRun: an
// engine that keeps no identity records cannot export a run whose results
// the engine recorded, as the run's own results_recorded flag says.
func TestExportRunEvidence_ARecordsLessEngineRefusesAResultsRecordedRun(t *testing.T) {
	f := newEvidenceFixture(t)
	const id = "ork-ev-flag-recorded"
	f.finish(&orkstackv1.Run{Id: id, Status: orkstackv1.Status_STATUS_SUCCEEDED, ResultsRecorded: true})
	r := f.collectEvidence(&orkstackv1.ExportRunEvidenceRequest{RunId: id})
	if r.code() != connect.CodeFailedPrecondition ||
		!strings.Contains(r.err.Error(), "results were recorded by the engine, and this engine keeps no identity records to export") {
		t.Fatalf("export = %v (%v), want FailedPrecondition naming the engine's lack of identity records", r.err, r.code())
	}
}

// TestExportRunEvidence_ReadsTheStartWhenTheFlagIsUnset: on an engine that
// keeps no identity records, an archived run whose flag is unset and which
// has an awaited task reads its start; an identity in the plan refuses it,
// and one without exports with no record members.
func TestExportRunEvidence_ReadsTheStartWhenTheFlagIsUnset(t *testing.T) {
	t.Run("an identity in the plan refuses", func(t *testing.T) {
		f := newEvidenceFixture(t)
		run := evidenceAwaitRun(t, f, "ork-ev-start-identity")
		f.reader.setStart(run.GetId(), &engine.RunStartRecord{
			Orkflow: &orkstackv1.Orkflow{Name: "evidence", Version: "0.1.0", Namespace: "default"},
			Plan:    engine.RunPlan{Namespace: "default", Identity: &engine.IdentityPlan{AdmissionSHA256: strings.Repeat("a", 64)}}})
		before := f.reader.runStartCount
		r := f.collectEvidence(&orkstackv1.ExportRunEvidenceRequest{RunId: run.GetId()})
		if f.reader.runStartCount != before+1 {
			t.Fatalf("RunStart reads = %d, want one more than %d", f.reader.runStartCount, before)
		}
		if r.code() != connect.CodeFailedPrecondition ||
			!strings.Contains(r.err.Error(), "results were recorded by the engine, and this engine keeps no identity records to export") {
			t.Fatalf("export = %v (%v), want FailedPrecondition naming the engine's lack of identity records", r.err, r.code())
		}
	})
	t.Run("a plan without an identity exports with no records", func(t *testing.T) {
		f := newEvidenceFixture(t)
		run := evidenceAwaitRun(t, f, "ork-ev-start-plain")
		before := f.reader.runStartCount
		got := f.mustExport(&orkstackv1.ExportRunEvidenceRequest{RunId: run.GetId()})
		if f.reader.runStartCount != before+1 {
			t.Fatalf("RunStart reads = %d, want one more than %d", f.reader.runStartCount, before)
		}
		for _, p := range memberPaths(got.manifest) {
			if strings.Contains(p, "/records/") {
				t.Fatalf("a run whose start holds no identity exported %s", p)
			}
		}
	})
}

// TestExportRunEvidence_RefusesARunThatLeftTheCluster: when the cluster no
// longer holds the run whose flag is unset, whether its results were
// recorded can no longer be told, and a records-less engine refuses it.
func TestExportRunEvidence_RefusesARunThatLeftTheCluster(t *testing.T) {
	f := newEvidenceFixture(t)
	run := evidenceAwaitRun(t, f, "ork-ev-left-cluster")
	f.reader.startless = map[string]bool{run.GetId(): true}
	r := f.collectEvidence(&orkstackv1.ExportRunEvidenceRequest{RunId: run.GetId()})
	want := "whether run \"" + run.GetId() + "\"'s results were recorded by the engine can no longer be told, and this engine keeps no identity records"
	if r.code() != connect.CodeFailedPrecondition || !strings.Contains(r.err.Error(), want) {
		t.Fatalf("export = %v (%v), want FailedPrecondition containing %q", r.err, r.code(), want)
	}
}
