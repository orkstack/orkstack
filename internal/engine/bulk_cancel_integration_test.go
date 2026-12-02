//go:build integration

package engine_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestIntegration_BulkCancelPreviewsAndCancelsRealRuns: through the API as
// cmd/ork wires it, a bulk cancel previews the open runs its filter matches
// from the cluster's index, and its confirm asks exactly those to cancel: a
// run that ended between the two is reported already ended, and a run of
// another Orkflow is never touched.
func TestIntegration_BulkCancelPreviewsAndCancelsRealRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	s := newConcRun(t, ctx, "bulk-cancel", nil)
	s.starter = s.starter.WithNamespaceIndex(true)
	a := newConcAPI(s)
	hit, miss := "bulk-hit-"+s.stamp, "bulk-miss-"+s.stamp
	h1, h2, h3, m1 := s.id("bh1"), s.id("bh2"), s.id("bh3"), s.id("bm1")
	plan := s.plan(engine.DefaultHistoryMaxEvents, nil)
	for _, id := range []string{h1, h2, h3} {
		s.start(id, concurrencyDocument(hit, "hold"), plan)
	}
	s.start(m1, concurrencyDocument(miss, "hold"), plan)
	for _, id := range []string{h1, h2, h3, m1} {
		s.waitFor(id+" holding", func() bool { return s.holds.holding(id) })
	}

	filters := []*orkstackv1.FieldFilter{{Field: "orkflow_name", Op: orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, Values: []string{hit}}}
	var preview *orkstackv1.CancelRunsResponse
	// The cluster's index of open runs is eventually consistent.
	s.waitFor("the preview to list the three runs", func() bool {
		resp, err := a.svc.CancelRuns(ctx, connect.NewRequest(&orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filters, Reason: "bulk test"}))
		must.OKf(t, err, "preview")
		preview = resp.Msg
		return preview.GetMatched() == 3
	})
	var ids []string
	for _, r := range preview.GetResults() {
		if r.GetOutcome() != orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_WOULD_CANCEL {
			t.Fatalf("preview result %v, want would_cancel", r)
		}
		ids = append(ids, r.GetRunId())
	}
	slices.Sort(ids)
	if want := []string{h1, h2, h3}; !slices.Equal(ids, want) {
		t.Fatalf("previewed %v, want %v", ids, want)
	}

	// h3 ends between the preview and its confirm.
	s.holds.let(h3)
	s.mustEnd(h3)
	resp, err := a.svc.CancelRuns(ctx, connect.NewRequest(&orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filters, Reason: "bulk test",
		Confirm: true, RunIds: ids, PreviewDigest: preview.GetPreviewDigest()}))
	must.OKf(t, err, "confirm")
	got := map[string]orkstackv1.CancelRunsOutcome{}
	for _, r := range resp.Msg.GetResults() {
		got[r.GetRunId()] = r.GetOutcome()
	}
	want := map[string]orkstackv1.CancelRunsOutcome{
		h1: orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED,
		h2: orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED,
		h3: orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_ALREADY_ENDED,
	}
	for id, w := range want {
		if got[id] != w {
			t.Fatalf("confirm outcomes %v, want %v", got, want)
		}
	}

	for _, id := range []string{h1, h2} {
		s.holds.let(id)
		_ = s.end(id)
		run, err := s.reader.GetRun(ctx, id)
		must.OKf(t, err, "GetRun %s", id)
		if run.GetStatus() != orkstackv1.Status_STATUS_CANCELED {
			t.Fatalf("run %s is %s, want CANCELED", id, run.GetStatus())
		}
	}
	if !s.open(m1) {
		t.Fatalf("run %s of another Orkflow was ended", m1)
	}
	s.holds.let(m1)
	s.mustEnd(m1)
}
