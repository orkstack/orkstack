package api_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// bulkFixture is a Service over an in-memory run store whose runs a test
// seeds directly, a fake starter and an in-memory audit store.
type bulkFixture struct {
	runs    *engine.RunStore
	starter *fakeStarter
	audit   *artifacts.MemoryAuditStore
	client  orkstackv1connect.RunServiceClient
	now     time.Time
	counter *fakeBulkCounter
}

type fakeBulkCounter struct {
	mu       sync.Mutex
	outcomes []string
}

func (c *fakeBulkCounter) CountBulkCancel(_ context.Context, outcome string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.outcomes = append(c.outcomes, outcome)
}

func newBulkFixture(t *testing.T, settings api.BulkCancelSettings) *bulkFixture {
	t.Helper()
	f := &bulkFixture{
		runs:    engine.NewRunStore(),
		starter: &fakeStarter{},
		audit:   artifacts.NewMemoryAuditStore(),
		now:     time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC),
		counter: &fakeBulkCounter{},
	}
	svc := api.NewService(api.Config{
		Orkflows:          engine.NewMemoryOrkflowStore(),
		Namespaces:        newFakeRegistry(),
		Runs:              f.runs,
		Bus:               engine.NewEventBus(),
		Starter:           f.starter,
		AuditStore:        f.audit,
		Now:               func() time.Time { return f.now },
		BulkCancel:        settings,
		BulkCancelCounter: f.counter,
	})
	server := httptest.NewServer(api.NewMux(svc, api.MuxOptions{}))
	t.Cleanup(server.Close)
	f.client = orkstackv1connect.NewRunServiceClient(server.Client(), server.URL)
	return f
}

// seed stores a run of the default namespace, created minutes after the
// fixture's epoch so a later minute is newer.
func (f *bulkFixture) seed(id, orkflow string, status orkstackv1.Status, minute int, child bool) {
	run := &orkstackv1.Run{
		Id:          id,
		Namespace:   "default",
		OrkflowName: orkflow,
		Status:      status,
		CreatedAt:   timestamppb.New(f.now.Add(time.Duration(minute) * time.Minute)),
		Origin:      &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_SUBMIT},
	}
	if child {
		run.Origin = &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_PARENT_RUN, Id: "parent", RootRunId: "parent"}
	}
	f.runs.Save(run)
}

// canceled is every run the starter was asked to cancel, sorted, with the
// requests it was asked with.
func (f *bulkFixture) canceled() ([]string, []engine.CancelRequest) {
	f.starter.mu.Lock()
	defer f.starter.mu.Unlock()
	ids := slices.Clone(f.starter.canceled)
	slices.Sort(ids)
	return ids, slices.Clone(f.starter.cancelRequests)
}

func orkflowIs(name string) []*orkstackv1.FieldFilter {
	return []*orkstackv1.FieldFilter{{Field: "orkflow_name", Op: orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, Values: []string{name}}}
}

func (f *bulkFixture) preview(t *testing.T, filters []*orkstackv1.FieldFilter, max int32) *orkstackv1.CancelRunsResponse {
	t.Helper()
	resp, err := f.client.CancelRuns(context.Background(), connect.NewRequest(&orkstackv1.CancelRunsRequest{
		Namespace: "default", Filters: filters, Reason: "incident 42", MaxRuns: max,
	}))
	must.OKf(t, err, "preview")
	return resp.Msg
}

func (f *bulkFixture) confirm(t *testing.T, filters []*orkstackv1.FieldFilter, preview *orkstackv1.CancelRunsResponse) *orkstackv1.CancelRunsResponse {
	t.Helper()
	req := connect.NewRequest(&orkstackv1.CancelRunsRequest{
		Namespace: "default", Filters: filters, Reason: "incident 42", Confirm: true,
		RunIds:        bulkIDsOf(preview.GetResults(), orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_WOULD_CANCEL),
		PreviewDigest: preview.GetPreviewDigest(),
	})
	req.Header().Set(api.AuditPrincipalHeader, "dana@acme")
	resp, err := f.client.CancelRuns(context.Background(), req)
	must.OKf(t, err, "confirm")
	return resp.Msg
}

func (f *bulkFixture) records(t *testing.T) []*orkstackv1.AuditRecord {
	t.Helper()
	page, err := f.audit.ListAuditRecords(context.Background(), artifacts.AuditQuery{
		Since: f.now.Add(-time.Hour), Until: f.now.Add(time.Hour), Limit: 1000,
	})
	must.OKf(t, err, "list audit records")
	return page.Records
}

func bulkOutcomesOf(results []*orkstackv1.CancelRunsResult) map[string]orkstackv1.CancelRunsOutcome {
	out := map[string]orkstackv1.CancelRunsOutcome{}
	for _, r := range results {
		out[r.GetRunId()] = r.GetOutcome()
	}
	return out
}

func bulkIDsOf(results []*orkstackv1.CancelRunsResult, outcome orkstackv1.CancelRunsOutcome) []string {
	var ids []string
	for _, r := range results {
		if r.GetOutcome() == outcome {
			ids = append(ids, r.GetRunId())
		}
	}
	return ids
}

// A request that names no tenant, no filter or no reason, asks for more runs
// than the deployment allows, or confirms anything but a preview's own ids
// and digest is refused before anything is listed or cancelled, by name.
func TestCancelRuns_RefusesWhatItCannotAct(t *testing.T) {
	filter := orkflowIs("hello-ork")
	tests := []struct {
		name string
		req  *orkstackv1.CancelRunsRequest
		code connect.Code
		want string
	}{
		{"no namespace", &orkstackv1.CancelRunsRequest{Filters: filter, Reason: "r"}, connect.CodeInvalidArgument, api.BulkCancelFilterRequiredCode},
		{"no filter", &orkstackv1.CancelRunsRequest{Namespace: "default", Reason: "r"}, connect.CodeInvalidArgument, api.BulkCancelFilterRequiredCode},
		{"no reason", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter}, connect.CodeInvalidArgument, "reason"},
		{"a reason over 512 bytes", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: strings.Repeat("x", 513)}, connect.CodeInvalidArgument, "reason"},
		{"a reason with a control character", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: "a\nb"}, connect.CodeInvalidArgument, "reason"},
		{"a filter the list refuses", &orkstackv1.CancelRunsRequest{Namespace: "default", Reason: "r",
			Filters: []*orkstackv1.FieldFilter{{Field: "nope", Op: orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, Values: []string{"x"}}}}, connect.CodeInvalidArgument, "nope"},
		{"more runs than allowed", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: "r", MaxRuns: 501}, connect.CodeInvalidArgument, api.BulkCancelTooManyCode},
		{"a negative count", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: "r", MaxRuns: -1}, connect.CodeInvalidArgument, api.BulkCancelTooManyCode},
		{"a confirm with no ids", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: "r", Confirm: true, PreviewDigest: "d"}, connect.CodeInvalidArgument, api.BulkCancelPreviewRequiredCode},
		{"a confirm with no digest", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: "r", Confirm: true, RunIds: []string{"a"}}, connect.CodeInvalidArgument, api.BulkCancelPreviewRequiredCode},
		{"a confirm of more ids than allowed", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: "r", Confirm: true,
			RunIds: make([]string, 501), PreviewDigest: "d"}, connect.CodeInvalidArgument, api.BulkCancelTooManyCode},
		{"a confirm whose digest is not its ids'", &orkstackv1.CancelRunsRequest{Namespace: "default", Filters: filter, Reason: "r", Confirm: true,
			RunIds: []string{"a"}, PreviewDigest: "0000"}, connect.CodeFailedPrecondition, api.BulkCancelPreviewMismatchCode},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newBulkFixture(t, api.BulkCancelSettings{})
			f.seed("a", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 1, false)
			_, err := f.client.CancelRuns(context.Background(), connect.NewRequest(tt.req))
			if connect.CodeOf(err) != tt.code || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("CancelRuns = %v (%s), want %s naming %q", err, connect.CodeOf(err), tt.code, tt.want)
			}
			if ids, _ := f.canceled(); len(ids) != 0 {
				t.Fatalf("a refused request cancelled %v", ids)
			}
		})
	}
}

// A preview lists the open runs the filter matches, newest first, lists child
// runs as excluded, never an ended run, and cancels and records nothing. The
// same preview asked again answers the same digest.
func TestCancelRuns_PreviewListsOpenRunsAndCancelsNothing(t *testing.T) {
	f := newBulkFixture(t, api.BulkCancelSettings{})
	f.seed("old", "hello-ork", orkstackv1.Status_STATUS_PENDING, 1, false)
	f.seed("new", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 3, false)
	f.seed("done", "hello-ork", orkstackv1.Status_STATUS_SUCCEEDED, 2, false)
	f.seed("kid", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 4, true)
	f.seed("other", "other-ork", orkstackv1.Status_STATUS_RUNNING, 5, false)

	got := f.preview(t, orkflowIs("hello-ork"), 0)
	would := bulkIDsOf(got.GetResults(), orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_WOULD_CANCEL)
	if want := []string{"new", "old"}; !slices.Equal(would, want) {
		t.Fatalf("would cancel %v, want %v newest first; results %v", would, want, got.GetResults())
	}
	excluded := bulkIDsOf(got.GetResults(), orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_EXCLUDED_CHILD)
	if want := []string{"kid"}; !slices.Equal(excluded, want) {
		t.Fatalf("excluded %v, want %v", excluded, want)
	}
	if got.GetMatched() != 2 || got.GetScanned() != 3 || got.GetTruncated() || got.GetPreviewDigest() == "" {
		t.Fatalf("matched %d scanned %d truncated %v digest %q, want 2, 3, false and a digest",
			got.GetMatched(), got.GetScanned(), got.GetTruncated(), got.GetPreviewDigest())
	}
	if ids, _ := f.canceled(); len(ids) != 0 {
		t.Fatalf("a preview cancelled %v", ids)
	}
	if again := f.preview(t, orkflowIs("hello-ork"), 0); again.GetPreviewDigest() != got.GetPreviewDigest() {
		t.Fatalf("the same preview answered digests %q and %q", got.GetPreviewDigest(), again.GetPreviewDigest())
	}
	if records := f.records(t); len(records) != 0 {
		t.Fatalf("a preview wrote audit records %v", records)
	}
}

// A preview stops at max_runs eligible runs, or at its scan bound, where
// child runs count, and says it stopped; one that read everything does not.
func TestCancelRuns_PreviewSaysWhereItStopped(t *testing.T) {
	tests := []struct {
		name          string
		children      int
		open          int
		max           int32
		wantMatched   int32
		wantScanned   int32
		wantTruncated bool
	}{
		{name: "at max_runs", open: 3, max: 2, wantMatched: 2, wantScanned: 2, wantTruncated: true},
		{name: "exactly max_runs", open: 2, max: 2, wantMatched: 2, wantScanned: 2},
		// The scan bound is 4 × max_runs: four newer children use it all.
		{name: "at the scan bound", children: 4, open: 1, max: 1, wantMatched: 0, wantScanned: 4, wantTruncated: true},
		{name: "children within the scan bound", children: 3, open: 1, max: 1, wantMatched: 1, wantScanned: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newBulkFixture(t, api.BulkCancelSettings{})
			for i := range tt.open {
				f.seed(fmt.Sprintf("open-%d", i), "hello-ork", orkstackv1.Status_STATUS_RUNNING, i, false)
			}
			for i := range tt.children {
				f.seed(fmt.Sprintf("kid-%d", i), "hello-ork", orkstackv1.Status_STATUS_RUNNING, 100+i, true)
			}
			got := f.preview(t, orkflowIs("hello-ork"), tt.max)
			if got.GetMatched() != tt.wantMatched || got.GetScanned() != tt.wantScanned || got.GetTruncated() != tt.wantTruncated {
				t.Fatalf("matched %d scanned %d truncated %v, want %d, %d, %v",
					got.GetMatched(), got.GetScanned(), got.GetTruncated(), tt.wantMatched, tt.wantScanned, tt.wantTruncated)
			}
		})
	}
}

// A confirm acts on exactly the previewed ids: a run that still qualifies is
// asked to cancel with the reason and the caller, an ended one is reported,
// one that no longer matches is skipped, and one whose cancel fails says so.
// A run that appeared after the preview is never touched. Each run asked has
// its own run.cancel record naming the bulk request, and the request has one
// summary record.
func TestCancelRuns_ConfirmActsOnlyOnThePreviewedRuns(t *testing.T) {
	f := newBulkFixture(t, api.BulkCancelSettings{})
	filter := orkflowIs("hello-ork")
	for i, id := range []string{"asked", "ended", "renamed", "failing"} {
		f.seed(id, "hello-ork", orkstackv1.Status_STATUS_RUNNING, i, false)
	}
	preview := f.preview(t, filter, 0)
	if preview.GetMatched() != 4 {
		t.Fatalf("preview matched %d, want 4: %v", preview.GetMatched(), preview.GetResults())
	}
	// What changed between the preview and its confirm.
	f.seed("ended", "hello-ork", orkstackv1.Status_STATUS_CANCELED, 1, false)
	f.seed("renamed", "other-ork", orkstackv1.Status_STATUS_RUNNING, 2, false)
	f.seed("late", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 9, false)
	// The request's own record is written before any run is asked.
	var mu sync.Mutex
	var recordedFirst []bool
	f.starter.mu.Lock()
	f.starter.cancelErrFor = map[string]error{"failing": errors.New("the cluster said no")}
	f.starter.onCancel = func(string) {
		found := slices.ContainsFunc(f.records(t), func(r *orkstackv1.AuditRecord) bool { return r.GetAction() == "run.cancel.bulk" })
		mu.Lock()
		recordedFirst = append(recordedFirst, found)
		mu.Unlock()
	}
	f.starter.mu.Unlock()

	got := f.confirm(t, filter, preview)
	want := map[string]orkstackv1.CancelRunsOutcome{
		"asked":   orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED,
		"ended":   orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_ALREADY_ENDED,
		"renamed": orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_SKIPPED_CHANGED,
		"failing": orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED,
	}
	if outcomes := bulkOutcomesOf(got.GetResults()); !maps.Equal(outcomes, want) {
		t.Fatalf("outcomes %v, want %v", outcomes, want)
	}
	if got.GetRequestId() == "" || got.GetMatched() != 4 {
		t.Fatalf("request id %q matched %d, want an id and 4", got.GetRequestId(), got.GetMatched())
	}
	ids, requests := f.canceled()
	if !slices.Equal(ids, []string{"asked", "failing"}) {
		t.Fatalf("asked to cancel %v, want [asked failing]", ids)
	}
	for _, r := range requests {
		if r.Reason != "incident 42" || r.Principal != "dana@acme" {
			t.Fatalf("cancel request %+v, want the reason and the caller", r)
		}
	}

	mu.Lock()
	if len(recordedFirst) != 2 || slices.Contains(recordedFirst, false) {
		t.Fatalf("run.cancel.bulk written before each cancel: %v, want [true true]", recordedFirst)
	}
	mu.Unlock()
	var perRun []string
	var opened, summary *orkstackv1.AuditRecord
	for _, rec := range f.records(t) {
		switch rec.GetAction() {
		case "run.cancel.bulk":
			opened = rec
		case "run.cancel":
			if !strings.Contains(rec.GetDetail(), "bulk_request_id="+got.GetRequestId()) || rec.GetPrincipal() != "dana@acme" {
				t.Fatalf("run.cancel record %v, want the bulk request id and the caller", rec)
			}
			perRun = append(perRun, rec.GetTarget())
		case "run.cancel.bulk.completed":
			summary = rec
		}
	}
	slices.Sort(perRun)
	if !slices.Equal(perRun, []string{"asked", "failing"}) {
		t.Fatalf("run.cancel records for %v, want [asked failing]", perRun)
	}
	if opened == nil || !strings.Contains(opened.GetDetail(), got.GetRequestId()) || !strings.Contains(opened.GetDetail(), "runs=4") ||
		!strings.Contains(opened.GetDetail(), "orkflow_name=hello-ork") || opened.GetPrincipal() != "dana@acme" {
		t.Fatalf("run.cancel.bulk record %v, want the request id, the filter, the count and the caller", opened)
	}
	if summary == nil || !strings.Contains(summary.GetDetail(), got.GetRequestId()) ||
		!strings.Contains(summary.GetDetail(), preview.GetPreviewDigest()) || !strings.Contains(summary.GetDetail(), "failed=1") {
		t.Fatalf("summary record %v, want the request id, the digest and the counts", summary)
	}
	f.counter.mu.Lock()
	counted := slices.Clone(f.counter.outcomes)
	f.counter.mu.Unlock()
	slices.Sort(counted)
	if wantCounts := []string{"already_ended", "cancel_requested", "failed", "skipped_changed"}; !slices.Equal(counted, wantCounts) {
		t.Fatalf("counted %v, want %v", counted, wantCounts)
	}
}

// A confirm whose time is spent before it reaches a run reports that run not
// reached and asks nothing of it.
func TestCancelRuns_ConfirmPastItsTimeReachesNothing(t *testing.T) {
	f := newBulkFixture(t, api.BulkCancelSettings{Timeout: time.Nanosecond})
	f.seed("a", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 1, false)
	f.seed("b", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 2, false)
	got := f.confirm(t, orkflowIs("hello-ork"), f.preview(t, orkflowIs("hello-ork"), 0))
	if len(got.GetResults()) != 2 {
		t.Fatalf("results %v, want one per id", got.GetResults())
	}
	for _, r := range got.GetResults() {
		if r.GetOutcome() != orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_NOT_REACHED || !strings.Contains(r.GetMessage(), "bulk_cancel_timeout") {
			t.Fatalf("result %v, want not_reached", r)
		}
	}
	if ids, _ := f.canceled(); len(ids) != 0 {
		t.Fatalf("asked to cancel %v past the bound", ids)
	}
}

// The digest binds the namespace, the filters and the ids: a confirm with any
// of them changed is refused, and so is one with an id more or less.
func TestCancelRuns_TheDigestBindsWhatWasPreviewed(t *testing.T) {
	f := newBulkFixture(t, api.BulkCancelSettings{})
	f.seed("a", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 1, false)
	f.seed("b", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 2, false)
	preview := f.preview(t, orkflowIs("hello-ork"), 0)
	tests := []struct {
		name    string
		filters []*orkstackv1.FieldFilter
		ids     []string
	}{
		{"an id less", orkflowIs("hello-ork"), []string{"a"}},
		{"an id more", orkflowIs("hello-ork"), []string{"a", "b", "c"}},
		{"an id twice", orkflowIs("hello-ork"), []string{"a", "b", "b"}},
		{"another filter", orkflowIs("other-ork"), []string{"a", "b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.client.CancelRuns(context.Background(), connect.NewRequest(&orkstackv1.CancelRunsRequest{
				Namespace: "default", Filters: tt.filters, Reason: "r", Confirm: true, RunIds: tt.ids, PreviewDigest: preview.GetPreviewDigest(),
			}))
			if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), api.BulkCancelPreviewMismatchCode) {
				t.Fatalf("CancelRuns = %v, want %s", err, api.BulkCancelPreviewMismatchCode)
			}
		})
	}
	// The ids in another order are the same preview.
	_, err := f.client.CancelRuns(context.Background(), connect.NewRequest(&orkstackv1.CancelRunsRequest{
		Namespace: "default", Filters: orkflowIs("hello-ork"), Reason: "r", Confirm: true, RunIds: []string{"b", "a"}, PreviewDigest: preview.GetPreviewDigest(),
	}))
	must.OKf(t, err, "confirm with the ids reordered")
}

// A listing whose time ends before it read anything is an error, never
// "nothing matches": a slow index must not read as an empty namespace.
func TestCancelRuns_AListThatReadNothingInTimeIsAnError(t *testing.T) {
	f := newBulkFixture(t, api.BulkCancelSettings{ListTimeout: time.Nanosecond})
	f.seed("a", "hello-ork", orkstackv1.Status_STATUS_RUNNING, 1, false)
	_, err := f.client.CancelRuns(context.Background(), connect.NewRequest(&orkstackv1.CancelRunsRequest{
		Namespace: "default", Filters: orkflowIs("hello-ork"), Reason: "r",
	}))
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "bulk_cancel_list_timeout") {
		t.Fatalf("CancelRuns = %v, want Unavailable naming the list timeout", err)
	}
}

// With many workers and every outcome in one confirm, each run gets exactly
// its own outcome (run under -race by the race gate).
func TestCancelRuns_ParallelOutcomes(t *testing.T) {
	f := newBulkFixture(t, api.BulkCancelSettings{Parallel: 8})
	failing := map[string]error{}
	for i := range 40 {
		id := fmt.Sprintf("r-%02d", i)
		f.seed(id, "hello-ork", orkstackv1.Status_STATUS_RUNNING, i, false)
		if i%4 == 0 {
			failing[id] = errors.New("no")
		}
	}
	preview := f.preview(t, orkflowIs("hello-ork"), 0)
	for i := range 40 {
		if i%4 == 1 {
			f.seed(fmt.Sprintf("r-%02d", i), "hello-ork", orkstackv1.Status_STATUS_SUCCEEDED, i, false)
		}
	}
	f.starter.mu.Lock()
	f.starter.cancelErrFor = failing
	f.starter.mu.Unlock()
	got := bulkOutcomesOf(f.confirm(t, orkflowIs("hello-ork"), preview).GetResults())
	for i := range 40 {
		id := fmt.Sprintf("r-%02d", i)
		want := orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED
		switch i % 4 {
		case 0:
			want = orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED
		case 1:
			want = orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_ALREADY_ENDED
		}
		if got[id] != want {
			t.Fatalf("%s: %s, want %s", id, got[id], want)
		}
	}
}
