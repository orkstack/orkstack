package api_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// fakeAuditCounter records every CountAudit call.
type fakeAuditCounter struct {
	mu    sync.Mutex
	calls []string // "action/outcome"
}

func (c *fakeAuditCounter) CountAudit(_ context.Context, action, outcome string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, action+"/"+outcome)
}

func (c *fakeAuditCounter) seen() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}

// failingAuditStore refuses every write and every read.
type failingAuditStore struct{ err error }

func (f failingAuditStore) PutAuditRecord(context.Context, *orkstackv1.AuditRecord) error {
	return f.err
}

func (f failingAuditStore) ListAuditRecords(context.Context, artifacts.AuditQuery) (artifacts.AuditPage, error) {
	return artifacts.AuditPage{}, f.err
}

// lockedBuffer is a goroutine-safe log sink.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type auditFixture struct {
	runs    *engine.RunStore
	svc     *api.Service
	store   *artifacts.MemoryAuditStore
	counter *fakeAuditCounter
	logs    *lockedBuffer
	server  *httptest.Server
	now     time.Time
}

type auditOptions struct {
	store artifacts.AuditStore // nil = a fresh memory store
	none  bool                 // wire no audit store at all
	// forceCancels answers ForceCancelRun, of a run in runs; nil wires none.
	forceCancels api.ForceCanceler
	fleet        engine.OrkerFleet // the Orker inventory seam; nil wires none
	// releases is the release routing seam; nil wires none.
	releases engine.ReleaseCluster
	// claimHeads is the claim protocol store; nil uses the Service default.
	claimHeads *artifacts.ClaimHeadStore
	// imagePolicies is the image policy store; nil wires none.
	imagePolicies artifacts.ImagePolicyStore
	// reader, starter and artifactStore wire the run record, the run starter
	// and the artifact store; nil keeps the defaults (no reader, a fresh
	// fakeStarter, no store).
	reader        api.RunReader
	starter       api.RunStarter
	artifactStore artifacts.Store
	// memos is the cache memo store; nil wires none.
	memos artifacts.MemoStore
}

func newAuditFixture(t *testing.T, opts auditOptions) *auditFixture {
	t.Helper()
	f := &auditFixture{
		counter: &fakeAuditCounter{},
		logs:    &lockedBuffer{},
		now:     time.Date(2026, 3, 14, 11, 2, 44, 0, time.UTC),
	}
	var store artifacts.AuditStore
	switch {
	case opts.none:
	case opts.store != nil:
		store = opts.store
	default:
		f.store = artifacts.NewMemoryAuditStore()
		store = f.store
	}
	counter := 0
	f.runs = engine.NewRunStore()
	var starter api.RunStarter = &fakeStarter{}
	if opts.starter != nil {
		starter = opts.starter
	}
	f.svc = api.NewService(api.Config{
		Orkflows:      engine.NewMemoryOrkflowStore(),
		Namespaces:    newFakeRegistry(),
		Runs:          f.runs,
		ForceCancels:  opts.forceCancels,
		Bus:           engine.NewEventBus(),
		Starter:       starter,
		Reader:        opts.reader,
		ArtifactStore: opts.artifactStore,
		AuditStore:    store,
		AuditCounter:  f.counter,
		Fleet:         opts.fleet,
		Releases:      opts.releases,
		ClaimHeads:    opts.claimHeads,
		ImagePolicies: opts.imagePolicies,
		Memos:         opts.memos,
		Logger:        slog.New(slog.NewTextHandler(f.logs, nil)),
		Now:           func() time.Time { return f.now },
		NewRunID: func() string {
			counter++
			return fmt.Sprintf("run-%03d", counter)
		},
	})
	f.server = httptest.NewServer(api.NewMux(f.svc, api.MuxOptions{}))
	t.Cleanup(f.server.Close)
	return f
}

// withPrincipal returns a request carrying the Ork-Principal header.
func withPrincipal[T any](msg *T, principal string) *connect.Request[T] {
	req := connect.NewRequest(msg)
	if principal != "" {
		req.Header().Set(api.AuditPrincipalHeader, principal)
	}
	return req
}

func (f *auditFixture) namespaces() orkstackv1connect.NamespaceServiceClient {
	return orkstackv1connect.NewNamespaceServiceClient(f.server.Client(), f.server.URL)
}

func (f *auditFixture) orkflows() orkstackv1connect.OrkflowServiceClient {
	return orkstackv1connect.NewOrkflowServiceClient(f.server.Client(), f.server.URL)
}

// records returns every stored record, newest first, straight from the store.
func (f *auditFixture) records(t *testing.T) []*orkstackv1.AuditRecord {
	t.Helper()
	page, err := f.store.ListAuditRecords(context.Background(), artifacts.AuditQuery{
		Since: f.now.Add(-time.Hour), Until: f.now.Add(time.Hour), Limit: 1000,
	})
	must.OKf(t, err, "list audit records")
	return page.Records
}

func TestAuditInterceptor_RecordsSuccessfulWrite(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	created, err := f.svc.CreateNamespace(ctx, connect.NewRequest(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "payments"},
	}))
	must.OKf(t, err, "CreateNamespace (direct, unaudited)")
	_, err = f.namespaces().UpdateNamespace(ctx, withPrincipal(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{
			Name: "payments", Description: "card rails", Labels: map[string]string{"team": "payments"},
			Etag: created.Msg.GetNamespace().GetEtag(),
		},
	}, "dsantos"))
	must.OKf(t, err, "UpdateNamespace")
	records := f.records(t)
	if len(records) != 1 {
		t.Fatalf("records = %d, want exactly one", len(records))
	}
	rec := records[0]
	if rec.GetAction() != "namespace.update" || rec.GetNamespace() != "payments" || rec.GetTarget() != "payments" ||
		!rec.GetSucceeded() || rec.GetErrorCode() != "" ||
		rec.GetProcedure() != orkstackv1connect.NamespaceServiceUpdateNamespaceProcedure ||
		rec.GetPrincipal() != "dsantos" || rec.GetSourceAddress() == "" ||
		rec.GetSchemaVersion() != artifacts.AuditSchemaVersion || !rec.GetAt().AsTime().Equal(f.now) {
		t.Fatalf("record = %v, want a successful namespace.update of payments by dsantos", rec)
	}
	if !strings.Contains(rec.GetDetail(), "labels={team=payments}") || !strings.Contains(rec.GetDetail(), "default_pool=main") {
		t.Errorf("detail = %q, want the requested spec summary", rec.GetDetail())
	}
	if got := f.counter.seen(); len(got) != 1 || got[0] != "namespace.update/written" {
		t.Errorf("counter = %v, want [namespace.update/written]", got)
	}
}

func TestAuditInterceptor_RecordsRefusedWrite(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	_, direct := f.svc.DeleteNamespace(ctx, connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "default"}))
	_, err := f.namespaces().DeleteNamespace(ctx, connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "default"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("DeleteNamespace(default) = %v, want FailedPrecondition", err)
	}
	var viaWire, viaHandler *connect.Error
	if !errors.As(err, &viaWire) || !errors.As(direct, &viaHandler) || viaWire.Message() != viaHandler.Message() {
		t.Errorf("error through the interceptor %v differs from the handler's %v", err, direct)
	}
	records := f.records(t)
	if len(records) != 1 {
		t.Fatalf("records = %d, want one refusal", len(records))
	}
	rec := records[0]
	if rec.GetSucceeded() || rec.GetErrorCode() != "failed_precondition" || rec.GetAction() != "namespace.delete" ||
		rec.GetNamespace() != "default" || rec.GetTarget() != "default" {
		t.Fatalf("record = %v, want a refused namespace.delete of default", rec)
	}
}

func TestAuditInterceptor_ReadsAreNeverRecorded(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	client := f.server.Client()
	_, _ = f.namespaces().GetNamespace(ctx, connect.NewRequest(&orkstackv1.GetNamespaceRequest{Name: "default"}))
	_, _ = orkstackv1connect.NewRunServiceClient(client, f.server.URL).ListRuns(ctx,
		connect.NewRequest(&orkstackv1.ListRunsRequest{}))
	_, _ = f.orkflows().ValidateOrkflow(ctx, connect.NewRequest(&orkstackv1.ValidateOrkflowRequest{Yaml: helloYAML(t)}))
	_, _ = orkstackv1connect.NewStatsServiceClient(client, f.server.URL).GetStats(ctx,
		connect.NewRequest(&orkstackv1.GetStatsRequest{}))
	_, _ = orkstackv1connect.NewAuditServiceClient(client, f.server.URL).ListAuditRecords(ctx,
		connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{}))
	if records := f.records(t); len(records) != 0 {
		t.Fatalf("reads produced %d audit records: %v", len(records), records)
	}
	if got := f.counter.seen(); len(got) != 0 {
		t.Errorf("counter saw %v after reads only", got)
	}
}

func TestAuditInterceptor_SubmitRunIsNotRecorded(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	if _, err := f.orkflows().ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}
	if _, err := orkstackv1connect.NewRunServiceClient(f.server.Client(), f.server.URL).SubmitRun(ctx,
		connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork"})); err != nil {
		t.Fatalf("SubmitRun: %v", err)
	}
	for _, rec := range f.records(t) {
		if rec.GetProcedure() == orkstackv1connect.RunServiceSubmitRunProcedure {
			t.Fatalf("SubmitRun was recorded: %v", rec)
		}
	}
	if n := len(f.records(t)); n != 1 {
		t.Errorf("records = %d, want only the apply", n)
	}
}

func TestAuditInterceptor_NeverRecordsSecrets(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	const requestSecret = "whsec-request-7f3a9c1d2e4b"
	hook, err := orkstackv1connect.NewWebhookServiceClient(f.server.Client(), f.server.URL).RegisterWebhook(ctx,
		connect.NewRequest(&orkstackv1.RegisterWebhookRequest{
			Url:    "https://hooks.example.test/ork",
			Events: []orkstackv1.EventType{orkstackv1.EventType_EVENT_TYPE_RUN_FAILED},
			Secret: requestSecret,
		}))
	must.OKf(t, err, "RegisterWebhook")
	if _, err := f.orkflows().ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}
	trigger, err := orkstackv1connect.NewTriggerServiceClient(f.server.Client(), f.server.URL).CreateTrigger(ctx,
		connect.NewRequest(&orkstackv1.CreateTriggerRequest{OrkflowName: "hello_ork"}))
	must.OKf(t, err, "CreateTrigger")
	secrets := []string{requestSecret, hook.Msg.GetSecret(), trigger.Msg.GetSecret()}
	for key, document := range f.store.Documents() {
		for _, secret := range secrets {
			if secret != "" && bytes.Contains(document, []byte(secret)) {
				t.Errorf("audit record %s contains a secret:\n%s", key, document)
			}
		}
	}
	var sawTrigger, sawWebhook bool
	for _, rec := range f.records(t) {
		switch rec.GetAction() {
		case "trigger.create":
			sawTrigger = true
			if rec.GetDetail() != "hello_ork@current" || rec.GetTarget() != trigger.Msg.GetTrigger().GetId() ||
				rec.GetNamespace() != "default" {
				t.Errorf("trigger record = %v, want detail hello_ork@current on the created id", rec)
			}
		case "webhook.register":
			sawWebhook = true
			if rec.GetNamespace() != "" || rec.GetTarget() != hook.Msg.GetWebhook().GetId() ||
				rec.GetDetail() != "url=https://hooks.example.test/ork events=[RUN_FAILED]" {
				t.Errorf("webhook record = %v, want a deployment-wide registration", rec)
			}
		}
	}
	if !sawTrigger || !sawWebhook {
		t.Fatalf("records = %v, want a trigger.create and a webhook.register", f.records(t))
	}
}

func TestAuditInterceptor_ApplyDetailDistinguishesNoOp(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	for range 2 {
		if _, err := f.orkflows().ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
			t.Fatalf("ApplyOrkflow: %v", err)
		}
	}
	records := f.records(t)
	if len(records) != 2 {
		t.Fatalf("records = %d, want 2", len(records))
	}
	// Both share one instant (a fixed clock), so order by detail rather than time.
	details := map[string]bool{}
	for _, rec := range records {
		details[rec.GetDetail()] = true
		if rec.GetTarget() != "hello_ork@0.2.0" || rec.GetNamespace() != "default" {
			t.Errorf("apply record = %v, want target hello_ork@0.2.0 in default", rec)
		}
	}
	if !details["no-op: version already stored"] {
		t.Errorf("details = %v, want the re-apply recorded as a no-op", details)
	}
	var created bool
	for detail := range details {
		created = created || strings.HasPrefix(detail, "created digest=sha256:")
	}
	if !created {
		t.Errorf("details = %v, want the first apply recorded as created with its digest", details)
	}

	// A refused apply names no target: the document never compiled.
	_, err := f.orkflows().ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: "not: [valid", Namespace: ""}))
	if err == nil {
		t.Fatal("ApplyOrkflow of garbage succeeded")
	}
	for _, rec := range f.records(t) {
		if !rec.GetSucceeded() && (rec.GetTarget() != "-" || rec.GetNamespace() != "default" || rec.GetErrorCode() == "") {
			t.Errorf("refused apply record = %v, want target - in default with an error code", rec)
		}
	}
}

func TestAuditInterceptor_PrincipalVerbatimAndUnattributed(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	const principal = "Dan Santos (ops@corp.example)"
	if _, err := f.namespaces().CreateNamespace(ctx, withPrincipal(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "attributed"},
	}, principal)); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if _, err := f.namespaces().CreateNamespace(ctx, connect.NewRequest(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "anonymous"},
	})); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	byTarget := map[string]*orkstackv1.AuditRecord{}
	for _, rec := range f.records(t) {
		byTarget[rec.GetTarget()] = rec
	}
	if got := byTarget["attributed"].GetPrincipal(); got != principal {
		t.Errorf("principal = %q, want %q verbatim", got, principal)
	}
	if got := byTarget["anonymous"].GetPrincipal(); got != "" {
		t.Errorf("principal = %q with no header, want empty", got)
	}
	if !strings.HasPrefix(byTarget["attributed"].GetDetail(), "created ") {
		t.Errorf("detail = %q, want it to start with created", byTarget["attributed"].GetDetail())
	}
}

func TestAuditInterceptor_StoreFailureIsNotFatal(t *testing.T) {
	broken := newAuditFixture(t, auditOptions{store: failingAuditStore{err: errors.New("bucket is on fire")}})
	working := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	req := func() *connect.Request[orkstackv1.CreateNamespaceRequest] {
		return connect.NewRequest(&orkstackv1.CreateNamespaceRequest{Namespace: &orkstackv1.Namespace{Name: "incident"}})
	}
	brokenResp, brokenErr := broken.namespaces().CreateNamespace(ctx, req())
	workingResp, workingErr := working.namespaces().CreateNamespace(ctx, req())
	if brokenErr != nil || workingErr != nil {
		t.Fatalf("CreateNamespace = %v / %v, want both to succeed", brokenErr, workingErr)
	}
	if brokenResp.Msg.GetCreated() != workingResp.Msg.GetCreated() ||
		brokenResp.Msg.GetNamespace().GetName() != workingResp.Msg.GetNamespace().GetName() {
		t.Errorf("responses differ: %v vs %v", brokenResp.Msg, workingResp.Msg)
	}
	if got := broken.counter.seen(); len(got) != 1 || got[0] != "namespace.create/dropped" {
		t.Errorf("broken counter = %v, want [namespace.create/dropped]", got)
	}
	if got := working.counter.seen(); len(got) != 1 || got[0] != "namespace.create/written" {
		t.Errorf("working counter = %v, want [namespace.create/written]", got)
	}
	logs := broken.logs.String()
	if strings.Count(logs, "audit record dropped") != 1 || !strings.Contains(logs, "level=WARN") ||
		!strings.Contains(logs, "bucket is on fire") || !strings.Contains(logs, "action=namespace.create") {
		t.Errorf("engine log = %q, want one warn line naming the action and the error", logs)
	}
}

func TestLegacyWebhookAdapter_RecordsAudit(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	const secret = "legacy-secret-5a6b7c8d"
	body := `{"url":"https://hooks.example.test/legacy","events":["run_succeeded"],"secret":"` + secret + `"}`
	post, err := http.NewRequest(http.MethodPost, f.server.URL+api.WebhookCollectionPath, strings.NewReader(body))
	must.OK(t, err)
	post.Header.Set("Content-Type", "application/json")
	post.Header.Set(api.AuditPrincipalHeader, "legacy-operator")
	resp, err := f.server.Client().Do(post)
	must.OKf(t, err, "POST")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST status = %d, want 201", resp.StatusCode)
	}
	hooks, err := f.svc.Webhooks().ListContext(context.Background())
	if err != nil || len(hooks) != 1 {
		t.Fatalf("webhooks = %v, %v; want one", hooks, err)
	}
	id := hooks[0].ID

	del, _ := http.NewRequest(http.MethodDelete, f.server.URL+"/v1/webhooks/"+id, nil)
	resp, err = f.server.Client().Do(del)
	must.OKf(t, err, "DELETE")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE status = %d, want 204", resp.StatusCode)
	}
	// A second delete is refused, and recorded as a refusal.
	del2, _ := http.NewRequest(http.MethodDelete, f.server.URL+"/v1/webhooks/"+id, nil)
	resp, err = f.server.Client().Do(del2)
	must.OKf(t, err, "DELETE again")
	_ = resp.Body.Close()

	byProcedure := map[string][]*orkstackv1.AuditRecord{}
	for _, rec := range f.records(t) {
		byProcedure[rec.GetProcedure()] = append(byProcedure[rec.GetProcedure()], rec)
	}
	register := byProcedure["POST /v1/webhooks"]
	if len(register) != 1 || register[0].GetAction() != "webhook.register" || register[0].GetTarget() != id ||
		register[0].GetPrincipal() != "legacy-operator" || !register[0].GetSucceeded() ||
		register[0].GetSourceAddress() == "" || register[0].GetDetail() != "url=https://hooks.example.test/legacy events=[RUN_SUCCEEDED]" {
		t.Errorf("register records = %v, want one attributed webhook.register of %s", register, id)
	}
	deletes := byProcedure["DELETE /v1/webhooks/{id}"]
	if len(deletes) != 2 {
		t.Fatalf("delete records = %v, want two", deletes)
	}
	var ok, refused int
	for _, rec := range deletes {
		if rec.GetAction() != "webhook.delete" || rec.GetTarget() != id {
			t.Errorf("delete record = %v", rec)
		}
		if rec.GetSucceeded() {
			ok++
		} else if rec.GetErrorCode() == "not_found" {
			refused++
		}
	}
	if ok != 1 || refused != 1 {
		t.Errorf("deletes = %d ok / %d refused not_found, want 1/1", ok, refused)
	}
	for key, document := range f.store.Documents() {
		if bytes.Contains(document, []byte(secret)) {
			t.Errorf("audit record %s contains the legacy webhook secret", key)
		}
	}
}

func (f *auditFixture) audit() orkstackv1connect.AuditServiceClient {
	return orkstackv1connect.NewAuditServiceClient(f.server.Client(), f.server.URL)
}

func TestListAuditRecords_WindowDefaultsAndValidation(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	resp, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{}))
	must.OKf(t, err, "ListAuditRecords")
	if !resp.Msg.GetUntil().AsTime().Equal(f.now) || !resp.Msg.GetSince().AsTime().Equal(f.now.Add(-7*24*time.Hour)) {
		t.Errorf("window = [%s, %s), want [now-7d, now)", resp.Msg.GetSince().AsTime(), resp.Msg.GetUntil().AsTime())
	}
	_, err = f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{PageSize: 201}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("page_size 201 = %v, want InvalidArgument", err)
	}
	_, err = f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{PageSize: -1}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("page_size -1 = %v, want InvalidArgument", err)
	}
}

func TestListAuditRecords_WindowFromAtBounds(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	list := func(texts ...string) (*orkstackv1.ListAuditRecordsResponse, error) {
		resp, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
			Filters: filters(t, texts...),
		}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}
	window := func(resp *orkstackv1.ListAuditRecordsResponse) string {
		return resp.GetSince().AsTime().Format(time.RFC3339) + " " + resp.GetUntil().AsTime().Format(time.RFC3339)
	}
	for _, tc := range []struct {
		filters []string
		want    string
	}{
		// The end alone: the start is seven days before it.
		{[]string{"at<2026-03-10T00:00:00Z"}, "2026-03-03T00:00:00Z 2026-03-10T00:00:00Z"},
		// The start alone: the end is now.
		{[]string{"at>=2026-03-14T00:00:00Z"}, "2026-03-14T00:00:00Z 2026-03-14T11:02:44Z"},
		// Both, as given; several bounds collapse to the tightest.
		{[]string{"at>=2026-03-01T00:00:00Z", "at>=2026-03-02T00:00:00Z", "at<2026-03-05T00:00:00+01:00"},
			"2026-03-02T00:00:00Z 2026-03-04T23:00:00Z"},
	} {
		resp, err := list(tc.filters...)
		must.OKf(t, err, "%q", tc.filters)
		if got := window(resp); got != tc.want {
			t.Errorf("%q: window %s, want %s", tc.filters, got, tc.want)
		}
	}
	// An inverted interval is refused by the filter rules, naming both bounds.
	_, err := list("at>=2026-03-14T00:00:00Z", "at<2026-03-13T00:00:00Z")
	want := "at >= 2026-03-14T00:00:00Z and < 2026-03-13T00:00:00Z select no instant"
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), want) {
		t.Errorf("inverted window = %v, want InvalidArgument %q", err, want)
	}
	// A start after now leaves the resolved window empty: refused, never an
	// empty page that looks like a quiet week.
	_, err = list("at>=2026-03-15T00:00:00Z")
	want = "at >= 2026-03-15T00:00:00Z and < 2026-03-14T11:02:44Z select no instant"
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), want) {
		t.Errorf("start after now = %v, want InvalidArgument %q", err, want)
	}
	// A time without a zone is not an instant.
	_, err = list("at>=2026-03-14")
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "is not an RFC 3339 instant with a zone") {
		t.Errorf("bare date = %v, want InvalidArgument (RFC 3339 with a zone)", err)
	}
}

// seed writes records directly into the fixture's store, one second apart,
// newest last.
func (f *auditFixture) seed(t *testing.T, specs ...[2]string) []*orkstackv1.AuditRecord {
	t.Helper()
	var out []*orkstackv1.AuditRecord
	for i, spec := range specs {
		at := f.now.Add(-time.Duration(len(specs)-i) * time.Second)
		rec := &orkstackv1.AuditRecord{
			SchemaVersion: artifacts.AuditSchemaVersion,
			Id:            artifacts.NewAuditID(at),
			At:            timestamppb.New(at),
			Namespace:     spec[0],
			Action:        spec[1],
			Succeeded:     true,
		}
		must.OKf(t, f.store.PutAuditRecord(context.Background(), rec), "seed")
		out = append(out, rec)
	}
	return out
}

func TestListAuditRecords_CursorBindsFilters(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	seeded := f.seed(t, [2]string{"a", "namespace.update"}, [2]string{"a", "namespace.update"}, [2]string{"a", "namespace.update"})
	first, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "action^namespace."), PageSize: 1,
	}))
	if err != nil || len(first.Msg.GetRecords()) != 1 || first.Msg.GetNextPageToken() == "" {
		t.Fatalf("first page = %v, %v; want one record and a token", first, err)
	}
	_, err = f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "action^orkflow."), PageSize: 1, PageToken: first.Msg.GetNextPageToken(),
	}))
	const changed = "page_token was issued for other filters; drop it and list from the first page"
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), changed) {
		t.Errorf("token replayed with another action filter = %v, want InvalidArgument %q", err, changed)
	}
	// The same filters continue — and the page size may change between pages.
	// The clock moves between pages: the token, not "now", fixes the window.
	f.now = f.now.Add(time.Hour)
	second, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "action^namespace."), PageSize: 5, PageToken: first.Msg.GetNextPageToken(),
	}))
	must.OKf(t, err, "second page")
	got := []string{first.Msg.GetRecords()[0].GetId()}
	for _, rec := range second.Msg.GetRecords() {
		got = append(got, rec.GetId())
	}
	want := []string{seeded[2].GetId(), seeded[1].GetId(), seeded[0].GetId()}
	if strings.Join(got, ",") != strings.Join(want, ",") || second.Msg.GetNextPageToken() != "" {
		t.Errorf("walk = %v (next %q), want %v and an exhausted window", got, second.Msg.GetNextPageToken(), want)
	}
	if !second.Msg.GetUntil().AsTime().Equal(first.Msg.GetUntil().AsTime()) {
		t.Errorf("second page window ends %s, want the first page's %s", second.Msg.GetUntil().AsTime(), first.Msg.GetUntil().AsTime())
	}
	if _, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		PageToken: "v2:not-base64!",
	})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("garbage token = %v, want InvalidArgument", err)
	}
}

func TestListAuditRecords_V1TokenIsRefusedAndV2RoundTrips(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	f.seed(t, [2]string{"a", "namespace.update"}, [2]string{"a", "namespace.update"})
	first, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "namespace=a"), PageSize: 1,
	}))
	must.OKf(t, err, "first page")
	token := first.Msg.GetNextPageToken()
	body, ok := strings.CutPrefix(token, "v2:")
	if !ok {
		t.Fatalf("token %q does not start v2:", token)
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	must.OKf(t, err, "token body")
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("token JSON: %v", err)
	}
	keys := make([]string, 0, len(decoded))
	for key := range decoded {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if strings.Join(keys, ",") != "before_key,filters,window_since,window_until" {
		t.Errorf("token keys = %v, want exactly before_key, filters, window_since, window_until", keys)
	}
	if _, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "namespace=a"), PageSize: 1, PageToken: token,
	})); err != nil {
		t.Errorf("v2 token did not continue its listing: %v", err)
	}
	// The same body under the old prefix is an old token: refused, never read.
	_, err = f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "namespace=a"), PageSize: 1, PageToken: "v1:" + body,
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), "invalid page_token") {
		t.Errorf("v1 token = %v, want InvalidArgument invalid page_token", err)
	}
}

func TestListAuditRecords_EmptyNamespaceSelectsDeploymentWideRecords(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	f.seed(t, [2]string{"", "retention.update"}, [2]string{"default", "namespace.update"}, [2]string{"payments", "orkflow.promote"})
	for _, tc := range []struct {
		filters []string
		want    []string // namespaces, newest first
	}{
		{nil, []string{"payments", "default", ""}},
		{[]string{"namespace="}, []string{""}},
		{[]string{"namespace!="}, []string{"payments", "default"}},
		{[]string{"namespace=default"}, []string{"default"}},
		{[]string{"namespace=payments"}, []string{"payments"}},
		{[]string{"namespace=missing"}, nil},
	} {
		resp, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
			Filters: filters(t, tc.filters...),
		}))
		must.OKf(t, err, "ListAuditRecords(%q)", tc.filters)
		var got []string
		for _, rec := range resp.Msg.GetRecords() {
			got = append(got, rec.GetNamespace())
		}
		if fmt.Sprintf("%q", got) != fmt.Sprintf("%q", tc.want) {
			t.Errorf("filters %q: namespaces %q, want %q", tc.filters, got, tc.want)
		}
	}
	// A namespace filter is held to the name rule.
	_, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "namespace=Payments"),
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), `namespace "Payments" is not a name`) {
		t.Errorf("namespace=Payments = %v, want InvalidArgument (not a name)", err)
	}
}

func TestListAuditRecords_ActionPrefixPrincipalTargetSucceeded(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	at := func(i int) time.Time { return f.now.Add(-time.Duration(10-i) * time.Second) }
	put := func(i int, namespace, action, principal, target string, succeeded bool, code string) *orkstackv1.AuditRecord {
		rec := &orkstackv1.AuditRecord{
			SchemaVersion: artifacts.AuditSchemaVersion, Id: artifacts.NewAuditID(at(i)), At: timestamppb.New(at(i)),
			Namespace: namespace, Action: action, Principal: principal, Target: target, Succeeded: succeeded, ErrorCode: code,
		}
		must.OKf(t, f.store.PutAuditRecord(ctx, rec), "seed")
		return rec
	}
	update := put(1, "payments", "namespace.update", "dsantos", "payments", true, "")
	promote := put(2, "payments", "orkflow.promote", "svc-ci", "deploy@3", false, "failed_precondition")
	retention := put(3, "", "retention.update", "dsantos", "deployment", true, "")
	for _, tc := range []struct {
		filters []string
		want    []*orkstackv1.AuditRecord // newest first
	}{
		{[]string{"action^namespace."}, []*orkstackv1.AuditRecord{update}},
		{[]string{"action^orkflow.promote"}, []*orkstackv1.AuditRecord{promote}},
		{[]string{"action~.update"}, []*orkstackv1.AuditRecord{retention, update}},
		{[]string{"principal=dsantos"}, []*orkstackv1.AuditRecord{retention, update}},
		{[]string{"principal=dsan"}, nil}, // equals is never a prefix
		{[]string{"principal^dsan"}, []*orkstackv1.AuditRecord{retention, update}},
		{[]string{"principal="}, nil}, // unattributed records are selectable; there are none here
		{[]string{"target=deploy@3"}, []*orkstackv1.AuditRecord{promote}},
		{[]string{"succeeded=false"}, []*orkstackv1.AuditRecord{promote}},
		{[]string{"succeeded=true", "principal!=dsantos"}, nil},
		{[]string{"error_code=failed_precondition,not_found"}, []*orkstackv1.AuditRecord{promote}},
	} {
		resp, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
			Filters: filters(t, tc.filters...),
		}))
		must.OKf(t, err, "ListAuditRecords(%q)", tc.filters)
		var got, want []string
		for _, rec := range resp.Msg.GetRecords() {
			got = append(got, rec.GetId())
		}
		for _, rec := range tc.want {
			want = append(want, rec.GetId())
		}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("filters %q listed %v, want %v", tc.filters, got, want)
		}
	}
	// A bool is true or false, exactly.
	_, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "succeeded=yes"),
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), `succeeded is true or false, not "yes"`) {
		t.Errorf("succeeded=yes = %v, want InvalidArgument", err)
	}
}

func TestListAuditRecords_DecisionAndPrincipalVerified(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	at := func(i int) time.Time { return f.now.Add(-time.Duration(10-i) * time.Second) }
	put := func(i int, decision string, verified bool) *orkstackv1.AuditRecord {
		rec := &orkstackv1.AuditRecord{
			SchemaVersion: artifacts.AuditSchemaVersion, Id: artifacts.NewAuditID(at(i)), At: timestamppb.New(at(i)),
			Action: "namespace.update", Principal: "p", Succeeded: decision != api.DecisionDenied,
			Decision: decision, PrincipalVerified: verified,
		}
		must.OKf(t, f.store.PutAuditRecord(ctx, rec), "seed")
		return rec
	}
	asserted := put(1, "", false) // access control off: no decision, an asserted principal
	allowed := put(2, api.DecisionAllowed, true)
	denied := put(3, api.DecisionDenied, true)
	wouldDeny := put(4, api.DecisionWouldDeny, false)
	for _, tc := range []struct {
		filters []string
		want    []*orkstackv1.AuditRecord // newest first
	}{
		{[]string{"decision=denied"}, []*orkstackv1.AuditRecord{denied}},
		{[]string{"decision=denied,would-deny"}, []*orkstackv1.AuditRecord{wouldDeny, denied}},
		{[]string{"decision!=allowed"}, []*orkstackv1.AuditRecord{wouldDeny, denied, asserted}},
		{[]string{"decision="}, []*orkstackv1.AuditRecord{asserted}}, // not decided is selectable
		{[]string{"principal_verified=false"}, []*orkstackv1.AuditRecord{wouldDeny, asserted}},
		{[]string{"principal_verified=true", "decision=allowed"}, []*orkstackv1.AuditRecord{allowed}},
	} {
		resp, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
			Filters: filters(t, tc.filters...),
		}))
		must.OKf(t, err, "ListAuditRecords(%q)", tc.filters)
		var got, want []string
		for _, rec := range resp.Msg.GetRecords() {
			got = append(got, rec.GetId())
		}
		for _, rec := range tc.want {
			want = append(want, rec.GetId())
		}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("filters %q listed %v, want %v", tc.filters, got, want)
		}
	}
	// decision takes no prefix: a filter names a whole decision.
	_, err := f.audit().ListAuditRecords(ctx, connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{
		Filters: filters(t, "decision^den"),
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("decision^den = %v, want InvalidArgument", err)
	}
}

func TestListAuditRecords_NoStoreIsFailedPrecondition(t *testing.T) {
	f := newAuditFixture(t, auditOptions{none: true})
	_, err := f.audit().ListAuditRecords(context.Background(), connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "audit store is not configured") {
		t.Fatalf("ListAuditRecords with no store = %v, want FailedPrecondition", err)
	}
	// And a write with no store still succeeds, recording nothing.
	if _, err := f.namespaces().CreateNamespace(context.Background(), connect.NewRequest(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "quiet"},
	})); err != nil {
		t.Fatalf("CreateNamespace with no audit store: %v", err)
	}
}

func TestListAuditRecords_BudgetIsStillRefused(t *testing.T) {
	f := newAuditFixture(t, auditOptions{store: failingAuditStore{err: fmt.Errorf("walk: %w", artifacts.ErrAuditScanBudget)}})
	_, err := f.audit().ListAuditRecords(context.Background(), connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{}))
	if connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "5000") ||
		!strings.Contains(err.Error(), "narrow the at window or add filters") {
		t.Fatalf("budget refusal = %v, want ResourceExhausted naming the budget and the fix", err)
	}
	f2 := newAuditFixture(t, auditOptions{store: failingAuditStore{err: errors.New("connection refused")}})
	_, err = f2.audit().ListAuditRecords(context.Background(), connect.NewRequest(&orkstackv1.ListAuditRecordsRequest{}))
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("store outage = %v, want Unavailable", err)
	}
}

// A scoped subscription's audit detail names its scope the way `orkctl webhook
// list` renders it (namespace/orkflow/task, "*" per unset component), through
// both the Connect service and the legacy adapter; an unscoped one carries no
// scope, so its detail is unchanged.
func TestAuditWebhookRegister_DetailNamesScope(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	hooks := orkstackv1connect.NewWebhookServiceClient(f.server.Client(), f.server.URL)
	if _, err := hooks.RegisterWebhook(ctx, connect.NewRequest(&orkstackv1.RegisterWebhookRequest{
		Url:       "https://hooks.example.test/scoped",
		Events:    []orkstackv1.EventType{orkstackv1.EventType_EVENT_TYPE_TASK_FAILED},
		Namespace: "payments",
		TaskId:    "migrate",
	})); err != nil {
		t.Fatalf("RegisterWebhook: %v", err)
	}
	body := `{"url":"https://hooks.example.test/legacy-scoped","events":["run_failed"],"orkflowName":"nightly"}`
	post, err := http.NewRequest(http.MethodPost, f.server.URL+api.WebhookCollectionPath, strings.NewReader(body))
	must.OK(t, err)
	post.Header.Set("Content-Type", "application/json")
	resp, err := f.server.Client().Do(post)
	must.OKf(t, err, "POST")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST status = %d, want 201", resp.StatusCode)
	}
	want := map[string]string{
		orkstackv1connect.WebhookServiceRegisterWebhookProcedure: "url=https://hooks.example.test/scoped events=[TASK_FAILED] scope=payments/*/migrate",
		"POST /v1/webhooks": "url=https://hooks.example.test/legacy-scoped events=[RUN_FAILED] scope=*/nightly/*",
	}
	got := map[string]string{}
	for _, rec := range f.records(t) {
		if rec.GetAction() == "webhook.register" {
			got[rec.GetProcedure()] = rec.GetDetail()
			if rec.GetNamespace() != "" {
				t.Errorf("record %v: namespace = %q, want empty (a registration is deployment-wide)", rec, rec.GetNamespace())
			}
		}
	}
	for procedure, detail := range want {
		if got[procedure] != detail {
			t.Errorf("%s detail = %q, want %q", procedure, got[procedure], detail)
		}
	}
}

// TestAudit_NamespaceUpdateRecordsHoldWhenPresent is the audit half of
// namespace admission control: the record of a write that sets a hold names
// its reason and cap, the record of the release has no hold= key, a create
// carries both after its outcome, and a refused write still records the
// summary it was asked for.
func TestAudit_NamespaceUpdateRecordsHoldWhenPresent(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	const reason = "partner CI loop, INC-4412"
	const held = `hold="partner CI loop, INC-4412" max_running=20`

	created, err := f.svc.CreateNamespace(ctx, connect.NewRequest(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "payments"},
	}))
	must.OKf(t, err, "CreateNamespace (direct, unaudited)")
	updated, err := f.namespaces().UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{
			Name: "payments", Hold: &orkstackv1.NamespaceHold{Reason: reason}, MaxRunning: 20,
			Etag: created.Msg.GetNamespace().GetEtag(),
		},
	}))
	must.OKf(t, err, "UpdateNamespace (hold)")
	records := f.records(t)
	if len(records) != 1 {
		t.Fatalf("records after the hold = %d, want exactly one", len(records))
	}
	hold := records[0]
	if hold.GetAction() != "namespace.update" || !hold.GetSucceeded() {
		t.Fatalf("record = %v, want a successful namespace.update", hold)
	}
	detail := hold.GetDetail()
	at, retention, sink := strings.Index(detail, held), strings.Index(detail, "run_retention="),
		strings.Index(detail, "telemetry.sink=")
	if at < 0 || retention < 0 || sink < 0 || !(retention < at && at < sink) {
		t.Errorf("hold detail = %q, want %s after run_retention= and before telemetry.sink=", detail, held)
	}

	f.now = f.now.Add(time.Second) // newest first is by at; give each write its own
	_, err = f.namespaces().UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{
			Name: "payments", MaxRunning: 20, Etag: updated.Msg.GetNamespace().GetEtag(),
		},
	}))
	must.OKf(t, err, "UpdateNamespace (release)")
	records = f.records(t)
	if len(records) != 2 {
		t.Fatalf("records after the release = %d, want two", len(records))
	}
	release := records[0].GetDetail()
	if strings.Contains(release, "hold=") || !strings.Contains(release, "max_running=20") {
		t.Errorf("release detail = %q, want no hold= and still max_running=20", release)
	}

	f.now = f.now.Add(time.Second)
	billing, err := f.namespaces().CreateNamespace(ctx, connect.NewRequest(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{
			Name: "billing", Hold: &orkstackv1.NamespaceHold{Reason: reason}, MaxRunning: 20,
		},
	}))
	must.OKf(t, err, "CreateNamespace (held)")
	records = f.records(t)
	if len(records) != 3 {
		t.Fatalf("records after the create = %d, want three", len(records))
	}
	create := records[0].GetDetail()
	if records[0].GetAction() != "namespace.create" || !strings.HasPrefix(create, "created ") ||
		!strings.Contains(create, held) {
		t.Errorf("create detail = %q, want created followed by %s", create, held)
	}

	f.now = f.now.Add(time.Second)
	_, err = f.namespaces().UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{
			Name: "billing", Hold: &orkstackv1.NamespaceHold{Reason: "  "}, MaxRunning: 20,
			Etag: billing.Msg.GetNamespace().GetEtag(),
		},
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("UpdateNamespace (blank reason) = %v, want InvalidArgument", err)
	}
	records = f.records(t)
	if len(records) != 4 {
		t.Fatalf("records after the refusal = %d, want four", len(records))
	}
	refused := records[0]
	if refused.GetSucceeded() || refused.GetErrorCode() != "invalid_argument" ||
		!strings.Contains(refused.GetDetail(), `hold="  " max_running=20`) {
		t.Errorf("refused record = %v, want succeeded=false with the requested summary", refused)
	}
}

// TestAudit_CordonOrkerIsClassified: every cordon write is an audit record —
// orker.cordon or orker.uncordon, the id as target, namespace empty (the
// Orker is deployment infrastructure), the reason in a bounded detail — and
// ListOrkers, a read, records nothing.
func TestAudit_CordonOrkerIsClassified(t *testing.T) {
	f := newAuditFixture(t, auditOptions{fleet: threeOrkerFleet()})
	ctx := context.Background()
	activities := orkstackv1connect.NewActivityServiceClient(f.server.Client(), f.server.URL)

	if _, err := activities.ListOrkers(ctx, connect.NewRequest(&orkstackv1.ListOrkersRequest{})); err != nil {
		t.Fatalf("ListOrkers: %v", err)
	}
	if records := f.records(t); len(records) != 0 {
		t.Fatalf("a read was recorded: %v", records)
	}
	if _, err := activities.CordonOrker(ctx, connect.NewRequest(&orkstackv1.CordonOrkerRequest{
		OrkerId: "orker-7f3a", Cordoned: true, Reason: "CVE-2026-1234 runtime patch"})); err != nil {
		t.Fatalf("CordonOrker: %v", err)
	}
	f.now = f.now.Add(time.Second)
	if _, err := activities.CordonOrker(ctx, connect.NewRequest(&orkstackv1.CordonOrkerRequest{OrkerId: "orker-7f3a"})); err != nil {
		t.Fatalf("uncordon: %v", err)
	}
	f.now = f.now.Add(time.Second)
	long := strings.Repeat("x", 256)
	if _, err := activities.CordonOrker(ctx, connect.NewRequest(&orkstackv1.CordonOrkerRequest{
		OrkerId: "orker-typo", Cordoned: true, Reason: long})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("cordon of an unknown id = %v; want NotFound", err)
	}

	records := f.records(t)
	if len(records) != 3 {
		t.Fatalf("records = %d; want three", len(records))
	}
	refused, uncordon, cordon := records[0], records[1], records[2]
	if cordon.GetAction() != "orker.cordon" || cordon.GetTarget() != "orker-7f3a" || cordon.GetNamespace() != "" ||
		!cordon.GetSucceeded() || cordon.GetDetail() != `reason="CVE-2026-1234 runtime patch" pool=build` {
		t.Fatalf("cordon record = %v", cordon)
	}
	if uncordon.GetAction() != "orker.uncordon" || uncordon.GetTarget() != "orker-7f3a" || uncordon.GetNamespace() != "" ||
		!uncordon.GetSucceeded() {
		t.Fatalf("uncordon record = %v", uncordon)
	}
	if refused.GetAction() != "orker.cordon" || refused.GetSucceeded() || refused.GetErrorCode() != "not_found" ||
		len(refused.GetDetail()) > artifacts.AuditDetailMaxBytes || !strings.HasPrefix(refused.GetDetail(), `reason="xxx`) {
		t.Fatalf("refused record = %v", refused)
	}
}

// TestAudit_NamespaceUpdateRecordsAllowedSecretsWhenPresent: a write that
// sets the list is recorded with allowed_secrets= after allowed_pools=; the
// write that clears it is recorded with no such key.
func TestAudit_NamespaceUpdateRecordsAllowedSecretsWhenPresent(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	const listed = "allowed_secrets=[env:SANDBOX_* file:/etc/orkstack/secrets/sandbox/*]"

	created, err := f.svc.CreateNamespace(ctx, connect.NewRequest(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "sandbox"},
	}))
	must.OKf(t, err, "CreateNamespace (direct, unaudited)")
	updated, err := f.namespaces().UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{
			Name:           "sandbox",
			AllowedSecrets: []string{"env:SANDBOX_*", "file:/etc/orkstack/secrets/sandbox/*"},
			Etag:           created.Msg.GetNamespace().GetEtag(),
		},
	}))
	must.OKf(t, err, "UpdateNamespace (set)")
	records := f.records(t)
	if len(records) != 1 || records[0].GetAction() != "namespace.update" || !records[0].GetSucceeded() {
		t.Fatalf("records after the set = %v, want one successful namespace.update", records)
	}
	detail := records[0].GetDetail()
	pools, at, retention := strings.Index(detail, "allowed_pools="), strings.Index(detail, listed),
		strings.Index(detail, "run_retention=")
	if pools < 0 || at < 0 || retention < 0 || !(pools < at && at < retention) {
		t.Errorf("set detail = %q, want %s after allowed_pools= and before run_retention=", detail, listed)
	}

	f.now = f.now.Add(time.Second)
	if _, err := f.namespaces().UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "sandbox", Etag: updated.Msg.GetNamespace().GetEtag()},
	})); err != nil {
		t.Fatalf("UpdateNamespace (clear): %v", err)
	}
	records = f.records(t)
	if len(records) != 2 {
		t.Fatalf("records after the clear = %d, want two", len(records))
	}
	if clear := records[0].GetDetail(); strings.Contains(clear, "allowed_secrets=") {
		t.Errorf("clear detail = %q, want no allowed_secrets=", clear)
	}
}

// TestAudit_NamespaceUpdateRecordsBudgetWhenPresent: a namespace.update that
// sets a budget carries budget={…} in its detail; one that clears it carries
// no budget= key.
func TestAudit_NamespaceUpdateRecordsBudgetWhenPresent(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	const budget = "budget={cpu_seconds=5000000 gib_seconds=0 period=720h0m0s enforce=true}"
	created, err := f.svc.CreateNamespace(ctx, connect.NewRequest(&orkstackv1.CreateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "analytics"},
	}))
	must.OKf(t, err, "CreateNamespace (direct, unaudited)")
	updated, err := f.namespaces().UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{
			Name: "analytics", Etag: created.Msg.GetNamespace().GetEtag(),
			Budget: &orkstackv1.Budget{CpuSeconds: 5000000, Period: durationpb.New(720 * time.Hour), Enforce: true},
		},
	}))
	must.OKf(t, err, "UpdateNamespace (budget)")
	records := f.records(t)
	if len(records) != 1 || records[0].GetAction() != "namespace.update" {
		t.Fatalf("records = %v, want one namespace.update", records)
	}
	detail := records[0].GetDetail()
	at, running, sink := strings.Index(detail, budget), strings.Index(detail, "max_running="), strings.Index(detail, "telemetry.sink=")
	if at < 0 || !(running < at && at < sink) {
		t.Errorf("detail = %q, want %s after max_running= and before telemetry.sink=", detail, budget)
	}
	f.now = f.now.Add(time.Second)
	if _, err := f.namespaces().UpdateNamespace(ctx, connect.NewRequest(&orkstackv1.UpdateNamespaceRequest{
		Namespace: &orkstackv1.Namespace{Name: "analytics", Etag: updated.Msg.GetNamespace().GetEtag()},
	})); err != nil {
		t.Fatalf("UpdateNamespace (clear): %v", err)
	}
	records = f.records(t)
	if len(records) != 2 || strings.Contains(records[0].GetDetail(), "budget=") {
		t.Fatalf("clear detail = %q, want no budget= key", records[0].GetDetail())
	}
}

func TestAudit_UpdateImagePolicyRecordsFingerprintsNeverPEM(t *testing.T) {
	f := newAuditFixture(t, auditOptions{imagePolicies: &memImagePolicies{}})
	client := orkstackv1connect.NewSystemServiceClient(f.server.Client(), f.server.URL)
	_, err := client.UpdateImagePolicy(context.Background(), withPrincipal(&orkstackv1.UpdateImagePolicyRequest{
		Policy: &orkstackv1.ImagePolicy{
			RequireDigest:     true,
			AllowedRegistries: []string{"ghcr.io/", "localhost:5001/orkstack/"},
			SigningKeys:       map[string]string{"release": task.FixedSigningKeyPEM},
		},
	}, "dsantos"))
	must.OKf(t, err, "UpdateImagePolicy")
	if _, err := client.GetImagePolicy(context.Background(), connect.NewRequest(&orkstackv1.GetImagePolicyRequest{})); err != nil {
		t.Fatalf("GetImagePolicy: %v", err)
	}
	records := f.records(t)
	if len(records) != 1 {
		t.Fatalf("records = %d, want one (the read is not audited)", len(records))
	}
	rec := records[0]
	want := "require_digest=true allowed_registries=[ghcr.io/ localhost:5001/orkstack/] signing_keys={release=" +
		task.FixedSigningKeyFingerprint + "}"
	if rec.GetAction() != "image_policy.update" || rec.GetTarget() != "deployment" || rec.GetNamespace() != "" ||
		!rec.GetSucceeded() || rec.GetDetail() != want {
		t.Fatalf("record = %v\nwant action image_policy.update, target deployment, detail %s", rec, want)
	}
	if strings.Contains(rec.GetDetail(), "-----BEGIN") {
		t.Fatalf("the audit detail carries PEM: %s", rec.GetDetail())
	}
}

func TestAuditInterceptor_ResolveAwaitRecordsTheDigestNeverTheValues(t *testing.T) {
	af := &awaitFixture{reader: &fakeReader{}, store: &recordingArtifactStore{}}
	wf, err := dsl.Compile([]byte(awaitedYAML))
	must.OK(t, err)
	af.wf = wf
	starter := &fakeStarter{}
	f := newAuditFixture(t, auditOptions{reader: af.reader, starter: starter, artifactStore: af.store})
	af.seedRun(t, "ork-audit-await", "", map[string]orkstackv1.Status{
		"gate": orkstackv1.Status_STATUS_AWAITING, "manual": orkstackv1.Status_STATUS_AWAITING,
	})
	runs := orkstackv1connect.NewRunServiceClient(f.server.Client(), f.server.URL)
	const secretValue = "do-not-record-this-value"
	resp, err := runs.ResolveAwait(context.Background(), withPrincipal(&orkstackv1.ResolveAwaitRequest{
		RunId: "ork-audit-await", TaskId: "gate", ValuesJson: `{"approved":true,"note":"` + secretValue + `"}`,
	}, "alice"))
	must.OKf(t, err, "ResolveAwait")
	if _, err := runs.ResolveAwait(context.Background(), withPrincipal(&orkstackv1.ResolveAwaitRequest{
		RunId: "ork-audit-await", TaskId: "manual", Reject: true, Reason: "change window closed",
	}, "bob")); err != nil {
		t.Fatalf("ResolveAwait reject: %v", err)
	}
	records := f.records(t)
	if len(records) != 2 {
		t.Fatalf("records = %d, want two", len(records))
	}
	byTarget := map[string]*orkstackv1.AuditRecord{}
	for _, rec := range records {
		byTarget[rec.GetTarget()] = rec
		if strings.Contains(rec.GetDetail(), secretValue) {
			t.Fatalf("the audit record carries the values: %v", rec)
		}
	}
	complete := byTarget["ork-audit-await/gate"]
	if complete.GetAction() != "run.await.resolve" || complete.GetPrincipal() != "alice" ||
		complete.GetDetail() != "complete values_sha256="+resp.Msg.GetValuesSha256() || complete.GetNamespace() != "default" {
		t.Fatalf("completion record = %v", complete)
	}
	reject := byTarget["ork-audit-await/manual"]
	if reject.GetAction() != "run.await.resolve" || reject.GetDetail() != `reject reason="change window closed"` {
		t.Fatalf("rejection record = %v", reject)
	}
}

// TestAudit_PromoteDetailRecordsTheInterfaceVerdict: a breaking promotion is
// attributable to whoever acknowledged it, and a refused one records what
// was requested (docs/UI_CLI_PARITY.md "Interface compatibility").
func TestAudit_PromoteDetailRecordsTheInterfaceVerdict(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	ctx := context.Background()
	if _, err := f.svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: compatBlock210})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}
	if _, err := f.svc.SetCurrentOrkflowVersion(ctx, connect.NewRequest(
		&orkstackv1.SetCurrentOrkflowVersionRequest{Name: "release_block", Version: "2.1.0"})); err != nil {
		t.Fatalf("promote 2.1.0 (direct, unaudited): %v", err)
	}
	if _, err := f.svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: compatBlock300})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}

	_, err := f.orkflows().SetCurrentOrkflowVersion(ctx, withPrincipal(
		&orkstackv1.SetCurrentOrkflowVersionRequest{Name: "release_block", Version: "3.0.0"}, "dsantos"))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("unacknowledged promotion = %v, want FailedPrecondition", err)
	}
	if _, err := f.orkflows().SetCurrentOrkflowVersion(ctx, withPrincipal(
		&orkstackv1.SetCurrentOrkflowVersionRequest{Name: "release_block", Version: "3.0.0",
			AcknowledgeBreaking: true}, "dsantos")); err != nil {
		t.Fatalf("acknowledged promotion: %v", err)
	}
	records := f.records(t)
	if len(records) != 2 {
		t.Fatalf("records = %d, want 2", len(records))
	}
	var details []string
	for _, rec := range records {
		details = append(details, fmt.Sprintf("%v %s", rec.GetSucceeded(), rec.GetDetail()))
	}
	joined := strings.Join(details, "\n")
	for _, want := range []string{
		"false requested 3.0.0",
		"true current 2.1.0 -> 3.0.0 interface=breaking vs 2.1.0 acknowledged",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("audit details\n%s\nlack %q", joined, want)
		}
	}
}

// A PauseRun dry run writes no audit record, even when it is refused; the
// same request without dry_run is recorded.
func TestAudit_APauseDryRunRecordsNothing(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	runs := orkstackv1connect.NewRunServiceClient(f.server.Client(), f.server.URL)
	_, _ = runs.PauseRun(context.Background(), connect.NewRequest(&orkstackv1.PauseRunRequest{RunId: "ork-none", DryRun: true}))
	if got := f.records(t); len(got) != 0 {
		t.Fatalf("a dry run recorded %v", got)
	}
	_, _ = runs.PauseRun(context.Background(), connect.NewRequest(&orkstackv1.PauseRunRequest{RunId: "ork-none"}))
	got := f.records(t)
	if len(got) != 1 || got[0].GetAction() != "run.pause" || got[0].GetSucceeded() {
		t.Fatalf("a refused pause recorded %v, want one failed run.pause", got)
	}
}

// TestAudit_ResumeRecordsThePreviewAndWhatWasAccepted: a preview and a confirm
// are each recorded under the run, and a confirm that accepts a sequence gap
// as an action of its own, naming the sequence it accepted.
func TestAudit_ResumeRecordsThePreviewAndWhatWasAccepted(t *testing.T) {
	f := newAuditFixture(t, auditOptions{})
	runs := orkstackv1connect.NewRunServiceClient(f.server.Client(), f.server.URL)
	for _, tc := range []struct {
		req          *orkstackv1.ResumeRunRequest
		action, want string
	}{
		{&orkstackv1.ResumeRunRequest{RunId: "ork-none", DryRun: true, Reason: "look"}, "run.resume", `dry_run=true from="" reason="look"`},
		{&orkstackv1.ResumeRunRequest{RunId: "ork-none", ExpectedTerminalSequence: 9, FromTaskId: "deploy"}, "run.resume", `dry_run=false from="deploy"`},
		{&orkstackv1.ResumeRunRequest{RunId: "ork-none", DryRun: true, AcceptSequenceGap: true, AcceptedHighestSeq: 12}, "run.resume", "dry_run=true"},
		{&orkstackv1.ResumeRunRequest{RunId: "ork-none", ExpectedTerminalSequence: 9, AcceptSequenceGap: true, AcceptedHighestSeq: 12},
			"run.resume.sequence_gap_accepted", "accepted_highest_seq=12"},
		{&orkstackv1.ResumeRunRequest{RunId: "ork-none", ExpectedTerminalSequence: 9, ExpectedPlanDigest: strings.Repeat("a", 64),
			AcknowledgedUnknownAttempts: []string{"o/t//1", "o/t//2"}}, "run.resume", "acknowledged_unknown_attempts=2"},
	} {
		before := len(f.records(t))
		_, _ = runs.ResumeRun(context.Background(), connect.NewRequest(tc.req))
		got := f.records(t)
		if len(got) != before+1 {
			t.Fatalf("%v recorded %d entries, want one", tc.req, len(got)-before)
		}
		found := false
		for _, r := range got {
			found = found || r.GetAction() == tc.action && r.GetTarget() == "ork-none" && !r.GetSucceeded() && strings.Contains(r.GetDetail(), tc.want)
		}
		if !found {
			t.Fatalf("%v recorded %v, want %s with %q", tc.req, got, tc.action, tc.want)
		}
	}
}
