package main

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/pkg/artifacts"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// recordingAuditStore is the real in-memory audit store with every query the
// engine made of it remembered, so a test can see the namespace the CLI sent.
type recordingAuditStore struct {
	*artifacts.MemoryAuditStore
	mu      sync.Mutex
	queries []artifacts.AuditQuery
}

func (r *recordingAuditStore) ListAuditRecords(ctx context.Context, q artifacts.AuditQuery) (artifacts.AuditPage, error) {
	r.mu.Lock()
	r.queries = append(r.queries, q)
	r.mu.Unlock()
	return r.MemoryAuditStore.ListAuditRecords(ctx, q)
}

// auditFixture is the real API over a seeded audit store. The records are the
// worked example of docs/UI_CLI_PARITY.md "Control-plane audit trail",
// stamped in the fixture's window.
func auditFixture(t *testing.T) (*fixture, *recordingAuditStore) {
	t.Helper()
	store := &recordingAuditStore{MemoryAuditStore: artifacts.NewMemoryAuditStore()}
	f := newFixtureWith(t, func(cfg *api.Config) { cfg.AuditStore = store })
	seed := []*orkstackv1.AuditRecord{
		{Principal: "", Action: "namespace.delete", Namespace: "staging", Target: "staging",
			Procedure: "/orkstack.v1.NamespaceService/DeleteNamespace", ErrorCode: "failed_precondition"},
		{Principal: "dsantos", Action: "trigger.create", Namespace: "prod_payments", Target: "trg-4a91c0e2b7d3f815",
			Procedure: "/orkstack.v1.TriggerService/CreateTrigger", Detail: "settle@current", Succeeded: true},
		{Principal: "dsantos", Action: "namespace.update", Namespace: "prod_payments", Target: "prod_payments",
			Procedure: "/orkstack.v1.NamespaceService/UpdateNamespace", Succeeded: true},
		{Principal: "svc-platform-ci", Action: "retention.update", Target: "deployment",
			Procedure: "/orkstack.v1.SystemService/UpdateRetentionPolicy", Detail: "max_run_retention=720h0m0s", Succeeded: true},
	}
	for i, rec := range seed {
		at := fixedNow.Add(-time.Duration(len(seed)-i) * time.Hour)
		rec.SchemaVersion = artifacts.AuditSchemaVersion
		rec.At = timestamppb.New(at)
		// Fixed ids, so the JSON golden holds across runs.
		rec.Id = "aud-" + artifacts.RunStamp(at) + "-" + strings.Repeat(string(rune('a'+i)), 16)
		rec.SourceAddress = "10.0.0.7:51234"
		must.OKf(t, store.PutAuditRecord(context.Background(), rec), "seed")
	}
	return f, store
}

func TestAdminAudit_Golden(t *testing.T) {
	f, _ := auditFixture(t)

	human := f.run("admin", "audit").requireExit(t, exitOK)
	requireGolden(t, "admin-audit.golden", human.stdout)

	machine := f.run("--json", "admin", "audit").requireExit(t, exitOK)
	requireGolden(t, "admin-audit.json.golden", machine.stdout)
	var document struct {
		Records []stablejson.RawJSON `json:"records"`
	}
	if err := json.Unmarshal([]byte(machine.stdout), &document); err != nil || len(document.Records) != 4 {
		t.Fatalf("--json is not the raw envelope with four records: %v\n%s", err, machine.stdout)
	}

	empty := f.run("admin", "audit", "--filter", "at<2025-12-01T00:00:00Z").requireExit(t, exitOK)
	requireGolden(t, "admin-audit-empty.golden", empty.stdout)

	filtered := f.run("admin", "audit", "--filter", "action^namespace.", "--filter", "namespace!=").requireExit(t, exitOK)
	requireGolden(t, "admin-audit-filtered.golden", filtered.stdout)

	none := f.run("admin", "audit", "--filter", "action^webhook.").requireExit(t, exitOK)
	none.requireContains(t, "No audit records match --filter 'action^webhook.'.")

	paged := f.run("admin", "audit", "--limit", "2", "--filter", "principal=dsantos",
		"--filter", "at>=2026-01-01T00:00:00Z").requireExit(t, exitOK)
	requireGolden(t, "admin-audit-next-page.golden", paged.stdout)

	// The printed command continues the same listing rather than being refused
	// for changed filters: it repeats the filters and carries no window.
	line := paged.stdout[strings.Index(paged.stdout, "Next page: orkctl ")+len("Next page: orkctl "):]
	line = strings.TrimSpace(strings.SplitN(line, "\n", 2)[0])
	if !strings.Contains(line, "--page-token v2:") {
		t.Errorf("next-page line %q does not carry a v2: token", line)
	}
	next := f.run(shellWords(t, line)...).requireExit(t, exitOK)
	if !strings.Contains(next.stdout, "No audit records match") || strings.Contains(next.stdout, "Next page") {
		t.Errorf("the next-page command did not finish the listing:\n%s", next.stdout)
	}
}

// TestAdminAudit_EveryNamespaceUnlessAFilterNarrowsIt: the trail is a
// deployment-wide listing. ORK_NAMESPACE never narrows it; a namespace filter
// does, and `namespace=` selects the deployment-wide writes.
func TestAdminAudit_EveryNamespaceUnlessAFilterNarrowsIt(t *testing.T) {
	f, _ := auditFixture(t)
	t.Setenv(namespaceEnvVar, "payments")

	every := f.run("admin", "audit").requireExit(t, exitOK)
	sent := requestBodies(t, f, "/orkstack.v1.AuditService/ListAuditRecords", func() *orkstackv1.ListAuditRecordsRequest {
		return &orkstackv1.ListAuditRecordsRequest{}
	})
	if got := sent[len(sent)-1].GetFilters(); len(got) != 0 {
		t.Errorf("with only ORK_NAMESPACE set the CLI sent filters %v, want none", filterTexts(got))
	}
	every.requireContains(t, "Every namespace unless a namespace filter narrows it.", "retention.update", "prod_payments")

	deployment := f.run("admin", "audit", "--filter", "namespace=").requireExit(t, exitOK)
	deployment.requireContains(t, "retention.update")
	if strings.Contains(deployment.stdout, "prod_payments") || strings.Contains(deployment.stdout, "Every namespace unless") {
		t.Errorf("namespace= listed a namespaced write or claimed every namespace:\n%s", deployment.stdout)
	}
}

func TestAdminAudit_RendersUnattributed(t *testing.T) {
	f, _ := auditFixture(t)
	out := f.run("admin", "audit", "--filter", "action=namespace.delete").requireExit(t, exitOK)
	var row string
	for _, line := range strings.Split(out.stdout, "\n") {
		if strings.Contains(line, "namespace.delete") {
			row = line
		}
	}
	if !strings.Contains(row, auditUnattributed) || !strings.Contains(row, "refused: failed_precondition") {
		t.Fatalf("row = %q, want an unattributed refusal", row)
	}
	if !strings.Contains(out.stdout, "does not authenticate it") {
		t.Errorf("caption missing:\n%s", out.stdout)
	}
}

// TestAdminAudit_WindowRefusalsAreTheServers: the CLI checks a filter's
// syntax only; an inverted window or a time without a zone is the engine's
// INVALID_ARGUMENT, printed verbatim with a non-zero exit.
func TestAdminAudit_WindowRefusalsAreTheServers(t *testing.T) {
	f, _ := auditFixture(t)
	out := f.run("admin", "audit", "--filter", "at>=2026-02-01T00:00:00Z", "--filter", "at<2026-01-01T00:00:00Z")
	if out.code == exitOK || !strings.Contains(out.stderr, "at >= 2026-02-01T00:00:00Z and < 2026-01-01T00:00:00Z select no instant") {
		t.Fatalf("inverted window = %d %q, want the server's interval refusal", out.code, out.stderr)
	}
	bad := f.run("admin", "audit", "--filter", "at>=2026-01-01")
	if bad.code == exitOK || !strings.Contains(bad.stderr, "is not an RFC 3339 instant with a zone") {
		t.Fatalf("a bare date = %d %q, want the server's refusal", bad.code, bad.stderr)
	}
	before := len(f.requests())
	syntax := f.run("admin", "audit", "--filter", "at>2026-01-01T00:00:00Z")
	if syntax.code == exitOK || len(f.requests()) != before {
		t.Fatalf("a filter syntax error = %d %q and %d requests; want a local refusal", syntax.code, syntax.stderr, len(f.requests())-before)
	}
}

// TestPrincipalHeader_SentOnlyWhenEnvSet drives several commands — writes and
// reads — against a listener that remembers every request's Ork-Principal.
func TestPrincipalHeader_SentOnlyWhenEnvSet(t *testing.T) {
	var (
		mu   sync.Mutex
		seen []string
	)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.URL.Path+"="+r.Header.Get("Ork-Principal"))
		mu.Unlock()
		http.Error(w, "no", http.StatusServiceUnavailable)
	}))
	// The CLI speaks h2c to an http:// engine, exactly as ork serves it.
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	t.Setenv(serverEnvVar, "")
	t.Setenv(namespaceEnvVar, "")
	t.Setenv(configEnvVar, t.TempDir()+"/config.json")

	commands := [][]string{
		{"admin", "info"},
		{"admin", "audit"},
		{"namespace", "create", "payments"},
		{"admin", "retention", "set", "24h", "--yes"},
		{"run", "list"},
	}
	drive := func() []string {
		mu.Lock()
		seen = nil
		mu.Unlock()
		for _, args := range commands {
			var out, errOut strings.Builder
			Execute(append(args, "--server", server.URL), &out, &errOut)
		}
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), seen...)
	}

	t.Setenv(principalEnvVar, "dsantos")
	withEnv := drive()
	if len(withEnv) < len(commands) {
		t.Fatalf("only %d requests reached the server: %v", len(withEnv), withEnv)
	}
	for _, request := range withEnv {
		if !strings.HasSuffix(request, "=dsantos") {
			t.Errorf("request %s did not carry Ork-Principal: dsantos", request)
		}
	}

	t.Setenv(principalEnvVar, "")
	for _, request := range drive() {
		if !strings.HasSuffix(request, "=") {
			t.Errorf("request %s carried Ork-Principal with ORK_PRINCIPAL unset", request)
		}
	}
}

// TestAuditPrincipalLabel_SaysHowThePrincipalIsKnown: every principal in the
// trail says whether OrkStack verified it or a gateway only asserted it
// (AGENTS.md §7); an empty one is unattributed, whatever the record claims.
func TestAuditPrincipalLabel_SaysHowThePrincipalIsKnown(t *testing.T) {
	cases := []struct {
		name string
		rec  *orkstackv1.AuditRecord
		want string
	}{
		{"asserted", &orkstackv1.AuditRecord{Principal: "dsantos"}, "dsantos (asserted)"},
		{"verified", &orkstackv1.AuditRecord{Principal: "user:corp:alice", PrincipalVerified: true}, "user:corp:alice (verified)"},
		{"unattributed", &orkstackv1.AuditRecord{}, auditUnattributed},
		{"unattributed though marked verified", &orkstackv1.AuditRecord{PrincipalVerified: true}, auditUnattributed},
		{"a tab cannot add a column", &orkstackv1.AuditRecord{Principal: "a\tb"}, "a b (asserted)"},
		{"a bidi override cannot reorder the mark", &orkstackv1.AuditRecord{Principal: "eve\u202e(deifirev)"}, "eve (deifirev) (asserted)"},
		{"a zero-width character is shown as a space", &orkstackv1.AuditRecord{Principal: "al\u200bice"}, "al ice (asserted)"},
		{"a claimed mark stays the principal's own text", &orkstackv1.AuditRecord{Principal: "alice (verified)"}, "alice (verified) (asserted)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := auditPrincipalLabel(tc.rec); got != tc.want {
				t.Fatalf("auditPrincipalLabel(%v) = %q, want %q", tc.rec, got, tc.want)
			}
		})
	}
}

// TestAdminAudit_MarksAVerifiedPrincipal: a record an authenticating engine
// wrote reads verified in the table; the asserted ones beside it do not.
func TestAdminAudit_MarksAVerifiedPrincipal(t *testing.T) {
	f, store := auditFixture(t)
	at := fixedNow.Add(-time.Minute)
	rec := &orkstackv1.AuditRecord{SchemaVersion: artifacts.AuditSchemaVersion,
		Id: "aud-" + artifacts.RunStamp(at) + "-" + strings.Repeat("e", 16), At: timestamppb.New(at), Principal: "user:corp:alice", PrincipalVerified: true,
		AuthMethod: "oidc", Action: "webhook.create", Target: "wh-1", Succeeded: true}
	must.OKf(t, store.PutAuditRecord(context.Background(), rec), "seed")
	out := f.run("admin", "audit").requireExit(t, exitOK)
	out.requireContains(t, "user:corp:alice (verified)", "dsantos (asserted)")
	if strings.Contains(out.stdout, "alice (asserted)") || strings.Contains(out.stdout, "dsantos (verified)") {
		t.Fatalf("a principal was marked otherwise than its record says:\n%s", out.stdout)
	}
}

// A name in snake_case is a plain shell word: the commands the audit renders
// do not quote it.
func TestShellArg_ASnakeCaseNameIsNotQuoted(t *testing.T) {
	for _, v := range []string{"team_a", "build_x", "team_a.prod"} {
		if got := shellArg(v); got != v {
			t.Errorf("shellArg(%q) = %q, want it bare", v, got)
		}
	}
	if got := shellArg("a b"); got != "'a b'" {
		t.Errorf("shellArg(a b) = %q, want it quoted", got)
	}
}
