package identity

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// admitReads is what AdmitSourceSpec reads and writes, each answer stated.
type admitReads struct {
	policy     artifacts.NamespacePolicy
	policyErr  error
	access     *authz.Policy
	accessErr  error
	supporting []string
	lacking    []string
	supportErr error
	written    []artifacts.SourceAdmission
	writeErr   error
}

func (r *admitReads) NamespacePolicy(context.Context, string, time.Time) (artifacts.NamespacePolicy, time.Time, error) {
	return r.policy, stillT0, r.policyErr
}

func (r *admitReads) AccessPolicy(context.Context, time.Time) (*authz.Policy, time.Time, error) {
	return r.access, stillT0, r.accessErr
}

func (r *admitReads) PoolIdentitySupport(context.Context, string) ([]string, []string, error) {
	return r.supporting, r.lacking, r.supportErr
}

func (r *admitReads) WriteSourceAdmission(_ context.Context, a artifacts.SourceAdmission) (artifacts.SourceAdmission, bool, error) {
	if r.writeErr != nil {
		return artifacts.SourceAdmission{}, false, r.writeErr
	}
	r.written = append(r.written, a)
	return a, true, nil
}

func admittingReads(t *testing.T) *admitReads {
	t.Helper()
	p := stillPolicyAllowing()
	return &admitReads{policy: p, access: stillAccessDoc(t, writersBinding()), supporting: []string{"orker-a"}}
}

func admitAsk() SourceAdmitAsk {
	return SourceAdmitAsk{
		Namespace: "payments", SourceID: stillSourceID, Source: "orders", Pool: "main", Orkflow: "ingest",
		Resource: authz.Resource{Namespace: "payments", Orkflow: "ingest"},
		Digest:   strings.Repeat("a", 64), Save: "sv-01", BuiltBy: artifacts.SourceBuiltBySave,
		Declared: SourceDeclared{
			Identities: []SourceIdentityDecl{{Name: "broker", Audience: "https://broker.example"}},
			Secrets:    []SourceSecretDecl{{Name: "queue", Source: "aws:queue", Grant: "sqs-read"}},
		},
		Providers:     declaredInstanceProviders,
		Writer:        &authz.Subject{ID: "user:corp:alice", Kind: "user", Issuer: "corp", Groups: []string{"payments"}},
		SubjectFormat: FormatOrk, Build: "b1", Now: stillT0,
	}
}

// A save that declares what an identity covers writes its record, naming
// the writer's binding by its selector, and is admitted with the line that
// says which binding allowed it.
func TestAdmitSourceSpec_ASaveWritesItsRecord(t *testing.T) {
	reads := admittingReads(t)
	got := AdmitSourceSpec(context.Background(), reads, admitAsk())
	if got.Verdict != SourceAdmitted || len(reads.written) != 1 {
		t.Fatalf("answer = %+v, written %d", got, len(reads.written))
	}
	rec := reads.written[0]
	want := []artifacts.SourceAdmitted{
		{Name: "broker", Audience: "https://broker.example"},
		{Name: "queue", Grant: "sqs-read", Provider: "aws", Principal: "arn:aws:iam::1:role/r"},
	}
	if len(rec.Table) != 2 || rec.Table[0] != want[0] || rec.Table[1] != want[1] {
		t.Fatalf("table = %+v", rec.Table)
	}
	if rec.Writer != "user:corp:alice" || rec.WriterBinding.Name != "writers" || rec.WriterBinding.Selector != "group:corp:payments" ||
		rec.Save != "sv-01" || rec.BuiltBy != artifacts.SourceBuiltBySave || rec.Orkflow != "ingest" {
		t.Fatalf("record = %+v", rec)
	}
	if !strings.Contains(got.Binding, `allowed by binding writers, subject group:corp:payments`) {
		t.Fatalf("binding line = %q", got.Binding)
	}
}

// A spec that declares nothing an identity covers is admitted and writes
// nothing.
func TestAdmitSourceSpec_ASpecThatDeclaresNothing(t *testing.T) {
	reads := admittingReads(t)
	ask := admitAsk()
	ask.Declared = SourceDeclared{Secrets: []SourceSecretDecl{{Name: "token", Source: "env:TOKEN"}}}
	got := AdmitSourceSpec(context.Background(), reads, ask)
	if got.Verdict != SourceAdmitted || len(reads.written) != 0 {
		t.Fatalf("answer = %+v, written %d", got, len(reads.written))
	}
}

// Each refusal names its cause and the reason a run's admission gives; each
// read not answered is unavailable; nothing is written for either.
func TestAdmitSourceSpec_RefusalsAndUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*admitReads, *SourceAdmitAsk)
		verdict SourceAdmitVerdict
		cause   string
		reason  string
	}{
		{name: "best-effort identity", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Identities[0].Refresh = orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT
		}, verdict: SourceAdmitRefused, cause: AdmitCauseRefresh, reason: "INVALID_ARGUMENT"},
		{name: "best-effort credential", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Credentials = []SourceGrantDecl{{Name: "c", Grant: "sqs-read", Refresh: orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT}}
		}, verdict: SourceAdmitRefused, cause: AdmitCauseRefresh, reason: "INVALID_ARGUMENT"},
		{name: "subject too long", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Source = "o" + strings.Repeat("x", 199)
			a.TrustDomain = strings.Repeat("d", 60)
		}, verdict: SourceAdmitRefused, cause: AdmitCauseSubject, reason: ReasonSubjectTooLong},
		{name: "audience unlisted", change: func(r *admitReads, _ *SourceAdmitAsk) { r.policy.Audiences = []string{"https://other"} },
			verdict: SourceAdmitRefused, cause: AdmitCauseAudience, reason: ReasonNotPermitted},
		{name: "grant gone", change: func(r *admitReads, _ *SourceAdmitAsk) { r.policy.Grants = nil },
			verdict: SourceAdmitRefused, cause: AdmitCauseGrant, reason: "GRANT_NOT_PERMITTED"},
		{name: "grant not for this source", change: func(r *admitReads, a *SourceAdmitAsk) { a.Orkflow, a.Resource.Orkflow = "other", "other" },
			verdict: SourceAdmitRefused, cause: AdmitCauseGrant, reason: "GRANT_NOT_PERMITTED"},
		{name: "secret source not allowed", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Secrets = append(a.Declared.Secrets, SourceSecretDecl{Name: "k", Source: "vault:kv/x"})
			a.AllowedSecrets = []string{"env:*"}
		}, verdict: SourceAdmitRefused, cause: AdmitCauseSecret, reason: ReasonReferenceNotAllowed},
		{name: "a grant secret's source of another provider", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Secrets[0].Source = "vault:kv/queue"
		}, verdict: SourceAdmitRefused, cause: AdmitCauseGrant, reason: provider.ReasonGrantNotPermitted},
		{name: "a grant secret's provider not declared", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Secrets[0].Source = "gcp:queue"
		}, verdict: SourceAdmitRefused, cause: AdmitCauseGrant, reason: provider.ReasonProviderUnknown},
		{name: "a grant secret the provider refuses", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Secrets[0].Source = "aws:nope/queue"
		}, verdict: SourceAdmitRefused, cause: AdmitCauseGrant, reason: provider.ReasonProviderRequestInvalid},
		{name: "a grant secret's ciphertext not base64", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Secrets[0].Ciphertext = "!!"
		}, verdict: SourceAdmitRefused, cause: AdmitCauseGrant, reason: provider.ReasonProviderRequestInvalid},
		{name: "a grant secret allowed_secrets does not admit", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.AllowedSecrets = []string{"aws:other*"}
		}, verdict: SourceAdmitRefused, cause: AdmitCauseSecret, reason: ReasonReferenceNotAllowed},
		{name: "no providers on this engine", change: func(_ *admitReads, a *SourceAdmitAsk) { a.Providers = nil },
			verdict: SourceAdmitUnavailable},
		{name: "writer holds no binding", change: func(r *admitReads, _ *SourceAdmitAsk) { r.access = stillAccessDoc(t) },
			verdict: SourceAdmitRefused, cause: AdmitCauseWriter, reason: "PERMISSION_DENIED"},
		{name: "no source host supports identity", change: func(r *admitReads, _ *SourceAdmitAsk) {
			r.supporting, r.lacking = nil, []string{"orker-b"}
		}, verdict: SourceAdmitRefused, cause: AdmitCausePool, reason: "POOL_NO_IDENTITY_SUPPORT"},
		{name: "another record already written", change: func(r *admitReads, _ *SourceAdmitAsk) { r.writeErr = artifacts.ErrSourceAdmissionConflict },
			verdict: SourceAdmitRefused, cause: AdmitCauseConflict, reason: ReasonNotAdmitted},
		{name: "policy unread", change: func(r *admitReads, _ *SourceAdmitAsk) { r.policyErr = errors.New("down") }, verdict: SourceAdmitUnavailable},
		{name: "access unread", change: func(r *admitReads, _ *SourceAdmitAsk) { r.accessErr = errors.New("down") }, verdict: SourceAdmitUnavailable},
		{name: "inventory unread", change: func(r *admitReads, _ *SourceAdmitAsk) { r.supportErr = errors.New("down") }, verdict: SourceAdmitUnavailable},
		{name: "write unanswered", change: func(r *admitReads, _ *SourceAdmitAsk) { r.writeErr = errors.New("down") }, verdict: SourceAdmitUnavailable},
		{name: "a record there that cannot be read", change: func(r *admitReads, _ *SourceAdmitAsk) { r.writeErr = artifacts.ErrSourceAdmissionUnreadable },
			verdict: SourceAdmitUnavailable},
		{name: "two entries of one name", change: func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Identities = append(a.Declared.Identities, SourceIdentityDecl{Name: "queue", Audience: "https://broker.example"})
		}, verdict: SourceAdmitRefused, cause: AdmitCauseInvalid, reason: "INVALID_ARGUMENT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := admittingReads(t)
			ask := admitAsk()
			tc.change(reads, &ask)
			got := AdmitSourceSpec(context.Background(), reads, ask)
			if got.Verdict != tc.verdict || got.Cause != tc.cause || got.Reason != tc.reason {
				t.Fatalf("answer = %+v; want %v, cause %q, reason %q", got, tc.verdict, tc.cause, tc.reason)
			}
			if tc.verdict != SourceAdmitted && len(reads.written) != 0 && tc.cause != AdmitCauseConflict {
				t.Fatalf("wrote %+v", reads.written)
			}
		})
	}
}

// A pool where some source hosts support identity and some do not is
// admitted with a warning naming the ones that do not; a pool with no source
// host at all is admitted as it is.
func TestAdmitSourceSpec_PoolSupport(t *testing.T) {
	reads := admittingReads(t)
	reads.lacking = []string{"orker-b", "orker-c"}
	got := AdmitSourceSpec(context.Background(), reads, admitAsk())
	if got.Verdict != SourceAdmitted || !strings.Contains(got.Warning, "orker-b") || !strings.Contains(got.Warning, "orker-c") {
		t.Fatalf("mixed pool = %+v", got)
	}
	reads = admittingReads(t)
	reads.supporting = nil
	if got := AdmitSourceSpec(context.Background(), reads, admitAsk()); got.Verdict != SourceAdmitted || got.Warning != "" {
		t.Fatalf("a pool with no source host = %+v", got)
	}
}

// A derived spec's table is a subset of its save's own record's, checked
// before the policy: a widened table, or one a save that wrote no record
// never consented to, is refused table-widened; a grant repointed since the
// save reads as widened, and a grant withdrawn as the grant's refusal. A
// derived spec carries its save's writer and binding.
func TestAdmitSourceSpec_ADerivedSpec(t *testing.T) {
	save := stillRecord(strings.Repeat("b", 64))
	derived := func() SourceAdmitAsk {
		a := admitAsk()
		a.BuiltBy, a.Digest, a.Writer = artifacts.SourceBuiltByHandover, strings.Repeat("c", 64), nil
		rec := save
		a.SaveRecord = &rec
		return a
	}
	reads := admittingReads(t)
	got := AdmitSourceSpec(context.Background(), reads, derived())
	if got.Verdict != SourceAdmitted || len(reads.written) != 1 {
		t.Fatalf("a derived spec within its save = %+v", got)
	}
	if rec := reads.written[0]; rec.Writer != save.Writer || rec.WriterBinding != save.WriterBinding || rec.Save != "sv-01" {
		t.Fatalf("the derived record = %+v", rec)
	}

	for name, tc := range map[string]struct {
		change func(*admitReads, *SourceAdmitAsk)
		cause  string
	}{
		"an identity added": {func(_ *admitReads, a *SourceAdmitAsk) {
			a.Declared.Identities = append(a.Declared.Identities, SourceIdentityDecl{Name: "extra", Audience: "https://broker.example"})
		}, AdmitCauseWidened},
		"a longer lifetime":           {func(_ *admitReads, a *SourceAdmitAsk) { a.Declared.Identities[0].TTLSeconds = 99999 }, AdmitCauseWidened},
		"a save that wrote no record": {func(_ *admitReads, a *SourceAdmitAsk) { a.SaveRecord = nil }, AdmitCauseWidened},
		"a grant repointed": {func(r *admitReads, _ *SourceAdmitAsk) {
			g := r.policy.Grants["sqs-read"]
			g.Principal = "arn:aws:iam::1:role/other"
			r.policy.Grants["sqs-read"] = g
		}, AdmitCauseWidened},
		"a grant withdrawn": {func(r *admitReads, _ *SourceAdmitAsk) { r.policy.Grants = nil }, AdmitCauseGrant},
		"another save's record": {func(_ *admitReads, a *SourceAdmitAsk) {
			other := *a.SaveRecord
			other.Save = "sv-09"
			a.SaveRecord = &other
		}, AdmitCauseSave},
		"another source's record": {func(_ *admitReads, a *SourceAdmitAsk) {
			other := *a.SaveRecord
			other.EventSource = "invoices"
			a.SaveRecord = &other
		}, AdmitCauseSave},
		"a derived record handed as a save's": {func(_ *admitReads, a *SourceAdmitAsk) {
			other := *a.SaveRecord
			other.BuiltBy = artifacts.SourceBuiltByHandover
			a.SaveRecord = &other
		}, AdmitCauseSave},
	} {
		t.Run(name, func(t *testing.T) {
			reads := admittingReads(t)
			reads.policy.Grants = map[string]artifacts.Grant{"sqs-read": stillPolicyAllowing().Grants["sqs-read"]}
			ask := derived()
			tc.change(reads, &ask)
			got := AdmitSourceSpec(context.Background(), reads, ask)
			if got.Verdict != SourceAdmitRefused || got.Cause != tc.cause || len(reads.written) != 0 {
				t.Fatalf("answer = %+v; want refused %s", got, tc.cause)
			}
			if tc.cause == AdmitCauseWidened && (got.Retryable || !strings.Contains(got.Message, "re-save the source")) {
				t.Fatalf("a widened table = %+v; want not retried, saying re-save the source", got)
			}
		})
	}
}

// What AdmitSourceSpec admits from a spec and what SourceStillAllowed reads
// of it agree: a spec declares something exactly when both say so.
func TestDeclaredFromSpec_AgreesWithTheSpec(t *testing.T) {
	for _, secrets := range [][]eventsources.SpecSecret{
		nil,
		{{Name: "t", Source: "env:TOKEN"}},
		{{Name: "q", Source: "vault:kv/q", Grant: "sqs-read"}},
		{{Name: "q", Source: "grant:reader"}},
		{{Name: "t", Source: "env:TOKEN"}, {Name: "q", Source: "vault:kv/q", Grant: "g"}},
	} {
		spec := eventsources.ServiceSpec{Secrets: secrets}
		if got, want := DeclaredFromSpec(spec).Any(), spec.DeclaresIdentity(); got != want {
			t.Errorf("secrets %+v: admitted %t, checked %t", secrets, got, want)
		}
	}
}
