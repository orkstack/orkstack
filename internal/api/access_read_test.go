package api

import (
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
)

func TestExplainAccess(t *testing.T) {
	_, h := accessWriter(t)
	ctx := asAlice(authn.ModeEnforce)
	explain := func(principal, perm, ns, orkflow string) (*orkstackv1.ExplainAccessResponse, error) {
		resp, err := h.ExplainAccess(ctx, connect.NewRequest(&orkstackv1.ExplainAccessRequest{
			PrincipalId: principal, Permission: perm, Namespace: ns, Orkflow: orkflow}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}
	allowed, err := explain("user:corp:nina", "orkflow.delete", "payments", "deploy")
	if err != nil {
		t.Fatal(err)
	}
	if allowed.GetDecision() != orkstackv1.AccessDecision_ACCESS_DECISION_ALLOWED || allowed.GetGrantedBy().GetBinding() != "payments-admins" ||
		allowed.GetGrantedBy().GetMatch() != orkstackv1.BindingMatch_BINDING_MATCH_GRANTED || allowed.GetReason() != "" || allowed.GetAccessRevision() == 0 {
		t.Fatalf("explain nina = %v; want allowed by payments-admins", allowed)
	}
	denied, err := explain("user:corp:bob", "orkflow.delete", "payments", "")
	if err != nil {
		t.Fatal(err)
	}
	if denied.GetDecision() != orkstackv1.AccessDecision_ACCESS_DECISION_DENIED || denied.GetReason() != "NO_BINDING" || denied.GetGrantedBy() != nil || denied.GetExplanation() == "" {
		t.Fatalf("explain bob = %v; want denied, NO_BINDING", denied)
	}
	var sawNina bool
	for _, c := range denied.GetConsidered() {
		if c.GetBinding() == "payments-admins" {
			sawNina = c.GetMatch() == orkstackv1.BindingMatch_BINDING_MATCH_SUBJECT_DIFFERS
		}
	}
	if !sawNina {
		t.Fatalf("considered = %v; want payments-admins as a subject that differs", denied.GetConsidered())
	}
	for name, req := range map[string][4]string{
		"an unknown permission":                         {"user:corp:nina", "orkflow.teleport", "payments", ""},
		"a malformed principal":                         {"nina", "orkflow.delete", "payments", ""},
		"an Orkflow with no namespace is the default's": {"user:corp:nina", "orkflow.delete", "", "deploy"},
	} {
		_, err := explain(req[0], req[1], req[2], req[3])
		if name == "an Orkflow with no namespace is the default's" {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s = %v; want invalid_argument", name, err)
		}
	}
}

func TestAccessRevisions_HistoryFollowsTheChainFromTheHead(t *testing.T) {
	_, h := accessWriter(t)
	ctx := asAlice(authn.ModeEnforce)
	for _, name := range []string{"one", "two", "three"} {
		etag, _ := etagOf(t, h)
		if _, err := h.CreateRole(ctx, connect.NewRequest(&orkstackv1.CreateRoleRequest{Etag: etag,
			Role: &orkstackv1.Role{Name: name, Permissions: []string{"run.read"}}})); err != nil {
			t.Fatal(err)
		}
	}
	_, head := etagOf(t, h)
	var got []int64
	token := ""
	for page := 0; page < 5; page++ {
		resp, err := h.ListAccessRevisions(ctx, connect.NewRequest(&orkstackv1.ListAccessRevisionsRequest{PageSize: 2, PageToken: token}))
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range resp.Msg.GetRevisions() {
			got = append(got, r.GetRevision())
			if r.GetSha256() == "" || r.GetWrittenAt() == nil {
				t.Fatalf("revision %v lacks its digest or instant", r)
			}
		}
		if token = resp.Msg.GetNextPageToken(); token == "" {
			break
		}
	}
	if len(got) != int(head) || got[0] != head || got[len(got)-1] != 1 {
		t.Fatalf("history = %v; want %d revisions, newest first, from %d down to 1", got, head, head)
	}
	one, err := h.GetAccessRevision(ctx, connect.NewRequest(&orkstackv1.GetAccessRevisionRequest{Revision: head - 1}))
	if err != nil {
		t.Fatal(err)
	}
	if one.Msg.GetRevision().GetRevision() != head-1 || len(one.Msg.GetDocument().GetRoles()) != 2 || one.Msg.GetRevision().GetChange() != "create role two" {
		t.Fatalf("revision %d = %v", head-1, one.Msg)
	}
	if _, err := h.GetAccessRevision(ctx, connect.NewRequest(&orkstackv1.GetAccessRevisionRequest{Revision: head + 5})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("a revision past the head = %v; want not_found", err)
	}
	if _, err := h.ListAccessRevisions(ctx, connect.NewRequest(&orkstackv1.ListAccessRevisionsRequest{PageToken: "garbage"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("a malformed page token = %v; want invalid_argument", err)
	}
}

// TestExplainMatch_NamesEveryOne: every reason a binding did or did not grant
// has a value of its own on the wire, and none is left for nothing.
func TestExplainMatch_NamesEveryOne(t *testing.T) {
	named := map[orkstackv1.BindingMatch]authz.Match{}
	for m := authz.MatchGranted; m <= authz.MatchAttestationUnknown; m++ {
		on, ok := explainMatch[m]
		if _, twice := named[on]; !ok || on == orkstackv1.BindingMatch_BINDING_MATCH_UNSPECIFIED || twice {
			t.Errorf("match %d is %v on the wire", m, on)
		}
		named[on] = m
	}
	if want := len(orkstackv1.BindingMatch_name) - 1; len(named) != want || len(explainMatch) != want {
		t.Errorf("%d of %d values are answered, by %d rows", len(named), want, len(explainMatch))
	}
}

// TestExplainAccess_AttestedPool: ExplainAccess says the rule of an attested
// pool in words: under enforce a static Orker is denied ORKER_NOT_ATTESTED;
// under observe it is allowed and told enforce would refuse it; a pod known
// by its id alone is explained as its issuer attests it, beside "an id alone
// cannot show it", never "not attested" (e63-design.md §3.3, §4.2).
func TestExplainAccess_AttestedPool(t *testing.T) {
	explain := func(mode authz.AttestationMode, principal string) *orkstackv1.ExplainAccessResponse {
		t.Helper()
		s, h := accessWriter(t)
		configured, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"user:corp:alice"}, OrkerAttestation: mode,
			Orkers: []authz.OrkerEntry{
				{Subject: "claims:cluster:sub=system:serviceaccount:gpu:orker", Pool: "gpu", Attested: "kubernetes"},
				{Subject: "serviceaccount:orker-static", Pool: "gpu"}}})
		if err != nil {
			t.Fatal(err)
		}
		s.access.Configured = configured
		s.access.Policies.configured = configured
		resp, err := h.ExplainAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.ExplainAccessRequest{
			PrincipalId: principal, Permission: string(authz.PermTaskResultCommit), Pool: "gpu"}))
		if err != nil {
			t.Fatal(err)
		}
		return resp.Msg
	}
	denied := explain(authz.AttestationEnforce, "serviceaccount:orker-static")
	if denied.GetDecision() != orkstackv1.AccessDecision_ACCESS_DECISION_DENIED || denied.GetReason() != authz.ReasonOrkerNotAttested ||
		!strings.Contains(denied.GetExplanation(), "attested") {
		t.Errorf("enforce, static = %v", denied)
	}
	observed := explain(authz.AttestationObserve, "serviceaccount:orker-static")
	if observed.GetDecision() != orkstackv1.AccessDecision_ACCESS_DECISION_ALLOWED ||
		observed.GetGrantedBy().GetMatch() != orkstackv1.BindingMatch_BINDING_MATCH_ORKER_UNATTESTED_OBSERVED ||
		!strings.Contains(observed.GetExplanation(), "would be refused under enforce") {
		t.Errorf("observe, static = %v", observed)
	}
	byID := explain(authz.AttestationEnforce, "service:cluster:system:serviceaccount:gpu:orker#u1")
	if byID.GetDecision() != orkstackv1.AccessDecision_ACCESS_DECISION_ALLOWED ||
		byID.GetGrantedBy().GetMatch() != orkstackv1.BindingMatch_BINDING_MATCH_ATTESTATION_UNKNOWN ||
		!strings.Contains(byID.GetExplanation(), "an id alone cannot show it") || strings.Contains(byID.GetExplanation(), "not attested") {
		t.Errorf("enforce, a pod by id = %v", byID)
	}
}
