package api

import (
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/accessdoc"
	"github.com/orkstack/orkstack/internal/authn"
)

const accessHeader = "apiVersion: orkstack/v1\nkind: Access\n"

// applyAccessPlan sends a plan's requests in order, each with the etag the
// step before it answered, as orkctl access apply does.
func applyAccessPlan(t *testing.T, h accessHandler, plan *orkstackv1.PlanAccessResponse) {
	t.Helper()
	ctx := asAlice(authn.ModeEnforce)
	etag := plan.GetEtag()
	for _, s := range plan.GetSteps() {
		var err error
		switch r := s.GetRequest().(type) {
		case nil:
			continue
		case *orkstackv1.AccessStep_CreateRole:
			r.CreateRole.Etag = etag
			var resp *connect.Response[orkstackv1.CreateRoleResponse]
			if resp, err = h.CreateRole(ctx, connect.NewRequest(r.CreateRole)); err == nil {
				etag = resp.Msg.GetEtag()
			}
		case *orkstackv1.AccessStep_CreateBinding:
			r.CreateBinding.Etag = etag
			var resp *connect.Response[orkstackv1.CreateBindingResponse]
			if resp, err = h.CreateBinding(ctx, connect.NewRequest(r.CreateBinding)); err == nil {
				etag = resp.Msg.GetEtag()
			}
		case *orkstackv1.AccessStep_DeleteBinding:
			r.DeleteBinding.Etag = etag
			var resp *connect.Response[orkstackv1.DeleteBindingResponse]
			if resp, err = h.DeleteBinding(ctx, connect.NewRequest(r.DeleteBinding)); err == nil {
				etag = resp.Msg.GetEtag()
			}
		case *orkstackv1.AccessStep_SetPrincipalDisabled:
			r.SetPrincipalDisabled.Etag = etag
			var resp *connect.Response[orkstackv1.SetPrincipalDisabledResponse]
			if resp, err = h.SetPrincipalDisabled(ctx, connect.NewRequest(r.SetPrincipalDisabled)); err == nil {
				etag = resp.Msg.GetEtag()
			}
		default:
			t.Fatalf("the test sends no %T", r)
		}
		if err != nil {
			t.Fatalf("%s: %v", s.GetSummary(), err)
		}
	}
}

func planAccess(t *testing.T, h accessHandler, yaml string, prune bool) *orkstackv1.PlanAccessResponse {
	t.Helper()
	resp, err := h.PlanAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.PlanAccessRequest{Yaml: yaml, Prune: prune}))
	if err != nil {
		t.Fatalf("PlanAccess: %v", err)
	}
	return resp.Msg
}

func actionable(plan *orkstackv1.PlanAccessResponse) []string {
	var out []string
	for _, s := range plan.GetSteps() {
		if accessdoc.Actionable(s.GetAction()) {
			out = append(out, s.GetSummary())
		}
	}
	return out
}

// TestPlanAccess_ApplyThenExportPlansNothing: a plan's requests, sent in
// order with the etag each answers, store the document; its export plans no
// step and digests as "no changes".
func TestPlanAccess_ApplyThenExportPlansNothing(t *testing.T) {
	_, h := accessWriter(t)
	doc := accessHeader + `roles:
  - name: release-manager
    permissions:
      - orkflow.read
      - orkflow.promote
bindings:
  - name: admins
    role: admin
    scope: deployment
    subjects:
      - user:corp:alice
  - name: payments-admins
    role: namespace-admin
    scope: namespace:payments
    subjects:
      - user:corp:nina
  - name: releases
    role: release-manager
    scope: namespace:payments
    subjects:
      - group:corp:release
disabled:
  - user:corp:mallory
`
	plan := planAccess(t, h, doc, false)
	if len(plan.GetIssues()) != 0 {
		t.Fatalf("issues: %v", plan.GetIssues())
	}
	if got := actionable(plan); len(got) != 3 || plan.GetEtag() == "" || !strings.HasPrefix(plan.GetPlanDigest(), "sha256:") {
		t.Fatalf("steps %v, etag %q, digest %q", got, plan.GetEtag(), plan.GetPlanDigest())
	}
	applyAccessPlan(t, h, plan)

	export, err := h.ExportAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.ExportAccessRequest{}))
	if err != nil {
		t.Fatalf("ExportAccess: %v", err)
	}
	again := planAccess(t, h, export.Msg.GetYaml(), true)
	if got := actionable(again); len(got) != 0 || len(again.GetIssues()) != 0 {
		t.Fatalf("the export plans %v, issues %v\n%s", got, again.GetIssues(), export.Msg.GetYaml())
	}
	if again.GetPlanDigest() != accessdoc.Digest(nil) {
		t.Fatal("no changes does not digest as no changes")
	}
}

// TestPlanAccess_IssuesStopThePlan: a document that does not read, or that
// would store a document the engine refuses, answers ERROR issues and no
// digest; a binding at an Orkflow that may not exist yet is no issue.
// sendable says whether any step of the plan carries a write a client could
// send.
func sendable(plan *orkstackv1.PlanAccessResponse) bool {
	for _, s := range plan.GetSteps() {
		if s.GetRequest() != nil {
			return true
		}
	}
	return false
}

func TestPlanAccess_IssuesStopThePlan(t *testing.T) {
	_, h := accessWriter(t)
	for name, tc := range map[string]struct{ doc, want string }{
		"not a document":       {"kind: Orkflow\n", "apiVersion"},
		"an unknown key":       {accessHeader + "bindings:\n  - name: b\n    scope_id: x\n", "scope_id"},
		"an unknown role":      {accessHeader + "bindings:\n  - name: b\n    role: nope\n    scope: namespace:payments\n    subjects:\n      - user:corp:x\n", "nope"},
		"an unknown namespace": {accessHeader + "bindings:\n  - name: b\n    role: viewer\n    scope: namespace:nowhere\n    subjects:\n      - user:corp:x\n", "nowhere"},
	} {
		t.Run(name, func(t *testing.T) {
			plan := planAccess(t, h, tc.doc, false)
			if len(plan.GetIssues()) == 0 || plan.GetIssues()[0].GetSeverity() != orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_ERROR ||
				!strings.Contains(plan.GetIssues()[0].GetMessage(), tc.want) || plan.GetPlanDigest() != "" || sendable(plan) {
				t.Fatalf("issues %v, digest %q, steps %v; want an ERROR naming %q, no digest and no step a client could send",
					plan.GetIssues(), plan.GetPlanDigest(), plan.GetSteps(), tc.want)
			}
		})
	}
	later := accessHeader + "bindings:\n  - name: b\n    role: viewer\n    scope: orkflow:payments/later\n    subjects:\n      - user:corp:x\n"
	plan := planAccess(t, h, later, false)
	if len(plan.GetIssues()) != 0 || plan.GetPlanDigest() == "" {
		t.Fatalf("an Orkflow that may not exist yet: issues %v, digest %q", plan.GetIssues(), plan.GetPlanDigest())
	}
	if _, err := h.PlanAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.PlanAccessRequest{Yaml: later, Repin: []string{"nope"}})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("a repin of an undeclared binding = %v; want invalid_argument", err)
	}
}

// TestPlanAccess_WarnsOfTheCallersOwnAccess: a prune that deletes a binding
// the caller holds a role by, or the caller's own service account, says so
// in the plan, before an apply could stop partway for want of it.
func TestPlanAccess_WarnsOfTheCallersOwnAccess(t *testing.T) {
	_, h := accessWriter(t)
	keep := accessHeader + "bindings:\n  - name: payments-admins\n    role: namespace-admin\n    scope: namespace:payments\n    subjects:\n      - user:corp:nina\n"
	plan := planAccess(t, h, keep, true)
	found := false
	for _, w := range plan.GetWarnings() {
		if strings.Contains(w, `binding "admins"`) && strings.Contains(w, "user:corp:alice") {
			found = true
		}
	}
	if !found {
		t.Fatalf("warnings %v; want the deleted binding alice holds a role by named", plan.GetWarnings())
	}
	// A binding changed so that it no longer names the caller is said too.
	narrowed := accessHeader + "bindings:\n  - name: admins\n    role: admin\n    scope: deployment\n    subjects:\n      - user:corp:nina\n"
	found = false
	for _, w := range planAccess(t, h, narrowed, false).GetWarnings() {
		found = found || strings.Contains(w, `binding "admins", which this plan changes`)
	}
	if !found {
		t.Fatal("a binding narrowed away from the caller is not warned of")
	}
	// Without prune nothing is deleted, and nothing is said of it.
	for _, w := range planAccess(t, h, keep, false).GetWarnings() {
		if strings.Contains(w, "user:corp:alice") {
			t.Fatalf("a plan that deletes nothing warns %q", w)
		}
	}
}
