package accessdoc_test

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/accessdoc"
)

func role(name string, perms ...string) *orkstackv1.Role {
	return &orkstackv1.Role{Name: name, Permissions: perms}
}

func binding(name, role, scope string, subjects ...string) *orkstackv1.Binding {
	return &orkstackv1.Binding{Name: name, Role: role, Scope: scope, Subjects: subjects}
}

// steps renders a plan's steps as "ACTION KIND name", in order.
func steps(p accessdoc.Plan) []string {
	out := make([]string, 0, len(p.Steps))
	for _, s := range p.Steps {
		out = append(out, fmt.Sprintf("%s %s %s",
			strings.TrimPrefix(s.GetAction().String(), "AUTOMATION_ACTION_"),
			strings.TrimPrefix(s.GetKind().String(), "ACCESS_OBJECT_KIND_"), s.GetName()))
	}
	return out
}

func TestPlan_CreatesUpdatesAndKeeps(t *testing.T) {
	stored := &orkstackv1.AccessDocument{
		Roles:    []*orkstackv1.Role{role("kept", "run.read"), role("changed", "run.read")},
		Bindings: []*orkstackv1.Binding{binding("same", "kept", "namespace:a", "user:x:y"), {Name: "pinned", Role: "kept", Scope: "namespace:b", Subjects: []string{"user:x:y"}, ScopeId: "ns-1"}},
	}
	authored := &orkstackv1.AccessDocument{
		Roles:    []*orkstackv1.Role{role("kept", "run.read"), role("changed", "run.read", "run.submit"), role("new", "orkflow.read")},
		Bindings: []*orkstackv1.Binding{binding("same", "kept", "namespace:a", "user:x:y"), binding("pinned", "kept", "namespace:b", "user:x:y"), binding("added", "new", "namespace:a", "group:x:g")},
		Disabled: []string{"user:x:bad"},
	}
	p, err := accessdoc.PlanAccess(stored, authored, accessdoc.Options{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"UNCHANGED ROLE kept", "UPDATE ROLE changed", "CREATE ROLE new",
		"UNCHANGED BINDING same", "UNCHANGED BINDING pinned", "CREATE BINDING added",
		"CREATE DISABLED_PRINCIPAL user:x:bad",
	}
	if got := steps(p); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("steps\n%v\nwant\n%v", got, want)
	}
	// An unchanged binding keeps its pin: no step of the plan writes it.
	if p.Steps[4].GetRequest() != nil {
		t.Fatal("an unchanged binding has a request")
	}
	// The update carries the whole role, and names what changes.
	up := p.Steps[1]
	if got := up.GetUpdateRole().GetRole(); !proto.Equal(got, role("changed", "run.read", "run.submit")) || up.GetUpdateRole().GetEtag() != "" {
		t.Fatalf("update request = %v", up.GetUpdateRole())
	}
	if len(up.GetChanges()) != 1 || up.GetChanges()[0].GetField() != "permissions" {
		t.Fatalf("changes = %v", up.GetChanges())
	}
	if !proto.Equal(p.Steps[6].GetSetPrincipalDisabled(), &orkstackv1.SetPrincipalDisabledRequest{PrincipalId: "user:x:bad", Disabled: true}) {
		t.Fatalf("disable request = %v", p.Steps[6].GetSetPrincipalDisabled())
	}
	// The document the plan would store keeps the stored pin.
	if got := p.Target.GetBindings()[1].GetScopeId(); got != "ns-1" {
		t.Fatalf("the target's pin = %q", got)
	}
}

func TestPlan_UndeclaredIsKeptOrPruned(t *testing.T) {
	stored := &orkstackv1.AccessDocument{
		Roles:           []*orkstackv1.Role{role("old", "run.read")},
		Bindings:        []*orkstackv1.Binding{binding("old-binding", "old", "namespace:a", "user:x:y")},
		ServiceAccounts: []*orkstackv1.ServiceAccount{{Name: "old-bot"}},
		Disabled:        []string{"user:x:old"},
	}
	kept, err := accessdoc.PlanAccess(stored, &orkstackv1.AccessDocument{}, accessdoc.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := steps(kept); fmt.Sprint(got) != fmt.Sprint([]string{"UNDECLARED ROLE old", "UNDECLARED SERVICE_ACCOUNT old-bot",
		"UNDECLARED BINDING old-binding", "UNDECLARED DISABLED_PRINCIPAL user:x:old"}) {
		t.Fatalf("without prune: %v", got)
	}
	pruned, err := accessdoc.PlanAccess(stored, &orkstackv1.AccessDocument{}, accessdoc.Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	// A binding goes before the role it uses; an enable comes last.
	want := []string{"DELETE BINDING old-binding", "DELETE ROLE old", "DELETE SERVICE_ACCOUNT old-bot", "DELETE DISABLED_PRINCIPAL user:x:old"}
	if got := steps(pruned); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("with prune: %v, want %v", got, want)
	}
	if !proto.Equal(pruned.Steps[3].GetSetPrincipalDisabled(), &orkstackv1.SetPrincipalDisabledRequest{PrincipalId: "user:x:old"}) {
		t.Fatalf("enable request = %v", pruned.Steps[3].GetSetPrincipalDisabled())
	}
	if len(pruned.Target.GetRoles())+len(pruned.Target.GetBindings())+len(pruned.Target.GetServiceAccounts())+len(pruned.Target.GetDisabled()) != 0 {
		t.Fatalf("the pruned target keeps %v", pruned.Target)
	}
}

func TestPlan_RepinAndStalePins(t *testing.T) {
	stored := &orkstackv1.AccessDocument{
		Bindings: []*orkstackv1.Binding{
			{Name: "stale", Role: "viewer", Scope: "namespace:a", Subjects: []string{"user:x:y"}, ScopeId: "ns-old"},
			{Name: "fresh", Role: "viewer", Scope: "namespace:b", Subjects: []string{"user:x:y"}, ScopeId: "ns-b"},
		},
	}
	authored := &orkstackv1.AccessDocument{Bindings: []*orkstackv1.Binding{
		binding("stale", "viewer", "namespace:a", "user:x:y"), binding("fresh", "viewer", "namespace:b", "user:x:y"),
	}}
	opts := accessdoc.Options{Stale: map[string]bool{"stale": true}}
	p, err := accessdoc.PlanAccess(stored, authored, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := steps(p); fmt.Sprint(got) != fmt.Sprint([]string{"UNCHANGED BINDING stale", "UNCHANGED BINDING fresh"}) {
		t.Fatalf("steps %v", got)
	}
	if len(p.Warnings) != 1 || !strings.Contains(p.Warnings[0], "orkctl access apply --repin stale") {
		t.Fatalf("warnings = %v; want the stale pin named with its command", p.Warnings)
	}
	// A warning is not in the digest: the plan with no stale pin digests the same.
	quiet, _ := accessdoc.PlanAccess(stored, authored, accessdoc.Options{})
	if accessdoc.Digest(p.Steps) != accessdoc.Digest(quiet.Steps) {
		t.Fatal("a stale pin's warning changed the digest")
	}

	opts.Repin = []string{"stale"}
	repinned, err := accessdoc.PlanAccess(stored, authored, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := steps(repinned); fmt.Sprint(got) != fmt.Sprint([]string{"UPDATE BINDING stale", "UNCHANGED BINDING fresh"}) {
		t.Fatalf("steps %v", got)
	}
	if !repinned.Steps[0].GetUpdateBinding().GetRepin() || len(repinned.Warnings) != 0 {
		t.Fatalf("repin step %v, warnings %v", repinned.Steps[0], repinned.Warnings)
	}
	for name, repin := range map[string][]string{"an undeclared binding": {"nope"}, "a deployment binding": {"deploy"}} {
		stored := proto.Clone(stored).(*orkstackv1.AccessDocument)
		authored := proto.Clone(authored).(*orkstackv1.AccessDocument)
		stored.Bindings = append(stored.Bindings, binding("deploy", "viewer", "deployment", "user:x:y"))
		authored.Bindings = append(authored.Bindings, binding("deploy", "viewer", "deployment", "user:x:y"))
		if _, err := accessdoc.PlanAccess(stored, authored, accessdoc.Options{Repin: repin}); err == nil {
			t.Errorf("repin of %s: no error", name)
		}
	}
}

func TestPlan_ServiceAccountKeys(t *testing.T) {
	pem := "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"
	stored := &orkstackv1.AccessDocument{ServiceAccounts: []*orkstackv1.ServiceAccount{
		{Name: "bot", Keys: []*orkstackv1.ServiceAccountKey{{Kid: "k1", PublicKeyPem: pem}}},
	}}
	// The same key, without its kid and with its PEM's final newline gone,
	// is the same key.
	same := &orkstackv1.AccessDocument{ServiceAccounts: []*orkstackv1.ServiceAccount{
		{Name: "bot", Keys: []*orkstackv1.ServiceAccountKey{{PublicKeyPem: strings.TrimSpace(pem)}}},
	}}
	p, err := accessdoc.PlanAccess(stored, same, accessdoc.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := steps(p); fmt.Sprint(got) != fmt.Sprint([]string{"UNCHANGED SERVICE_ACCOUNT bot"}) {
		t.Fatalf("steps %v", got)
	}
	other := &orkstackv1.AccessDocument{ServiceAccounts: []*orkstackv1.ServiceAccount{
		{Name: "bot", Keys: []*orkstackv1.ServiceAccountKey{{PublicKeyPem: "-----BEGIN PUBLIC KEY-----\nBBBB\n-----END PUBLIC KEY-----\n"}}},
	}}
	p, err = accessdoc.PlanAccess(stored, other, accessdoc.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := steps(p); fmt.Sprint(got) != fmt.Sprint([]string{"UPDATE SERVICE_ACCOUNT bot"}) {
		t.Fatalf("steps %v", got)
	}
	// One key swapped for another is a change a reviewer sees, and one the
	// digest holds: a plan reviewed with one key does not install another.
	ch := p.Steps[0].GetChanges()
	if len(ch) != 1 || ch[0].GetField() != "keys" || ch[0].GetBefore() == ch[0].GetAfter() {
		t.Fatalf("changes %v; want the keys named, before and after differing", ch)
	}
	third := &orkstackv1.AccessDocument{ServiceAccounts: []*orkstackv1.ServiceAccount{
		{Name: "bot", Keys: []*orkstackv1.ServiceAccountKey{{PublicKeyPem: "-----BEGIN PUBLIC KEY-----\nCCCC\n-----END PUBLIC KEY-----\n"}}},
	}}
	q, err := accessdoc.PlanAccess(stored, third, accessdoc.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if accessdoc.Digest(p.Steps) == accessdoc.Digest(q.Steps) {
		t.Fatal("two plans installing different keys digest the same")
	}
}

// TestDigest: the actionable steps decide it, in order; an unchanged or
// undeclared step, a note and a warning do not.
func TestDigest(t *testing.T) {
	stored := &orkstackv1.AccessDocument{Roles: []*orkstackv1.Role{role("a", "run.read"), role("b", "run.read")}}
	nothing, _ := accessdoc.PlanAccess(stored, stored, accessdoc.Options{})
	undeclared, _ := accessdoc.PlanAccess(stored, &orkstackv1.AccessDocument{}, accessdoc.Options{})
	if accessdoc.Digest(nothing.Steps) != accessdoc.Digest(undeclared.Steps) {
		t.Fatal("non-actionable steps changed the digest")
	}
	changed, _ := accessdoc.PlanAccess(stored, &orkstackv1.AccessDocument{Roles: []*orkstackv1.Role{role("a", "run.read", "run.submit"), role("b", "run.read")}}, accessdoc.Options{})
	if accessdoc.Digest(changed.Steps) == accessdoc.Digest(nothing.Steps) {
		t.Fatal("an update left the digest as it was")
	}
	// The write each step would send is held too, not only what the plan
	// prints of it: two plans that print alike and send different requests
	// differ.
	a := []*orkstackv1.AccessStep{{Action: orkstackv1.AutomationAction_AUTOMATION_ACTION_CREATE, Name: "bot",
		Request: &orkstackv1.AccessStep_CreateServiceAccount{CreateServiceAccount: &orkstackv1.CreateServiceAccountRequest{
			ServiceAccount: &orkstackv1.ServiceAccount{Name: "bot", Keys: []*orkstackv1.ServiceAccountKey{{PublicKeyPem: "A"}}}}}}}
	b := proto.Clone(a[0]).(*orkstackv1.AccessStep)
	b.GetCreateServiceAccount().GetServiceAccount().GetKeys()[0].PublicKeyPem = "B"
	if accessdoc.Digest(a) == accessdoc.Digest([]*orkstackv1.AccessStep{b}) {
		t.Fatal("two steps sending different requests digest the same")
	}
	if d := accessdoc.Digest(nothing.Steps); !strings.HasPrefix(d, "sha256:") || len(d) != len("sha256:")+64 {
		t.Fatalf("digest %q", d)
	}
}
