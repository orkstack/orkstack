package authz_test

import (
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"

	"github.com/orkstack/orkstack/internal/authz"
)

// A dotted namespace is a namespace in a scope, and a scope covers exactly the
// namespace it names: team_a.prod inherits nothing from team_a.
func TestParseScope_DottedNamespace(t *testing.T) {
	for s, want := range map[string]authz.ScopeKind{
		"namespace:team_a.prod":            authz.ScopeNamespace,
		"orkflow:team_a.prod/notify_block": authz.ScopeOrkflow,
		"namespace:a.json":                 authz.ScopeNamespace,
	} {
		got, err := authz.ParseScope(s)
		if err != nil || got.Kind != want || got.String() != s {
			t.Errorf("ParseScope(%q) = %+v, %v", s, got, err)
		}
	}
	for _, s := range []string{"namespace:a..b", "namespace:.a", "namespace:a.", "orkflow:team_a.prod/notify.block", "orkflow:a..b/x", "pool:a.b", "namespace:a-b"} {
		if _, err := authz.ParseScope(s); err == nil {
			t.Errorf("ParseScope(%q) accepted a scope it must refuse", s)
		}
	}
}

// A pool scope holds the pool rule, hint included, and refuses the suffix
// OrkStack reserves; a binding naming the v0.4.0 role spelling is offered
// the snake one.
func TestParseScope_PoolRule(t *testing.T) {
	for s, want := range map[string]string{
		"pool:build-x":                      "write it build_x",
		"pool:x__internal_session_creation": "OrkStack reserves",
		"pool:a.b":                          "not a name",
	} {
		if _, err := authz.ParseScope(s); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseScope(%q) = %v, want it to say %q", s, err, want)
		}
	}
	if _, err := authz.ParseScope("pool:build_x"); err != nil {
		t.Errorf("ParseScope(pool:build_x) = %v", err)
	}
}

func TestCompileConfiguration_OrkerPoolRule(t *testing.T) {
	for pool, want := range map[string]string{"build-x": "write it build_x", "x__internal_session_creation": "OrkStack reserves"} {
		_, err := authz.CompileConfiguration(authz.Configuration{Orkers: []authz.OrkerEntry{{Subject: "user:idp:x", Pool: pool}}})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("CompileConfiguration(pool %q) = %v, want it to say %q", pool, err, want)
		}
	}
}

func TestCompile_ABindingNamingAHyphenatedRoleIsOfferedTheSnakeSpelling(t *testing.T) {
	doc := &orkstackv1.AccessDocument{SchemaVersion: 1, Bindings: []*orkstackv1.Binding{
		{Name: "b", Role: "namespace-admin", Scope: "namespace:team_a", Subjects: []string{"user:idp:x"}},
	}}
	_, err := authz.Compile(doc, nil, time.Now())
	if err == nil || !strings.Contains(err.Error(), "write it namespace_admin") {
		t.Fatalf("Compile = %v, want the refusal to offer namespace_admin", err)
	}
}
