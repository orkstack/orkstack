package authz

import "testing"

// A dot implies no hierarchy: a scope covers exactly the namespace it names.
func TestScopeCovers_ADotImpliesNoHierarchy(t *testing.T) {
	parent, err := ParseScope("namespace:team_a")
	if err != nil {
		t.Fatal(err)
	}
	if parent.covers(Resource{Namespace: "team_a.prod"}) {
		t.Error("namespace:team_a must not cover team_a.prod")
	}
	child, err := ParseScope("namespace:team_a.prod")
	if err != nil {
		t.Fatal(err)
	}
	if !child.covers(Resource{Namespace: "team_a.prod"}) || child.covers(Resource{Namespace: "team_a"}) {
		t.Error("namespace:team_a.prod covers team_a.prod alone")
	}
}
