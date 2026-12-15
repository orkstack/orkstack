package triggers

import "testing"

func TestRegistration_NamespaceMayHoldDotsOrkflowMayNot(t *testing.T) {
	ok := Registration{Namespace: "team_a.prod", OrkflowName: "deploy"}
	if err := ok.Validate(); err != nil {
		t.Fatalf("a dotted namespace: %v", err)
	}
	for _, r := range []Registration{
		{Namespace: "team_a..prod", OrkflowName: "deploy"},
		{Namespace: "team_a.prod", OrkflowName: "de.ploy"},
		{Namespace: "team_a.prod", OrkflowName: "deploy", Name: "my.trigger"},
	} {
		if err := r.Validate(); err == nil {
			t.Errorf("%+v must be refused", r)
		}
	}
	s := NewMemoryStore()
	if _, err := s.List(t.Context(), "team_a.prod", ""); err != nil {
		t.Fatalf("List in a dotted namespace: %v", err)
	}
}
