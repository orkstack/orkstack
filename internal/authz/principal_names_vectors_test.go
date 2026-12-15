package authz_test

import (
	"encoding/json/v2"
	"os"
	"testing"

	"github.com/orkstack/orkstack/internal/authz"
)

// The principal rules answer the vectors pkg/names shares with the UI's test.
func TestPrincipalNames_AnswerTheSharedVectors(t *testing.T) {
	raw, err := os.ReadFile("../../pkg/names/testdata/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Rule   string   `json:"rule"`
		Accept []string `json:"accept"`
		Refuse []string `json:"refuse"`
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	check := map[string]func(string) error{"issuerName": authz.ValidIssuerName, "serviceAccountName": authz.ValidServiceAccountName}
	seen := 0
	for _, v := range vectors {
		fn, ok := check[v.Rule]
		if !ok {
			continue
		}
		seen++
		for _, in := range v.Accept {
			if err := fn(in); err != nil {
				t.Errorf("%s must accept %q: %v", v.Rule, in, err)
			}
		}
		for _, in := range v.Refuse {
			if fn(in) == nil {
				t.Errorf("%s must refuse %q", v.Rule, in)
			}
		}
	}
	if seen != 2 {
		t.Errorf("the vectors hold %d principal rules, want 2", seen)
	}
	rules := authz.PrincipalNameRules()
	if len(rules) != 2 || rules[0].Name != "issuerName" || rules[0].MaxBytes != 32 || rules[1].Name != "serviceAccountName" || rules[1].MaxBytes != 200 {
		t.Errorf("PrincipalNameRules() = %+v", rules)
	}
}
