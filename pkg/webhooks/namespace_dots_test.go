package webhooks

import "testing"

func TestValidateScope_DottedNamespaceOnly(t *testing.T) {
	if err := ValidateScope("team_a.prod", "deploy", "", nil); err != nil {
		t.Fatalf("a dotted namespace scope: %v", err)
	}
	for _, c := range [][3]string{
		{"team_a..prod", "", ""},
		{"team_a", "de.ploy", ""},
		{"team_a", "deploy", "bu.ild"},
	} {
		if err := ValidateScope(c[0], c[1], c[2], []Event{"RUN_SUCCEEDED"}); err == nil {
			t.Errorf("scope %v must be refused", c)
		}
	}
	if err := ValidateName("my.hook", "team_a.prod"); err == nil {
		t.Error("a webhook's name holds no dot")
	}
	if err := ValidateName("my_hook", "team_a.prod"); err != nil {
		t.Errorf("a name in a dotted namespace: %v", err)
	}
}
