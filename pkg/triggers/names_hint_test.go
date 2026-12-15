package triggers_test

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/triggers"
)

// A name written the v0.4.0 way is refused with the spelling to write instead.
func TestTriggers_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	if err := triggers.ValidateName("my-hook"); err == nil || !strings.Contains(err.Error(), "write it my_hook") {
		t.Errorf("ValidateName(my-hook) = %v, want it to offer my_hook", err)
	}
	for field, reg := range map[string]triggers.Registration{
		"orkflow_name": {Namespace: "payments", OrkflowName: "my-flow"},
		"namespace":    {Namespace: "team-a", OrkflowName: "flow"},
	} {
		want := "write it my_flow"
		if field == "namespace" {
			want = "write it team_a"
		}
		if err := reg.Validate(); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Validate(%s hyphenated) = %v, want it to offer %q", field, err, want)
		}
	}
}
