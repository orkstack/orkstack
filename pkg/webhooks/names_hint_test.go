package webhooks_test

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/webhooks"
)

// A scope or name written the v0.4.0 way is refused with the spelling to
// write instead.
func TestWebhooks_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	for _, tc := range []struct{ namespace, orkflow, task, want string }{
		{"team-a", "", "", "write it team_a"},
		{"team_a", "my-flow", "", "write it my_flow"},
		{"team_a", "flow", "my-task", "write it my_task"},
	} {
		err := webhooks.ValidateScope(tc.namespace, tc.orkflow, tc.task, []webhooks.Event{webhooks.EventTaskFailed})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ValidateScope(%q, %q, %q) = %v, want it to offer %q", tc.namespace, tc.orkflow, tc.task, err, tc.want)
		}
	}
	if err := webhooks.ValidateName("etl-loader", "team_a"); err == nil || !strings.Contains(err.Error(), "write it etl_loader") {
		t.Errorf("ValidateName(etl-loader) = %v, want it to offer etl_loader", err)
	}
}
