package provider

import (
	"strings"
	"testing"
)

// Each name refusal quotes the value and offers the snake spelling.
func TestNames_AHyphenIsRefusedWithTheSnakeSpelling(t *testing.T) {
	for _, tc := range []struct {
		site string
		err  error
		want string
	}{
		{"credential", ValidCredentialName("db-login"), `credential name "db-login" is not a name`},
		{"grant", ValidGrantName("deploy-prod"), `grant name "deploy-prod" is not a name`},
		{"params key", ValidParamsShape(map[string]string{"ttl-hours": "1"}), `params key "ttl-hours" is not a name`},
	} {
		snake := strings.ReplaceAll(strings.Split(tc.want, `"`)[1], "-", "_")
		if tc.err == nil || !strings.Contains(tc.err.Error(), tc.want) || !strings.Contains(tc.err.Error(), "write it "+snake) {
			t.Errorf("%s: error = %v, want %q and \"write it %s\"", tc.site, tc.err, tc.want, snake)
		}
	}
}
