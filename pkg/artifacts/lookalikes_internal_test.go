package artifacts

import (
	"regexp"
	"testing"
)

// T3 (E158): the minted ids and foreign names that only look like names keep
// the grammar they had before names became snake_case.
func TestLookalikes_KeepTheirOwnGrammar(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		re     *regexp.Regexp
		accept []string
		refuse []string
	}{
		{"runIDKey", runIDKey, []string{"ork-0a1b", "ork-1758790021000000000-4"}, []string{"Ork-1", "-a", ""}},
		{"saveIDPattern", saveIDPattern, []string{"0a-b", "abc-123"}, []string{"-a", "a_b", ""}},
		{"executionIDPattern", executionIDPattern, []string{"0A-b", "abc-123"}, []string{"a_b", "a b", ""}},
		{"podNamespacePattern", podNamespacePattern, []string{"kube-system", "a"}, []string{"a_b", "-a", "a-"}},
	}
	for _, tc := range cases {
		for _, s := range tc.accept {
			if !tc.re.MatchString(s) {
				t.Errorf("%s refuses %q, which it accepted before", tc.name, s)
			}
		}
		for _, s := range tc.refuse {
			if tc.re.MatchString(s) {
				t.Errorf("%s accepts %q, which it refused before", tc.name, s)
			}
		}
	}
}
