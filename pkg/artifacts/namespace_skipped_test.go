package artifacts

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// A stored namespace document whose key fails the namespace rule (one written
// by an earlier release, `team-a`) is skipped by a listing, and each skip is
// said once, naming its key.
func TestStoredNamespaceNames_WarnOnceForEachSkippedKey(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	keys := []string{
		NamespacePrefix + "/team_a" + namespaceSuffix,
		NamespacePrefix + "/team-b" + namespaceSuffix,
		NamespacePrefix + "/readme.txt", // not ours: silently foreign
	}
	got := namespaceNamesFromKeys(keys)
	if len(got) != 1 || got[0] != "team_a" {
		t.Fatalf("names = %v, want [team_a]", got)
	}
	line := logged.String()
	if strings.Count(line, "namespace document skipped") != 1 || !strings.Contains(line, "team-b") || strings.Contains(line, "readme") {
		t.Fatalf("log = %q, want one warning naming team-b only", line)
	}
}

// ValidateNamespaceSpec's refusals carry the settings key they are about, so
// a caller never has to read it back out of the message.
func TestValidateNamespaceSpec_RefusalNamesItsField(t *testing.T) {
	for _, tc := range []struct {
		name  string
		allow []string
		def   string
		want  string
	}{
		{"allowed", []string{"budget-x"}, "", "allowed_pools"},
		{"default", nil, "default-pool", "default_pool"},
		{"allowed2", []string{"allowed-pools"}, "", "allowed_pools"},
	} {
		err := ValidateNamespaceSpec(namespaceWithPools(tc.allow, tc.def))
		var spec *NamespaceSpecError
		if !errors.As(err, &spec) || spec.Field != tc.want || !errors.Is(err, ErrInvalidNamespace) {
			t.Errorf("%s: err = %v, want a NamespaceSpecError for %q wrapping ErrInvalidNamespace", tc.name, err, tc.want)
		}
	}
}

func namespaceWithPools(allowed []string, def string) *orkstackv1.Namespace {
	return &orkstackv1.Namespace{Name: "team_a", AllowedPools: allowed, DefaultPool: def}
}

// A grant written the v0.4.0 way is refused with its snake spelling.
func TestCheckPolicy_AHyphenatedGrantNameIsOfferedItsSnakeSpelling(t *testing.T) {
	why := checkPolicy(NamespacePolicy{Grants: map[string]Grant{"deploy-prod": {Provider: "aws", Principal: "arn", Orkflows: []string{"x"}}}})
	if !strings.Contains(why, `grant name "deploy-prod" is not a name`) || !strings.Contains(why, "write it deploy_prod") {
		t.Fatalf("checkPolicy = %q, want the grant name quoted with the snake spelling", why)
	}
}
