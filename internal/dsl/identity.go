package dsl

import (
	"fmt"
	"strings"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/provider"
)

// A task's identities (docs/DSL.md, "Task identity"): each a token for one
// audience, minted for each attempt. Rules 53, 54 and 55 are held here and
// in the awaited, sleeping and composed tasks' own lists.

// MaxIdentitiesPerTask is how many identities one task may declare.
const MaxIdentitiesPerTask = provider.MaxIdentities

// MinIdentityTTLSeconds is the shortest life a task may ask for (rule 59);
// the deployment's identity.token.min_ttl may hold it higher.
const MinIdentityTTLSeconds = provider.MinIdentityTTLSeconds

// MaxAudienceBytes bounds an identity's audience.
const MaxAudienceBytes = provider.MaxAudienceBytes

// MaxIdentityNameBytes bounds an identity's name.
const MaxIdentityNameBytes = provider.MaxIdentityNameBytes

// identityDocument is one entry of a task's identities.
type identityDocument struct {
	Name       string `yaml:"name"`
	Audience   string `yaml:"audience"`
	TTLSeconds *int32 `yaml:"ttl_seconds"`
	// Refresh is required (absent) or best_effort.
	Refresh string `yaml:"refresh"`
}

var refreshWords = map[string]orkstackv1.RefreshPolicy{
	"":            orkstackv1.RefreshPolicy_REFRESH_POLICY_REQUIRED,
	"required":    orkstackv1.RefreshPolicy_REFRESH_POLICY_REQUIRED,
	"best_effort": orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT,
}

// compileIdentities maps a task's identities to the proto.
func compileIdentities(taskIndex int, td taskDocument) ([]*orkstackv1.IdentityRef, error) {
	var out []*orkstackv1.IdentityRef
	for i, d := range td.Identities {
		refresh, ok := refreshWords[d.Refresh]
		if !ok {
			return nil, validationError(fmt.Sprintf("tasks[%d].identities[%d].refresh", taskIndex, i), fmt.Errorf(
				"task %q: identity %q's refresh %q is required or best_effort", td.ID, d.Name, d.Refresh))
		}
		ref := &orkstackv1.IdentityRef{Name: d.Name, Audience: d.Audience, Refresh: refresh}
		if d.TTLSeconds != nil {
			ref.TtlSeconds = *d.TTLSeconds
		}
		out = append(out, ref)
	}
	return out, nil
}

// validateIdentities holds a container task's identities to rule 59, which
// an event source's identities share (provider.IdentitiesRefusal), and to
// rule 61.
func validateIdentities(taskIndex int, task *orkstackv1.Task) error {
	ids := task.GetIdentities()
	if len(ids) == 0 {
		return nil
	}
	// Rule 59: each identity's name, audience, life and refresh policy.
	if r := provider.IdentitiesRefusal(ids); r != nil {
		return validationError(refPath(taskIndex, "identities", r), fmt.Errorf("task %q: %s", task.GetId(), r.Message))
	}
	// Rule 61: every item of a fan-out holds the same identities.
	if task.GetEach() == nil {
		return nil
	}
	for i, id := range ids {
		for _, f := range [...]struct{ field, v string }{{"name", id.GetName()}, {"audience", id.GetAudience()}} {
			if strings.Contains(f.v, "{{") {
				return validationError(fmt.Sprintf("tasks[%d].identities[%d].%s", taskIndex, i, f.field), fmt.Errorf(
					"task %q: a fan-out's identities are the same for every item, so identity %q's %s is not a template", task.GetId(), id.GetName(), f.field))
			}
		}
	}
	return nil
}

// refPath is the path of the entry a shared rule refused, under a task's list.
func refPath(taskIndex int, list string, r *provider.RefRefusal) string {
	if r.Index < 0 {
		return fmt.Sprintf("tasks[%d].%s", taskIndex, list)
	}
	return fmt.Sprintf("tasks[%d].%s[%d].%s", taskIndex, list, r.Index, r.Field)
}

// canonicalIdentities is a task's identities as its canonical form holds
// them, or nil when it declares none.
func canonicalIdentities(t *orkstackv1.Task) []any {
	if len(t.GetIdentities()) == 0 {
		return nil
	}
	out := make([]any, 0, len(t.GetIdentities()))
	for _, id := range t.GetIdentities() {
		out = append(out, map[string]any{
			"name":       id.GetName(),
			"audience":   id.GetAudience(),
			"ttlSeconds": int64(id.GetTtlSeconds()),
			"refresh":    int64(id.GetRefresh()),
		})
	}
	return out
}
