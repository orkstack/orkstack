package api

import (
	"testing"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestSourcesUnavailable: event sources are on by default (DF-2), and a
// deployment that lacks what they need says why, by the first prerequisite
// it lacks: the feature, a release, authentication; and, where those hold,
// that sources declaring identities cannot run here. A deployment that has
// all of them says nothing.
func TestSourcesUnavailable(t *testing.T) {
	const identityWhy = "event_sources.readmit (5m) plus the hold-down check's worst case is above two thirds of identity.token.min_ttl"
	for _, c := range []struct {
		name       string
		reasons    sourcePrereqs
		wantReason string
	}{
		{"off", sourcePrereqs{enabled: false, buildID: "b1", enforcing: true}, eventsources.ReasonDisabled},
		{"no release", sourcePrereqs{enabled: true, enforcing: true}, eventsources.ReasonRequireVersioning},
		{"not authenticated", sourcePrereqs{enabled: true, buildID: "b1"}, eventsources.ReasonRequireAuthentication},
		{"the feature before a release", sourcePrereqs{buildID: ""}, eventsources.ReasonDisabled},
		{"a release before authentication", sourcePrereqs{enabled: true}, eventsources.ReasonRequireVersioning},
		{"identities only", sourcePrereqs{enabled: true, buildID: "b1", enforcing: true, identity: identityWhy}, eventsources.ReasonSourceIdentityUnavailable},
		{"what runs first", sourcePrereqs{enabled: true, buildID: "", enforcing: true, identity: identityWhy}, eventsources.ReasonRequireVersioning},
		{"everything", sourcePrereqs{enabled: true, buildID: "b1", enforcing: true}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			reason, message := c.reasons.unavailable()
			if reason != c.wantReason || (reason == "") != (message == "") {
				t.Fatalf("%q, %q; want %q with a sentence", reason, message, c.wantReason)
			}
			if reason == eventsources.ReasonSourceIdentityUnavailable && message != "sources that declare identities cannot run here: "+identityWhy {
				t.Fatalf("message %q does not name the bound", message)
			}
		})
	}
}
