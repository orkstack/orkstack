package identity

import (
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/names"
)

// T-NS-4: a dotted namespace (and a dotted owner) round-trips through both
// subject forms; every other part keeps the plain rule.
func TestSubject_DottedNamespaceAndOwnerRoundTrip(t *testing.T) {
	for _, s := range []Subject{
		{Namespace: "team_a.prod", Orkflow: "deploy", Task: "apply"},
		{Namespace: "team_a.prod", Owner: "platform.core", Orkflow: "deploy_lib", Task: "apply", Grant: "g"},
		{Namespace: "a.json", EventSource: "orders"},
		{Namespace: "team_a.prod", PayloadKeys: true},
	} {
		ork, err := s.Ork()
		if err != nil || !strings.Contains(ork, "team_a.prod") && !strings.Contains(ork, "a.json") {
			t.Fatalf("Ork(%+v) = %q, %v", s, ork, err)
		}
		id, err := s.SPIFFEID("ork.acme.dev")
		if err != nil {
			t.Fatalf("SPIFFEID(%+v): %v", s, err)
		}
		back, domain, err := ParseSPIFFEID(id)
		if err != nil || back != s || domain != "ork.acme.dev" {
			t.Fatalf("round trip of %q = %+v, %q, %v; want %+v", id, back, domain, err, s)
		}
	}
}

func TestSubject_DotsElsewhereAreRefused(t *testing.T) {
	for name, s := range map[string]Subject{
		"orkflow":       {Namespace: "team_a", Orkflow: "de.ploy", Task: "apply"},
		"task":          {Namespace: "team_a", Orkflow: "deploy", Task: "ap.ply"},
		"grant":         {Namespace: "team_a", Orkflow: "deploy", Task: "apply", Grant: "g.r"},
		"event source":  {Namespace: "team_a", EventSource: "or.ders"},
		"empty segment": {Namespace: "team_a..prod", Orkflow: "deploy", Task: "apply"},
		"dot start":     {Namespace: ".a", Orkflow: "deploy", Task: "apply"},
		"owner":         {Namespace: "team_a", Owner: "a..b", Orkflow: "deploy", Task: "apply"},
	} {
		if _, err := s.Ork(); err == nil {
			t.Errorf("%s: a bad dot is refused", name)
		}
	}
	_, err := Subject{Namespace: "team-a", Orkflow: "deploy", Task: "apply"}.Ork()
	if err == nil || !strings.Contains(err.Error(), names.NamespacePattern) {
		t.Errorf("the namespace message states the dotted rule: %v", err)
	}
	_, err = Subject{Namespace: "team_a", Orkflow: "de-ploy", Task: "apply"}.Ork()
	if err == nil || strings.Contains(err.Error(), names.NamespacePattern) || !strings.Contains(err.Error(), names.Pattern) {
		t.Errorf("the orkflow message states the plain rule: %v", err)
	}
}
