package spiretest

import (
	"strings"
	"testing"
	"time"
)

// TestImageFrom: each pin file names one digest-pinned image of its own
// repository.
func TestImageFrom(t *testing.T) {
	const digest = "@sha256:ff546f4c62dafc479a0cd79eae9a7b6df2975754d75efd31706098e0d7548837"
	for name, tc := range map[string]struct {
		pin  pin
		data string
		ok   bool
	}{
		"server":          {serverPin, "# c\nghcr.io/spiffe/spire-server:1.16.0" + digest, true},
		"agent":           {agentPin, "ghcr.io/spiffe/spire-agent:1.16.0" + digest, true},
		"helper":          {helperPin, "ghcr.io/spiffe/spiffe-helper:0.12.1" + digest, true},
		"a tag alone":     {serverPin, "ghcr.io/spiffe/spire-server:1.16.0", false},
		"the agent's pin": {serverPin, "ghcr.io/spiffe/spire-agent:1.16.0" + digest, false},
		"no image":        {helperPin, "# nothing", false},
	} {
		if _, err := tc.pin.from(tc.data); (err == nil) != tc.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestConfigs: the server signs JWT-SVIDs with the issuer given and the life
// asked, attests agents by join token; the agent attests workloads by uid; the
// helper writes the SVID for the audience and the bundle.
func TestConfigs(t *testing.T) {
	o := Options{SVIDTTL: 30 * time.Second}.withDefaults()
	for conf, wants := range map[string][]string{
		serverConf(o): {`jwt_issuer = "` + DefaultIssuer + `"`, `default_jwt_svid_ttl = "30s"`, `NodeAttestor "join_token"`, `trust_domain = "orkstack.test"`},
		agentConf(o):  {`WorkloadAttestor "unix"`, `socket_path = "/sockets/agent.sock"`},
		helperConf(o): {`jwt_audience = "orkstack-test"`, `jwt_svid_file_name = "svid.jwt"`, `jwt_bundle_file_name = "bundle.json"`, `daemon_mode = true`},
	} {
		for _, want := range wants {
			if !strings.Contains(conf, want) {
				t.Errorf("no %s in\n%s", want, conf)
			}
		}
	}
	if strings.Contains(serverConf(Options{}.withDefaults()), "default_jwt_svid_ttl") {
		t.Error("a TTL is set where none was asked")
	}
}

func TestAuthorityID(t *testing.T) {
	id, err := authorityID([]byte("Prepared JWT authority:\n  Authority ID: 9f1c2ab0d3\n  Expires at: 2026-12-03\n"))
	if err != nil || id != "9f1c2ab0d3" {
		t.Errorf("%q %v", id, err)
	}
	// As spire-server 1.16.0 answers `localauthority jwt prepare`.
	if id, err := authorityID([]byte("Prepared JWT authority:\n  Authority ID: mekIJ0X2LfJRzoQV9GsrLt5NTuJZc2UW\n  Expires at: 2026-12-03 03:27:44 +0000 UTC\n")); err != nil || id != "mekIJ0X2LfJRzoQV9GsrLt5NTuJZc2UW" {
		t.Errorf("1.16.0's prepare: %q %v", id, err)
	}
	if _, err := authorityID([]byte("nothing")); err == nil {
		t.Error("an answer with no id gave one")
	}
	shown := "Active JWT authority:\n  Authority ID: aa11\nPrepared JWT authority:\n  Authority ID: bb22\n"
	if id, err := authorityIn(shown, "Prepared"); err != nil || id != "bb22" {
		t.Errorf("prepared: %q %v", id, err)
	}
	if id, err := authorityIn(shown, "Active"); err != nil || id != "aa11" {
		t.Errorf("active: %q %v", id, err)
	}
	// A section with no id never takes the next section's.
	if id, err := authorityIn("Active JWT authority:\n  No active JWT authority found\nPrepared JWT authority:\n  Authority ID: bb22\n", "Active"); err == nil {
		t.Errorf("an empty Active section gave %q", id)
	}
}
