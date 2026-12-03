package main

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
)

const testOrkers = `orkers:
  - subject: cert:spiffe://acme.dev/orker/gpu-*
    pool: gpu
  - subject: serviceaccount:orker-main
    pool: main
    orker_ids: any
`

func TestAuthFromEnv_Orkers(t *testing.T) {
	c, err := authFromEnv(lookupFrom(map[string]string{"ORK_AUTH_ORKERS": testOrkers}))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.orkers) != 2 || c.orkers[0].Pool != "gpu" || c.orkers[0].OrkerIDsAny || !c.orkers[1].OrkerIDsAny {
		t.Fatalf("orkers = %+v", c.orkers)
	}
	for name, doc := range map[string]string{
		"orker_ids other than any":  "orkers:\n  - subject: serviceaccount:o\n    pool: main\n    orker_ids: some\n",
		"an unknown key":            "orkers:\n  - subject: serviceaccount:o\n    pool: main\n    hosts: all\n",
		"a subject that is not one": "orkers:\n  - subject: robot\n    pool: main\n",
		"a pool that is not one":    "orkers:\n  - subject: serviceaccount:o\n    pool: Main!\n",
		"a second document":         "orkers: []\n---\norkers: []\n",
		"a merge key":               "base: &b {pool: main}\norkers:\n  - <<: *b\n    subject: serviceaccount:o\n",
	} {
		if _, err := authFromEnv(lookupFrom(map[string]string{"ORK_AUTH_ORKERS": doc})); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

const testAttestingIssuers = `issuers:
  spire:
    issuer: https://spire.acme.dev
    kind: service
    attests: spiffe
    spiffe_id_prefix: spiffe://orkers.acme.dev/orker/
    dedicated: true
    audiences:
      - https://ork.acme.dev/orker
    algorithms:
      - ES256
    max_lifetime: 10m
`

const testAttestedOrkers = `orkers:
  - subject: claims:spire:sub=spiffe://orkers.acme.dev/orker/main/*
    pool: main
    attested: spiffe
  - subject: serviceaccount:orker-edge
    pool: edge
`

// TestAuthFromEnv_AttestedOrkers: auth.orkers' attested: is read, held to
// §4.1's boot refusals against auth.issuers, and compiled for the
// authenticator; a pool bound otherwise is unchanged.
func TestAuthFromEnv_AttestedOrkers(t *testing.T) {
	env := map[string]string{"ORK_AUTH_MODE": "enforce", "ORK_AUTH_ISSUERS": testAttestingIssuers, "ORK_AUTH_ORKERS": testAttestedOrkers}
	c, err := authFromEnv(lookupFrom(env))
	if err != nil {
		t.Fatal(err)
	}
	if c.orkers[0].Attested != "spiffe" || c.orkers[1].Attested != "" || len(c.attested["spire"]) != 1 {
		t.Fatalf("orkers %+v, attested %v", c.orkers, c.attested)
	}
	for name, orkers := range map[string]string{
		"an attestor no issuer declares": "orkers:\n  - subject: claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1\n    pool: main\n    attested: kubernetes\n",
		"a kind outside the set":         "orkers:\n  - subject: claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1\n    pool: main\n    attested: tpm\n",
		"with orker_ids: any":            "orkers:\n  - subject: claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1\n    pool: main\n    attested: spiffe\n    orker_ids: any\n",
		"outside the prefix":             "orkers:\n  - subject: claims:spire:sub=spiffe://orkers.acme.dev/other/*\n    pool: main\n    attested: spiffe\n",
	} {
		env["ORK_AUTH_ORKERS"] = orkers
		if _, err := authFromEnv(lookupFrom(env)); err == nil || !strings.Contains(err.Error(), "attested") {
			t.Errorf("%s: %v; want a refusal naming attested", name, err)
		}
	}
}

func FuzzParseOrkers(f *testing.F) {
	f.Add(testOrkers)
	f.Add(testAttestedOrkers)
	f.Add("orkers:\n  - subject: claims:spire:sub=spiffe://orkers.acme.dev/orker/main/o1\n    pool: main\n    attested: tpm\n")
	f.Add("orkers:\n  - subject: claims:spire:sub=x\n    pool: main\n    attested: spiffe\n    orker_ids: any\n")
	f.Add("orkers: []\n")
	f.Add("orkers:\n  - subject: user:corp:x\n    pool: p\n    orker_ids: any\n")
	f.Fuzz(func(t *testing.T, doc string) {
		entries, err := parseOrkers([]byte(doc))
		if err != nil {
			return
		}
		// Whatever parses compiles: each entry is a subject and a pool.
		for _, e := range entries {
			if e.Subject == "" || e.Pool == "" {
				t.Fatalf("parsed an entry with no subject or pool: %+v", e)
			}
			if e.Attested != "" && (e.Attested != "kubernetes" && e.Attested != "spiffe" || e.OrkerIDsAny) {
				t.Fatalf("parsed an attested: entry §4.1 refuses: %+v", e)
			}
		}
	})
}

// TestAuthFromEnv_OrkerAttestation: auth.orker_attestation is off, observe
// or enforce, off by default; it needs auth.mode observe or enforce, and
// enforce needs auth.mode enforce; boot refuses anything else, naming the
// setting (e63-design.md §5).
func TestAuthFromEnv_OrkerAttestation(t *testing.T) {
	if c, err := authFromEnv(lookupFrom(nil)); err != nil || c.orkerAttestation != authz.AttestationOff {
		t.Fatalf("default = %q, %v; want off", c.orkerAttestation, err)
	}
	for _, tc := range []struct{ mode, rung, refused string }{
		{"observe", "observe", ""},
		{"enforce", "observe", ""},
		{"enforce", "enforce", ""},
		{"asserted", "off", ""},
		{"asserted", "observe", "auth.mode observe or enforce"},
		{"observe", "enforce", "auth.mode enforce"},
		{"enforce", "loud", "off, observe or enforce"},
	} {
		c, err := authFromEnv(lookupFrom(map[string]string{"ORK_AUTH_MODE": tc.mode, "ORK_AUTH_ORKER_ATTESTATION": tc.rung}))
		if tc.refused == "" {
			if err != nil || string(c.orkerAttestation) != tc.rung {
				t.Errorf("mode %s, %s: %q, %v", tc.mode, tc.rung, c.orkerAttestation, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "auth.orker_attestation (ORK_AUTH_ORKER_ATTESTATION)") || !strings.Contains(err.Error(), tc.refused) {
			t.Errorf("mode %s, %s: %v; want a refusal naming the setting and %q", tc.mode, tc.rung, err, tc.refused)
		}
	}
}

// TestEngineDescription_SaysItsAttestation: an engine says the digest of the
// attestation member its configuration compiles, at off too; the rung and the
// attested entries change it, and an engine compiles the member it would
// record (e63-design.md §5).
func TestEngineDescription_SaysItsAttestation(t *testing.T) {
	describe := func(env map[string]string) (engine.EngineDescription, authConfig) {
		t.Helper()
		c, err := authFromEnv(lookupFrom(env))
		if err != nil {
			t.Fatal(err)
		}
		return engineDescription(config{auth: c}), c
	}
	off, offCfg := describe(nil)
	if len(off.AttestDigest) != engine.ConfigDigestLen || offCfg.attestMember != nil {
		t.Fatalf("an engine at off says %+v and compiles %+v; want a digest and no member", off, offCfg.attestMember)
	}
	attesting := map[string]string{"ORK_AUTH_MODE": "enforce", "ORK_AUTH_ISSUERS": testAttestingIssuers, "ORK_AUTH_ORKERS": testAttestedOrkers}
	digests := map[string]string{}
	for _, rung := range []string{"off", "observe", "enforce"} {
		env := maps.Clone(attesting)
		env["ORK_AUTH_ORKER_ATTESTATION"] = rung
		d, c := describe(env)
		if len(d.AttestDigest) != engine.ConfigDigestLen {
			t.Fatalf("%s: %+v", rung, d)
		}
		digests[rung] = d.AttestDigest
		if rung == "off" {
			if c.attestMember != nil {
				t.Errorf("off compiles a member: %+v", c.attestMember)
			}
			continue
		}
		if m := c.attestMember; m == nil || m.Rung != rung || m.Digest != d.AttestDigest || len(m.Pools["main"]) != 1 || m.Pools["edge"] != nil {
			t.Errorf("%s compiles %+v", rung, m)
		}
	}
	if digests["off"] == digests["observe"] || digests["observe"] == digests["enforce"] || digests["off"] == off.AttestDigest {
		t.Errorf("digests %v (and %s with no entry) do not tell the configurations apart", digests, off.AttestDigest)
	}
}

// TestAuthFromEnv_RefusesAnAttestationMemberOverTheRecordsBound: a
// configuration whose member would not fit in the mode record refuses to
// boot, naming the setting (e63-design.md §5).
func TestAuthFromEnv_RefusesAnAttestationMemberOverTheRecordsBound(t *testing.T) {
	var b strings.Builder
	b.WriteString("orkers:\n")
	for i := range 400 {
		fmt.Fprintf(&b, "  - subject: claims:spire:sub=spiffe://orkers.acme.dev/orker/main/orker-with-a-long-name-%04d\n    pool: main\n    attested: spiffe\n", i)
	}
	_, err := authFromEnv(lookupFrom(map[string]string{"ORK_AUTH_MODE": "enforce", "ORK_AUTH_ORKER_ATTESTATION": "observe",
		"ORK_AUTH_ISSUERS": testAttestingIssuers, "ORK_AUTH_ORKERS": b.String()}))
	if err == nil || !strings.Contains(err.Error(), "ORK_AUTH_ORKERS") || !strings.Contains(err.Error(), "mode record") {
		t.Fatalf("a member over the record's bound = %v; want a refusal naming auth.orkers and the mode record", err)
	}
	// The same entries at off record nothing, so nothing is refused.
	if _, err := authFromEnv(lookupFrom(map[string]string{"ORK_AUTH_MODE": "enforce",
		"ORK_AUTH_ISSUERS": testAttestingIssuers, "ORK_AUTH_ORKERS": b.String()})); err != nil {
		t.Fatalf("off: %v", err)
	}
}

// TestAuthConfig_ReservedAudiences: auth.public_url and every attesting
// issuer's audience are reserved; another issuer's audience is not
// (e63-design.md seam 7).
func TestAuthConfig_ReservedAudiences(t *testing.T) {
	c, err := authFromEnv(lookupFrom(map[string]string{"ORK_AUTH_MODE": "enforce", "ORK_AUTH_ISSUERS": testAttestingIssuers,
		"ORK_AUTH_PUBLIC_URL": "https://ork.acme.dev"}))
	if err != nil {
		t.Fatal(err)
	}
	got := c.reservedAudiences()
	if len(got) != 2 || got[0] != "https://ork.acme.dev" || got[1] != "https://ork.acme.dev/orker" {
		t.Fatalf("reserved = %v", got)
	}
}
