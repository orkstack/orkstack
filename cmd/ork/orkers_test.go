package main

import (
	"strings"
	"testing"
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
