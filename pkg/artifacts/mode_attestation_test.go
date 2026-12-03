package artifacts_test

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

var modeAt = time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)

func preE63Record() artifacts.ModeRecord {
	return artifacts.ModeRecord{Mode: artifacts.AuthModeEnforce, RaisedAt: modeAt, UpdatedAt: modeAt.Add(time.Hour), UpdatedBy: "engine ork-0"}
}

func gpuMember(rung string) *artifacts.OrkerAttestationMember {
	return &artifacts.OrkerAttestationMember{Rung: rung, Digest: "9c1e03b7a4d2f851", RaisedAt: modeAt,
		Pools: map[string][]artifacts.AttestedSubject{"gpu": {{
			Kind: "kubernetes", Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker",
			Issuer: "https://oidc.prod-east.acme.dev", Audience: "https://ork.acme.dev/orker",
			PodNamespaces: []string{"orkstack-gpu"}, MaxLifetime: "10m"}}}}
}

// TestModeRecord_OrkerAttestationMember: the member round-trips; a record
// without it encodes exactly the bytes a release before E63 wrote, so
// lowering to off leaves a pre-E63 record (e63-design.md §5, §9.2).
func TestModeRecord_OrkerAttestationMember(t *testing.T) {
	golden, err := os.ReadFile("testdata/mode-record-pre-e63.golden")
	if err != nil {
		t.Fatal(err)
	}
	if without := mustEncode(t, preE63Record()); !bytes.Equal(without, golden) {
		t.Fatalf("a record without the member:\n%s\nwant the pre-E63 bytes:\n%s", without, golden)
	}
	for _, rung := range []string{artifacts.OrkerAttestationObserve, artifacts.OrkerAttestationEnforce} {
		r := preE63Record()
		r.OrkerAttestation = gpuMember(rung)
		body := mustEncode(t, r)
		if !strings.Contains(string(body), `"orker_attestation"`) || !strings.Contains(string(body), `"pod_namespaces"`) {
			t.Fatalf("%s: the member is not in the bytes:\n%s", rung, body)
		}
		got, err := artifacts.DecodeModeRecord(body)
		if err != nil {
			t.Fatalf("%s: decode: %v", rung, err)
		}
		m, want := got.OrkerAttestation, r.OrkerAttestation.Pools["gpu"][0]
		if m == nil || m.Rung != rung || m.Digest != "9c1e03b7a4d2f851" || !m.RaisedAt.Equal(modeAt) || len(m.Pools["gpu"]) != 1 ||
			m.Pools["gpu"][0].Subject != want.Subject || m.Pools["gpu"][0].MaxLifetime != "10m" ||
			len(m.Pools["gpu"][0].PodNamespaces) != 1 {
			t.Fatalf("%s: round trip = %+v", rung, m)
		}
	}
}

// TestModeRecord_RefusesAMemberItCannotRead: a member this build cannot read
// makes the record unreadable, never "no member", so an engine refuses to
// start over it rather than read attestation as off; the encoder refuses the
// same member.
func TestModeRecord_RefusesAMemberItCannotRead(t *testing.T) {
	for name, edit := range map[string]func(m *artifacts.OrkerAttestationMember){
		"rung off":                  func(m *artifacts.OrkerAttestationMember) { m.Rung = "off" },
		"an unknown rung":           func(m *artifacts.OrkerAttestationMember) { m.Rung = "paranoid" },
		"no pool":                   func(m *artifacts.OrkerAttestationMember) { m.Pools = nil },
		"an invalid pool":           func(m *artifacts.OrkerAttestationMember) { m.Pools["GPU!"] = m.Pools["gpu"] },
		"a pool of none":            func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"] = nil },
		"an unknown kind":           func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].Kind = "tpm" },
		"no subject":                func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].Subject = "" },
		"no issuer":                 func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].Issuer = "" },
		"no audience":               func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].Audience = "" },
		"a malformed digest":        func(m *artifacts.OrkerAttestationMember) { m.Digest = "9C1E" },
		"a malformed life":          func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].MaxLifetime = "ten" },
		"no raised_at":              func(m *artifacts.OrkerAttestationMember) { m.RaisedAt = time.Time{} },
		"spiffe with pod ns":        func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].Kind = "spiffe" },
		"kubernetes, no pod ns":     func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].PodNamespaces = nil },
		"kubernetes, an invalid ns": func(m *artifacts.OrkerAttestationMember) { m.Pools["gpu"][0].PodNamespaces = []string{"Bad NS"} },
	} {
		r := withMember()
		edit(r.OrkerAttestation)
		if _, err := artifacts.EncodeModeRecord(r); err == nil {
			t.Errorf("%s: encoded", name)
		}
		if _, err := artifacts.DecodeModeRecord(forgeMember(t, r.OrkerAttestation)); !errors.Is(err, artifacts.ErrModeRecordUnreadable) {
			t.Errorf("%s: decode = %v; want ErrModeRecordUnreadable", name, err)
		}
	}
	unknown := strings.Replace(string(mustEncode(t, withMember())), `"rung"`, `"teleport": true, "rung"`, 1)
	if _, err := artifacts.DecodeModeRecord([]byte(unknown)); !errors.Is(err, artifacts.ErrModeRecordUnreadable) {
		t.Errorf("an unknown member key = %v; want ErrModeRecordUnreadable", err)
	}
}

func withMember() artifacts.ModeRecord {
	r := preE63Record()
	r.OrkerAttestation = gpuMember(artifacts.OrkerAttestationEnforce)
	return r
}

func mustEncode(t *testing.T, r artifacts.ModeRecord) []byte {
	t.Helper()
	body, err := artifacts.EncodeModeRecord(r)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// forgeMember is a valid record holding m written around the encoder's
// checks, as a record written by hand or by another build would hold it.
func forgeMember(t *testing.T, m *artifacts.OrkerAttestationMember) []byte {
	t.Helper()
	var record map[string]jsontext.Value
	if err := json.Unmarshal(mustEncode(t, preE63Record()), &record); err != nil {
		t.Fatal(err)
	}
	member, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	record["orker_attestation"] = member
	body, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	return body
}
