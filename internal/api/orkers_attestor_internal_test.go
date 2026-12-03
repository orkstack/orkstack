package api

import (
	"errors"
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// TestOrkerRow_CarriesTheAttestor: the inventory row carries the attestor
// and principal the Orker reported of its own credential, display only
// (e63-design.md §5 step 6): kubernetes, spiffe or none as reported, unknown
// for an Orker that reported nothing or something else; a principal that is
// not printable or too long is not carried; an Orker that did not answer
// carries neither.
func TestOrkerRow_CarriesTheAttestor(t *testing.T) {
	for _, tc := range []struct {
		name, attestor, principal string
		wantAttestor              string
		wantPrincipal             string
	}{
		{"kubernetes", "kubernetes", "service:cluster:system:serviceaccount:gpu:orker#6f1c", "kubernetes", "service:cluster:system:serviceaccount:gpu:orker#6f1c"},
		{"spiffe", "spiffe", "service:spire:spiffe://orkers.acme.dev/orker/main/o1", "spiffe", "service:spire:spiffe://orkers.acme.dev/orker/main/o1"},
		{"not attested", "none", "serviceaccount:orker-edge", "none", "serviceaccount:orker-edge"},
		{"an Orker from before E63", "", "", "unknown", ""},
		{"an attestor no release knows", "tpm", "x", "unknown", "x"},
		{"a principal with a control character", "none", "service:a\x1b[2Jb", "none", ""},
		{"a principal too long", "none", "service:" + strings.Repeat("a", 300), "none", ""},
		{"a principal that is not UTF-8", "none", "service:\xff", "none", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := orkerRow(engine.OrkerPresence{Identity: "o1"}, &orkstackv1.DescribeOrkerResult{OrkerId: "o1",
				EngineAttestor: tc.attestor, PrincipalId: tc.principal}, nil)
			if row.GetAttestor() != tc.wantAttestor || row.GetPrincipalId() != tc.wantPrincipal {
				t.Fatalf("row attestor %q principal %q; want %q and %q", row.GetAttestor(), row.GetPrincipalId(),
					tc.wantAttestor, tc.wantPrincipal)
			}
		})
	}
	row := orkerRow(engine.OrkerPresence{Identity: "o1"}, nil, errors.New("did not answer"))
	if row.GetAttestor() != "" || row.GetPrincipalId() != "" {
		t.Fatalf("an Orker that did not answer carries %q and %q: not measured is never a value",
			row.GetAttestor(), row.GetPrincipalId())
	}
}

// TestOrkerRow_CarriesTheCredentialCordon: an Orker cordoned because the
// engine refuses its credential says so on its row, beside its cordon.
func TestOrkerRow_CarriesTheCredentialCordon(t *testing.T) {
	refused := &orkstackv1.CredentialRefused{Reason: "the engine refuses this Orker's credential at pool \"gpu\": not attested (ORKER_NOT_ATTESTED)"}
	row := orkerRow(engine.OrkerPresence{Identity: "o1"}, &orkstackv1.DescribeOrkerResult{OrkerId: "o1", Cordoned: true, CredentialRefused: refused}, nil)
	if !row.GetCordoned() || row.GetCredentialRefused().GetReason() != refused.GetReason() {
		t.Fatalf("row %v; want the credential cordon carried", row)
	}
}
