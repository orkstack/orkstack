package main

import (
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const refusedReason = "the engine refused this Orker's credential at pool build (ORKER_NOT_ATTESTED)"

// credentialRefusedFleet holds an Orker only its refused credential cordons,
// and one an operator's cordon holds beside it.
func credentialRefusedFleet() *scriptedFleet {
	refused := func() *orkstackv1.CredentialRefused {
		return &orkstackv1.CredentialRefused{Reason: refusedReason, Since: timestamppb.New(cordonedAt.Add(time.Minute))}
	}
	return &scriptedFleet{
		presence: []engine.OrkerPresence{
			{Identity: "orker-both", LastSeen: fleetSeen},
			{Identity: "orker-ref", LastSeen: fleetSeen},
		},
		described: map[string]*orkstackv1.DescribeOrkerResult{
			"orker-both": {OrkerId: "orker-both", Pool: "build", Cordoned: true, CordonReason: "patching",
				CordonedAt: timestamppb.New(cordonedAt), CredentialRefused: refused()},
			"orker-ref": {OrkerId: "orker-ref", Pool: "build", Cordoned: true, CredentialRefused: refused()},
		},
		failures: map[string]error{},
		script:   map[string][]*orkstackv1.DescribeOrkerResult{},
	}
}

// TestOrkerList_SaysARefusedCredentialHolds: the list names the cause in
// STATE, and a note under the table says what the engine answered, since
// when, and that the cordon lifts by itself; an Orker only its credential
// holds is not listed as an operator's (e63-design.md §4.3).
func TestOrkerList_SaysARefusedCredentialHolds(t *testing.T) {
	f := newOrkerFixture(t, credentialRefusedFleet())
	out := f.run("orker", "list").requireExit(t, exitOK).stdout
	for _, want := range []string{
		"cordoned (credential refused)",
		"cordoned (operator; credential refused)",
		"cordoned themselves because the engine refuses their credential",
		"  orker-ref: " + refusedReason + ", since 2026-09-22T08:53:10Z",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("orker list lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "orker-ref: \"") {
		t.Errorf("an Orker its credential alone holds is listed as an operator's cordon:\n%s", out)
	}
}

// TestOrkerGet_SaysARefusedCredentialHolds: orker get names the refusal, since
// when, and how it ends.
func TestOrkerGet_SaysARefusedCredentialHolds(t *testing.T) {
	f := newOrkerFixture(t, credentialRefusedFleet())
	out := f.run("orker", "get", "orker-ref").requireExit(t, exitOK).stdout
	for _, want := range []string{
		"cordoned (credential refused)",
		"credential refused", refusedReason,
		"refused since", "2026-09-22T08:53:10Z",
		"by itself once the engine accepts its credential at three checks in a row",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("orker get lacks %q:\n%s", want, out)
		}
	}
}

// TestOrkerUncordon_SaysARefusedCredentialStillHolds: clearing the operator's
// cordon does not put back to work an Orker its credential still holds.
func TestOrkerUncordon_SaysARefusedCredentialStillHolds(t *testing.T) {
	f := newOrkerFixture(t, credentialRefusedFleet())
	out := f.run("orker", "uncordon", "orker-both").requireExit(t, exitOK).stdout
	if strings.Contains(out, "accepting work again") || !strings.Contains(out, "while the engine refuses its credential") {
		t.Fatalf("uncordon while the credential is refused said:\n%s", out)
	}
}

// TestOrkerDrain_StopsWhenOnlyARefusedCredentialIsLeft: an operator's
// uncordon in the middle of a drain ends it while only the credential holds,
// which lifts by itself, and never calls the Orker drained.
func TestOrkerDrain_StopsWhenOnlyARefusedCredentialIsLeft(t *testing.T) {
	useFakeDrainClock(t, drainStart, 5*time.Second)
	refusedOnly := drainStep(1, 0, true)
	refusedOnly.CordonReason, refusedOnly.CordonedAt = "", nil
	refusedOnly.CredentialRefused = &orkstackv1.CredentialRefused{Reason: refusedReason, Since: timestamppb.New(cordonedAt)}
	f := newOrkerFixture(t, drainFleet(drainStep(1, 0, true), refusedOnly))
	out := f.run("orker", "drain", "orker-7f3a").requireExit(t, exitError)
	if strings.Contains(out.stdout, "is drained") || !strings.Contains(out.stderr, "while the engine refuses its credential") {
		t.Fatalf("stdout=%q stderr=%q", out.stdout, out.stderr)
	}
}
