package main

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// release status names each release's open runs whose payloads are
// encrypted, in its runs column and among what holds a release that takes no
// new runs, and says by name when they could not be counted; a deployment
// that is not versioned says how many run there.
func TestReleaseStatus_NamesOpenEncryptedRuns(t *testing.T) {
	useReleaseClock(t, releaseClockStart)
	status := func(step releaseStep) string {
		t.Helper()
		f := newReleaseFixture(t, newScriptedReleases(step), releaseFleetFor())
		return f.run("release", "status").requireExit(t, exitOK).stdout
	}

	step := rolloutStep()
	step.encrypted = map[string]int64{relA: 2, relP: 1}
	out := status(step)
	for _, want := range []string{
		"14 (2 have encrypted payloads)",
		"3 (1 has encrypted payloads)",
		"1 run has encrypted payloads: no release whose engines lack payload encryption may be promoted while it is open",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("release status lacks %q:\n%s", want, out)
		}
	}

	step = rolloutStep()
	step.encrypted = nil
	out = status(step)
	if !strings.Contains(out, "runs with encrypted payloads could not be counted for "+relA+": the cluster does not index") {
		t.Errorf("release status does not say the count is unknown:\n%s", out)
	}

	unversioned := releaseStep{obs: engine.ReleaseObservation{DeploymentName: "orkstack"}, obsErr: engine.ErrNotVersioned,
		identityIndexed: true, runningEncrypted: 2, encryptedIndexed: true}
	if out := status(unversioned); !strings.Contains(out, "2 runs have encrypted payloads on no release") {
		t.Errorf("an unversioned deployment's status lacks its encrypted runs:\n%s", out)
	}
	unversioned.encryptedIndexed = false
	if out := status(unversioned); !strings.Contains(out, "runs with encrypted payloads could not be counted: the cluster does not index") {
		t.Errorf("an unversioned deployment's status does not say the count is unknown:\n%s", out)
	}
}

// --abandon-encrypted-runs is sent with a promotion and a rollback, and only
// when given, and never stands in for --abandon-identity-runs.
func TestReleasePromote_SendsAbandonEncryptedRuns(t *testing.T) {
	for _, tc := range []struct {
		args     []string
		encrypt  bool
		identity bool
	}{
		{[]string{"release", "promote", relA, "--yes"}, false, false},
		{[]string{"release", "promote", relA, "--yes", "--abandon-encrypted-runs"}, true, false},
		{[]string{"release", "rollback", relP, "--yes", "--abandon-encrypted-runs"}, true, false},
		{[]string{"release", "promote", relA, "--yes", "--abandon-identity-runs"}, false, true},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			useReleaseClock(t, releaseClockStart)
			fleet := releaseFleetFor()
			fleet.presence = append(fleet.presence, engine.OrkerPresence{Identity: "orker-p2", LastSeen: releaseClockStart})
			fleet.described["orker-p2"] = &orkstackv1.DescribeOrkerResult{OrkerId: "orker-p2", Pool: "gpu", BuildId: relP}
			f := newReleaseFixture(t, newScriptedReleases(rolloutStep()), fleet)
			f.run(tc.args...).requireExit(t, exitOK)
			var sent orkstackv1.PromoteReleaseRequest
			if !f.lastRequest("/orkstack.v1.SystemService/PromoteRelease", &sent) {
				t.Fatal("no PromoteRelease was sent")
			}
			if sent.GetAbandonEncryptedRuns() != tc.encrypt || sent.GetAbandonIdentityRuns() != tc.identity {
				t.Fatalf("abandon_encrypted_runs = %t, abandon_identity_runs = %t; want %t, %t",
					sent.GetAbandonEncryptedRuns(), sent.GetAbandonIdentityRuns(), tc.encrypt, tc.identity)
			}
		})
	}
}
