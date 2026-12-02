package main

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
)

// release status names each release's open runs that use task identity, in
// its runs column and among what holds a release that takes no new runs, and
// says by name when they could not be counted; a deployment that is not
// versioned says how many run there.
func TestReleaseStatus_NamesOpenIdentityRuns(t *testing.T) {
	useReleaseClock(t, releaseClockStart)
	status := func(step releaseStep) string {
		t.Helper()
		f := newReleaseFixture(t, newScriptedReleases(step), releaseFleetFor())
		return f.run("release", "status").requireExit(t, exitOK).stdout
	}

	step := rolloutStep()
	step.identity = map[string]int64{relA: 2, relP: 1}
	out := status(step)
	for _, want := range []string{
		"14 (2 use task identity)",
		"3 (1 uses task identity)",
		"1 run uses task identity: no release whose engines lack task identity may be promoted while it is open",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("release status lacks %q:\n%s", want, out)
		}
	}

	step = rolloutStep()
	step.identity = nil
	out = status(step)
	if !strings.Contains(out, "runs that use task identity could not be counted for "+relA+": the cluster does not index") {
		t.Errorf("release status does not say the count is unknown:\n%s", out)
	}

	unversioned := releaseStep{obs: engine.ReleaseObservation{DeploymentName: "orkstack"}, obsErr: engine.ErrNotVersioned,
		runningIdentity: 2, identityIndexed: true}
	if out := status(unversioned); !strings.Contains(out, "2 runs use task identity") {
		t.Errorf("an unversioned deployment's status lacks its identity runs:\n%s", out)
	}
	unversioned.identityIndexed = false
	if out := status(unversioned); !strings.Contains(out, "runs that use task identity could not be counted: the cluster does not index") {
		t.Errorf("an unversioned deployment's status does not say the count is unknown:\n%s", out)
	}
}

// --abandon-identity-runs is sent with a promotion and a rollback, and only
// when given.
func TestReleasePromote_SendsAbandonIdentityRuns(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{"release", "promote", relA, "--yes"}, false},
		{[]string{"release", "promote", relA, "--yes", "--abandon-identity-runs"}, true},
		{[]string{"release", "rollback", relP, "--yes", "--abandon-identity-runs"}, true},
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
			if sent.GetAbandonIdentityRuns() != tc.want {
				t.Fatalf("abandon_identity_runs = %t; want %t", sent.GetAbandonIdentityRuns(), tc.want)
			}
		})
	}
}
