package api_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
)

// payloadEnginesOf is one engine process of each build, advertising this
// build's capabilities and, except for the builds in lacking, payload
// encryption (a setting of the process, not of the build).
func payloadEnginesOf(lacking map[string]bool, builds ...string) releaseEngines {
	var out releaseEngines
	for _, b := range builds {
		identity := "1@" + b + "@"
		if lacking[b] {
			identity = engine.EngineIdentity(identity)
		} else {
			identity = engine.EngineIdentityWith(identity, engine.CapabilityPayloadEncryption)
		}
		out = append(out, engine.EnginePresence{Identity: identity, Description: engine.EngineDescription{BuildID: b}})
	}
	return out
}

// A release's open runs whose payloads are encrypted are counted beside its
// runs; a count the cluster cannot give is said to be unknown, by name, never
// 0. A release with no run in flight has none to count.
func TestListReleases_CountsOpenEncryptedRuns(t *testing.T) {
	t.Run("counted", func(t *testing.T) {
		stub := rolloutReleases()
		stub.encrypted = map[string]int64{"v1": 2}
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		v1 := releaseByBuild(resp, "v1")
		if v1.GetOpenEncryptedRuns() != 2 || v1.GetEncryptedRunsUnavailableReason() != "" {
			t.Fatalf("v1 = %d, %q; want 2 and no reason", v1.GetOpenEncryptedRuns(), v1.GetEncryptedRunsUnavailableReason())
		}
		if v2 := releaseByBuild(resp, "v2"); v2.GetOpenEncryptedRuns() != 0 || v2.GetEncryptedRunsUnavailableReason() != "" {
			t.Fatalf("v2 with no run in flight = %d, %q", v2.GetOpenEncryptedRuns(), v2.GetEncryptedRunsUnavailableReason())
		}
	})
	t.Run("not indexed", func(t *testing.T) {
		stub := rolloutReleases()
		v1 := releaseByBuild(listReleases(t, identityReleaseService(stub, nil), ""), "v1")
		if v1.GetOpenEncryptedRuns() != 0 || !strings.Contains(v1.GetEncryptedRunsUnavailableReason(), "does not index") {
			t.Fatalf("v1 = %d, %q; want a reason that names the index", v1.GetOpenEncryptedRuns(), v1.GetEncryptedRunsUnavailableReason())
		}
		if v1.GetRunsUnavailableReason() != "" || v1.GetRunsInFlight() != 3 {
			t.Fatalf("the release's own runs = %d, %q; want them counted", v1.GetRunsInFlight(), v1.GetRunsUnavailableReason())
		}
	})
	t.Run("not answered", func(t *testing.T) {
		stub := rolloutReleases()
		stub.encryptedErr = errors.New("visibility away")
		v1 := releaseByBuild(listReleases(t, identityReleaseService(stub, nil), ""), "v1")
		if v1.GetOpenEncryptedRuns() != 0 || !strings.Contains(v1.GetEncryptedRunsUnavailableReason(), "could not be asked") ||
			strings.Contains(v1.GetEncryptedRunsUnavailableReason(), "visibility away") {
			t.Fatalf("v1 = %d, %q", v1.GetOpenEncryptedRuns(), v1.GetEncryptedRunsUnavailableReason())
		}
	})
	t.Run("the release's runs not read", func(t *testing.T) {
		stub := rolloutReleases()
		stub.runErr = map[string]error{"v1": errors.New("visibility away")}
		v1 := releaseByBuild(listReleases(t, identityReleaseService(stub, nil), ""), "v1")
		if v1.GetOpenEncryptedRuns() != 0 || !strings.Contains(v1.GetEncryptedRunsUnavailableReason(), "could not be asked") {
			t.Fatalf("v1 = %d, %q; want unknown", v1.GetOpenEncryptedRuns(), v1.GetEncryptedRunsUnavailableReason())
		}
	})
}

// The runs with encrypted payloads on no release: every one on a deployment
// that is not versioned, and those started before versioning while no
// release is current; none once one is.
func TestListReleases_CountsUnversionedOpenEncryptedRuns(t *testing.T) {
	t.Run("not versioned", func(t *testing.T) {
		stub := &stubReleases{obs: engine.ReleaseObservation{DeploymentName: "orkstack"}, obsErr: engine.ErrNotVersioned,
			runningEncrypted: 4, runningEncryptedOK: true}
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenEncryptedRuns() != 4 || resp.GetUnversionedEncryptedRunsUnavailableReason() != "" {
			t.Fatalf("unversioned = %d, %q", resp.GetUnversionedOpenEncryptedRuns(), resp.GetUnversionedEncryptedRunsUnavailableReason())
		}
		stub.runningEncryptedOK = false
		resp = listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenEncryptedRuns() != 0 || !strings.Contains(resp.GetUnversionedEncryptedRunsUnavailableReason(), "does not index") {
			t.Fatalf("unindexed = %d, %q", resp.GetUnversionedOpenEncryptedRuns(), resp.GetUnversionedEncryptedRunsUnavailableReason())
		}
		stub.runningEncryptedErr = errors.New("visibility away")
		resp = listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenEncryptedRuns() != 0 || !strings.Contains(resp.GetUnversionedEncryptedRunsUnavailableReason(), "could not be asked") {
			t.Fatalf("unanswered = %d, %q", resp.GetUnversionedOpenEncryptedRuns(), resp.GetUnversionedEncryptedRunsUnavailableReason())
		}
	})
	t.Run("versioned, none current", func(t *testing.T) {
		stub := rolloutReleases()
		stub.obs.Routing = engine.Routing{}
		stub.encrypted = map[string]int64{"v1": 2}
		stub.runningEncrypted, stub.runningEncryptedOK = 5, true
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenEncryptedRuns() != 3 || resp.GetUnversionedEncryptedRunsUnavailableReason() != "" {
			t.Fatalf("unversioned = %d, %q; want 5 less v1's 2", resp.GetUnversionedOpenEncryptedRuns(), resp.GetUnversionedEncryptedRunsUnavailableReason())
		}
		stub.runningEncrypted = 1
		resp = listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenEncryptedRuns() != 0 || !strings.Contains(resp.GetUnversionedEncryptedRunsUnavailableReason(), "changed") {
			t.Fatalf("a total below the releases' sum = %d, %q; want unknown", resp.GetUnversionedOpenEncryptedRuns(), resp.GetUnversionedEncryptedRunsUnavailableReason())
		}
		stub.runningEncrypted = 5
		delete(stub.encrypted, "v1")
		resp = listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedEncryptedRunsUnavailableReason() == "" {
			t.Fatal("a release whose count is unknown left the unversioned count known")
		}
	})
	t.Run("versioned, one current", func(t *testing.T) {
		stub := rolloutReleases()
		stub.encrypted = map[string]int64{"v1": 2}
		stub.runningEncrypted, stub.runningEncryptedOK = 5, true
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenEncryptedRuns() != 0 || resp.GetUnversionedEncryptedRunsUnavailableReason() != "" {
			t.Fatalf("unversioned = %d, %q", resp.GetUnversionedOpenEncryptedRuns(), resp.GetUnversionedEncryptedRunsUnavailableReason())
		}
	})
}

func promoteAbandoningEncrypted(svc *api.Service, build string, abandon bool) error {
	_, err := svc.PromoteRelease(context.Background(), connect.NewRequest(&orkstackv1.PromoteReleaseRequest{
		BuildId: build, AbandonEncryptedRuns: abandon}))
	return err
}

// Promoting (or rolling back to) a release whose engines cannot read
// encrypted payloads is refused while a run with them is open, or while how
// many are open cannot be counted, naming the count and the way through; a
// release that reads them, a deployment with none open and an operator who
// abandons them pass. A ramp sends new runs only and is never refused for it.
func TestPromoteRelease_RefusesAReleaseThatCannotReadOpenEncryptedRuns(t *testing.T) {
	lacking := map[string]bool{"v2": true}
	for _, tc := range []struct {
		name     string
		engines  engine.EnginePresenceReader
		running  int64
		indexed  bool
		countErr error
		abandon  bool
		code     connect.Code // 0: promoted
		says     []string
	}{
		{name: "open runs, a target lacking it", engines: payloadEnginesOf(lacking, "v1", "v2"), running: 2, indexed: true,
			code: connect.CodeFailedPrecondition,
			says: []string{"2 runs with encrypted payloads are open", "release v2", "--abandon-encrypted-runs"}},
		{name: "one open run", engines: payloadEnginesOf(lacking, "v1", "v2"), running: 1, indexed: true,
			code: connect.CodeFailedPrecondition, says: []string{"1 run with encrypted payloads is open"}},
		{name: "abandoned", engines: payloadEnginesOf(lacking, "v1", "v2"), running: 2, indexed: true, abandon: true},
		{name: "a target that reads them", engines: payloadEnginesOf(nil, "v1", "v2"), running: 2, indexed: true},
		{name: "none open", engines: payloadEnginesOf(lacking, "v1", "v2"), indexed: true},
		{name: "not indexed", engines: payloadEnginesOf(lacking, "v1", "v2"), code: connect.CodeFailedPrecondition,
			says: []string{"cannot be counted", "--abandon-encrypted-runs"}},
		{name: "not indexed, abandoned", engines: payloadEnginesOf(lacking, "v1", "v2"), abandon: true},
		{name: "not answered", engines: payloadEnginesOf(lacking, "v1", "v2"), countErr: errors.New("visibility away"),
			code: connect.CodeUnavailable, says: []string{"could not be counted", "--abandon-encrypted-runs"}},
		{name: "no engine of the target listed", engines: payloadEnginesOf(nil, "v1"), running: 1, indexed: true,
			code: connect.CodeFailedPrecondition, says: []string{"no engine process of it is listed"}},
		{name: "engines unlisted", engines: nil, running: 1, indexed: true, code: connect.CodeFailedPrecondition,
			says: []string{"1 run with encrypted payloads is open"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := rolloutReleases()
			stub.runningEncrypted, stub.runningEncryptedOK, stub.runningEncryptedErr = tc.running, tc.indexed, tc.countErr
			// Task identity is carried by every engine here, so only the
			// payload gate can speak.
			err := promoteAbandoningEncrypted(identityReleaseService(stub, tc.engines), "v2", tc.abandon)
			if tc.code == 0 {
				if err != nil || len(stub.writes()) != 1 {
					t.Fatalf("promote = %v, writes %v; want promoted", err, stub.writes())
				}
				return
			}
			if connect.CodeOf(err) != tc.code || len(stub.writes()) != 0 {
				t.Fatalf("promote = %v, writes %v; want %v and none", err, stub.writes(), tc.code)
			}
			for _, s := range tc.says {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("message %q does not say %q", err.Error(), s)
				}
			}
			if strings.Contains(err.Error(), "visibility away") {
				t.Errorf("message forwards the cluster's text: %q", err.Error())
			}
		})
	}
	t.Run("a ramp", func(t *testing.T) {
		stub := rolloutReleases()
		stub.runningEncrypted, stub.runningEncryptedOK = 2, true
		if _, err := ramp(identityReleaseService(stub, payloadEnginesOf(lacking, "v1", "v2")), "v2", 10); err != nil {
			t.Fatalf("ramp = %v", err)
		}
	})
	t.Run("abandoning identity runs does not abandon these", func(t *testing.T) {
		stub := rolloutReleases()
		stub.runningEncrypted, stub.runningEncryptedOK = 2, true
		stub.runningIdentity, stub.runningIdentityOK = 2, true
		svc := identityReleaseService(stub, payloadEnginesOf(lacking, "v1", "v2"))
		_, err := svc.PromoteRelease(context.Background(), connect.NewRequest(&orkstackv1.PromoteReleaseRequest{
			BuildId: "v2", AbandonIdentityRuns: true}))
		if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "--abandon-encrypted-runs") {
			t.Fatalf("promote = %v; want the encrypted-runs refusal", err)
		}
	})
}
