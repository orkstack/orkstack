package api_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
)

// releaseEngines is the engine processes polling, as the presence channel
// lists them.
type releaseEngines []engine.EnginePresence

func (p releaseEngines) ObserveEngines(context.Context) ([]engine.EnginePresence, error) {
	return p, nil
}

// enginesOf is one engine process of each build, advertising this build's
// capabilities, or none (an older build) where old says so.
func enginesOf(old map[string]bool, builds ...string) releaseEngines {
	var out releaseEngines
	for _, b := range builds {
		identity := "1@" + b + "@"
		if !old[b] {
			identity = engine.EngineIdentity(identity)
		}
		out = append(out, engine.EnginePresence{Identity: identity, Description: engine.EngineDescription{BuildID: b}})
	}
	return out
}

func identityReleaseService(stub *stubReleases, engines engine.EnginePresenceReader) *api.Service {
	return api.NewService(api.Config{Fleet: releaseFleet(), Releases: stub, EnginePresence: engines,
		ClaimHeads: newPreProtocolClaimHeads(),
		Now:        func() time.Time { return releaseT0.Add(15 * time.Minute) }})
}

// A release's open runs that use task identity are counted beside its runs;
// a count the cluster cannot give is said to be unknown, by name, never 0. A
// release with no run in flight has none to count.
func TestListReleases_CountsOpenIdentityRuns(t *testing.T) {
	t.Run("counted", func(t *testing.T) {
		stub := rolloutReleases()
		stub.identity = map[string]int64{"v1": 2}
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		v1 := releaseByBuild(resp, "v1")
		if v1.GetOpenIdentityRuns() != 2 || v1.GetIdentityRunsUnavailableReason() != "" {
			t.Fatalf("v1 = %d, %q; want 2 and no reason", v1.GetOpenIdentityRuns(), v1.GetIdentityRunsUnavailableReason())
		}
		if v2 := releaseByBuild(resp, "v2"); v2.GetOpenIdentityRuns() != 0 || v2.GetIdentityRunsUnavailableReason() != "" {
			t.Fatalf("v2 with no run in flight = %d, %q", v2.GetOpenIdentityRuns(), v2.GetIdentityRunsUnavailableReason())
		}
	})
	t.Run("not indexed", func(t *testing.T) {
		stub := rolloutReleases()
		v1 := releaseByBuild(listReleases(t, identityReleaseService(stub, nil), ""), "v1")
		if v1.GetOpenIdentityRuns() != 0 || !strings.Contains(v1.GetIdentityRunsUnavailableReason(), "does not index") {
			t.Fatalf("v1 = %d, %q; want a reason that names the index", v1.GetOpenIdentityRuns(), v1.GetIdentityRunsUnavailableReason())
		}
		if v1.GetRunsUnavailableReason() != "" || v1.GetRunsInFlight() != 3 {
			t.Fatalf("the release's own runs = %d, %q; want them counted", v1.GetRunsInFlight(), v1.GetRunsUnavailableReason())
		}
	})
	t.Run("not answered", func(t *testing.T) {
		stub := rolloutReleases()
		stub.identityErr = errors.New("visibility away")
		v1 := releaseByBuild(listReleases(t, identityReleaseService(stub, nil), ""), "v1")
		if v1.GetOpenIdentityRuns() != 0 || !strings.Contains(v1.GetIdentityRunsUnavailableReason(), "could not be asked") ||
			strings.Contains(v1.GetIdentityRunsUnavailableReason(), "visibility away") {
			t.Fatalf("v1 = %d, %q", v1.GetOpenIdentityRuns(), v1.GetIdentityRunsUnavailableReason())
		}
	})
}

// The runs that use task identity on no release: every one on a deployment
// that is not versioned, and those started before versioning while no
// release is current; none once one is.
func TestListReleases_CountsUnversionedOpenIdentityRuns(t *testing.T) {
	t.Run("not versioned", func(t *testing.T) {
		stub := &stubReleases{obs: engine.ReleaseObservation{DeploymentName: "orkstack"}, obsErr: engine.ErrNotVersioned,
			runningIdentity: 4, runningIdentityOK: true}
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenIdentityRuns() != 4 || resp.GetUnversionedIdentityRunsUnavailableReason() != "" {
			t.Fatalf("unversioned = %d, %q", resp.GetUnversionedOpenIdentityRuns(), resp.GetUnversionedIdentityRunsUnavailableReason())
		}
		stub.runningIdentityOK = false
		resp = listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenIdentityRuns() != 0 || !strings.Contains(resp.GetUnversionedIdentityRunsUnavailableReason(), "does not index") {
			t.Fatalf("unindexed = %d, %q", resp.GetUnversionedOpenIdentityRuns(), resp.GetUnversionedIdentityRunsUnavailableReason())
		}
	})
	t.Run("versioned, none current", func(t *testing.T) {
		stub := rolloutReleases()
		stub.obs.Routing = engine.Routing{}
		stub.identity = map[string]int64{"v1": 2}
		stub.runningIdentity, stub.runningIdentityOK = 5, true
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenIdentityRuns() != 3 || resp.GetUnversionedIdentityRunsUnavailableReason() != "" {
			t.Fatalf("unversioned = %d, %q; want 5 less v1's 2", resp.GetUnversionedOpenIdentityRuns(), resp.GetUnversionedIdentityRunsUnavailableReason())
		}
		stub.runningIdentity = 1
		resp = listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenIdentityRuns() != 0 || !strings.Contains(resp.GetUnversionedIdentityRunsUnavailableReason(), "changed") {
			t.Fatalf("a total below the releases' sum = %d, %q; want unknown", resp.GetUnversionedOpenIdentityRuns(), resp.GetUnversionedIdentityRunsUnavailableReason())
		}
		stub.runningIdentity = 5
		delete(stub.identity, "v1")
		resp = listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedIdentityRunsUnavailableReason() == "" {
			t.Fatal("a release whose count is unknown left the unversioned count known")
		}
	})
	t.Run("versioned, one current", func(t *testing.T) {
		stub := rolloutReleases()
		stub.identity = map[string]int64{"v1": 2}
		stub.runningIdentity, stub.runningIdentityOK = 5, true
		resp := listReleases(t, identityReleaseService(stub, nil), "")
		if resp.GetUnversionedOpenIdentityRuns() != 0 || resp.GetUnversionedIdentityRunsUnavailableReason() != "" {
			t.Fatalf("unversioned = %d, %q", resp.GetUnversionedOpenIdentityRuns(), resp.GetUnversionedIdentityRunsUnavailableReason())
		}
	})
}

func promoteAbandoning(svc *api.Service, build string, abandon bool) error {
	_, err := svc.PromoteRelease(context.Background(), connect.NewRequest(&orkstackv1.PromoteReleaseRequest{
		BuildId: build, AbandonIdentityRuns: abandon}))
	return err
}

// Promoting (or rolling back to) a release whose engines cannot carry a run
// that uses task identity is refused while one is open, or while how many
// are open cannot be counted, naming the count and the way through; a release
// that carries them, a deployment with none open and an operator who abandons
// them pass. A ramp sends new runs only and is never refused for it.
func TestPromoteRelease_RefusesAReleaseThatCannotCarryOpenIdentityRuns(t *testing.T) {
	older := map[string]bool{"v2": true}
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
		{name: "open runs, an older target", engines: enginesOf(older, "v1", "v2"), running: 2, indexed: true,
			code: connect.CodeFailedPrecondition,
			says: []string{"2 runs that use task identity are open", "release v2", "--abandon-identity-runs"}},
		{name: "abandoned", engines: enginesOf(older, "v1", "v2"), running: 2, indexed: true, abandon: true},
		{name: "a target that carries them", engines: enginesOf(nil, "v1", "v2"), running: 2, indexed: true},
		{name: "none open", engines: enginesOf(older, "v1", "v2"), indexed: true},
		{name: "not indexed", engines: enginesOf(older, "v1", "v2"), code: connect.CodeFailedPrecondition,
			says: []string{"cannot be counted", "--abandon-identity-runs"}},
		{name: "not indexed, abandoned", engines: enginesOf(older, "v1", "v2"), abandon: true},
		{name: "not answered", engines: enginesOf(older, "v1", "v2"), countErr: errors.New("visibility away"),
			code: connect.CodeUnavailable, says: []string{"could not be counted"}},
		{name: "no engine of the target listed", engines: enginesOf(nil, "v1"), running: 1, indexed: true,
			code: connect.CodeFailedPrecondition, says: []string{"no engine process of it is listed"}},
		{name: "engines unlisted", engines: nil, running: 1, indexed: true, code: connect.CodeFailedPrecondition,
			says: []string{"1 run that uses task identity is open"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := rolloutReleases()
			stub.runningIdentity, stub.runningIdentityOK, stub.runningIdentityErr = tc.running, tc.indexed, tc.countErr
			err := promoteAbandoning(identityReleaseService(stub, tc.engines), "v2", tc.abandon)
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
		stub.runningIdentity, stub.runningIdentityOK = 2, true
		if _, err := ramp(identityReleaseService(stub, enginesOf(older, "v1", "v2")), "v2", 10); err != nil {
			t.Fatalf("ramp = %v", err)
		}
	})
}
