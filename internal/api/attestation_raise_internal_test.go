package api

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// raiseFleet answers the raise's fleet reads in turn: reads[i] for the i-th
// read, the last one again after that.
type raiseFleet struct {
	reads   [][]engine.EnginePresence
	missing []string
	err     error
	n       int
}

func (f *raiseFleet) ObserveEnginesOfEveryDeployment(context.Context) ([]engine.EnginePresence, error) {
	if f.err != nil {
		return nil, f.err
	}
	i := min(f.n, len(f.reads)-1)
	f.n++
	return f.reads[i], nil
}

func (f *raiseFleet) MissingCapability(context.Context, string, engine.CapabilityScope) ([]string, error) {
	return f.missing, nil
}

func peer(id, deployment, digest string) engine.EnginePresence {
	return engine.EnginePresence{Identity: id, Description: engine.EngineDescription{Mode: "enforce", Deployment: deployment, AttestDigest: digest}}
}

type raiseWorld struct {
	h     accessHandler
	cas   *artifacts.MemoryCAS
	fleet *raiseFleet
	waits int
	now   time.Time
}

// newRaiseWorld is an engine of deployment orkstack whose configuration
// compiles own, having read a record holding recorded (nil: none).
func newRaiseWorld(t *testing.T, own, recorded *artifacts.OrkerAttestationMember, reads ...[]engine.EnginePresence) *raiseWorld {
	t.Helper()
	s, h := accessWriter(t)
	w := &raiseWorld{h: h, cas: artifacts.NewMemoryCAS(), fleet: &raiseFleet{reads: reads}, now: recordAt.Add(time.Hour)}
	putRecord(t, w.cas, authn.ModeEnforce, recorded)
	rung := "off"
	if own != nil {
		rung = own.Rung
	}
	g := &ModeGuard{Store: artifacts.NewModeStoreOn(w.cas), Mode: authn.ModeEnforce, AttestRung: rung, AttestMember: own,
		Now: func() time.Time { return w.now }}
	g.Check(context.Background())
	s.access.ModeRecord = g
	s.access.AttestFleet = w.fleet
	s.access.Deployment = "orkstack"
	s.access.AttestWait = func(context.Context, time.Duration) error { w.waits++; return nil }
	return w
}

func (w *raiseWorld) raise(t *testing.T, replace ...string) (*orkstackv1.RaiseOrkerAttestationResponse, error) {
	t.Helper()
	_, etag, err := artifacts.NewModeStoreOn(w.cas).Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	resp, err := w.h.RaiseOrkerAttestation(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.RaiseOrkerAttestationRequest{
		RecordEtag: etag, ReplacePools: replace}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (w *raiseWorld) recorded(t *testing.T) *artifacts.OrkerAttestationMember {
	t.Helper()
	rec, _, err := artifacts.NewModeStoreOn(w.cas).Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rec.OrkerAttestation
}

// TestRaiseOrkerAttestation_RecordsAFleetThatAgrees: with every engine of
// the deployment saying this engine's digest and holding the capability, a
// raise records this engine's member and reads the fleet three times, the
// third one interval later (e63-design.md §5).
func TestRaiseOrkerAttestation_RecordsAFleetThatAgrees(t *testing.T) {
	own := memberOf("enforce", "gpu")
	agree := []engine.EnginePresence{peer("1@a@", "orkstack", own.Digest), peer("2@b@", "", own.Digest)}
	w := newRaiseWorld(t, own, nil, agree)
	resp, err := w.raise(t)
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetPreviousRung() != "off" || resp.GetRung() != "enforce" || !slices.Equal(resp.GetPools(), []string{"gpu"}) {
		t.Errorf("response = %v", resp)
	}
	if m := w.recorded(t); m == nil || m.Rung != "enforce" || m.Digest != own.Digest || m.Pools["gpu"] == nil || m.RaisedAt.IsZero() {
		t.Fatalf("recorded = %+v", m)
	}
	if w.fleet.n != 3 || w.waits != 1 {
		t.Errorf("read the fleet %d times and waited %d; want three reads and one wait", w.fleet.n, w.waits)
	}
}

// TestRaiseOrkerAttestation_RefusesAndWritesNothing: each refusal names its
// cause, is failed_precondition (unavailable for a fleet that cannot be
// read), and leaves the record as it was.
func TestRaiseOrkerAttestation_RefusesAndWritesNothing(t *testing.T) {
	own := memberOf("enforce", "gpu")
	agree := []engine.EnginePresence{peer("1@a@", "orkstack", own.Digest)}
	narrower := memberOf("enforce", "gpu")
	narrower.Pools["gpu"][0].Subject = "claims:spire:sub=spiffe://d/orker/gpu/narrow"
	narrower.Digest = "fedcba9876543210"
	for _, tc := range []struct {
		name     string
		own      *artifacts.OrkerAttestationMember
		recorded *artifacts.OrkerAttestationMember
		fleet    []engine.EnginePresence
		missing  []string
		fleetErr error
		code     connect.Code
		want     string
	}{
		{"this engine is off", nil, nil, agree, nil, nil, connect.CodeFailedPrecondition, "auth.orker_attestation"},
		{"a lower rung", memberOf("observe", "gpu"), memberOf("enforce", "gpu"), agree, nil, nil, connect.CodeFailedPrecondition, "lower"},
		{"a recorded pool it lacks", memberOf("enforce", "gpu"), memberOf("observe", "gpu", "main"), agree, nil, nil, connect.CodeFailedPrecondition, `"main"`},
		{"a recorded pool's subjects changed", narrower, memberOf("observe", "gpu"), []engine.EnginePresence{peer("1@a@", "orkstack", narrower.Digest)}, nil, nil, connect.CodeFailedPrecondition, "--replace-pool gpu"},
		{"an engine from before", own, nil, append(slices.Clone(agree), peer("9@old@", "", "")), nil, nil, connect.CodeFailedPrecondition, "9@old@"},
		{"an engine of another digest", own, nil, append(slices.Clone(agree), peer("8@x@", "orkstack", "0000000000000000")), nil, nil, connect.CodeFailedPrecondition, "8@x@"},
		{"an engine of another deployment", own, nil, append(slices.Clone(agree), peer("7@y@", "staging", own.Digest)), nil, nil, connect.CodeFailedPrecondition, `"staging"`},
		{"a poller without the capability", own, nil, agree, []string{"6@z@"}, nil, connect.CodeFailedPrecondition, "6@z@"},
		{"no engine listed", own, nil, []engine.EnginePresence{}, nil, nil, connect.CodeUnavailable, "no engine"},
		{"the fleet cannot be read", own, nil, agree, nil, errors.New("frontend down"), connect.CodeUnavailable, "frontend down"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newRaiseWorld(t, tc.own, tc.recorded, tc.fleet)
			w.fleet.missing, w.fleet.err = tc.missing, tc.fleetErr
			before := w.recorded(t)
			_, err := w.raise(t)
			if connect.CodeOf(err) != tc.code || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("raise = %v; want %v naming %s", err, tc.code, tc.want)
			}
			if after := w.recorded(t); (before == nil) != (after == nil) || before != nil && before.Digest != after.Digest {
				t.Fatalf("the record changed: %+v -> %+v", before, after)
			}
		})
	}
	// A stale etag is refused.
	w := newRaiseWorld(t, own, nil, agree)
	if _, err := w.h.RaiseOrkerAttestation(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.RaiseOrkerAttestationRequest{RecordEtag: "stale"})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("a stale etag = %v; want failed_precondition", err)
	}
}

// TestRaiseOrkerAttestation_ReplacesAPoolOnlyWhenAsked: a recorded pool's
// subjects change only with --replace-pool naming it.
func TestRaiseOrkerAttestation_ReplacesAPoolOnlyWhenAsked(t *testing.T) {
	narrower := memberOf("enforce", "gpu")
	narrower.Pools["gpu"][0].Subject = "claims:spire:sub=spiffe://d/orker/gpu/narrow"
	narrower.Digest = "fedcba9876543210"
	w := newRaiseWorld(t, narrower, memberOf("enforce", "gpu"), []engine.EnginePresence{peer("1@a@", "orkstack", narrower.Digest)})
	if _, err := w.raise(t, "main"); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), `"main"`) {
		t.Fatalf("replacing a pool the record does not list = %v", err)
	}
	if _, err := w.raise(t, "gpu"); err != nil {
		t.Fatal(err)
	}
	if m := w.recorded(t); m.Digest != narrower.Digest || m.Pools["gpu"][0].Subject != narrower.Pools["gpu"][0].Subject {
		t.Fatalf("recorded = %+v", m)
	}
}

// TestRaiseOrkerAttestation_PutsBackWhenALaterReadDisagrees: an engine that
// appears at the second or the third read puts the record back as it was,
// and the refusal names it.
func TestRaiseOrkerAttestation_PutsBackWhenALaterReadDisagrees(t *testing.T) {
	own := memberOf("enforce", "gpu")
	agree := []engine.EnginePresence{peer("1@a@", "orkstack", own.Digest)}
	late := append(slices.Clone(agree), peer("9@late@", "", ""))
	for name, reads := range map[string][][]engine.EnginePresence{
		"at the second read": {agree, late},
		"at the third read":  {agree, agree, late},
	} {
		t.Run(name, func(t *testing.T) {
			w := newRaiseWorld(t, own, memberOf("observe", "gpu"), reads...)
			_, err := w.raise(t)
			if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "9@late@") {
				t.Fatalf("raise = %v; want a refusal naming 9@late@", err)
			}
			if m := w.recorded(t); m == nil || m.Rung != "observe" {
				t.Fatalf("the record was not put back: %+v", m)
			}
		})
	}
}

// TestRaiseOrkerAttestation_APutBackIsNotWrittenBackByAnotherEngine: a raise
// from no member that is put back leaves no member, even for an engine that
// read the raised record in between: the put-back is no loss (go and
// silent-failure reviews H1/H2, 2026-12-02).
func TestRaiseOrkerAttestation_APutBackIsNotWrittenBackByAnotherEngine(t *testing.T) {
	ctx := context.Background()
	own := memberOf("enforce", "gpu")
	agree := []engine.EnginePresence{peer("1@a@", "orkstack", own.Digest)}
	late := append(slices.Clone(agree), peer("9@late@", "", ""))
	w := newRaiseWorld(t, own, nil, agree, agree, late)
	audited := []string{}
	other := &ModeGuard{Store: artifacts.NewModeStoreOn(w.cas), Mode: authn.ModeEnforce, AttestRung: "enforce", AttestMember: own,
		Now: func() time.Time { return w.now }, Audit: func(_ context.Context, action, _ string) { audited = append(audited, action) }}
	other.Check(ctx)
	// The other engine reads the raised record during the raise's wait.
	w.h.svc.access.AttestWait = func(context.Context, time.Duration) error { other.Check(ctx); return nil }
	if _, err := w.raise(t); err == nil {
		t.Fatal("the raise was not refused")
	}
	if m := other.RecordedAttestation(); m == nil {
		t.Fatal("the other engine never read the raised record")
	}
	other.Check(ctx)
	if m := w.recorded(t); m != nil {
		t.Fatalf("the put-back raise was written back: %+v (audited %v)", m, audited)
	}
	if len(audited) != 0 || other.RecordedAttestation() != nil {
		t.Fatalf("the other engine audited %v and applies %+v", audited, other.RecordedAttestation())
	}
}
