package api

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

func (w *raiseWorld) lower(t *testing.T, rung string, drop ...string) (*orkstackv1.LowerOrkerAttestationResponse, error) {
	t.Helper()
	_, etag, err := artifacts.NewModeStoreOn(w.cas).Get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	resp, err := w.h.LowerOrkerAttestation(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.LowerOrkerAttestationRequest{
		Rung: rung, DropPools: drop, RecordEtag: etag}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// TestLowerOrkerAttestation: enforce lowers only to observe, observe to off,
// which removes the member; a pool is dropped at the recorded rung or below;
// each refusal names its cause and writes nothing (e63-design.md §5).
func TestLowerOrkerAttestation(t *testing.T) {
	t.Run("enforce to observe keeps the pools", func(t *testing.T) {
		w := newRaiseWorld(t, nil, memberOf("enforce", "gpu", "main"))
		resp, err := w.lower(t, "observe")
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetPreviousRung() != "enforce" || resp.GetRung() != "observe" || !slices.Equal(resp.GetPools(), []string{"gpu", "main"}) {
			t.Errorf("response = %v", resp)
		}
		if m := w.recorded(t); m == nil || m.Rung != "observe" || len(m.Pools) != 2 {
			t.Fatalf("recorded = %+v", m)
		}
	})
	t.Run("observe to off removes the member", func(t *testing.T) {
		w := newRaiseWorld(t, nil, memberOf("observe", "gpu"))
		if resp, err := w.lower(t, "off"); err != nil || resp.GetRung() != "off" || len(resp.GetPools()) != 0 {
			t.Fatalf("lower = %v, %v", resp, err)
		}
		if m := w.recorded(t); m != nil {
			t.Fatalf("recorded = %+v; want no member", m)
		}
	})
	t.Run("a pool dropped at the recorded rung", func(t *testing.T) {
		w := newRaiseWorld(t, nil, memberOf("enforce", "gpu", "main"))
		if _, err := w.lower(t, "enforce", "main"); err != nil {
			t.Fatal(err)
		}
		if m := w.recorded(t); m == nil || m.Rung != "enforce" || m.Pools["main"] != nil || m.Pools["gpu"] == nil {
			t.Fatalf("recorded = %+v", m)
		}
	})
	for _, tc := range []struct {
		name     string
		recorded *artifacts.OrkerAttestationMember
		rung     string
		drop     []string
		want     string
	}{
		{"enforce to off in one step", memberOf("enforce", "gpu"), "off", nil, "observe"},
		{"every pool dropped under enforce", memberOf("enforce", "gpu"), "enforce", []string{"gpu"}, "observe"},
		{"not below and nothing dropped", memberOf("observe", "gpu"), "observe", nil, "below"},
		{"above the record", memberOf("observe", "gpu"), "enforce", nil, "below"},
		{"a pool not recorded", memberOf("enforce", "gpu"), "observe", []string{"main"}, `"main"`},
		{"no member", nil, "off", nil, "no Orker attestation"},
		{"an unknown rung", memberOf("enforce", "gpu"), "loose", nil, "loose"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newRaiseWorld(t, nil, tc.recorded)
			_, err := w.lower(t, tc.rung, tc.drop...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("lower = %v; want a refusal naming %s", err, tc.want)
			}
			if after := w.recorded(t); (after == nil) != (tc.recorded == nil) || after != nil && (after.Rung != tc.recorded.Rung || len(after.Pools) != len(tc.recorded.Pools)) {
				t.Fatalf("the record changed: %+v", after)
			}
		})
	}
	// A stale etag is refused.
	w := newRaiseWorld(t, nil, memberOf("enforce", "gpu"))
	if _, err := w.h.LowerOrkerAttestation(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.LowerOrkerAttestationRequest{
		Rung: "observe", RecordEtag: "stale"})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("a stale etag = %v", err)
	}
}

// TestLowerAuthMode_RefusedUnderAnEnforceMember: auth.mode does not leave
// enforce while the record's Orker attestation is enforce, which needs it:
// lower the attestation to observe first (e63-design.md §5).
func TestLowerAuthMode_RefusedUnderAnEnforceMember(t *testing.T) {
	w := newRaiseWorld(t, nil, memberOf("enforce", "gpu"))
	_, etag, _ := artifacts.NewModeStoreOn(w.cas).Get(context.Background())
	_, err := w.h.LowerAuthMode(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.LowerAuthModeRequest{Mode: "observe", RecordEtag: etag}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "lower --orker-attestation observe") {
		t.Fatalf("LowerAuthMode under an enforce member = %v", err)
	}
	if _, err := w.lower(t, "observe"); err != nil {
		t.Fatal(err)
	}
	_, etag, _ = artifacts.NewModeStoreOn(w.cas).Get(context.Background())
	if _, err := w.h.LowerAuthMode(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.LowerAuthModeRequest{Mode: "observe", RecordEtag: etag})); err != nil {
		t.Fatalf("LowerAuthMode under an observe member = %v", err)
	}
}

// TestLowerOrkerAttestation_OffWaitsAMinuteAfterObserve: observe lowers to off
// only once every running engine has had a minute to read observe; an engine
// that last read enforce and then reads no member writes it back, whatever
// the record says of a lowering (go and silent-failure reviews H2,
// 2026-12-02).
func TestLowerOrkerAttestation_OffWaitsAMinuteAfterObserve(t *testing.T) {
	ctx := context.Background()
	w := newRaiseWorld(t, nil, memberOf("enforce", "gpu"))
	stalled := &ModeGuard{Store: artifacts.NewModeStoreOn(w.cas), Mode: authn.ModeEnforce, AttestRung: "enforce", AttestMember: memberOf("enforce", "gpu"),
		Now: func() time.Time { return w.now }}
	stalled.Check(ctx) // it reads enforce, then reads nothing for a while
	if _, err := w.lower(t, "observe"); err != nil {
		t.Fatal(err)
	}
	w.now = w.now.Add(30 * time.Second)
	if _, err := w.lower(t, "off"); err == nil || !strings.Contains(err.Error(), "minute") {
		t.Fatalf("off 30 s after observe = %v; want a refusal naming the minute", err)
	}
	w.now = w.now.Add(ModeRecordWatchInterval)
	if _, err := w.lower(t, "off"); err != nil {
		t.Fatalf("off a minute and a half after observe = %v", err)
	}
	// An engine that missed observe writes the enforce member it last read
	// back: a lowering it never saw is read as a loss.
	stalled.Check(ctx)
	if m := w.recorded(t); m == nil || m.Rung != "enforce" {
		t.Fatalf("the record after a stalled engine's check = %+v; want its enforce member back", m)
	}
}
