package orker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// holdingRig is a hostRig whose source declares identities, over an Orker
// whose engine answers each mint by answer, from the first.
func holdingRig(t *testing.T, refresh orkstackv1.RefreshPolicy, answer func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error)) (*hostRig, *atomic.Int32) {
	t.Helper()
	r := newHostRig(t)
	src := hostedSource()
	src.Identities = []*orkstackv1.IdentityRef{{Name: "api", Audience: "https://api.example", Refresh: refresh}}
	r.serve(src)
	r.judge(src)
	cfg := DefaultIdentityConfig()
	r.a.dispatcher.identityConfig = &cfg
	var n atomic.Int32
	r.a.dispatcher.identityMint = func(_ context.Context, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		return answer(int(n.Add(1)), req)
	}
	return r, &n
}

// shortLived answers one token of a minute's life to the first mint and
// nothing to the rest.
func shortLived(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
	if n > 1 {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("IDENTITY_UNAVAILABLE: not now"))
	}
	resp := &orkstackv1.MintAttemptTokensResponse{}
	for _, tok := range req.GetTokens() {
		resp.Tokens = append(resp.Tokens, &orkstackv1.IssuedToken{Name: tok.GetName(), Audience: tok.GetAudience(), Token: "jwt-first", ExpiresInSeconds: 60, IssuedAt: timestamppb.Now()})
	}
	return resp, nil
}

// TestHostEventSource_HoldsWhatItsSourceDeclares: an instance's identity is
// asked as its own, mounted read-only for its container, and refreshed while
// it runs; one that cannot be kept ends the instance with its reason where a
// required one expired, and not where it is best_effort; and nothing is left.
func TestHostEventSource_HoldsWhatItsSourceDeclares(t *testing.T) {
	t.Run("required, expired", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, asked := holdingRig(t, orkstackv1.RefreshPolicy_REFRESH_POLICY_REQUIRED, shortLived)
			g := r.start()
			time.Sleep(3 * time.Second)
			var mount *Mount
			for _, m := range r.rt.spec.Mounts {
				if m.Destination == identityMountPath {
					mount = &m
				}
			}
			if mount == nil || !mount.ReadOnly || mount.Source != filepath.Join(r.own, instanceName(r.in.GetEventSourceId(), 1, 12, 1), "identity") {
				t.Fatalf("mounts %+v", r.rt.spec.Mounts)
			}
			if raw, err := os.ReadFile(filepath.Join(mount.Source, "api", "token")); err != nil || string(raw) != "jwt-first" {
				t.Errorf("token %q, %v", raw, err)
			}
			began := time.Now()
			e := g.wantEnd(eventsources.ReasonIdentityRefreshFailed)
			if took := time.Since(began); took > 2*time.Minute {
				t.Errorf("after %s: %+v", took, e)
			}
			if !strings.Contains(e.Detail, `"api"`) {
				t.Errorf("detail %q", e.Detail)
			}
			if asked.Load() < 2 {
				t.Errorf("%d mints: it never tried a refresh", asked.Load())
			}
			if rec := r.record(); rec.Phase != "run" || rec.Reason != eventsources.ReasonIdentityRefreshFailed {
				t.Errorf("record %+v", rec)
			}
		})
	})
	t.Run("best_effort, expired", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, _ := holdingRig(t, orkstackv1.RefreshPolicy_REFRESH_POLICY_BEST_EFFORT, shortLived)
			g := r.start()
			time.Sleep(10 * time.Minute)
			if n := r.a.services.hostedNow(); n != 1 {
				t.Fatalf("%d hosted: a best_effort token that expired stopped the instance", n)
			}
			if e := g.stopped(); !e.Cancelled || e.Reason != "" {
				t.Errorf("ended %+v", e)
			}
		})
	})
	t.Run("not permitted at the pool", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, asked := holdingRig(t, orkstackv1.RefreshPolicy_REFRESH_POLICY_REQUIRED, func(int, *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
				return nil, connect.NewError(connect.CodePermissionDenied, errors.New(eventsources.ReasonHostNotPermitted+": Orker o lacks identity.token.mint at pool main"))
			})
			g := r.start()
			g.wantEnd(eventsources.ReasonHostNotPermitted)
			if asked.Load() != 1 {
				t.Errorf("%d mints", asked.Load())
			}
		})
	})
}
