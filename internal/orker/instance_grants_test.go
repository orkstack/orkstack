package orker

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// instanceGrantWorld is an Orker that declares provider vault and serves
// identity, and an engine whose instance mint answers what answer says.
type instanceGrantWorld struct {
	d      *OCIDispatcher
	p      *loginProvider
	asked  []*orkstackv1.MintAttemptTokensRequest
	answer func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error)
	// root is where the instance's identity and credentials go.
	root string
}

func newInstanceGrantWorld(t *testing.T) *instanceGrantWorld {
	t.Helper()
	p := &loginProvider{secret: []byte("broker-password")}
	d, _ := loginDispatcher(t, nil, p)
	d.identityConfig.RetryMin = 100 * time.Millisecond
	d.identityConfig.SetupBudget = 2 * time.Second
	w := &instanceGrantWorld{d: d, p: p, root: t.TempDir()}
	w.answer = func(_ int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		return grantedAnswer(req, "db", "payments-app"), nil
	}
	d.identityMint = func(_ context.Context, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		w.asked = append(w.asked, req)
		return w.answer(len(w.asked), req)
	}
	return w
}

// grantedAnswer is the engine's answer to an instance's mint: a token for
// each grant asked, the instance ceiling, and the grants as its record
// holds them.
func grantedAnswer(req *orkstackv1.MintAttemptTokensRequest, grant, principal string) *orkstackv1.MintAttemptTokensResponse {
	resp := &orkstackv1.MintAttemptTokensResponse{InstanceMaxTtlSeconds: 7200}
	for _, tok := range req.GetTokens() {
		resp.Tokens = append(resp.Tokens, &orkstackv1.IssuedToken{Name: tok.GetName(), Audience: "vault.internal",
			Token: "eyJhbGciOiJFUzI1NiJ9.for-" + tok.GetName() + ".sig", ExpiresInSeconds: 3600, IssuedAt: timestamppb.Now()})
	}
	resp.InstanceGrants = []*orkstackv1.IdentityGrant{{Name: grant, Provider: "vault", Principal: principal, Audience: "vault.internal"}}
	return resp
}

func instanceRef() *orkstackv1.InstanceRef {
	return &orkstackv1.InstanceRef{Namespace: "payments", Name: "orders", EventSourceId: "evs-0123456789abcdef", Index: 1, Epoch: 7, Attempt: 2,
		ServiceDigest: strings.Repeat("d", 64)}
}

func grantSpec(secrets ...eventsources.SpecSecret) *eventsources.ServiceSpec {
	return &eventsources.ServiceSpec{Source: eventsources.SpecSource{ID: "evs-0123456789abcdef", Name: "orders", Namespace: "payments"}, Secrets: secrets}
}

func (w *instanceGrantWorld) hold(spec *eventsources.ServiceSpec) (*instanceGrants, *instanceFailure) {
	return w.d.holdInstanceGrants(context.Background(), instanceRef(), spec, w.root, slog.New(slog.DiscardHandler))
}

// TestInstanceGrants_ASpecWithNoGrantMintsNothing: an instance that reads
// no secret through a grant asks the engine for nothing.
func TestInstanceGrants_ASpecWithNoGrantMintsNothing(t *testing.T) {
	w := newInstanceGrantWorld(t)
	held, f := w.hold(grantSpec(eventsources.SpecSecret{Name: "t", Source: "env:TOKEN"}))
	if f != nil || held != nil || len(w.asked) != 0 {
		t.Fatalf("held %+v, %+v, after %d mints", held, f, len(w.asked))
	}
}

// TestInstanceGrants_ReadsASecretThroughTheAnswersGrant: the Orker asks for
// the grant's token by name alone, logs in as the principal the engine's
// answer names, reads the secret, and closes the login it no longer needs.
func TestInstanceGrants_ReadsASecretThroughTheAnswersGrant(t *testing.T) {
	w := newInstanceGrantWorld(t)
	held, f := w.hold(grantSpec(eventsources.SpecSecret{Name: "db-url", Source: "vault:secret/db#url", Grant: "db"}))
	if f != nil {
		t.Fatal(f)
	}
	if len(w.asked) != 1 {
		t.Fatalf("%d mints", len(w.asked))
	}
	req := w.asked[0]
	if req.GetInstance().GetEventSourceId() != "evs-0123456789abcdef" || req.GetServiceSpecSha256() != strings.Repeat("d", 64) ||
		req.GetRunId() != "" || len(req.GetTokens()) != 1 || req.GetTokens()[0].GetName() != "grant:db" || req.GetTokens()[0].GetAudience() != "" {
		t.Fatalf("mint request = %+v", req)
	}
	if len(held.secrets) != 1 || held.secrets[0].name != "db-url" || string(held.secrets[0].value) != "broker-password" {
		t.Fatalf("secrets = %+v", held.secrets)
	}
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	if len(w.p.principals) != 1 || w.p.principals[0] != "payments-app" || w.p.closed != 1 {
		t.Fatalf("logins as %v, %d closed", w.p.principals, w.p.closed)
	}
}

// TestInstanceGrants_Refusals: what the answer does not say, the Orker never
// takes from its spec, and each lack ends the attempt explicitly.
func TestInstanceGrants_Refusals(t *testing.T) {
	secret := eventsources.SpecSecret{Name: "db-url", Source: "vault:secret/db#url", Grant: "db"}
	for name, tc := range map[string]struct {
		answer func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error)
		edit   func(w *instanceGrantWorld)
		secret *eventsources.SpecSecret
		reason string
		mints  int // -1: any
	}{
		"the answer lacks the spec's grant": {answer: func(_ int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			return grantedAnswer(req, "other", "payments-app"), nil
		}, reason: eventsources.ReasonGrantNotPermitted, mints: 1},
		"the answer names no ceiling": {answer: func(_ int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			resp := grantedAnswer(req, "db", "payments-app")
			resp.InstanceMaxTtlSeconds = 0
			return resp, nil
		}, reason: eventsources.ReasonIdentityUnavailable, mints: -1},
		"the answer's provider is not this Orker's": {answer: func(_ int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			resp := grantedAnswer(req, "db", "payments-app")
			resp.InstanceGrants[0].Provider = "gcp"
			return resp, nil
		}, secret: &eventsources.SpecSecret{Name: "db-url", Source: "gcp:secret/db", Grant: "db"}, reason: eventsources.ReasonServiceHostUnfit, mints: 1},
		"the secret's source is another provider's than the grant's": {answer: func(_ int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			resp := grantedAnswer(req, "db", "payments-app")
			resp.InstanceGrants[0].Provider = "aws"
			return resp, nil
		}, reason: eventsources.ReasonGrantNotPermitted, mints: 1},
		"not permitted at the pool, at a start": {answer: func(int, *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			return nil, connect.NewError(connect.CodePermissionDenied, errors.New(eventsources.ReasonHostNotPermitted+": Orker o lacks identity.token.mint at pool main"))
		}, reason: eventsources.ReasonHostNotPermitted, mints: 1},
		"unavailable past the setup budget": {answer: func(int, *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New(identity.ReasonUnavailable+": a fact the mint needs could not be read; ask again"))
		}, reason: eventsources.ReasonIdentityUnavailable, mints: -1},
		"revoked at a start is waited out, not stopped on": {answer: func(int, *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(identity.ReasonRevoked+": the namespace no longer allows it"))
		}, reason: eventsources.ReasonIdentityUnavailable, mints: -1},
		"no engine to ask": {edit: func(w *instanceGrantWorld) { w.d.identityMint = nil },
			reason: eventsources.ReasonServiceHostUnfit, mints: 0},
	} {
		t.Run(name, func(t *testing.T) {
			w := newInstanceGrantWorld(t)
			if tc.answer != nil {
				w.answer = tc.answer
			}
			if tc.edit != nil {
				tc.edit(w)
			}
			sec := secret
			if tc.secret != nil {
				sec = *tc.secret
			}
			held, f := w.hold(grantSpec(sec))
			if f == nil || held != nil || f.Reason != tc.reason {
				t.Fatalf("held %+v, failure %+v; want %s", held, f, tc.reason)
			}
			if tc.mints >= 0 && len(w.asked) != tc.mints {
				t.Fatalf("%d mints, want %d", len(w.asked), tc.mints)
			}
			if tc.mints < 0 && len(w.asked) < 2 {
				t.Fatalf("%d mints: a wait was not asked again", len(w.asked))
			}
			w.p.mu.Lock()
			defer w.p.mu.Unlock()
			if len(w.p.principals) != 0 {
				t.Fatalf("logged in as %v", w.p.principals)
			}
		})
	}
}

// TestInstanceGrants_AWaitThenAnAnswer: an unavailable mint is asked again
// within the setup budget, and the answer that comes is used.
func TestInstanceGrants_AWaitThenAnAnswer(t *testing.T) {
	w := newInstanceGrantWorld(t)
	w.answer = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		if n == 1 {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New(identity.ReasonUnavailable+": ask again"))
		}
		return grantedAnswer(req, "db", "payments-app"), nil
	}
	held, f := w.hold(grantSpec(eventsources.SpecSecret{Name: "db-url", Source: "vault:secret/db#url", Grant: "db"}))
	if f != nil || held == nil || len(w.asked) != 2 {
		t.Fatalf("held %+v, %+v after %d mints", held, f, len(w.asked))
	}
}

// TestInstanceGrants_EveryValueReadIsMasked: what a login hands over to be
// masked besides the secret itself, its other forms, is kept for the
// instance's own mask, once each, and a secret's mask: false is carried.
func TestInstanceGrants_EveryValueReadIsMasked(t *testing.T) {
	w := newInstanceGrantWorld(t)
	w.p.also = [][]byte{[]byte("YnJva2VyLXBhc3N3b3Jk")}
	held, f := w.hold(grantSpec(eventsources.SpecSecret{Name: "db-url", Source: "vault:secret/db#url", Grant: "db", Unmasked: true}))
	if f != nil {
		t.Fatal(f)
	}
	if len(held.secrets) != 1 || !held.secrets[0].unmasked {
		t.Fatalf("secrets = %+v, want one unmasked", held.secrets)
	}
	seen := map[string]bool{}
	for _, v := range held.masked {
		seen[string(v.value)] = true
		if !v.unmasked {
			t.Errorf("%s is masked though its secret says mask: false", v.name)
		}
	}
	if seen["broker-password"] || !seen["YnJva2VyLXBhc3N3b3Jk"] || len(held.masked) != 1 {
		t.Fatalf("masked = %+v, want the secret's other form alone: its own value is masked with the workspace's secrets", held.masked)
	}
}

// TestInstanceGrants_ASecretsNameIsAFilesName: a grant secret whose name
// is no file's name is refused before anything is asked of the engine.
func TestInstanceGrants_ASecretsNameIsAFilesName(t *testing.T) {
	w := newInstanceGrantWorld(t)
	held, f := w.hold(grantSpec(eventsources.SpecSecret{Name: "../service.json", Source: "vault:secret/db#url", Grant: "db"}))
	if f == nil || held != nil || f.Reason != eventsources.ReasonSecretNotPermitted || len(w.asked) != 0 {
		t.Fatalf("held %+v, %+v after %d mints", held, f, len(w.asked))
	}
}
