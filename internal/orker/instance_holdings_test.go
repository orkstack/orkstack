package orker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker/servicehost"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// gateClock is a fake identity clock whose watchdog and refresh waits are
// told apart by their length: the one that is not freed waits for its
// context, so a test decides which of them runs.
type gateClock struct {
	fakeIdentityClock
	// freeWatchdog lets the watchdog tick at once; otherwise it waits for ctx.
	freeWatchdog bool
	// freeRefresh lets the refresh waits pass at once; otherwise they wait for ctx.
	freeRefresh bool
}

func (c *gateClock) Sleep(ctx context.Context, d time.Duration) error {
	if (d == identityWatchdogTick && !c.freeWatchdog) || (d != identityWatchdogTick && !c.freeRefresh) {
		<-ctx.Done()
		return ctx.Err()
	}
	return c.fakeIdentityClock.Sleep(ctx, d)
}

func newGateClock(freeWatchdog, freeRefresh bool) *gateClock {
	return &gateClock{fakeIdentityClock: fakeIdentityClock{wall: time.Now(), boot: time.Hour}, freeWatchdog: freeWatchdog, freeRefresh: freeRefresh}
}

const (
	required   = "REFRESH_POLICY_REQUIRED"
	bestEffort = "REFRESH_POLICY_BEST_EFFORT"
)

// identityMints counts and answers an instance's mints that ask for identities
// (a token not named grant:), each answer's token naming its call.
type identityMints struct {
	mu    sync.Mutex
	n     int
	reqs  []*orkstackv1.MintAttemptTokensRequest
	reply func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error)
}

func (m *identityMints) asked() []*orkstackv1.MintAttemptTokensRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*orkstackv1.MintAttemptTokensRequest(nil), m.reqs...)
}

// tokens answers a token for each one asked, whose value is tag and the call.
func tokens(n int, req *orkstackv1.MintAttemptTokensRequest, life int32) *orkstackv1.MintAttemptTokensResponse {
	resp := &orkstackv1.MintAttemptTokensResponse{InstanceMaxTtlSeconds: 7200}
	for _, tok := range req.GetTokens() {
		resp.Tokens = append(resp.Tokens, &orkstackv1.IssuedToken{Name: tok.GetName(), Audience: tok.GetAudience(),
			Token: "jwt-" + tok.GetName() + "-" + string(rune('0'+n)), ExpiresInSeconds: life, IssuedAt: timestamppb.Now()})
	}
	return resp
}

// holdingsWorld is an instance's holdings over the grant world, with the
// identity mints answered by mints.
type holdingsWorld struct {
	*instanceGrantWorld
	mints  *identityMints
	masker *recordingMasker
	// gone is closed when a mint that waited for its context ended with it.
	gone atomic.Int32
}

func newHoldingsWorld(t *testing.T) *holdingsWorld {
	t.Helper()
	return wireHoldings(newInstanceGrantWorld(t))
}

// newHoldingsWorldOn is the same over an Orker that exists: it declares
// provider vault and serves identity.
func newHoldingsWorldOn(t *testing.T, d *OCIDispatcher) *holdingsWorld {
	t.Helper()
	p := &loginProvider{secret: []byte("broker-password")}
	set, err := provider.ParseWith([]byte("providers:\n  vault:\n    type: logins\n    audience: vault.internal\n"), map[string]provider.Type{"logins": loginType{p}})
	must.OK(t, err)
	d.SetProviders(set, 2, time.Second)
	cfg := DefaultIdentityConfig()
	cfg.SetupBudget = 2 * time.Second
	cfg.RetryMin = 100 * time.Millisecond
	d.identityConfig = &cfg
	w := &instanceGrantWorld{d: d, p: p, root: t.TempDir()}
	w.answer = func(_ int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		return grantedAnswer(req, "db", "payments-app"), nil
	}
	d.identityMint = func(_ context.Context, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		w.asked = append(w.asked, req)
		return w.answer(len(w.asked), req)
	}
	return wireHoldings(w)
}

// wireHoldings answers the mints that ask for identities by w's mints, and
// leaves the grants' to the world.
func wireHoldings(base *instanceGrantWorld) *holdingsWorld {
	w := &holdingsWorld{instanceGrantWorld: base, mints: &identityMints{}, masker: &recordingMasker{}}
	// A fake clock moves as far as a test needs, tokens are stamped by the real one.
	base.d.identityConfig.MaxClockSkew = 1000 * 24 * time.Hour
	w.mints.reply = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		return tokens(n, req, 3600), nil
	}
	grants := w.d.identityMint
	w.d.identityMint = func(ctx context.Context, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		bare := false
		for _, tok := range req.GetTokens() {
			bare = bare || !strings.HasPrefix(tok.GetName(), "grant:")
		}
		if !bare {
			return grants(ctx, req)
		}
		w.mints.mu.Lock()
		w.mints.n++
		n := w.mints.n
		w.mints.reqs = append(w.mints.reqs, req)
		w.mints.mu.Unlock()
		resp, err := w.mints.reply(n, req)
		if ctx.Err() != nil {
			w.gone.Add(1)
		}
		return resp, err
	}
	return w
}

// held holds spec's identities and credentials with a clock that frees
// what free says, and activates them in the world's root.
func (w *holdingsWorld) held(t *testing.T, spec *eventsources.ServiceSpec, clock identityClock) (*instanceGrants, *instanceFailure) {
	t.Helper()
	g, f := w.hold(spec)
	if f != nil {
		return nil, f
	}
	if g == nil {
		t.Fatal("a spec that declares something holds nothing")
	}
	root := w.root
	t.Cleanup(func() {
		g.close()
		// Sealed, as the workspace's removal finds them.
		_ = removeSealedTree(root)
	})
	if clock != nil {
		g.clock = clock
	}
	return g, g.activate(context.Background(), w.masker)
}

func identitySpec(ids ...eventsources.SpecIdentity) *eventsources.ServiceSpec {
	return &eventsources.ServiceSpec{Source: eventsources.SpecSource{ID: "evs-0123456789abcdef", Name: "orders", Namespace: "payments"}, Identities: ids}
}

func readFile(t *testing.T, parts ...string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(parts...))
	must.OK(t, err)
	return string(raw)
}

// TestInstanceHoldings_IdentitiesAreAskedByNameAndAudience: the instance
// asks for each identity by its name and audience as its own, and holds the
// token in a read-only directory under its workspace, masked.
func TestInstanceHoldings_IdentitiesAreAskedByNameAndAudience(t *testing.T) {
	w := newHoldingsWorld(t)
	g, f := w.held(t, identitySpec(
		eventsources.SpecIdentity{Name: "api", Audience: "https://api.example", Refresh: required},
		eventsources.SpecIdentity{Name: "audit", Audience: "https://audit.example", Refresh: bestEffort}), newGateClock(false, true))
	if f != nil {
		t.Fatal(f)
	}
	reqs := w.mints.asked()
	if len(reqs) != 1 {
		t.Fatalf("%d identity mints", len(reqs))
	}
	req := reqs[0]
	if req.GetInstance().GetEventSourceId() != "evs-0123456789abcdef" || req.GetServiceSpecSha256() != strings.Repeat("d", 64) || req.GetRunId() != "" || len(req.GetTokens()) != 2 ||
		req.GetTokens()[0].GetName() != "api" || req.GetTokens()[0].GetAudience() != "https://api.example" ||
		req.GetTokens()[1].GetName() != "audit" || req.GetTokens()[1].GetAudience() != "https://audit.example" {
		t.Fatalf("mint request = %+v", req)
	}
	dir, creds := g.dirs()
	if dir != filepath.Join(w.root, "identity") || creds != "" {
		t.Fatalf("dirs %q, %q", dir, creds)
	}
	if got := readFile(t, dir, "api", "token"); got != "jwt-api-1" {
		t.Errorf("api's token is %q", got)
	}
	if got := readFile(t, dir, "audit", "token"); got != "jwt-audit-1" {
		t.Errorf("audit's token is %q", got)
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o555 {
		t.Errorf("the directory is %v, %v", info, err)
	}
	if strings.Join(w.masker.added, ",") != "identity:api:1,identity:audit:1" && strings.Join(w.masker.added, ",") != "identity:audit:1,identity:api:1" {
		t.Errorf("masked %v", w.masker.added)
	}
}

// TestInstanceHoldings_ASpecThatDeclaresNothingHoldsNothing: neither a mint
// nor a directory.
func TestInstanceHoldings_ASpecThatDeclaresNothingHoldsNothing(t *testing.T) {
	w := newHoldingsWorld(t)
	g, f := w.hold(identitySpec())
	if g != nil || f != nil || len(w.asked) != 0 {
		t.Fatalf("%+v, %+v after %d mints", g, f, len(w.asked))
	}
	var none *instanceGrants
	if a, b := none.dirs(); a != "" || b != "" {
		t.Errorf("a nil holding has dirs %q, %q", a, b)
	}
	none.close()
}

// TestInstanceHoldings_IdentitiesAreRefreshed: a token is replaced at its
// refresh, the instance asks again by the same request, and the replaced
// token is what the container reads.
func TestInstanceHoldings_IdentitiesAreRefreshed(t *testing.T) {
	w := newHoldingsWorld(t)
	third, release := make(chan struct{}), make(chan struct{})
	w.mints.reply = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		if n == 3 {
			// The second refresh: the first has been written by now, and
			// nothing is until the test lets this one go.
			close(third)
			<-release
		}
		return tokens(n, req, 3600), nil
	}
	g, f := w.held(t, identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "https://api.example", Refresh: required}), newGateClock(false, true))
	if f != nil {
		t.Fatal(f)
	}
	stopped := make(chan *instanceFailure, 1)
	g.start(context.Background(), func(f *instanceFailure) { stopped <- f })
	<-third
	if got := readFile(t, w.root, "identity", "api", "token"); got != "jwt-api-2" {
		t.Errorf("after a refresh the token is %q", got)
	}
	close(release)
	g.close()
	reqs := w.mints.asked()
	if len(reqs) < 3 || reqs[1].GetTokens()[0].GetName() != "api" || reqs[1].GetTokens()[0].GetAudience() != "https://api.example" || reqs[1].GetInstance().GetEventSourceId() != "evs-0123456789abcdef" {
		t.Errorf("refresh requests %+v", reqs)
	}
	select {
	case f := <-stopped:
		t.Errorf("an instance that kept its tokens was stopped: %+v", f)
	default:
	}
}

// TestInstanceHoldings_TheSetupAsksAgain: what the engine answers at an
// instance's start is asked again within the setup budget, except that this
// Orker may not mint at the pool.
func TestInstanceHoldings_TheSetupAsksAgain(t *testing.T) {
	held := func(value string) error {
		err := connect.NewError(connect.CodeUnavailable, errors.New("IDENTITY_UNAVAILABLE: not now"))
		err.Meta().Set("Ork-Held", value)
		return err
	}
	for name, tc := range map[string]struct {
		answer func(n int) error
		reason string
		mints  int
	}{
		"record-missing, then issued": {answer: func(n int) error {
			if n == 1 {
				return held("record-missing")
			}
			return nil
		}, mints: 2},
		"revoke-pending, then issued": {answer: func(n int) error {
			if n < 3 {
				return held("revoke-pending")
			}
			return nil
		}, mints: 3},
		"revoked, then issued": {answer: func(n int) error {
			if n == 1 {
				return connect.NewError(connect.CodeFailedPrecondition, errors.New("IDENTITY_REVOKED: the save was revoked"))
			}
			return nil
		}, mints: 2},
		"not permitted at the pool ends it": {answer: func(int) error {
			return connect.NewError(connect.CodePermissionDenied, errors.New(eventsources.ReasonHostNotPermitted+": Orker o lacks identity.token.mint at pool main"))
		}, reason: eventsources.ReasonHostNotPermitted, mints: 1},
		"unavailable until the budget ends": {answer: func(int) error { return held("record-missing") }, reason: eventsources.ReasonIdentityUnavailable, mints: -1},
	} {
		t.Run(name, func(t *testing.T) {
			w := newHoldingsWorld(t)
			w.mints.reply = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
				if err := tc.answer(n); err != nil {
					return nil, err
				}
				return tokens(n, req, 3600), nil
			}
			_, f := w.held(t, identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: required}), newGateClock(false, true))
			if tc.reason == "" {
				if f != nil {
					t.Fatal(f)
				}
			} else if f == nil || f.Reason != tc.reason {
				t.Fatalf("failure %+v, want %s", f, tc.reason)
			}
			if got := len(w.mints.asked()); tc.mints >= 0 && got != tc.mints {
				t.Errorf("%d mints, want %d", got, tc.mints)
			}
			if tc.reason != "" {
				if _, err := os.Stat(filepath.Join(w.root, "identity", "api", "token")); err == nil {
					t.Error("a token is on disk for an instance that failed to start")
				}
			}
		})
	}
}

// TestInstanceHoldings_ARevokedRefreshIsAskedAgain: an instance is never
// stopped for a revoked answer; it keeps asking, and takes the token the
// source's own save gives once there is one.
func TestInstanceHoldings_ARevokedRefreshIsAskedAgain(t *testing.T) {
	w := newHoldingsWorld(t)
	fifth, release := make(chan struct{}), make(chan struct{})
	w.mints.reply = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		switch n {
		case 2, 3:
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("IDENTITY_REVOKED: the save was revoked"))
		case 5:
			close(fifth)
			<-release
		}
		return tokens(n, req, 3600), nil
	}
	g, f := w.held(t, identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: required}), newGateClock(false, true))
	if f != nil {
		t.Fatal(f)
	}
	stopped := make(chan *instanceFailure, 1)
	g.start(context.Background(), func(f *instanceFailure) { stopped <- f })
	select {
	case <-fifth:
	case f := <-stopped:
		t.Fatalf("a revoked answer stopped the instance: %+v", f)
	}
	// The two refusals were asked past; the fourth answer is on disk.
	if got := readFile(t, w.root, "identity", "api", "token"); got != "jwt-api-4" {
		t.Errorf("the token is %q", got)
	}
	close(release)
	g.close()
	select {
	case f := <-stopped:
		t.Errorf("a revoked answer stopped the instance: %+v", f)
	default:
	}
}

// TestInstanceHoldings_ATokenThatExpiresStopsTheInstance: a required token
// that no refresh replaced ends the instance for IDENTITY_REFRESH_FAILED; a
// best_effort one only says so.
func TestInstanceHoldings_ATokenThatExpiresStopsTheInstance(t *testing.T) {
	for name, tc := range map[string]struct {
		refresh string
		stops   bool
	}{"required": {refresh: required, stops: true}, "best effort": {refresh: bestEffort}} {
		t.Run(name, func(t *testing.T) {
			w := newHoldingsWorld(t)
			var once sync.Once
			expired := make(chan struct{})
			w.mints.reply = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
				if n == 1 {
					return tokens(n, req, 60), nil
				}
				return nil, connect.NewError(connect.CodeUnavailable, errors.New("IDENTITY_UNAVAILABLE: not now"))
			}
			clock := newGateClock(true, false)
			g, f := w.held(t, identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: tc.refresh}), clock)
			if f != nil {
				t.Fatal(f)
			}
			g.onExpired = func(string) { once.Do(func() { close(expired) }) }
			stopped := make(chan *instanceFailure, 1)
			g.start(context.Background(), func(f *instanceFailure) { stopped <- f })
			if tc.stops {
				f := <-stopped
				if f.Reason != eventsources.ReasonIdentityRefreshFailed || !strings.Contains(f.Detail, `"api"`) {
					t.Errorf("stopped with %+v", f)
				}
				return
			}
			<-expired
			g.close()
			select {
			case f := <-stopped:
				t.Errorf("a best_effort token that expired stopped the instance: %+v", f)
			default:
			}
		})
	}
}

// TestInstanceHoldings_CredentialsAreIssuedAndKeptUntilClose: a credential
// is asked for through its grant, issued into a directory of its own under the
// workspace, kept by a loop that runs until the instance is stopped, and its
// login closed then and not before.
func TestInstanceHoldings_CredentialsAreIssuedAndKeptUntilClose(t *testing.T) {
	w := newHoldingsWorld(t)
	spec := identitySpec()
	spec.Credentials = []eventsources.SpecCredential{{Name: "db", Grant: "db", Path: "creds/db", Refresh: required}}
	g, f := w.held(t, spec, nil)
	if f != nil {
		t.Fatal(f)
	}
	if len(w.asked) != 1 || len(w.asked[0].GetTokens()) != 1 || w.asked[0].GetTokens()[0].GetName() != "grant:db" {
		t.Fatalf("asked %+v", w.asked)
	}
	if len(w.mints.asked()) != 0 {
		t.Errorf("a credential asked for an identity of its own")
	}
	_, creds := g.dirs()
	if creds != filepath.Join(w.root, "credentials") {
		t.Fatalf("credentials at %q", creds)
	}
	if got := readFile(t, creds, "db", "password"); got != "a-leased-password-value" {
		t.Errorf("password %q", got)
	}
	if info, err := os.Stat(creds); err != nil || info.Mode().Perm() != 0o555 {
		t.Errorf("the credentials directory is %v, %v", info, err)
	}
	if !contains(w.masker.added, "a-leased-password-value") && len(w.masker.added) == 0 {
		t.Errorf("nothing masked")
	}
	g.start(context.Background(), func(f *instanceFailure) { t.Errorf("stopped: %+v", f) })
	select {
	case <-g.engineDone:
		t.Fatal("the credentials' loop ended while the instance runs")
	default:
	}
	w.p.mu.Lock()
	closed := w.p.closed
	w.p.mu.Unlock()
	if closed != 0 {
		t.Errorf("a login was closed while the instance runs: %d", closed)
	}
	g.close()
	select {
	case <-g.engineDone:
	default:
		t.Error("the credentials' loop was not ended by the stop")
	}
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	if w.p.closed != 1 {
		t.Errorf("%d logins closed", w.p.closed)
	}
	g.close()
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if strings.Contains(s, want) {
			return true
		}
	}
	return false
}

// TestInstanceHoldings_ASecretOnlySpecClosesItsLoginsAtOnce: with no
// credential to keep, nothing of the logins outlasts the secrets' read.
func TestInstanceHoldings_ASecretOnlySpecClosesItsLoginsAtOnce(t *testing.T) {
	w := newHoldingsWorld(t)
	g, f := w.hold(grantSpec(eventsources.SpecSecret{Name: "db-url", Source: "vault:secret/db#url", Grant: "db"}))
	if f != nil {
		t.Fatal(f)
	}
	defer g.close()
	w.p.mu.Lock()
	defer w.p.mu.Unlock()
	if w.p.closed != 1 {
		t.Errorf("%d logins closed", w.p.closed)
	}
}

// TestInstanceHoldings_ACredentialThatCannotBeKeptStopsTheInstance: the
// engine's stop is the instance's, said once, whether it comes before the
// loop starts or after, as the reason the source's author can act on.
func TestInstanceHoldings_ACredentialThatCannotBeKeptStopsTheInstance(t *testing.T) {
	for name, before := range map[string]bool{"before the loop starts": true, "after": false} {
		t.Run(name, func(t *testing.T) {
			w := newHoldingsWorld(t)
			spec := identitySpec()
			spec.Credentials = []eventsources.SpecCredential{{Name: "db", Grant: "db", Path: "creds/db", Refresh: required}}
			g, f := w.held(t, spec, nil)
			if f != nil {
				t.Fatal(f)
			}
			var told []*instanceFailure
			var mu sync.Mutex
			onStop := func(f *instanceFailure) { mu.Lock(); told = append(told, f); mu.Unlock() }
			stop := func() {
				g.credentialStopped(provider.Failure{Outcome: provider.Outcome{Reason: eventsources.ReasonCredentialRefreshFailed}, Detail: "credential \"db\" expired"})
				g.credentialStopped(provider.Failure{Outcome: provider.Outcome{Reason: eventsources.ReasonCredentialRefused}, Detail: "twice"})
			}
			if before {
				stop()
				g.start(context.Background(), onStop)
			} else {
				g.start(context.Background(), onStop)
				stop()
			}
			g.close()
			mu.Lock()
			defer mu.Unlock()
			if len(told) != 1 || told[0].Reason != eventsources.ReasonCredentialRefreshFailed || !strings.Contains(told[0].Detail, "expired") {
				t.Errorf("told %+v", told)
			}
		})
	}
}

// TestInstanceHoldings_NothingOutlastsTheStop: what a hold started is
// ended and waited for by close, the refresh's own call included, whatever
// state the instance is in, and a second close does nothing.
func TestInstanceHoldings_NothingOutlastsTheStop(t *testing.T) {
	w := newHoldingsWorld(t)
	inCall := make(chan struct{})
	w.d.identityMint = func(ctx context.Context, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		bare := false
		for _, tok := range req.GetTokens() {
			bare = bare || !strings.HasPrefix(tok.GetName(), "grant:")
		}
		if !bare {
			return nil, errors.New("no grants here")
		}
		w.mints.mu.Lock()
		w.mints.n++
		n := w.mints.n
		w.mints.mu.Unlock()
		if n == 2 {
			close(inCall)
			<-ctx.Done()
			w.gone.Add(1)
			return nil, ctx.Err()
		}
		return tokens(n, req, 3600), nil
	}
	spec := identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: required})
	g, f := w.held(t, spec, newGateClock(false, true))
	if f != nil {
		t.Fatal(f)
	}
	g.start(context.Background(), func(f *instanceFailure) { t.Errorf("stopped: %+v", f) })
	<-inCall
	g.close()
	if w.gone.Load() != 1 {
		t.Errorf("the refresh's call was not ended by the stop")
	}
	g.close()
	// A stop that never started the loops ends them too.
	w.root = t.TempDir()
	g2, f := w.held(t, spec, newGateClock(false, true))
	if f != nil {
		t.Fatal(f)
	}
	g2.close()
}

// TestServiceWorkspace_MountsWhatIsDeclared: the identity and credentials
// directories are mounted read-only where a task finds them, and only when the
// instance holds them.
func TestServiceWorkspace_MountsWhatIsDeclared(t *testing.T) {
	for name, tc := range map[string]struct {
		identity, credentials string
		want                  map[string]string
	}{
		"neither":     {want: map[string]string{}},
		"identities":  {identity: "/ws/identity", want: map[string]string{"/orkstack/identity": "/ws/identity"}},
		"credentials": {credentials: "/ws/credentials", want: map[string]string{"/orkstack/credentials": "/ws/credentials"}},
		"both":        {identity: "/ws/identity", credentials: "/ws/credentials", want: map[string]string{"/orkstack/identity": "/ws/identity", "/orkstack/credentials": "/ws/credentials"}},
	} {
		t.Run(name, func(t *testing.T) {
			w := &serviceWorkspace{input: "/ws/input", ask: "/ws/ask", identity: tc.identity, credentials: tc.credentials}
			got := map[string]string{}
			for _, m := range w.mounts() {
				if !m.ReadOnly {
					t.Errorf("%s is writable", m.Destination)
				}
				got[m.Destination] = m.Source
			}
			delete(got, "/orkstack/input")
			delete(got, servicehost.PathAsk)
			if len(got) != len(tc.want) {
				t.Fatalf("mounts %v, want %v", got, tc.want)
			}
			for dest, src := range tc.want {
				if got[dest] != src {
					t.Errorf("%s from %q, want %q", dest, got[dest], src)
				}
			}
		})
	}
}

// TestServiceContainer_HoldsItsIdentitiesAndCredentials: a start with
// declared identities and credentials mounts them read-only, runs their
// loops beside the container, and a stop ends the loops and leaves nothing.
func TestServiceContainer_HoldsItsIdentitiesAndCredentials(t *testing.T) {
	a, rt, start, own := serviceRig(t)
	w := newHoldingsWorldOn(t, a.dispatcher)
	start.spec.Secrets = nil
	start.spec.Identities = []eventsources.SpecIdentity{{Name: "api", Audience: "https://api.example", Refresh: required}}
	start.spec.Credentials = []eventsources.SpecCredential{{Name: "db", Grant: "db", Path: "creds/db", Refresh: required}}
	root, f := a.serviceRoot(start.name)
	if f != nil {
		t.Fatal(f)
	}
	if root != filepath.Join(own, "one") {
		t.Fatalf("the root is %q", root)
	}
	g, f := a.dispatcher.holdInstanceGrants(t.Context(), instanceRef(), start.spec, root, slog.New(slog.DiscardHandler))
	if f != nil {
		t.Fatal(f)
	}
	g.clock = newGateClock(false, true)
	start.granted = g
	var ended []*instanceFailure
	start.onHeldEnds = func(f *instanceFailure) { ended = append(ended, f) }
	c, f := a.startService(t.Context(), start)
	if f != nil {
		t.Fatal(f)
	}
	// Its loops run beside the container from the start.
	select {
	case <-g.engineDone:
		t.Error("the credentials' loop is not running once the container is")
	default:
	}
	mounts := map[string]Mount{}
	for _, m := range rt.spec.Mounts {
		mounts[m.Destination] = m
	}
	for dest, dir := range map[string]string{"/orkstack/identity": "identity", "/orkstack/credentials": "credentials"} {
		m, ok := mounts[dest]
		if !ok || !m.ReadOnly || m.Source != filepath.Join(own, "one", dir) {
			t.Errorf("%s mounted as %+v", dest, m)
		}
	}
	if got := readFile(t, own, "one", "identity", "api", "token"); !strings.HasPrefix(got, "jwt-api-") {
		t.Errorf("token %q", got)
	}
	if got := readFile(t, own, "one", "credentials", "db", "password"); got != "a-leased-password-value" {
		t.Errorf("password %q", got)
	}
	if f := c.stop(t.Context(), 20); f != nil {
		t.Fatal(f)
	}
	select {
	case <-g.engineDone:
	default:
		t.Error("the credentials' loop outlived the container's stop")
	}
	select {
	case <-g.refresherDone:
	default:
		t.Error("the identities' loop outlived the container's stop")
	}
	_ = w
	leftNothing(t, rt, own)
}

// TestServiceContainer_AStartThatFailsAfterTheHoldClosesIt: a hold whose start
// fails (here its container's network) leaves no loop and no login.
func TestServiceContainer_AStartThatFailsAfterTheHoldClosesIt(t *testing.T) {
	a, rt, start, own := serviceRig(t)
	newHoldingsWorldOn(t, a.dispatcher)
	rt.fail = map[string]error{"network": errors.New("boom")}
	start.spec.Secrets = nil
	start.spec.Credentials = []eventsources.SpecCredential{{Name: "db", Grant: "db", Path: "creds/db", Refresh: required}}
	root, _ := a.serviceRoot(start.name)
	g, f := a.dispatcher.holdInstanceGrants(t.Context(), instanceRef(), start.spec, root, slog.New(slog.DiscardHandler))
	if f != nil {
		t.Fatal(f)
	}
	start.granted = g
	if _, f := a.startService(t.Context(), start); f == nil {
		t.Fatal("started")
	}
	select {
	case <-g.closed:
	default:
		t.Error("the hold of a start that failed was not closed")
	}
	leftNothing(t, rt, own)
}

// TestIdentityRefresher_AnswersAreReadByTheOwner: a task's refresher reads a
// failed mint by the task's table, where IDENTITY_REVOKED ends it, and is
// unchanged by the instance's way of reading it, which is the refresher's
// only when it is given one.
func TestIdentityRefresher_AnswersAreReadByTheOwner(t *testing.T) {
	for name, tc := range map[string]struct {
		reading func(error) mintAnswer
		reason  string // the setup's failure, "" for none
	}{
		"a task's":      {reason: "IDENTITY_REVOKED"},
		"an instance's": {reading: (&holdings{d: &OCIDispatcher{}}).readMint},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newRefreshRig(t, "api")
			rig.r.reading = tc.reading
			rig.answers = []func() (*orkstackv1.MintAttemptTokensResponse, error){refused(connect.CodeFailedPrecondition, "IDENTITY_REVOKED"), rig.issued(0, "api")}
			f := rig.r.Setup(context.Background())
			switch {
			case tc.reason == "" && f != nil:
				t.Fatalf("failed with %+v", f)
			case tc.reason != "" && (f == nil || f.Reason != tc.reason):
				t.Fatalf("failed with %+v, want %s", f, tc.reason)
			}
			if want := map[bool]int{true: 1, false: 2}[tc.reason != ""]; rig.asked != want {
				t.Errorf("%d mints, want %d", rig.asked, want)
			}
		})
	}
}

// TestInstanceHoldings_ASecondCloseWaitsForTheFirst: whoever closes after
// another returns only once the loops have ended.
func TestInstanceHoldings_ASecondCloseWaitsForTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newHoldingsWorld(t)
		inCall, release := make(chan struct{}), make(chan struct{})
		var ended atomic.Bool
		w.mints.reply = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			if n == 2 {
				// A refresh that ignores its context until it is let go.
				close(inCall)
				<-release
				ended.Store(true)
				return nil, errors.New("gave up")
			}
			return tokens(n, req, 3600), nil
		}
		g, f := w.held(t, identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: required}), newGateClock(false, true))
		if f != nil {
			t.Fatal(f)
		}
		g.start(context.Background(), func(*instanceFailure) {})
		<-inCall
		var sawEnded [2]atomic.Bool
		var wg sync.WaitGroup
		for i := range sawEnded {
			wg.Go(func() {
				g.close()
				sawEnded[i].Store(ended.Load())
			})
		}
		synctest.Wait()
		close(release)
		wg.Wait()
		if !sawEnded[0].Load() || !sawEnded[1].Load() {
			t.Errorf("a close returned before the loops ended: %v %v", sawEnded[0].Load(), sawEnded[1].Load())
		}
	})
}

// TestInstanceHoldings_CloseIsBounded: a loop that ignores its stop is
// given its bound and then left, said at Warn, and close says it did not end;
// when it does end at last, settled closes.
func TestInstanceHoldings_CloseIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newHoldingsWorld(t)
		inCall, release := make(chan struct{}), make(chan struct{})
		w.mints.reply = func(n int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
			if n == 2 {
				close(inCall)
				<-release
				return nil, errors.New("gave up")
			}
			return tokens(n, req, 3600), nil
		}
		g, f := w.held(t, identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: required}), newGateClock(false, true))
		if f != nil {
			t.Fatal(f)
		}
		var logs bytes.Buffer
		g.logger = slog.New(slog.NewTextHandler(&logs, nil))
		g.closeBound = 10 * time.Second
		g.start(context.Background(), func(*instanceFailure) {})
		<-inCall
		began := time.Now()
		if g.close() {
			t.Fatal("close says the loops ended")
		}
		if took := time.Since(began); took != 10*time.Second {
			t.Errorf("close took %s", took)
		}
		if !strings.Contains(logs.String(), "level=WARN") {
			t.Errorf("not said: %q", logs.String())
		}
		select {
		case <-g.settled:
			t.Fatal("settled while a loop runs")
		default:
		}
		close(release)
		synctest.Wait()
		select {
		case <-g.settled:
		default:
			t.Error("not settled after the loop ended")
		}
		if g.close() {
			t.Error("a later close forgets the bound was passed")
		}
	})
}

// TestServiceContainer_AWorkspaceIsNotRemovedUnderALiveLoop: a stop whose
// loop outlives its bound keeps the workspace until the loop has ended.
func TestServiceContainer_AWorkspaceIsNotRemovedUnderALiveLoop(t *testing.T) {
	a, _, start, own := serviceRig(t)
	newHoldingsWorldOn(t, a.dispatcher)
	inCall, release := make(chan struct{}), make(chan struct{})
	var n atomic.Int32
	a.dispatcher.identityMint = func(_ context.Context, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
		if n.Add(1) == 2 {
			close(inCall)
			<-release
			return nil, errors.New("gave up")
		}
		return tokens(int(n.Load()), req, 3600), nil
	}
	start.spec.Secrets = nil
	start.spec.Identities = []eventsources.SpecIdentity{{Name: "api", Audience: "a", Refresh: required}}
	root, _ := a.serviceRoot(start.name)
	g, f := a.dispatcher.holdInstanceGrants(t.Context(), instanceRef(), start.spec, root, slog.New(slog.DiscardHandler))
	if f != nil {
		t.Fatal(f)
	}
	g.clock, g.closeBound = newGateClock(false, true), 50*time.Millisecond
	start.granted = g
	start.onHeldEnds = func(*instanceFailure) {}
	c, f := a.startService(t.Context(), start)
	if f != nil {
		t.Fatal(f)
	}
	<-inCall
	if f := c.stop(t.Context(), 20); f != nil {
		t.Fatal(f)
	}
	if _, err := os.Stat(filepath.Join(own, "one", "identity")); err != nil {
		t.Fatalf("the workspace was removed under a live loop: %v", err)
	}
	close(release)
	<-g.settled
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(own, "one")); errors.Is(err, os.ErrNotExist) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the workspace was never removed")
		}
		runtime.Gosched()
	}
}

// TestInstanceHoldings_StartAfterCloseRunsNothing: a hold that was closed
// before it started starts no loop and tells nobody.
func TestInstanceHoldings_StartAfterCloseRunsNothing(t *testing.T) {
	w := newHoldingsWorld(t)
	spec := identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: required})
	spec.Credentials = []eventsources.SpecCredential{{Name: "db", Grant: "db", Path: "creds/db", Refresh: required}}
	g, f := w.held(t, spec, newGateClock(false, true))
	if f != nil {
		t.Fatal(f)
	}
	if !g.close() {
		t.Fatal("a hold with no loops did not end")
	}
	before := len(w.mints.asked())
	g.start(context.Background(), func(f *instanceFailure) { t.Errorf("told %+v", f) })
	g.credentialStopped(provider.Failure{Outcome: provider.Outcome{Reason: eventsources.ReasonCredentialRefused}, Detail: "late"})
	if g.running.Load() || g.started || len(w.mints.asked()) != before {
		t.Errorf("a loop ran: running %v, started %v, %d mints after %d", g.running.Load(), g.started, len(w.mints.asked()), before)
	}
	for _, done := range []chan struct{}{g.engineDone, g.refresherDone} {
		select {
		case <-done:
		default:
			t.Error("a loop's channel is open after close")
		}
	}
}

// TestInstanceHoldings_RefusalsOfThisOrkerAreCounted: what the engine refuses
// this Orker itself, at the instance's mints, moves the counters a task's do.
func TestInstanceHoldings_RefusalsOfThisOrkerAreCounted(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"unauthenticated":   {connect.NewError(connect.CodeUnauthenticated, errors.New("no credential")), "engine " + EngineRefusedOrker},
		"permission denied": {connect.NewError(connect.CodePermissionDenied, errors.New("no role")), "engine " + EngineRefusedOrker},
		"could not read":    {connect.NewError(connect.CodeInvalidArgument, errors.New("bad request")), "engine " + EngineCouldNotRead},
	} {
		t.Run(name, func(t *testing.T) {
			w := newHoldingsWorld(t)
			heard := &heardIdentity{}
			w.d.Identities = heard
			n := 0
			w.mints.reply = func(call int, req *orkstackv1.MintAttemptTokensRequest) (*orkstackv1.MintAttemptTokensResponse, error) {
				if n++; n == 1 {
					return nil, tc.err
				}
				return tokens(call, req, 3600), nil
			}
			if _, f := w.held(t, identitySpec(eventsources.SpecIdentity{Name: "api", Audience: "a", Refresh: required}), newGateClock(false, true)); f != nil && f.Reason != eventsources.ReasonHostNotPermitted {
				t.Fatal(f)
			}
			heard.mu.Lock()
			defer heard.mu.Unlock()
			if len(heard.heard) == 0 || heard.heard[0] != tc.want {
				t.Errorf("heard %q, want %q first", heard.heard, tc.want)
			}
		})
	}
}

// TestInstanceHoldings_TheEnginesLinesAreMasked: a line the credentials
// engine says is logged through the instance's mask, one said before the mask
// is known included.
func TestInstanceHoldings_TheEnginesLinesAreMasked(t *testing.T) {
	w := newHoldingsWorld(t)
	spec := identitySpec()
	spec.Credentials = []eventsources.SpecCredential{{Name: "db", Grant: "db", Path: "creds/db", Refresh: required}}
	g, f := w.hold(spec)
	if f != nil {
		t.Fatal(f)
	}
	root := w.root
	t.Cleanup(func() { g.close(); _ = removeSealedTree(root) })
	var logs bytes.Buffer
	g.logger = slog.New(slog.NewTextHandler(&logs, nil))
	g.taskLine("[ork] early hunter2-secret line")
	if strings.Contains(logs.String(), "early") {
		t.Fatal("a line was logged before its mask was known")
	}
	mask := w.d.newAttemptMask(nil)
	if _, err := mask.Add("test", []byte("hunter2-secret")); err != nil {
		t.Fatal(err)
	}
	if f := g.activate(context.Background(), mask); f != nil {
		t.Fatal(f)
	}
	g.taskLine("[ork] late hunter2-secret line")
	out := logs.String()
	if strings.Contains(out, "hunter2-secret") || !strings.Contains(out, "early") || !strings.Contains(out, "late") {
		t.Errorf("logged %q", out)
	}
}
