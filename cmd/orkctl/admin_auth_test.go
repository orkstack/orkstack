package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestAdminAuthLower lowers an observe deployment to asserted through the
// real mux: the command reads the record's etag and sends it back, and the
// record is rewritten.
func TestAdminAuthLower(t *testing.T) {
	t.Setenv(serverEnvVar, "")
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	guard := &api.ModeGuard{Store: artifacts.NewModeStoreOn(cas), Mode: authn.ModeObserve, ClaimTTL: time.Hour}
	if err := guard.Boot(ctx); err != nil {
		t.Fatal(err)
	}
	svc := api.NewService(api.Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
		AuditStore: artifacts.NewMemoryAuditStore()})
	admins, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"user:corp:root"}})
	if err != nil {
		t.Fatal(err)
	}
	access := &api.AccessControl{Mode: authn.ModeObserve, ModeRecord: guard, Configured: admins,
		Policies:      api.NewPolicyCache(artifacts.NewAccessStoreOn(cas), api.PolicyCacheOptions{Configured: admins}),
		Authenticator: &authn.Authenticator{}}
	self := engine.EngineDescription{Mode: "enforce", AdminsDigest: engine.ConfigDigest([]string{"user:corp:root"})}
	other := self
	other.AdminsDigest = engine.ConfigDigest(nil)
	access.Fleet = &api.FleetReport{Self: self, Presence: enginesListed{
		{Identity: "1@api@", Description: engine.EngineDescription{Mode: "asserted"}},
		{Identity: "2@other@", Description: other},
		{Identity: "3@self@", Description: self},
	}}
	access.Fleet.Check(ctx)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// orkctl sends no credential before P8; the stand-in gateway below hands
	// every request the configured admin, as authentication would.
	mux := api.NewMux(svc, api.MuxOptions{Access: access})
	root := &authn.Principal{Kind: authn.KindUser, ID: "user:corp:root", Issuer: "corp", Method: authn.MethodJWT}
	server := api.NewServer("127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(authn.WithPrincipal(r.Context(), root)))
	}))
	go func() { _ = server.Serve(listener) }()
	defer server.Close()
	base := "http://" + listener.Addr().String()

	run := func(args ...string) (string, string, int) {
		var out, errOut bytes.Buffer
		code := Execute(append(args, "--server", base), &out, &errOut)
		return out.String(), errOut.String(), code
	}
	out, errOut, code := run("admin", "auth", "status")
	if code != 0 || !strings.Contains(out, "recorded mode:  observe") {
		t.Fatalf("status = %d %q %q", code, out, errOut)
	}
	for _, want := range []string{"fleet checked:", "not enforcing:  1@api@ (asserted)", "differs:        2@other@ holds another auth.admins"} {
		if !strings.Contains(out, want) {
			t.Errorf("status lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "3@self@") || strings.Contains(out, "not enforcing:  2@other@") {
		t.Errorf("status lists an engine that enforces with this engine's lists:\n%s", out)
	}
	if _, errOut, code := run("admin", "auth", "lower", "enforce"); code == 0 {
		t.Fatalf("lowering to enforce succeeded: %q", errOut)
	}
	out, errOut, code = run("admin", "auth", "lower", "asserted")
	if code != 0 || !strings.Contains(out, "from observe to asserted") {
		t.Fatalf("lower = %d %q %q", code, out, errOut)
	}
	rec, _, err := artifacts.NewModeStoreOn(cas).Get(ctx)
	if err != nil || rec.Mode != authn.ModeAsserted {
		t.Fatalf("record = %+v, %v", rec, err)
	}
}

// enginesListed is a presence channel that lists these engines.
type enginesListed []engine.EnginePresence

func (e enginesListed) ObserveEngines(context.Context) ([]engine.EnginePresence, error) {
	return e, nil
}

// attestFleet is a fleet that agrees with digest.
type attestFleet struct{ digest string }

func (f attestFleet) ObserveEnginesOfEveryDeployment(context.Context) ([]engine.EnginePresence, error) {
	return []engine.EnginePresence{{Identity: "1@ork@", Description: engine.EngineDescription{Mode: "enforce", AttestDigest: f.digest}}}, nil
}

func (attestFleet) MissingCapability(context.Context, string, engine.CapabilityScope) ([]string, error) {
	return nil, nil
}

// TestAdminAuthRaise_OrkerAttestation raises the mode record's Orker
// attestation through the real mux: the command sends the record's etag and
// the pools to replace, says what it recorded, and is refused without
// --orker-attestation (e63-design.md §5).
func TestAdminAuthRaise_OrkerAttestation(t *testing.T) {
	t.Setenv(serverEnvVar, "")
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	own := &artifacts.OrkerAttestationMember{Rung: "enforce", Digest: "0123456789abcdef",
		Pools: map[string][]artifacts.AttestedSubject{"gpu": {{Kind: "spiffe", Subject: "claims:spire:sub=spiffe://d/orker/gpu/*",
			Issuer: "https://spire.example", Audience: "ork", MaxLifetime: "10m0s"}}}}
	now := time.Now()
	guard := &api.ModeGuard{Store: artifacts.NewModeStoreOn(cas), Mode: authn.ModeEnforce, ClaimTTL: time.Hour, AttestRung: "enforce", AttestMember: own,
		Now: func() time.Time { return now }}
	if err := guard.Boot(ctx); err != nil {
		t.Fatal(err)
	}
	svc := api.NewService(api.Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
		AuditStore: artifacts.NewMemoryAuditStore()})
	admins, err := authz.CompileConfiguration(authz.Configuration{Admins: []string{"user:corp:root"}})
	if err != nil {
		t.Fatal(err)
	}
	access := &api.AccessControl{Mode: authn.ModeObserve, ModeRecord: guard, Configured: admins,
		Policies:      api.NewPolicyCache(artifacts.NewAccessStoreOn(cas), api.PolicyCacheOptions{Configured: admins}),
		Authenticator: &authn.Authenticator{}, AttestFleet: attestFleet{own.Digest},
		AttestWait: func(context.Context, time.Duration) error { return nil }}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := api.NewMux(svc, api.MuxOptions{Access: access})
	root := &authn.Principal{Kind: authn.KindUser, ID: "user:corp:root", Issuer: "corp", Method: authn.MethodJWT}
	server := api.NewServer("127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.ServeHTTP(w, r.WithContext(authn.WithPrincipal(r.Context(), root)))
	}))
	go func() { _ = server.Serve(listener) }()
	defer server.Close()
	base := "http://" + listener.Addr().String()
	run := func(args ...string) (string, string, int) {
		var out, errOut bytes.Buffer
		code := Execute(append(args, "--server", base), &out, &errOut)
		return out.String(), errOut.String(), code
	}
	// Before the raise, this engine attests gpu and the record nothing.
	if out, errOut, code := run("admin", "auth", "status"); code != 0 || !strings.Contains(out, "attestation lag: gpu") {
		t.Fatalf("status before the raise = %d\nstdout: %s\nstderr: %s", code, out, errOut)
	}
	if _, errOut, code := run("admin", "auth", "raise"); code == 0 || !strings.Contains(errOut, "--orker-attestation") {
		t.Fatalf("raise with nothing to raise = %d %q; want a refusal naming --orker-attestation", code, errOut)
	}
	out, errOut, code := run("admin", "auth", "raise", "--orker-attestation")
	if code != 0 || !strings.Contains(out, "Orker attestation raised from off to enforce") || !strings.Contains(out, "gpu") {
		t.Fatalf("raise = %d\nstdout: %s\nstderr: %s", code, out, errOut)
	}
	rec, _, err := artifacts.NewModeStoreOn(cas).Get(ctx)
	if err != nil || rec.OrkerAttestation == nil || rec.OrkerAttestation.Rung != "enforce" {
		t.Fatalf("the record after the raise = %+v, %v", rec, err)
	}
	if out, _, _ := run("admin", "auth", "status"); strings.Contains(out, "attestation lag") {
		t.Fatalf("status after the raise still lags:\n%s", out)
	}
	// --replace-pool names a pool the request carries; one the record does
	// not attest is refused by the engine, named.
	if _, errOut, code := run("admin", "auth", "raise", "--orker-attestation", "--replace-pool", "main"); code == 0 || !strings.Contains(errOut, `"main"`) {
		t.Fatalf("--replace-pool main = %d %q", code, errOut)
	}
	// lower --orker-attestation goes one step at a time, and takes no MODE.
	if _, errOut, code := run("admin", "auth", "lower", "observe", "--orker-attestation", "observe"); code == 0 || !strings.Contains(errOut, "MODE") {
		t.Fatalf("a mode beside --orker-attestation = %d %q", code, errOut)
	}
	if _, errOut, code := run("admin", "auth", "lower", "--orker-attestation", "off"); code == 0 || !strings.Contains(errOut, "observe") {
		t.Fatalf("enforce to off = %d %q; want a refusal naming observe", code, errOut)
	}
	for _, step := range []struct{ rung, want string }{
		{"observe", "Orker attestation lowered from enforce to observe"},
		{"off", "Orker attestation lowered from observe to off"},
	} {
		now = now.Add(2 * api.ModeRecordWatchInterval) // off waits a minute after observe
		out, errOut, code := run("admin", "auth", "lower", "--orker-attestation", step.rung)
		if code != 0 || !strings.Contains(out, step.want) {
			t.Fatalf("lower --orker-attestation %s = %d\nstdout: %s\nstderr: %s", step.rung, code, out, errOut)
		}
	}
	if rec, _, err := artifacts.NewModeStoreOn(cas).Get(ctx); err != nil || rec.OrkerAttestation != nil {
		t.Fatalf("after lowering to off the record is %+v, %v", rec, err)
	}
}
