package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/telemetry"
)

// scriptedSignin answers GetSignin with the answer its bearer names.
type scriptedSignin struct {
	orkstackv1connect.UnimplementedAuthServiceHandler
	answers map[string]*orkstackv1.GetSigninResponse
}

func (e scriptedSignin) GetSignin(_ context.Context, req *connect.Request[orkstackv1.GetSigninRequest]) (*connect.Response[orkstackv1.GetSigninResponse], error) {
	a, ok := e.answers[strings.TrimPrefix(req.Header().Get("Authorization"), "Bearer ")]
	if !ok {
		return nil, connect.NewError(connect.CodeUnauthenticated, nil)
	}
	return connect.NewResponse(a), nil
}

// jwtLiving is a token whose claims say it lives seconds: only its life is
// read, never its signature.
func jwtLiving(name string, seconds int64) string {
	enc := base64.RawURLEncoding.EncodeToString
	return enc([]byte(`{"alg":"RS256"}`)) + "." + enc([]byte(fmt.Sprintf(`{"sub":%q,"iat":1800000000,"exp":%d}`, name, 1800000000+seconds))) + ".c2ln"
}

// TestCheckEngineCredential_Attestor: an Orker that says which attestor its
// credential comes from boots only when the engine names the same one; one
// whose pool, or every pool, the engine refuses it does not boot, naming
// the pool and the reason; a token that lives longer than 10 minutes is
// warned of (e63-design.md §4.3).
func TestCheckEngineCredential_Attestor(t *testing.T) {
	k8s := jwtLiving("k8s", 600)
	long := jwtLiving("long", 3600)
	answers := map[string]*orkstackv1.GetSigninResponse{
		k8s:           {OrkerId: "cluster/gpu/orker-0/u1", Attestor: "kubernetes"},
		long:          {OrkerId: "cluster/gpu/orker-0/u1", Attestor: "kubernetes"},
		"static":      {OrkerId: "edge-1"},
		"refused-gpu": {OrkerId: "edge-1", OrkerRefusals: []*orkstackv1.OrkerRefusal{{Pool: "gpu", Reason: "ORKER_NOT_ATTESTED"}}},
		"disabled":    {OrkerId: "edge-1", OrkerRefusals: []*orkstackv1.OrkerRefusal{{Reason: "PRINCIPAL_DISABLED"}}},
	}
	mux := http.NewServeMux()
	mux.Handle(orkstackv1connect.NewAuthServiceHandler(scriptedSignin{answers: answers}))
	server := httptest.NewUnstartedServer(mux)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetHTTP1(true)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	check := func(token, attestor, pool string) (string, error) {
		t.Helper()
		var logs bytes.Buffer
		p := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(p, []byte(token), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := checkEngineCredential(context.Background(), orker.EngineSettings{URL: server.URL, Method: orker.EngineAuthTokenFile,
			TokenFile: p, Attestor: attestor, Pool: pool}, slog.New(slog.NewTextHandler(&logs, nil)))
		return logs.String(), err
	}
	for name, tc := range map[string]struct {
		token, attestor, pool, refused string
	}{
		"attested as it says":             {k8s, "kubernetes", "gpu", ""},
		"attested, saying nothing":        {k8s, "", "gpu", ""},
		"not attested, saying it is":      {"static", "kubernetes", "main", `"kubernetes"`},
		"attested by the other kind":      {k8s, "spiffe", "gpu", `"spiffe"`},
		"refused at its pool":             {"refused-gpu", "", "gpu", `pool "gpu" (ORKER_NOT_ATTESTED)`},
		"refused at another pool only":    {"refused-gpu", "", "main", ""},
		"disabled, refused at every pool": {"disabled", "", "main", "every pool (PRINCIPAL_DISABLED)"},
	} {
		_, err := check(tc.token, tc.attestor, tc.pool)
		if tc.refused == "" {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.refused) {
			t.Errorf("%s: %v; want a refusal naming %s", name, err, tc.refused)
		}
	}
	if logs, err := check(long, "kubernetes", "gpu"); err != nil || !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "3600") {
		t.Errorf("a token living an hour: %v; want a warning naming its life:\n%s", err, logs)
	}
	if logs, _ := check(k8s, "kubernetes", "gpu"); strings.Contains(logs, "level=WARN") {
		t.Errorf("a 10-minute token was warned of:\n%s", logs)
	}
	for name, s := range map[string]orker.EngineSettings{
		"an attestor no release knows":     {URL: server.URL, Method: orker.EngineAuthTokenFile, TokenFile: "/x", Attestor: "tpm"},
		"an attestor without a token file": {URL: server.URL, Method: orker.EngineAuthServiceAccount, ServiceAccount: "o", KeyFile: "/k", Attestor: "kubernetes"},
	} {
		if err := s.Validate(); err == nil || !strings.Contains(err.Error(), orker.EngineAuthAttestorVar) {
			t.Errorf("%s: %v; want a refusal naming %s", name, err, orker.EngineAuthAttestorVar)
		}
	}
}

// TestOrkerPolicy_AttestedTokenDirectory: the directory an attested token is
// projected into (the kubelet swaps its ..data link there) is among the
// Orker's own paths, so no task may name a file in it as a secret
// (e63-design.md §10, E63o).
func TestOrkerPolicy_AttestedTokenDirectory(t *testing.T) {
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	sibling := filepath.Join(dir, "..data")
	for _, p := range []string{token, sibling} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		attestor string
		refused  bool
	}{{"kubernetes", true}, {"", false}} {
		cfg := config{engine: orker.EngineSettings{URL: "https://ork.example.test", Method: orker.EngineAuthTokenFile, TokenFile: token, Attestor: tc.attestor}}
		err := orkerPolicy(cfg, telemetry.Config{}).AllowsSecretSource("file:" + sibling)
		if (err != nil) != tc.refused {
			t.Errorf("attestor %q: a file beside the token as a task's secret: %v; refused %v", tc.attestor, err, tc.refused)
		}
	}
}
