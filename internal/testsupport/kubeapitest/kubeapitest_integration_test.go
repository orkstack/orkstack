//go:build integration

package kubeapitest

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
)

// TestIntegration_APIServerIssuesPodBoundTokens is the stand-in's smoke test:
// the real API server answers, a token bound to a Pod carries the pod's name
// and uid and its namespace under `kubernetes.io`, lives exactly the
// expirationSeconds asked, and verifies against the published key set; a token
// bound to nothing names no pod; and one below the API server's minimum life
// is refused. It reports how long the pair took to be ready and how much
// memory they hold (E63-4, E63-9).
func TestIntegration_APIServerIssuesPodBoundTokens(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "by-hand"
	}
	s, err := Start(ctx, t, Options{Root: root + "/../../..", Audiences: []string{"orkstack-test"},
		Publish: []string{"8200"}, ProofID: id, Owner: dextest.ProcessOwner()})
	if errors.Is(err, ErrNoImage) && os.Getenv("ORK_REQUIRE_INFRA") != "1" {
		t.Skip(err) // under ORK_REQUIRE_INFRA=1 it fails below
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ready in %s; resident: etcd %s, kube-apiserver %s", s.Ready.Round(100*time.Millisecond),
		memory(ctx, t, s.EtcdID), memory(ctx, t, s.APIServerID))
	if s.Ready > 20*time.Second {
		t.Logf("WARNING: ready in %s, past the 20 s budget", s.Ready)
	}

	// A port a joining container (Vault) listens on is published on loopback.
	if addr, err := s.Addr(ctx, "8200"); err != nil || !strings.HasPrefix(addr, "127.0.0.1:") {
		t.Errorf("Addr(8200) = %q, %v; want a loopback address", addr, err)
	}
	// A container that joins the namespace reaches what listens there on
	// loopback, as Vault does the API server (etcd here, with its own client).
	probe, err := exec.CommandContext(ctx, "docker", "run", "--rm", "--pull", "never", "--network", "container:"+s.NetworkContainer,
		"--entrypoint", "etcdctl", etcdImage(t), "--endpoints=http://127.0.0.1:2379", "endpoint", "health").CombinedOutput()
	if err != nil || !strings.Contains(string(probe), "is healthy") {
		t.Errorf("a container in the namespace does not reach it: %v: %s", err, probe)
	}
	must(t, s.CreateNamespace(ctx, "orkers"))
	must(t, s.CreateServiceAccount(ctx, "orkers", "orker"))
	uid, err := s.CreatePod(ctx, "orkers", "orker-0", "orker")
	must(t, err)
	bound, err := s.Token(ctx, TokenRequest{Namespace: "orkers", ServiceAccount: "orker", Audiences: []string{"orkstack-test"},
		ExpirationSeconds: 600, Pod: "orker-0", PodUID: uid})
	must(t, err)
	unbound, err := s.Token(ctx, TokenRequest{Namespace: "orkers", ServiceAccount: "orker", Audiences: []string{"orkstack-test"},
		ExpirationSeconds: 600})
	must(t, err)

	raw, err := s.JWKS(ctx)
	must(t, err)
	set, err := jwt.ParseKeySet(raw)
	must(t, err)
	keys := jwt.Static{}
	for _, kid := range set.KeyIDs() {
		key, ok := set.Lookup(kid)
		if !ok {
			t.Fatalf("the key set lists %s and does not hold it", kid)
		}
		keys[kid] = key
	}
	policy := jwt.Policy{Issuer: s.Issuer, Audiences: []string{"orkstack-test"}, Algorithms: []jwt.Algorithm{jwt.ES256},
		MaxLifetime: time.Hour, Leeway: time.Minute}
	claims, err := jwt.Verify(ctx, bound, policy, keys, time.Now())
	must(t, err)
	for path, want := range map[string]string{
		"kubernetes.io/namespace": "orkers", "kubernetes.io/pod/name": "orker-0", "kubernetes.io/pod/uid": uid,
		"kubernetes.io/serviceaccount/name": "orker",
	} {
		got, ok := claims.Strings(strings.Split(path, "/")...)
		if !ok || len(got) != 1 || got[0] != want {
			t.Errorf("%s = %v, want %q", path, got, want)
		}
	}
	if life := claims.Expiry.Sub(claims.IssuedAt); life != 600*time.Second {
		t.Errorf("the token lives %s, want exactly the 600 s asked", life)
	}
	if claims.Subject != "system:serviceaccount:orkers:orker" {
		t.Errorf("sub = %q", claims.Subject)
	}
	other, err := jwt.Verify(ctx, unbound, policy, keys, time.Now())
	must(t, err)
	if other.Has("kubernetes.io") {
		if _, ok := other.Lookup("kubernetes.io", "pod"); ok {
			t.Error("a token bound to nothing names a pod")
		}
	}
	_, err = s.Token(ctx, TokenRequest{Namespace: "orkers", ServiceAccount: "orker", ExpirationSeconds: 599})
	var refused *StatusError
	if !errors.As(err, &refused) || refused.Code != http.StatusUnprocessableEntity || !strings.Contains(refused.Body, "10 minutes") {
		t.Errorf("a token of 599 s: %v, want 422 naming the API server's 10-minute minimum", err)
	}
}

func memory(ctx context.Context, t *testing.T, id string) string {
	t.Helper()
	out, err := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", id).Output()
	if err != nil {
		return "unknown: " + err.Error()
	}
	return strings.TrimSpace(string(out))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func etcdImage(t *testing.T) string {
	t.Helper()
	root, err := os.Getwd()
	must(t, err)
	image, err := etcdPin.image(root + "/../../..")
	must(t, err)
	return image
}
