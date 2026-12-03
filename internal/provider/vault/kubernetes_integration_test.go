//go:build integration

package vault

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/kubeapitest"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/vaulttest"
)

// kubernetesStand is a stand whose Vault shares a real Kubernetes API
// server's network, with Vault's Kubernetes secrets engine at kubernetes
// configured against it: role "ci" issues tokens of the service account
// ci/app for 10 minutes, role "long" for 3 hours.
func kubernetesStand(t *testing.T) (*stand, *kubeapitest.Server) {
	t.Helper()
	wd, err := os.Getwd()
	must.OK(t, err)
	root, err := dextest.RepoRoot(wd)
	must.OK(t, err)
	id := os.Getenv(proof.EnvID)
	if id == "" {
		id = "by-hand"
	}
	kube, err := kubeapitest.Start(t.Context(), t, kubeapitest.Options{Root: root, Publish: []string{"8200"}, ProofID: id, Owner: dextest.ProcessOwner()})
	if errors.Is(err, kubeapitest.ErrNoImage) && os.Getenv("ORK_REQUIRE_INFRA") != "1" {
		t.Skip(err) // under ORK_REQUIRE_INFRA=1 it fails below
	}
	must.OK(t, err)
	ctx := t.Context()
	must.OK(t, kube.CreateNamespace(ctx, "ci"))
	must.OK(t, kube.CreateServiceAccount(ctx, "ci", "app"))
	must.OK(t, kube.CreateServiceAccount(ctx, "kube-system", "vault"))
	_, err = kube.Do(ctx, http.MethodPost, "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings", map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding", "metadata": map[string]any{"name": "vault"},
		"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "cluster-admin"},
		"subjects": []any{map[string]any{"kind": "ServiceAccount", "name": "vault", "namespace": "kube-system"}}})
	must.OK(t, err)
	vaultJWT, err := kube.Token(ctx, kubeapitest.TokenRequest{Namespace: "kube-system", ServiceAccount: "vault", ExpirationSeconds: 3600})
	must.OK(t, err)

	s := newStandOf(t, false, kube.NetworkContainer)
	s.do("POST", "sys/mounts/kubernetes", map[string]any{"type": "kubernetes"})
	s.do("POST", "kubernetes/config", map[string]any{"kubernetes_host": "https://127.0.0.1:6443",
		"kubernetes_ca_cert": string(kube.CAPEM), "service_account_jwt": vaultJWT, "disable_local_ca_jwt": true})
	for role, ttl := range map[string]string{"ci": "10m", "long": "3h"} {
		s.do("POST", "kubernetes/roles/"+role, map[string]any{"allowed_kubernetes_namespaces": []string{"ci"},
			"service_account_name": "app", "token_default_ttl": ttl, "token_max_ttl": ttl})
	}
	s.do("PUT", "sys/policies/acl/kube", map[string]string{"policy": `path "kubernetes/creds/*" { capabilities = ["update"] }
path "sys/leases/revoke" { capabilities = ["update"] }`})
	s.role("kube", map[string]any{"token_ttl": "10m", "token_policies": []string{"kube"}})
	return s, kube
}

// TestIntegration_VaultGetsAKubernetesToken: Vault's Kubernetes engine, against
// a real API server, issues a token the API server authenticates as the
// role's service account, for as long as the role says; one that would
// outlive max_issue_ttl is refused and its lease revoked.
func TestIntegration_VaultGetsAKubernetesToken(t *testing.T) {
	s, kube := kubernetesStand(t)
	p, err := declare(t, "address: https://"+s.proxy.Addr()+"\naudience: vault.internal\nca_file: "+s.v.CAFile+"\nwrite_mounts:\n  kubernetes: kubernetes\nmax_issue_ttl: 2h\n")
	must.OK(t, err)
	got, err := p.Login(s.ctx, "kube", provider.Attempt{Namespace: "payments", RunID: "ork-x", TaskID: "t", Attempt: 1}, s.token)
	must.OK(t, err)
	sess := got.(*session)
	t.Cleanup(func() { _ = sess.Close(s.ctx) })

	b, err := s.issue(sess, "kubernetes/creds/ci", map[string]string{"kubernetes_namespace": "ci"})
	must.OK(t, err)
	must.OK(t, provider.ValidBundle(b))
	if string(b.Files["service_account_name"]) != "app" || string(b.Files["service_account_namespace"]) != "ci" || b.Plain[tokenFile] {
		t.Fatalf("bundle names %q/%q, token plain %v", b.Files["service_account_namespace"], b.Files["service_account_name"], b.Plain[tokenFile])
	}
	if b.Lifetime < 9*time.Minute || b.Lifetime > 10*time.Minute {
		t.Fatalf("lifetime %s; want the role's 10m", b.Lifetime)
	}
	raw, err := kube.Do(s.ctx, http.MethodPost, "/apis/authentication.k8s.io/v1/tokenreviews", map[string]any{
		"apiVersion": "authentication.k8s.io/v1", "kind": "TokenReview", "spec": map[string]any{"token": string(b.Files[tokenFile])}})
	must.OK(t, err)
	var review struct {
		Status struct {
			Authenticated bool `json:"authenticated"`
			User          struct {
				Username string `json:"username"`
			} `json:"user"`
		} `json:"status"`
	}
	must.OK(t, json.Unmarshal(raw, &review))
	if !review.Status.Authenticated || review.Status.User.Username != "system:serviceaccount:ci:app" {
		t.Fatalf("the API server reviewed the token as %+v", review.Status)
	}
	if _, err := s.issue(sess, "kubernetes/creds/ci", map[string]string{"kubernetes_namespace": "default"}); provider.ClassOf(err) != provider.Refused {
		t.Fatalf("a namespace the role does not allow = %v", err)
	}

	_, err = s.issue(sess, "kubernetes/creds/long", map[string]string{"kubernetes_namespace": "ci"})
	if provider.ClassOf(err) != provider.Refused || !strings.Contains(err.Error(), "-over-2h0m0s-role-long") {
		t.Fatalf("a 3h token under a 2h bound = %v", err)
	}
	if _, err := s.v.Do(s.ctx, "LIST", "sys/leases/lookup/kubernetes/creds/long/", nil); err == nil {
		raw, _ := s.v.Do(s.ctx, "LIST", "sys/leases/lookup/kubernetes/creds/long/", nil)
		t.Fatalf("the over-long token's lease is still held: %s", raw)
	} else if status := (*vaulttest.StatusError)(nil); !errors.As(err, &status) || status.Code != http.StatusNotFound {
		t.Fatalf("look the leases up: %v", err)
	}
}
