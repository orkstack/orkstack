package kubeapitest

import (
	"crypto/tls"
	"net/http"
	"strings"
	"testing"
)

// TestImageFrom: a pin file names one digest-pinned image of its repository,
// and nothing else is accepted.
func TestImageFrom(t *testing.T) {
	const digest = "@sha256:1a00343a748fe98faed757d719c4836465dfc63c96a6d3d07f2fc20397971773"
	for name, tc := range map[string]struct {
		pin  pin
		data string
		want string
	}{
		"apiserver":            {apiserverPin, "# a comment\n\nregistry.k8s.io/kube-apiserver:v1.37.3" + digest + "\n", "registry.k8s.io/kube-apiserver:v1.37.3" + digest},
		"etcd":                 {etcdPin, "registry.k8s.io/etcd:3.6.17-0" + digest, "registry.k8s.io/etcd:3.6.17-0" + digest},
		"a tag alone":          {apiserverPin, "registry.k8s.io/kube-apiserver:v1.37.3", ""},
		"another repository":   {apiserverPin, "docker.io/evil/kube-apiserver:v1.37.3" + digest, ""},
		"etcd for apiserver":   {apiserverPin, "registry.k8s.io/etcd:3.6.17-0" + digest, ""},
		"a short digest":       {etcdPin, "registry.k8s.io/etcd:3.6.17-0@sha256:1a00", ""},
		"no image":             {etcdPin, "# nothing\n", ""},
		"a second line counts": {etcdPin, "registry.k8s.io/etcd:latest\nregistry.k8s.io/etcd:3.6.17-0" + digest, ""},
	} {
		got, err := tc.pin.from(tc.data)
		if (err != nil) != (tc.want == "") || got != tc.want {
			t.Errorf("%s: %q, %v", name, got, err)
		}
		if err != nil && !strings.Contains(err.Error(), tc.pin.file) {
			t.Errorf("%s: the error does not name %s: %v", name, tc.pin.file, err)
		}
	}
}

// TestAPIServerArgs: the API server issues pod-bound tokens under the issuer
// and audiences given, signs them with the key handed to it, and takes its
// admin from the client CA.
func TestAPIServerArgs(t *testing.T) {
	args := strings.Join(apiserverArgs("https://kubernetes.example", []string{"https://kubernetes.example", "vault"}), " ")
	for _, want := range []string{
		"--etcd-servers=http://127.0.0.1:2379", "--secure-port=6443",
		"--service-account-issuer=https://kubernetes.example",
		"--api-audiences=https://kubernetes.example,vault",
		"--service-account-signing-key-file=/pki/sa.key", "--service-account-key-file=/pki/sa.pub",
		"--client-ca-file=/pki/ca.crt", "--authorization-mode=RBAC",
	} {
		if !strings.Contains(args, want) {
			t.Errorf("no %s in %s", want, args)
		}
	}
}

// TestNewClient_GivesUpAnIdleConnectionBeforeTheServerDoes: kube-apiserver
// closes a keep-alive connection idle for apiServerIdleTimeout. A client that
// keeps one as long or longer reuses it as the server closes it, and net/http
// does not retry a POST on it, so a request made that long after the last one
// (a token refreshed on a 90 s tick) fails EOF. The client gives its idle
// connections up well before, and the next request dials a fresh one.
func TestNewClient_GivesUpAnIdleConnectionBeforeTheServerDoes(t *testing.T) {
	tr, ok := newClient(nil, tls.Certificate{}).Transport.(*http.Transport)
	if !ok {
		t.Fatal("the client's transport is not an *http.Transport")
	}
	if tr.IdleConnTimeout <= 0 || tr.IdleConnTimeout > apiServerIdleTimeout/3 {
		t.Fatalf("IdleConnTimeout = %v; want above zero and at most a third of the API server's %v", tr.IdleConnTimeout, apiServerIdleTimeout)
	}
}
