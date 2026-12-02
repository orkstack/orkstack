//go:build integration

package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/internal/testsupport/testpki"
)

// TestIntegration_OrkctlReachesAnEngineServingTLS boots an engine whose API
// listener serves TLS with a client CA (engine.tls.*) and drives it with
// orkctl over https: verified against --ca-file, with and without a client
// certificate (requested, not required); refused without the roots, refused
// with a client certificate of another CA, which orkctl presents rather than
// leaves out, and never answered in plaintext.
func TestIntegration_OrkctlReachesAnEngineServingTLS(t *testing.T) {
	address := temporalAddress()
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		infraAbsent(t, "temporal is not reachable at %s: %v", address, err)
	}
	_ = conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)

	dir := t.TempDir()
	ca := testpki.NewCA(t, "api")
	leaf := ca.Issue(t, testpki.LeafOptions{Name: "engine", Hosts: []string{"127.0.0.1"}})
	caFile := testpki.Write(t, dir, "ca.pem", ca.PEM)
	client := ca.Issue(t, testpki.LeafOptions{Name: "operator", Client: true})
	clientCert := testpki.Write(t, dir, "operator.pem", client.CertPEM)
	clientKey := testpki.Write(t, dir, "operator.key", client.KeyPEM)
	stranger := testpki.NewCA(t, "stranger").Issue(t, testpki.LeafOptions{Name: "stranger", Client: true})
	strangerCert := testpki.Write(t, dir, "stranger.pem", stranger.CertPEM)
	strangerKey := testpki.Write(t, dir, "stranger.key", stranger.KeyPEM)

	queue, err := task.QueueForPool(privateTaskPool(), "")
	must.OKf(t, err, "map test pool")
	engine := launch(ctx, t, "ork", testbin.Path(t, "./cmd/ork"),
		append(engineEnv(t, listenaddr.Loopback, address, privateTemporalNamespace(), queue),
			"ORK_TLS_CERT_FILE="+testpki.Write(t, dir, "tls.pem", leaf.CertPEM),
			"ORK_TLS_KEY_FILE="+testpki.Write(t, dir, "tls.key", leaf.KeyPEM),
			"ORK_TLS_CLIENT_CA_FILE="+caFile)...)
	addr := engine.api(ctx, t)
	orkctl := testbin.Path(t, "./cmd/orkctl")
	root := repoRoot(t)
	cli := func(args ...string) (string, string, int) {
		return runBinary(ctx, t, orkctl, root, args...)
	}
	server := "https://" + addr
	withRoots := func(args ...string) (string, string, int) {
		return cli(append(args, "--server", server, "--ca-file", caFile)...)
	}
	waitForEngine(t, engine.exited, withRoots)

	if _, stderr, code := withRoots("orkflow", "list", "--client-cert", clientCert, "--client-key", clientKey); code != 0 {
		t.Fatalf("orkflow list over TLS with a client certificate: exit %d: %s", code, stderr)
	}
	if _, stderr, code := withRoots("orkflow", "list", "--client-cert", strangerCert, "--client-key", strangerKey); code == 0 {
		t.Fatal("orkflow list succeeded with a client certificate of another CA")
	} else if !strings.Contains(stderr, "certificate") {
		t.Errorf("the refusal of another CA's certificate does not come from the certificate: %s", stderr)
	}
	if _, stderr, code := cli("orkflow", "list", "--server", server); code == 0 {
		t.Fatal("orkflow list succeeded without --ca-file: the engine's certificate was not verified")
	} else if !strings.Contains(stderr, "certificate") {
		t.Errorf("the refusal without roots does not say why: %s", stderr)
	}
	if _, _, code := cli("orkflow", "list", "--server", "http://"+addr); code == 0 {
		t.Fatal("the engine answered orkctl in plaintext on its TLS port")
	}
	select {
	case <-engine.exited:
		t.Fatal("the engine exited")
	default:
	}
}
