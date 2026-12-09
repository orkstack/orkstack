// Package kubeapitest runs a real Kubernetes API server for tests: the images
// deploy/kube-apiserver-image.txt and deploy/etcd-image.txt pin, two
// unprivileged containers in one network namespace, with no kubelet and no
// controllers. It issues real service-account tokens through the TokenRequest
// API, bound to a Pod object a test creates, signed by a key this package
// makes, and serves their key set. The tests of attested Orker credentials
// (E63) and of Vault's kubernetes secrets engine use it; a host that lacks an
// image pulls it once, here, by its digest.
//
// Weighed in E63-0's search: k3s (rancher/k3s, a server with its agent
// disabled), which may need --privileged and whose agentless mode is
// experimental, and controller-runtime's envtest binaries, which need no
// container but are a second download and pinning path beside the
// repository's image pins. The upstream images were chosen; envtest is the
// fallback should they miss the budget of 20 s to ready and 1 GiB.
//
// Nothing here fails on demand: a key set that cannot be reached is
// internal/testsupport/faultproxy's.
package kubeapitest

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/testsupport/dockerport"
	"github.com/orkstack/orkstack/internal/testsupport/testpki"
)

// The files that pin the images.
const (
	APIServerImageFile = "deploy/kube-apiserver-image.txt"
	EtcdImageFile      = "deploy/etcd-image.txt"
)

// DefaultIssuer is the issuer of the tokens when Options names none.
const DefaultIssuer = "https://kubernetes.default.svc.cluster.local"

// Port is the API server's port inside its network namespace: a container
// that joins it (Server.NetworkContainer) reaches https://127.0.0.1:6443.
const Port = "6443"

type pin struct {
	file  string
	shape *regexp.Regexp
	want  string
}

var (
	apiserverPin = pin{APIServerImageFile, regexp.MustCompile(`^registry\.k8s\.io/kube-apiserver:v[0-9]+\.[0-9]+\.[0-9]+@sha256:[0-9a-f]{64}$`),
		"registry.k8s.io/kube-apiserver:vX.Y.Z@sha256:<64 hex>"}
	etcdPin = pin{EtcdImageFile, regexp.MustCompile(`^registry\.k8s\.io/etcd:[0-9]+\.[0-9]+\.[0-9]+-[0-9]+@sha256:[0-9a-f]{64}$`),
		"registry.k8s.io/etcd:X.Y.Z-N@sha256:<64 hex>"}
)

// ErrNoImage is an image the daemon does not hold and could not pull, or no
// docker at all: a missing prerequisite, which a suite skips for only where
// it may.
var ErrNoImage = errors.New("a Kubernetes API server image is not on this host")

func (p pin) image(root string) (string, error) {
	data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(p.file)))
	if err != nil {
		return "", fmt.Errorf("kubeapitest: read %s: %w", p.file, err)
	}
	return p.from(string(data))
}

// from is the image a pin file's bytes name: its first line that is neither
// blank nor a comment, which must be digest-pinned.
func (p pin) from(data string) (string, error) {
	for _, line := range strings.Split(data, "\n") {
		if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !p.shape.MatchString(line) {
			return "", fmt.Errorf("kubeapitest: %s names %q, not %s", p.file, line, p.want)
		}
		return line, nil
	}
	return "", fmt.Errorf("kubeapitest: %s names no image", p.file)
}

// Options is one API server to start.
type Options struct {
	// Root is the repository root.
	Root string
	// Issuer is the tokens' issuer; empty is DefaultIssuer.
	Issuer string
	// Audiences are the audiences the server accepts and gives a token that
	// names none; the issuer when empty.
	Audiences []string
	// Publish are more ports of the shared network namespace to publish on
	// loopback, for a container that joins it (NetworkContainer) and cannot
	// publish its own: Vault's 8200, say. Server.Addr reads each.
	Publish []string
	// ProofID and Owner label the containers as a proof's own, so `proofrun
	// clean` stops them once that owner is gone.
	ProofID, Owner string
}

// Server is one API server that runs, and its etcd.
type Server struct {
	// URL is its https URL on loopback, and CAFile the PEM CA its serving
	// certificate chains to (CAPEM, the same bytes).
	URL, CAFile string
	CAPEM       []byte
	// Issuer is the tokens' issuer.
	Issuer string
	// NetworkContainer is the container whose network namespace the server
	// listens in: another container started with
	// `--network container:<NetworkContainer>` reaches it at
	// https://127.0.0.1:6443 (or https://kubernetes.default.svc:6443 with an
	// --add-host), with the same CA. Such a container also reaches etcd,
	// unauthenticated, at 127.0.0.1:2379: a test's own. It cannot publish a
	// port of its own; Options.Publish does, and Addr reads it.
	NetworkContainer string
	// APIServerID and EtcdID are the containers.
	APIServerID, EtcdID string
	// Ready is how long it took to answer /readyz.
	Ready time.Duration

	client *http.Client
}

// Start starts etcd and the API server, waits at most a minute for /readyz,
// and stops both when t ends. The keys and certificates it makes are in
// t.TempDir().
func Start(ctx context.Context, t testing.TB, o Options) (*Server, error) {
	t.Helper()
	apiserver, err := apiserverPin.image(o.Root)
	if err != nil {
		return nil, err
	}
	etcd, err := etcdPin.image(o.Root)
	if err != nil {
		return nil, err
	}
	if _, err := exec.LookPath("docker"); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNoImage, err)
	}
	for _, image := range []string{etcd, apiserver} {
		if err := ensureImage(ctx, image); err != nil {
			return nil, err
		}
	}
	issuer := o.Issuer
	if issuer == "" {
		issuer = DefaultIssuer
	}
	audiences := o.Audiences
	if len(audiences) == 0 {
		audiences = []string{issuer}
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		return nil, fmt.Errorf("kubeapitest: %w", err)
	}
	ca := testpki.NewCA(t, "kubeapitest")
	serving := ca.Issue(t, testpki.LeafOptions{Name: "kube-apiserver",
		Hosts: []string{"127.0.0.1", "localhost", "kubernetes", "kubernetes.default", "kubernetes.default.svc"}})
	admin := ca.Issue(t, testpki.LeafOptions{Name: "kubeapitest-admin", Organization: []string{"system:masters"}, Client: true})
	saKey, saPub, err := serviceAccountKey()
	if err != nil {
		return nil, err
	}
	s := &Server{Issuer: issuer, CAPEM: ca.PEM, CAFile: testpki.Write(t, dir, "ca.crt", ca.PEM)}
	testpki.Write(t, dir, "serving.crt", serving.CertPEM)
	testpki.Write(t, dir, "serving.key", serving.KeyPEM)
	testpki.Write(t, dir, "sa.key", saKey)
	testpki.Write(t, dir, "sa.pub", saPub)
	s.client = newClient(ca.Pool(), admin.TLS(t))

	labels := []string{"--label", "orkstack.kubeapitest=" + issuer}
	if o.Owner != "" {
		labels = append(labels, "--label", "orkstack.proof="+o.ProofID, "--label", "orkstack.proof.owner="+o.Owner)
	}
	user := strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid())
	began := time.Now()
	etcdArgs := []string{"run", "-d", "--rm", "--pull", "never", "--user", user,
		"--tmpfs", "/var/lib/etcd:rw,mode=1777", "-p", dockerport.Publish(Port)}
	for _, port := range o.Publish {
		etcdArgs = append(etcdArgs, "-p", dockerport.Publish(port))
	}
	etcdArgs = append(etcdArgs, labels...)
	etcdArgs = append(etcdArgs, etcd, "etcd", "--data-dir=/var/lib/etcd/data",
		"--listen-client-urls=http://127.0.0.1:2379", "--advertise-client-urls=http://127.0.0.1:2379",
		"--listen-peer-urls=http://127.0.0.1:2380", "--log-level=warn")
	out, err := exec.CommandContext(ctx, "docker", etcdArgs...).CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("kubeapitest: docker run %s: %v: %s", etcd, err, strings.TrimSpace(string(out)))
	}
	s.EtcdID, s.NetworkContainer = strings.TrimSpace(string(out)), strings.TrimSpace(string(out))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.Stop(ctx); err != nil {
			t.Errorf("%v", err)
		}
	})
	apiArgs := append([]string{"run", "-d", "--rm", "--pull", "never", "--user", user,
		"--network", "container:" + s.EtcdID, "-v", dir + ":/pki:ro"}, labels...)
	apiArgs = append(append(apiArgs, apiserver, "kube-apiserver"), apiserverArgs(issuer, audiences)...)
	if out, err = exec.CommandContext(ctx, "docker", apiArgs...).CombinedOutput(); err != nil {
		return nil, fmt.Errorf("kubeapitest: docker run %s: %v: %s", apiserver, err, strings.TrimSpace(string(out)))
	}
	s.APIServerID = strings.TrimSpace(string(out))
	if err := s.ready(ctx); err != nil {
		return nil, s.withLogs(err)
	}
	s.Ready = time.Since(began)
	return s, nil
}

// apiserverArgs are the API server's flags: etcd on loopback, its keys from
// /pki, RBAC with system:masters as the admin, and tokens of issuer.
func apiserverArgs(issuer string, audiences []string) []string {
	return []string{
		"--etcd-servers=http://127.0.0.1:2379",
		"--secure-port=" + Port, "--bind-address=0.0.0.0",
		"--tls-cert-file=/pki/serving.crt", "--tls-private-key-file=/pki/serving.key",
		"--client-ca-file=/pki/ca.crt",
		"--service-account-issuer=" + issuer,
		"--api-audiences=" + strings.Join(audiences, ","),
		"--service-account-signing-key-file=/pki/sa.key",
		"--service-account-key-file=/pki/sa.pub",
		"--service-cluster-ip-range=10.96.0.0/24",
		"--authorization-mode=RBAC",
	}
}

func serviceAccountKey() (private, public []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("kubeapitest: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, fmt.Errorf("kubeapitest: %w", err)
	}
	pub, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return nil, nil, fmt.Errorf("kubeapitest: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pub}), nil
}

func (s *Server) ready(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	addr, err := dockerport.Addr(ctx, s.EtcdID, Port)
	if err != nil {
		return err
	}
	s.URL = "https://" + addr
	var last error
	for {
		if _, last = s.Do(ctx, http.MethodGet, "/readyz", nil); last == nil {
			return nil
		}
		for _, id := range []string{s.EtcdID, s.APIServerID} {
			if !running(ctx, id) {
				return fmt.Errorf("kubeapitest: container %s ended before the API server was ready", id)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("kubeapitest: the API server is not ready: %w", last)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// Addr is the loopback host:port a port of Options.Publish is published on.
func (s *Server) Addr(ctx context.Context, port string) (string, error) {
	return dockerport.Addr(ctx, s.EtcdID, port)
}

// Stop stops both containers; --rm removes them. One already gone ended on its
// own while the test ran (it crashed, or was stopped elsewhere), which is an
// error too.
func (s *Server) Stop(ctx context.Context) error {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
	var errs []error
	for _, id := range []*string{&s.APIServerID, &s.EtcdID} {
		if err := stopContainer(ctx, *id); err != nil {
			errs = append(errs, err)
			if !errors.Is(err, errGone) {
				continue // still running: kept, so a second Stop reaches it
			}
		}
		*id = ""
	}
	return errors.Join(errs...)
}

var errGone = errors.New("it ended before it was stopped")

func stopContainer(ctx context.Context, id string) error {
	if id == "" {
		return nil
	}
	out, err := exec.CommandContext(ctx, "docker", "stop", "-t", "2", id).CombinedOutput()
	switch {
	case err == nil:
		return nil
	case strings.Contains(string(out), "No such container: "+id):
		return fmt.Errorf("kubeapitest: container %s: %w", id, errGone)
	}
	return fmt.Errorf("kubeapitest: docker stop %s: %v: %s", id, err, strings.TrimSpace(string(out)))
}

func running(ctx context.Context, id string) bool {
	out, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Running}}", id).Output()
	return err == nil && strings.TrimSpace(string(out)) == "true"
}

// withLogs adds both containers' last lines to err.
func (s *Server) withLogs(err error) error {
	cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var logs strings.Builder
	for name, id := range map[string]string{"etcd": s.EtcdID, "kube-apiserver": s.APIServerID} {
		out, _ := exec.CommandContext(cleanup, "docker", "logs", "--tail", "40", id).CombinedOutput()
		fmt.Fprintf(&logs, "--- %s\n%s", name, out)
	}
	return fmt.Errorf("%w; logs:\n%s", err, logs.String())
}

// ensureImage pulls image when the daemon lacks it. Only an image that cannot
// be had is ErrNoImage; a daemon that does not answer, or a context that
// ended, is a plain failure.
func ensureImage(ctx context.Context, image string) error {
	if exec.CommandContext(ctx, "docker", "image", "inspect", image).Run() == nil {
		return nil
	}
	out, err := exec.CommandContext(ctx, "docker", "pull", "--quiet", image).CombinedOutput()
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return fmt.Errorf("kubeapitest: pull %s: %w", image, ctx.Err())
	case strings.Contains(string(out), "Cannot connect to the Docker daemon"):
		return fmt.Errorf("kubeapitest: pull %s: %v: %s", image, err, strings.TrimSpace(string(out)))
	}
	return fmt.Errorf("%w: pull %s: %v: %s", ErrNoImage, image, err, strings.TrimSpace(string(out)))
}

// StatusError is an answer that is not a success.
type StatusError struct {
	Code int
	Body string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("the Kubernetes API server answered %d: %s", e.Code, e.Body)
}

// apiServerIdleTimeout is how long kube-apiserver keeps a keep-alive
// connection that carries no request: 90 s as of v1.37.3, the pinned
// release (k8s.io/apiserver/pkg/server/secure_serving.go, IdleTimeout).
const apiServerIdleTimeout = 90 * time.Second

// newClient is the cluster admin's client of the server. It gives up a
// connection idle for a third of apiServerIdleTimeout: one kept as long as the
// server keeps it is reused just as the server closes it, and net/http does not
// retry a POST on a reused connection, so a request made about that long after
// the last (a token refreshed on a 90 s tick) failed EOF. Nothing retries
// here: a stale connection is not reused, so an EOF is the server's own.
// client-go speaks HTTP/2, which signals a closing connection (GOAWAY); this
// package speaks plain HTTP/1.1, and the module has no client-go.
func newClient(roots *x509.CertPool, admin tls.Certificate) *http.Client {
	return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		IdleConnTimeout: apiServerIdleTimeout / 3,
		TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{admin}, MinVersion: tls.VersionTLS12},
	}}
}

// Do makes one request as the cluster's admin (system:masters) and returns
// its answer: path is the API path, in a body marshalled as JSON when set.
func (s *Server) Do(ctx context.Context, method, path string, in any) (jsontext.Value, error) {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return nil, fmt.Errorf("kubeapitest: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.URL+path, body)
	if err != nil {
		return nil, fmt.Errorf("kubeapitest: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("kubeapitest: %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	const limit = 8 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("kubeapitest: %s %s: %w", method, path, err)
	}
	if len(raw) > limit {
		return nil, fmt.Errorf("kubeapitest: %s %s: the answer is over %d bytes", method, path, limit)
	}
	if resp.StatusCode > 299 {
		return nil, &StatusError{Code: resp.StatusCode, Body: string(raw)}
	}
	return raw, nil
}

// CreateNamespace creates a namespace.
func (s *Server) CreateNamespace(ctx context.Context, name string) error {
	_, err := s.Do(ctx, http.MethodPost, "/api/v1/namespaces", map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": name}})
	return err
}

// CreateServiceAccount creates a service account in namespace.
func (s *Server) CreateServiceAccount(ctx context.Context, namespace, name string) error {
	_, err := s.Do(ctx, http.MethodPost, "/api/v1/namespaces/"+namespace+"/serviceaccounts", map[string]any{
		"apiVersion": "v1", "kind": "ServiceAccount", "metadata": map[string]any{"name": name}})
	return err
}

// CreatePod creates a Pod object that runs as serviceAccount and returns its
// uid. Nothing runs it: there is no kubelet. It exists for a token to be
// bound to.
func (s *Server) CreatePod(ctx context.Context, namespace, name, serviceAccount string) (string, error) {
	raw, err := s.Do(ctx, http.MethodPost, "/api/v1/namespaces/"+namespace+"/pods", map[string]any{
		"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": name},
		"spec": map[string]any{"serviceAccountName": serviceAccount, "automountServiceAccountToken": false,
			"containers": []any{map[string]any{"name": "c", "image": "registry.k8s.io/pause:3.10"}}}})
	if err != nil {
		return "", err
	}
	var pod struct {
		Metadata struct {
			UID string `json:"uid"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(raw, &pod); err != nil {
		return "", fmt.Errorf("kubeapitest: the created pod: %w", err)
	}
	if pod.Metadata.UID == "" {
		return "", errors.New("kubeapitest: the created pod has no uid")
	}
	return pod.Metadata.UID, nil
}

// TokenRequest is one service-account token to ask for.
type TokenRequest struct {
	Namespace, ServiceAccount string
	// Audiences are the token's; the server's when empty.
	Audiences []string
	// ExpirationSeconds is its life; at least 600, the API server's minimum.
	ExpirationSeconds int64
	// Pod and PodUID bind it to a Pod (CreatePod); a token with no Pod is
	// bound to nothing.
	Pod, PodUID string
}

// Token asks the TokenRequest API for a token and returns it.
func (s *Server) Token(ctx context.Context, r TokenRequest) (string, error) {
	spec := map[string]any{"audiences": r.Audiences}
	if r.ExpirationSeconds != 0 {
		spec["expirationSeconds"] = r.ExpirationSeconds
	}
	if r.Pod != "" {
		spec["boundObjectRef"] = map[string]any{"apiVersion": "v1", "kind": "Pod", "name": r.Pod, "uid": r.PodUID}
	}
	raw, err := s.Do(ctx, http.MethodPost, "/api/v1/namespaces/"+r.Namespace+"/serviceaccounts/"+r.ServiceAccount+"/token",
		map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": spec})
	if err != nil {
		return "", err
	}
	var answer struct {
		Status struct {
			Token string `json:"token"`
		} `json:"status"`
	}
	if err := json.Unmarshal(raw, &answer); err != nil {
		return "", fmt.Errorf("kubeapitest: the token request's answer: %w", err)
	}
	if answer.Status.Token == "" {
		return "", errors.New("kubeapitest: the token request answered no token")
	}
	return answer.Status.Token, nil
}

// JWKS is the key set the server publishes for its tokens
// (/openid/v1/jwks), as a trusted issuer's jwks_file holds it.
func (s *Server) JWKS(ctx context.Context) ([]byte, error) {
	return s.Do(ctx, http.MethodGet, "/openid/v1/jwks", nil)
}
