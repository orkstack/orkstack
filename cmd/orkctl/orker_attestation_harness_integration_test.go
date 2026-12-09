//go:build integration

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/bootwait"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/kubeapitest"
	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/internal/testsupport/spiretest"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The harness of the out-of-process tests of attested Orker credentials
// (E63b, E63o; e63-design.md §9.3): real ork and orker processes, orkctl as an
// admin, a real Kubernetes API server (internal/testsupport/kubeapitest) or a
// real SPIRE (internal/testsupport/spiretest) as the attestor, and nothing
// that stands in for an identity provider.
//
// It lives in cmd/orkctl because that is where a real engine and Orker
// harness already exists (identityStack, launch); cmd/orker has none.
//
// Each stack owns its bucket, because the mode record is the deployment's and
// one raised in the package's shared bucket would refuse the boot of every
// later engine of the package, its Temporal namespace, its tokens, its ports
// and its Orkers' work roots.

const (
	// attestNS is the one namespace of the test cluster the attesting issuer
	// trusts, attestAudience the one audience its Orkers' tokens carry, and
	// attestIssuerURL the issuer the cluster signs with (a dotted https host,
	// §3.3).
	attestNS        = "orkstack-gpu"
	attestAudience  = "https://ork.orkstack.test/orker"
	attestIssuerURL = "https://oidc.cluster-a.orkstack.test"
	// attestEntry is the name of the attesting entry in auth.issuers: the
	// first part of an attested pod's Orker id.
	attestEntry = "cluster"
)

// orkerOnlyPermissions are the four an attested pool's rule decides.
var orkerOnlyPermissions = []string{"identity.token.mint", "task.result.commit", "payload.key.use", "eventsource.host"}

var attestPodSeq atomic.Int64

func attestProofID() string {
	if id := os.Getenv(proof.EnvID); id != "" {
		return id
	}
	return "by-hand"
}

// attestCluster is a real Kubernetes API server with its service accounts,
// and the key set it publishes, written where an engine's jwks_file reads it.
type attestCluster struct {
	server *kubeapitest.Server
	jwks   string
}

func startAttestCluster(ctx context.Context, t *testing.T) *attestCluster {
	t.Helper()
	s, err := kubeapitest.Start(ctx, t, kubeapitest.Options{Root: repoRoot(t), Issuer: attestIssuerURL,
		Audiences: []string{attestAudience}, ProofID: attestProofID(), Owner: dextest.ProcessOwner()})
	if errors.Is(err, kubeapitest.ErrNoImage) {
		infraAbsent(t, "%v", err)
	}
	must.OK(t, err)
	must.OK(t, s.CreateNamespace(ctx, attestNS))
	for _, sa := range []string{"orker", "orker2", "orker3", "builder"} {
		must.OK(t, s.CreateServiceAccount(ctx, attestNS, sa))
	}
	raw, err := s.JWKS(ctx)
	must.OK(t, err)
	path := filepath.Join(t.TempDir(), "cluster-jwks.json")
	must.OK(t, os.WriteFile(path, raw, 0o600))
	return &attestCluster{server: s, jwks: path}
}

// issuerDoc is the attesting entry of auth.issuers for this cluster.
func (c *attestCluster) issuerDoc() string {
	return "  " + attestEntry + ":\n" +
		"    issuer: " + attestIssuerURL + "\n" +
		"    kind: service\n" +
		"    attests: kubernetes\n" +
		"    pod_namespaces:\n      - " + attestNS + "\n" +
		"    dedicated: true\n" +
		"    audiences:\n      - " + attestAudience + "\n" +
		"    algorithms:\n      - ES256\n" +
		"    max_lifetime: 1h\n" +
		"    max_stale: 5m\n" +
		"    jwks_file: " + c.jwks + "\n"
}

// attestPod is one pod of the cluster and the token file its Orker reads,
// which a goroutine replaces by rename(2) before the token's life ends, as a
// kubelet does.
type attestPod struct {
	cluster *attestCluster
	sa      string
	name    string
	uid     string
	file    string
}

// newPod creates a pod of service account sa and keeps its token file fresh
// until t ends.
func (c *attestCluster) newPod(ctx context.Context, t *testing.T, sa string) *attestPod {
	t.Helper()
	name := fmt.Sprintf("orker-%d-%d", os.Getpid(), attestPodSeq.Add(1))
	uid, err := c.server.CreatePod(ctx, attestNS, name, sa)
	must.OK(t, err)
	p := &attestPod{cluster: c, sa: sa, name: name, uid: uid, file: filepath.Join(t.TempDir(), "token")}
	must.OK(t, p.write(ctx))
	refresh, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(90 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-refresh.Done():
				return
			case <-tick.C:
				if err := p.write(refresh); err != nil && refresh.Err() == nil {
					t.Errorf("refresh the token of pod %s: %v", name, err)
				}
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
	return p
}

// write puts a fresh pod-bound token in the pod's file.
func (p *attestPod) write(ctx context.Context) error {
	tok, err := p.cluster.server.Token(ctx, kubeapitest.TokenRequest{Namespace: attestNS, ServiceAccount: p.sa,
		Pod: p.name, PodUID: p.uid, Audiences: []string{attestAudience}, ExpirationSeconds: 600})
	if err != nil {
		return err
	}
	tmp := p.file + ".tmp"
	if err := os.WriteFile(tmp, []byte(tok+"\n"), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, p.file)
}

// orkerID is the Orker id the engine derives from the pod's token.
func (p *attestPod) orkerID() string {
	return attestEntry + "/" + attestNS + "/" + p.name + "/" + p.uid
}

// principal is the principal id of the pod's token.
func (p *attestPod) principal() string {
	return "service:" + attestEntry + ":system:serviceaccount:" + attestNS + ":" + p.sa + "#" + p.uid
}

// unboundTokenFile is a token of the pod's service account that names no pod,
// in a file of its own.
func (p *attestPod) unboundTokenFile(ctx context.Context, t *testing.T) string {
	t.Helper()
	tok, err := p.cluster.server.Token(ctx, kubeapitest.TokenRequest{Namespace: attestNS, ServiceAccount: p.sa,
		Audiences: []string{attestAudience}, ExpirationSeconds: 600})
	must.OK(t, err)
	path := filepath.Join(t.TempDir(), "unbound-token")
	must.OK(t, os.WriteFile(path, []byte(tok+"\n"), 0o600))
	return path
}

// orkerEntry is one entry of auth.orkers.
type orkerEntry struct{ subject, pool, attested string }

// staticEntry binds the stack's static Orker credentials (the dev issuer's
// sub=orker) to pool, with no attestor.
func staticEntry(pool string) orkerEntry {
	return orkerEntry{subject: "claims:dev:sub=orker", pool: pool}
}

// saEntry binds the attested pods of service account sa to pool.
func saEntry(pool, sa string) orkerEntry {
	return orkerEntry{subject: "claims:" + attestEntry + ":sub=system:serviceaccount:" + attestNS + ":" + sa, pool: pool, attested: "kubernetes"}
}

func orkersDoc(entries []orkerEntry) string {
	var b strings.Builder
	b.WriteString("orkers:\n")
	for _, e := range entries {
		fmt.Fprintf(&b, "  - subject: %s\n    pool: %s\n", e.subject, e.pool)
		if e.attested != "" {
			fmt.Fprintf(&b, "    attested: %s\n", e.attested)
		}
	}
	return b.String()
}

// engineSpec is one engine's authentication settings.
type engineSpec struct {
	mode   string // auth.mode
	rung   string // auth.orker_attestation; empty is off
	orkers []orkerEntry
	// addr is the API's address; empty is a port the engine's own :0 bind
	// chose. A restart on an address an engine had is how Orkers already
	// running reach the next, so an engine that will restart is started on
	// a reserved address (internal/testsupport/portreserve).
	addr string
}

// attestStack is one deployment of the tests: a bucket and a Temporal
// namespace of its own, the admin's and a static Orker's credentials, and
// whatever engines and Orkers a test starts on them.
type attestStack struct {
	t            *testing.T
	ctx          context.Context
	root         string
	orkctl       string
	dir          string
	admin        string
	staticFile   string
	staticID     string
	temporalAddr string
	namespace    string
	queue        string
	cfg          artifacts.Config
	attesting    string // the attesting entries of auth.issuers, indented under it
	// engineStore and orkerStore are the store's endpoints for engines and
	// for Orkers once scopedStore set them: the engine's reaches everything,
	// an Orker's only what an Orker writes, as task identity requires.
	engineStore, orkerStore string
	log                     strings.Builder
}

// newAttestStack makes the stack: the bucket, the Temporal namespace, the
// issuer of the admin's and the static Orker's credentials. attesting is the
// attesting entries of auth.issuers.
func newAttestStack(ctx context.Context, t *testing.T, label, attesting string) *attestStack {
	t.Helper()
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireObjectStoreForIdempotency(t, cfg)
	address := temporalAddress()
	requireTemporal(t, address)
	s := &attestStack{t: t, ctx: ctx, root: repoRoot(t), orkctl: testbin.Path(t, "./cmd/orkctl"), dir: t.TempDir(),
		temporalAddr: address, attesting: attesting}
	t.Cleanup(func() { proof.Write(t, "orkctl", "orker-attestation-"+label, []byte(s.log.String())) })

	// The bucket is this stack's own: the mode record in it is raised and
	// lowered by the tests, and no other test may meet that.
	bucket := s3bucket.Name("orkctl", os.Getpid(), time.Now().UnixNano())
	raw, err := s3bucket.Client(ctx, cfg)
	must.OK(t, err)
	_, err = raw.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	must.OKf(t, err, "create bucket %s", bucket)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("kept bucket %s for the post-mortem", bucket)
			return
		}
		if err := s3bucket.Remove(context.Background(), raw, bucket); err != nil {
			t.Logf("remove bucket %s: %v", bucket, err)
		}
	})
	cfg.S3Bucket = bucket
	s.cfg = cfg

	s.namespace = isolatedNamespace()
	dialIsolatedNamespace(ctx, t, address, s.namespace)
	s.queue = fmt.Sprintf("ork-attest-%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000)

	devtoken := testbin.Path(t, "./test/tools/devtoken")
	run := func(args ...string) {
		t.Helper()
		if _, stderr, code := runBinary(ctx, t, devtoken, s.root, args...); code != 0 {
			t.Fatalf("devtoken %v: exit %d: %s", args, code, stderr)
		}
	}
	run("init", "-dir", s.dir)
	s.admin = filepath.Join(s.dir, "admin.token")
	run("sign", "-dir", s.dir, "-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "admin", "-ttl", "2h", "-out", s.admin)
	s.staticFile, s.staticID = s.signStatic("static")
	return s
}

// scopedStore puts the stack's engines and Orkers behind the store as a
// deployment that issues task identity does: an Orker's credential reaches
// only what an Orker writes (s3scope.OrkerPolicy), so its self-check finds it
// scoped. Call it before any engine or Orker starts.
func (s *attestStack) scopedStore(t *testing.T) {
	t.Helper()
	s.engineStore = s3scope.Open(t, s.cfg.S3Endpoint, s.cfg.S3Bucket).URL
	s.orkerStore = s3scope.New(t, s.cfg.S3Endpoint, s.cfg.S3Bucket, s3scope.OrkerPolicy()).URL
}

// signStatic is a static Orker credential of the dev issuer, naming a new
// Orker id.
func (s *attestStack) signStatic(label string) (file, id string) {
	s.t.Helper()
	id = proof.OrkerID("orker-attest-" + label)
	file = filepath.Join(s.dir, label+".token")
	devtoken := testbin.Path(s.t, "./test/tools/devtoken")
	if _, stderr, code := runBinary(s.ctx, s.t, devtoken, s.root, "sign", "-dir", s.dir, "-iss", "orkstack-dev", "-aud", "orkstack",
		"-sub", "orker", "-claim", "orker_id="+id, "-ttl", "2h", "-out", file); code != 0 {
		s.t.Fatalf("devtoken sign %s: exit %d: %s", label, code, stderr)
	}
	return file, id
}

func (s *attestStack) engineEnv(spec engineSpec) []string {
	issuers := "issuers:\n" +
		"  dev:\n    issuer: orkstack-dev\n    kind: service\n    dedicated: true\n    audiences:\n      - orkstack\n" +
		"    algorithms:\n      - ES256\n    max_lifetime: 2h\n    orker_id_claim: orker_id\n    jwks_file: " + filepath.Join(s.dir, "dev-issuer.jwks.json") + "\n" +
		s.attesting
	addr := listenaddr.Loopback
	if spec.addr != "" {
		addr = spec.addr
	}
	env := []string{
		"ORK_HTTP_ADDR=" + addr,
		"ORK_TEMPORAL_ADDRESS=" + s.temporalAddr,
		"ORK_TEMPORAL_NAMESPACE=" + s.namespace,
		"ORK_ORKER_QUEUE=" + s.queue,
		"ORK_ARTIFACT_BACKEND=s3",
		"ORK_S3_BUCKET=" + s.cfg.S3Bucket,
		"ORK_AUTH_MODE=" + spec.mode,
		"ORK_AUTH_ADMINS=claims:dev:sub=admin",
		// A binding disabled reaches a replica within this, not the default 10 s.
		"ORK_AUTH_POLICY_REFRESH=2s",
		"ORK_AUTH_ORKERS=" + orkersDoc(spec.orkers),
		"ORK_AUTH_ISSUERS=" + issuers,
		"ORK_IDENTITY_ISSUER=https://ork-id.example.test",
		"ORK_IDENTITY_SIGNING_KEY_FILES=" + filepath.Join(s.dir, "engine-signing.key"),
		"ORK_IDENTITY_SIGNING_ALGORITHM=ES256",
		"ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED=false",
	}
	if spec.rung != "" && spec.rung != "off" {
		env = append(env, "ORK_AUTH_ORKER_ATTESTATION="+spec.rung)
	}
	if s.engineStore != "" {
		env = append(env, "ORK_S3_ENDPOINT="+s.engineStore)
	}
	return env
}

// attestEngine is an engine process that answered.
type attestEngine struct {
	launched
	addr string
}

// launchEngine starts an engine and does not wait for it: a test that expects
// the boot to be refused reads its log.
func (s *attestStack) launchEngine(t *testing.T, name string, spec engineSpec) launched {
	t.Helper()
	return launch(s.ctx, t, name, testbin.Path(t, "./cmd/ork"), s.engineEnv(spec)...)
}

// startEngine starts an engine and waits until it answers its admin.
func (s *attestStack) startEngine(t *testing.T, name string, spec engineSpec) *attestEngine {
	t.Helper()
	p := s.launchEngine(t, name, spec)
	e := &attestEngine{launched: p, addr: p.api(s.ctx, t)}
	s.await(t, name+" to answer its admin", func() (bool, string) {
		out, stderr, code := s.try(e.addr, "whoami")
		return code == 0, out + stderr
	})
	return e
}

// restartEngineAt starts an engine on spec.addr, the address a stopped
// engine had, so the Orkers already running reach it. spec.addr is a reserved
// address (internal/testsupport/portreserve), which no other process is
// handed while it is unbound, so a start that does not bind it fails the
// test.
func (s *attestStack) restartEngineAt(t *testing.T, name string, spec engineSpec) *attestEngine {
	t.Helper()
	p := s.launchEngine(t, name, spec)
	addr, err := p.log.Addr(s.ctx, p.name, listenaddr.API, p.exited, bootwait.Deadline)
	if err != nil {
		t.Fatalf("%s did not start on %s: %v; log:\n%s", name, spec.addr, err, p.log.String())
	}
	if addr != spec.addr {
		t.Fatalf("%s bound %s, not its address %s", name, addr, spec.addr)
	}
	e := &attestEngine{launched: p, addr: addr}
	s.await(t, name+" to answer its admin", func() (bool, string) {
		out, stderr, code := s.try(e.addr, "whoami")
		return code == 0, out + stderr
	})
	return e
}

// stop ends the engine and waits for its exit.
func (e *attestEngine) stop() {
	_ = e.process.Signal(os.Interrupt)
	select {
	case <-e.exited:
	case <-time.After(30 * time.Second):
		_ = e.process.Kill()
		<-e.exited
	}
}

// expectRefusedBoot starts an engine that must refuse to boot: its process
// ends, and its log says each of wants.
func (s *attestStack) expectRefusedBoot(t *testing.T, name string, spec engineSpec, wants ...string) {
	t.Helper()
	p := s.launchEngine(t, name, spec)
	select {
	case <-p.exited:
	case <-time.After(bootwait.Deadline):
		t.Fatalf("%s did not refuse to boot within %s; log:\n%s", name, bootwait.Deadline, p.log.String())
	case <-s.ctx.Done():
		t.Fatalf("%s: %v", name, s.ctx.Err())
	}
	for _, want := range wants {
		if !strings.Contains(p.log.String(), want) {
			t.Errorf("%s refused to boot, but its log lacks %q:\n%s", name, want, p.log.String())
		}
	}
}

// await polls ok every second for at most three minutes.
func (s *attestStack) await(t *testing.T, what string, ok func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for {
		done, saw := ok()
		if done {
			return
		}
		if time.Now().After(deadline) || s.ctx.Err() != nil {
			t.Fatalf("waited for %s; last saw %s", what, saw)
		}
		time.Sleep(time.Second)
	}
}

// try runs orkctl as the admin against the engine at addr.
func (s *attestStack) try(addr string, args ...string) (string, string, int) {
	s.t.Helper()
	full := append(slices.Clone(args), "--server", "http://"+addr)
	stdout, stderr, code := runBinaryWithEnv(s.ctx, s.t, s.orkctl, s.root, []string{"ORK_TOKEN_FILE=" + s.admin}, full...)
	fmt.Fprintf(&s.log, "$ orkctl %s    # %s\n%s%s(exit %d)\n\n", strings.Join(args, " "), addr, stdout, stderr, code)
	return stdout, stderr, code
}

func (s *attestStack) cli(addr string, args ...string) string {
	s.t.Helper()
	stdout, stderr, code := s.try(addr, args...)
	if code != 0 {
		s.t.Fatalf("orkctl %s exit %d: %s", strings.Join(args, " "), code, stderr)
	}
	return stdout
}

// whoami is the engine's answer of who the credential in tokenFile is.
func (s *attestStack) whoami(addr, tokenFile string) (*orkstackv1.GetSigninResponse, error) {
	c, err := orker.NewEngineClient(orker.EngineSettings{URL: "http://" + addr, Method: orker.EngineAuthTokenFile, TokenFile: tokenFile})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
	defer cancel()
	return c.Whoami(ctx)
}

// mustWhoami is whoami that must be answered.
func (s *attestStack) mustWhoami(t *testing.T, addr, tokenFile string) *orkstackv1.GetSigninResponse {
	t.Helper()
	who, err := s.whoami(addr, tokenFile)
	must.OKf(t, err, "who the credential in %s is, asked of %s", tokenFile, addr)
	return who
}

// heldAt is the permissions who holds at pool.
func heldAt(who *orkstackv1.GetSigninResponse, pool string) []string {
	var out []string
	for _, sp := range who.GetPermissions() {
		if sp.GetScope() == "pool:"+pool {
			out = append(out, sp.GetPermissions()...)
		}
	}
	return out
}

// holdsOrkerOnly says which of the four Orker-only permissions who holds at pool.
func holdsOrkerOnly(who *orkstackv1.GetSigninResponse, pool string) (held, lacking []string) {
	have := heldAt(who, pool)
	for _, p := range orkerOnlyPermissions {
		if slices.Contains(have, p) {
			held = append(held, p)
		} else {
			lacking = append(lacking, p)
		}
	}
	return held, lacking
}

// requireHoldsFour fails unless who holds all four at pool and is refused at none.
func requireHoldsFour(t *testing.T, what string, who *orkstackv1.GetSigninResponse, pool string) {
	t.Helper()
	if _, lacking := holdsOrkerOnly(who, pool); len(lacking) > 0 || len(who.GetOrkerRefusals()) > 0 {
		t.Errorf("%s: lacks %v at pool %s, refusals %v; permissions %v", what, lacking, pool, who.GetOrkerRefusals(), who.GetPermissions())
	}
}

// requireRefusedAt fails unless who holds none of the four at pool and the
// engine says ORKER_NOT_ATTESTED for pool alone.
func requireRefusedAt(t *testing.T, what string, who *orkstackv1.GetSigninResponse, pool string) {
	t.Helper()
	held, _ := holdsOrkerOnly(who, pool)
	refusals := who.GetOrkerRefusals()
	if len(held) > 0 || len(refusals) != 1 || refusals[0].GetPool() != pool || refusals[0].GetReason() != "ORKER_NOT_ATTESTED" {
		t.Errorf("%s: holds %v at pool %s, refusals %v; want none held and one refusal, %s ORKER_NOT_ATTESTED", what, held, pool, refusals, pool)
	}
}

// listOrkers is `orkctl orker list` through the engine at addr, as the
// inventory answers it (every row is that Orker's own report over its control
// channel).
func (s *attestStack) listOrkers(addr string, filters ...string) (*orkstackv1.ListOrkersResponse, error) {
	s.t.Helper()
	args := []string{"orker", "list", "--json"}
	for _, f := range filters {
		args = append(args, "--filter", f)
	}
	stdout, stderr, code := s.try(addr, args...)
	if code != 0 {
		return nil, fmt.Errorf("orker list exit %d: %s", code, stderr)
	}
	resp := &orkstackv1.ListOrkersResponse{}
	if err := api.UnmarshalJSON([]byte(stdout), resp); err != nil {
		return nil, fmt.Errorf("decode orker list: %w\n%s", err, stdout)
	}
	return resp, nil
}

func attestOrkerRow(resp *orkstackv1.ListOrkersResponse, id string) *orkstackv1.Orker {
	for _, o := range resp.GetOrkers() {
		if o.GetOrkerId() == id {
			return o
		}
	}
	return nil
}

// awaitOrker waits until the inventory has a row for id that ok accepts, and
// fails at once if the Orker's own process ends first.
func (s *attestStack) awaitOrker(t *testing.T, addr string, p launched, id string, ok func(*orkstackv1.Orker) bool) *orkstackv1.Orker {
	t.Helper()
	var row *orkstackv1.Orker
	s.await(t, "the inventory to list "+id, func() (bool, string) {
		select {
		case <-p.exited:
			t.Fatalf("%s ended before it was listed; log:\n%s", p.name, p.log.String())
		default:
		}
		resp, err := s.listOrkers(addr)
		if err != nil {
			return false, err.Error()
		}
		row = attestOrkerRow(resp, id)
		return row != nil && ok(row), fmt.Sprint(row)
	})
	return row
}

// workRoot is a work root of this Orker alone, never the shared parent: an
// Orker's boot reaps what it finds under its root.
func attestWorkRoot(t *testing.T, label string) string {
	t.Helper()
	parent := os.Getenv("ORK_TEST_CONTAINER_TMPDIR")
	if parent == "" {
		parent = os.Getenv("ORK_ORKER_WORKDIR")
	}
	if parent == "" {
		parent = filepath.Join(repoRoot(t), ".data", "work")
	}
	must.OKf(t, os.MkdirAll(parent, 0o755), "create work root parent %s", parent)
	root, err := os.MkdirTemp(parent, proof.WorkRootPattern("orkctl-attest-"+label))
	must.OKf(t, err, "create work root under %s", parent)
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return root
}

// startOrker starts an Orker process of pool whose credential to the engine
// at addr is the token file tokenFile, naming itself id, and does not wait
// for it. attestor is orker.engine.auth.attestor, empty for a static one.
func (s *attestStack) startOrker(t *testing.T, name, id, pool, tokenFile, attestor, addr string) launched {
	t.Helper()
	env := []string{
		"ORK_TEMPORAL_ADDRESS=" + s.temporalAddr,
		"ORK_TEMPORAL_NAMESPACE=" + s.namespace,
		"ORK_ORKER_ID=" + id,
		"ORK_ORKER_WORKDIR=" + attestWorkRoot(t, name),
		"ORK_ARTIFACT_BACKEND=s3",
		"ORK_S3_BUCKET=" + s.cfg.S3Bucket,
		"ORK_ORKER_ENGINE_URL=http://" + addr,
		"ORK_ORKER_ENGINE_AUTH_METHOD=token_file",
		"ORK_ORKER_ENGINE_AUTH_TOKEN_FILE=" + tokenFile,
	}
	if pool == "main" {
		env = append(env, "ORK_ORKER_QUEUE="+s.queue)
	} else {
		env = append(env, "ORK_ORKER_POOL="+pool)
	}
	if attestor != "" {
		env = append(env, orker.EngineAuthAttestorVar+"="+attestor)
	}
	if s.orkerStore != "" {
		env = append(env, "ORK_S3_ENDPOINT="+s.orkerStore)
	}
	return launch(s.ctx, t, name, testbin.Path(t, "./cmd/orker"), env...)
}

// explain is `orkctl admin access explain` at pool, through addr.
func (s *attestStack) explain(addr, principal, permission, pool string) string {
	s.t.Helper()
	return s.cli(addr, "admin", "access", "explain", principal, permission, "--pool", pool)
}

// recordEtag is the mode record's compare-and-swap token as the engine at
// addr read it.
func (s *attestStack) recordEtag(addr string) string {
	s.t.Helper()
	st := &orkstackv1.AccessStatus{}
	must.OK(s.t, api.UnmarshalJSON([]byte(s.cli(addr, "admin", "auth", "status", "--json")), st))
	return st.GetModeRecordEtag()
}

// raise is `orkctl admin auth raise --orker-attestation` through addr.
func (s *attestStack) raise(addr string, extra ...string) (string, string, int) {
	s.t.Helper()
	return s.try(addr, append([]string{"admin", "auth", "raise", "--orker-attestation"}, extra...)...)
}

// raiseOK raises and requires it to succeed, asking again while the fleet
// cannot be read yet (a fresh engine is not on the presence channel at once).
// A raise takes a little over a minute: it reads the fleet once more a
// minute after its write (api.ModeRecordWatchInterval).
func (s *attestStack) raiseOK(t *testing.T, addr string) string {
	t.Helper()
	var out string
	s.await(t, "a raise to be accepted", func() (bool, string) {
		stdout, stderr, code := s.raise(addr)
		out = stdout
		if code == 0 {
			return true, ""
		}
		if !strings.Contains(stderr, "try again") && !strings.Contains(stderr, "unavailable") {
			t.Fatalf("raise exit %d: %s", code, stderr)
		}
		return false, stderr
	})
	return out
}

// attestChecker is the Orker's own check of its credential (orker.IdentitySupport,
// the code an Orker process runs every five minutes), driven here one Step at
// a time against a real engine with a real credential. The interval is a
// constant of the Orker (orker.IdentitySupportInterval) with no setting, so a
// process would take ten to fifteen minutes to cordon itself.
type attestChecker struct {
	support *orker.IdentitySupport
	cordon  *orker.Cordon
}

func (s *attestStack) checker(t *testing.T, addr, tokenFile, orkerID, pool string) *attestChecker {
	t.Helper()
	c, err := orker.NewEngineClient(orker.EngineSettings{URL: "http://" + addr, Method: orker.EngineAuthTokenFile, TokenFile: tokenFile})
	must.OK(t, err)
	t.Cleanup(c.Close)
	cordon := orker.NewCordon()
	support := orker.NewIdentitySupport(c, orkerID, pool,
		func() orkstackv1.StoreScope { return orkstackv1.StoreScope_STORE_SCOPE_SCOPED },
		slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	support.CordonOnRefusal(cordon)
	return &attestChecker{support: support, cordon: cordon}
}

// steps runs n checks, each asking the engine once.
func (c *attestChecker) steps(ctx context.Context, n int) {
	for range n {
		c.support.Step(ctx)
	}
}

// refused is the cordon cause "credential refused", nil when none holds.
func (c *attestChecker) refused() *orker.CordonCause { return c.cordon.CredentialRefused() }

// requireCode fails unless err is a Connect error of code.
func requireCode(t *testing.T, what string, err error, code connect.Code) {
	t.Helper()
	if err == nil || connect.CodeOf(err) != code {
		t.Errorf("%s: err %v (code %v), want %v", what, err, connect.CodeOf(err), code)
	}
}

// spireIssuerDoc is the attesting entry of auth.issuers for sp: its keys
// the bundle file spiffe-helper keeps.
func spireIssuerDoc(sp *spiretest.SPIRE, prefix string) string {
	return "  spire:\n" +
		"    issuer: " + sp.Issuer + "\n" +
		"    kind: service\n" +
		"    attests: spiffe\n" +
		"    spiffe_id_prefix: " + prefix + "\n" +
		"    dedicated: true\n" +
		"    audiences:\n      - " + sp.Audience + "\n" +
		"    algorithms:\n      - ES256\n      - RS256\n" +
		"    max_lifetime: 10m\n" +
		"    jwks_file: " + sp.BundlePath + "\n"
}
