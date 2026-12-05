// Package sourcestack is a deployment that runs event sources as an operator
// runs one (docs/EVENT_SOURCES.md, docs/DEPLOY.md): engines and source-host
// Orkers, each its own process, stopped, killed and started again by its own
// PID under the same identity; one release (ORK_BUILD_ID) made current;
// authentication enforced, with devtoken as the issuer of the admin's and
// every Orker's credential; the object store a bucket of the caller's. Each
// Orker reaches the engine and the store through a faultproxy of its own, so a
// caller cuts or stalls one Orker's engine or store and nothing else, and
// each process has an admin listener of its own for /metrics. The source
// image is the mandatory Bash fixture (test/fixtures/source-bash), whose
// broker is a directory in its container: Publish writes a message into one
// instance's broker.
//
// It is the one definition of that stack: cmd/orkctl's event-source
// integration tests use it through a testing.T, and test/tools/sourcestack,
// which the Playwright specs drive, through a TB of its own.
package sourcestack

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/bootwait"
	"github.com/orkstack/orkstack/internal/testsupport/faultproxy"
	"github.com/orkstack/orkstack/internal/testsupport/listenaddr"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// TB is what a stack needs of its caller: a testing.T, or the tool's own.
// Fatalf must not return.
type TB interface {
	Helper()
	Logf(format string, args ...any)
	Fatalf(format string, args ...any)
	Cleanup(func())
}

// TokenShape is a JWT: what must be in no transcript or log a stack keeps.
var TokenShape = regexp.MustCompile(`ey[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`)

// Binaries are the built programs a stack runs. Orker is a static build
// (testbin.StaticPath): it is also the probe image's binary.
type Binaries struct {
	Ork, Orker, Orkctl, Devtoken string
}

// OrkerSpec is one source host a stack starts.
type OrkerSpec struct {
	Name string
	// MaxInstances is its ORK_ORKER_EVENT_SOURCE_MAX_INSTANCES; 0 means 2.
	MaxInstances int
	// Engine is the engine its proxy forwards to; "" means the first.
	Engine string
	Env    []string
	// NoWait starts it without waiting for it to be fit to host: StartOrker
	// waits only for its inventory row, for a case that proves an unfit host
	// or acts while its first reach probe is still running.
	NoWait bool
	// Pool is the pool it serves: "" is main; SparePool is the other pool
	// the stack's Orker credential is granted.
	Pool string
}

// SparePool is the second pool a stack's Orkers may serve, empty until a case
// gives it one (AddOrker).
const SparePool = "spare"

// Options is what New starts.
type Options struct {
	// Name labels the stack's transcript and images.
	Name string
	// Root is the repository root.
	Root string
	Bin  Binaries
	// TemporalAddress and Namespace: the cluster, and a namespace the caller
	// already provisioned.
	TemporalAddress, Namespace string
	// Stamp makes the stack's identities and deployment its own: a token
	// with the caller's pid in it.
	Stamp string
	// WorkRoot is where each Orker's work directory is made.
	WorkRoot string
	// S3Endpoint is the store the engines reach directly; Bucket, when set,
	// is ORK_S3_BUCKET for every process (else the environment's).
	S3Endpoint, Bucket string
	// ImageTag is the tag the images are pushed under (with Stamp in it).
	ImageTag string
	// Fixture is the source fixture the stack's sources run: FixtureBash
	// (the default) or FixtureGo.
	Fixture string
	// Engines names the engines; nil means ork-a and ork-b. EngineAPI fixes
	// an engine's API address; one not named takes a free loopback port,
	// kept across its restarts.
	Engines   []string
	EngineAPI map[string]string
	// Orkers are the source hosts; nil means orker-a and orker-b.
	Orkers []OrkerSpec
	// EngineEnv is added to every engine's environment (ORK_UI_DIR, ...).
	EngineEnv []string
	// Issuers is further trusted issuers, YAML entries indented as under
	// `issuers:` (two spaces), added beside the stack's own dev issuer;
	// Admins further admin subjects (ORK_AUTH_ADMINS).
	Issuers string
	Admins  []string
	// Transcript receives the stack's transcript when it ends.
	Transcript func(body []byte)
	// Started, when set, is told each process the stack starts.
	Started func(name string, pid int)
}

// orkerStopGrace bounds how long a stopping Orker waits for the runs still on
// it (orker.stop.grace, a day by default), so stopping a stack is quick.
const orkerStopGrace = "30s"

// Release is the build every process of a stack runs, made current.
const Release = "v1"

// SpareOnly is the subject of an Orker credential the engines admit at
// SparePool alone: an Orker of another pool than main, where the stack's own
// Orkers run their instances unless told otherwise.
const SpareOnly = "orker-spare"

// identityIssuer is the task-identity issuer the engines are given.
const identityIssuer = "https://ork-id.example.test"

// Stack is one running deployment.
type Stack struct {
	t          TB
	ctx        context.Context
	opts       Options
	deployment string
	// Image is the source fixture, by its tag in the local registry.
	Image string
	// probeImage is this build's orker image by digest, the reach probe's.
	probeImage string

	dir, adminToken string
	engineEnv       []string
	credentials     atomic.Int64
	engines         map[string]*Engine
	engineOrder     []string
	orkers          map[string]*Orker
	procs           map[string]*proc
	ended           map[string]string

	started time.Time
	mu      sync.Mutex
	log     strings.Builder
}

// Engine is one engine: the API address it keeps, and its admin listener as
// its last start bound it.
type Engine struct {
	Name  string
	API   string
	Admin string
}

// Orker is one source host: its identity, its credential, the proxies it
// reaches the engine and the store through, and its admin listener as its
// last start bound it.
type Orker struct {
	Name   string
	ID     string
	token  string
	env    []string
	Engine *faultproxy.Proxy
	Store  *faultproxy.Proxy
	Admin  string
	noWait bool
	// writes refused: RefuseWrites, through the store's HTTP proxy.
	refuseWrites atomic.Bool
	storeHTTP    string
}

// TokenFile is the file that holds the Orker's own credential.
func (o *Orker) TokenFile() string { return o.token }

// RefuseWrites makes the Orker's store answer 503 to every PUT, POST and
// DELETE while it passes GET and HEAD, or ends that; Store.Cut and Stall
// still cut or stall everything. The fault proxy forwards bytes and cannot
// tell a read from a write, so an HTTP proxy in front of it does
// (net/http/httputil, the standard library's reverse proxy).
func (o *Orker) RefuseWrites(refuse bool) { o.refuseWrites.Store(refuse) }

// proc is one process a stack started, stoppable by its own PID.
type proc struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
	mu   sync.Mutex
	log  listenaddr.Log
}

func (p *proc) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.log.Write(b)
}

func (p *proc) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return TokenShape.ReplaceAllString(p.log.String(), "<token>")
}

// New starts a stack and returns it once every Orker is fit to host event
// sources and the release is current. Everything it started is stopped
// through t.Cleanup.
func New(ctx context.Context, t TB, opts Options) *Stack {
	t.Helper()
	if opts.Engines == nil {
		opts.Engines = []string{"ork-a", "ork-b"}
	}
	if opts.Fixture == "" {
		opts.Fixture = FixtureBash
	}
	if opts.Orkers == nil {
		opts.Orkers = []OrkerSpec{{Name: "orker-a"}, {Name: "orker-b"}}
	}
	dir, err := os.MkdirTemp("", "sourcestack-")
	if err != nil {
		t.Fatalf("a directory for the stack's keys: %v", err)
	}
	s := &Stack{
		t: t, ctx: ctx, opts: opts,
		deployment: "ork-evs-" + opts.Stamp,
		engines:    map[string]*Engine{},
		orkers:     map[string]*Orker{},
		procs:      map[string]*proc{},
		ended:      map[string]string{},
		started:    time.Now(),
		dir:        dir,
	}
	s.note("namespace %s, deployment %s", opts.Namespace, s.deployment)
	t.Cleanup(func() {
		// The Orkers first, while an engine still answers them: a stopping
		// Orker stops its instances and hands them back, then exits within
		// its stop grace (orkerStopGrace) plus the services' own stop bound.
		for _, o := range s.orkers {
			if p, ok := s.procs[o.Name]; ok {
				stopProc(p, 90*time.Second)
			}
		}
		for _, p := range s.procs {
			stopProc(p, 15*time.Second)
		}
		for _, p := range s.procs {
			t.Logf("%s log:\n%s", p.name, p.output())
		}
		s.logContainers()
		if opts.Transcript != nil {
			opts.Transcript([]byte(s.transcript()))
		}
		_ = os.RemoveAll(dir)
	})

	// The issuer, the engine's signing key and the admin's credential.
	s.issue("init", "-dir", s.dir)
	s.adminToken = filepath.Join(s.dir, "admin.token")
	s.issue("sign", "-dir", s.dir, "-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "admin", "-ttl", "12h", "-out", s.adminToken)

	// The images: the source fixture, and this build's orker image, which a
	// source host built from source names as its reach probe's.
	image, remove, err := BuildSourceFixture(ctx, opts.Root, Registry(), opts.Fixture, opts.Fixture+"-"+opts.Name, opts.ImageTag)
	t.Cleanup(remove)
	if err != nil {
		t.Fatalf("the source fixture: %v", err)
	}
	s.Image = image
	commit, err := BinaryCommit(ctx, opts.Bin.Orker, testbin.OrkerEnv(testbin.StackEnv(os.Environ())))
	if err != nil {
		t.Fatalf("%v", err)
	}
	probe, remove, err := BuildProbeImage(ctx, opts.Root, opts.Bin.Orker, Registry(), "orker-evs-probe", opts.ImageTag, commit)
	t.Cleanup(remove)
	if err != nil {
		t.Fatalf("the probe image: %v", err)
	}
	s.probeImage = probe
	s.note("source image %s, probe image %s", s.Image, s.probeImage)

	admins := append([]string{"claims:dev:sub=admin"}, opts.Admins...)
	s.engineEnv = append(append(EngineEnv(),
		"ORK_AUTH_MODE=enforce",
		"ORK_AUTH_ADMINS="+strings.Join(admins, ","),
		"ORK_AUTH_ORKERS=orkers:\n  - subject: claims:dev:sub=orker\n    pool: main\n  - subject: claims:dev:sub=orker\n    pool: "+SparePool+"\n"+
			"  - subject: claims:dev:sub="+SpareOnly+"\n    pool: "+SparePool+"\n",
		"ORK_AUTH_ISSUERS=issuers:\n  dev:\n    issuer: orkstack-dev\n    kind: service\n    dedicated: true\n    audiences:\n      - orkstack\n"+
			"    algorithms:\n      - ES256\n    max_lifetime: 12h\n    orker_id_claim: orker_id\n    jwks_file: "+filepath.Join(s.dir, "dev-issuer.jwks.json")+"\n"+
			opts.Issuers,
		"ORK_IDENTITY_ISSUER="+identityIssuer,
		"ORK_IDENTITY_SIGNING_KEY_FILES="+filepath.Join(s.dir, "engine-signing.key"),
		"ORK_IDENTITY_SIGNING_ALGORITHM=ES256",
		"ORK_IDENTITY_SIGNING_VERIFY_PUBLISHED=false",
	), opts.EngineEnv...)
	for _, e := range opts.Engines {
		addr := opts.EngineAPI[e]
		if addr == "" {
			addr = freeLoopbackAddr(t)
		}
		s.engines[e] = &Engine{Name: e, API: addr}
		s.engineOrder = append(s.engineOrder, e)
		s.StartEngine(e)
	}
	for _, o := range opts.Orkers {
		s.addOrker(o)
		s.StartOrker(o.Name)
	}
	s.AwaitReleases("release "+Release+" has its engines and Orkers", func(r *orkstackv1.ListReleasesResponse) bool {
		rel := ReleaseNamed(r, Release)
		return rel != nil && rel.GetEngineReplicas() >= 1 && len(rel.GetOrkers()) >= len(opts.Orkers)
	})
	s.MustCLI("release", "promote", Release, "--yes")
	return s
}

// ReleaseNamed is resp's release of build, nil when it has none.
func ReleaseNamed(resp *orkstackv1.ListReleasesResponse, build string) *orkstackv1.Release {
	for _, r := range resp.GetReleases() {
		if r.GetBuildId() == build {
			return r
		}
	}
	return nil
}

// freeLoopbackAddr is a loopback port free now, which an engine then binds
// at every start: the kernel's choice, never a fixed number.
func freeLoopbackAddr(t TB) string {
	t.Helper()
	l, err := net.Listen("tcp", listenaddr.Loopback)
	if err != nil {
		t.Fatalf("a free port: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

// Fixture is the source fixture the stack's sources run.
func (s *Stack) Fixture() string { return s.opts.Fixture }

// Namespace is the stack's Temporal namespace.
func (s *Stack) Namespace() string { return s.opts.Namespace }

// Deployment is the stack's deployment name.
func (s *Stack) Deployment() string { return s.deployment }

// AdminToken is the file that holds the admin's credential.
func (s *Stack) AdminToken() string { return s.adminToken }

// Credential signs an Orker credential for subject sub naming Orker orkerID,
// as the stack's own Orkers' are signed, and returns the file that holds it.
func (s *Stack) Credential(sub, orkerID string) string {
	s.t.Helper()
	path := filepath.Join(s.dir, fmt.Sprintf("credential-%d.token", s.credentials.Add(1)))
	s.issue("sign", "-dir", s.dir, "-iss", "orkstack-dev", "-aud", "orkstack", "-sub", sub,
		"-claim", "orker_id="+orkerID, "-ttl", "12h", "-out", path)
	return path
}

// HostClient calls engine's event-source host service as the holder of
// tokenFile: what an Orker calls, so a case can call it as one.
func (s *Stack) HostClient(engine, tokenFile string) orkstackv1connect.EventSourceHostServiceClient {
	return orkstackv1connect.NewEventSourceHostServiceClient(http.DefaultClient, "http://"+s.engines[engine].API,
		connect.WithInterceptors(authn.BearerFromFile{Path: tokenFile, Label: "credential"}))
}

// SetEngineEnv adds env to every later start of an engine, after what the
// stack set: an entry for a variable set before overrides it.
func (s *Stack) SetEngineEnv(env ...string) {
	s.engineEnv = append(s.engineEnv, env...)
	s.note("engine environment from the next start: %s", strings.Join(env, " "))
}

// EngineNames are the stack's engines, in the order they were started.
func (s *Stack) EngineNames() []string { return slices.Clone(s.engineOrder) }

func (s *Stack) issue(args ...string) {
	s.t.Helper()
	out, err := exec.CommandContext(s.ctx, s.opts.Bin.Devtoken, args...).CombinedOutput()
	if err != nil {
		s.t.Fatalf("devtoken %s: %v: %s", args[0], err, out)
	}
}

func (s *Stack) note(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Fprintf(&s.log, "[%7.1fs] %s\n", time.Since(s.started).Seconds(), fmt.Sprintf(format, args...))
}

func (s *Stack) transcript() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return TokenShape.ReplaceAllString(s.log.String(), "<token>")
}

func (s *Stack) common() []string {
	env := []string{
		"ORK_TEMPORAL_ADDRESS=" + s.opts.TemporalAddress,
		"ORK_TEMPORAL_NAMESPACE=" + s.opts.Namespace,
		"ORK_ORKER_QUEUE=ork-tasks",
		"ORK_ARTIFACT_BACKEND=s3",
		"ORK_DEPLOYMENT_NAME=" + s.deployment,
		"ORK_BUILD_ID=" + Release,
		"ORK_ADMIN_ADDR=" + listenaddr.Loopback,
	}
	if s.opts.Bucket != "" {
		env = append(env, "ORK_S3_BUCKET="+s.opts.Bucket)
	}
	return env
}

func (s *Stack) start(name, path string, env []string) *proc {
	s.t.Helper()
	if _, ok := s.procs[name]; ok {
		s.t.Fatalf("process %s already running", name)
	}
	p := &proc{name: name, done: make(chan struct{})}
	p.cmd = exec.CommandContext(s.ctx, path)
	p.cmd.Env = testbin.OrkerEnv(append(testbin.StackEnv(os.Environ()), env...))
	p.cmd.Stdout, p.cmd.Stderr = p, p
	if err := p.cmd.Start(); err != nil {
		s.t.Fatalf("start %s: %v", name, err)
	}
	go func() { _ = p.cmd.Wait(); close(p.done) }()
	s.procs[name] = p
	s.note("started %s (pid %d)", name, p.cmd.Process.Pid)
	if s.opts.Started != nil {
		s.opts.Started(name, p.cmd.Process.Pid)
	}
	return p
}

// Engine is the engine named name.
func (s *Stack) Engine(name string) *Engine { return s.engines[name] }

// StartEngine starts engine name, again after Stop or Kill, on the API
// address it was given.
func (s *Stack) StartEngine(name string) {
	s.t.Helper()
	e := s.engines[name]
	catalog, err := localcatalog.CatalogEnv()
	if err != nil {
		s.t.Fatalf("the local activity catalog: %v", err)
	}
	env := append(append(s.common(), "ORK_S3_ENDPOINT="+s.opts.S3Endpoint, "ORK_HTTP_ADDR="+e.API, catalog), s.engineEnv...)
	p := s.start(name, s.opts.Bin.Ork, env)
	addr, err := p.log.Addr(s.ctx, name, listenaddr.API, p.done, bootwait.Deadline)
	if err != nil {
		s.t.Fatalf("%v", err)
	}
	if addr != e.API {
		s.t.Fatalf("engine %s bound %s, not its address %s", name, addr, e.API)
	}
	if e.Admin, err = p.log.Addr(s.ctx, name, listenaddr.Admin, p.done, bootwait.Deadline); err != nil {
		s.t.Fatalf("%v", err)
	}
	_, err = bootwait.Wait{What: "engine " + name, Exited: p.done, Logf: s.t.Logf}.Until(s.ctx, func(context.Context) error {
		if _, stderr, code := s.cliQuietOn(name, "whoami"); code != 0 {
			return fmt.Errorf("whoami exit %d: %s", code, strings.TrimSpace(stderr))
		}
		return nil
	})
	if err != nil {
		s.t.Fatalf("%v", err)
	}
	s.note("engine %s up on %s", name, e.API)
}

func (s *Stack) addOrker(o OrkerSpec) {
	s.t.Helper()
	if o.MaxInstances == 0 {
		o.MaxInstances = 2
	}
	if o.Engine == "" {
		o.Engine = s.engineOrder[0]
	}
	id := proof.OrkerID(o.Name + "-" + s.opts.Stamp)
	token := filepath.Join(s.dir, o.Name+".token")
	s.issue("sign", "-dir", s.dir, "-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "orker",
		"-claim", "orker_id="+id, "-ttl", "12h", "-out", token)
	storeURL, err := url.Parse(s.opts.S3Endpoint)
	if err != nil {
		s.t.Fatalf("the store's endpoint %q: %v", s.opts.S3Endpoint, err)
	}
	engineProxy, err := faultproxy.Listen(s.engines[o.Engine].API)
	if err != nil {
		s.t.Fatalf("%v", err)
	}
	s.t.Cleanup(engineProxy.Close)
	storeProxy, err := faultproxy.Listen(storeURL.Host)
	if err != nil {
		s.t.Fatalf("%v", err)
	}
	s.t.Cleanup(storeProxy.Close)
	env := OrkerEnv(o.MaxInstances, s.probeImage)
	if o.Pool != "" {
		queue, err := task.QueueForPool(o.Pool, task.DefaultQueue)
		if err != nil {
			s.t.Fatalf("pool %q: %v", o.Pool, err)
		}
		env = append(env, "ORK_ORKER_POOL="+o.Pool, "ORK_ORKER_QUEUE="+queue)
	}
	host := &Orker{Name: o.Name, ID: id, token: token, Engine: engineProxy, Store: storeProxy, noWait: o.NoWait,
		env: append(env, o.Env...)}
	host.storeHTTP = s.serveStore(host)
	s.orkers[o.Name] = host
}

// AddOrker starts a further source host once the stack is up, and waits as
// StartOrker does.
func (s *Stack) AddOrker(o OrkerSpec) {
	s.t.Helper()
	if _, ok := s.orkers[o.Name]; ok {
		s.t.Fatalf("an Orker named %s is already the stack's", o.Name)
	}
	s.addOrker(o)
	s.StartOrker(o.Name)
}

// Orker is the source host named name.
func (s *Stack) Orker(name string) *Orker { return s.orkers[name] }

// StartOrker starts Orker name, again after Stop or Kill, under the same
// identity, and waits until its inventory row says it is fit to host.
func (s *Stack) StartOrker(name string) {
	s.t.Helper()
	o := s.orkers[name]
	work := filepath.Join(s.opts.WorkRoot, o.ID)
	if err := os.MkdirAll(work, 0o755); err != nil {
		s.t.Fatalf("%v", err)
	}
	env := append(append(s.common(),
		"ORK_ORKER_ID="+o.ID,
		"ORK_ORKER_WORKDIR="+work,
		"ORK_S3_ENDPOINT=http://"+o.storeHTTP,
		"ORK_ORKER_ENGINE_URL=http://"+o.Engine.Addr(),
		"ORK_ORKER_ENGINE_AUTH_METHOD=token_file",
		"ORK_ORKER_ENGINE_AUTH_TOKEN_FILE="+o.token,
		orker.StopGraceVar+"="+orkerStopGrace,
	), o.env...)
	p := s.start(name, s.opts.Bin.Orker, env)
	var err error
	if o.Admin, err = p.log.Addr(s.ctx, name, listenaddr.Admin, p.done, bootwait.Deadline); err != nil {
		s.t.Fatalf("%v", err)
	}
	if o.noWait {
		s.AwaitOrker(name, "in the inventory", func(r *orkstackv1.Orker) bool { return r.GetOrkerId() == o.ID })
	} else {
		s.awaitOrkerFor(name, "fit to host event sources", fitWait, func(r *orkstackv1.Orker) bool {
			return r.GetUnavailableReason() == "" && r.GetServiceHost().GetFit()
		})
	}
	s.note("orker %s up as %s", name, o.ID)
}

// Stop stops process name with SIGTERM and waits for it to exit; past grace
// it is killed.
func (s *Stack) Stop(name string, grace time.Duration) {
	s.t.Helper()
	s.signal(name, syscall.SIGTERM, grace)
}

// Kill kills process name with SIGKILL: nothing of it runs on.
func (s *Stack) Kill(name string) {
	s.t.Helper()
	s.signal(name, syscall.SIGKILL, time.Minute)
}

func stopProc(p *proc, grace time.Duration) {
	select {
	case <-p.done:
		return
	default:
	}
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case <-p.done:
	case <-time.After(grace):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func (s *Stack) signal(name string, sig syscall.Signal, grace time.Duration) {
	s.t.Helper()
	p, ok := s.procs[name]
	if !ok {
		s.t.Fatalf("no process %s", name)
	}
	s.note("%s %s (pid %d)", sig, name, p.cmd.Process.Pid)
	_ = p.cmd.Process.Signal(sig)
	select {
	case <-p.done:
	case <-time.After(grace):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
	s.t.Logf("%s log:\n%s", name, p.output())
	s.mu.Lock()
	s.ended[name] = p.output()
	s.mu.Unlock()
	delete(s.procs, name)
}

// Log is process name's output so far, tokens masked: the running one's, or
// the last one's to end under that name.
func (s *Stack) Log(name string) string {
	if p, ok := s.procs[name]; ok {
		return p.output()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ended[name]
}

// serveStore is o's store endpoint: an HTTP proxy to its fault proxy that
// refuses writes while o.RefuseWrites holds.
func (s *Stack) serveStore(o *Orker) string {
	s.t.Helper()
	target, err := url.Parse("http://" + o.Store.Addr())
	if err != nil {
		s.t.Fatalf("%v", err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o.refuseWrites.Load() && r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "writes refused by the test", http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	})
	l, err := net.Listen("tcp", listenaddr.Loopback)
	if err != nil {
		s.t.Fatalf("%v", err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = server.Serve(l) }()
	s.t.Cleanup(func() { _ = server.Close() })
	return l.Addr().String()
}

// running is the first engine whose process runs.
func (s *Stack) running() string {
	for _, e := range s.engineOrder {
		if _, ok := s.procs[e]; ok {
			return e
		}
	}
	return ""
}

func (s *Stack) cliQuietOn(engine string, args ...string) (string, string, int) {
	return RunCLI(s.ctx, s.opts.Bin.Orkctl, s.opts.Root, "http://"+s.engines[engine].API, s.adminToken, args...)
}

func (s *Stack) cliQuiet(args ...string) (string, string, int) {
	e := s.running()
	if e == "" {
		return "", "no engine is running", 1
	}
	return s.cliQuietOn(e, args...)
}

// CLIOn runs orkctl as the admin against one engine and records the
// exchange.
func (s *Stack) CLIOn(engine string, args ...string) (string, string, int) {
	s.t.Helper()
	began := time.Now()
	stdout, stderr, code := s.cliQuietOn(engine, args...)
	s.note("$ orkctl %s   # engine %s\n%s%s(exit %d, %s)", strings.Join(args, " "), engine, stdout, stderr, code,
		time.Since(began).Round(time.Millisecond))
	return stdout, stderr, code
}

// CLI runs orkctl against the first engine that runs.
func (s *Stack) CLI(args ...string) (string, string, int) {
	s.t.Helper()
	e := s.running()
	if e == "" {
		s.t.Fatalf("no engine is running")
	}
	return s.CLIOn(e, args...)
}

// MustCLI is CLI, failing the caller on a non-zero exit.
func (s *Stack) MustCLI(args ...string) string {
	s.t.Helper()
	stdout, stderr, code := s.CLI(args...)
	if code != 0 {
		s.t.Fatalf("orkctl %s: exit %d\n%s%s", strings.Join(args, " "), code, stdout, stderr)
	}
	return stdout
}

// awaitBound is how long a case's waits last; fitWait is how long a source
// host may take to be fit: its reach probe's own bound (4 minutes, which a
// loaded host can use whole) and a margin.
const (
	awaitBound = 3 * time.Minute
	fitWait    = 6 * time.Minute
)

// Await polls ok every half second for at most three minutes.
func (s *Stack) Await(what string, ok func() (bool, string)) {
	s.t.Helper()
	s.awaitFor(what, awaitBound, ok)
}

// AwaitWithin is Await within bound, for a case whose claim is the bound.
func (s *Stack) AwaitWithin(what string, bound time.Duration, ok func() (bool, string)) {
	s.t.Helper()
	s.awaitFor(what, bound, ok)
}

func (s *Stack) awaitFor(what string, bound time.Duration, ok func() (bool, string)) {
	s.t.Helper()
	deadline := time.Now().Add(bound)
	for {
		done, saw := ok()
		if done {
			s.note("observed: %s", what)
			return
		}
		if time.Now().After(deadline) || s.ctx.Err() != nil {
			s.t.Fatalf("%s: never observed; last: %s", what, saw)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// AwaitReleases polls `release status --json` until want holds.
func (s *Stack) AwaitReleases(what string, want func(*orkstackv1.ListReleasesResponse) bool) {
	s.t.Helper()
	s.Await(what, func() (bool, string) {
		stdout, stderr, code := s.cliQuiet("release", "status", "--json")
		resp := &orkstackv1.ListReleasesResponse{}
		if code != 0 || api.UnmarshalJSON([]byte(stdout), resp) != nil {
			return false, fmt.Sprintf("exit %d: %s", code, stderr)
		}
		return want(resp), stdout
	})
}

// AwaitOrker polls Orker name's inventory row until want holds.
func (s *Stack) AwaitOrker(name, what string, want func(*orkstackv1.Orker) bool) *orkstackv1.Orker {
	s.t.Helper()
	return s.awaitOrkerFor(name, what, awaitBound, want)
}

func (s *Stack) awaitOrkerFor(name, what string, bound time.Duration, want func(*orkstackv1.Orker) bool) *orkstackv1.Orker {
	s.t.Helper()
	var row *orkstackv1.Orker
	s.awaitFor(name+" "+what, bound, func() (bool, string) {
		stdout, stderr, code := s.cliQuiet("orker", "get", s.orkers[name].ID, "--json")
		resp := &orkstackv1.ListOrkersResponse{}
		if code != 0 || api.UnmarshalJSON([]byte(stdout), resp) != nil || len(resp.GetOrkers()) == 0 {
			return false, fmt.Sprintf("exit %d: %s", code, stderr)
		}
		row = resp.GetOrkers()[0]
		return want(row), stdout
	})
	return row
}

// Apply creates an Orkflow from its YAML.
func (s *Stack) Apply(name, yaml string) {
	s.t.Helper()
	path := filepath.Join(s.dir, name+".ork.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o644); err != nil {
		s.t.Fatalf("%v", err)
	}
	s.MustCLI("orkflow", "create", path)
}

// ApplyEcho creates Orkflow name: one task that prints and succeeds.
func (s *Stack) ApplyEcho(name string) {
	s.t.Helper()
	s.Apply(name, EchoOrkflowYAML(name))
}

// CreateSource creates event source name bound to orkflow, running the
// fixture image, with more as further top-level keys (block YAML), and
// returns its id.
func (s *Stack) CreateSource(name, orkflow, more string) string {
	s.t.Helper()
	path := filepath.Join(s.dir, name+".evs.yaml")
	if err := os.WriteFile(path, []byte(SourceDocYAML(name, orkflow, s.Image, more)), 0o644); err != nil {
		s.t.Fatalf("%v", err)
	}
	s.MustCLI("event-source", "create", name, "--file", path)
	return s.Source(name).GetEventSource().GetId()
}

// SourceCLI runs `orkctl event-source <verb> name --file doc` (create or
// update) with the source's document and further args, and returns orkctl's
// answer, so a case can read what the wait printed or a refusal.
func (s *Stack) SourceCLI(verb, name, orkflow, more string, args ...string) (string, string, int) {
	s.t.Helper()
	path := filepath.Join(s.dir, name+"-"+verb+".evs.yaml")
	if err := os.WriteFile(path, []byte(SourceDocYAML(name, orkflow, s.Image, more)), 0o644); err != nil {
		s.t.Fatalf("%v", err)
	}
	return s.CLI(append([]string{"event-source", verb, name, "--file", path}, args...)...)
}

// Source reads event source name: its document and its status.
func (s *Stack) Source(name string) *orkstackv1.GetEventSourceResponse {
	s.t.Helper()
	stdout := s.MustCLI("event-source", "get", name, "--json")
	resp := &orkstackv1.GetEventSourceResponse{}
	if err := api.UnmarshalJSON([]byte(stdout), resp); err != nil {
		s.t.Fatalf("event-source get --json: %v: %s", err, stdout)
	}
	return resp
}

// AwaitState waits until source name reads state.
func (s *Stack) AwaitState(name string, state orkstackv1.EventSourceState) *orkstackv1.GetEventSourceResponse {
	s.t.Helper()
	var got *orkstackv1.GetEventSourceResponse
	s.Await(fmt.Sprintf("%s reads %s", name, state), func() (bool, string) {
		got = s.Source(name)
		return got.GetStatus().GetState() == state, got.GetStatus().String()
	})
	return got
}

// Receipts lists event source name's receipts, newest first; nil when the
// read was refused, which the transcript records.
func (s *Stack) Receipts(name string) []*orkstackv1.Receipt {
	s.t.Helper()
	stdout, _, code := s.CLI("event-source", "receipts", name, "--json", "--limit", "500")
	if code != 0 {
		return nil
	}
	resp := &orkstackv1.ListReceiptsResponse{}
	if err := api.UnmarshalJSON([]byte(stdout), resp); err != nil {
		s.t.Fatalf("receipts --json: %v: %s", err, stdout)
	}
	return resp.GetReceipts()
}

// Outcomes counts source name's receipts by outcome.
func (s *Stack) Outcomes(name string) map[orkstackv1.ReceiptOutcome]int {
	s.t.Helper()
	n := map[orkstackv1.ReceiptOutcome]int{}
	for _, r := range s.Receipts(name) {
		n[r.GetOutcome()]++
	}
	return n
}

// AwaitReceipt waits for a receipt of source name that want admits.
func (s *Stack) AwaitReceipt(name, what string, want func(*orkstackv1.Receipt) bool) *orkstackv1.Receipt {
	s.t.Helper()
	var got *orkstackv1.Receipt
	s.Await(name+": "+what, func() (bool, string) {
		rs := s.Receipts(name)
		for _, r := range rs {
			if want(r) {
				got = r
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d receipts: %v", len(rs), rs)
	})
	return got
}

// Run reads run id.
func (s *Stack) Run(id string) *orkstackv1.Run {
	s.t.Helper()
	stdout := s.MustCLI("run", "get", id, "--json")
	resp := &orkstackv1.GetRunResponse{}
	if err := api.UnmarshalJSON([]byte(stdout), resp); err != nil {
		s.t.Fatalf("run get --json: %v: %s", err, stdout)
	}
	return resp.GetRun()
}

// AwaitRun waits until run id has ended, and returns it.
func (s *Stack) AwaitRun(id string) *orkstackv1.Run {
	s.t.Helper()
	var run *orkstackv1.Run
	s.Await("run "+id+" ends", func() (bool, string) {
		run = s.Run(id)
		switch run.GetStatus() {
		case orkstackv1.Status_STATUS_SUCCEEDED, orkstackv1.Status_STATUS_FAILED, orkstackv1.Status_STATUS_CANCELED:
			return true, ""
		}
		return false, run.GetStatus().String()
	})
	return run
}

// Containers lists source id's running instance containers.
func (s *Stack) Containers(sourceID string) []Container {
	s.t.Helper()
	rows, err := Containers(s.ctx, sourceID)
	if err != nil {
		s.t.Fatalf("%v", err)
	}
	return rows
}

// AwaitContainers waits until source id has n running instance containers.
func (s *Stack) AwaitContainers(sourceID string, n int) []Container {
	s.t.Helper()
	var rows []Container
	s.Await(fmt.Sprintf("%d instance containers of %s", n, sourceID), func() (bool, string) {
		rows = s.Containers(sourceID)
		return len(rows) == n, fmt.Sprint(rows)
	})
	return rows
}

// AwaitContainerStarted waits until the runtime has started an instance
// container of source id since since, however briefly it ran, and returns the
// ids it started.
func (s *Stack) AwaitContainerStarted(sourceID string, since time.Time) []string {
	s.t.Helper()
	var ids []string
	s.Await(fmt.Sprintf("an instance container of %s started", sourceID), func() (bool, string) {
		var err error
		if ids, err = ContainersStarted(s.ctx, sourceID, since); err != nil {
			s.t.Fatalf("%v", err)
		}
		return len(ids) > 0, fmt.Sprint(ids)
	})
	return ids
}

// Publish writes message id with body into one instance container's broker.
func (s *Stack) Publish(c Container, id, body string) {
	s.t.Helper()
	if err := Publish(s.ctx, s.opts.Fixture, c.ID, id, body); err != nil {
		s.t.Fatalf("%v", err)
	}
	s.note("published %s into %s (instance %s on %s)", id, c.ID, c.Instance, c.OrkerID)
}

// logContainers records what this stack's source containers printed.
func (s *Stack) logContainers() {
	out, err := exec.Command("docker", "ps", "-a", "--filter", "label=ork.source",
		"--format", `{{.ID}} {{.Label "ork.orker"}} {{.Status}}`).CombinedOutput()
	if err != nil {
		s.note("docker ps for the containers' logs: %v: %s", err, out)
		return
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 || !s.ownsOrker(f[1]) {
			continue
		}
		logs, _ := exec.Command("docker", "logs", "--tail", "200", f[0]).CombinedOutput()
		s.note("container %s\n%s", line, logs)
	}
}

func (s *Stack) ownsOrker(id string) bool {
	for _, o := range s.orkers {
		if o.ID == id {
			return true
		}
	}
	return false
}
