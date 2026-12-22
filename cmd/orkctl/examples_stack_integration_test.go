//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/automation"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/stablejson"

	"github.com/orkstack/orkstack/internal/enumname"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The shipped-examples suite's stack (examples/README.md): one real `ork` built from this tree on S3 with a
// private Temporal namespace and channel, one real Orker that is a pin host,
// an OrkStack namespace of the suite's own — so every example is applied
// under its SHIPPED name and composition by name keeps working — and every
// command run through the BUILT orkctl with the repository root as its
// working directory, so `examples/<file>` is the path a reader types.

type examplesOptions struct {
	git bool // start the TLS git server and give the Orker its token and CA
}

type examplesStack struct {
	*timingStack
	ns         string
	configPath string
	sessions   string // where `orkctl task run` keeps its local workspaces
	services   *exampleServices
	git        *tlsGitServer
}

func newExamplesStack(ctx context.Context, t *testing.T, opts examplesOptions) *examplesStack {
	t.Helper()
	requireLabelledImages(t)
	services := newExampleServices(t)
	requireContainerCanReach(ctx, t, services.base+"/healthz")
	// EXAMPLE_SECRET and EXAMPLE_AWS_ACCESS_KEY_ID are the values
	// examples/secret_on_memory.ork.yaml reads, with the floor make up and
	// the quickstart give them. EXAMPLE_HTTP_KEY is the second header value
	// the HTTP secret-header scenario checks.
	floor := "env:EXAMPLE_*"
	extra := []string{
		"ORK_ORKER_MAX_PINS=1",
		"EXAMPLE_SECRET=" + exampleSecretValue,
		"EXAMPLE_AWS_ACCESS_KEY_ID=test",
		"EXAMPLE_HTTP_KEY=" + exampleHTTPKeyValue,
	}
	var git *tlsGitServer
	if opts.git {
		git = startTLSGitServer(t)
		for _, url := range git.HealthURLs() {
			requireContainerCanReachTLS(ctx, t, url)
		}
		extra = append(extra, "GIT_TOKEN="+git.Token(), "EXAMPLES_GIT_CA="+git.CA())
		// The test's own sources, which withExampleGitCA and the token name.
		floor += ",env:GIT_TOKEN,env:EXAMPLES_GIT_CA"
	}
	extra = append(extra, "ORK_ORKER_SECRET_ALLOW="+floor)
	s := newTimingStack(ctx, t, 1)
	startOrkerWithEnv(ctx, t, s.temporal, s.orkerPath, s.address, s.namespace, s.queue, extra...)
	x := &examplesStack{
		timingStack: s,
		ns:          fmt.Sprintf("ex_%d_%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000),
		configPath:  filepath.Join(t.TempDir(), "orkctl.json"),
		services:    services,
		git:         git,
		sessions:    filepath.Join(bindableOrkerWorkRoot(t), "task-run-sessions"),
	}
	must.OK(t, os.MkdirAll(x.sessions, 0o755))
	fmt.Fprintf(&x.transcript, "# shipped examples (%s)\n# OrkStack namespace %s, Temporal namespace %s, services %s\n\n",
		time.Now().UTC().Format(time.RFC3339), x.ns, s.namespace, services.base)
	x.mustRun(0, "namespace", "create", x.ns)
	return x
}

// run executes the built orkctl against the engine, from the repository
// root, with no inherited server, namespace or saved configuration, and
// records the exchange. -n is the caller's to pass.
func (x *examplesStack) run(args ...string) (string, string, int) {
	x.t.Helper()
	full := append(append([]string(nil), args...), "--server", "http://"+x.replicas[0].addr)
	cmd := exec.CommandContext(x.ctx, x.orkctlPath, full...)
	cmd.Dir = x.root
	cmd.Env = append(testbin.StackEnv(os.Environ()), serverEnvVar+"=", namespaceEnvVar+"=", configEnvVar+"="+x.configPath)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		code = exitErr.ExitCode()
	} else if err != nil {
		x.t.Fatalf("run orkctl: %v", err)
	}
	fmt.Fprintf(&x.transcript, "$ orkctl %s\n%s", strings.Join(quoteArgs(args), " "), stdout.String())
	if stderr.Len() > 0 {
		fmt.Fprintf(&x.transcript, "(stderr) %s", stderr.String())
	}
	fmt.Fprintf(&x.transcript, "(exit %d)\n\n", code)
	return stdout.String(), stderr.String(), code
}

// mustRun requires exit code want and returns stdout.
func (x *examplesStack) mustRun(want int, args ...string) string {
	x.t.Helper()
	stdout, stderr, code := x.run(args...)
	if code != want {
		x.t.Fatalf("orkctl %s exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", strings.Join(args, " "), code, want, stdout, stderr)
	}
	return stdout
}

// in is mustRun(0, …) in the stack's namespace.
func (x *examplesStack) in(args ...string) string {
	x.t.Helper()
	return x.mustRun(0, append(args, "-n", x.ns)...)
}

func (x *examplesStack) note(format string, args ...any) {
	fmt.Fprintf(&x.transcript, "# "+format+"\n\n", args...)
}

// finish writes the transcript as examples-<scenario>.txt, after checking it
// carries no form of the git token.
func (x *examplesStack) finish(t *testing.T, scenario string) {
	t.Helper()
	body := x.transcript.String()
	if x.git != nil {
		for _, form := range tokenForms(x.git.originalToken()) {
			if strings.Contains(body, form) {
				t.Errorf("the %s transcript carries the git token", scenario)
				body = strings.ReplaceAll(body, form, "<TOKEN REDACTED BY THE TEST>")
			}
		}
	}
	proof.Write(t, "orkctl", "examples-"+scenario+".txt", []byte(body))
	x.transcript.Reset()
}

// apply creates one shipped example (a path under the repository root) or a
// variant file into the stack's namespace.
func (x *examplesStack) apply(path string) string {
	x.t.Helper()
	return x.in("orkflow", "create", path)
}

// variantFile writes a variant document and returns its absolute path.
func (x *examplesStack) variantFile(name string, body []byte) string {
	x.t.Helper()
	path := filepath.Join(x.t.TempDir(), name)
	must.OKf(x.t, os.WriteFile(path, body, 0o644), "write %s", name)
	fmt.Fprintf(&x.transcript, "# variant %s:\n%s\n", name, body)
	return path
}

// submit starts a run of name in the stack's namespace and returns its id.
func (x *examplesStack) submit(name string, extra ...string) string {
	x.t.Helper()
	return parseRunID(x.t, x.in(append([]string{"run", "submit", name}, extra...)...))
}

// getRun reads the run from the engine's read model.
func (x *examplesStack) getRun(runID string) (*orkstackv1.Run, error) {
	got, err := x.replicas[0].runs.GetRun(x.ctx, connect.NewRequest(&orkstackv1.GetRunRequest{
		RunId: runID, Namespace: x.ns,
	}))
	if err != nil {
		return nil, err
	}
	return got.Msg.GetRun(), nil
}

// await polls the run until it is terminal, or until done says so.
func (x *examplesStack) await(runID string, done func(*orkstackv1.Run) bool) *orkstackv1.Run {
	x.t.Helper()
	deadline := time.Now().Add(5 * time.Minute)
	var last *orkstackv1.Run
	for time.Now().Before(deadline) {
		if run, err := x.getRun(runID); err == nil {
			last = run
			if done(run) {
				return run
			}
		}
		select {
		case <-x.ctx.Done():
			x.t.Fatalf("run %s: %v", runID, x.ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	x.t.Fatalf("run %s never reached the awaited state (last %v)", runID, last.GetStatus())
	return nil
}

func terminal(run *orkstackv1.Run) bool {
	switch run.GetStatus() {
	case orkstackv1.Status_STATUS_SUCCEEDED, orkstackv1.Status_STATUS_FAILED, orkstackv1.Status_STATUS_CANCELED:
		return true
	}
	return false
}

// runToEnd submits and waits for a terminal status, and records each task's
// outcome in the transcript.
func (x *examplesStack) runToEnd(name string, extra ...string) *orkstackv1.Run {
	x.t.Helper()
	run := x.await(x.submit(name, extra...), terminal)
	x.note("run %s: %s", run.GetId(), summarizeRun(run))
	return run
}

func summarizeRun(run *orkstackv1.Run) string {
	var parts []string
	for _, tr := range run.GetTaskRuns() {
		part := tr.GetTaskId() + "=" + enumname.Of(tr.GetStatus())
		if c := tr.GetCache(); c != nil {
			part += "(cache " + enumname.Of(c.GetOutcome()) + ")"
		}
		parts = append(parts, part)
	}
	return enumname.Of(run.GetStatus()) + ": " + strings.Join(parts, " ")
}

// download fetches one output artifact (of one item, when item >= 0).
func (x *examplesStack) download(runID, task, name string, item int) []byte {
	x.t.Helper()
	path := filepath.Join(x.t.TempDir(), name)
	args := []string{"run", "artifact", "download", runID, "--task", task, "--kind", "output", "--name", name, "--output", path}
	if item >= 0 {
		args = append(args, "--item", fmt.Sprint(item))
	}
	x.in(args...)
	body, err := os.ReadFile(path)
	must.OKf(x.t, err, "read downloaded %s", name)
	return body
}

// plan runs `orkctl --json run plan` and decodes it.
func (x *examplesStack) plan(args ...string) *orkstackv1.PlanRunResponse {
	x.t.Helper()
	out := x.in(append([]string{"--json", "run", "plan"}, args...)...)
	var plan orkstackv1.PlanRunResponse
	if err := api.UnmarshalJSON([]byte(out), &plan); err != nil {
		x.t.Fatalf("decode run plan --json: %v\n%s", err, out)
	}
	return &plan
}

// requirePlanMatchesRun holds a plan to the run it describes: every task the
// plan RUNS succeeded and every task it SKIPS was skipped.
func requirePlanMatchesRun(t *testing.T, plan *orkstackv1.PlanRunResponse, run *orkstackv1.Run) {
	t.Helper()
	for _, task := range plan.GetTasks() {
		got := taskRunOf(t, run, task.GetTaskId()).GetStatus()
		switch task.GetOutcome() {
		case orkstackv1.PlanOutcome_PLAN_OUTCOME_RUNS:
			if got != orkstackv1.Status_STATUS_SUCCEEDED {
				t.Errorf("plan RUNS %s, the run recorded %s", task.GetTaskId(), got)
			}
		case orkstackv1.PlanOutcome_PLAN_OUTCOME_SKIPPED:
			if got != orkstackv1.Status_STATUS_SKIPPED {
				t.Errorf("plan SKIPS %s, the run recorded %s", task.GetTaskId(), got)
			}
		default:
			t.Errorf("plan %s for %s, want RUNS or SKIPPED", task.GetOutcome(), task.GetTaskId())
		}
	}
}

// taskRun runs `orkctl task run` with a work root a container can bind.
func (x *examplesStack) taskRun(args ...string) (string, string, int) {
	x.t.Helper()
	full := append(append([]string(nil), args...), "-n", x.ns)
	return runTaskRunBinary(x.ctx, x.t, x.orkctlPath, x.root, x.sessions, "http://"+x.replicas[0].addr, &x.transcript, full...)
}

// taskRunValues decodes `orkctl --json task run`'s values.
func taskRunValues(t *testing.T, stdout string) map[string]any {
	t.Helper()
	var report struct {
		Outcome string             `json:"outcome"`
		Values  stablejson.RawJSON `json:"values"`
	}
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("decode task run --json: %v\n%s", err, stdout)
	}
	var values map[string]any
	if err := json.Unmarshal(report.Values, &values); err != nil {
		t.Fatalf("decode task run values (outcome %s): %v\n%s", report.Outcome, err, stdout)
	}
	return values
}

// ============================================================ the services

// exampleServices is the HTTP API every HTTP example talks to: an order
// service, a notification sink, an export with a readiness endpoint, an echo
// for http_post, and the HTTP-activity scenarios' routes. Each server —
// main, a second origin and a TLS origin — shares one handler and records
// every request with the origin it arrived on. Containers address them as
// host.docker.internal.
//
// Routes:
//
//	/healthz                      200
//	/post                         POST: {"json": <body as JSON or string>}
//	/notify                       POST: 200
//	/exports/status, /status/503,200
//	                              GET: 503 for the first SetNotReady(n) polls, then 200
//	/exports/latest.json          GET: fixed export JSON
//	/status/<code>                any method: that status with no body (e.g. /status/404)
//	/anything/...                 any method: 200 {}
//	/base64/<b64>                 GET: decoded bytes
//	/bearer                       200 when Authorization: Bearer <token> is non-empty, else 401
//	/redirect-to?url=&status_code=
//	                              Location redirect (default 307) to url
//	/capability-redirect          307 to /echo-headers/<path-canary>?signature=<canary>
//	/delay-redirect?ms=<n>&to=<path>
//	                              sleeps ms, then 302 to path (same origin)
//	/slow?ms=<n>                  sleeps ms, then 200 JSON {"slow":true}
//	/signed-redirect              307 to /echo-headers?signature=<canary>
//	/hop-header                   307 to /echo-headers with X-Hop-Only: hop-only
//	/echo-headers                 200 JSON of the method and request headers
//	/ok                           200 {}
//	/early-hints                  103 with X-Interim: interim-only, then 200 with X-Final: final
//	/token                        200 JSON {"access_token": "<canary>"} with X-Auth-Token
//	/trailer                      200 chunked JSON with an X-Trailer trailer
//	/no-space-header              200 raw response with `X-No-Space:value`
//	/set-cookie                   200 JSON with Set-Cookie, Set-Cookie2 and X-Kept headers
//	/set-cookie-upper             200 raw response with `SET-COOKIE:upper=1`
//	/chain/<n>                    n 307 redirects to /chain/<n-1>, then 200 JSON
//	/close                        closes the connection with no response
type exampleServices struct {
	server    *httptest.Server
	base      string
	other     *httptest.Server
	otherBase string
	tls       *httptest.Server
	tlsBase   string
	caPEM     string

	mu       sync.Mutex
	requests []serviceRequest
	statuses map[string]int
	notReady int
	polled   int
}

type serviceRequest struct {
	Origin       string // "main", "other" or "tls"
	Method, Path string
	// RequestURI is the request target as received (path and query).
	RequestURI string
	// RawQuery is the exact query string, without the `?`.
	RawQuery string
	// Host is the request's Host header.
	Host string
	// Headers is a copy of the request's headers.
	Headers http.Header
	// Proto is the request's protocol, such as HTTP/1.1 or HTTP/2.0.
	Proto string
	// ContentType is the request's Content-Type header, as sent.
	ContentType string
	// ContentTypes counts the Content-Type headers the request carried.
	ContentTypes int
	Body         []byte
}

// exampleSecretValue is the EXAMPLE_SECRET the Orker of these tests is started
// with: make up's and the quickstart's value, which guards nothing.
const exampleSecretValue = "example-value-guards-nothing"

// exampleHTTPKeyValue is the second secret the HTTP secret-header scenario
// mounts, from EXAMPLE_HTTP_KEY in the Orker's environment.
const exampleHTTPKeyValue = "example-http-header-value-guards-nothing"

// exampleResponseToken is the server-minted credential /token returns in its
// body and X-Auth-Token header.
const exampleResponseToken = "server-minted-access-token-canary-7d2f"

// exampleSignedQueryCanary is the signature a signed redirect puts in its
// target URL's query: it must appear in no log.
const exampleSignedQueryCanary = "signed-query-canary-3b9e"

// examplePathCapabilityCanary and examplePathQueryCanary are the path segment
// and query a same-origin redirect mints in its Location: neither may appear
// in a log, value or stored record of the run.
const (
	examplePathCapabilityCanary = "server-minted-path-canary-5c1f"
	examplePathQueryCanary      = "server-minted-query-canary-9a44"
)

const exampleExport = `{"generated_at":"2026-01-02T03:04:05Z","rows":[{"amount":10},{"amount":2.5}]}`

var orderPath = regexp.MustCompile(`^/orders/[^/]+/(reservation|payment|shipment)$`)

func newExampleServices(t *testing.T) *exampleServices {
	t.Helper()
	s := &exampleServices{statuses: map[string]int{}}
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	must.OKf(t, err, "listen")
	s.server = httptest.NewUnstartedServer(s.handler("main"))
	s.server.Listener = listener
	s.server.Start()
	t.Cleanup(s.server.Close)
	s.base = fmt.Sprintf("http://host.docker.internal:%d", listener.Addr().(*net.TCPAddr).Port)

	otherListener, err := net.Listen("tcp", "0.0.0.0:0")
	must.OKf(t, err, "listen for the second origin")
	s.other = httptest.NewUnstartedServer(s.handler("other"))
	s.other.Listener = otherListener
	s.other.Start()
	t.Cleanup(s.other.Close)
	s.otherBase = fmt.Sprintf("http://host.docker.internal:%d", otherListener.Addr().(*net.TCPAddr).Port)

	caPEM, leaf := testCertificates(t)
	s.caPEM = caPEM
	tlsListener, err := net.Listen("tcp", "0.0.0.0:0")
	must.OKf(t, err, "listen for the TLS origin")
	s.tls = httptest.NewUnstartedServer(s.handler("tls"))
	s.tls.Listener = tlsListener
	s.tls.EnableHTTP2 = true
	s.tls.TLS = &tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS12}
	s.tls.StartTLS()
	t.Cleanup(s.tls.Close)
	s.tlsBase = fmt.Sprintf("https://host.docker.internal:%d", tlsListener.Addr().(*net.TCPAddr).Port)
	return s
}

func (s *exampleServices) handler(origin string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.serve(origin, w, r)
	})
}

func (s *exampleServices) serve(origin string, w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	if r.URL.Path != "/healthz" {
		s.requests = append(s.requests, serviceRequest{
			Origin: origin, Method: r.Method, Path: r.URL.Path,
			RequestURI: r.RequestURI, RawQuery: r.URL.RawQuery, Host: r.Host,
			Headers: r.Header.Clone(), Proto: r.Proto, Body: body,
			ContentType: r.Header.Get("Content-Type"), ContentTypes: len(r.Header.Values("Content-Type")),
		})
	}
	status, forced := s.statuses[r.URL.Path]
	s.mu.Unlock()
	switch {
	case r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusOK)
	case orderPath.MatchString(r.URL.Path) && r.Method == http.MethodPut:
		if !forced {
			status = http.StatusCreated
		}
		w.WriteHeader(status)
	case orderPath.MatchString(r.URL.Path) && r.Method == http.MethodDelete && !strings.HasSuffix(r.URL.Path, "/shipment"):
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/notify" && r.Method == http.MethodPost:
		w.WriteHeader(http.StatusOK)
	case (r.URL.Path == "/exports/status" || r.URL.Path == "/status/503,200") && r.Method == http.MethodGet:
		s.mu.Lock()
		s.polled++
		ready := s.polled > s.notReady
		s.mu.Unlock()
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	case r.URL.Path == "/exports/latest.json" && r.Method == http.MethodGet:
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, exampleExport)
	case r.URL.Path == "/post" && r.Method == http.MethodPost:
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"json": %s}`, jsonOrString(body))
	case strings.HasPrefix(r.URL.Path, "/anything/"):
		// httpbin's: any method, any path.
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	case strings.HasPrefix(r.URL.Path, "/base64/") && r.Method == http.MethodGet:
		// httpbin's: the path's value, decoded.
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(r.URL.Path, "/base64/"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = w.Write(decoded)
	case strings.HasPrefix(r.URL.Path, "/status/"):
		code, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/status/"))
		if err != nil || code < 100 || code > 599 {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(code)
	case r.URL.Path == "/bearer":
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ") || strings.TrimPrefix(auth, "Bearer ") == "" {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"authenticated":true}`)
	case r.URL.Path == "/redirect-to":
		target := r.URL.Query().Get("url")
		if target == "" {
			http.Error(w, "missing url", http.StatusBadRequest)
			return
		}
		code := http.StatusTemporaryRedirect
		if raw := r.URL.Query().Get("status_code"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 300 || parsed > 399 {
				http.Error(w, "bad status_code", http.StatusBadRequest)
				return
			}
			code = parsed
		}
		w.Header().Set("Location", target)
		w.WriteHeader(code)
	case r.URL.Path == "/delay-redirect":
		ms, err := strconv.Atoi(r.URL.Query().Get("ms"))
		target := r.URL.Query().Get("to")
		if err != nil || ms < 0 || target == "" {
			http.Error(w, "bad delay-redirect", http.StatusBadRequest)
			return
		}
		if !sleepRequest(r, ms) {
			return
		}
		w.Header().Set("Location", target)
		w.WriteHeader(http.StatusFound)
	case r.URL.Path == "/slow":
		ms, err := strconv.Atoi(r.URL.Query().Get("ms"))
		if err != nil || ms < 0 {
			http.Error(w, "bad ms", http.StatusBadRequest)
			return
		}
		if !sleepRequest(r, ms) {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"slow":true}`)
	case r.URL.Path == "/signed-redirect":
		w.Header().Set("Location", "/echo-headers?signature="+exampleSignedQueryCanary)
		w.WriteHeader(http.StatusTemporaryRedirect)
	case r.URL.Path == "/capability-redirect":
		w.Header().Set("Location", "/echo-headers/"+examplePathCapabilityCanary+"?signature="+examplePathQueryCanary)
		w.WriteHeader(http.StatusTemporaryRedirect)
	case r.URL.Path == "/hop-header":
		w.Header().Set("X-Hop-Only", "hop-only")
		w.Header().Set("Location", "/echo-headers")
		w.WriteHeader(http.StatusTemporaryRedirect)
	case r.URL.Path == "/echo-headers" || strings.HasPrefix(r.URL.Path, "/echo-headers/"):
		w.Header().Set("Content-Type", "application/json")
		encoded, err := json.Marshal(map[string]any{"method": r.Method, "headers": r.Header})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(encoded)
	case r.URL.Path == "/ok":
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	case r.URL.Path == "/early-hints":
		w.Header().Set("Link", "</style.css>; rel=preload; as=style")
		w.Header().Set("X-Interim", "interim-only")
		w.WriteHeader(http.StatusEarlyHints)
		w.Header().Del("Link")
		w.Header().Del("X-Interim")
		w.Header().Set("X-Final", "final")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"final":true}`)
	case r.URL.Path == "/token":
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Auth-Token", exampleResponseToken)
		_, _ = fmt.Fprintf(w, `{"access_token":%q}`, exampleResponseToken)
	case r.URL.Path == "/trailer":
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Trailer", "X-Trailer")
		w.Header().Set("X-Response-Header", "response-header-value")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"chunked":true}`)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		w.Header().Set("X-Trailer", "trailer-value")
	case r.URL.Path == "/no-space-header":
		stream, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = stream.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, _ = io.WriteString(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-No-Space:value\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
		_ = stream.Close()
	case r.URL.Path == "/set-cookie":
		w.Header().Set("Content-Type", "application/json")
		w.Header().Add("Set-Cookie", "session=cookie-canary; Path=/")
		w.Header().Add("Set-Cookie2", "legacy=old")
		w.Header().Set("X-Kept", "kept")
		_, _ = io.WriteString(w, `{"ok":true}`)
	case r.URL.Path == "/set-cookie-upper":
		stream, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = stream.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, _ = io.WriteString(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nSET-COOKIE: upper=1\r\nX-Kept: yes\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
		_ = stream.Close()
	case strings.HasPrefix(r.URL.Path, "/chain/"):
		hops, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/chain/"))
		if err != nil || hops < 0 || hops > 1000 {
			http.NotFound(w, r)
			return
		}
		if hops == 0 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"done":true}`)
			return
		}
		w.Header().Set("Location", fmt.Sprintf("/chain/%d", hops-1))
		w.WriteHeader(http.StatusTemporaryRedirect)
	case r.URL.Path == "/close":
		stream, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = stream.Close()
	default:
		http.NotFound(w, r)
	}
}

// sleepRequest waits ms milliseconds for a deliberate slow route, returning
// false as soon as the client goes away.
func sleepRequest(r *http.Request, ms int) bool {
	timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-r.Context().Done():
		return false
	}
}

func jsonOrString(body []byte) string {
	if jsontext.Value(body).IsValid() {
		return string(body)
	}
	encoded, _ := stablejson.Marshal(string(body))
	return string(encoded)
}

// SetStatus makes every PUT to path answer code.
func (s *exampleServices) SetStatus(path string, code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statuses[path] = code
}

// SetNotReady makes the next n status polls answer 503.
func (s *exampleServices) SetNotReady(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notReady, s.polled = n, 0
}

// Requests returns every recorded request whose path starts with prefix.
func (s *exampleServices) Requests(prefix string) []serviceRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []serviceRequest
	for _, r := range s.requests {
		if strings.HasPrefix(r.Path, prefix) {
			out = append(out, r)
		}
	}
	return out
}

// RequestsOn returns every recorded request one origin received.
func (s *exampleServices) RequestsOn(origin string) []serviceRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []serviceRequest
	for _, r := range s.requests {
		if r.Origin == origin {
			out = append(out, r)
		}
	}
	return out
}

// notification is one decoded POST /notify body.
type notification struct {
	Subject string `json:"subject"`
	Text    string `json:"text"`
}

// Notifications returns every notification posted since mark (a count from
// an earlier call of len(Notifications(0))).
func (s *exampleServices) Notifications(t *testing.T, mark int) []notification {
	t.Helper()
	var out []notification
	for i, r := range s.Requests("/notify") {
		if i < mark {
			continue
		}
		var n notification
		if err := json.Unmarshal(r.Body, &n); err != nil {
			t.Fatalf("a notification body is not JSON: %v\n%s", err, r.Body)
		}
		out = append(out, n)
	}
	return out
}

// ======================================================== the git server

// examplesRepoFiles is what E8 and E9 seed private/examples.git with: what the
// default repository of examples/config_from_git.ork.yaml and
// examples/pinned_checkout.ork.yaml holds.
var examplesRepoFiles = map[string]string{
	"README": "Hello World!\n",
}

// helloWorldRepo stands in for those examples' default repository in E13: not
// under private/, because the default asks for no credential.
const helloWorldRepo = "public/Hello-World.git"

// ========================================================== the variants

// The only documents this suite runs that are not byte-for-byte the shipped
// file. Each comes with a check that it differs by exactly what it says.

// withExampleGitCA adds, to every `uses: git` task, `ca_file: secrets/git-ca`
// under with: and a secret git-ca from env:EXAMPLES_GIT_CA: the test git
// server's certificate is signed by a CA generated for the test, which no
// image trusts. Nothing else changes.
func withExampleGitCA(t *testing.T, src []byte) []byte {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal(src, &doc); err != nil {
		t.Fatalf("parse: %v", err)
	}
	tasks := mappingValue(doc.Content[0], "tasks")
	if tasks == nil {
		t.Fatal("the document has no tasks")
	}
	for _, task := range tasks.Content {
		if uses := mappingValue(task, "uses"); uses == nil || uses.Value != "git" {
			continue
		}
		with := mappingValue(task, "with")
		with.Content = append(with.Content, scalar("ca_file"), scalar("secrets/git-ca"))
		secrets := mappingValue(task, "secrets")
		if secrets == nil {
			secrets = &yaml.Node{Kind: yaml.SequenceNode}
			task.Content = append(task.Content, scalar("secrets"), secrets)
		}
		secrets.Content = append(secrets.Content, &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
			scalar("name"), scalar("git-ca"), scalar("source"), scalar("env:EXAMPLES_GIT_CA"),
		}})
	}
	out, err := yaml.Marshal(&doc)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return out
}

// withExampleGitToken adds, to every `uses: git` task, `token_secret: git-token`
// under with: and a secret git-token from env:GIT_TOKEN, as the headers of the
// shipped git examples tell the reader of a private repository to. Nothing else
// changes.
func withExampleGitToken(t *testing.T, src []byte) []byte {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal(src, &doc); err != nil {
		t.Fatalf("parse: %v", err)
	}
	tasks := mappingValue(doc.Content[0], "tasks")
	if tasks == nil {
		t.Fatal("the document has no tasks")
	}
	for _, task := range tasks.Content {
		if uses := mappingValue(task, "uses"); uses == nil || uses.Value != "git" {
			continue
		}
		with := mappingValue(task, "with")
		with.Content = append(with.Content, scalar("token_secret"), scalar("git-token"))
		secrets := mappingValue(task, "secrets")
		if secrets == nil {
			secrets = &yaml.Node{Kind: yaml.SequenceNode}
			task.Content = append(task.Content, scalar("secrets"), secrets)
		}
		secrets.Content = append(secrets.Content, &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
			scalar("name"), scalar("git-token"), scalar("source"), scalar("env:GIT_TOKEN"),
		}})
	}
	out, err := yaml.Marshal(&doc)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return out
}

// requiredReleaseVariant is examples/inputs_and_escaping.ork.yaml under a name of
// its own with `release` required and no default: the one combination nothing
// fills, which the shipped example no longer declares.
func requiredReleaseVariant(t *testing.T, root string) []byte {
	t.Helper()
	src, err := os.ReadFile(filepath.Join(root, "examples", "inputs_and_escaping.ork.yaml"))
	must.OK(t, err)
	const shippedName, shippedRelease = "name: inputs_and_escaping\n", "  release:\n    type: string\n    default: \"1.4.2\"\n"
	if bytes.Count(src, []byte(shippedName)) != 1 || bytes.Count(src, []byte(shippedRelease)) != 1 {
		t.Fatal("the shipped example no longer has the name and release lines this variant replaces")
	}
	out := bytes.Replace(src, []byte(shippedName), []byte("name: inputs_required\n"), 1)
	return bytes.Replace(out, []byte(shippedRelease), []byte("  release:\n    type: string\n    required: true\n"), 1)
}

// noInputVariant is the shipped file with only where its defaults point changed:
// the suite's services for httpbin.org and, with its CA, the suite's git server
// for GitHub. Undoing those substitutions gives back the shipped bytes.
func (x *examplesStack) noInputVariant(t *testing.T, file string) string {
	t.Helper()
	const shippedHTTP, shippedRepo = "https://httpbin.org", "https://github.com/octocat/Hello-World.git"
	shipped, err := os.ReadFile(filepath.Join(x.root, "examples", file))
	must.OK(t, err)
	repo := x.git.URL(helloWorldRepo)
	out := bytes.ReplaceAll(shipped, []byte(shippedHTTP), []byte(x.services.base))
	out = bytes.ReplaceAll(out, []byte(shippedRepo), []byte(repo))
	back := bytes.ReplaceAll(out, []byte(x.services.base), []byte(shippedHTTP))
	back = bytes.ReplaceAll(back, []byte(repo), []byte(shippedRepo))
	if !bytes.Equal(back, shipped) {
		t.Fatalf("the no-input variant of %s does not undo to the shipped document", file)
	}
	if bytes.Contains(out, []byte(repo)) {
		withCA := withExampleGitCA(t, out)
		requireOnlyGitAccessAdded(t, out, withCA)
		out = withCA
	}
	return x.variantFile(file, out)
}

func mappingValue(node *yaml.Node, key string) *yaml.Node {
	if node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return node.Content[i+1]
		}
	}
	return nil
}

func scalar(value string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: value}
}

// requireOnlyGitAccessAdded compiles both documents, deletes exactly the
// additions from the variant (the CA, and the token when it has one), and
// requires the two definitions be equal.
func requireOnlyGitAccessAdded(t *testing.T, shipped, variant []byte) {
	t.Helper()
	want, err := dsl.Compile(shipped)
	must.OKf(t, err, "compile the shipped document")
	got, err := dsl.Compile(variant)
	must.OKf(t, err, "compile the variant")
	added := 0
	for _, task := range got.GetTasks() {
		if task.GetUses() != "git" {
			continue
		}
		fields := task.GetWith().GetFields()
		if fields["ca_file"].GetStringValue() != "secrets/git-ca" {
			t.Fatalf("variant task %s has no ca_file", task.GetId())
		}
		delete(fields, "ca_file")
		delete(fields, "token_secret")
		var kept []*orkstackv1.SecretRef
		for _, secret := range task.GetSecrets() {
			switch secret.GetName() {
			case "git-ca":
				added++
				continue
			case "git-token":
				continue
			}
			kept = append(kept, secret)
		}
		task.Secrets = kept
	}
	if added == 0 {
		t.Fatal("the variant added no CA")
	}
	want.SourceYaml, got.SourceYaml = "", ""
	if !proto.Equal(want, got) {
		t.Fatalf("the git variant differs from the shipped document by more than its access:\nshipped %v\nvariant %v", want, got)
	}
}

// examplesRegistryPrefix is the registry prefix the shipped custom-image
// recipe names.
const examplesRegistryPrefix = "localhost:5001/orkstack-examples/"

// withRegistry points the custom-image recipe at the suite's registry when
// it is not localhost:5001; undoing the substitution must give back the
// shipped bytes.
func withRegistry(t *testing.T, src []byte, registry string) []byte {
	t.Helper()
	if registry+"/orkstack-examples/" == examplesRegistryPrefix {
		return src
	}
	prefix := registry + "/orkstack-examples/"
	out := bytes.ReplaceAll(src, []byte(examplesRegistryPrefix), []byte(prefix))
	if back := bytes.ReplaceAll(out, []byte(prefix), []byte(examplesRegistryPrefix)); !bytes.Equal(back, src) {
		t.Fatal("the registry variant does not undo to the shipped document")
	}
	return out
}

// automationVariant points the shipped automation document at the stack's
// namespace and gives its schedule the suite's export service, in place of the
// defaults it would otherwise fire with. Both parse with no issue, and undoing
// exactly those substitutions gives back the shipped bytes.
func automationVariant(t *testing.T, src []byte, ns, base string) []byte {
	t.Helper()
	const shippedNamespace, shippedSchedule = "namespace: default\n", "    pause_on_failure: true\n"
	if bytes.Count(src, []byte(shippedNamespace)) != 1 || bytes.Count(src, []byte(shippedSchedule)) != 1 {
		t.Fatal("the shipped automation document no longer has the namespace and schedule lines this variant replaces")
	}
	withInput := shippedSchedule + "    input:\n      status_url: " + base + "/exports/status\n      export_url: " + base + "/exports/latest.json\n"
	out := bytes.Replace(src, []byte(shippedNamespace), []byte("namespace: "+ns+"\n"), 1)
	out = bytes.Replace(out, []byte(shippedSchedule), []byte(withInput), 1)
	back := bytes.Replace(out, []byte("namespace: "+ns+"\n"), []byte(shippedNamespace), 1)
	back = bytes.Replace(back, []byte(withInput), []byte(shippedSchedule), 1)
	if !bytes.Equal(back, src) {
		t.Fatal("the automation variant does not undo to the shipped document")
	}
	for name, doc := range map[string][]byte{"shipped": src, "variant": out} {
		if _, issues := automation.Parse(doc); len(issues) != 0 {
			t.Fatalf("the %s automation document has issues: %v", name, issues)
		}
	}
	return out
}

// ===================================================== the custom images

var (
	exampleImagesOnce sync.Once
	exampleImagesErr  error
	exampleImagesRefs map[string]string
	exampleImagesLog  string
)

// exampleImageTag is the tag this process pushes the example images under:
// the proof's image tag (or `dev`), this process and a stamp. It is unique to
// the process because `orkctl activity build` — the command under test —
// pushes, and two concurrent processes pushing one tag would move it under
// each other (AGENTS.md §11.1).
var exampleImageTag = sync.OnceValue(func() string {
	return fmt.Sprintf("%s-p%d-%d", localcatalog.Tag(), os.Getpid(), time.Now().UnixNano()%1_000_000_000)
})

// ensureExampleImages builds and pushes both custom images with the built
// orkctl's `activity build`, once per process, and returns each tag's pinned
// reference.
func ensureExampleImages(ctx context.Context, t *testing.T, orkctlPath, root string) map[string]string {
	t.Helper()
	requireRegistry(t, localcatalog.Registry())
	exampleImagesOnce.Do(func() {
		exampleImagesRefs = map[string]string{}
		pinned := regexp.MustCompile(`(?m)^  uses: (\S+@sha256:[0-9a-f]{64})$`)
		var log strings.Builder
		for _, dir := range []string{"custom-image", "custom-image-shell"} {
			tag := fmt.Sprintf("%s/orkstack-examples/%s:%s", localcatalog.Registry(), dir, exampleImageTag())
			cmd := exec.CommandContext(ctx, orkctlPath, "activity", "build", "examples/"+dir, "--tag", tag)
			cmd.Dir = root
			cmd.Env = testbin.StackEnv(os.Environ())
			out, err := cmd.CombinedOutput()
			fmt.Fprintf(&log, "$ orkctl activity build examples/%s --tag %s\n%s\n", dir, tag, out)
			if err != nil {
				exampleImagesErr = fmt.Errorf("orkctl activity build examples/%s: %w", dir, err)
				break
			}
			match := pinned.FindSubmatch(out)
			if match == nil {
				exampleImagesErr = fmt.Errorf("orkctl activity build examples/%s printed no pinned reference", dir)
				break
			}
			exampleImagesRefs[tag] = string(match[1])
		}
		exampleImagesLog = log.String()
	})
	if exampleImagesErr != nil {
		t.Fatalf("%v\n%s", exampleImagesErr, exampleImagesLog)
	}
	return exampleImagesRefs
}

// customImageRecipe is the shipped Orkflow that is not an example of the
// gallery: it runs images a reader builds, so it lives beside their build.
const customImageRecipe = "examples/custom-image/custom_image.ork.yaml"

// customImageDocument is the custom-image recipe, pointed at the suite's
// registry when it is not the shipped one.
func customImageDocument(t *testing.T, root string) []byte {
	t.Helper()
	src, err := os.ReadFile(filepath.Join(root, customImageRecipe))
	must.OK(t, err)
	return withExampleTag(t, withRegistry(t, src, localcatalog.Registry()), localcatalog.Registry())
}

// withExampleTag points the example's `:dev` image references at the tag
// this process pushed (exampleImageTag); undoing it gives back its input.
func withExampleTag(t *testing.T, src []byte, registry string) []byte {
	t.Helper()
	ref := regexp.MustCompile(regexp.QuoteMeta(registry+"/orkstack-examples/") + `([a-z0-9-]+):dev\b`)
	tag := exampleImageTag()
	out := ref.ReplaceAll(src, []byte(registry+"/orkstack-examples/${1}:"+tag))
	back := regexp.MustCompile(regexp.QuoteMeta(registry+"/orkstack-examples/")+`([a-z0-9-]+):`+regexp.QuoteMeta(tag)).
		ReplaceAll(out, []byte(registry+"/orkstack-examples/${1}:dev"))
	if !bytes.Equal(back, src) || bytes.Equal(out, src) {
		t.Fatal("the example-tag variant does not undo to the shipped document, or changed nothing")
	}
	return out
}

// fixtureFiles is every Orkflow fixture, sorted, relative to the root.
func fixtureFiles(t *testing.T, root string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, orkflowFixtures, "*.ork.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob fixtures: %v (%d found)", err, len(paths))
	}
	var files []string
	for _, p := range paths {
		files = append(files, orkflowFixtures+"/"+filepath.Base(p))
	}
	return files
}

// exampleFiles is every examples/*.ork.yaml, sorted, relative to the root.
func exampleFiles(t *testing.T, root string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, "examples", "*.ork.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("glob examples: %v (%d found)", err, len(paths))
	}
	var files []string
	for _, p := range paths {
		files = append(files, "examples/"+filepath.Base(p))
	}
	return files
}
