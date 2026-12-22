//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.yaml.in/yaml/v4"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/orker"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// The HTTP-activity scenarios (E169): `orkctl task run` for request shape —
// query encoding, redirects, trust and response headers — and real runs for
// the status and secret checks that need attempt records, logs, events and an
// archived body. The stub is examples_stack_integration_test.go's
// exampleServices.

func httpTask(id string, with map[string]any) map[string]any {
	return map[string]any{"id": id, "uses": "http", "with": with}
}

func probeTask(with map[string]any) map[string]any {
	return httpTask("probe", with)
}

// httpOrkflowYAML marshals one test document with the HTTP tasks given.
// YAML, not JSON, because `orkctl activity` reads Orkflow documents as YAML
// with its strict mapping, and yaml.Marshal quotes every hostile value.
func httpOrkflowYAML(t *testing.T, name string, tasks ...map[string]any) []byte {
	t.Helper()
	list := make([]any, len(tasks))
	for i, task := range tasks {
		list[i] = task
	}
	raw, err := yaml.Marshal(map[string]any{
		"apiVersion":  "orkstack/v1",
		"kind":        "Orkflow",
		"name":        name,
		"version":     "0.1.0",
		"description": "HTTP activity integration probe.",
		"tasks":       list,
	})
	must.OKf(t, err, "marshal %s", name)
	return raw
}

// writeHTTPTaskFile writes a one-task document and returns its path.
func writeHTTPTaskFile(t *testing.T, task map[string]any) string {
	t.Helper()
	raw := httpOrkflowYAML(t, "http_probe", task)
	path := filepath.Join(t.TempDir(), "http_probe.ork.yaml")
	must.OKf(t, os.WriteFile(path, raw, 0o644), "write http_probe")
	return path
}

// runHTTPTask runs one task through `orkctl --json task run`, passing any
// extra flags (such as --secret) after the task.
func runHTTPTask(t *testing.T, x *examplesStack, task map[string]any, extra ...string) (string, string, int) {
	t.Helper()
	id, _ := task["id"].(string)
	if id == "" {
		t.Fatal("http task has no id")
	}
	path := writeHTTPTaskFile(t, task)
	args := append([]string{"--json", "--file", path, "--task", id}, extra...)
	return x.taskRun(args...)
}

// runHTTPTaskOK requires exit 0 and returns the task's values.
func runHTTPTaskOK(t *testing.T, x *examplesStack, task map[string]any, extra ...string) map[string]any {
	t.Helper()
	stdout, stderr, code := runHTTPTask(t, x, task, extra...)
	if code != exitOK {
		t.Fatalf("task run exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	return taskRunValues(t, stdout)
}

// requireTaskRunFailed requires exitRunFailed and each want substring in the
// combined output, and returns that output.
func requireTaskRunFailed(t *testing.T, stdout, stderr string, code int, wants ...string) string {
	t.Helper()
	if code != exitRunFailed {
		t.Fatalf("task run exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, exitRunFailed, stdout, stderr)
	}
	out := stdout + "\n" + stderr
	for _, want := range wants {
		if !strings.Contains(out, want) {
			t.Errorf("task run failed without %q in its output\nstdout:\n%s\nstderr:\n%s", want, stdout, stderr)
		}
	}
	return out
}

func requireHTTPStatus(t *testing.T, values map[string]any, want int) {
	t.Helper()
	if got := asJSON(t, values["status"]); got != strconv.Itoa(want) {
		t.Fatalf("values status = %s, want %d (values %v)", got, want, values)
	}
}

func httpHeaders(t *testing.T, values map[string]any) map[string]any {
	t.Helper()
	headers, ok := values["headers"].(map[string]any)
	if !ok {
		t.Fatalf("values have no headers object: %v", values)
	}
	return headers
}

func headerValueFold(headers map[string]any, name string) (string, bool) {
	for key, raw := range headers {
		if strings.EqualFold(key, name) {
			value, ok := raw.(string)
			return value, ok
		}
	}
	return "", false
}

func requireHeaderFold(t *testing.T, headers map[string]any, name, want string) {
	t.Helper()
	got, ok := headerValueFold(headers, name)
	if !ok || got != want {
		t.Fatalf("headers %v: %s = %q (present %t), want %q", headers, name, got, ok, want)
	}
}

func requireHeaderAbsentFold(t *testing.T, headers map[string]any, name string) {
	t.Helper()
	if got, ok := headerValueFold(headers, name); ok {
		t.Fatalf("headers %v: %s = %q, want absent", headers, name, got)
	}
}

func requireJSONValue(t *testing.T, values map[string]any, want string) {
	t.Helper()
	raw, ok := values["json"]
	if !ok {
		t.Fatalf("values have no json key: %v", values)
	}
	if got, wantValue := asJSON(t, raw), asJSON(t, mustJSON(t, want)); got != wantValue {
		t.Fatalf("values json = %s, want %s", got, wantValue)
	}
}

func writeSecretFile(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "secret")
	must.OKf(t, os.WriteFile(path, []byte(value), 0o600), "write secret")
	return path
}

func redirectTo(base, target string, status int) string {
	query := url.Values{}
	query.Set("url", target)
	query.Set("status_code", strconv.Itoa(status))
	return base + "/redirect-to?" + query.Encode()
}

func portOf(t *testing.T, raw string) string {
	t.Helper()
	parsed, err := url.Parse(raw)
	must.OKf(t, err, "parse %s", raw)
	if parsed.Port() == "" {
		t.Fatalf("%s has no port", raw)
	}
	return parsed.Port()
}

// httpImageLogLines keeps the image's own log lines from `orkctl task run`'s
// verbose output, which also echoes the rendered config.json (and with it the
// task's URL). The image's stdout/stderr lines are rendered after "│ ".
func httpImageLogLines(text string) string {
	var out []string
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		line = strings.TrimSpace(strings.TrimPrefix(line, "│"))
		if strings.HasPrefix(line, "http ") || strings.HasPrefix(line, "activity-http:") {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

// TestIntegration_HTTPQuery checks that the server receives exactly the
// encoded query string, in config.json key order, for GET and POST.
func TestIntegration_HTTPQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "http_query")
	base := x.services.base

	const wantGetQuery = "existing=keep&a=x%20y%2Fz%3Fq%26r%3Df%23g%25h%2B%C3%A9&b=true&list=1&list=2&n=-5&order=last&sp%20ace=v"
	before := len(x.services.Requests("/echo-headers"))
	task := probeTask(map[string]any{
		"op":  "get",
		"url": base + "/echo-headers?existing=keep",
		"query": map[string]any{
			"a":      "x y/z?q&r=f#g%h+é",
			"b":      true,
			"list":   []any{"1", "2"},
			"n":      -5,
			"order":  "last",
			"sp ace": "v",
		},
	})
	stdout, stderr, code := runHTTPTask(t, x, task)
	if code != exitOK {
		t.Fatalf("task run get exit = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	values := taskRunValues(t, stdout)
	requireHTTPStatus(t, values, 200)
	requests := x.services.Requests("/echo-headers")
	if len(requests) != before+1 {
		t.Fatalf("GET /echo-headers requests = %d, want %d", len(requests), before+1)
	}
	got := requests[len(requests)-1]
	if got.Method != http.MethodGet || got.RawQuery != wantGetQuery {
		t.Fatalf("GET /echo-headers = %s ? %q, want GET ? %q", got.Method, got.RawQuery, wantGetQuery)
	}
	logs := httpImageLogLines(stderr)
	if !strings.Contains(logs, "http GET "+base+"/…") {
		t.Fatalf("the image log does not show the origin and /…:\n%s\nfull stderr:\n%s", logs, stderr)
	}
	if strings.Contains(logs, wantGetQuery) || strings.Contains(logs, "/echo-headers") {
		t.Fatalf("the request path or encoded query reached the image log:\n%s", logs)
	}
	for _, redundant := range []string{"?…", "/echo-headers?"} {
		if strings.Contains(logs, redundant) {
			t.Fatalf("the image log kept the raw URL form %q:\n%s", redundant, logs)
		}
	}
	x.note("GET query: server RawQuery %q; logs show only the origin and /…", got.RawQuery)

	const wantPostQuery = "m_values=x&m_values=y&q=a%20b"
	before = len(x.services.Requests("/post"))
	task = probeTask(map[string]any{
		"op":  "post",
		"url": base + "/post",
		"query": map[string]any{
			"m_values": []any{"x", "y"},
			"q":        "a b",
		},
		"body": map[string]any{"status": "ok"},
	})
	values = runHTTPTaskOK(t, x, task)
	requireHTTPStatus(t, values, 200)
	if got, want := asJSON(t, values["json"]), asJSON(t, mustJSON(t, `{"json":{"status":"ok"}}`)); got != want {
		t.Fatalf("POST values json = %s, want %s", got, want)
	}
	requests = x.services.Requests("/post")
	if len(requests) != before+1 {
		t.Fatalf("POST /post requests = %d, want %d", len(requests), before+1)
	}
	got = requests[len(requests)-1]
	if got.Method != http.MethodPost || got.RawQuery != wantPostQuery {
		t.Fatalf("POST /post = %s ? %q, want POST ? %q", got.Method, got.RawQuery, wantPostQuery)
	}
	if string(got.Body) != `{"status":"ok"}` || got.ContentType != "application/json" || got.ContentTypes != 1 {
		t.Fatalf("POST /post body=%q Content-Type=%q (%d), want compact JSON once", got.Body, got.ContentType, got.ContentTypes)
	}
	x.note("POST query: server RawQuery %q; body %q with Content-Type %q", got.RawQuery, got.Body, got.ContentType)
}

// TestIntegration_HTTPURLRedaction checks that the image prints only a URL's
// origin and `/…`: a server capability in a start URL path or a same-origin
// Location path, its query and its userinfo stay out of stdout, stderr,
// values.json and task logs, while the origin remains useful and the real
// path and query reach the server. An unparseable URL prints the fixed marker.
func TestIntegration_HTTPURLRedaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "http_url_redaction")
	base := x.services.base

	const (
		startCap   = "server-minted-start-cap-4a7c"
		startQuery = "start-query-canary-91d2"
		startFrag  = "start-fragment-canary-30b8"
		startUser  = "start-user-canary-5ee1"
		startPass  = "start-pass-canary-7730"
	)
	startURL := strings.Replace(base, "http://", "http://"+startUser+":"+startPass+"@", 1) +
		"/anything/" + startCap + "?token=" + startQuery + "#" + startFrag

	before := len(x.services.Requests("/anything/"))
	stdout, stderr, code := runHTTPTask(t, x, probeTask(map[string]any{"op": "get", "url": startURL}))
	if code != exitOK {
		t.Fatalf("task run exit = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	values := taskRunValues(t, stdout)
	requireHTTPStatus(t, values, 200)
	requests := x.services.Requests("/anything/")
	if len(requests) != before+1 {
		t.Fatalf("/anything requests = %d, want %d", len(requests), before+1)
	}
	got := requests[len(requests)-1]
	if got.Method != http.MethodGet || got.Path != "/anything/"+startCap || got.RawQuery != "token="+startQuery {
		t.Fatalf("server received %s %s ? %q, want GET /anything/%s ? %q", got.Method, got.Path, got.RawQuery, startCap, "token="+startQuery)
	}
	logs := httpImageLogLines(stdout + "\n" + stderr)
	if !strings.Contains(logs, "GET "+base+"/…") {
		t.Fatalf("the image output does not show the origin and /…:\n%s", logs)
	}
	valueText := asJSON(t, values)
	for _, canary := range []string{startCap, startQuery, startFrag, startUser, startPass} {
		if strings.Contains(logs, canary) {
			t.Fatalf("the start URL's capability %q reached the image log:\n%s", canary, logs)
		}
		if strings.Contains(valueText, canary) {
			t.Fatalf("the start URL's capability %q reached values.json: %s", canary, valueText)
		}
	}
	for _, raw := range []string{"/anything/", "?…"} {
		if strings.Contains(logs, raw) {
			t.Fatalf("the start URL's raw form %q reached the image log:\n%s", raw, logs)
		}
	}
	x.note("start URL path, query, fragment and userinfo stayed out of image log/values; server saw %s ? %s", got.Path, got.RawQuery)

	redirectTask := probeTask(map[string]any{
		"op":               "get",
		"url":              base + "/capability-redirect",
		"follow_redirects": true,
		"headers":          map[string]any{"X-Loop": "1"},
	})
	before = len(x.services.Requests("/echo-headers/"))
	stdout, stderr, code = runHTTPTask(t, x, redirectTask)
	if code != exitOK {
		t.Fatalf("redirect task run exit = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	redirectValues := taskRunValues(t, stdout)
	requireHTTPStatus(t, redirectValues, 200)
	requests = x.services.Requests("/echo-headers/")
	if len(requests) != before+1 {
		t.Fatalf("/echo-headers requests = %d, want %d", len(requests), before+1)
	}
	got = requests[len(requests)-1]
	if got.Path != "/echo-headers/"+examplePathCapabilityCanary || got.RawQuery != "signature="+examplePathQueryCanary {
		t.Fatalf("redirect target received %s ? %q, want /echo-headers/%s ? signature=%s", got.Path, got.RawQuery, examplePathCapabilityCanary, examplePathQueryCanary)
	}
	logs = httpImageLogLines(stdout + "\n" + stderr)
	if !strings.Contains(logs, "GET "+base+"/…") {
		t.Fatalf("the hop output does not show the origin and /…:\n%s", logs)
	}
	valueText = asJSON(t, redirectValues)
	for _, canary := range []string{examplePathCapabilityCanary, examplePathQueryCanary} {
		if strings.Contains(logs, canary) {
			t.Fatalf("the redirect Location capability %q reached the image log:\n%s", canary, logs)
		}
		if strings.Contains(valueText, canary) {
			t.Fatalf("the redirect Location capability %q reached values.json: %s", canary, valueText)
		}
	}
	for _, raw := range []string{"/capability-redirect", "/echo-headers", "?…"} {
		if strings.Contains(logs, raw) {
			t.Fatalf("the redirect's raw path or query form %q reached the image log:\n%s", raw, logs)
		}
	}
	x.note("same-origin Location path and query stayed out of image log/values; server saw %s ? %s", got.Path, got.RawQuery)

	startTask := httpTask("start", map[string]any{"op": "get", "url": startURL})
	redirectHTTP := httpTask("redirect", map[string]any{
		"op":               "get",
		"url":              base + "/capability-redirect",
		"follow_redirects": true,
		"headers":          map[string]any{"X-Loop": "1"},
	})
	applyHTTPOrkflow(t, x, "http_url_redaction", startTask, redirectHTTP)
	run := x.runToEnd("http_url_redaction")
	requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
	requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "start", "redirect")
	for _, tc := range []struct {
		id       string
		canaries []string
		raws     []string
	}{
		{"start", []string{startCap, startQuery, startFrag, startUser, startPass}, []string{"/anything/"}},
		{"redirect", []string{examplePathCapabilityCanary, examplePathQueryCanary}, []string{"/capability-redirect", "/echo-headers"}},
	} {
		logs := x.in("run", "logs", run.GetId(), "--task", tc.id)
		if !strings.Contains(logs, "GET "+base+"/…") {
			t.Fatalf("task %s logs do not show the origin and /…:\n%s", tc.id, logs)
		}
		for _, canary := range tc.canaries {
			if strings.Contains(logs, canary) {
				t.Fatalf("task %s logs carry capability %q:\n%s", tc.id, canary, logs)
			}
			if strings.Contains(asJSON(t, taskOutput(t, run, tc.id)), canary) {
				t.Fatalf("task %s values carry capability %q", tc.id, canary)
			}
		}
		for _, raw := range tc.raws {
			if strings.Contains(logs, raw) {
				t.Fatalf("task %s logs carry raw URL form %q:\n%s", tc.id, raw, logs)
			}
		}
	}
	x.requireRunCanariesAbsent(ctx, t, run.GetId(), "server-minted Location capability", examplePathCapabilityCanary, examplePathQueryCanary)
	x.note("real run task logs and metadata carry no start path, Location path, query or userinfo capability")

	unparseableCanary := "unparseable-url-canary-7b2e"
	stdout, stderr, code = runHTTPTask(t, x, probeTask(map[string]any{"op": "get", "url": "http://[" + unparseableCanary}))
	requireTaskRunFailed(t, stdout, stderr, code, "<unparseable url>")
	logs = httpImageLogLines(stdout + "\n" + stderr)
	if !strings.Contains(logs, "<unparseable url>") {
		t.Fatalf("the image log does not print <unparseable url>:\n%s", logs)
	}
	if strings.Contains(logs, unparseableCanary) {
		t.Fatalf("an unparseable URL leaked its raw text into the image log:\n%s", logs)
	}
	x.note("unparseable URL prints <unparseable url> and not its raw text")
}

// TestIntegration_HTTPResponses covers the response-shape rows: a trailer is
// not joined to headers, a Name:value header without a space is kept, a
// header on a 103 or an earlier hop is dropped, and Set-Cookie and Set-Cookie2
// are omitted in every spelling and over HTTP/2.
func TestIntegration_HTTPResponses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "http_responses")
	base := x.services.base

	t.Run("trailer", func(t *testing.T) {
		task := probeTask(map[string]any{"op": "get", "url": base + "/trailer"})
		values := runHTTPTaskOK(t, x, task)
		requireHTTPStatus(t, values, 200)
		headers := httpHeaders(t, values)
		requireHeaderFold(t, headers, "X-Response-Header", "response-header-value")
		requireHeaderAbsentFold(t, headers, "X-Trailer")
		requireJSONValue(t, values, `{"chunked":true}`)
		x.note("trailer: headers %v keep X-Response-Header and no X-Trailer", headers)
	})

	t.Run("no space after the colon", func(t *testing.T) {
		task := probeTask(map[string]any{"op": "get", "url": base + "/no-space-header"})
		values := runHTTPTaskOK(t, x, task)
		requireHTTPStatus(t, values, 200)
		headers := httpHeaders(t, values)
		requireHeaderFold(t, headers, "X-No-Space", "value")
		requireJSONValue(t, values, `{}`)
		x.note("Name:value without a space: headers %v", headers)
	})

	t.Run("103 headers and final headers", func(t *testing.T) {
		task := probeTask(map[string]any{"op": "get", "url": base + "/early-hints"})
		values := runHTTPTaskOK(t, x, task)
		requireHTTPStatus(t, values, 200)
		headers := httpHeaders(t, values)
		requireHeaderFold(t, headers, "X-Final", "final")
		requireHeaderAbsentFold(t, headers, "X-Interim")
		requireJSONValue(t, values, `{"final":true}`)
		x.note("103 then 200: headers %v keep X-Final and drop X-Interim", headers)
	})

	t.Run("header only on a redirect hop", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			extra map[string]any
		}{
			{"follow path", nil},
			{"loop path", map[string]any{"headers": map[string]any{"X-Loop": "1"}}},
		} {
			with := map[string]any{"op": "get", "url": base + "/hop-header", "follow_redirects": true}
			for key, value := range tc.extra {
				with[key] = value
			}
			before := len(x.services.Requests("/echo-headers"))
			values := runHTTPTaskOK(t, x, probeTask(with))
			requireHTTPStatus(t, values, 200)
			headers := httpHeaders(t, values)
			requireHeaderAbsentFold(t, headers, "X-Hop-Only")
			requests := x.services.Requests("/echo-headers")
			if len(requests) != before+1 {
				t.Fatalf("%s: /echo-headers requests = %d, want %d", tc.name, len(requests), before+1)
			}
			x.note("%s: the hop's X-Hop-Only is not in the final response headers", tc.name)
		}
	})

	t.Run("Set-Cookie on HTTP/1.1", func(t *testing.T) {
		task := probeTask(map[string]any{"op": "get", "url": base + "/set-cookie"})
		values := runHTTPTaskOK(t, x, task)
		requireHTTPStatus(t, values, 200)
		headers := httpHeaders(t, values)
		requireHeaderFold(t, headers, "X-Kept", "kept")
		requireHeaderAbsentFold(t, headers, "Set-Cookie")
		requireHeaderAbsentFold(t, headers, "Set-Cookie2")
		requireJSONValue(t, values, `{"ok":true}`)
		x.note("Set-Cookie and Set-Cookie2 omitted from headers %v", headers)
	})

	t.Run("uppercase SET-COOKIE", func(t *testing.T) {
		task := probeTask(map[string]any{"op": "get", "url": base + "/set-cookie-upper"})
		values := runHTTPTaskOK(t, x, task)
		requireHTTPStatus(t, values, 200)
		headers := httpHeaders(t, values)
		requireHeaderFold(t, headers, "X-Kept", "yes")
		requireHeaderAbsentFold(t, headers, "SET-COOKIE")
		x.note("uppercase SET-COOKIE omitted from headers %v", headers)
	})

	t.Run("Set-Cookie over HTTP/2 on the TLS listener", func(t *testing.T) {
		caPath := writeSecretFile(t, x.services.caPEM)
		task := probeTask(map[string]any{
			"op":      "get",
			"url":     x.services.tlsBase + "/set-cookie",
			"ca_file": "secrets/ca",
		})
		task["secrets"] = []any{map[string]any{"name": "ca", "source": "env:EXAMPLE_CA"}}
		before := len(x.services.RequestsOn("tls"))
		beforeSet := len(x.services.Requests("/set-cookie"))
		values := runHTTPTaskOK(t, x, task, "--secret", "ca=file:"+caPath)
		requireHTTPStatus(t, values, 200)
		headers := httpHeaders(t, values)
		requireHeaderFold(t, headers, "X-Kept", "kept")
		requireHeaderAbsentFold(t, headers, "set-cookie")
		requireHeaderAbsentFold(t, headers, "set-cookie2")
		tlsRequests := x.services.RequestsOn("tls")
		if len(tlsRequests) != before+1 {
			t.Fatalf("TLS requests = %d, want %d", len(tlsRequests), before+1)
		}
		last := tlsRequests[len(tlsRequests)-1]
		if last.Proto != "HTTP/2.0" {
			t.Fatalf("TLS response arrived over %s, want HTTP/2.0: the lowercase set-cookie row needs HTTP/2", last.Proto)
		}
		if got := len(x.services.Requests("/set-cookie")); got != beforeSet+1 {
			t.Fatalf("/set-cookie requests = %d, want %d", got, beforeSet+1)
		}
		x.note("HTTP/2 (%s): lowercase %v omitted from headers %v", last.Proto, []string{"set-cookie", "set-cookie2"}, headers)
	})
}

// TestIntegration_HTTPCAFile proves ca_file replaces the trust store: the TLS
// listener's test CA succeeds with ca_file, fails without it, and fails with
// another CA.
func TestIntegration_HTTPCAFile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "http_ca_file")

	caPath := writeSecretFile(t, x.services.caPEM)
	otherCA, _ := testCertificates(t)
	otherPath := writeSecretFile(t, otherCA)
	target := x.services.tlsBase + "/echo-headers"

	taskWith := func(ca string) map[string]any {
		with := map[string]any{"op": "get", "url": target}
		if ca != "" {
			with["ca_file"] = "secrets/ca"
		}
		task := probeTask(with)
		if ca != "" {
			task["secrets"] = []any{map[string]any{"name": "ca", "source": "env:EXAMPLE_CA"}}
		}
		return task
	}

	before := len(x.services.RequestsOn("tls"))
	values := runHTTPTaskOK(t, x, taskWith("secrets/ca"), "--secret", "ca=file:"+caPath)
	requireHTTPStatus(t, values, 200)
	if got := len(x.services.RequestsOn("tls")); got != before+1 {
		t.Fatalf("TLS requests after ca_file success = %d, want %d", got, before+1)
	}
	x.note("ca_file with the test CA: status 200")

	before = len(x.services.RequestsOn("tls"))
	stdout, stderr, code := runHTTPTask(t, x, taskWith(""))
	requireTaskRunFailed(t, stdout, stderr, code, "transport failure: curl exited 60")
	if got := len(x.services.RequestsOn("tls")); got != before {
		t.Fatalf("a task without ca_file reached the TLS listener (%d new requests)", got-before)
	}
	x.note("no ca_file: curl exit 60, certificate verify failed, no request")

	before = len(x.services.RequestsOn("tls"))
	stdout, stderr, code = runHTTPTask(t, x, taskWith("secrets/ca"), "--secret", "ca=file:"+otherPath)
	requireTaskRunFailed(t, stdout, stderr, code, "transport failure: curl exited 60")
	if got := len(x.services.RequestsOn("tls")); got != before {
		t.Fatalf("a task with another CA reached the TLS listener (%d new requests)", got-before)
	}
	x.note("another CA: curl exit 60, certificate verify failed, no request")
}

// ---------------------------------------------------------------------------
// helpers shared by the real-run HTTP scenarios

func applyHTTPOrkflow(t *testing.T, x *examplesStack, name string, tasks ...map[string]any) {
	t.Helper()
	x.apply(x.variantFile(name+".ork.yaml", httpOrkflowYAML(t, name, tasks...)))
}

func awaitRunEventText(ctx context.Context, t *testing.T, replica *engineReplica, namespace, runID string) string {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		stream, err := replica.runs.StreamEvents(ctx, connect.NewRequest(
			&orkstackv1.StreamEventsRequest{RunId: runID, Namespace: namespace}))
		if err != nil {
			lastErr = fmt.Errorf("open the stream: %w", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		text, err := readArchivedEventText(stream)
		if err == nil {
			return text
		}
		var terminal *archivedEventStreamError
		if errors.As(err, &terminal) {
			t.Fatalf("read archived event stream: %v", err)
		}
		lastErr = err
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("run %s never produced a complete event stream to scan (last: %v)", runID, lastErr)
	return ""
}

// runMetadataObjects reads every object under metadata/ that belongs to one
// run straight from the bucket, keyed by object key.
func (x *examplesStack) runMetadataObjects(ctx context.Context, t *testing.T, runID string) map[string][]byte {
	t.Helper()
	client := auditRawS3Client(t, x.artifactCfg)
	out := map[string][]byte{}
	for _, prefix := range []string{
		"metadata/runs/" + runID,
		"metadata/snapshots/" + x.ns + "/" + runID + "/",
		"metadata/logs/" + runID + "/",
		"metadata/attempts/" + runID + "/",
		"metadata/commits/" + x.ns + "/" + runID + "/",
		"metadata/index/run-objects/" + runID,
	} {
		pager := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
			Bucket: aws.String(x.artifactCfg.S3Bucket), Prefix: aws.String(prefix),
		})
		for pager.HasMorePages() {
			page, err := pager.NextPage(ctx)
			must.OKf(t, err, "list %s", prefix)
			for _, object := range page.Contents {
				got, err := client.GetObject(ctx, &s3.GetObjectInput{
					Bucket: aws.String(x.artifactCfg.S3Bucket), Key: object.Key,
				})
				must.OKf(t, err, "get %s", aws.ToString(object.Key))
				body, err := io.ReadAll(got.Body)
				_ = got.Body.Close()
				must.OKf(t, err, "read %s", aws.ToString(object.Key))
				out[aws.ToString(object.Key)] = body
			}
		}
	}
	return out
}

// requireRunCanariesAbsent waits for the run's archive body and an attempt
// record, then requires every canary absent from every metadata object of the
// run. The archive body must carry the run id, so an empty read cannot pass.
func (x *examplesStack) requireRunCanariesAbsent(ctx context.Context, t *testing.T, runID, label string, canaries ...string) {
	t.Helper()
	var objects map[string][]byte
	deadline := time.Now().Add(2 * time.Minute)
	for {
		objects = x.runMetadataObjects(ctx, t, runID)
		var archived, attempt bool
		for key := range objects {
			archived = archived || strings.HasPrefix(key, "metadata/runs/")
			attempt = attempt || strings.HasPrefix(key, "metadata/attempts/")
		}
		if archived && attempt {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s: archive body present=%t, attempt record present=%t after 2m", runID, archived, attempt)
		}
		time.Sleep(500 * time.Millisecond)
	}
	archiveBody := ""
	var keys []string
	for key, body := range objects {
		keys = append(keys, key)
		if strings.HasPrefix(key, "metadata/runs/") {
			archiveBody = string(body)
		}
		if bytes.Contains(body, []byte(runID)) {
			// the run id is in the archive; the canary check follows.
		}
		for _, canary := range canaries {
			if bytes.Contains(body, []byte(canary)) {
				t.Fatalf("object %s carries %s's canary %q", key, label, canary)
			}
		}
	}
	if !strings.Contains(archiveBody, runID) {
		t.Fatalf("run %s archive body does not carry its own run id; the scan read nothing", runID)
	}
	x.note("scanned %d metadata objects of run %s for %s: 0 matches\n  %s",
		len(objects), runID, label, strings.Join(keys, "\n  "))
}

// TestIntegration_HTTPRedirects covers the hop loop's method, origin,
// credential and logging rules through `orkctl task run`.
func TestIntegration_HTTPRedirects(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "http_redirects")
	base := x.services.base
	otherBase := x.services.otherBase
	mainPort := portOf(t, base)
	secretPath := writeSecretFile(t, exampleResponseToken)

	// Same-origin chain keeps the bearer token, through the hop loop.
	t.Run("same-origin chain keeps bearer", func(t *testing.T) {
		before := len(x.services.Requests("/bearer"))
		task := probeTask(map[string]any{
			"op":                  "get",
			"url":                 redirectTo(base, "/bearer", http.StatusTemporaryRedirect),
			"follow_redirects":    true,
			"bearer_token_secret": "api_token",
		})
		task["secrets"] = []any{map[string]any{"name": "api_token", "source": "env:EXAMPLE_TOKEN"}}
		stdout, stderr, code := runHTTPTask(t, x, task, "--secret", "api_token=file:"+secretPath)
		if code != exitOK {
			t.Fatalf("task run exit = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		values := taskRunValues(t, stdout)
		requireHTTPStatus(t, values, 200)
		requests := x.services.Requests("/bearer")
		if len(requests) != before+1 {
			t.Fatalf("/bearer requests = %d, want %d", len(requests), before+1)
		}
		last := requests[len(requests)-1]
		if got, want := last.Headers.Get("Authorization"), "Bearer "+exampleResponseToken; got != want {
			t.Fatalf("/bearer Authorization = %q, want %q", got, want)
		}
		if !strings.Contains(stderr, "http hop 1") || !strings.Contains(stderr, "http hop 2") {
			t.Fatalf("a bearer redirect did not take the hop loop:\n%s", stderr)
		}
		x.note("same-origin 307 kept Authorization: Bearer <secret> across the hop loop")
	})

	// Same-origin chain keeps a plain header and a secret header.
	t.Run("same-origin chain keeps secret header", func(t *testing.T) {
		secretKeyPath := writeSecretFile(t, exampleHTTPKeyValue)
		before := len(x.services.Requests("/ok"))
		task := probeTask(map[string]any{
			"op":               "get",
			"url":              redirectTo(base, "/ok", http.StatusTemporaryRedirect),
			"follow_redirects": true,
			"headers":          map[string]any{"X-Plain": "plain-value"},
			"secret_headers":   map[string]any{"X-Api-Key": "api_key"},
		})
		task["secrets"] = []any{map[string]any{"name": "api_key", "source": "env:EXAMPLE_TOKEN"}}
		stdout, stderr, code := runHTTPTask(t, x, task, "--secret", "api_key=file:"+secretKeyPath)
		if code != exitOK {
			t.Fatalf("task run exit = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		requireHTTPStatus(t, taskRunValues(t, stdout), 200)
		requests := x.services.Requests("/ok")
		if len(requests) != before+1 {
			t.Fatalf("/ok requests = %d, want %d", len(requests), before+1)
		}
		last := requests[len(requests)-1]
		if got := last.Headers.Get("X-Plain"); got != "plain-value" {
			t.Fatalf("/ok X-Plain = %q, want plain-value", got)
		}
		if got := last.Headers.Get("X-Api-Key"); got != exampleHTTPKeyValue {
			t.Fatalf("/ok X-Api-Key = %q, want the secret value", got)
		}
		x.note("same-origin 307 kept X-Plain and X-Api-Key across the hop loop")
	})

	t.Run("curl follow path follows a chain", func(t *testing.T) {
		before := len(x.services.Requests("/chain/"))
		values := runHTTPTaskOK(t, x, probeTask(map[string]any{
			"op":               "get",
			"url":              base + "/chain/2",
			"follow_redirects": true,
		}))
		requireHTTPStatus(t, values, 200)
		requireJSONValue(t, values, `{"done":true}`)
		requests := x.services.Requests("/chain/")
		if len(requests)-before != 3 {
			t.Fatalf("/chain requests = %d, want 3", len(requests)-before)
		}
		for _, request := range requests[before:] {
			if request.Method != http.MethodGet {
				t.Fatalf("chain request %s = %s, want GET", request.Path, request.Method)
			}
		}
		x.note("follow path: 2 redirects followed, 3 GET requests")
	})

	// Cross-origin with credentials fails and the other origin sees nothing.
	t.Run("cross-origin with credentials", func(t *testing.T) {
		otherBefore := len(x.services.RequestsOn("other"))
		task := probeTask(map[string]any{
			"op":                  "get",
			"url":                 redirectTo(base, otherBase+"/echo-headers", http.StatusTemporaryRedirect),
			"follow_redirects":    true,
			"bearer_token_secret": "api_token",
		})
		task["secrets"] = []any{map[string]any{"name": "api_token", "source": "env:EXAMPLE_TOKEN"}}
		stdout, stderr, code := runHTTPTask(t, x, task, "--secret", "api_token=file:"+secretPath)
		requireTaskRunFailed(t, stdout, stderr, code,
			"redirect to another origin is refused: "+otherBase)
		if got := len(x.services.RequestsOn("other")); got != otherBefore {
			t.Fatalf("the other origin received %d request(s) after a refused hop", got-otherBefore)
		}
		x.note("cross-origin bearer redirect refused; other origin received no request")
	})

	t.Run("cross-origin plain X-Api-Key 302", func(t *testing.T) {
		otherBefore := len(x.services.RequestsOn("other"))
		task := probeTask(map[string]any{
			"op":               "get",
			"url":              redirectTo(base, otherBase+"/echo-headers", http.StatusFound),
			"follow_redirects": true,
			"headers":          map[string]any{"X-Api-Key": "plain-key"},
		})
		stdout, stderr, code := runHTTPTask(t, x, task)
		requireTaskRunFailed(t, stdout, stderr, code,
			"redirect to another origin is refused: "+otherBase)
		if got := len(x.services.RequestsOn("other")); got != otherBefore {
			t.Fatalf("the other origin received %d request(s) after a refused 302", got-otherBefore)
		}
		x.note("cross-origin plain X-Api-Key 302 refused; other origin received no request")
	})

	// The hostile Location table.
	t.Run("hostile Locations", func(t *testing.T) {
		cases := []struct {
			name        string
			location    string
			follow      bool
			noBasicAuth bool
		}{
			{"case", "http://HOST.DOCKER.INTERNAL:" + mainPort + "/echo-headers", true, false},
			{"trailing dot", "http://host.docker.internal.:" + mainPort + "/echo-headers", false, false},
			{"explicit port 443", "http://HOST.DOCKER.INTERNAL:443/echo-headers", false, false},
			{"backslash userinfo", "http://evil.example\\@127.0.0.1:" + mainPort + "/echo-headers", false, false},
			{"percent-encoded host", "http://evil%2eexample:" + mainPort + "/echo-headers", false, false},
			{"IDN host", "http://bücher.example:" + mainPort + "/echo-headers", false, false},
			{"IPv6 without zone", "http://[::1]:" + mainPort + "/echo-headers", false, false},
			{"IPv6 with zone", "http://[fe80::1%25eth0]:" + mainPort + "/echo-headers", false, false},
			{"userinfo", "http://user:pass@host.docker.internal:" + mainPort + "/echo-headers", true, true},
			{"scheme-relative //other", "//localhost:" + mainPort + "/echo-headers", false, false},
			{"scheme change", "https://host.docker.internal:" + mainPort + "/echo-headers", false, false},
		}
		for _, tc := range cases {
			before := len(x.services.Requests("/echo-headers"))
			otherBefore := len(x.services.RequestsOn("other"))
			task := probeTask(map[string]any{
				"op":               "get",
				"url":              redirectTo(base, tc.location, http.StatusTemporaryRedirect),
				"follow_redirects": true,
				"headers":          map[string]any{"X-Loop": "1"},
			})
			stdout, stderr, code := runHTTPTask(t, x, task)
			if tc.follow {
				if code != exitOK {
					t.Fatalf("%s (%s): task run exit = %d, want 0\nstdout:\n%s\nstderr:\n%s",
						tc.name, tc.location, code, stdout, stderr)
				}
				requireHTTPStatus(t, taskRunValues(t, stdout), 200)
				requests := x.services.Requests("/echo-headers")
				if len(requests) != before+1 {
					t.Fatalf("%s (%s): /echo-headers requests = %d, want %d",
						tc.name, tc.location, len(requests), before+1)
				}
				last := requests[len(requests)-1]
				if tc.noBasicAuth {
					if got := last.Headers.Get("Authorization"); got != "" {
						t.Fatalf("%s (%s): target received Authorization %q; the Location's userinfo must not become Basic auth",
							tc.name, tc.location, got)
					}
				}
				x.note("%s Location %q followed as the same origin", tc.name, tc.location)
			} else {
				out := requireTaskRunFailed(t, stdout, stderr, code)
				if !strings.Contains(out, "activity-http: ") {
					t.Fatalf("%s (%s): failed without the image's message:\n%s", tc.name, tc.location, out)
				}
				refusal := false
				for _, word := range []string{
					"redirect to another origin is refused",
					"redirect target from hop",
					"origin of hop",
					"reading redirect origin failed",
					"reading hop origin failed",
					"without a usable Location",
					"could not be parsed",
				} {
					if strings.Contains(out, word) {
						refusal = true
						break
					}
				}
				if !refusal {
					t.Fatalf("%s (%s): failed for another reason than an origin/parse refusal:\n%s",
						tc.name, tc.location, out)
				}
				if got := len(x.services.Requests("/echo-headers")); got != before {
					t.Fatalf("%s (%s): /echo-headers requests = %d, want %d (refused before the next hop)",
						tc.name, tc.location, got, before)
				}
			}
			if got := len(x.services.RequestsOn("other")); got != otherBefore {
				t.Fatalf("%s (%s): other origin received %d request(s)", tc.name, tc.location, got-otherBefore)
			}
		}
	})

	// https -> http refused in the loop.
	t.Run("https to http refused", func(t *testing.T) {
		caPath := writeSecretFile(t, x.services.caPEM)
		before := len(x.services.Requests("/echo-headers"))
		task := probeTask(map[string]any{
			"op":               "get",
			"url":              redirectTo(x.services.tlsBase, base+"/echo-headers", http.StatusTemporaryRedirect),
			"follow_redirects": true,
			"headers":          map[string]any{"X-Loop": "1"},
			"ca_file":          "secrets/ca",
		})
		task["secrets"] = []any{map[string]any{"name": "ca", "source": "env:EXAMPLE_CA"}}
		stdout, stderr, code := runHTTPTask(t, x, task, "--secret", "ca=file:"+caPath)
		requireTaskRunFailed(t, stdout, stderr, code,
			"redirect to another origin is refused: "+base)
		if got := len(x.services.Requests("/echo-headers")); got != before {
			t.Fatalf("https->http redirect reached the plain listener (%d new requests)", got-before)
		}
		x.note("https -> http redirect refused; plain origin received no request")
	})

	t.Run("ftp Location refused on the follow path", func(t *testing.T) {
		task := probeTask(map[string]any{
			"op":               "get",
			"url":              redirectTo(base, "ftp://example.test/resource", http.StatusFound),
			"follow_redirects": true,
		})
		stdout, stderr, code := runHTTPTask(t, x, task)
		requireTaskRunFailed(t, stdout, stderr, code, "transport failure: curl exited")
		x.note("ftp Location refused by curl on the follow path")
	})

	t.Run("absolute Location with a space is encoded on both paths", func(t *testing.T) {
		target := base + "/echo-headers/a b"
		for _, tc := range []struct {
			name  string
			extra map[string]any
		}{
			{"follow path", nil},
			{"loop path", map[string]any{"headers": map[string]any{"X-Loop": "1"}}},
		} {
			with := map[string]any{
				"op":               "get",
				"url":              redirectTo(base, target, http.StatusTemporaryRedirect),
				"follow_redirects": true,
			}
			for key, value := range tc.extra {
				with[key] = value
			}
			before := len(x.services.Requests("/echo-headers"))
			values := runHTTPTaskOK(t, x, probeTask(with))
			requireHTTPStatus(t, values, 200)
			requests := x.services.Requests("/echo-headers")
			if len(requests) != before+1 {
				t.Fatalf("%s: /echo-headers requests = %d, want %d", tc.name, len(requests), before+1)
			}
			last := requests[len(requests)-1]
			if want := "/echo-headers/a%20b"; last.RequestURI != want {
				t.Fatalf("%s: target RequestURI = %q, want %q (space encoded)", tc.name, last.RequestURI, want)
			}
			x.note("%s: absolute Location with a space requested %s", tc.name, last.RequestURI)
		}
	})

	t.Run("connection closing on hop 2 is a transport failure", func(t *testing.T) {
		task := probeTask(map[string]any{
			"op":               "get",
			"url":              redirectTo(base, "/close", http.StatusTemporaryRedirect),
			"follow_redirects": true,
			"headers":          map[string]any{"X-Loop": "1"},
		})
		stdout, stderr, code := runHTTPTask(t, x, task)
		requireTaskRunFailed(t, stdout, stderr, code, "transport failure: curl exited", "at hop 2")
		x.note("a connection closed before its response on hop 2 failed as a transport failure at hop 2")
	})

	t.Run("304 without Location is a response", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			extra map[string]any
		}{
			{"follow path", nil},
			{"loop path", map[string]any{"headers": map[string]any{"X-Loop": "1"}}},
		} {
			with := map[string]any{"op": "get", "url": base + "/status/304", "follow_redirects": true}
			for key, value := range tc.extra {
				with[key] = value
			}
			values := runHTTPTaskOK(t, x, probeTask(with))
			requireHTTPStatus(t, values, 304)
		}
		x.note("304 with no Location returned status 304 on both paths")
	})

	t.Run("11 hops fails", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			extra map[string]any
		}{
			{"follow path", nil},
			{"loop path", map[string]any{"headers": map[string]any{"X-Loop": "1"}}},
		} {
			with := map[string]any{"op": "get", "url": base + "/chain/11", "follow_redirects": true}
			for key, value := range tc.extra {
				with[key] = value
			}
			stdout, stderr, code := runHTTPTask(t, x, probeTask(with))
			requireTaskRunFailed(t, stdout, stderr, code,
				"too many redirects: hop 11 (limit is 10 hops) at")
			x.note("%s: 11-hop chain refused with the hop-11 message", tc.name)
		}
		// 10 redirects (11 requests) succeed on both paths.
		for _, tc := range []struct {
			name  string
			extra map[string]any
		}{
			{"follow path", nil},
			{"loop path", map[string]any{"headers": map[string]any{"X-Loop": "1"}}},
		} {
			with := map[string]any{"op": "get", "url": base + "/chain/10", "follow_redirects": true}
			for key, value := range tc.extra {
				with[key] = value
			}
			values := runHTTPTaskOK(t, x, probeTask(with))
			requireHTTPStatus(t, values, 200)
			requireJSONValue(t, values, `{"done":true}`)
		}
		x.note("10-hop chains succeeded on both paths")
	})

	t.Run("redirect without Location", func(t *testing.T) {
		for _, status := range []int{301, 302, 303, 307, 308} {
			task := probeTask(map[string]any{
				"op":               "get",
				"url":              base + "/status/" + strconv.Itoa(status),
				"follow_redirects": true,
			})
			stdout, stderr, code := runHTTPTask(t, x, task)
			requireTaskRunFailed(t, stdout, stderr, code,
				fmt.Sprintf("redirect %d without a usable Location", status))
		}
		x.note("301, 302, 303, 307 and 308 without a Location refused")
	})

	t.Run("signed redirect query is in no log", func(t *testing.T) {
		before := len(x.services.Requests("/echo-headers"))
		task := probeTask(map[string]any{
			"op":               "get",
			"url":              base + "/signed-redirect",
			"follow_redirects": true,
			"headers":          map[string]any{"X-Loop": "1"},
		})
		stdout, stderr, code := runHTTPTask(t, x, task)
		if code != exitOK {
			t.Fatalf("task run exit = %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		requireHTTPStatus(t, taskRunValues(t, stdout), 200)
		requests := x.services.Requests("/echo-headers")
		if len(requests) != before+1 {
			t.Fatalf("/echo-headers requests = %d, want %d", len(requests), before+1)
		}
		last := requests[len(requests)-1]
		if want := "signature=" + exampleSignedQueryCanary; last.RawQuery != want {
			t.Fatalf("signed redirect target RawQuery = %q, want %q", last.RawQuery, want)
		}
		logs := httpImageLogLines(stdout + "\n" + stderr)
		if !strings.Contains(logs, base+"/…") {
			t.Fatalf("the signed redirect hop log does not show the origin and /…:\n%s", logs)
		}
		if strings.Contains(logs, exampleSignedQueryCanary) || strings.Contains(logs, "signature=") {
			t.Fatalf("the signed redirect's query reached the hop log:\n%s", logs)
		}
		for _, redundant := range []string{"/signed-redirect", "/echo-headers", "?…"} {
			if strings.Contains(logs, redundant) {
				t.Fatalf("the signed redirect's raw path or query form %q reached the hop log:\n%s", redundant, logs)
			}
		}
		if strings.Contains(stdout+stderr, exampleSignedQueryCanary) || strings.Contains(stdout+stderr, "signature=") {
			t.Fatalf("the signed redirect's query reached the task run output:\n%s", stdout+"\n"+stderr)
		}
		x.note("signed redirect query stayed out of the hop logs; server saw %q", last.RawQuery)
	})

	t.Run("method table", func(t *testing.T) {
		type variant struct {
			name    string
			op      string
			body    map[string]any
			headers map[string]any
		}
		variants := []variant{
			{"get follow", "get", nil, nil},
			{"get loop", "get", nil, map[string]any{"X-Path": "loop"}},
			{"head follow", "head", nil, nil},
			{"head loop", "head", nil, map[string]any{"X-Path": "loop"}},
			{"post", "post", nil, nil},
			{"post body", "post", map[string]any{"ping": "pong"}, nil},
			{"put", "put", map[string]any{"ping": "pong"}, nil},
			{"patch", "patch", map[string]any{"ping": "pong"}, nil},
			{"delete", "delete", map[string]any{"ping": "pong"}, nil},
		}
		codes := []int{301, 302, 303, 307, 308, 300, 305}
		for _, variant := range variants {
			for _, code := range codes {
				name := fmt.Sprintf("%s against %d", variant.name, code)
				method := strings.ToUpper(variant.op)
				with := map[string]any{
					"op":               variant.op,
					"url":              redirectTo(base, base+"/echo-headers", code),
					"follow_redirects": true,
				}
				if variant.body != nil {
					with["body"] = variant.body
				}
				if variant.headers != nil {
					with["headers"] = variant.headers
				}
				before := len(x.services.Requests("/echo-headers"))
				stdout, stderr, runCode := runHTTPTask(t, x, probeTask(with))
				targetRequests := x.services.Requests("/echo-headers")[before:]
				fails := (code == 301 || code == 302) && method != "GET" && method != "HEAD"
				if fails {
					requireTaskRunFailed(t, stdout, stderr, runCode,
						"a 301/302 on "+method+" is not followed")
					if len(targetRequests) != 0 {
						t.Fatalf("%s: target received %d request(s) after a refused 301/302", name, len(targetRequests))
					}
					continue
				}
				if runCode != exitOK {
					t.Fatalf("%s: task run exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", name, runCode, stdout, stderr)
				}
				requireHTTPStatus(t, taskRunValues(t, stdout), 200)
				if len(targetRequests) != 1 {
					t.Fatalf("%s: target received %d requests, want 1", name, len(targetRequests))
				}
				got := targetRequests[0]
				wantMethod := method
				wantBody := ""
				if variant.body != nil {
					wantBody = `{"ping":"pong"}`
				}
				if code == 303 {
					if method != "HEAD" {
						wantMethod = "GET"
					}
					wantBody = ""
				}
				if got.Method != wantMethod {
					t.Fatalf("%s: target method = %s, want %s", name, got.Method, wantMethod)
				}
				if string(got.Body) != wantBody {
					t.Fatalf("%s: target body = %q, want %q", name, got.Body, wantBody)
				}
				if code == 303 && (got.ContentType != "" || got.ContentTypes != 0) {
					t.Fatalf("%s: target Content-Type = %q (%d headers), want none after 303", name, got.ContentType, got.ContentTypes)
				}
				if variant.headers != nil {
					if header := got.Headers.Get("X-Path"); header != "loop" {
						t.Fatalf("%s: target X-Path = %q, want loop (same-origin loop header)", name, header)
					}
				}
			}
		}
		x.note("method table: %d variants x %d redirect codes recorded every hop's method and body", len(variants), len(codes))
	})

	t.Run("deadline budget spans hops", func(t *testing.T) {
		query := url.Values{}
		query.Set("ms", "2000")
		query.Set("to", "/slow?ms=4000")
		beforeDelay := len(x.services.Requests("/delay-redirect"))
		beforeSlow := len(x.services.Requests("/slow"))
		task := probeTask(map[string]any{
			"op":               "get",
			"url":              base + "/delay-redirect?" + query.Encode(),
			"follow_redirects": true,
			"headers":          map[string]any{"X-Loop": "1"},
			"timeout_seconds":  5,
		})
		stdout, stderr, code := runHTTPTask(t, x, task)
		requireTaskRunFailed(t, stdout, stderr, code,
			"transport failure: curl exited 28 at hop 2 GET "+base+"/…")
		if strings.Contains(httpImageLogLines(stdout+"\n"+stderr), "/slow") {
			t.Fatalf("the deadline failure printed the hop's path:\nstdout:\n%s\nstderr:\n%s", stdout, stderr)
		}
		if got := len(x.services.Requests("/delay-redirect")); got != beforeDelay+1 {
			t.Fatalf("/delay-redirect requests = %d, want %d", got, beforeDelay+1)
		}
		if got := len(x.services.Requests("/slow")); got != beforeSlow+1 {
			t.Fatalf("/slow requests = %d, want %d", got, beforeSlow+1)
		}
		x.note("one 5s budget: hop 1 took ~2s, hop 2 got the remaining ~3s as --max-time and curl exited 28 at hop 2")
	})
}

// TestIntegration_HTTPFailOnStatus runs real tasks: a 503 then 200 under
// retry: ends SUCCEEDED with two attempts and the exact rejection line in the
// first attempt's log; expect_status [404] passes.
func TestIntegration_HTTPFailOnStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "http_fail_on_status")
	base := x.services.base
	x.services.SetNotReady(1)

	flaky := httpTask("flaky", map[string]any{
		"op":            "get",
		"url":           base + "/status/503,200",
		"fail_on_error": true,
	})
	flaky["retry"] = map[string]any{
		"maximum_attempts":         2,
		"initial_interval_seconds": 1,
		"maximum_interval_seconds": 1,
	}
	expected := httpTask("expected", map[string]any{
		"op":            "get",
		"url":           base + "/status/404",
		"expect_status": []any{404},
	})
	applyHTTPOrkflow(t, x, "http_fail_on_status", flaky, expected)

	run := x.runToEnd("http_fail_on_status")
	requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
	requireStatuses(t, run, orkstackv1.Status_STATUS_SUCCEEDED, "flaky", "expected")
	requireHTTPStatus(t, taskOutput(t, run, "expected"), 404)

	var attempts orkstackv1.ListTaskAttemptsResponse
	must.OKf(t, api.UnmarshalJSON([]byte(x.in("--json", "run", "attempts", run.GetId(), "--task", "flaky")), &attempts), "decode flaky attempts")
	got := attempts.GetAttempts()
	if len(got) != 2 {
		t.Fatalf("flaky made %d attempts, want 2", len(got))
	}
	if got[0].GetOutcome() != orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_FAILED ||
		got[1].GetOutcome() != orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCEEDED {
		t.Fatalf("flaky attempt outcomes = [%s, %s], want [FAILED, SUCCEEDED]",
			got[0].GetOutcome(), got[1].GetOutcome())
	}
	wantLine := "activity-http: status=503 expected=2xx method=GET url=" + base + "/…"
	firstLog := x.in("run", "logs", run.GetId(), "--task", "flaky", "--attempt", "1")
	var stderrLines []string
	for _, line := range strings.Split(firstLog, "\n") {
		if strings.HasPrefix(line, "[stderr] ") {
			stderrLines = append(stderrLines, line)
		}
	}
	if len(stderrLines) != 1 || stderrLines[0] != "[stderr] "+wantLine {
		t.Fatalf("flaky attempt 1's stderr lines = %q, want exactly %q\n%s", stderrLines, wantLine, firstLog)
	}
	if strings.Contains(firstLog, "/status/503,200") {
		t.Fatalf("flaky attempt 1's log carries the request path:\n%s", firstLog)
	}
	x.note("503 then 200 under retry: flaky = FAILED, SUCCEEDED; attempt 1 log: %s", wantLine)
	x.note("expect_status [404] passed; expected.status = 404")
}

// TestIntegration_HTTPSecretHeaders runs real tasks: the server receives both
// secret headers, and the canaries are absent from attempts, task logs, the
// event stream, the archive and the Temporal history. With capture_body_as, a
// server-minted token is in the artifacts and absent from values, logs,
// events and archive.
func TestIntegration_HTTPSecretHeaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	x := newExamplesStack(ctx, t, examplesOptions{})
	defer x.finish(t, "http_secret_headers")
	base := x.services.base

	headersTask := httpTask("headers", map[string]any{
		"op":                  "get",
		"url":                 base + "/ok",
		"bearer_token_secret": "api_token",
		"secret_headers":      map[string]any{"X-Api-Key": "api_key"},
	})
	headersTask["secrets"] = []any{
		map[string]any{"name": "api_token", "source": "env:EXAMPLE_SECRET"},
		map[string]any{"name": "api_key", "source": "env:EXAMPLE_HTTP_KEY"},
	}
	applyHTTPOrkflow(t, x, "http_secret_headers", headersTask)

	before := len(x.services.Requests("/ok"))
	run := x.runToEnd("http_secret_headers")
	requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
	requireTaskStatus(t, run, "headers", orkstackv1.Status_STATUS_SUCCEEDED)
	requests := x.services.Requests("/ok")
	if len(requests) != before+1 {
		t.Fatalf("/ok requests = %d, want %d", len(requests), before+1)
	}
	last := requests[len(requests)-1]
	if got, want := last.Headers.Get("Authorization"), "Bearer "+exampleSecretValue; got != want {
		t.Fatalf("/ok Authorization = %q, want %q", got, want)
	}
	if got := last.Headers.Get("X-Api-Key"); got != exampleHTTPKeyValue {
		t.Fatalf("/ok X-Api-Key = %q, want the EXAMPLE_HTTP_KEY value", got)
	}
	canaries := []string{exampleSecretValue, exampleHTTPKeyValue}

	attemptsJSON := x.in("--json", "run", "attempts", run.GetId(), "--task", "headers")
	logs := x.in("run", "logs", run.GetId(), "--task", "headers")
	eventText := awaitRunEventText(ctx, t, x.replicas[0], x.ns, run.GetId())
	history, _ := historyText(ctx, t, x.temporal, run.GetId())
	outputs := asJSON(t, taskOutput(t, run, "headers"))
	if !strings.Contains(attemptsJSON, "headers") || !strings.Contains(eventText, "headers") ||
		!strings.Contains(history, "http_secret_headers") {
		t.Fatal("a scan lacks its control (task id or orkflow name): it is reading nothing")
	}
	for _, tc := range []struct{ label, text string }{
		{"attempts", attemptsJSON}, {"task logs", logs}, {"run events", eventText},
		{"Temporal history", history}, {"values", outputs},
	} {
		for _, canary := range canaries {
			if strings.Contains(tc.text, canary) {
				t.Fatalf("%s carry a secret canary %q", tc.label, canary)
			}
		}
	}
	x.requireRunCanariesAbsent(ctx, t, run.GetId(), "HTTP secret headers", canaries...)
	x.note("the server received Authorization: Bearer <api_token> and X-Api-Key: <api_key>; both canaries are absent from attempts, logs, events, history, values and the archive")

	// capture_body_as: a server-minted token in both body and header stays
	// in the artifacts and out of values, logs, events and the archive.
	tokenTask := httpTask("token", map[string]any{
		"op":              "get",
		"url":             base + "/token",
		"capture_body_as": "token",
	})
	applyHTTPOrkflow(t, x, "http_capture_token", tokenTask)
	run = x.runToEnd("http_capture_token")
	requireRunStatus(t, run, orkstackv1.Status_STATUS_SUCCEEDED)
	requireTaskStatus(t, run, "token", orkstackv1.Status_STATUS_SUCCEEDED)

	body := x.download(run.GetId(), "token", "token", -1)
	if want := `{"access_token":"` + exampleResponseToken + `"}`; string(body) != want {
		t.Fatalf("token artifact = %q, want %q", body, want)
	}
	headerBody := x.download(run.GetId(), "token", "token.headers", -1)
	if !strings.Contains(string(headerBody), "X-Auth-Token: "+exampleResponseToken) {
		t.Fatalf("token.headers artifact does not carry X-Auth-Token:\n%s", headerBody)
	}
	values := taskOutput(t, run, "token")
	if got := asJSON(t, values["status"]); got != "200" {
		t.Fatalf("token values status = %s, want 200", got)
	}
	for _, key := range []string{"headers", "json"} {
		if _, present := values[key]; present {
			t.Fatalf("capture_body_as kept %q in values: %v", key, values)
		}
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	if len(keys) != 3 || values["duration_ms"] == nil || values["size_bytes"] == nil {
		t.Fatalf("capture_body_as values keys = %v, want status, duration_ms and size_bytes", keys)
	}
	valueText := asJSON(t, values)
	tokenAttempts := x.in("--json", "run", "attempts", run.GetId(), "--task", "token")
	tokenLogs := x.in("run", "logs", run.GetId(), "--task", "token")
	tokenEvents := awaitRunEventText(ctx, t, x.replicas[0], x.ns, run.GetId())
	tokenHistory, _ := historyText(ctx, t, x.temporal, run.GetId())
	if !strings.Contains(tokenAttempts, "token") || !strings.Contains(tokenEvents, "token") ||
		!strings.Contains(tokenHistory, "http_capture_token") {
		t.Fatal("a capture scan lacks its control; it is reading nothing")
	}
	for _, tc := range []struct{ label, text string }{
		{"values", valueText}, {"attempts", tokenAttempts}, {"task logs", tokenLogs},
		{"run events", tokenEvents}, {"Temporal history", tokenHistory},
	} {
		if strings.Contains(tc.text, exampleResponseToken) {
			t.Fatalf("%s carry the token canary", tc.label)
		}
	}
	x.requireRunCanariesAbsent(ctx, t, run.GetId(), "capture_body_as token", exampleResponseToken)
	x.note("capture_body_as: body and token.headers hold the server-minted token; values keep only status, duration_ms and size_bytes and no scan or archive carries it")
}

// TestIntegration_HTTPImageActivityTestRefusesToDriveIt records what
// `orkctl activity test` does with the http image: the image has its own
// config contract (`with: url`), so the suite refuses it as "cannot be
// driven" rather than reporting false contract failures. The fixture that
// speaks its contract is test/fixtures/first_party_contract.sh.
func TestIntegration_HTTPImageActivityTestRefusesToDriveIt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	requireLabelledImages(t)
	if out, err := exec.CommandContext(ctx, localContainerCLI(), "info").CombinedOutput(); err != nil {
		infraAbsent(t, "no container runtime (%v): %s", err, out)
	}
	reference := localcatalog.Reference("http")
	stdout, stderr, code := runBinaryWithEnv(ctx, t, testbin.Path(t, "./cmd/orkctl"), repoRoot(t),
		[]string{orker.WorkRootVar + "=" + bindableOrkerWorkRoot(t)},
		"activity", "test", reference, "--json", "--grace-period", "2s")
	if code == exitOK {
		t.Fatalf("activity test %s exited 0:\nstdout:\n%s\nstderr:\n%s", reference, stdout, stderr)
	}
	if !strings.Contains(stderr, "this image cannot be driven by the contract suite") ||
		!strings.Contains(stderr, "activity-http") {
		t.Fatalf("activity test %s exited %d without the cannot-be-driven diagnosis naming activity-http:\nstdout:\n%s\nstderr:\n%s",
			reference, code, stdout, stderr)
	}
	proof.Write(t, "orkctl", "http-activity-test.txt", []byte(fmt.Sprintf(
		"$ orkctl activity test %s --json --grace-period 2s\nstdout:\n%s\nstderr:\n%s\nexit: %d\n",
		reference, stdout, stderr, code)))
	t.Logf("EVIDENCE activity test %s: exit %d; %s", reference, code, strings.TrimSpace(stderr))
}
