//go:build integration

package main

import (
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

var consentDigest = regexp.MustCompile(`c1:[0-9a-f]{64}`)

// TestIntegration_AScheduleReappliedGainsNoBinder is AGENTS.md §11's
// schedule re-applied unchanged by a pipeline: an admin applies an automation
// document whose schedule submits an Orkflow that asks for an identity, and
// consents; a second principal, a pipeline that may write the same, applies
// the same document again, and the schedule's binder and consent stay the
// admin's. The positive control is the same pipeline applying a changed
// document, which does make it the binder, under its own consent.
func TestIntegration_AScheduleReappliedGainsNoBinder(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "nightly-deploy", orkflowHeader("nightly-deploy", "")+holdsToken("apply", ""))

	// The pipeline: a principal of the same issuer, made admin by a binding.
	pipeline := filepath.Join(filepath.Dir(s.token), "pipeline.token")
	if _, stderr, code := runBinary(s.ctx, t, testbin.Path(t, "./test/tools/devtoken"), s.root, "sign", "-dir", filepath.Dir(s.token),
		"-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "pipeline", "-ttl", "1h", "-out", pipeline); code != 0 {
		t.Fatalf("devtoken: exit %d: %s", code, stderr)
	}
	s.cli("admin", "binding", "create", "pipeline-admin", "--role", "admin", "--scope", "deployment", "--subject", "claims:dev:sub=pipeline")
	as := func(token string, args ...string) (string, string, int) {
		t.Helper()
		full := append(append([]string{}, args...), "--server", "http://"+s.addr)
		stdout, stderr, code := runBinaryWithEnv(s.ctx, t, s.orkctl, s.root, []string{"ORK_TOKEN_FILE=" + token}, full...)
		fmt.Fprintf(&s.log, "$ orkctl %s  [as %s]\n%s(exit %d)\n\n", strings.Join(args, " "), filepath.Base(token), stdout+stderr, code)
		return stdout, stderr, code
	}
	s.await("the pipeline's binding to hold", func() (bool, string) {
		out, errOut, code := as(pipeline, "admin", "binding", "list")
		return code == 0, out + errOut
	})

	write := func(more string) string {
		path := filepath.Join(t.TempDir(), "automation.ork.yaml")
		must.OK(t, os.WriteFile(path, []byte("apiVersion: orkstack/v1\nkind: Automation\nnamespace: default\n\nschedules:\n  nightly:\n"+
			"    orkflow: nightly-deploy\n    cron: \"0 3 1 1 *\"\n    timezone: UTC\n    overlap: skip\n"+more), 0o644))
		return path
	}
	digestOf := func(token, path string) string {
		out, errOut, _ := as(token, "automation", "apply", path, "--dry-run")
		d := consentDigest.FindString(out + errOut)
		if d == "" {
			t.Fatalf("the plan names no consent digest:\n%s%s", out, errOut)
		}
		return d
	}
	schedule := func() *orkstackv1.Schedule {
		t.Helper()
		// orkctl prints the whole GetScheduleResponse.
		resp := &orkstackv1.GetScheduleResponse{}
		must.OK(t, api.UnmarshalJSON([]byte(s.cli("-n", "default", "schedule", "get", "nightly", "--json")), resp))
		return resp.GetSchedule()
	}
	// binding is the schedule's binding record as the engine stored it:
	// the API does not show a schedule's binder.
	binding := func() artifacts.ScheduleBindings {
		t.Helper()
		cfg := artifacts.ConfigFromEnv()
		raw, err := s3bucket.Client(s.ctx, cfg)
		must.OK(t, err)
		key := artifacts.ScheduleBindingPrefix + "/default/" + schedule().GetId() + ".json"
		obj, err := raw.GetObject(s.ctx, &s3.GetObjectInput{Bucket: aws.String(cfg.S3Bucket), Key: aws.String(key)})
		must.OKf(t, err, "read %s", key)
		defer obj.Body.Close()
		body, err := io.ReadAll(obj.Body)
		must.OK(t, err)
		var out artifacts.ScheduleBindings
		must.OKf(t, json.Unmarshal(body, &out), "decode %s", key)
		if len(out.Entries) == 0 {
			t.Fatalf("%s holds no entry", key)
		}
		return out
	}
	newest := func(b artifacts.ScheduleBindings) artifacts.ScheduleBinding { return b.Entries[len(b.Entries)-1] }

	doc := write("")
	digest := digestOf(s.token, doc)
	if out, errOut, code := as(s.token, "automation", "apply", doc, "--consent", "schedule/nightly="+digest); code != 0 {
		t.Fatalf("the admin's apply: exit %d\n%s%s", code, out, errOut)
	}
	bound := schedule()
	first := binding()
	if b := newest(first); !strings.Contains(b.Binder, "admin") || !b.BinderVerified || b.Consent != digest ||
		bound.GetConsented().GetDigest() != digest || bound.GetConsentStale() {
		t.Fatalf("after the admin's apply the schedule is bound %+v, consented %v, stale %v", b, bound.GetConsented(), bound.GetConsentStale())
	}

	// The pipeline applies the same document: nothing changes, so it binds
	// nothing and consents to nothing.
	out, errOut, code := as(pipeline, "automation", "apply", doc, "--check")
	if code != 0 {
		t.Fatalf("the unchanged document, checked by the pipeline: exit %d\n%s%s", code, out, errOut)
	}
	if out, errOut, code := as(pipeline, "automation", "apply", doc); code != 0 {
		t.Fatalf("the pipeline's apply of the same document: exit %d\n%s%s", code, out, errOut)
	}
	again, second := schedule(), binding()
	if !reflect.DeepEqual(second.Entries, first.Entries) || again.GetConsented().GetDigest() != digest ||
		!again.GetConsented().GetAt().AsTime().Equal(bound.GetConsented().GetAt().AsTime()) {
		t.Fatalf("the unchanged apply moved the schedule: bound %+v (was %+v), consented %v (was %v)",
			second.Entries, first.Entries, again.GetConsented(), bound.GetConsented())
	}

	// The control: a change of what the schedule submits (its version as
	// written), applied by the pipeline with its consent, makes it the binder.
	changed := write("    version: \"1\"\n")
	if out, errOut, code := as(pipeline, "automation", "apply", changed, "--consent", "schedule/nightly="+digestOf(pipeline, changed)); code != 0 {
		t.Fatalf("the pipeline's change: exit %d\n%s%s", code, out, errOut)
	}
	if b := newest(binding()); !strings.Contains(b.Binder, "pipeline") || b.ConsentBy != b.Binder {
		t.Fatalf("a change the pipeline applied left the binding %+v", b)
	}
}
