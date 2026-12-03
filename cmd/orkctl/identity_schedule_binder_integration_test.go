//go:build integration

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
)

// TestIntegration_AScheduleWhoseBinderMayNoLongerSubmitStartsNoIdentityRun is
// AGENTS.md §11's schedule whose binder may no longer submit its Orkflow, in
// three steps on one schedule a pipeline principal binds and consents to:
//
//   - a fire racing an update of its schedule is never refused for it: its
//     run holds its identity;
//   - a run already admitted is untouched when its binder's binding is
//     removed: it runs on and holds its identity to its end;
//   - a fire after that starts no run: it is refused,
//     IDENTITY_STARTER_NOT_PERMITTED, as the schedule's recent fires record.
//
// (controls: the race's own fire holds a token, so the schedule did fire with
// an identity while the binder could submit; and the last fire is seen
// recorded, refused, among the schedule's recent fires.)
func TestIntegration_AScheduleWhoseBinderMayNoLongerSubmitStartsNoIdentityRun(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "nightly-deploy", orkflowHeader("nightly-deploy", "")+
		strings.Replace(holdsToken("apply", "", "sleep 45"), "timeout_seconds: 180", "timeout_seconds: 300", 1))

	// The pipeline: a principal of the same issuer, made admin by a binding.
	pipeline := filepath.Join(filepath.Dir(s.token), "pipeline.token")
	if _, stderr, code := runBinary(s.ctx, t, testbin.Path(t, "./test/tools/devtoken"), s.root, "sign", "-dir", filepath.Dir(s.token),
		"-iss", "orkstack-dev", "-aud", "orkstack", "-sub", "pipeline", "-ttl", "1h", "-out", pipeline); code != 0 {
		t.Fatalf("devtoken: exit %d: %s", code, stderr)
	}
	s.cli("admin", "binding", "create", "pipeline-admin", "--role", "admin", "--scope", "deployment", "--subject", "claims:dev:sub=pipeline")
	// orkctl runs orkctl as token's principal with the token in the child's
	// own environment, never the process's (runBinaryWithEnv sets the
	// process's, which two goroutines must not share), and returns its output
	// with a line for the log; it calls no t.Fatal, so the race below runs it
	// on a goroutine of its own.
	orkctl := func(token string, args ...string) (out string, code int, logged string, err error) {
		full := append(append([]string{}, args...), "--server", "http://"+s.addr)
		cmd := exec.CommandContext(s.ctx, s.orkctl, full...)
		cmd.Dir = s.root
		cmd.Env = append(testbin.OrkerEnv(testbin.StackEnv(os.Environ())), "ORK_TOKEN_FILE="+token)
		var buf bytes.Buffer
		cmd.Stdout, cmd.Stderr = &buf, &buf
		if err := cmd.Run(); err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				return "", -1, "", fmt.Errorf("run orkctl %s: %w", strings.Join(args, " "), err)
			}
			code = exitErr.ExitCode()
		}
		out = buf.String()
		return out, code, fmt.Sprintf("$ orkctl %s  [as %s]\n%s(exit %d)\n\n", strings.Join(args, " "), filepath.Base(token), out, code), nil
	}
	as := func(token string, args ...string) (string, int) {
		t.Helper()
		out, code, logged, err := orkctl(token, args...)
		must.OK(t, err)
		s.log.WriteString(logged)
		return out, code
	}
	s.await("the pipeline's binding to hold", func() (bool, string) {
		out, code := as(pipeline, "admin", "binding", "list")
		return code == 0, out
	})
	write := func(description string) string {
		path := filepath.Join(t.TempDir(), "automation.ork.yaml")
		must.OK(t, os.WriteFile(path, []byte("apiVersion: orkstack/v1\nkind: Automation\nnamespace: default\n\nschedules:\n  nightly:\n"+
			"    orkflow: nightly-deploy\n    cron: \"0 3 1 1 *\"\n    timezone: UTC\n    overlap: allow-all\n    description: "+description+"\n"), 0o644))
		return path
	}
	// apply plans doc and applies it, consenting to the digest its plan names;
	// a change that asks no consent (a description) names none. It reports
	// whether the plan named one, and calls no t.Fatal: the race below runs it
	// on a goroutine of its own.
	apply := func(doc string) (logged string, code int, consented bool, err error) {
		plan, _, planLogged, err := orkctl(pipeline, "automation", "apply", doc, "--dry-run")
		if err != nil {
			return planLogged, -1, false, err
		}
		args := []string{"automation", "apply", doc}
		if digest := consentDigest.FindString(plan); digest != "" {
			args, consented = append(args, "--consent", "schedule/nightly="+digest), true
		}
		_, code, applyLogged, err := orkctl(pipeline, args...)
		return planLogged + applyLogged, code, consented, err
	}
	logged, code, consented, err := apply(write("first"))
	s.log.WriteString(logged)
	must.OK(t, err)
	if code != 0 || !consented {
		t.Fatalf("the pipeline's binding apply: exit %d, consented %v\n%s", code, consented, logged)
	}
	runs := func() []string {
		return listedIDs(t, s.cli("-n", "default", "--json", "run", "list", "--filter", "orkflow_name=nightly-deploy"))
	}
	// recentFires is the schedule's recent fires, oldest first, as GetSchedule
	// reads them from the cluster.
	recentFires := func() []*orkstackv1.ScheduleFire {
		resp := &orkstackv1.GetScheduleResponse{}
		must.OK(t, api.UnmarshalJSON([]byte(s.cli("-n", "default", "schedule", "get", "nightly", "--json")), resp))
		return resp.GetSchedule().GetRecentFires()
	}
	newRun := func(before []string) string {
		var id string
		s.await("the fire's run", func() (bool, string) {
			for _, r := range runs() {
				if !slices.Contains(before, r) {
					id = r
					return true, r
				}
			}
			return false, "no new run"
		})
		return id
	}

	// 1. A fire racing an update of its schedule.
	before := runs()
	var wg sync.WaitGroup
	wg.Add(1)
	second := write("second")
	var updated int
	var updateLog string
	var updateErr error
	go func() {
		defer wg.Done()
		updateLog, updated, _, updateErr = apply(second)
	}()
	_, fireCode, fireLog, fireErr := orkctl(s.token, "-n", "default", "schedule", "fire", "nightly")
	wg.Wait()
	s.log.WriteString(updateLog + fireLog)
	must.OK(t, updateErr)
	must.OK(t, fireErr)
	if updated != 0 || fireCode != 0 {
		t.Fatalf("the race: the update exit %d, the fire exit %d\n%s%s", updated, fireCode, updateLog, fireLog)
	}
	raced := newRun(before)
	s.try("-n", "default", "run", "watch", raced)
	s.succeeded(s.get("default", raced))
	if got := s.issued("default", raced); len(got) != 1 {
		t.Fatalf("the fire that raced an update was issued %v; want its token", got)
	}

	// 2. A run already admitted, then the binder's binding removed.
	before = runs()
	s.cli("-n", "default", "schedule", "fire", "nightly")
	admitted := newRun(before)
	s.await("the admitted run's identity task to run", func() (bool, string) {
		got := rowIn(s.get("default", admitted), "apply").GetStatus()
		return got == orkstackv1.Status_STATUS_RUNNING, got.String()
	})
	s.cli("admin", "binding", "delete", "pipeline-admin")
	s.await("the pipeline's binding to be gone", func() (bool, string) {
		out, code := as(pipeline, "admin", "binding", "list")
		return code != 0, out
	})
	s.try("-n", "default", "run", "watch", admitted)
	s.succeeded(s.get("default", admitted))
	if c := s.claims("default", admitted, "apply", "claims.txt"); c["ork_run_id"] != admitted {
		t.Fatalf("the admitted run used a token of %v", c["ork_run_id"])
	}

	// 3. A fire now starts no run: its preparation judges the binder and
	// refuses it (internal/api judgeStarter, IDENTITY_STARTER_NOT_PERMITTED),
	// and the schedule's recent fires record the refusal and no run.
	before = runs()
	fired := len(recentFires())
	s.cli("-n", "default", "schedule", "fire", "nightly")
	var last *orkstackv1.ScheduleFire
	s.await("the fire to be recorded", func() (bool, string) {
		fires := recentFires()
		if len(fires) <= fired {
			return false, fmt.Sprintf("%d fires recorded", len(fires))
		}
		last = fires[len(fires)-1]
		return last.GetRefusal() != "" || last.GetRunId() != "", last.String()
	})
	if last.GetRunId() != "" || !strings.Contains(last.GetRefusal(), "IDENTITY_STARTER_NOT_PERMITTED") {
		t.Fatalf("a fire after its binder lost its binding is recorded %v; want refused IDENTITY_STARTER_NOT_PERMITTED, no run", last)
	}
	if after := runs(); len(after) != len(before) {
		t.Fatalf("the refused fire started a run: %v, then %v", before, after)
	}
}
