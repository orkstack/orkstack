//go:build integration

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// logins counts the logins and login renewals Vault's audit device, written
// to its stdout, recorded since the audit began: those it refused, and those
// it answered.
func (vs *vaultStack) logins() (refused, answered int) {
	vs.t.Helper()
	ctx, cancel := context.WithTimeout(vs.ctx, 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "logs", vs.v.ID).Output()
	must.OKf(vs.t, err, "read Vault's log")
	lines := bufio.NewScanner(bytes.NewReader(out))
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		var entry struct {
			Type    string `json:"type"`
			Error   string `json:"error"`
			Request struct {
				Path string `json:"path"`
			} `json:"request"`
		}
		// A refresh renews its login, and logs in again only when it cannot:
		// a role taken away is refused at either.
		if json.Unmarshal(lines.Bytes(), &entry) != nil || entry.Type != "response" ||
			(entry.Request.Path != "auth/jwt/login" && entry.Request.Path != "auth/token/renew-self") {
			continue
		}
		if entry.Error != "" {
			refused++
		} else {
			answered++
		}
	}
	return refused, answered
}

// shortLogins are the role's keys under which a login cannot be extended,
// so a refresh logs in again, with a fresh token, rather than extending the
// login it holds. Three minutes, not less: the first refused login comes at
// a third of it and is believed 30 s later, while a lease read through the
// old login is cut to what that login has left, and is refused as a bundle
// once that is under 30 s; at three minutes the refusal is believed with
// some 90 s to spare.
var shortLogins = map[string]any{"token_ttl": "3m", "token_max_ttl": "3m"}

// leased is an Orkflow whose task holds kv/app, leased for two minutes, so
// it is refreshed while it runs, and runs for sleep seconds; it may make
// three attempts. The role's logins last three minutes.
func (vs *vaultStack) leased(name string, sleep int) {
	vs.t.Helper()
	vs.role("app", shortLogins)
	vs.do("POST", "kv/app", map[string]any{"password": vs.secret, "ttl": "2m"})
	task := strings.Replace(holdsVaultSecret("hold", "    retry:\n      maximum_attempts: 3\n", "sleep "+strconv.Itoa(sleep)),
		"timeout_seconds: 180", "timeout_seconds: 600", 1)
	vs.create("default", name, orkflowHeader(name, "")+task)
}

// TestIntegration_AVaultThatRefusesOrThrottles is AGENTS.md §11's (A8)
// provider that throttles a fan-out, and the refusal pacing decided for it
// (PR-1): Vault's own rate-limit quota on its login throttles every item of
// a fan-out that holds a credential, and no item fails for it; a refusal
// Vault confirms, three identical answers over 30 seconds, stops the task
// with the refusal's own reason, is never retried and never reported as a
// timeout; and one lone refusal stops nothing.
func TestIntegration_AVaultThatRefusesOrThrottles(t *testing.T) {
	vs := newVaultStack(t)
	vs.do("PUT", "sys/audit/stdout", map[string]any{"type": "file", "options": map[string]string{"file_path": "stdout"}})

	t.Run("a fan-out throttled", func(t *testing.T) {
		vs.t = t
		const interval = 20 * time.Second
		vs.do("POST", "sys/quotas/rate-limit/logins", map[string]any{"path": "auth/jwt/", "rate": 1, "interval": interval.String()})
		defer vs.do("DELETE", "sys/quotas/rate-limit/logins", nil)
		vs.create("default", "spread", orkflowHeader("spread", "")+`  - id: list
    uses: json
    network: none
    with:
      op: query
      nullInput: true
      filter: '["a","b","c"]'
`+holdsVaultSecret("each-of", "    needs:\n      - list\n    each:\n      over: '{{ .tasks.list.output.result }}'\n      as: part\n      max_items: 3\n"))
		began := time.Now()
		run := vs.run("default", "spread")
		took := time.Since(began)
		vs.succeeded(run)
		items := rowIn(run, "each-of").GetItems()
		if len(items) != 3 {
			t.Fatalf("the fan-out ran %d items", len(items))
		}
		for _, item := range items {
			if item.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || item.GetAttempt() != 1 {
				t.Fatalf("an item ended %v on attempt %d: %v", item.GetStatus(), item.GetAttempt(), item.GetError())
			}
		}
		// The control: three logins, one an interval, cannot all be answered
		// in less than two intervals.
		if took < 2*interval {
			t.Fatalf("the throttled fan-out took %s; three logins at one each %s take at least %s", took, interval, 2*interval)
		}
	})

	t.Run("a refusal Vault confirms", func(t *testing.T) {
		vs.t = t
		vs.leased("refused", 300)
		id := parseRunID(t, vs.cli("-n", "default", "run", "submit", "refused"))
		vs.await("the credential issued and the task running", func() (bool, string) {
			got := rowIn(vs.get("default", id), "hold").GetStatus()
			return got == orkstackv1.Status_STATUS_RUNNING, got.String()
		})
		before, _ := vs.logins()
		// The role goes: every refresh's login is refused, identically.
		vs.do("DELETE", "auth/jwt/role/app", nil)
		vs.try("-n", "default", "run", "watch", id)
		run := vs.get("default", id)
		task := rowIn(run, "hold")
		if run.GetStatus() != orkstackv1.Status_STATUS_FAILED || task.GetError().GetCode() != "CREDENTIAL_REFUSED" {
			t.Fatalf("the run ended %v, its task %v; want FAILED with CREDENTIAL_REFUSED", run.GetStatus(), task.GetError())
		}
		if task.GetError().GetCategory() == orkstackv1.FailureCategory_FAILURE_CATEGORY_TIMED_OUT || task.GetAttempt() != 1 {
			t.Fatalf("a confirmed refusal was %v on attempt %d; want it not retried and not a timeout", task.GetError().GetCategory(), task.GetAttempt())
		}
		if refused, _ := vs.logins(); refused-before < 3 {
			t.Fatalf("Vault refused %d logins before the task stopped; a refusal is believed after three", refused-before)
		}
	})

	t.Run("one lone refusal", func(t *testing.T) {
		vs.t = t
		vs.leased("once", 200)
		id := parseRunID(t, vs.cli("-n", "default", "run", "submit", "once"))
		vs.await("the credential issued and the task running", func() (bool, string) {
			got := rowIn(vs.get("default", id), "hold").GetStatus()
			return got == orkstackv1.Status_STATUS_RUNNING, got.String()
		})
		before, answeredBefore := vs.logins()
		vs.do("DELETE", "auth/jwt/role/app", nil)
		vs.await("one refused login at a refresh", func() (bool, string) {
			refused, _ := vs.logins()
			return refused > before, strconv.Itoa(refused-before) + " refused"
		})
		vs.role("app", shortLogins)
		vs.try("-n", "default", "run", "watch", id)
		run := vs.get("default", id)
		vs.succeeded(run)
		refused, answered := vs.logins()
		if refused-before >= 3 || answered <= answeredBefore {
			t.Fatalf("Vault refused %d and answered %d logins while the role was gone and back; want fewer than three refused, and one answered after", refused-before, answered-answeredBefore)
		}
		if got := rowIn(run, "hold").GetAttempt(); got != 1 {
			t.Fatalf("the task took %d attempts", got)
		}
	})
}
