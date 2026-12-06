//go:build integration

package main

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"os/exec"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// sourceIdentityAudience is the audience the source's identity asks for,
// one the stack's namespace allows.
const sourceIdentityAudience = "https://bus.example"

// TestIntegration_EventSourceInstanceHoldsItsIdentity: on real engines and
// source hosts under auth.mode enforce with the task-identity issuer, a
// source that declares an identity is admitted at its save (the document
// names its save, the engine's alone), its instance starts, and a source
// asking for an audience the namespace does not allow is refused with
// nothing created (docs/TASK_IDENTITY.md, "An event source's instance").
func TestIntegration_EventSourceInstanceHoldsItsIdentity(t *testing.T) {
	// An identity is held only by a source host whose storage credential is
	// scoped to an Orker's own prefixes, so both reach the store through a
	// proxy that holds them to that policy (docs/DEPLOY.md, "An Orker's own
	// storage credential"), as the task identity stacks do.
	cfg := artifacts.ConfigFromEnv()
	scoped := []string{"ORK_S3_ENDPOINT=" + s3scope.New(t, cfg.S3Endpoint, cfg.S3Bucket, s3scope.OrkerPolicy()).URL}
	s := newEventSourceStack(t, "identity", sourceStackSpec{orkers: []sourcestack.OrkerSpec{
		{Name: "orker-a", Env: scoped}, {Name: "orker-b", Env: scoped}}})
	s.MustCLI("namespace", "update", "default", "--audience", sourceIdentityAudience)
	s.ApplyEcho("on-message")

	_, stderr, code := s.SourceCLI("create", "elsewhere", "on-message",
		"instances: 1\nidentities:\n  - name: bus\n    audience: https://elsewhere.example\n")
	if code == 0 || !strings.Contains(stderr, "IDENTITY_NOT_PERMITTED") {
		t.Fatalf("a source asking an audience the namespace does not allow: exit %d, %s; want IDENTITY_NOT_PERMITTED", code, stderr)
	}
	if _, _, code := s.CLI("event-source", "get", "elsewhere"); code == 0 {
		t.Fatal("a refused save created the source")
	}

	id := s.CreateSource("orders", "on-message",
		"instances: 1\nidentities:\n  - name: bus\n    audience: "+sourceIdentityAudience+"\n")
	src := s.Source("orders").GetEventSource()
	if !strings.HasPrefix(src.GetAdmissionSave(), "sv-") {
		t.Fatalf("admission_save = %q; want the save the source was admitted under", src.GetAdmissionSave())
	}
	if ids := src.GetIdentities(); len(ids) != 1 || ids[0].GetAudience() != sourceIdentityAudience {
		t.Fatalf("identities = %v", ids)
	}
	c := s.AwaitContainers(id, 1)[0]

	// The instance in c holds the identity's token, mounted read-only at
	// /orkstack/identity/bus/: its claims name the source, the instance, the
	// save's spec digest and the identity, its aud is the one declared, it
	// expires when its expiration file says, and the issue is listed by
	// `orkctl event-source tokens`.
	claims, expires := heldToken(t, c, "bus")
	digest := src.GetServiceDigest()
	if !strings.HasPrefix(digest, "sha256:") {
		digest = "sha256:" + digest
	}
	for claim, want := range map[string]string{"aud": sourceIdentityAudience, "ork_event_source": "orders",
		"ork_event_source_id": id, "ork_instance": "0", "ork_service_digest": digest, "ork_identity": "bus",
		"ork_orker": c.OrkerID} {
		if got, _ := claims[claim].(string); got != want {
			t.Fatalf("the held token's %s = %v; want %q (claims %v)", claim, claims[claim], want, claims)
		}
	}
	for _, claim := range []string{"ork_run_id", "ork_task", "ork_orkflow", "ork_definition_digest"} {
		if _, ok := claims[claim]; ok {
			t.Fatalf("the held token carries the task claim %s: %v", claim, claims)
		}
	}
	exp, _ := claims["exp"].(float64)
	if got := time.Unix(int64(exp), 0); !got.Equal(expires) || !got.After(time.Now()) {
		t.Fatalf("the token expires at %v and its expiration file says %v; want the same instant, in the future", got, expires)
	}
	if jti, _ := claims["jti"].(string); jti == "" || !strings.Contains(s.MustCLI("--json", "event-source", "tokens", "orders"), jti) {
		t.Fatalf("event-source tokens orders does not list the held token's jti %q", jti)
	}
	if out, err := containerExec(c, "sh", "-c", ": > /orkstack/identity/probe || : >> /orkstack/identity/bus/token"); err == nil {
		t.Fatalf("the instance wrote under its identity mount: %s", out)
	}

	s.Publish(c, "m1", "hello")
	r := s.AwaitReceipt("orders", "one ACCEPTED receipt", func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
	})
	if run := s.AwaitRun(r.GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("the run %s ended %v", r.GetRunId(), run.GetStatus())
	}
}

// heldToken is the token the instance in c holds for identity name, read
// through the container's own root as the container sees it: its claims,
// decoded and not verified (the issuer's signature is the engine's tests'),
// and the instant its expiration file names.
func heldToken(t *testing.T, c sourcestack.Container, name string) (map[string]any, time.Time) {
	t.Helper()
	dir := "/orkstack/identity/" + name + "/"
	token, err := containerExec(c, "cat", dir+"token")
	if err != nil {
		t.Fatalf("read the instance's token: %v: %s", err, token)
	}
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 3 {
		t.Fatalf("the instance's token has %d parts; want a JWT", len(parts))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("the token's payload: %v", err)
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("the token's claims: %v", err)
	}
	raw, err := containerExec(c, "cat", dir+"expiration")
	if err != nil {
		t.Fatalf("read the instance's expiration: %v: %s", err, raw)
	}
	expires, err := time.Parse(time.RFC3339, strings.TrimSpace(raw))
	if err != nil {
		t.Fatalf("the expiration file %q: %v", raw, err)
	}
	return claims, expires
}

// containerExec runs argv in the container c as its own user.
func containerExec(c sourcestack.Container, argv ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", append([]string{"exec", c.ID}, argv...)...).CombinedOutput()
	return string(out), err
}
