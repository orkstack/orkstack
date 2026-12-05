//go:build integration

package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/natstest"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_OrdersIdentitySourceExample runs
// examples/orders-identity.ork.yaml and examples/orders-identity.source.yaml
// as shipped, on source hosts that issue identities, against a JetStream
// server with the stream ORDERS: the source is admitted at its save, its
// instance holds a token for the audience the document declares, mounted
// where the document says and listed by `orkctl event-source tokens`, and a
// created order starts one run of the Orkflow for that order, which succeeds.
func TestIntegration_OrdersIdentitySourceExample(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	requireServiceHost(t)
	root, err := dextest.RepoRoot(".")
	if err != nil {
		t.Fatalf("%v", err)
	}
	gateway := bridgeGateway(ctx, t)
	n, err := natstest.StartPublished(ctx, root, brokerProofID(), dextest.ProcessOwner(), gateway)
	if errors.Is(err, natstest.ErrAbsent) {
		infraAbsent(t, "%v", err)
	}
	if err != nil {
		t.Fatalf("%v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := n.Stop(ctx); err != nil {
			t.Errorf("stop the NATS server: %v", err)
		}
	})
	if out, err := n.Box(ctx, "stream", "add", "ORDERS", "--subjects", "orders.>", "--defaults"); err != nil {
		t.Fatalf("add the stream ORDERS: %v\n%s", err, out)
	}

	// An identity is held only by a source host whose storage credential is
	// scoped to an Orker's own prefixes, as make up's Orker's is
	// (docs/DEPLOY.md, "An Orker's own storage credential").
	cfg := artifacts.ConfigFromEnv()
	scoped := []string{"ORK_S3_ENDPOINT=" + s3scope.New(t, cfg.S3Endpoint, cfg.S3Bucket, s3scope.OrkerPolicy()).URL}
	s := exampleSourceStack(ctx, t, "orders-identity", "nats", "orders-identity",
		sourcestack.OrkerSpec{Name: "orker-a", Env: scoped})
	// The audience make up's default namespace allows, which the example asks.
	const audience = "dev.orkstack.invalid"
	s.MustCLI("namespace", "update", "default", "--audience", audience)

	_, port, err := net.SplitHostPort(n.Published)
	if err != nil {
		t.Fatalf("NATS published at %q: %v", n.Published, err)
	}
	source := createExampleSource(t, s, "orders-identity", "--with", "url=nats://host.docker.internal:"+port)
	s.AwaitState(source, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)
	src := s.Source(source).GetEventSource()
	if !strings.HasPrefix(src.GetAdmissionSave(), "sv-") {
		t.Fatalf("admission_save = %q; want the save the source was admitted under", src.GetAdmissionSave())
	}

	// The instance holds the token, read through the container as it sees
	// it (the image has no shell): its aud is the declared one and it names
	// the source, and `event-source tokens` lists it.
	claims := exampleHeldClaims(ctx, t, s, src.GetId(), "/orkstack/identity/bus/token")
	if got, _ := claims["aud"].(string); got != audience {
		t.Fatalf("the held token's aud = %v; want %s (claims %v)", claims["aud"], audience, claims)
	}
	if got, _ := claims["ork_event_source"].(string); got != source {
		t.Fatalf("the held token's ork_event_source = %v; want %s", claims["ork_event_source"], source)
	}
	if jti, _ := claims["jti"].(string); jti == "" || !strings.Contains(s.MustCLI("--json", "event-source", "tokens", source), jti) {
		t.Fatalf("event-source tokens %s does not list the held token's jti %q", source, jti)
	}

	if out, err := n.Box(ctx, "pub", "orders.created", `{"kind":"created","id":"A-1"}`); err != nil {
		t.Fatalf("publish an order: %v\n%s", err, out)
	}
	accepted := awaitExampleOutcome(t, s, source, "jetstream:ORDERS:1", orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED)
	run := s.AwaitRun(accepted.GetRunId())
	if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || run.GetOrkflowName() != "orders-identity" {
		t.Fatalf("the run %s of %s ended %v; want orders-identity SUCCEEDED", run.GetId(), run.GetOrkflowName(), run.GetStatus())
	}
	if order := run.GetInput().GetData().GetFields()["order"].GetStringValue(); order != "A-1" {
		t.Fatalf("the run's order is %q; want A-1, mapped from the message's /id", order)
	}
}

// exampleHeldClaims is the claims of the token at path in source id's one
// instance container, copied out of it (an image with no shell has no cat),
// decoded and not verified: the issuer's signature is the engine's tests'.
// The path is a link the Orker swaps, so the copy follows it; a container
// replaced between its listing and the copy is listed again, for a minute.
func exampleHeldClaims(ctx context.Context, t *testing.T, s *eventSourceStack, id, path string) map[string]any {
	t.Helper()
	var (
		token   []byte
		lastErr error
	)
	deadline := time.Now().Add(time.Minute)
	for {
		c := s.AwaitContainers(id, 1)[0]
		token, lastErr = copiedFile(ctx, c.ID, path)
		if lastErr == nil || time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("copy %s: %v (last: %v)", path, ctx.Err(), lastErr)
		case <-time.After(2 * time.Second):
		}
	}
	if lastErr != nil {
		t.Fatalf("copy the instance's %s: %v", path, lastErr)
	}
	parts := strings.Split(strings.TrimSpace(string(token)), ".")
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
	return claims
}

// copiedFile is the regular file at path in the container id, following
// links, at most 64 KiB.
func copiedFile(ctx context.Context, id, path string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "cp", "-L", id+":"+path, "-").Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return nil, fmt.Errorf("docker cp -L %s:%s: %w: %s", id, path, err, bytes.TrimSpace(exit.Stderr))
		}
		return nil, fmt.Errorf("docker cp -L %s:%s: %w", id, path, err)
	}
	r := tar.NewReader(bytes.NewReader(out))
	h, err := r.Next()
	if err != nil {
		return nil, fmt.Errorf("the copy of %s: %w", path, err)
	}
	if h.Typeflag != tar.TypeReg {
		return nil, fmt.Errorf("the copy of %s is of type %q, not a regular file", path, h.Typeflag)
	}
	const limit = 64 << 10
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read the copy of %s: %w", path, err)
	}
	if len(data) > limit {
		return nil, fmt.Errorf("%s is over %d bytes", path, limit)
	}
	return data, nil
}
