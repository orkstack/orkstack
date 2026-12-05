//go:build integration

package main

import (
	"context"
	"errors"
	"net"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/dextest"
	"github.com/orkstack/orkstack/internal/testsupport/natstest"
)

// TestIntegration_OrdersEventSourceExample runs examples/orders-nats.ork.yaml
// and examples/orders-nats.source.yaml as shipped, against a JetStream server
// with the stream ORDERS the local stack seeds: a created order starts one run
// of the Orkflow for that order, which succeeds, and an order of another kind
// is filtered and starts nothing.
func TestIntegration_OrdersEventSourceExample(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	requireServiceHost(t)
	root, err := dextest.RepoRoot(".")
	if err != nil {
		t.Fatalf("%v", err)
	}
	// The instance runs on a network of its own, so it reads NATS where the
	// host publishes it, as host.docker.internal, exactly as the example
	// says: on the Docker bridge's gateway, which that name answers on a
	// Linux host set up as CONTRIBUTING.md, "Linux hosts", says.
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

	s := exampleSourceStack(ctx, t, "orders-nats", "nats", "orders-nats")
	_, port, err := net.SplitHostPort(n.Published)
	if err != nil {
		t.Fatalf("NATS published at %q: %v", n.Published, err)
	}
	source := createExampleSource(t, s, "orders-nats", "--with", "url=nats://host.docker.internal:"+port)
	s.AwaitState(source, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)

	for _, body := range []string{`{"kind":"cancelled","id":"B-1"}`, `{"kind":"created","id":"A-1"}`} {
		if out, err := n.Box(ctx, "pub", "orders.created", body); err != nil {
			t.Fatalf("publish %s: %v\n%s", body, err, out)
		}
	}
	filtered := awaitExampleOutcome(t, s, source, "jetstream:ORDERS:1", orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_FILTERED)
	if filtered.GetRunId() != "" {
		t.Fatalf("the filtered order started the run %s", filtered.GetRunId())
	}
	accepted := awaitExampleOutcome(t, s, source, "jetstream:ORDERS:2", orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED)
	run := s.AwaitRun(accepted.GetRunId())
	if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || run.GetOrkflowName() != "orders-nats" {
		t.Fatalf("the run %s of %s ended %v; want orders-nats SUCCEEDED", run.GetId(), run.GetOrkflowName(), run.GetStatus())
	}
	if order := run.GetInput().GetData().GetFields()["order"].GetStringValue(); order != "A-1" {
		t.Fatalf("the run's order is %q; want A-1, mapped from the message's /id", order)
	}
	// Each order was settled once: the cancelled one only ever filtered,
	// the created one accepted once, whatever was released on the way.
	settled := map[string]map[orkstackv1.ReceiptOutcome]int{}
	for _, r := range exampleReceipts(t, s, source) {
		if settled[r.GetMessageId()] == nil {
			settled[r.GetMessageId()] = map[orkstackv1.ReceiptOutcome]int{}
		}
		settled[r.GetMessageId()][r.GetOutcome()]++
	}
	if got := settled["jetstream:ORDERS:1"]; got[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] != 0 ||
		got[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_FILTERED] == 0 {
		t.Fatalf("the cancelled order's receipts count %v; want it filtered and never accepted", got)
	}
	if got := settled["jetstream:ORDERS:2"]; got[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] != 1 {
		t.Fatalf("the created order's receipts count %v; want one accepted", got)
	}
	if len(settled) != 2 {
		t.Fatalf("receipts name the messages %v; want the two published", settled)
	}
}

// bridgeGateway is the Docker bridge's gateway, which host.docker.internal
// must name on this host, as it does for the example's reader: a host without
// that setup is a missing prerequisite.
func bridgeGateway(ctx context.Context, t *testing.T) string {
	t.Helper()
	out, err := exec.CommandContext(ctx, "docker", "network", "inspect", "bridge",
		"--format", "{{range .IPAM.Config}}{{.Gateway}} {{end}}").CombinedOutput()
	if err != nil {
		infraAbsent(t, "docker network inspect bridge: %v: %s", err, strings.TrimSpace(string(out)))
	}
	// The IPv4 gateway: a bridge with IPv6 on lists a second one.
	var gateway string
	for _, g := range strings.Fields(string(out)) {
		if ip := net.ParseIP(g); ip != nil && ip.To4() != nil {
			gateway = g
			break
		}
	}
	if gateway == "" {
		infraAbsent(t, "the Docker bridge has no IPv4 gateway (%s)", strings.TrimSpace(string(out)))
	}
	// This checks the host's resolution only; an instance resolves the name
	// through the host's resolver as well, its network having no entry of its
	// own for it.
	addrs, err := net.DefaultResolver.LookupHost(ctx, "host.docker.internal")
	if err != nil || !slices.Contains(addrs, gateway) {
		infraAbsent(t, "host.docker.internal resolves to %v (%v), not the bridge gateway %s: do the one-time setup of CONTRIBUTING.md, \"Linux hosts\"",
			addrs, err, gateway)
	}
	return gateway
}
