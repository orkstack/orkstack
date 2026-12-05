//go:build integration

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/automation"
	"github.com/orkstack/orkstack/internal/testsupport/localcatalog"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
)

// The shipped event-source examples (examples/*.source.yaml), each run on
// internal/testsupport/sourcestack's stack as a reader runs it: the shipped
// Orkflow created from its file, the shipped source created from its file,
// its `uses:` name resolved through the engines' source catalog to this
// tree's first-party image, and nothing changed but where the broker is,
// given as flags (--with url=…), because a test's broker is its own.

// sourceExamplesProven names, for each shipped event source, the test that
// runs it as shipped. TestIntegration_ExamplesRunWithNoInputs (E13) runs each
// one's Orkflow with no inputs, and refuses a source this map does not name.
var sourceExamplesProven = map[string]string{
	"orders-identity.source.yaml": "TestIntegration_OrdersIdentitySourceExample",
	"orders-nats.source.yaml":     "TestIntegration_OrdersEventSourceExample",
	"orders-sqs.source.yaml":      "TestIntegration_ExampleOrdersSQSStartsOneRun",
}

// eventSourceExampleFiles are the shipped event-source documents.
func eventSourceExampleFiles(t *testing.T, root string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, "examples", "*.source.yaml"))
	if err != nil {
		t.Fatalf("glob examples/*.source.yaml: %v", err)
	}
	return paths
}

// exampleSourceStack starts the stack with `uses: <uses>` resolving to this
// tree's source-<uses> image, by digest, and creates the shipped Orkflow
// examples/<orkflow>.ork.yaml from its file. orkers, when given, are the
// stack's Orkers and its source hosts, for an example whose secrets or
// identities name what they hold.
func exampleSourceStack(ctx context.Context, t *testing.T, name, uses, orkflow string, orkers ...sourcestack.OrkerSpec) *eventSourceStack {
	t.Helper()
	requireServiceHost(t)
	image, err := sourcestack.PinnedInRegistry(ctx, localcatalog.Registry(), sourceImage(t, uses))
	if err != nil {
		t.Fatalf("pin the %s source image: %v", uses, err)
	}
	s := newEventSourceStack(t, name, sourceStackSpec{
		engineEnv: []string{"ORK_SOURCE_CATALOG=sources:\n  " + uses + ": " + image + "\n"},
		orkers:    orkers,
	})
	s.MustCLI("orkflow", "create", filepath.Join(repoRoot(t), "examples", orkflow+".ork.yaml"))
	return s
}

// createExampleSource creates the shipped event source
// examples/<orkflow>.source.yaml under the name it gives itself, with flags
// for what this stack changes, and returns that name.
func createExampleSource(t *testing.T, s *eventSourceStack, orkflow string, flags ...string) string {
	t.Helper()
	path := filepath.Join(repoRoot(t), "examples", orkflow+".source.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v", err)
	}
	doc, err := automation.ParseEventSourceFile(raw)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	if doc.Name == "" || doc.Source.GetOrkflowName() != orkflow {
		t.Fatalf("%s names source %q bound to %q; an example source names itself and binds %s", path, doc.Name,
			doc.Source.GetOrkflowName(), orkflow)
	}
	s.MustCLI(append([]string{"event-source", "create", doc.Name, "--file", path}, flags...)...)
	return doc.Name
}

// awaitExampleOutcome waits for source's receipt of the message messageID
// with outcome. A message may be released and delivered again before it is
// settled, so an earlier receipt of another outcome is waited past; the
// wait's bound prints every receipt there was.
func awaitExampleOutcome(t *testing.T, s *eventSourceStack, source, messageID string,
	outcome orkstackv1.ReceiptOutcome) *orkstackv1.Receipt {
	t.Helper()
	return s.AwaitReceipt(source, fmt.Sprintf("a %v receipt of %s", outcome, messageID), func(r *orkstackv1.Receipt) bool {
		return r.GetMessageId() == messageID && r.GetOutcome() == outcome
	})
}

// exampleReceipts is source's receipts, failing the test when they cannot be
// read, so that a refused read is never counted as no receipt.
func exampleReceipts(t *testing.T, s *eventSourceStack, source string) []*orkstackv1.Receipt {
	t.Helper()
	receipts := s.Receipts(source)
	if receipts == nil {
		t.Fatalf("the receipts of %s could not be read (the transcript has the refusal)", source)
	}
	return receipts
}
