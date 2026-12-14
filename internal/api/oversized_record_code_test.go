package api

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/triggers"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// A webhook or a trigger a caller sends that would be over the size its store
// reads records back at is the caller's to shorten: invalid-argument, not an
// internal error. The errors are the real stores' own.
func TestOversizedRecordsAreTheCallersToShorten(t *testing.T) {
	ctx := context.Background()
	triggerStore, err := artifacts.NewLocalTriggerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, _, createErr := triggerStore.Create(ctx, triggers.Registration{
		Namespace: "default", OrkflowName: "hello", Description: strings.Repeat("d", artifacts.MaxTriggerBytes)})
	webhookStore, err := artifacts.NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, registerErr := webhooks.NewDurableRegistry(webhookStore).RegisterContext(ctx, webhooks.Registration{
		URL: "https://ops.example/" + strings.Repeat("u", artifacts.MaxWebhookBytes), Namespace: "default"})
	for _, tc := range []struct {
		what string
		err  error
		code func(error) error
	}{
		{"CreateTrigger", createErr, triggerConnectError},
		{"RegisterWebhook", registerErr, webhookConnectError},
	} {
		if !errors.Is(tc.err, artifacts.ErrObjectTooLarge) {
			t.Fatalf("%s: the store answered %v; the test needs its size refusal", tc.what, tc.err)
		}
		if got := connect.CodeOf(tc.code(tc.err)); got != connect.CodeInvalidArgument {
			t.Errorf("%s: code = %s, want invalid_argument", tc.what, got)
		}
	}
	// A record already stored that is too large to read is the store's state,
	// not the caller's: still an internal error.
	stored := errors.New("webhook wh-1 is over 65536 bytes")
	stored = errors.Join(stored, artifacts.ErrObjectTooLarge)
	if got := connect.CodeOf(webhookConnectError(stored)); got != connect.CodeInternal {
		t.Errorf("an already stored oversized record: code = %s, want internal", got)
	}
}

// The plain-HTTP webhook registration answers a record over its store's bound
// as the caller's to shorten (400), never as a storage failure (500).
func TestLegacyWebhookRegisterStatus(t *testing.T) {
	webhookStore, err := artifacts.NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, tooLarge := webhooks.NewDurableRegistry(webhookStore).RegisterContext(context.Background(), webhooks.Registration{
		URL: "https://ops.example/" + strings.Repeat("u", artifacts.MaxWebhookBytes), Namespace: "default"})
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"too large", tooLarge, 400, "invalid_argument"},
		{"unreadable store", errors.New("store down"), 500, "storage_error"},
	} {
		if status, code := legacyRegisterFailure(tc.err); status != tc.status || code != tc.code {
			t.Errorf("%s: %d %s, want %d %s", tc.name, status, code, tc.status, tc.code)
		}
	}
}
