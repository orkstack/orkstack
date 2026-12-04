//go:build integration

package aws_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_AWSProviderEncryptsADataKey: the namespace's key user wraps
// a data key it opened under one KMS key under another, with the same
// encryption context, and the new wrap opens to the same plaintext; another
// namespace's session cannot open it, and a plaintext that is no data key is
// refused before KMS is asked.
func TestIntegration_AWSProviderEncryptsADataKey(t *testing.T) {
	moto := startMoto(t)
	seed(t, moto)
	p := declare(t, moto.URL())
	open := func(namespace string) provider.DataKeySession {
		t.Helper()
		who := attempt
		who.Namespace = namespace
		s, err := p.Login(t.Context(), role, who, tokens())
		if err != nil {
			t.Fatal(err)
		}
		return s.(provider.DataKeySession)
	}
	payments := open("payments")
	plain, old, err := payments.GenerateDataKey(t.Context(), "alias/payments")
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := payments.EncryptDataKey(t.Context(), "alias/other", plain)
	if err != nil || len(wrapped) == 0 || bytes.Equal(wrapped, old) {
		t.Fatalf("EncryptDataKey = %d bytes, %v", len(wrapped), err)
	}
	again, err := payments.DecryptDataKey(t.Context(), "alias/other", wrapped)
	if err != nil || !bytes.Equal(again, plain) {
		t.Fatalf("DecryptDataKey of the new wrap = %v, want the key it was made from", err)
	}
	if _, err := open("billing").DecryptDataKey(t.Context(), "alias/other", wrapped); err == nil {
		t.Fatal("another namespace opened the re-wrapped data key")
	}
	if _, err := payments.EncryptDataKey(t.Context(), "alias/missing", plain); err == nil || provider.ClassOf(err) == provider.Unavailable {
		t.Fatalf("a key that is not there = %v, want a refusal", err)
	}
	if _, err := payments.EncryptDataKey(t.Context(), "alias/other", plain[:8]); provider.ClassOf(err) != provider.Invalid {
		t.Fatalf("a plaintext of the wrong size = %v", err)
	}
}

// TestIntegration_AWSRewrapsAStoredDataKey: a data key an engine made under
// one KMS key is wrapped under another by RewrapPayloadKeys' own code
// (PayloadDataKeys.Rewrap) against the real provider and the real record
// store: the record keeps its id and its data key, changes its key and wrap,
// and a repeat moves nothing. With the old key no longer allowed, a data key
// still under it is reported KeyNotAllowed and left.
func TestIntegration_AWSRewrapsAStoredDataKey(t *testing.T) {
	moto := startMoto(t)
	seed(t, moto)
	p := declare(t, moto.URL())
	ctx := t.Context()
	store, err := artifacts.NewRecordStore(ctx, artifacts.Config{Backend: "local", LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	selected := artifacts.PayloadKey{Provider: "aws", Principal: role, Key: "alias/payments"}
	allowed := func(artifacts.PayloadKey) bool { return true }
	keys := &api.PayloadDataKeys{
		Policy: func(context.Context, string) (*artifacts.PayloadKey, string, error) {
			k := selected
			return &k, "ns_payments", nil
		},
		Provider: func(name string) (provider.Provider, bool) { return p, name == "aws" },
		Allowed:  func(k artifacts.PayloadKey) bool { return allowed(k) },
		Token:    func(context.Context, string, string, string) (string, error) { return "identity-token", nil },
		Store:    store, Rotate: time.Hour, By: "engine-1", Now: time.Now,
	}
	id, made, err := keys.DataKey(ctx, "payments")
	if err != nil {
		t.Fatal(err)
	}
	before, _, err := store.ReadPayloadKey(ctx, "payments", id)
	if err != nil {
		t.Fatal(err)
	}

	selected.Key = "alias/other"
	res, err := keys.Rewrap(ctx, "payments")
	if err != nil || res.Rewrapped != 1 || res.Current != 0 || len(res.Remaining) != 0 {
		t.Fatalf("Rewrap = %+v, %v", res, err)
	}
	after, found, err := store.ReadPayloadKey(ctx, "payments", id)
	if err != nil || !found || after.Key != "alias/other" || bytes.Equal(after.Wrapped, before.Wrapped) || after.RewrappedAt.IsZero() ||
		!after.CreatedAt.Equal(before.CreatedAt) || after.By != before.By {
		t.Fatalf("record after = %+v, %v (before %+v)", after, err, before)
	}
	opened, err := keys.OpenStored(ctx, "payments", id)
	if err != nil || opened.ID() != made.ID() {
		t.Fatalf("OpenStored under the new key = %v, %v; want the key made", opened, err)
	}
	if again, err := keys.Rewrap(ctx, "payments"); err != nil || again.Rewrapped != 0 || again.Current != 1 {
		t.Fatalf("a repeat = %+v, %v", again, err)
	}

	// The namespace goes back to the first key, which is still allowed, while
	// the key the record is under is not: the record is left, and says why.
	selected.Key = "alias/payments"
	allowed = func(k artifacts.PayloadKey) bool { return k.Key == "alias/payments" }
	res, err = keys.Rewrap(ctx, "payments")
	if err != nil || res.Rewrapped != 0 || len(res.Remaining) != 1 || res.Remaining[0].ID != id || res.Remaining[0].Reason != "KeyNotAllowed" {
		t.Fatalf("Rewrap with the old key not allowed = %+v, %v", res, err)
	}
	if still, _, _ := store.ReadPayloadKey(ctx, "payments", id); still.Key != "alias/other" {
		t.Fatalf("a record that could not move was changed: %+v", still)
	}
}
