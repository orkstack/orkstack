package artifacts

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/triggers"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// One webhook record over its ceiling (stored by an earlier release; the
// writers refuse one now) stops the list people read, naming which record it
// is so an operator can remove it. The delivery listing is not stopped by it:
// it would refuse every event's delivery, and with it the archiving of runs
// that wait for their webhooks. It skips that one record, and logs its id
// each time, so every other subscriber is still delivered to.
func TestWebhookStore_AnOversizedRecordStopsTheListButNotDelivery(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	kept, err := store.Register(ctx, webhooks.Registration{URL: "https://example.com/hook"})
	if err != nil {
		t.Fatal(err)
	}
	const id = "wh-0123456789abcdef"
	key, err := webhookKey(id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("w"), MaxWebhookBytes+1)); err != nil {
		t.Fatal(err)
	}

	hooks, err := store.List(ctx)
	if !errors.Is(err, ErrObjectTooLarge) || hooks != nil {
		t.Fatalf("List = %v, %v; want ErrObjectTooLarge and no partial list", hooks, err)
	}
	if want := "webhook " + id + " is larger than"; !strings.Contains(err.Error(), want) {
		t.Fatalf("List error %q does not say %q", err, want)
	}

	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	hooks, err = store.ListForDelivery(ctx)
	if err != nil {
		t.Fatalf("ListForDelivery = %v; want the readable subscriptions", err)
	}
	if len(hooks) != 1 || hooks[0].ID != kept.ID || hooks[0].Secret == "" {
		t.Fatalf("ListForDelivery = %+v; want only %s, with its secret", hooks, kept.ID)
	}
	if line := logged.String(); !strings.Contains(line, "webhook record skipped") || !strings.Contains(line, id) {
		t.Fatalf("log %q does not name the skipped webhook %s", line, id)
	}
}

// The lookup of one subscription for delivery (an attempt, its settling, a
// redelivery) never reads an oversized record as a deleted one: the fan-out
// skips it, but a lookup by its id fails with the record's size, so a
// delivery to it is retried as unavailable and never ended as "deleted".
func TestWebhookStore_ALookupOfAnOversizedRecordIsAnErrorNotAbsence(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	kept, err := store.Register(ctx, webhooks.Registration{URL: "https://example.com/hook"})
	if err != nil {
		t.Fatal(err)
	}
	const id = "wh-0123456789abcdef"
	key, err := webhookKey(id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("w"), MaxWebhookBytes+1)); err != nil {
		t.Fatal(err)
	}
	registry := webhooks.NewDurableRegistry(store)
	hook, found, err := registry.LookupForDelivery(ctx, id)
	if !errors.Is(err, ErrObjectTooLarge) || found || !strings.Contains(err.Error(), id) {
		t.Fatalf("LookupForDelivery(%s) = %v, %v; want ErrObjectTooLarge naming it", id, found, err)
	}
	if hook.Secret != "" {
		t.Fatal("a failed lookup returned a secret")
	}
	hook, found, err = registry.LookupForDelivery(ctx, kept.ID)
	if err != nil || !found || hook.Secret == "" {
		t.Fatalf("LookupForDelivery(%s) = %v, %v (secret set: %v); want it with its secret", kept.ID, found, err, hook.Secret != "")
	}
	if _, found, err := registry.LookupForDelivery(ctx, "wh-ffffffffffffffff"); err != nil || found {
		t.Fatalf("LookupForDelivery of no record = %v, %v; want absent", found, err)
	}
}

// A store fault other than a record's size still fails the delivery listing:
// a partial list there would silently drop subscribers.
func TestWebhookStore_ADeliveryListFailsOnAnUnreadableRecord(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	key, err := webhookKey("wh-0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.b.put(ctx, key, "application/json", []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	if hooks, err := store.ListForDelivery(ctx); err == nil || hooks != nil {
		t.Fatalf("ListForDelivery = %v, %v; want an error and no partial list", hooks, err)
	}
}

// A webhook or trigger record is read under MaxWebhookBytes / MaxTriggerBytes,
// so its writers refuse one over it: a stored record nothing could read back
// would stop every list of its kind, and could not be deleted through the API.
func TestWebhookStore_WritersRefuseARecordOverMaxWebhookBytes(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	long := "https://example.com/" + strings.Repeat("a", MaxWebhookBytes)
	if _, err := store.Register(ctx, webhooks.Registration{URL: long}); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("Register with a %d-byte URL = %v, want ErrObjectTooLarge", len(long), err)
	}
	hook, err := store.Register(ctx, webhooks.Registration{URL: "https://example.com/hook"})
	if err != nil {
		t.Fatal(err)
	}
	_, found, err := store.Update(ctx, hook.ID, func(w *webhooks.Webhook) error { w.URL = long; return nil })
	if !errors.Is(err, ErrObjectTooLarge) || !found {
		t.Fatalf("Update to a %d-byte URL = found %v, %v; want ErrObjectTooLarge", len(long), found, err)
	}
	if list, err := store.ListForDelivery(ctx); err != nil || len(list) != 1 || list[0].URL != "https://example.com/hook" {
		t.Fatalf("after the refusals the store holds %v, %v; want the one unchanged webhook", list, err)
	}
}

// A record that is already over the ceiling (written by an earlier release) is
// removed by its delete, which is what unblocks every list it stops.
func TestWebhookStore_AnOversizedRecordCanBeDeleted(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const id = "wh-0123456789abcdef"
	key, _ := webhookKey(id)
	if _, err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("w"), MaxWebhookBytes+1)); err != nil {
		t.Fatal(err)
	}
	if deleted, err := store.Delete(ctx, id); err != nil || !deleted {
		t.Fatalf("Delete of an oversized record = %v, %v; want it removed", deleted, err)
	}
	if list, err := store.ListForDelivery(ctx); err != nil || len(list) != 0 {
		t.Fatalf("after the delete the list is %v, %v", list, err)
	}
}

func TestTriggerStore_CreateRefusesARecordOverMaxTriggerBytes(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalTriggerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	reg := triggers.Registration{Namespace: "default", OrkflowName: "flow", Description: strings.Repeat("d", MaxTriggerBytes)}
	if _, _, err := store.Create(ctx, reg); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("Create with a %d-byte description = %v, want ErrObjectTooLarge", len(reg.Description), err)
	}
	reg.Description = "ok"
	if _, _, err := store.Create(ctx, reg); err != nil {
		t.Fatalf("Create within the ceiling: %v", err)
	}
}

func TestTriggerStore_UpdateRefusesARecordOverMaxTriggerBytes(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalTriggerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	trigger, _, err := store.Create(ctx, triggers.Registration{Namespace: "default", OrkflowName: "flow"})
	if err != nil {
		t.Fatal(err)
	}
	_, found, err := store.Update(ctx, trigger.ID, "default", func(tr *triggers.Trigger) error {
		tr.Description = strings.Repeat("d", MaxTriggerBytes)
		return nil
	})
	if !errors.Is(err, ErrObjectTooLarge) || !found {
		t.Fatalf("Update to a record over the ceiling = found %v, %v; want ErrObjectTooLarge", found, err)
	}
	if list, err := store.List(ctx, "default", ""); err != nil || len(list) != 1 || list[0].Description != "" {
		t.Fatalf("after the refusal the store holds %v, %v; want the one unchanged trigger", list, err)
	}
}

// A trigger record already over the ceiling (written by an earlier release)
// stops every list of triggers, and is removed by its delete, but only from
// its own namespace: the delete reads the record's namespace from its first
// bytes, where every release has written it, and a delete from another
// namespace is answered as absent, exactly as for a readable record. A record
// whose namespace is not in those bytes is deleted from no namespace: it is
// refused explicitly, naming it, and stays for an operator to remove.
func TestTriggerStore_AnOversizedRecordIsDeletedOnlyFromItsNamespace(t *testing.T) {
	const id = "trg-0123456789abcdef"
	recordOf := func(t *testing.T, namespace string) []byte {
		t.Helper()
		raw, err := marshalTriggerRecord(triggers.Trigger{
			ID: id, Namespace: namespace, OrkflowName: "flow",
			Description: strings.Repeat("d", MaxTriggerBytes+1),
			SecretSalt:  []byte{1}, SecretHash: []byte{2},
		})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	tests := []struct {
		name        string
		body        func(t *testing.T) []byte
		namespace   string
		wantDeleted bool
		wantErr     error
	}{
		{name: "its own namespace", body: func(t *testing.T) []byte { return recordOf(t, "team_b") },
			namespace: "team_b", wantDeleted: true},
		{name: "another namespace", body: func(t *testing.T) []byte { return recordOf(t, "team_b") },
			namespace: "team_a"},
		{name: "a namespace that prefixes its own", body: func(t *testing.T) []byte { return recordOf(t, "team_b") },
			namespace: "team"},
		{name: "no namespace in its first bytes", body: func(*testing.T) []byte {
			return bytes.Repeat([]byte("t"), MaxTriggerBytes+1)
		}, namespace: "default", wantErr: ErrObjectTooLarge},
		{name: "the namespace after a member too long to read", body: func(*testing.T) []byte {
			return []byte(`{"id":"` + id + `","description":"` + strings.Repeat("d", MaxTriggerBytes) + `","namespace":"team_b"}`)
		}, namespace: "team_b", wantErr: ErrObjectTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store, err := NewLocalTriggerStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			key, err := triggerKey(id)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.b.put(ctx, key, "application/json", tt.body(t)); err != nil {
				t.Fatal(err)
			}
			if _, err := store.List(ctx, "team_b", ""); !errors.Is(err, ErrObjectTooLarge) || !strings.Contains(err.Error(), "trigger "+id+" is larger than") {
				t.Fatalf("List = %v; want ErrObjectTooLarge naming the trigger %s", err, id)
			}
			deleted, err := store.Delete(ctx, id, tt.namespace)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) || deleted || !strings.Contains(err.Error(), id) {
					t.Fatalf("Delete from %q = %v, %v; want %v naming %s", tt.namespace, deleted, err, tt.wantErr, id)
				}
			} else if err != nil || deleted != tt.wantDeleted {
				t.Fatalf("Delete from %q = %v, %v; want %v, nil", tt.namespace, deleted, err, tt.wantDeleted)
			}
			_, err = store.b.head(ctx, key)
			if gone := errors.Is(err, errBlobNotFound); gone != tt.wantDeleted {
				t.Fatalf("after the delete from %q the record is gone=%v (%v); want gone=%v", tt.namespace, gone, err, tt.wantDeleted)
			}
		})
	}
}
