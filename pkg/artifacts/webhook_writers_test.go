package artifacts

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/pkg/triggers"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// One webhook record over its ceiling stops every list of the webhooks (a
// partial list would silently drop subscribers), and the error names which
// record it is, so an operator can remove it.
func TestWebhookStore_AnOversizedRecordIsNamedWhereItStopsTheList(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalWebhookStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const id = "wh-0123456789abcdef"
	key, err := webhookKey(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("w"), MaxWebhookBytes+1)); err != nil {
		t.Fatal(err)
	}
	for name, list := range map[string]func(context.Context) ([]webhooks.Webhook, error){
		"List": store.List, "ListForDelivery": store.ListForDelivery,
	} {
		hooks, err := list(ctx)
		if !errors.Is(err, ErrObjectTooLarge) || hooks != nil {
			t.Fatalf("%s = %v, %v; want ErrObjectTooLarge and no partial list", name, hooks, err)
		}
		if want := "webhook " + id + " is larger than"; !strings.Contains(err.Error(), want) {
			t.Fatalf("%s error %q does not say %q", name, err, want)
		}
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
	if err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("w"), MaxWebhookBytes+1)); err != nil {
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
// is removed by its delete: its namespace cannot be read from it, and an id is
// not confidential, so the delete does not ask. One such record stops every
// list of triggers.
func TestTriggerStore_AnOversizedRecordCanBeDeleted(t *testing.T) {
	ctx := context.Background()
	store, err := NewLocalTriggerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const id = "trg-0123456789abcdef"
	key, err := triggerKey(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.b.put(ctx, key, "application/json", bytes.Repeat([]byte("t"), MaxTriggerBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.List(ctx, "default", ""); !errors.Is(err, ErrObjectTooLarge) || !strings.Contains(err.Error(), "trigger "+id+" is larger than") {
		t.Fatalf("List = %v; want ErrObjectTooLarge naming the trigger %s", err, id)
	}
	if deleted, err := store.Delete(ctx, id, "default"); err != nil || !deleted {
		t.Fatalf("Delete of an oversized record = %v, %v; want it removed", deleted, err)
	}
	if list, err := store.List(ctx, "default", ""); err != nil || len(list) != 0 {
		t.Fatalf("after the delete the list is %v, %v", list, err)
	}
}
