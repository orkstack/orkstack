package api_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/triggers"
)

// binderOf is what a schedule or trigger shows as its binder.
type binderOf interface {
	GetCreatedBy() string
	GetCreatedByVerified() bool
}

func wantBinder(t *testing.T, where string, got binderOf, who string, verified bool) {
	t.Helper()
	if got.GetCreatedBy() != who || got.GetCreatedByVerified() != verified {
		t.Fatalf("%s shows binder %q verified=%v, want %q verified=%v",
			where, got.GetCreatedBy(), got.GetCreatedByVerified(), who, verified)
	}
}

// TestSchedule_ShowsItsBinder: a schedule shows the binder its record holds
// for what the cluster submits, on every read and whoever reads it; a save
// that rebinds moves it, and an asserted binder is never shown as verified.
func TestSchedule_ShowsItsBinder(t *testing.T) {
	h := newBindingHarness(t)
	created, err := h.svc.CreateSchedule(as("user:corp:alice"), connect.NewRequest(&orkstackv1.CreateScheduleRequest{
		Name: "nightly", OrkflowName: "hello-ork", Spec: dailySpec(), Input: input(t, "a")}))
	must.OK(t, err)
	wantBinder(t, "the create's answer", created.Msg.GetSchedule(), "user:corp:alice", true)

	get := func(ctx context.Context) *orkstackv1.Schedule {
		t.Helper()
		got, err := h.svc.GetSchedule(ctx, connect.NewRequest(&orkstackv1.GetScheduleRequest{Name: "nightly"}))
		must.OK(t, err)
		return got.Msg.GetSchedule()
	}
	// The reader is never the binder.
	wantBinder(t, "a get by another caller", get(as("user:corp:mallory")), "user:corp:alice", true)

	h.now = h.now.Add(time.Hour)
	_, err = h.svc.UpdateSchedule(as("user:corp:bob"), connect.NewRequest(&orkstackv1.UpdateScheduleRequest{
		Name: "nightly", Spec: dailySpec(), Input: input(t, "a"), Description: "same submission"}))
	must.OK(t, err)
	wantBinder(t, "a get after a save that rebinds nothing", get(context.Background()), "user:corp:alice", true)

	updated, err := h.svc.UpdateSchedule(as("user:corp:bob"), connect.NewRequest(&orkstackv1.UpdateScheduleRequest{
		Name: "nightly", Spec: dailySpec(), Input: input(t, "b")}))
	must.OK(t, err)
	wantBinder(t, "the rebinding update's answer", updated.Msg.GetSchedule(), "user:corp:bob", true)
	wantBinder(t, "a get after the rebind", get(context.Background()), "user:corp:bob", true)

	list, err := h.svc.ListSchedules(context.Background(), connect.NewRequest(&orkstackv1.ListSchedulesRequest{}))
	must.OK(t, err)
	if len(list.Msg.GetSchedules()) != 1 {
		t.Fatalf("list = %v", list.Msg.GetSchedules())
	}
	wantBinder(t, "the list row", list.Msg.GetSchedules()[0], "user:corp:bob", true)

	// An asserted save is shown as asserted.
	req := connect.NewRequest(&orkstackv1.CreateScheduleRequest{Name: "hourly", OrkflowName: "hello-ork", Spec: dailySpec()})
	req.Header().Set(authn.PrincipalHeader, "gateway-says-carol")
	asserted, err := h.svc.CreateSchedule(context.Background(), req)
	must.OK(t, err)
	wantBinder(t, "an asserted create's answer", asserted.Msg.GetSchedule(), "gateway-says-carol", false)
}

// TestTrigger_ShowsItsBinder: a trigger shows the binder its binding holds,
// on create, update and list; the caller of a read is never shown, and an
// asserted binder is never shown as verified.
func TestTrigger_ShowsItsBinder(t *testing.T) {
	store := triggers.NewMemoryStore()
	svc := api.NewService(api.Config{Orkflows: engine.NewMemoryOrkflowStore(), Namespaces: newFakeRegistry(), Triggers: store})
	_, err := svc.ApplyOrkflow(context.Background(), connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)}))
	must.OK(t, err)
	created, err := svc.CreateTrigger(as("user:corp:alice"), connect.NewRequest(&orkstackv1.CreateTriggerRequest{OrkflowName: "hello-ork"}))
	must.OK(t, err)
	wantBinder(t, "the create's answer", created.Msg.GetTrigger(), "user:corp:alice", true)
	id := created.Msg.GetTrigger().GetId()

	updated, err := svc.UpdateTrigger(as("user:corp:bob"), connect.NewRequest(&orkstackv1.UpdateTriggerRequest{Id: id, Description: "hook"}))
	must.OK(t, err)
	wantBinder(t, "an update that rebinds nothing", updated.Msg.GetTrigger(), "user:corp:alice", true)

	updated, err = svc.UpdateTrigger(as("user:corp:bob"), connect.NewRequest(&orkstackv1.UpdateTriggerRequest{Id: id, OrkflowVersion: "0.2.0", Description: "hook"}))
	must.OK(t, err)
	wantBinder(t, "an update that rebinds", updated.Msg.GetTrigger(), "user:corp:bob", true)

	list, err := svc.ListTriggers(as("user:corp:mallory"), connect.NewRequest(&orkstackv1.ListTriggersRequest{}))
	must.OK(t, err)
	if len(list.Msg.GetTriggers()) != 1 {
		t.Fatalf("list = %v", list.Msg.GetTriggers())
	}
	wantBinder(t, "the list row read by another caller", list.Msg.GetTriggers()[0], "user:corp:bob", true)

	req := connect.NewRequest(&orkstackv1.CreateTriggerRequest{OrkflowName: "hello-ork"})
	req.Header().Set(authn.PrincipalHeader, "gateway-says-carol")
	asserted, err := svc.CreateTrigger(context.Background(), req)
	must.OK(t, err)
	wantBinder(t, "an asserted create's answer", asserted.Msg.GetTrigger(), "gateway-says-carol", false)
}

// TestSchedule_TheBinderNeedsOnlyTheRecord: a schedule whose Orkflow cannot
// be read still shows its binder, with no consent and nothing it asks for;
// one whose record cannot be read shows no binder at all, never the reader.
func TestSchedule_TheBinderNeedsOnlyTheRecord(t *testing.T) {
	orkflows := engine.NewMemoryOrkflowStore()
	store, err := artifacts.NewScheduleBindingStore(context.Background(), artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	must.OK(t, err)
	flaky := &flakyBindings{ScheduleBindingStore: store}
	h := &consentHarness{orkflows: orkflows}
	h.scheduleHarness = newScheduleHarnessWith(t, func(cfg *api.Config) { cfg.Orkflows, cfg.ScheduleBindings = orkflows, flaky })
	h.put(t, &orkstackv1.Orkflow{Namespace: "default", Name: "deploy", Version: "1"})
	_, err = h.svc.CreateSchedule(as("user:corp:alice"), connect.NewRequest(&orkstackv1.CreateScheduleRequest{
		Name: "nightly", OrkflowName: "deploy", Spec: dailySpec()}))
	must.OK(t, err)

	must.OK(t, orkflows.Delete(context.Background(), "default", "deploy"))
	s := h.get(t, "nightly")
	wantBinder(t, "a schedule whose Orkflow cannot be read", s, "user:corp:alice", true)
	if s.GetAsksFor() != nil || s.GetConsented() != nil || s.GetConsentStale() {
		t.Fatalf("an unreadable Orkflow shows asks_for = %v consented = %v stale = %v", s.GetAsksFor(), s.GetConsented(), s.GetConsentStale())
	}

	flaky.down = true
	got, err := h.svc.GetSchedule(as("user:corp:mallory"), connect.NewRequest(&orkstackv1.GetScheduleRequest{Name: "nightly"}))
	must.OK(t, err)
	wantBinder(t, "a schedule whose record cannot be read", got.Msg.GetSchedule(), "", false)
}
