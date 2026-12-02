package api_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// sourceRuns answers each source's status read by its id.
type sourceRuns map[string]engine.SourceStatusRead

func (r sourceRuns) StatusRead(_ context.Context, id string) (engine.SourceStatusRead, error) {
	return r[id], nil
}

// TestRestartEventSource_RaisesTheServiceRevision: a restart changes
// nothing of the document but its service revision, which its instances
// are replaced on, and tells its workflow; in place it says so too.
func TestRestartEventSource_RaisesTheServiceRevision(t *testing.T) {
	f := newSourceFixture(t, func(cfg *api.Config) { cfg.SourceStatus = sourceRuns{} })
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	before := len(f.told.started)

	got, err := f.client.RestartEventSource(ctx, connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "restart")
	r := got.Msg.GetEventSource()
	if r.GetServiceRevision() != src.GetServiceRevision()+1 || r.GetRestartRevision() != r.GetServiceRevision() ||
		r.GetInPlaceRevision() != 0 || r.GetJudgingRevision() != src.GetJudgingRevision() || r.GetImage() != src.GetImage() {
		t.Fatalf("restarted: %v", r)
	}
	if len(f.told.started) != before+1 {
		t.Fatalf("the restart told %d workflows", len(f.told.started)-before)
	}

	got, err = f.client.RestartEventSource(ctx, connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders", InPlace: true}))
	must.OKf(t, err, "restart in place")
	if r := got.Msg.GetEventSource(); r.GetInPlaceRevision() != r.GetServiceRevision() || r.GetServiceRevision() != src.GetServiceRevision()+2 {
		t.Fatalf("in place: %v", r)
	}
}

// A restart reads the image again only when asked to: a tag that moved
// changes nothing by itself.
func TestRestartEventSource_RefreshesTheImageOnlyWhenAsked(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	f.create(t, orderSource(""))
	byTag := f.resolver.count("ghcr.io/acme/source:1")
	_, err := f.client.RestartEventSource(ctx, connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "restart")
	if n := f.resolver.count("ghcr.io/acme/source:1"); n != byTag {
		t.Fatalf("a plain restart resolved the tag again (%d times)", n-byTag)
	}
	_, err = f.client.RestartEventSource(ctx, connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders", RefreshImage: true}))
	must.OKf(t, err, "restart --refresh-image")
	if n := f.resolver.count("ghcr.io/acme/source:1"); n != byTag+1 {
		t.Fatalf("--refresh-image resolved the tag %d times; want once", n-byTag)
	}
}

func TestRestartEventSource_Refusals(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	_, err := f.client.RestartEventSource(ctx, connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders"}))
	wantRefusal(t, err, connect.CodeNotFound, "orders")
	src := f.create(t, orderSource(""))
	_, err = f.client.DeleteEventSource(ctx, connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: src.GetId()}))
	must.OKf(t, err, "delete")
	_, err = f.client.RestartEventSource(ctx, connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders"}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonDeleting)
}

// In place is refused while another source's instance waits for a host on
// the same pool: the slot this one frees is not its to take. The refusal
// names the sources that wait, and nothing is written.
func TestInPlace_RefusedWhileAnotherSourceWaitsOnThePool(t *testing.T) {
	runs := sourceRuns{}
	f := newSourceFixture(t, func(cfg *api.Config) {
		cfg.SourceStatus = runs
	})
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	other := orderSource("")
	other.Name = "others"
	waiting := f.create(t, other)
	queue := eventsource.Spec{Revision: 1, Digest: "d1", Queue: "ork-tasks"}
	runs[src.GetId()] = engine.SourceStatusRead{Found: true, Open: true, Carry: eventsource.Carry{Format: 1, Good: &queue, Target: &queue}, CarryRead: true,
		Activities: []engine.SourceActivityRead{{Index: 0, Epoch: 1, Started: true}}}
	runs[waiting.GetId()] = engine.SourceStatusRead{Found: true, Open: true, Carry: eventsource.Carry{Format: 1, Good: &queue, Target: &queue}, CarryRead: true,
		Activities: []engine.SourceActivityRead{{Index: 0, Epoch: 1, ScheduledAt: time.Now().Add(-time.Minute)}}}

	_, err := f.client.RestartEventSource(ctx, connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders", InPlace: true}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonInPlaceRefused)
	if !strings.Contains(err.Error(), "others") {
		t.Fatalf("the refusal does not name the source that waits: %v", err)
	}
	src.Concurrency = 2
	_, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src, InPlace: true}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonInPlaceRefused)
	read, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "get")
	if read.Msg.GetEventSource().GetServiceRevision() != src.GetServiceRevision() {
		t.Fatalf("a refused in-place change was written: %v", read.Msg.GetEventSource())
	}

	// Once nothing waits, the update is applied in place.
	delete(runs, waiting.GetId())
	got, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src, InPlace: true}))
	must.OKf(t, err, "update in place")
	if s := got.Msg.GetEventSource(); s.GetInPlaceRevision() != s.GetServiceRevision() || s.GetServiceRevision() != src.GetServiceRevision()+1 {
		t.Fatalf("%v", s)
	}
}

// An update that changes nothing the container is changes no revision, in
// place or not.
func TestInPlace_AJudgingChangeIsNoRoll(t *testing.T) {
	f := newSourceFixture(t, func(cfg *api.Config) { cfg.SourceStatus = sourceRuns{} })
	src := f.create(t, orderSource(""))
	src.Description = "orders, again"
	got, err := f.client.UpdateEventSource(context.Background(), connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src, InPlace: true}))
	must.OKf(t, err, "update")
	if s := got.Msg.GetEventSource(); s.GetServiceRevision() != src.GetServiceRevision() || s.GetInPlaceRevision() != 0 {
		t.Fatalf("%v", s)
	}
}

// An engine that cannot read what runs sources cannot tell whether another
// source waits, so an in-place change is refused there, never let through.
func TestInPlace_RefusedWhereNothingCanBeRead(t *testing.T) {
	f := newSourceFixture(t, nil)
	f.create(t, orderSource(""))
	_, err := f.client.RestartEventSource(context.Background(), connect.NewRequest(&orkstackv1.RestartEventSourceRequest{Name: "orders", InPlace: true}))
	wantRefusal(t, err, connect.CodeUnavailable, "nothing was written")
}
