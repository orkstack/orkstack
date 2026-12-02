package api_test

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// reports answers every listing with its rows after the cursor, and keeps
// what it was asked.
type reports struct {
	asked []engine.HandoverScope
	rows  []string
}

func (r *reports) Report(_ context.Context, scope engine.HandoverScope) (engine.HandoverReport, error) {
	r.asked = append(r.asked, scope)
	out := engine.HandoverReport{}
	for _, name := range r.rows {
		if name > scope.After && len(out.Rows) < scope.Size {
			out.Rows = append(out.Rows, &orkstackv1.EventSourceHandoverRow{Namespace: "default", Name: name})
			out.Next = name
		}
	}
	if len(out.Rows) < scope.Size {
		out.Next = ""
	}
	return out, nil
}

func TestListEventSourceHandovers_ScopedAndPaged(t *testing.T) {
	r := &reports{rows: []string{"a", "b", "c"}}
	f := newSourceFixture(t, func(cfg *api.Config) { cfg.SourceHandovers = r })
	ctx := context.Background()
	first, err := f.client.ListEventSourceHandovers(ctx, connect.NewRequest(&orkstackv1.ListEventSourceHandoversRequest{PageSize: 2, Release: "v1"}))
	must.OKf(t, err, "first page")
	if len(first.Msg.GetRows()) != 2 || first.Msg.GetNextPageToken() == "" {
		t.Fatalf("%v", first.Msg)
	}
	if got := r.asked[0]; got.Namespace != "default" || got.All || got.Release != "v1" || got.Size != 2 {
		t.Fatalf("asked %+v", got)
	}
	rest, err := f.client.ListEventSourceHandovers(ctx, connect.NewRequest(&orkstackv1.ListEventSourceHandoversRequest{PageSize: 2, PageToken: first.Msg.GetNextPageToken()}))
	must.OKf(t, err, "second page")
	if len(rest.Msg.GetRows()) != 1 || rest.Msg.GetRows()[0].GetName() != "c" || rest.Msg.GetNextPageToken() != "" {
		t.Fatalf("%v", rest.Msg)
	}
	_, err = f.client.ListEventSourceHandovers(ctx, connect.NewRequest(&orkstackv1.ListEventSourceHandoversRequest{PageSize: 101}))
	wantRefusal(t, err, connect.CodeInvalidArgument, "page_size")
}

// Every namespace's sources are listed only where authentication is
// enforced, and never filtered to what one caller may read.
func TestListEventSourceHandovers_EveryNamespaceNeedsEnforcement(t *testing.T) {
	r := &reports{}
	f := newSourceFixture(t, func(cfg *api.Config) { cfg.SourceHandovers = r })
	_, err := f.client.ListEventSourceHandovers(context.Background(), connect.NewRequest(&orkstackv1.ListEventSourceHandoversRequest{AllNamespaces: true}))
	wantRefusal(t, err, connect.CodePermissionDenied, "enforces authentication")
	if len(r.asked) != 0 {
		t.Fatalf("a refused request was answered: %+v", r.asked)
	}
	_, err = f.client.ListEventSourceHandovers(context.Background(), connect.NewRequest(&orkstackv1.ListEventSourceHandoversRequest{AllNamespaces: true, Namespace: "default"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument && connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("a namespace and every namespace together: %v", err)
	}
}
