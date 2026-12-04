package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/telemetry"
)

// doorStub answers an offer ACCEPTED and refuses a confirmation with an error.
type doorStub struct {
	orkstackv1connect.UnimplementedEventSourceHostServiceHandler
}

func (doorStub) OfferMessage(context.Context, *connect.Request[orkstackv1.OfferMessageRequest]) (*connect.Response[orkstackv1.OfferMessageResponse], error) {
	return connect.NewResponse(&orkstackv1.OfferMessageResponse{Answer: &orkstackv1.DoorAnswer{Disposition: orkstackv1.Disposition_DISPOSITION_ACCEPTED}}), nil
}

func (doorStub) ConfirmInstance(context.Context, *connect.Request[orkstackv1.ConfirmInstanceRequest]) (*connect.Response[orkstackv1.ConfirmInstanceResponse], error) {
	return nil, connect.NewError(connect.CodePermissionDenied, errors.New("not this Orker's"))
}

// TestDoorCounter_CountsEachRPCByItsDisposition: every answered call of the
// host service is counted by its RPC and its answer's disposition, a call
// refused with an error as refused, and each is timed.
func TestDoorCounter_CountsEachRPCByItsDisposition(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meter.Shutdown(context.Background()) })
	s := &Service{eventSourceMetrics: telemetry.NewEventSourceEngineMetrics(&telemetry.Providers{Meter: meter}, nil, nil)}
	path, h := orkstackv1connect.NewEventSourceHostServiceHandler(doorStub{}, connect.WithInterceptors(s.doorCounter()))
	mux := http.NewServeMux()
	mux.Handle(path, h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	client := orkstackv1connect.NewEventSourceHostServiceClient(srv.Client(), srv.URL)
	ctx := t.Context()
	for range 2 {
		if _, err := client.OfferMessage(ctx, connect.NewRequest(&orkstackv1.OfferMessageRequest{})); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.ConfirmInstance(ctx, connect.NewRequest(&orkstackv1.ConfirmInstanceRequest{})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("confirm: %v", err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	got := map[[2]string]int64{}
	timed := map[string]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				if m.Name != telemetry.DeploymentEventSourceDoorRequestsMetric {
					continue
				}
				for _, dp := range data.DataPoints {
					rpc, _ := dp.Attributes.Value(telemetry.AttrESDoorRPC)
					disp, _ := dp.Attributes.Value(telemetry.AttrESDoorDisposition)
					got[[2]string{rpc.AsString(), disp.AsString()}] += dp.Value
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					rpc, _ := dp.Attributes.Value(telemetry.AttrESDoorRPC)
					timed[rpc.AsString()] += dp.Count
				}
			}
		}
	}
	want := map[[2]string]int64{{"offer", "accepted"}: 2, {"confirm", "refused"}: 1}
	if len(got) != len(want) || got[[2]string{"offer", "accepted"}] != 2 || got[[2]string{"confirm", "refused"}] != 1 {
		t.Fatalf("door requests %v, want %v", got, want)
	}
	if timed["offer"] != 2 || timed["confirm"] != 1 {
		t.Fatalf("door durations %v, want offer 2 and confirm 1", timed)
	}
}
