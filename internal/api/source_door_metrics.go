package api

import (
	"context"
	"strings"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
)

// doorRPCs are the host service's RPCs by the short names its metrics use
// (events/09 §3).
var doorRPCs = map[string]string{
	orkstackv1connect.EventSourceHostServiceConfirmInstanceProcedure:         "confirm",
	orkstackv1connect.EventSourceHostServiceReportInstanceProcedure:          "report",
	orkstackv1connect.EventSourceHostServiceOfferMessageProcedure:            "offer",
	orkstackv1connect.EventSourceHostServiceStartMessageRunProcedure:         "start",
	orkstackv1connect.EventSourceHostServiceProbeEventSourceProcedure:        "probe",
	orkstackv1connect.EventSourceHostServiceRequestEventSourcePauseProcedure: "pause",
}

// doorResponse is every response of the host service.
type doorResponse interface{ GetAnswer() *orkstackv1.DoorAnswer }

// doorCounter counts each answered call of the host service by its RPC and
// its answer's disposition (ork.deployment.event_source.door.requests) and
// times it. A call refused with an error, a caller that may not call at all
// or a request that is not one, counts as refused.
func (s *Service) doorCounter() connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			began := time.Now()
			resp, err := next(ctx, req)
			if rpc, ok := doorRPCs[req.Spec().Procedure]; ok && s.eventSourceMetrics != nil {
				s.eventSourceMetrics.Door(ctx, rpc, doorDisposition(resp, err), time.Since(began))
			}
			return resp, err
		}
	}
}

// doorDisposition is the metric's name of resp's disposition.
func doorDisposition(resp connect.AnyResponse, err error) string {
	if err != nil || resp == nil {
		return "refused"
	}
	a, ok := resp.Any().(doorResponse)
	if !ok {
		return "refused"
	}
	return strings.ToLower(strings.TrimPrefix(a.GetAnswer().GetDisposition().String(), "DISPOSITION_"))
}
