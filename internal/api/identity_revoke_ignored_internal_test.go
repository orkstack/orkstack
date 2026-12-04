package api

import (
	"context"
	"errors"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/internal/telemetry"
)

// statusOf answers a source's status read with read, or with err.
type statusOf struct {
	read  engine.SourceStatusRead
	err   error
	reads int
}

func (s *statusOf) StatusRead(context.Context, string) (engine.SourceStatusRead, error) {
	s.reads++
	return s.read, s.err
}

// TestMintInstance_ARevokeNoSlotRunsIsNotRelayed: before a revoke the mint
// answered is relayed, the workflow's memo is read for that check alone; a
// revoke of a digest and save that no slot or replacement runs is not
// relayed and is counted under the source's pool (a slot's digest with
// another save, or its save with another digest, is not the same); and one a
// slot or a replacement runs, one whose memo cannot be read, one of a
// workflow that is not open or not there, and one whose memo names no slot
// yet are relayed as before. The mint's answer is IDENTITY_REVOKED
// in every case.
func TestMintInstance_ARevokeNoSlotRunsIsNotRelayed(t *testing.T) {
	slot := func(digest, save string) eventsource.SlotMemo {
		return eventsource.SlotMemo{Current: eventsource.SlotEpoch{Digest: digest, AdmissionSave: save}}
	}
	for name, tc := range map[string]struct {
		read    func(digest string) engine.SourceStatusRead
		err     error
		relayed bool
	}{
		"a slot runs it": {read: func(d string) engine.SourceStatusRead {
			return engine.SourceStatusRead{Found: true, Open: true, Now: eventsource.Now{Slots: map[int32]eventsource.SlotMemo{0: slot("other", "save-0"), 1: slot(d, "save-1")}}}
		}, relayed: true},
		"a replacement runs it": {read: func(d string) engine.SourceStatusRead {
			s := slot("other", "save-0")
			s.Replacement = &eventsource.SlotEpoch{Digest: d, AdmissionSave: "save-1"}
			return engine.SourceStatusRead{Found: true, Open: true, Now: eventsource.Now{Slots: map[int32]eventsource.SlotMemo{0: s}}}
		}, relayed: true},
		"no slot runs it": {read: func(d string) engine.SourceStatusRead {
			return engine.SourceStatusRead{Found: true, Open: true, Now: eventsource.Now{Slots: map[int32]eventsource.SlotMemo{0: slot(d, "save-0"), 1: slot("other", "save-1")}}}
		}},
		"the memo cannot be read": {read: func(string) engine.SourceStatusRead { return engine.SourceStatusRead{} }, err: errors.New("frontend down"), relayed: true},
		"the workflow is not open": {read: func(d string) engine.SourceStatusRead {
			return engine.SourceStatusRead{Found: true, Now: eventsource.Now{Slots: map[int32]eventsource.SlotMemo{0: slot("other", "save-0")}}}
		}, relayed: true},
		"the source has no workflow": {read: func(string) engine.SourceStatusRead { return engine.SourceStatusRead{} }, relayed: true},
		"its memo names no slot yet": {read: func(string) engine.SourceStatusRead {
			return engine.SourceStatusRead{Found: true, Open: true}
		}, relayed: true},
	} {
		t.Run(name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { _ = meter.Shutdown(context.Background()) })
			w := newInstanceMintWorld(t)
			w.still.policy.Audiences = nil
			status := &statusOf{read: tc.read(w.digest), err: tc.err}
			w.service.sourceStatusOf = status
			w.service.eventSourceMetrics = telemetry.NewEventSourceEngineMetrics(&telemetry.Providers{Meter: meter}, nil, nil)

			if _, err := w.mint(asHost(hostOrker), w.request()); err == nil {
				t.Fatal("a revoked save was issued tokens")
			}
			if status.reads != 1 {
				t.Fatalf("the memo was read %d times for the check; want once", status.reads)
			}
			if got := len(w.relay.revoked); (got == 1) != tc.relayed || got > 1 {
				t.Fatalf("relayed %v; want relayed %t", w.relay.revoked, tc.relayed)
			}
			var rm metricdata.ResourceMetrics
			if err := reader.Collect(context.Background(), &rm); err != nil {
				t.Fatal(err)
			}
			ignored := map[string]int64{}
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.Name != telemetry.EventSourceRevokeIgnoredMetric {
						continue
					}
					for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
						pool, _ := dp.Attributes.Value(telemetry.AttrPool)
						ignored[pool.AsString()] += dp.Value
					}
				}
			}
			if tc.relayed && len(ignored) != 0 || !tc.relayed && (len(ignored) != 1 || ignored["main"] != 1) {
				t.Fatalf("revoke_ignored %v; want %s", ignored, map[bool]string{true: "none", false: "one under pool main"}[tc.relayed])
			}
		})
	}
}
