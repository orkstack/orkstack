//go:build linux

package orker

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.temporal.io/sdk/worker"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestInstance_SecondAnswerAtStopIsCountedNotTheEnding: a second answer the
// container writes when the stop begins (or any ending) is found by the stop
// sweep, counted as after_end and logged, and never replaces the ending:
// stop, eviction, cordon and the Orker stopping all keep their own ending.
func TestInstance_SecondAnswerAtStopIsCountedNotTheEnding(t *testing.T) {
	for name, tc := range map[string]struct {
		during func(*hostRig, *hosting)
		want   string
	}{
		"stop": {during: func(_ *hostRig, g *hosting) { g.cancel(context.Canceled) }, want: ""},
		"eviction": {during: func(r *hostRig, _ *hosting) {
			r.a.evictInstances(eventsources.ReasonServiceHostUnfit, "its host is not fit")
		}, want: eventsources.ReasonServiceHostUnfit},
		"cordon": {during: func(r *hostRig, _ *hosting) {
			r.a.evictInstances(eventsources.ReasonOrkerCordoned, "this Orker is cordoned")
		}, want: eventsources.ReasonOrkerCordoned},
		"Orker stopping": {during: func(_ *hostRig, g *hosting) { g.cancel(worker.ErrWorkerShutdown) }, want: eventsources.ReasonOrkerStopped},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newHostRig(t)
				meter := &meterRig{}
				r.a.hosting.Observer = meter
				r.rt.secondAnswerOnStop = true
				r.engine.offer = func(int) (*orkstackv1.DoorAnswer, error) {
					return &orkstackv1.DoorAnswer{Disposition: orkstackv1.Disposition_DISPOSITION_WAIT, Cause: "pool"}, nil
				}
				g := r.start()
				time.Sleep(3 * time.Second)
				r.rt.hand("m")
				held := false
				for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
					if in := g.h.running(); in != nil && in.Snapshot().Lanes.Parked > 0 {
						held = true
						break
					}
					time.Sleep(100 * time.Millisecond)
				}
				if !held {
					t.Fatal("the message was never held")
				}
				tc.during(r, g)
				e := g.ends()
				if e.Reason != tc.want {
					t.Fatalf("ending = %+v, want reason %q unchanged by the after-end finding", e, tc.want)
				}
				meter.mu.Lock()
				defer meter.mu.Unlock()
				if !slices.Contains(meter.errs, "after_end") {
					t.Fatalf("errors %v; want the second answer counted as after_end", meter.errs)
				}
			})
		})
	}
}

// TestHostEventSource_AfterEndWarningGoesToTheNamespacesLogger: a violation
// found once the lanes have ended is a namespace-bearing record. It goes to
// the logger the confirmation's telemetry selection routed to its sink, with
// the instance's own attributes and the bounded detail, and not to the
// process logger that feeds the default sink.
func TestHostEventSource_AfterEndWarningGoesToTheNamespacesLogger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newHostRig(t)
		var defaultLog, teamLog bytes.Buffer
		r.a.dispatcher.Logger = slog.New(slog.NewTextHandler(&defaultLog, nil))
		r.engine.telemetry = &orkstackv1.TelemetrySelection{Sink: "team"}
		var routed *orkstackv1.TelemetrySelection
		r.a.hosting.InstanceLog = func(sel *orkstackv1.TelemetrySelection) *slog.Logger {
			routed = sel
			return slog.New(slog.NewTextHandler(&teamLog, nil))
		}
		meter := &meterRig{}
		r.a.hosting.Observer = meter
		r.rt.secondAnswerOnStop = true
		r.engine.offer = func(int) (*orkstackv1.DoorAnswer, error) {
			return &orkstackv1.DoorAnswer{Disposition: orkstackv1.Disposition_DISPOSITION_WAIT, Cause: "pool"}, nil
		}
		g := r.start()
		time.Sleep(3 * time.Second)
		r.rt.hand("m")
		held := false
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
			if in := g.h.running(); in != nil && in.Snapshot().Lanes.Parked > 0 {
				held = true
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !held {
			t.Fatal("the message was never held")
		}
		g.cancel(context.Canceled)
		if e := g.ends(); e.Reason != "" {
			t.Fatalf("ending = %+v, want reason empty, the clean stop", e)
		}
		if routed == nil || routed.GetSink() != "team" {
			t.Fatalf("the instance logger was routed by %v, want the confirmed team sink", routed)
		}
		got := teamLog.String()
		for _, want := range []string{
			"an event source's lane broke the contract after the attempt had ended",
			"namespace=payments", "event_source=orders", "event_source_id=evs-0123456789abcdef",
			"detail=\"lanes/0/empty.json: a second answer to one poll\"",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("the namespace's logger = %q, want it to contain %q", got, want)
			}
		}
		if strings.Contains(defaultLog.String(), "broke the contract after the attempt had ended") ||
			strings.Contains(defaultLog.String(), "a second answer to one poll") {
			t.Errorf("the process logger (default sink) received the after-end warning:\n%s", defaultLog.String())
		}
		meter.mu.Lock()
		defer meter.mu.Unlock()
		if !slices.Contains(meter.errs, "after_end") {
			t.Fatalf("errors %v; want after_end counted", meter.errs)
		}
	})
}
