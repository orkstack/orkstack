//go:build integration

package main

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
)

// The event-source rows of docs/EVENT_SOURCES.md that the Bash fixture can
// prove (events spec 11 §4), on one eventSourceStack: real engines, real
// source hosts, real containers. Each subtest names the row it proves; they
// share the stack because bringing one up is most of a row's time, and each
// uses a source of its own so none reads another's receipts.

func TestIntegration_EventSources_OnTheBashFixture(t *testing.T) {
	// The engines export their metrics on their admin listeners, so the
	// state gauges are read as an operator's scraper reads them.
	s := newEventSourceStack(t, "lifecycle", sourceStackSpec{engineEnv: []string{"OTEL_METRICS_EXPORTER=prometheus"}})
	s.ApplyEcho("on-message")
	s.Apply("on-order", sourcestack.OrderOrkflowYAML)
	accepted := func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
	}

	// ReceiptsAndStatus, then DuplicateIsCheap on the same source.
	id := s.CreateSource("orders", "on-message", "instances: 1\n")
	t.Run("ReceiptsAndStatus", func(t *testing.T) {
		st := s.AwaitState("orders", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE).GetStatus()
		if st.GetInstancesReady() != 1 || st.GetDelivery() != orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_LEAST_ONCE {
			t.Fatalf("status %v; want one instance ready, at-least-once", st)
		}
		c := s.AwaitContainers(id, 1)[0]
		s.Publish(c, "m1", "hello")
		r := s.AwaitReceipt("orders", "m1 accepted", accepted)
		run := s.AwaitRun(r.GetRunId())
		o := run.GetOrigin()
		if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || o.GetKind() != orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_EVENT_SOURCE ||
			o.GetId() != id || o.GetReference() != "dir:m1" {
			t.Fatalf("run %v, origin %v; want SUCCEEDED from source %s, reference dir:m1", run.GetStatus(), o, id)
		}
		if r.GetEventSourceId() != id || r.GetEventSourceName() != "orders" || r.GetBodyBytes() != 5 || r.GetDeliveryCount() != 1 {
			t.Fatalf("receipt %v", r)
		}
		// The one consuming source reads active on every engine's twin.
		awaitSourceStates(s, "one source active", 1)
	})
	t.Run("DuplicateIsCheap", func(t *testing.T) {
		c := s.AwaitContainers(id, 1)[0]
		s.Publish(c, "m1", "hello")
		s.AwaitReceipt("orders", "m1 again is a duplicate", func(r *orkstackv1.Receipt) bool {
			return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DUPLICATE && r.GetMessageId() == "dir:m1"
		})
		// The positive control after the duplicate: a new message still
		// starts its run, so the duplicate's window saw a source at work.
		s.Publish(c, "m2", "world")
		s.AwaitReceipt("orders", "m2 accepted", func(r *orkstackv1.Receipt) bool { return accepted(r) && r.GetMessageId() == "dir:m2" })
		if n := s.Outcomes("orders"); n[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] != 2 {
			t.Fatalf("receipts %v; want m1 and m2 accepted once each", n)
		}
	})

	t.Run("MappedInputsAndMatch", func(t *testing.T) {
		mid := s.CreateSource("mapped", "on-order", sourcestack.MappedSourceKeys)
		c := s.AwaitContainers(mid, 1)[0]
		s.Publish(c, "skip", `{"kind":"deleted","id":"o-0"}`)
		s.AwaitReceipt("mapped", "a deletion is filtered", func(r *orkstackv1.Receipt) bool {
			return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_FILTERED && r.GetRunId() == ""
		})
		s.Publish(c, "take", `{"kind":"created","id":"o-1"}`)
		r := s.AwaitReceipt("mapped", "a creation is accepted", accepted)
		run := s.AwaitRun(r.GetRunId())
		if got := run.GetInput().GetData().GetFields()["order"].GetStringValue(); got != "o-1" || run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatalf("run %v with order %q; want SUCCEEDED with o-1", run.GetStatus(), got)
		}
		if n := s.Outcomes("mapped"); n[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] != 1 || n[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_FILTERED] != 1 {
			t.Fatalf("receipts %v; want one accepted and one filtered", n)
		}
	})

	t.Run("PauseResumeConverges", func(t *testing.T) {
		s.MustCLI("event-source", "pause", "orders", "--reason", "a test pauses it")
		st := s.AwaitState("orders", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED)
		if st.GetEventSource().GetPause().GetCause() != orkstackv1.PauseCause_PAUSE_CAUSE_OPERATOR {
			t.Fatalf("pause %v; want the operator's", st.GetEventSource().GetPause())
		}
		s.AwaitContainers(id, 0)
		s.MustCLI("event-source", "resume", "orders")
		s.AwaitState("orders", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)
		c := s.AwaitContainers(id, 1)[0]
		s.Publish(c, "m3", "again")
		s.AwaitReceipt("orders", "m3 accepted after the resume", func(r *orkstackv1.Receipt) bool { return accepted(r) && r.GetMessageId() == "dir:m3" })
	})

	t.Run("DeleteConverges", func(t *testing.T) {
		// The positive control: both sources count before the delete.
		awaitSourceStates(s, "two sources active", 2)
		s.MustCLI("event-source", "delete", "orders")
		s.AwaitContainers(id, 0)
		if _, _, code := s.CLI("event-source", "get", "orders"); code == 0 {
			t.Fatal("orders is still read after its delete")
		}
		// The other source runs on: a delete touches its own source only.
		if st := s.Source("mapped").GetStatus(); st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE {
			t.Fatalf("mapped reads %v after another source's delete", st)
		}
		// The removed source counts in no state and no why: only mapped is left.
		awaitSourceStates(s, "only mapped active", 1)
	})
}

// awaitSourceStates waits until every engine's /metrics reads active sources
// active in ork.deployment.event_source.state, no source in any other state,
// and no source in ork.deployment.event_source.sources_unapplied.
func awaitSourceStates(s *eventSourceStack, what string, active float64) {
	s.Await(what, func() (bool, string) {
		for _, name := range s.EngineNames() {
			states, err := sumByLabel(s.Engine(name).Admin, "ork_deployment_event_source_state", "ork_event_source_state")
			if err != nil {
				return false, fmt.Sprintf("%s: %v", name, err)
			}
			whys, err := sumByLabel(s.Engine(name).Admin, "ork_deployment_event_source_sources_unapplied", "ork_event_source_unapplied_why")
			if err != nil {
				return false, fmt.Sprintf("%s: %v", name, err)
			}
			if len(states) == 0 || len(whys) == 0 {
				return false, fmt.Sprintf("%s exports no state series yet", name)
			}
			for state, n := range states {
				want := 0.0
				if state == "active" {
					want = active
				}
				if n != want {
					return false, fmt.Sprintf("%s: state %s = %v, want %v (states %v)", name, state, n, want, states)
				}
			}
			for why, n := range whys {
				if n != 0 {
					return false, fmt.Sprintf("%s: sources_unapplied %s = %v, want 0", name, why, n)
				}
			}
		}
		return true, ""
	})
}

// sumByLabel reads family from the admin listener at admin and sums its
// samples by the value of label.
func sumByLabel(admin, family, label string) (map[string]float64, error) {
	c := &http.Client{Timeout: 10 * time.Second}
	resp, err := c.Get("http://" + admin + "/metrics")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /metrics: %s", resp.Status)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	out := map[string]float64{}
	for _, line := range strings.Split(string(body), "\n") {
		if !strings.HasPrefix(line, family+"{") {
			continue
		}
		labels, value, ok := strings.Cut(strings.TrimPrefix(line, family+"{"), "} ")
		if !ok {
			return nil, fmt.Errorf("unreadable sample %q", line)
		}
		_, rest, found := strings.Cut(labels, label+"=\"")
		if !found {
			return nil, fmt.Errorf("sample %q has no %s", line, label)
		}
		key, _, _ := strings.Cut(rest, "\"")
		n, err := strconv.ParseFloat(strings.Fields(value)[0], 64)
		if err != nil {
			return nil, fmt.Errorf("sample %q: %w", line, err)
		}
		out[key] += n
	}
	return out, nil
}
