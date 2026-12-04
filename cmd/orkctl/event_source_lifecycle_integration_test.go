//go:build integration

package main

import (
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
)

// The event-source rows of docs/EVENT_SOURCES.md that the Bash fixture can
// prove (events spec 11 §4), on one eventSourceStack: real engines, real
// source hosts, real containers. Each subtest names the row it proves; they
// share the stack because bringing one up is most of a row's time, and each
// uses a source of its own so none reads another's receipts.

func TestIntegration_EventSources_OnTheBashFixture(t *testing.T) {
	s := newEventSourceStack(t, "lifecycle", sourceStackSpec{})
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
		s.MustCLI("event-source", "delete", "orders")
		s.AwaitContainers(id, 0)
		if _, _, code := s.CLI("event-source", "get", "orders"); code == 0 {
			t.Fatal("orders is still read after its delete")
		}
		// The other source runs on: a delete touches its own source only.
		if st := s.Source("mapped").GetStatus(); st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE {
			t.Fatalf("mapped reads %v after another source's delete", st)
		}
	})
}
