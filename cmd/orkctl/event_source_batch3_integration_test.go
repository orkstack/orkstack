//go:build integration

package main

import (
	"context"
	"errors"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// brokerHolds lists what one instance container's broker holds in box
// (ready, held, done, dead): the Bash fixture's broker is a directory.
func brokerHolds(t *testing.T, c sourcestack.Container, box string) []string {
	t.Helper()
	out, err := exec.CommandContext(context.Background(), "docker", "exec", c.ID, "ls", "/tmp/broker/"+box).CombinedOutput()
	if err != nil {
		t.Fatalf("list the broker's %s in %s: %v: %s", box, c.ID, err, out)
	}
	return strings.Fields(string(out))
}

// heldRef is the instance container c runs, as its Orker names it to the
// engine: its attempt from the container's label (sourceID-index-epoch-
// attempt), and the service digest its attempt's confirmation recorded.
func heldRef(t *testing.T, s *eventSourceStack, ns, name string, c sourcestack.Container) *orkstackv1.InstanceRef {
	t.Helper()
	f := strings.Split(c.Instance, "-")
	if len(f) < 4 {
		t.Fatalf("instance label %q is no sourceID-index-epoch-attempt", c.Instance)
	}
	n := len(f)
	index, err1 := strconv.Atoi(f[n-3])
	epoch, err2 := strconv.ParseInt(f[n-2], 10, 64)
	attempt, err3 := strconv.Atoi(f[n-1])
	if err := errors.Join(err1, err2, err3); err != nil {
		t.Fatalf("instance label %q: %v", c.Instance, err)
	}
	id := strings.Join(f[:n-3], "-")
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	store, err := artifacts.NewEventSourceInstanceStore(t.Context(), cfg)
	if err != nil {
		t.Fatalf("%v", err)
	}
	rec, found, err := store.Confirmed(t.Context(), artifacts.InstanceAttempt{SourceID: id, Index: index, Epoch: epoch, Attempt: attempt})
	if err != nil || !found {
		t.Fatalf("the confirmation of %s: found %t, %v", c.Instance, found, err)
	}
	if rec.OrkerID != c.OrkerID {
		t.Fatalf("instance %s was confirmed for Orker %s, runs on %s", c.Instance, rec.OrkerID, c.OrkerID)
	}
	return &orkstackv1.InstanceRef{Namespace: ns, Name: name, EventSourceId: id, Index: int32(index), Epoch: epoch,
		Attempt: int32(attempt), ServiceDigest: rec.ServiceDigest}
}

// hostCall is one RPC of the event-source host service, for one instance.
type hostCall struct {
	rpc  string
	call func(context.Context, orkstackv1connect.EventSourceHostServiceClient, *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error)
}

// hostCalls is every RPC of the host service, each with a well-formed request
// for one forged message, so that only who calls, and for what, can refuse it.
// Each also says whether the answer handed out a spec.
var hostCalls = []hostCall{
	{"ConfirmInstance", func(ctx context.Context, c orkstackv1connect.EventSourceHostServiceClient, in *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error) {
		r, err := c.ConfirmInstance(ctx, connect.NewRequest(&orkstackv1.ConfirmInstanceRequest{Instance: in, WantServiceSpec: true}))
		if err != nil {
			return nil, false, err
		}
		return r.Msg.GetAnswer(), r.Msg.GetService() != nil || r.Msg.GetJudging() != nil, nil
	}},
	{"ReportInstance", func(ctx context.Context, c orkstackv1connect.EventSourceHostServiceClient, in *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error) {
		r, err := c.ReportInstance(ctx, connect.NewRequest(&orkstackv1.ReportInstanceRequest{Instance: in, What: orkstackv1.InstanceReport_INSTANCE_REPORT_HEALTHY}))
		if err != nil {
			return nil, false, err
		}
		return r.Msg.GetAnswer(), r.Msg.GetAnswer().GetJudging() != nil, nil
	}},
	{"OfferMessage", func(ctx context.Context, c orkstackv1connect.EventSourceHostServiceClient, in *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error) {
		r, err := c.OfferMessage(ctx, connect.NewRequest(&orkstackv1.OfferMessageRequest{Instance: in,
			Message: &orkstackv1.MessageEnvelope{Id: "dir:forged"}, DeliveryCount: 1, BodyBytes: 2, BodySha256: strings.Repeat("ab", 32)}))
		if err != nil {
			return nil, false, err
		}
		return r.Msg.GetAnswer(), r.Msg.GetAnswer().GetJudging() != nil, nil
	}},
	{"StartMessageRun", func(ctx context.Context, c orkstackv1connect.EventSourceHostServiceClient, in *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error) {
		r, err := c.StartMessageRun(ctx, connect.NewRequest(&orkstackv1.StartMessageRunRequest{Instance: in,
			Message: &orkstackv1.MessageEnvelope{Id: "dir:forged"}}))
		if err != nil {
			return nil, false, err
		}
		return r.Msg.GetAnswer(), r.Msg.GetAnswer().GetJudging() != nil, nil
	}},
	{"ProbeEventSource", func(ctx context.Context, c orkstackv1connect.EventSourceHostServiceClient, in *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error) {
		r, err := c.ProbeEventSource(ctx, connect.NewRequest(&orkstackv1.ProbeEventSourceRequest{Instance: in}))
		if err != nil {
			return nil, false, err
		}
		return r.Msg.GetAnswer(), r.Msg.GetAnswer().GetJudging() != nil, nil
	}},
	{"RequestEventSourcePause", func(ctx context.Context, c orkstackv1connect.EventSourceHostServiceClient, in *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error) {
		r, err := c.RequestEventSourcePause(ctx, connect.NewRequest(&orkstackv1.RequestEventSourcePauseRequest{Instance: in, Code: eventsources.PauseAllRejected}))
		if err != nil {
			return nil, false, err
		}
		return r.Msg.GetAnswer(), r.Msg.GetAnswer().GetJudging() != nil, nil
	}},
}

// askUntilAnswered calls hc, and again while the engine answers WAIT, as an
// Orker does: the held check reads at most five describes a second for one
// source and one Orker (internal/held), and a burst past that is told to ask
// again. Any other answer, an error or the deadline ends it.
func askUntilAnswered(ctx context.Context, hc hostCall, c orkstackv1connect.EventSourceHostServiceClient, in *orkstackv1.InstanceRef) (*orkstackv1.DoorAnswer, bool, error) {
	pause := 200 * time.Millisecond
	for {
		answer, spec, err := hc.call(ctx, c, in)
		if err != nil || answer.GetDisposition() != orkstackv1.Disposition_DISPOSITION_WAIT {
			return answer, spec, err
		}
		t := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			t.Stop()
			return answer, spec, nil
		case <-t.C:
		}
		pause = min(2*pause, 2*time.Second)
	}
}

// eventSourceRuns counts the runs event sources started.
func eventSourceRuns(t *testing.T, s *eventSourceStack) int {
	t.Helper()
	out := s.MustCLI("run", "list", "--json", "--filter", "origin.kind=EVENT_SOURCE")
	resp := &orkstackv1.ListRunsResponse{}
	if err := api.UnmarshalJSON([]byte(out), resp); err != nil {
		t.Fatalf("run list --json: %v: %s", err, out)
	}
	return len(resp.GetRuns())
}

// TestIntegration_EventSources_Batch3 is slice 8's third batch of events
// spec 11 §4's rows on one stack.
func TestIntegration_EventSources_Batch3(t *testing.T) {
	s := newEventSourceStack(t, "batch3", sourceStackSpec{})
	s.Apply("on-order", sourcestack.OrderOrkflowYAML)
	s.ApplyEcho("on-message")

	// RefusedStartLeavesNothingUnderARun (AGENTS.md C6 B5): a message whose
	// run could not hold what it is started for, here an order with no id
	// for the Orkflow's required input, is never consumed: no run, a
	// REJECTED receipt naming why, and the broker never acknowledges it (it
	// is given back, and dead-lettered at its limit). A well-formed message
	// on the same source is accepted: the control, so the window saw a
	// source at work.
	t.Run("RefusedStartLeavesNothingUnderARun", func(t *testing.T) {
		id := s.CreateSource("orders", "on-order", sourcestack.MappedSourceKeys)
		c := s.AwaitContainers(id, 1)[0]
		s.Publish(c, "no-id", `{"kind":"created"}`)
		r := s.AwaitReceipt("orders", "no-id rejected", func(r *orkstackv1.Receipt) bool {
			return r.GetMessageId() == "dir:no-id" && r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_REJECTED
		})
		if r.GetRunId() != "" || r.GetReason() != "MESSAGE_FIELD_MISSING" {
			t.Fatalf("receipt %v; want no run and MESSAGE_FIELD_MISSING", r)
		}
		s.Publish(c, "good", `{"kind":"created","id":"o-7"}`)
		good := s.AwaitReceipt("orders", "good accepted", func(r *orkstackv1.Receipt) bool {
			return r.GetMessageId() == "dir:good" && r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
		})
		if run := s.AwaitRun(good.GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatalf("the control's run ended %v", run.GetStatus())
		}
		for _, r := range s.Receipts("orders") {
			if r.GetMessageId() == "dir:no-id" && (r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED || r.GetRunId() != "") {
				t.Fatalf("the refused message was taken by a run: %v", r)
			}
		}
		done := brokerHolds(t, c, "done")
		if !slices.Contains(done, "good") || slices.Contains(done, "no-id") {
			t.Fatalf("the broker acknowledged %v; want good and never no-id", done)
		}
	})

	// OnlyTheHolderMayCall: every RPC of the host service, for a running
	// instance, from another Orker's credential, from an Orker admitted at
	// another pool only, and for an attempt or an epoch that is not the
	// current one, answers EVENT_SOURCE_NOT_HELD or a permission denial,
	// hands out no spec and starts no run. The positive control: the holder's
	// own call for exactly that instance is confirmed with its spec, and the
	// source then consumes as before.
	t.Run("OnlyTheHolderMayCall", func(t *testing.T) {
		id := s.CreateSource("held", "on-message", "instances: 1\n")
		c := s.AwaitContainers(id, 1)[0]
		ref := heldRef(t, s, s.Source("held").GetEventSource().GetNamespace(), "held", c)
		engine := s.EngineNames()[0]
		var holder *sourcestack.Orker
		for _, name := range []string{"orker-a", "orker-b"} {
			if o := s.Orker(name); o != nil && o.ID == c.OrkerID {
				holder = o
			}
		}
		if holder == nil {
			t.Fatalf("no Orker of the stack is %s", c.OrkerID)
		}
		own := s.HostClient(engine, holder.TokenFile())

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		answer, spec, err := askUntilAnswered(ctx, hostCalls[0], own, ref)
		if err != nil || answer.GetDisposition() != orkstackv1.Disposition_DISPOSITION_OK || !spec {
			t.Fatalf("the holder's own confirmation of %v: %v, spec %t, %v; want OK with its spec", ref, answer, spec, err)
		}

		runs := eventSourceRuns(t, s)
		other := func(f func(*orkstackv1.InstanceRef)) *orkstackv1.InstanceRef {
			r := &orkstackv1.InstanceRef{Namespace: ref.GetNamespace(), Name: ref.GetName(), EventSourceId: ref.GetEventSourceId(),
				Index: ref.GetIndex(), Epoch: ref.GetEpoch(), Attempt: ref.GetAttempt(), ServiceDigest: ref.GetServiceDigest()}
			f(r)
			return r
		}
		cases := []struct {
			name   string
			client orkstackv1connect.EventSourceHostServiceClient
			ref    *orkstackv1.InstanceRef
		}{
			{"another Orker's credential", s.HostClient(engine, s.Credential("orker", "orker-not-the-holder")), ref},
			{"an Orker of another pool", s.HostClient(engine, s.Credential(sourcestack.SpareOnly, holder.ID)), ref},
			{"an attempt that is not the current one", own, other(func(r *orkstackv1.InstanceRef) { r.Attempt++ })},
			{"an epoch that is not the current one", own, other(func(r *orkstackv1.InstanceRef) { r.Epoch++ })},
		}
		if ref.GetEpoch() > 1 {
			cases = append(cases, struct {
				name   string
				client orkstackv1connect.EventSourceHostServiceClient
				ref    *orkstackv1.InstanceRef
			}{"an earlier epoch", own, other(func(r *orkstackv1.InstanceRef) { r.Epoch-- })})
		}
		for _, tc := range cases {
			for _, hc := range hostCalls {
				answer, spec, err := askUntilAnswered(ctx, hc, tc.client, tc.ref)
				notHeld := err == nil && answer.GetDisposition() == orkstackv1.Disposition_DISPOSITION_STOP && answer.GetReason() == eventsources.ReasonNotHeld
				denied := connect.CodeOf(err) == connect.CodePermissionDenied
				if !notHeld && !denied || spec {
					t.Errorf("%s from %s: answer %v, spec %t, error %v; want %s or a permission denial, and no spec",
						hc.rpc, tc.name, answer, spec, err, eventsources.ReasonNotHeld)
				}
			}
		}
		if n := eventSourceRuns(t, s); n != runs {
			t.Fatalf("%d runs of event sources after the forged calls; %d before", n, runs)
		}
		for _, r := range s.Receipts("held") {
			if r.GetMessageId() == "dir:forged" {
				t.Fatalf("a forged message left a receipt: %v", r)
			}
		}
		if st := s.Source("held").GetEventSource().GetPause(); st != nil {
			t.Fatalf("a forged pause request paused the source: %v", st)
		}
		s.Publish(c, "h1", "the holder still consumes")
		r := s.AwaitReceipt("held", "h1 accepted", func(r *orkstackv1.Receipt) bool {
			return r.GetMessageId() == "dir:h1" && r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
		})
		if r.GetOrkerId() != holder.ID {
			t.Fatalf("h1 was accepted from %s, not the holder %s", r.GetOrkerId(), holder.ID)
		}
	})

	// RequiresAuthentication (r17 B3), last, since it restarts the engines:
	// without enforced authentication no instance runs and the host service
	// answers REFUSED, with or without event_sources.allow_asserted; with it,
	// the user-facing service answers, every boot logs what it accepts, and a
	// source written then reads DISABLED with EVENT_SOURCES_REQUIRE_AUTHENTICATION;
	// that source consumes within a reconcile interval of authentication
	// being enforced again.
	t.Run("RequiresAuthentication", func(t *testing.T) {
		for _, name := range []string{"orders", "held"} {
			id := s.Source(name).GetEventSource().GetId()
			s.MustCLI("event-source", "delete", name)
			s.AwaitContainers(id, 0)
		}
		restart := func(env ...string) {
			t.Helper()
			for _, e := range s.EngineNames() {
				s.Stop(e, 30*time.Second)
			}
			s.SetEngineEnv(env...)
			for _, e := range s.EngineNames() {
				s.StartEngine(e)
			}
		}
		holder := s.Orker("orker-a")
		refused := func(why string, src *orkstackv1.EventSource) {
			t.Helper()
			ref := &orkstackv1.InstanceRef{Namespace: src.GetNamespace(), Name: src.GetName(), EventSourceId: src.GetId(), Index: 0, Epoch: 1, Attempt: 1}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			for _, e := range s.EngineNames() {
				for _, hc := range hostCalls {
					answer, spec, err := hc.call(ctx, s.HostClient(e, holder.TokenFile()), ref)
					if err != nil || answer.GetDisposition() != orkstackv1.Disposition_DISPOSITION_REFUSED ||
						answer.GetReason() != eventsources.ReasonRequireAuthentication || spec {
						t.Errorf("%s: %s on %s: answer %v, spec %t, error %v; want REFUSED %s", why, hc.rpc, e, answer, spec, err, eventsources.ReasonRequireAuthentication)
					}
				}
			}
		}

		s.MustCLI("admin", "auth", "lower", "observe")
		restart("ORK_AUTH_MODE=observe", eventsources.EnvAllowAsserted+"=true")
		for _, e := range s.EngineNames() {
			if !strings.Contains(s.Log(e), "event_sources.allow_asserted is set") {
				t.Errorf("engine %s's boot does not say what the opt-in accepts:\n%s", e, s.Log(e))
			}
		}
		stdout, stderr, code := s.SourceCLI("create", "pending", "on-message", "instances: 1\n", "--no-wait")
		if code != 0 {
			t.Fatalf("under the opt-in a source is written: exit %d\n%s%s", code, stdout, stderr)
		}
		pending := s.Source("pending").GetEventSource()
		id := pending.GetId()
		refused("with the opt-in", pending)
		// No instance runs while authentication is not enforced: watched for
		// longer than a reconcile interval, during which every read finds the
		// engines answering and the source DISABLED for that reason.
		reconcile, err := time.ParseDuration(sourcestack.Reconcile)
		if err != nil {
			t.Fatalf("%v", err)
		}
		watched := 0
		for end := time.Now().Add(reconcile + 5*time.Second); time.Now().Before(end); watched++ {
			st := s.Source("pending").GetStatus()
			if st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DISABLED || st.GetReason() != eventsources.ReasonRequireAuthentication {
				t.Fatalf("source written without enforcement reads %v; want DISABLED %s", st, eventsources.ReasonRequireAuthentication)
			}
			if n := len(s.Containers(id)); n != 0 {
				t.Fatalf("%d instance containers run without enforced authentication", n)
			}
		}
		if watched < 2 {
			t.Fatalf("the window was read %d times", watched)
		}

		restart("ORK_AUTH_MODE=observe", eventsources.EnvAllowAsserted+"=false")
		refused("without the opt-in", pending)
		_, stderr, code = s.CLI("event-source", "get", "pending")
		if code == 0 || !strings.Contains(stderr, eventsources.ReasonRequireAuthentication) {
			t.Fatalf("without the opt-in the user-facing service answers: exit %d\n%s", code, stderr)
		}
		if n := len(s.Containers(id)); n != 0 {
			t.Fatalf("%d instance containers run without enforced authentication", n)
		}

		restart("ORK_AUTH_MODE=enforce")
		enforced := time.Now()
		s.AwaitWithin("pending runs within a reconcile interval of enforcement", reconcile+90*time.Second, func() (bool, string) {
			rows := s.Containers(id)
			return len(rows) == 1, s.Source("pending").GetStatus().String()
		})
		t.Logf("the source ran %s after the engines enforced authentication", time.Since(enforced).Round(time.Second))
		c := s.AwaitContainers(id, 1)[0]
		s.Publish(c, "p1", "now consumed")
		s.AwaitReceipt("pending", "p1 accepted", func(r *orkstackv1.Receipt) bool {
			return r.GetMessageId() == "dir:p1" && r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
		})
	})
}
