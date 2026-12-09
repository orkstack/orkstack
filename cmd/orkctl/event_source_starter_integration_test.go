//go:build integration

package main

import (
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// starterSecondAudience is the audience the deploy Orkflow's second version
// asks for in place of identityE2EAudience, so that a consent to the first
// is stale for it.
const starterSecondAudience = "sts-two.example.test"

// newStarterStack is an event-source stack whose Orkers reach the store
// through a credential scoped to an Orker's own prefixes, as an Orker that
// runs identity tasks must (docs/DEPLOY.md, "An Orker's own storage
// credential"); its namespace allows both audiences, and the deploy Orkflow's
// first version, whose one task holds an identity, is current.
func newStarterStack(t *testing.T, name string, engineEnv ...string) *eventSourceStack {
	t.Helper()
	cfg := artifacts.ConfigFromEnv()
	scoped := []string{"ORK_S3_ENDPOINT=" + s3scope.New(t, cfg.S3Endpoint, cfg.S3Bucket, s3scope.OrkerPolicy()).URL}
	s := newEventSourceStack(t, name, sourceStackSpec{engineEnv: engineEnv, orkers: []sourcestack.OrkerSpec{
		{Name: "orker-a", Env: scoped}, {Name: "orker-b", Env: scoped}}})
	s.MustCLI("namespace", "update", "default", "--audience", identityE2EAudience, "--audience", starterSecondAudience)
	s.Apply("deploy", orkflowHeader("deploy", "")+holdsToken("apply", ""))
	return s
}

// createConsenting creates source name bound to the deploy Orkflow: a create
// with no consent is refused, naming the digest the Orkflow asks for, and a
// create consenting to that digest binds it. It returns the source's id.
func createConsenting(t *testing.T, s *eventSourceStack, name string) string {
	t.Helper()
	_, stderr, code := s.SourceCLI("create", name, "deploy", "instances: 1\n")
	digest := consentDigest.FindString(stderr)
	if code == 0 || !strings.Contains(stderr, "IDENTITY_CONSENT_MISMATCH") || digest == "" {
		t.Fatalf("a create with no consent: exit %d, %s; want IDENTITY_CONSENT_MISMATCH naming the digest", code, stderr)
	}
	if _, _, code := s.CLI("event-source", "get", name); code == 0 {
		t.Fatal("a refused create created the source")
	}
	_, stderr, code = s.SourceCLI("create", name, "deploy", "instances: 1\n", "--consent="+digest)
	if code != 0 {
		t.Fatalf("a create consenting to %s: exit %d, %s", digest, code, stderr)
	}
	return s.Source(name).GetEventSource().GetId()
}

// awaitAccepted publishes message id into c and waits for its ACCEPTED
// receipt, then for its run, which must succeed.
func awaitAccepted(t *testing.T, s *eventSourceStack, source string, c sourcestack.Container, id string) *orkstackv1.Run {
	t.Helper()
	s.Publish(c, id, "go")
	r := s.AwaitReceipt(source, id+" accepted", func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED && r.GetMessageId() == "dir:"+id
	})
	run := s.AwaitRun(r.GetRunId())
	if run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("%s's run %s ended %v", id, r.GetRunId(), run.GetStatus())
	}
	return run
}

// mintedFor reports whether the engine recorded that it issued run id a
// token of identity name for audience.
func mintedFor(t *testing.T, s *eventSourceStack, id, name, audience string) bool {
	t.Helper()
	resp := &orkstackv1.ListIssuedTokensResponse{}
	out := s.MustCLI("run", "tokens", id, "--json")
	if err := api.UnmarshalJSON([]byte(out), resp); err != nil {
		t.Fatalf("run tokens --json: %v: %s", err, out)
	}
	for _, rec := range resp.GetRecords() {
		for _, tok := range rec.GetTokens() {
			if rec.GetTaskId() == "apply" && tok.GetName() == name && tok.GetAudience() == audience {
				return true
			}
		}
	}
	t.Logf("run %s's issued tokens: %s", id, out)
	return false
}

// TestIntegration_EventSourceRunHoldsItsOrkflowsIdentity: on real engines
// and Orkers under auth.mode enforce with the task-identity issuer, a source
// may bind an Orkflow whose task holds an identity only with a consent to
// what it asks for; its binder's binding is recorded and shown; a message's
// run is admitted under that binder, and its task is minted the token it
// declares, which the engine records it issued (docs/TASK_IDENTITY.md).
func TestIntegration_EventSourceRunHoldsItsOrkflowsIdentity(t *testing.T) {
	s := newStarterStack(t, "starter")
	id := createConsenting(t, s, "orders")

	src := s.Source("orders").GetEventSource()
	if b := src.GetBinderBinding(); b.GetName() == "" || b.GetRole() != "admin" {
		t.Fatalf("binder_binding = %v; want the admin binding that let the binder bind", b)
	}
	if out := s.MustCLI("event-source", "get", "orders"); !strings.Contains(out, "Binding") || !strings.Contains(out, src.GetBinderBinding().GetName()) {
		t.Fatalf("event-source get shows no binding:\n%s", out)
	}
	if got := src.GetConsented().GetDigest(); got == "" || got != src.GetAsksFor().GetDigest() {
		t.Fatalf("consented %q, asks for %q; want the consent recorded", got, src.GetAsksFor().GetDigest())
	}

	run := awaitAccepted(t, s, "orders", s.AwaitContainers(id, 1)[0], "m1")
	if !mintedFor(t, s, run.GetId(), "aws", identityE2EAudience) {
		t.Fatalf("run %s holds no token of apply's identity aws for %s", run.GetId(), identityE2EAudience)
	}
}

// TestIntegration_EventSourceChaos_ResumeAfterStaleConsent: a source whose
// consent goes stale when its Orkflow's current version asks for another
// audience is paused at its next message, EVENT_SOURCE_REFUSED with the
// starter's refusal, and no message is rejected or dead-lettered for it. A
// resume alone is still refused at its next message, which pauses it again
// the same way; after `event-source update --consent` and a resume, its
// messages are accepted and their runs hold the new version's identity
// (docs/TASK_IDENTITY.md, "Consent").
//
// (controls: m1 is accepted before the promotion, so the source did start
// runs under its consent; m3 is accepted after the consent and resume.)
func TestIntegration_EventSourceChaos_ResumeAfterStaleConsent(t *testing.T) {
	s := newStarterStack(t, "stale-consent")
	id := createConsenting(t, s, "orders")
	awaitAccepted(t, s, "orders", s.AwaitContainers(id, 1)[0], "m1")

	// The second version asks for another audience; promoting it makes the
	// source's consent stale for the runs it would start.
	two := strings.Replace(orkflowHeader("deploy", "")+holdsToken("apply", ""), "audience: "+identityE2EAudience, "audience: "+starterSecondAudience, 1)
	s.Apply("deploy-2", strings.Replace(two, "version: \"1\"", "version: \"2\"", 1))
	s.MustCLI("orkflow", "promote", "deploy", "2")

	s.Publish(s.AwaitContainers(id, 1)[0], "m2", "go")
	refused := func(what string) *orkstackv1.EventSourcePause {
		t.Helper()
		var pause *orkstackv1.EventSourcePause
		s.Await(what, func() (bool, string) {
			got := s.Source("orders")
			pause = got.GetEventSource().GetPause()
			return got.GetStatus().GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED && pause != nil, got.GetStatus().String()
		})
		if pause.GetCause() != orkstackv1.PauseCause_PAUSE_CAUSE_ENGINE || pause.GetCode() != eventsources.PauseRefused ||
			pause.GetRefusalCode() != "IDENTITY_STARTER_NOT_CONSENTED" {
			t.Fatalf("pause %v; want OrkStack's, %s, refusal IDENTITY_STARTER_NOT_CONSENTED", pause, eventsources.PauseRefused)
		}
		return pause
	}
	first := refused("the stale consent pauses the source")
	s.AwaitContainers(id, 0)
	noLoss := func(when string) {
		t.Helper()
		n := s.Outcomes("orders")
		if n[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_REJECTED] != 0 || n[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DEAD_LETTERED] != 0 {
			t.Fatalf("receipts %v %s; want no message rejected or dead-lettered for the source's refusal", n, when)
		}
	}
	noLoss("after the pause")

	// A resume binds nobody and consents to nothing: it lifts the pause on
	// trial, and the next message's start is refused for the same consent,
	// which pauses the source again as it was.
	s.MustCLI("event-source", "resume", "orders")
	s.AwaitState("orders", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)
	s.Publish(s.AwaitContainers(id, 1)[0], "m2b", "go")
	if again := refused("the resumed source is paused again"); !again.GetSince().AsTime().After(first.GetSince().AsTime()) {
		t.Fatalf("the source was not paused again after its resume: %v, was %v", again, first)
	}
	s.AwaitContainers(id, 0)
	noLoss("after the resume")

	stale := s.Source("orders").GetEventSource()
	digest := stale.GetAsksFor().GetDigest()
	if !consentDigest.MatchString(digest) || digest == stale.GetConsented().GetDigest() {
		t.Fatalf("asks for %q, consented %q; want a digest other than the stale consent's", digest, stale.GetConsented().GetDigest())
	}
	if _, stderr, code := s.SourceCLI("update", "orders", "deploy", "instances: 1\n", "--consent="+digest); code != 0 {
		t.Fatalf("event-source update --consent=%s: exit %d, %s", digest, code, stderr)
	}
	s.MustCLI("event-source", "resume", "orders")
	s.AwaitState("orders", orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE)
	run := awaitAccepted(t, s, "orders", s.AwaitContainers(id, 1)[0], "m3")
	if !mintedFor(t, s, run.GetId(), "aws", starterSecondAudience) {
		t.Fatalf("m3's run %s holds no token for the second version's %s", run.GetId(), starterSecondAudience)
	}
	noLoss("at the end")
}

// admissionPut matches the key of a run's admission record, written under
// the run's id: metadata/snapshots/{ns}/{run-id}/identity/admission-{sha}.json.
var admissionPut = regexp.MustCompile(`^metadata/snapshots/default/([^/]+)/identity/admission-[0-9a-f]{64}\.json$`)

// TestIntegration_EventSourceChaos_MessageTriedAgainAfterItsClaim: a
// message whose run is claimed and whose start then fails, before anything
// starts (its admission record cannot be written), is offered again, and the
// next try starts its run once, under the id its claim holds; no other run
// is started for it and nothing is rejected (docs/STORAGE.md, a message's
// claim: "Every delivery of the message starts, or finds, that one run"). The
// engines reach the real store through a proxy that refuses the admission
// writes of the first claimed run for a while.
//
// (control: the refused write is seen, naming the claimed id, so the first
// try did claim and fail before its start.)
func TestIntegration_EventSourceChaos_MessageTriedAgainAfterItsClaim(t *testing.T) {
	cfg := artifacts.ConfigFromEnv()
	store := s3scope.Open(t, cfg.S3Endpoint, cfg.S3Bucket)
	// Every admission write under the first claimed run is refused for a
	// while after the first is seen, so all of one try's attempts fail
	// (the store client resends a refused write itself), and a later try's
	// writes go through.
	const refusing = 15 * time.Second
	var mu sync.Mutex
	var refused string
	var since time.Time
	var count int
	store.Script(func(r s3scope.Request) *s3scope.Answer {
		m := admissionPut.FindStringSubmatch(r.Key)
		if r.Verb != s3scope.Put || m == nil {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if refused == "" {
			refused, since = m[1], time.Now()
		}
		if m[1] != refused || time.Since(since) > refusing {
			return nil
		}
		count++
		return &s3scope.Answer{Status: 503, Code: "SlowDown"}
	})
	s := newStarterStack(t, "claim-again", "ORK_S3_ENDPOINT="+store.URL)
	id := createConsenting(t, s, "orders")

	run := awaitAccepted(t, s, "orders", s.AwaitContainers(id, 1)[0], "m1")
	mu.Lock()
	claimed, n := refused, count
	mu.Unlock()
	if claimed == "" || n == 0 {
		t.Fatal("no admission write was refused: the first try was not made to fail after its claim")
	}
	if run.GetId() != claimed {
		t.Fatalf("the message's run is %s; want the id its claim holds, %s", run.GetId(), claimed)
	}
	runs := listedIDs(t, s.MustCLI("--json", "run", "list", "--filter", "orkflow_name=deploy"))
	if len(runs) != 1 || runs[0] != claimed {
		t.Fatalf("runs of deploy %v; want only %s", runs, claimed)
	}
	outcomes := s.Outcomes("orders")
	if outcomes[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED] != 1 || outcomes[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_REJECTED] != 0 ||
		outcomes[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DEAD_LETTERED] != 0 || outcomes[orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DUPLICATE] != 0 {
		t.Fatalf("receipts %v; want m1 accepted once and nothing else", outcomes)
	}
	if !mintedFor(t, s, run.GetId(), "aws", identityE2EAudience) {
		t.Fatalf("run %s holds no token of apply's identity", run.GetId())
	}
}
