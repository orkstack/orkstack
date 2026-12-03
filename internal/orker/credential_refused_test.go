package orker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestOrker_SelfCordonOnRefusedCredential: three periodic checks in a row
// whose answer refuses this Orker's credential — unauthenticated, or a
// refusal of its pool or of every pool — cordon it with the cause
// "credential refused"; three good checks lift it; an unavailable engine and
// an answer built without the access document count nothing either way; a
// refusal of another pool is a good check (e63-design.md §4.3).
func TestOrker_SelfCordonOnRefusedCredential(t *testing.T) {
	ok := &orkstackv1.GetSigninResponse{OrkerId: "o1", Attestor: "kubernetes"}
	refusedHere := &orkstackv1.GetSigninResponse{OrkerId: "o1", OrkerRefusals: []*orkstackv1.OrkerRefusal{{Pool: "gpu", Reason: "ORKER_NOT_ATTESTED"}}}
	refusedElsewhere := &orkstackv1.GetSigninResponse{OrkerId: "o1", OrkerRefusals: []*orkstackv1.OrkerRefusal{{Pool: "main", Reason: "ORKER_NOT_ATTESTED"}}}
	disabled := &orkstackv1.GetSigninResponse{OrkerId: "o1", OrkerRefusals: []*orkstackv1.OrkerRefusal{{Reason: "PRINCIPAL_DISABLED"}}}
	unread := &orkstackv1.GetSigninResponse{OrkerId: "o1", PolicyUnavailable: true, OrkerRefusals: refusedHere.OrkerRefusals}
	unauthenticated := connect.NewError(connect.CodeUnauthenticated, errors.New("token refused"))
	unavailable := connect.NewError(connect.CodeUnavailable, errors.New("engine down"))

	engine := &answers{}
	cordon := NewCordon()
	s := NewIdentitySupport(engine, "o1", "gpu", func() orkstackv1.StoreScope { return orkstackv1.StoreScope_STORE_SCOPE_SCOPED }, nil, nil)
	s.CordonOnRefusal(cordon)
	step := func(who *orkstackv1.GetSigninResponse, err error) {
		t.Helper()
		engine.who, engine.err = who, err
		s.Step(context.Background())
	}
	held := func() bool { return cordon.CredentialRefused() != nil }

	// Two refusals, an outage and an unread answer between them: no cordon yet.
	step(refusedHere, nil)
	step(nil, unavailable)
	step(unread, nil)
	step(nil, unauthenticated)
	if held() {
		t.Fatal("cordoned after two refused checks")
	}
	step(disabled, nil) // the third refusal in a row, the outages counting nothing
	cause := cordon.CredentialRefused()
	if cause == nil || !strings.Contains(cause.Reason, "PRINCIPAL_DISABLED") {
		t.Fatalf("after three refused checks the cause is %v; want it to name the last refusal", cause)
	}
	if cordoned, _, _ := cordon.State(); !cordoned {
		t.Fatal("the credential cause holds and the Orker is not cordoned")
	}
	// Good checks lift it only at the third in a row; a refusal of another
	// pool is a good check here.
	step(ok, nil)
	step(refusedElsewhere, nil)
	if !held() {
		t.Fatal("lifted after two good checks")
	}
	step(nil, unavailable) // counts nothing
	step(ok, nil)
	if held() {
		t.Fatal("still cordoned after three good checks")
	}
	if cordoned, _, _ := cordon.State(); cordoned {
		t.Fatal("cordoned with no cause")
	}
	// A refusal after good checks starts the count again.
	step(refusedHere, nil)
	step(refusedHere, nil)
	step(ok, nil)
	step(refusedHere, nil)
	if held() {
		t.Fatal("cordoned by refusals that were not in a row")
	}
	_ = time.Second
}

// TestIdentitySupported_FromEffectivePermissions: identity support is judged
// from the permissions the engine answers for this Orker at its pool, never
// from its bindings, and an engine that refuses this Orker's credential at
// its pool is said as such (e63-design.md §8.2, seam 5).
func TestIdentitySupported_FromEffectivePermissions(t *testing.T) {
	scoped := orkstackv1.StoreScope_STORE_SCOPE_SCOPED
	bound := &orkstackv1.GetSigninResponse{OrkerId: "o1",
		// A binding names the Orker at its pool; the permissions, which the
		// attested pool's rule filtered, hold nothing there.
		Bindings: []*orkstackv1.ExplainedBinding{{Binding: "config:orkers/0", Scope: "pool:gpu", Role: "orker"}}}
	if ok, reason := judgeIdentitySupport(bound, "o1", "gpu", scoped); ok || !strings.Contains(reason, "does not hold") {
		t.Fatalf("a binding without its permissions = %v %q; want unsupported", ok, reason)
	}
	refused := &orkstackv1.GetSigninResponse{OrkerId: "o1",
		Permissions:   []*orkstackv1.ScopedPermissions{{Scope: "pool:gpu", Permissions: identityPermissions}},
		OrkerRefusals: []*orkstackv1.OrkerRefusal{{Pool: "gpu", Reason: "ORKER_NOT_ATTESTED"}}}
	if ok, reason := judgeIdentitySupport(refused, "o1", "gpu", scoped); ok || !strings.Contains(reason, "not attested") {
		t.Fatalf("an Orker refused at its pool = %v %q; want unsupported, not attested", ok, reason)
	}
}

// TestDescribeOrker_ReportsTheCredential: an Orker reports what the engine
// named of its credential at its latest check — the attestor (none when the
// engine named none) and the principal — and, while it holds, the
// credential-refused cordon; an Orker with no check reports neither, which
// the inventory reads as unknown (e63-design.md §4.3, seam 5).
func TestDescribeOrker_ReportsTheCredential(t *testing.T) {
	store, err := artifacts.NewLocalStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	activities := NewActivitiesWithOptions(store, Options{Runtime: &reapRecorder{}, WorkRoot: t.TempDir()})
	describe := func() *orkstackv1.DescribeOrkerResult {
		t.Helper()
		result, err := activities.DescribeOrker(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if r := describe(); r.GetEngineAttestor() != "" || r.GetPrincipalId() != "" || r.GetCredentialRefused() != nil {
		t.Fatalf("an Orker with no check reported %v", r)
	}
	engine := &answers{who: &orkstackv1.GetSigninResponse{OrkerId: "o1", PrincipalId: "serviceaccount:orker-edge"}}
	s := activities.WatchIdentitySupport(NewIdentitySupport(engine, "o1", "gpu", activities.StoreScopeNow, nil, nil))
	s.Step(context.Background())
	if r := describe(); r.GetEngineAttestor() != "none" || r.GetPrincipalId() != "serviceaccount:orker-edge" {
		t.Fatalf("a static credential reported attestor %q principal %q; want none and its principal", r.GetEngineAttestor(), r.GetPrincipalId())
	}
	engine.who = &orkstackv1.GetSigninResponse{OrkerId: "o1", PrincipalId: "service:cluster:x#u1", Attestor: "kubernetes",
		OrkerRefusals: []*orkstackv1.OrkerRefusal{{Pool: "gpu", Reason: "ORKER_NOT_ATTESTED"}}}
	for range credentialChecksInARow {
		s.Step(context.Background())
	}
	r := describe()
	if r.GetEngineAttestor() != "kubernetes" || r.GetCredentialRefused() == nil || !r.GetCordoned() ||
		!strings.Contains(r.GetCredentialRefused().GetReason(), "ORKER_NOT_ATTESTED") || r.GetCredentialRefused().GetSince() == nil {
		t.Fatalf("an Orker refused three times reported %v", r)
	}
}

// TestOrker_AnAnswerNamingAnotherOrkerLiftsNoCordon: an answer that names
// another Orker, or none, is no good check: three of them do not lift a
// credential cordon (silent-failure review M4, 2026-12-02).
func TestOrker_AnAnswerNamingAnotherOrkerLiftsNoCordon(t *testing.T) {
	refused := &orkstackv1.GetSigninResponse{OrkerId: "o1", OrkerRefusals: []*orkstackv1.OrkerRefusal{{Pool: "gpu", Reason: "ORKER_NOT_ATTESTED"}}}
	engine := &answers{}
	cordon := NewCordon()
	s := NewIdentitySupport(engine, "o1", "gpu", func() orkstackv1.StoreScope { return orkstackv1.StoreScope_STORE_SCOPE_SCOPED }, nil, nil)
	s.CordonOnRefusal(cordon)
	step := func(who *orkstackv1.GetSigninResponse) {
		engine.who, engine.err = who, nil
		s.Step(context.Background())
	}
	for range 3 {
		step(refused)
	}
	if cordon.CredentialRefused() == nil {
		t.Fatal("not cordoned after three refusals")
	}
	for _, who := range []*orkstackv1.GetSigninResponse{{OrkerId: "o2"}, {OrkerId: ""}, {OrkerId: "o2"}} {
		step(who)
	}
	if cordon.CredentialRefused() == nil {
		t.Fatal("answers naming another Orker, or none, lifted the cordon")
	}
	for range 3 {
		step(&orkstackv1.GetSigninResponse{OrkerId: "o1"})
	}
	if cordon.CredentialRefused() != nil {
		t.Fatal("three good answers naming this Orker did not lift it")
	}
}
