package authz_test

import (
	"errors"
	"slices"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
)

const attestedSA = "system:serviceaccount:gpu:orker"

// attestedConfig binds the orker role at pool gpu to a kubernetes-attested
// service account, and at gpu and at main to a static service account.
func attestedConfig(mode authz.AttestationMode) authz.Configuration {
	return authz.Configuration{OrkerAttestation: mode, Orkers: []authz.OrkerEntry{
		{Subject: "claims:cluster:sub=" + attestedSA, Pool: "gpu", Attested: "kubernetes"},
		{Subject: "serviceaccount:orker-static", Pool: "gpu"},
		{Subject: "serviceaccount:orker-main", Pool: "main"},
	}}
}

func attestedPod(attestor string) *authz.Subject {
	return &authz.Subject{ID: "service:cluster:" + attestedSA + "#u1", Kind: "service", Issuer: "cluster",
		AttestedSub: attestedSA, Attestor: attestor, OrkerID: "cluster/gpu/orker-0/u1"}
}

var (
	staticOrker = &authz.Subject{ID: "serviceaccount:orker-static", Kind: "service", Issuer: "serviceaccount", OrkerID: "edge-1"}
	mainOrker   = &authz.Subject{ID: "serviceaccount:orker-main", Kind: "service", Issuer: "serviceaccount", OrkerID: "edge-2"}
)

// paths asks whether sub holds perm at pool by each of the four paths that
// decide a permission (e63-design.md §4.2). ByBinding re-decides each
// binding of the pool whose subject matches sub, as a recorded one would be.
func paths(t *testing.T, p *authz.Policy, sub *authz.Subject, perm authz.Permission, pool string) map[string]bool {
	t.Helper()
	r := authz.Resource{Pool: pool}
	_, err := authz.Authorize(authz.Request{Action: authz.Action(perm), Subject: sub, Resource: r, Policy: p})
	out := map[string]bool{"Authorize": err == nil, "HoldsWithin": p.HoldsWithin(sub, perm, "")}
	for _, h := range p.Holdings(sub) {
		if h.Binding.Scope == "pool:"+pool && slices.Contains(h.Permissions, perm) {
			out["Holdings"] = true
		}
	}
	for _, b := range p.Bindings() {
		if b.Scope.String() != "pool:"+pool {
			continue
		}
		for _, sel := range b.Subjects {
			if !sel.Matches(sub) {
				continue
			}
			if _, err := authz.ByBinding(p, sub, authz.GrantedBinding{Name: b.Name, Rule: b.Rule, Subject: sel.String()}, perm, r); err == nil {
				out["ByBinding"] = true
			}
		}
	}
	for _, path := range []string{"Holdings", "ByBinding"} {
		if _, ok := out[path]; !ok {
			out[path] = false
		}
	}
	return out
}

// TestAuthorize_AttestedPool: under enforce, none of the four Orker-only
// permissions is granted, listed or re-decided at an attested pool to a
// principal without a matching attested entry, by any of the four paths;
// observe and off refuse nothing; a pool no attested: entry names, and every
// other permission, are untouched (e63-design.md §4.2, §9.2).
func TestAuthorize_AttestedPool(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode authz.AttestationMode
		sub  *authz.Subject
		pool string
		want bool
	}{
		{"off: attested", authz.AttestationOff, attestedPod("kubernetes"), "gpu", true},
		{"off: static", authz.AttestationOff, staticOrker, "gpu", true},
		{"observe: static", authz.AttestationObserve, staticOrker, "gpu", true},
		{"observe: the other kind", authz.AttestationObserve, attestedPod("spiffe"), "gpu", true},
		{"enforce: attested and matching", authz.AttestationEnforce, attestedPod("kubernetes"), "gpu", true},
		{"enforce: attested by the other kind", authz.AttestationEnforce, attestedPod("spiffe"), "gpu", false},
		{"enforce: not attested", authz.AttestationEnforce, staticOrker, "gpu", false},
		{"enforce: a pool no entry attests", authz.AttestationEnforce, mainOrker, "main", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1}, attestedConfig(tc.mode))
			for path, got := range paths(t, p, tc.sub, authz.PermIdentityTokenMint, tc.pool) {
				if got != tc.want {
					t.Errorf("%s: identity.token.mint at pool %s = %v; want %v", path, tc.pool, got, tc.want)
				}
			}
			// The control: a permission of no Orker's is never the rule's.
			if _, err := authz.Authorize(authz.Request{Action: authz.Action(authz.PermCatalogRead), Subject: tc.sub,
				Resource: authz.Resource{Pool: tc.pool}, Policy: p}); err != nil {
				t.Errorf("catalog.read: %v", err)
			}
		})
	}
	// The refusal names the rule, and OrkerUnattested says whom it refuses.
	p := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1}, attestedConfig(authz.AttestationEnforce))
	_, err := authz.Authorize(authz.Request{Action: authz.Action(authz.PermTaskResultCommit), Subject: staticOrker,
		Resource: authz.Resource{Pool: "gpu"}, Policy: p})
	var denied *authz.DeniedError
	if !errors.As(err, &denied) || denied.Reason != authz.ReasonOrkerNotAttested {
		t.Fatalf("a static Orker's commit at an attested pool = %v; want %s", err, authz.ReasonOrkerNotAttested)
	}
	observe := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1}, attestedConfig(authz.AttestationObserve))
	if !observe.OrkerUnattested(staticOrker, authz.PermTaskResultCommit, authz.Resource{Pool: "gpu"}) ||
		observe.OrkerUnattested(attestedPod("kubernetes"), authz.PermTaskResultCommit, authz.Resource{Pool: "gpu"}) ||
		observe.OrkerUnattested(mainOrker, authz.PermTaskResultCommit, authz.Resource{Pool: "main"}) {
		t.Fatal("OrkerUnattested does not say which caller the rule would refuse")
	}
}

// TestPolicy_DisabledKeys: disabled on an attested principal's id, on its
// account's id (without the uid) and on orker:<Orker id> each refuses it on
// every path; another pod of the account is refused only by the account key;
// orker:<id> refuses a static Orker too; a mistyped orker: entry refuses
// nobody (e63-design.md §3.3, §9.2).
func TestPolicy_DisabledKeys(t *testing.T) {
	pod := attestedPod("kubernetes")
	other := &authz.Subject{ID: "service:cluster:" + attestedSA + "#u2", Kind: "service", Issuer: "cluster",
		AttestedSub: attestedSA, Attestor: "kubernetes", OrkerID: "cluster/gpu/orker-1/u2"}
	for _, tc := range []struct {
		key                string
		pod, other, static bool // refused
	}{
		{"service:cluster:" + attestedSA + "#u1", true, false, false},
		{"service:cluster:" + attestedSA, true, true, false},
		{"orker:cluster/gpu/orker-0/u1", true, false, false},
		{"orker:edge-2", false, false, true},
		{"orker:cluster/gpu/orker-9/u9", false, false, false},
	} {
		t.Run(tc.key, func(t *testing.T) {
			p := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1, Disabled: []string{tc.key}}, attestedConfig(authz.AttestationEnforce))
			for who, c := range map[string]struct {
				sub     *authz.Subject
				refused bool
				pool    string
			}{"the pod": {pod, tc.pod, "gpu"}, "another pod": {other, tc.other, "gpu"}, "a static Orker": {mainOrker, tc.static, "main"}} {
				for path, got := range paths(t, p, c.sub, authz.PermIdentityTokenMint, c.pool) {
					if got == c.refused {
						t.Errorf("%s by %s: granted %v; refused %v", who, path, got, c.refused)
					}
				}
			}
		})
	}
}

// TestPolicy_OrkerRefusals: what GetSignin tells an Orker the engine refuses
// it (e63-design.md §4.3): one row for every pool when a disabled entry names
// it; otherwise under enforce a row per attested pool at which a binding
// matching it grants one of the four and the rule refuses it; nothing under
// observe or off, nothing for an Orker the rule admits, and nothing for one
// that matches no binding at all.
func TestPolicy_OrkerRefusals(t *testing.T) {
	enforce := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1}, attestedConfig(authz.AttestationEnforce))
	if got := enforce.OrkerRefusals(staticOrker); len(got) != 1 || got[0] != (authz.OrkerRefusal{Pool: "gpu", Reason: authz.ReasonOrkerNotAttested}) {
		t.Fatalf("a static Orker of the attested pool: %v", got)
	}
	for name, sub := range map[string]*authz.Subject{
		"the attested pod":       attestedPod("kubernetes"),
		"an Orker of main":       mainOrker,
		"an Orker bound nowhere": {ID: "serviceaccount:stray", Kind: "service", Issuer: "serviceaccount", OrkerID: "stray-1"},
	} {
		if got := enforce.OrkerRefusals(sub); len(got) != 0 {
			t.Errorf("%s: %v; want none", name, got)
		}
	}
	observe := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1}, attestedConfig(authz.AttestationObserve))
	if got := observe.OrkerRefusals(staticOrker); len(got) != 0 {
		t.Errorf("observe refuses nothing: %v", got)
	}
	disabled := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1, Disabled: []string{"orker:edge-2"}}, attestedConfig(authz.AttestationObserve))
	if got := disabled.OrkerRefusals(mainOrker); len(got) != 1 || got[0] != (authz.OrkerRefusal{Reason: authz.ReasonPrincipalDisabled}) {
		t.Fatalf("a disabled Orker: %v; want the one every-pool row", got)
	}
}

// TestAuthorize_ADocumentBindingBypassesNothing: under enforce, an access
// document's binding of an attesting issuer's subject at an attested pool,
// shared credential or not, grants none of the four: only the attested:
// entry of configuration does (e63-design.md §4.2; S3's E63a review note).
func TestAuthorize_ADocumentBindingBypassesNothing(t *testing.T) {
	for _, shared := range []bool{false, true} {
		doc := &orkstackv1.AccessDocument{SchemaVersion: 1, Bindings: []*orkstackv1.Binding{{Name: "gpu-orkers", Role: authz.RoleOrker,
			Scope: "pool:gpu", Subjects: []string{"claims:cluster:sub=" + attestedSA}, OrkerIdsAny: shared}}}
		config := authz.Configuration{OrkerAttestation: authz.AttestationEnforce, Orkers: []authz.OrkerEntry{
			// gpu is attested, for another account: the pod is bound at gpu by the document alone.
			{Subject: "claims:cluster:sub=system:serviceaccount:gpu:other", Pool: "gpu", Attested: "kubernetes"}}}
		p := mustCompile(t, doc, config)
		for path, got := range paths(t, p, attestedPod("kubernetes"), authz.PermTaskResultCommit, "gpu") {
			if got {
				t.Errorf("orker_ids_any %v: %s granted task.result.commit by the document's binding", shared, path)
			}
		}
	}
}

// TestExplain_AttestedPool: Explain names the rule of an attested pool: under
// enforce a binding it refuses is ORKER_NOT_ATTESTED; under observe a binding
// that grants what enforce would refuse is ORKER_UNATTESTED_OBSERVED; a
// principal known by its id alone is ATTESTATION_UNKNOWN, never "not
// attested"; an attested caller, and another permission, are granted as ever
// (e63-design.md §3.3, §4.2).
func TestExplain_AttestedPool(t *testing.T) {
	byID, err := authz.SubjectFromID("service:cluster:" + attestedSA + "#u1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		mode authz.AttestationMode
		sub  *authz.Subject
		perm authz.Permission
		want authz.Match
	}{
		{"enforce: static", authz.AttestationEnforce, staticOrker, authz.PermTaskResultCommit, authz.MatchOrkerNotAttested},
		{"enforce: the other kind", authz.AttestationEnforce, attestedPod("spiffe"), authz.PermTaskResultCommit, authz.MatchOrkerNotAttested},
		{"enforce: attested", authz.AttestationEnforce, attestedPod("kubernetes"), authz.PermTaskResultCommit, authz.MatchGranted},
		{"observe: static", authz.AttestationObserve, staticOrker, authz.PermTaskResultCommit, authz.MatchOrkerUnattestedObserved},
		{"off: static", authz.AttestationOff, staticOrker, authz.PermTaskResultCommit, authz.MatchGranted},
		{"enforce: by id", authz.AttestationEnforce, byID, authz.PermTaskResultCommit, authz.MatchAttestationUnknown},
		{"observe: by id", authz.AttestationObserve, byID, authz.PermTaskResultCommit, authz.MatchAttestationUnknown},
		{"enforce: another permission", authz.AttestationEnforce, staticOrker, authz.PermCatalogRead, authz.MatchRoleLacksPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1}, attestedConfig(tc.mode))
			ex := authz.Explain(p, tc.sub, tc.perm, authz.Resource{Pool: "gpu"})
			var got []authz.Match
			for _, c := range ex.Considered {
				if c.Scope == "pool:gpu" && c.Subject != "" {
					got = append(got, c.Match)
				}
			}
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("the binding that names it is %v; want %v (%+v)", got, tc.want, ex.Considered)
			}
		})
	}
	// An id names the account without its uid in the claim the binding reads.
	if byID.Claims["sub"] != attestedSA || !byID.FromID {
		t.Fatalf("SubjectFromID = %+v; want sub %q and FromID", byID, attestedSA)
	}
}

// TestPolicy_ConfigurationOnlyKeepsTheAttestationRule: the policy an engine
// decides from once the access document is past its stale limit keeps the
// rule of an attested pool: a static Orker is still refused there
// (security review H1, 2026-12-02).
func TestPolicy_ConfigurationOnlyKeepsTheAttestationRule(t *testing.T) {
	p := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1}, attestedConfig(authz.AttestationEnforce)).ConfigurationOnly()
	if p.Attestation() != authz.AttestationEnforce {
		t.Fatalf("a configuration-only policy attests at %q", p.Attestation())
	}
	for path, got := range paths(t, p, staticOrker, authz.PermTaskResultCommit, "gpu") {
		if got {
			t.Errorf("%s granted a static Orker task.result.commit at an attested pool", path)
		}
	}
	for path, got := range paths(t, p, attestedPod("kubernetes"), authz.PermTaskResultCommit, "gpu") {
		if !got {
			t.Errorf("%s refused the attested pod", path)
		}
	}
}

// TestPolicy_TheOrkerKeyLocksOutNoConfiguredAdmin: orker:<id> never disables
// a principal auth.admins makes admin, though its credential names that Orker:
// the way back stays configuration's (security review M2, 2026-12-02).
func TestPolicy_TheOrkerKeyLocksOutNoConfiguredAdmin(t *testing.T) {
	admin := &authz.Subject{ID: "serviceaccount:ops", Kind: "service", Issuer: "serviceaccount", OrkerID: "edge-9"}
	config := attestedConfig(authz.AttestationEnforce)
	config.Admins = []string{"serviceaccount:ops"}
	p := mustCompile(t, &orkstackv1.AccessDocument{SchemaVersion: 1, Disabled: []string{"orker:edge-9", "orker:edge-1"}}, config)
	if p.DisabledSubject(admin) {
		t.Fatal("orker:edge-9 disabled an admin of auth.admins")
	}
	if !p.DisabledSubject(staticOrker) {
		t.Fatal("orker:edge-1 no longer disables the Orker it names")
	}
	if _, err := authz.Authorize(authz.Request{Action: authz.Action(authz.PermAccessWrite), Subject: admin, Policy: p}); err != nil {
		t.Fatalf("the admin was refused: %v", err)
	}
}
