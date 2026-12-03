package api

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

var recordAt = time.Unix(1_700_000_000, 0).UTC()

func memberOf(rung string, pools ...string) *artifacts.OrkerAttestationMember {
	m := &artifacts.OrkerAttestationMember{Rung: rung, Digest: "0123456789abcdef", RaisedAt: recordAt,
		Pools: map[string][]artifacts.AttestedSubject{}}
	for _, pool := range pools {
		m.Pools[pool] = []artifacts.AttestedSubject{{Kind: "spiffe", Subject: "claims:spire:sub=spiffe://d/orker/" + pool + "/*",
			Issuer: "https://spire.example", Audience: "ork", MaxLifetime: "10m0s"}}
	}
	return m
}

func putRecord(t *testing.T, cas *artifacts.MemoryCAS, mode string, m *artifacts.OrkerAttestationMember) {
	t.Helper()
	if _, err := artifacts.NewModeStoreOn(cas).Put(context.Background(),
		artifacts.ModeRecord{Mode: mode, RaisedAt: recordAt, UpdatedAt: recordAt, OrkerAttestation: m}, artifacts.PutConditions{}); err != nil {
		t.Fatal(err)
	}
}

// TestModeGuard_BootOverAnAttestationMember: an engine refuses to boot below
// the record's member (a lower rung, or a recorded pool its configuration
// lacks), naming the setting; one whose subjects for a recorded pool differ,
// or that is above the record, boots; and raising auth.mode at boot keeps
// the member (e63-design.md §5).
func TestModeGuard_BootOverAnAttestationMember(t *testing.T) {
	ctx := context.Background()
	boot := func(cas *artifacts.MemoryCAS, mode, rung string, own *artifacts.OrkerAttestationMember) (*ModeGuard, error) {
		g := &ModeGuard{Store: artifacts.NewModeStoreOn(cas), Mode: mode, AttestRung: rung, AttestMember: own,
			Now: func() time.Time { return recordAt.Add(time.Hour) }}
		return g, g.Boot(ctx)
	}
	differing := memberOf("enforce", "gpu")
	differing.Pools["gpu"][0].Subject = "claims:spire:sub=spiffe://d/orker/gpu/narrow"
	for _, tc := range []struct {
		name     string
		recorded *artifacts.OrkerAttestationMember
		rung     string
		own      *artifacts.OrkerAttestationMember
		refused  string // "" boots
	}{
		{"the same", memberOf("enforce", "gpu"), "enforce", memberOf("enforce", "gpu"), ""},
		{"subjects that differ", memberOf("enforce", "gpu"), "enforce", differing, ""},
		{"above the record", memberOf("observe", "gpu"), "enforce", memberOf("enforce", "gpu", "main"), ""},
		{"a lower rung", memberOf("enforce", "gpu"), "observe", memberOf("observe", "gpu"), `"enforce"`},
		{"off", memberOf("observe", "gpu"), "off", nil, `"observe"`},
		{"a recorded pool it lacks", memberOf("enforce", "gpu", "main"), "enforce", memberOf("enforce", "gpu"), `"main"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cas := artifacts.NewMemoryCAS()
			putRecord(t, cas, authn.ModeEnforce, tc.recorded)
			g, err := boot(cas, authn.ModeEnforce, tc.rung, tc.own)
			if tc.refused == "" {
				if err != nil {
					t.Fatalf("boot: %v", err)
				}
				if got := g.RecordedAttestation(); got == nil || got.Rung != tc.recorded.Rung {
					t.Fatalf("the recorded member read = %+v", got)
				}
				return
			}
			if !errors.Is(err, ErrModeRecordHigher) || !strings.Contains(err.Error(), "auth.orker_attestation") || !strings.Contains(err.Error(), tc.refused) {
				t.Fatalf("boot = %v; want a refusal naming auth.orker_attestation and %s", err, tc.refused)
			}
		})
	}
	// Raising auth.mode at boot keeps the member.
	cas := artifacts.NewMemoryCAS()
	putRecord(t, cas, authn.ModeObserve, memberOf("observe", "gpu"))
	if _, err := boot(cas, authn.ModeEnforce, "observe", memberOf("observe", "gpu")); err != nil {
		t.Fatal(err)
	}
	rec, _, err := artifacts.NewModeStoreOn(cas).Get(ctx)
	if err != nil || rec.Mode != authn.ModeEnforce || rec.OrkerAttestation == nil || rec.OrkerAttestation.Rung != "observe" {
		t.Fatalf("after raising auth.mode the record is %+v, %v; want enforce with the member kept", rec, err)
	}
}

// TestAccessControl_GrantsAtMostWhatTheRecordGrants: under an enforce
// record, at a recorded pool, an Orker-only permission this replica's
// configuration grants is refused unavailable unless a recorded subject of
// the caller's kind matches it, with its token's issuer, audience, pod
// namespace and life within that subject's; an observe record, a pool the
// record does not list and any other permission refuse nothing
// (e63-design.md §5).
func TestAccessControl_GrantsAtMostWhatTheRecordGrants(t *testing.T) {
	member := func(rung string) *artifacts.OrkerAttestationMember {
		return &artifacts.OrkerAttestationMember{Rung: rung, Digest: "0123456789abcdef", RaisedAt: recordAt,
			Pools: map[string][]artifacts.AttestedSubject{"gpu": {{Kind: "kubernetes",
				Subject: "claims:cluster:sub=system:serviceaccount:orkstack-gpu:orker", Issuer: "https://oidc.example",
				Audience: "https://ork.example/orker", PodNamespaces: []string{"orkstack-gpu"}, MaxLifetime: "10m0s"}}}}
	}
	pod := func(edit func(s *authz.Subject)) *authz.Subject {
		s := &authz.Subject{ID: "service:cluster:system:serviceaccount:orkstack-gpu:orker#u1", Kind: "service", Issuer: "cluster",
			AttestedSub: "system:serviceaccount:orkstack-gpu:orker", Attestor: "kubernetes", OrkerID: "cluster/orkstack-gpu/orker-0/u1",
			TokenIssuer: "https://oidc.example", TokenAudience: "https://ork.example/orker", TokenPodNamespace: "orkstack-gpu", TokenLife: 10 * time.Minute}
		if edit != nil {
			edit(s)
		}
		return s
	}
	for _, tc := range []struct {
		name    string
		rung    string
		sub     *authz.Subject
		perm    authz.Permission
		pool    string
		refused bool
	}{
		{"recorded and matching", "enforce", pod(nil), authz.PermTaskResultCommit, "gpu", false},
		{"another service account", "enforce", pod(func(s *authz.Subject) { s.AttestedSub = "system:serviceaccount:orkstack-gpu:other" }), authz.PermTaskResultCommit, "gpu", true},
		{"another kind", "enforce", pod(func(s *authz.Subject) { s.Attestor = "spiffe" }), authz.PermTaskResultCommit, "gpu", true},
		{"another issuer", "enforce", pod(func(s *authz.Subject) { s.TokenIssuer = "https://other.example" }), authz.PermIdentityTokenMint, "gpu", true},
		{"another audience", "enforce", pod(func(s *authz.Subject) { s.TokenAudience = "https://ork.example/x" }), authz.PermIdentityTokenMint, "gpu", true},
		{"a namespace outside", "enforce", pod(func(s *authz.Subject) { s.TokenPodNamespace = "default" }), authz.PermIdentityTokenMint, "gpu", true},
		{"a longer life", "enforce", pod(func(s *authz.Subject) { s.TokenLife = 11 * time.Minute }), authz.PermIdentityTokenMint, "gpu", true},
		{"a static Orker", "enforce", &authz.Subject{ID: "serviceaccount:orker-gpu", Kind: "service", Issuer: "serviceaccount", OrkerID: "edge-1"}, authz.PermTaskResultCommit, "gpu", true},
		{"a pool not recorded", "enforce", pod(func(s *authz.Subject) { s.Attestor = "spiffe" }), authz.PermTaskResultCommit, "main", false},
		{"another permission", "enforce", pod(func(s *authz.Subject) { s.Attestor = "spiffe" }), authz.PermCatalogRead, "gpu", false},
		{"an observe record", "observe", pod(func(s *authz.Subject) { s.Attestor = "spiffe" }), authz.PermTaskResultCommit, "gpu", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := &ModeGuard{Store: artifacts.NewModeStoreOn(artifacts.NewMemoryCAS()), Mode: authn.ModeEnforce}
			g.adopt(artifacts.ModeRecord{Mode: authn.ModeEnforce, RaisedAt: recordAt, UpdatedAt: recordAt, OrkerAttestation: member(tc.rung)}, "e1")
			a := &AccessControl{Mode: authn.ModeEnforce, ModeRecord: g}
			err := a.recordRefuses(context.Background(), tc.sub, tc.perm, authz.Resource{Pool: tc.pool})
			if tc.refused != (err != nil) {
				t.Fatalf("recordRefuses = %v; refused %v", err, tc.refused)
			}
			if err != nil && (connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "mode record")) {
				t.Fatalf("refusal = %v; want unavailable naming the mode record", err)
			}
		})
	}
	// No guard, or a record with no member, refuses nothing.
	for _, a := range []*AccessControl{nil, {Mode: authn.ModeEnforce}, {Mode: authn.ModeEnforce, ModeRecord: &ModeGuard{}}} {
		if err := a.recordRefuses(context.Background(), pod(func(s *authz.Subject) { s.Attestor = "spiffe" }), authz.PermTaskResultCommit, authz.Resource{Pool: "gpu"}); err != nil {
			t.Fatalf("%+v refused: %v", a, err)
		}
	}
}

// guardAt is an enforcing engine at pool gpu whose clock is *now, having
// read a record that holds m.
func guardAt(t *testing.T, cas *artifacts.MemoryCAS, now *time.Time, m *artifacts.OrkerAttestationMember, audited *[]string) *ModeGuard {
	t.Helper()
	putRecord(t, cas, authn.ModeEnforce, m)
	g := &ModeGuard{Store: artifacts.NewModeStoreOn(cas), Mode: authn.ModeEnforce, AttestRung: "enforce", AttestMember: memberOf("enforce", "gpu"),
		Now: func() time.Time { return *now }, StaleLimit: 5 * time.Minute,
		Audit: func(_ context.Context, action, _ string) { *audited = append(*audited, action) }}
	if err := g.Boot(context.Background()); err != nil {
		t.Fatal(err)
	}
	return g
}

// TestModeGuard_PutsBackALostEnforceMember: a record that loses an enforce
// member it held, deleted or written without it, gets it back from the
// engine that last read it, audited and shown; meanwhile the engine keeps
// granting at most what that member grants. An observe member lost is
// shown and not put back (e63-design.md §5).
func TestModeGuard_PutsBackALostEnforceMember(t *testing.T) {
	ctx := context.Background()
	for name, lose := range map[string]func(cas *artifacts.MemoryCAS){
		"deleted": func(cas *artifacts.MemoryCAS) { cas.Delete(artifacts.ModeRecordKey) },
		"written without it": func(cas *artifacts.MemoryCAS) {
			body, _ := artifacts.EncodeModeRecord(artifacts.ModeRecord{Mode: authn.ModeEnforce, RaisedAt: recordAt, UpdatedAt: recordAt})
			cas.PutRaw(artifacts.ModeRecordKey, body)
		},
	} {
		t.Run(name, func(t *testing.T) {
			cas, now, audited := artifacts.NewMemoryCAS(), recordAt.Add(time.Hour), []string{}
			g := guardAt(t, cas, &now, memberOf("enforce", "gpu"), &audited)
			lose(cas)
			g.Check(ctx)
			rec, _, err := artifacts.NewModeStoreOn(cas).Get(ctx)
			if err != nil || rec.OrkerAttestation == nil || rec.OrkerAttestation.Rung != "enforce" || rec.Mode != authn.ModeEnforce {
				t.Fatalf("the record after the check = %+v, %v; want the enforce member back", rec, err)
			}
			if m := g.RecordedAttestation(); m == nil || m.Rung != "enforce" {
				t.Fatalf("the engine applies %+v", m)
			}
			if !slices.Contains(audited, "auth.orker_attestation.restored") || !strings.Contains(g.Status().Problem, "attestation") {
				t.Fatalf("audited %v, problem %q", audited, g.Status().Problem)
			}
		})
	}
	t.Run("an observe member is not put back", func(t *testing.T) {
		cas, now, audited := artifacts.NewMemoryCAS(), recordAt.Add(time.Hour), []string{}
		g := guardAt(t, cas, &now, memberOf("observe", "gpu"), &audited)
		cas.Delete(artifacts.ModeRecordKey)
		g.Check(ctx)
		if rec, _, err := artifacts.NewModeStoreOn(cas).Get(ctx); err != nil || rec.OrkerAttestation != nil {
			t.Fatalf("the record = %+v, %v; want it written again without the member", rec, err)
		}
		if len(audited) != 0 || !strings.Contains(g.Status().Problem, "attestation") {
			t.Fatalf("audited %v, problem %q", audited, g.Status().Problem)
		}
	})
}

// TestModeGuard_StaleRecordRefusesAttestedPools: once the record has gone
// unread for the stale limit, the four Orker-only permissions are refused
// unavailable at every pool the last record or this engine attests, and
// granted again after a good read; another pool and permission are not
// touched (e63-design.md §5).
func TestModeGuard_StaleRecordRefusesAttestedPools(t *testing.T) {
	ctx := context.Background()
	cas, now, audited := artifacts.NewMemoryCAS(), recordAt.Add(time.Hour), []string{}
	g := guardAt(t, cas, &now, memberOf("enforce", "gpu"), &audited)
	a := &AccessControl{Mode: authn.ModeEnforce, ModeRecord: g}
	pod := &authz.Subject{ID: "service:spire:spiffe://d/orker/gpu/o1", Kind: "service", Issuer: "spire", Attestor: "spiffe",
		AttestedSub: "spiffe://d/orker/gpu/o1", TokenIssuer: "https://spire.example", TokenAudience: "ork", TokenLife: time.Minute}
	refused := func(perm authz.Permission, pool string) bool {
		return a.recordRefuses(ctx, pod, perm, authz.Resource{Pool: pool}) != nil
	}
	if refused(authz.PermTaskResultCommit, "gpu") {
		t.Fatal("a fresh record refused an attested, recorded pod")
	}
	cas.SetFailure(errors.New("store down"))
	now = now.Add(4 * time.Minute)
	g.Check(ctx)
	if refused(authz.PermTaskResultCommit, "gpu") {
		t.Fatal("refused inside the stale limit")
	}
	now = now.Add(2 * time.Minute)
	g.Check(ctx)
	err := a.recordRefuses(ctx, pod, authz.PermTaskResultCommit, authz.Resource{Pool: "gpu"})
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "mode record") {
		t.Fatalf("past the stale limit = %v; want unavailable naming the mode record", err)
	}
	if p := g.Status().Problem; !strings.Contains(p, "auth.policy_stale_limit") {
		t.Fatalf("the engine does not say why it refuses: problem %q", p)
	}
	if refused(authz.PermTaskResultCommit, "main") || refused(authz.PermCatalogRead, "gpu") {
		t.Fatal("a pool nothing attests, or another permission, was refused")
	}
	cas.SetFailure(nil)
	g.Check(ctx)
	if refused(authz.PermTaskResultCommit, "gpu") {
		t.Fatal("still refused after a good read")
	}
}

// TestModeGuard_BootOnAMissingRecordSaysAMemberMayBeLost: an engine whose
// configuration attests, booting where there is no record, writes the mode
// alone, never a member, and shows that a member raised before is lost
// unless a running engine writes it back (e63-design.md §5).
func TestModeGuard_BootOnAMissingRecordSaysAMemberMayBeLost(t *testing.T) {
	ctx := context.Background()
	cas := artifacts.NewMemoryCAS()
	g := &ModeGuard{Store: artifacts.NewModeStoreOn(cas), Mode: authn.ModeEnforce, AttestRung: "enforce", AttestMember: memberOf("enforce", "gpu"),
		Now: func() time.Time { return recordAt }}
	if err := g.Boot(ctx); err != nil {
		t.Fatal(err)
	}
	if rec, _, err := artifacts.NewModeStoreOn(cas).Get(ctx); err != nil || rec.OrkerAttestation != nil {
		t.Fatalf("the record = %+v, %v; want the mode alone", rec, err)
	}
	if p := g.Status().Problem; !strings.Contains(p, "no mode record") || !strings.Contains(p, "attestation") {
		t.Fatalf("problem = %q", p)
	}
	// An engine that attests nothing says nothing.
	quiet := &ModeGuard{Store: artifacts.NewModeStoreOn(artifacts.NewMemoryCAS()), Mode: authn.ModeEnforce, Now: func() time.Time { return recordAt }}
	if err := quiet.Boot(ctx); err != nil || quiet.Status().Problem != "" {
		t.Fatalf("an engine that attests nothing: %v, %q", err, quiet.Status().Problem)
	}
}

// TestModeGuard_AttestedSelectors: the subjects the record lists for one
// attesting issuer, which the authenticator refuses unavailable when this
// engine lacks them; none with no member, or for another issuer.
func TestModeGuard_AttestedSelectors(t *testing.T) {
	ctx := context.Background()
	cas, now, audited := artifacts.NewMemoryCAS(), recordAt.Add(time.Hour), []string{}
	g := guardAt(t, cas, &now, memberOf("enforce", "gpu"), &audited)
	got := g.AttestedSelectors("spire")
	var subjects []string
	for _, sel := range got {
		subjects = append(subjects, sel.String())
	}
	slices.Sort(subjects)
	if want := []string{"claims:spire:sub=spiffe://d/orker/gpu/*"}; !slices.Equal(subjects, want) {
		t.Fatalf("selectors = %v; want %v", subjects, want)
	}
	if other := g.AttestedSelectors("cluster"); len(other) != 0 {
		t.Fatalf("another issuer's = %v", other)
	}
	empty := &ModeGuard{Store: artifacts.NewModeStoreOn(artifacts.NewMemoryCAS()), Mode: authn.ModeEnforce}
	if err := empty.Boot(ctx); err != nil || len(empty.AttestedSelectors("spire")) != 0 {
		t.Fatalf("no member: %v, %v", err, empty.AttestedSelectors("spire"))
	}
}

// TestGetAccess_SaysTheRecordsProblemAndTheLag: AccessStatus carries the
// mode record's problem, and the pools where this engine's Orker
// attestation differs from the record's (e63-design.md §5).
func TestGetAccess_SaysTheRecordsProblemAndTheLag(t *testing.T) {
	differing := memberOf("enforce", "gpu", "edge")
	differing.Pools["gpu"][0].Subject = "claims:spire:sub=spiffe://d/orker/gpu/narrow"
	w := newRaiseWorld(t, differing, memberOf("enforce", "gpu", "main"))
	w.h.svc.access.ModeRecord.setProblem("the mode record lost its Orker attestation")
	resp, err := w.h.GetAccess(asAlice(authn.ModeEnforce), connect.NewRequest(&orkstackv1.GetAccessRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	st := resp.Msg.GetStatus()
	if !strings.Contains(st.GetModeRecordProblem(), "lost its Orker attestation") {
		t.Errorf("mode_record_problem = %q", st.GetModeRecordProblem())
	}
	if got := st.GetOrkerAttestationLag(); !slices.Equal(got, []string{"edge", "gpu", "main"}) {
		t.Errorf("orker_attestation_lag = %v; want edge (only here), gpu (other subjects), main (only recorded)", got)
	}
}

// TestAccessRows_OrkerPermissionsAreDecidedByTheirHandlers: no row asks one
// of the four Orker-only permissions at the interceptor: each handler asks it
// itself, through authorizeWithIDs or the held check, which apply the mode
// record's Orker attestation (security review M3, 2026-12-02).
func TestAccessRows_OrkerPermissionsAreDecidedByTheirHandlers(t *testing.T) {
	for procedure, row := range accessRows {
		for _, c := range row.checks {
			for one := &c; one != nil; one = one.orElse {
				if authz.IsOrkerPermission(one.perm) && !row.decidedByHandler {
					t.Errorf("%s asks %s at the interceptor, where the mode record's Orker attestation is not applied", procedure, one.perm)
				}
			}
		}
	}
}

// TestModeGuard_CheckKeepsANewerRecordThisEngineWrote: a check whose read
// began before this engine wrote the record (a raise or a lowering) does not
// put the older read over the newer one it adopted (Go review M4,
// 2026-12-02).
func TestModeGuard_CheckKeepsANewerRecordThisEngineWrote(t *testing.T) {
	ctx := context.Background()
	cas, now, audited := artifacts.NewMemoryCAS(), recordAt.Add(time.Hour), []string{}
	g := guardAt(t, cas, &now, memberOf("observe", "gpu"), &audited)
	hang, arrived := make(chan struct{}), make(chan struct{}, 1)
	cas.SetHang(hang, arrived)
	done := make(chan struct{})
	go func() { g.Check(ctx); close(done) }()
	<-arrived // the check's read has begun, and reads the observe record
	newer := artifacts.ModeRecord{Mode: authn.ModeEnforce, RaisedAt: recordAt, UpdatedAt: now, OrkerAttestation: memberOf("enforce", "gpu")}
	g.adopt(newer, "newer-etag")
	cas.SetHang(nil, nil)
	close(hang)
	<-done
	if m := g.RecordedAttestation(); m == nil || m.Rung != "enforce" {
		t.Fatalf("the check put its older read over the record this engine wrote: %+v", m)
	}
}
