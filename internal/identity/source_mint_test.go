package identity

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// instanceProvider is a declared provider as the mint meets one: it
// answers the audience a grant's login is for.
type instanceProvider struct {
	provider.Provider
	name string
}

func (p instanceProvider) Audience() string    { return "aud-" + p.name }
func (p instanceProvider) Name() string        { return p.name }
func (p instanceProvider) LoginScheme() string { return "sts" }
func (p instanceProvider) Parse(ref provider.Ref) (provider.Parsed, error) {
	if strings.HasPrefix(ref.Locator, "nope/") {
		return provider.Parsed{}, errors.New("not a path of this type")
	}
	return provider.Parsed{Ref: ref}, nil
}

// declaredInstanceProviders is a deployment that declares aws and vault.
func declaredInstanceProviders(name string) (provider.Provider, bool) {
	switch name {
	case "aws", "vault":
		return instanceProvider{name: name}, true
	}
	return nil, false
}

// instanceWorld is a mint for an event source's instance over a real local
// record store, with SourceStillAllowed's reads stated.
type instanceWorld struct {
	t      *testing.T
	store  *artifacts.RecordStore
	still  *stillReads
	digest string
	minter *Minter
	now    time.Time
}

func newInstanceWorld(t *testing.T) *instanceWorld {
	t.Helper()
	store, err := artifacts.NewRecordStore(context.Background(), artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jwt.NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	still, digest := allowingReads(t)
	w := &instanceWorld{t: t, store: store, still: still, digest: digest, now: stillT0.Add(time.Minute)}
	w.writeRecord(stillRecord(digest))
	jti := 0
	w.minter = &Minter{
		Sources:       NewSourceChecker(still),
		SourceRecords: store,
		Providers: func(name string) (provider.Provider, bool) {
			if name == "aws" {
				return instanceProvider{name: name}, true
			}
			return nil, false
		},
		Signer: func() (*jwt.Signer, error) { return signer, nil },
		Issuer: "https://ork.example", Deployment: "prod",
		TTL:            TTLBounds{Default: 12 * time.Hour, Min: 10 * time.Minute, Max: 24 * time.Hour},
		InstanceMaxTTL: 2 * time.Hour,
		RecordIssuance: true,
		Now:            func() time.Time { return w.now },
		NewJTI:         func() string { jti++; return strings.Repeat("0", 15) + string(rune('0'+jti)) },
	}
	return w
}

func (w *instanceWorld) writeRecord(a artifacts.SourceAdmission) {
	w.t.Helper()
	if _, _, err := w.store.WriteSourceAdmission(context.Background(), a); err != nil {
		w.t.Fatal(err)
	}
}

func (w *instanceWorld) request() InstanceMintRequest {
	return InstanceMintRequest{Namespace: "payments", NamespaceID: "ns_1", EventSource: "orders", EventSourceID: stillSourceID,
		Pool: "main", Orkflow: "ingest", Resource: authz.Resource{Namespace: "payments", Orkflow: "ingest"}, Index: 2, Epoch: 7, Attempt: 1, Digest: w.digest, Save: "sv-01",
		Newest:  &SourceSave{Save: "sv-01", Digest: w.digest},
		Tokens:  []TokenAsk{{Name: "broker", Audience: "https://broker.example"}, {Name: "grant:sqs-read", Audience: "aud-aws"}},
		Arrived: stillT0}
}

func heldOf(t *testing.T, err error) (*MintError, string) {
	t.Helper()
	var m *MintError
	if !errors.As(err, &m) {
		t.Fatalf("err = %v, want a MintError", err)
	}
	return m, m.Held
}

// TestIssueInstance_IssuesWhatTheSaveAdmitted: a request the confirmed
// save's record declares, still allowed, is signed with an instance's
// claims, capped at the instance's ceiling, and recorded before it is
// answered.
func TestIssueInstance_IssuesWhatTheSaveAdmitted(t *testing.T) {
	w := newInstanceWorld(t)
	issued, err := w.minter.IssueInstance(context.Background(), w.request(), Caller{Principal: "orker:o1", OrkerID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	tokens := issued.Tokens
	if len(tokens) != 2 {
		t.Fatalf("tokens = %+v", tokens)
	}
	for _, tok := range tokens {
		if tok.ExpiresIn != 2*time.Hour {
			t.Errorf("%s lives %s, want the instance's ceiling 2h", tok.Name, tok.ExpiresIn)
		}
	}
	page, _, err := w.store.ListSourceIssued(context.Background(), artifacts.SourceIssuedQuery{Namespace: "payments", EventSourceID: stillSourceID})
	if err != nil || len(page) != 1 {
		t.Fatalf("records = %+v, %v", page, err)
	}
	rec := page[0].Value
	if rec.Index != 2 || rec.Epoch != 7 || rec.OrkerID != "o1" || len(rec.Tokens) != 2 ||
		rec.Tokens[0].Subject != "ork:namespace:payments:event-source:orders" ||
		rec.Tokens[1].Subject != "ork:namespace:payments:event-source:orders:grant:sqs-read" {
		t.Fatalf("record = %+v", rec)
	}
	if w.still.recordRead != 1 {
		t.Fatalf("7i read the record %d times, want once", w.still.recordRead)
	}
	want := []InstanceGrant{{Name: "sqs-read", Provider: "aws", Principal: "arn:aws:iam::1:role/r", Audience: "aud-aws"}}
	if !slices.Equal(issued.Grants, want) {
		t.Fatalf("grants = %+v, want %+v", issued.Grants, want)
	}
}

// TestIssueInstance_AGrantTokenMayNameNoAudience: an instance's Orker does
// not know a grant's provider before its first mint, so it asks for the
// grant's token with no audience; the engine answers the provider's.
func TestIssueInstance_AGrantTokenMayNameNoAudience(t *testing.T) {
	w := newInstanceWorld(t)
	req := w.request()
	req.Tokens = []TokenAsk{{Name: "grant:sqs-read"}}
	issued, err := w.minter.IssueInstance(context.Background(), req, Caller{Principal: "orker:o1", OrkerID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(issued.Tokens) != 1 || issued.Tokens[0].Audience != "aud-aws" || len(issued.Grants) != 1 || issued.Grants[0].Audience != "aud-aws" {
		t.Fatalf("issued = %+v", issued)
	}
	// An identity's audience is never left to the engine.
	req.Tokens = []TokenAsk{{Name: "broker"}}
	_, err = w.minter.IssueInstance(context.Background(), req, Caller{Principal: "orker:o1", OrkerID: "o1"})
	if _, held := heldOf(t, err); held != HeldRequestNotDeclared {
		t.Fatalf("an identity with no audience = %v", err)
	}
}

// TestIssueInstance_StepTwoI: what 2i answers. Nothing the request chooses
// pauses a source: a record not found, a request the save does not make
// and a newer save not known are IDENTITY_UNAVAILABLE with their held
// value; only a record under this id naming another source is refused.
func TestIssueInstance_StepTwoI(t *testing.T) {
	ctx := context.Background()
	caller := Caller{Principal: "orker:o1", OrkerID: "o1"}
	for _, tc := range []struct {
		name      string
		edit      func(w *instanceWorld, r *InstanceMintRequest)
		reason    string
		held      string
		withdrawn string
	}{
		{name: "no save", edit: func(_ *instanceWorld, r *InstanceMintRequest) { r.Save = ""; r.Newest = nil },
			reason: ReasonUnavailable, held: HeldRecordMissing},
		{name: "no record of the save", edit: func(_ *instanceWorld, r *InstanceMintRequest) { r.Save = "sv-09"; r.Newest.Save = "sv-09" },
			reason: ReasonUnavailable, held: HeldRecordMissing},
		{name: "an identity the save does not declare", edit: func(_ *instanceWorld, r *InstanceMintRequest) {
			r.Tokens = []TokenAsk{{Name: "broker", Audience: "https://other.example"}}
		}, reason: ReasonUnavailable, held: HeldRequestNotDeclared},
		{name: "a grant's login for another audience", edit: func(_ *instanceWorld, r *InstanceMintRequest) {
			r.Tokens = []TokenAsk{{Name: "grant:sqs-read", Audience: "sts"}}
		}, reason: ReasonUnavailable, held: HeldRequestNotDeclared},
		{name: "a grant the save does not hold", edit: func(_ *instanceWorld, r *InstanceMintRequest) {
			r.Tokens = []TokenAsk{{Name: "grant:other", Audience: "aud-aws"}}
		}, reason: ReasonUnavailable, held: HeldRequestNotDeclared},
		{name: "a name asked twice", edit: func(_ *instanceWorld, r *InstanceMintRequest) {
			r.Tokens = []TokenAsk{{Name: "broker", Audience: "https://broker.example"}, {Name: "broker", Audience: "https://broker.example"}}
		}, reason: ReasonUnavailable, held: HeldRequestNotDeclared},
		{name: "the newest save not known", edit: func(_ *instanceWorld, r *InstanceMintRequest) { r.Newest = nil },
			reason: ReasonUnavailable, held: HeldRecordMissing},
		{name: "the newest save's record not found", edit: func(_ *instanceWorld, r *InstanceMintRequest) {
			r.Newest = &SourceSave{Save: "sv-02", Digest: strings.Repeat("e", 64)}
		}, reason: ReasonUnavailable, held: HeldRecordMissing},
		{name: "a newer save that withdraws now, without the entry", edit: func(w *instanceWorld, r *InstanceMintRequest) {
			newer := stillRecord(strings.Repeat("e", 64))
			newer.Save, newer.WithdrawNow = "sv-02", true
			newer.Table = newer.Table[1:]
			w.writeRecord(newer)
			r.Newest = &SourceSave{Save: "sv-02", Digest: newer.ServiceSpecSHA256}
		}, reason: ReasonUnavailable, held: HeldRequestNotDeclared, withdrawn: "sv-02"},
		{name: "a newer save that withdraws now, repointing the grant", edit: func(w *instanceWorld, r *InstanceMintRequest) {
			newer := stillRecord(strings.Repeat("e", 64))
			newer.Save, newer.WithdrawNow = "sv-02", true
			newer.Table[1].Principal = "arn:aws:iam::1:role/other"
			w.writeRecord(newer)
			r.Newest = &SourceSave{Save: "sv-02", Digest: newer.ServiceSpecSHA256}
			r.Tokens = r.Tokens[1:]
		}, reason: ReasonUnavailable, held: HeldRequestNotDeclared, withdrawn: "sv-02"},
		{name: "a record under this id naming another source", edit: func(w *instanceWorld, r *InstanceMintRequest) {
			other := stillRecord(w.digest)
			other.Save, other.EventSource = "sv-05", "refunds"
			w.writeRecord(other)
			r.Save, r.Newest.Save = "sv-05", "sv-05"
		}, reason: ReasonNotAdmitted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newInstanceWorld(t)
			req := w.request()
			tc.edit(w, &req)
			_, err := w.minter.IssueInstance(ctx, req, caller)
			m, held := heldOf(t, err)
			if m.Reason != tc.reason || held != tc.held || m.Withdrawn != tc.withdrawn {
				t.Fatalf("answer = %s held=%q withdrawn=%q (%s), want %s held=%q withdrawn=%q",
					m.Reason, held, m.Withdrawn, m.Message, tc.reason, tc.held, tc.withdrawn)
			}
			if tc.reason == ReasonUnavailable && !m.Unavailable {
				t.Fatal("an unavailable answer is not marked unavailable")
			}
			if held == HeldRequestNotDeclared && tc.withdrawn == "" && !m.Audit {
				t.Fatal("a request the save does not make is not audited")
			}
			page, _, err := w.store.ListSourceIssued(ctx, artifacts.SourceIssuedQuery{Namespace: "payments", EventSourceID: stillSourceID})
			if err != nil || len(page) != 0 {
				t.Fatalf("a refused mint left records %+v, %v", page, err)
			}
		})
	}

	// A newer save that does not withdraw now leaves the older save's
	// table in force, and one that keeps the entries allows them.
	for name, edit := range map[string]func(*artifacts.SourceAdmission){
		"not withdrawing":         func(a *artifacts.SourceAdmission) { a.Table = a.Table[:1] },
		"withdrawing, keeping it": func(a *artifacts.SourceAdmission) { a.WithdrawNow = true },
	} {
		w := newInstanceWorld(t)
		newer := stillRecord(strings.Repeat("e", 64))
		newer.Save = "sv-02"
		edit(&newer)
		w.writeRecord(newer)
		req := w.request()
		req.Newest = &SourceSave{Save: "sv-02", Digest: newer.ServiceSpecSHA256}
		if _, err := w.minter.IssueInstance(ctx, req, caller); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// TestIssueInstance_StillAllowed: 7i's revoked is IDENTITY_REVOKED, its
// unavailable IDENTITY_UNAVAILABLE, and neither writes a record.
func TestIssueInstance_StillAllowed(t *testing.T) {
	ctx := context.Background()
	caller := Caller{Principal: "orker:o1", OrkerID: "o1"}

	w := newInstanceWorld(t)
	revoked := stillPolicyAllowing()
	revoked.Audiences = nil
	// Both reads sent after the request arrived, as a revocation needs.
	w.still.policies = []stillPolicy{{p: revoked, at: stillT0.Add(time.Second)}}
	w.still.accesses[0].at = stillT0.Add(time.Second)
	_, err := w.minter.IssueInstance(ctx, w.request(), caller)
	if m, _ := heldOf(t, err); m.Reason != ReasonRevoked || m.Unavailable {
		t.Fatalf("a revoked audience = %+v", m)
	}

	w = newInstanceWorld(t)
	w.still.policies = []stillPolicy{{err: errors.New("store down")}}
	_, err = w.minter.IssueInstance(ctx, w.request(), caller)
	if m, held := heldOf(t, err); m.Reason != ReasonUnavailable || !m.Unavailable || held != HeldUnanswered {
		t.Fatalf("an unread policy = %+v", m)
	}
	page, _, _ := w.store.ListSourceIssued(ctx, artifacts.SourceIssuedQuery{Namespace: "payments", EventSourceID: stillSourceID})
	if len(page) != 0 {
		t.Fatalf("records %+v", page)
	}
}

// TestIssueInstance_NoSignerNoToken: a replica with no eligible key issues
// nothing, and one with no source checker refuses rather than skipping 7i.
func TestIssueInstance_NoSignerNoToken(t *testing.T) {
	ctx := context.Background()
	caller := Caller{Principal: "orker:o1", OrkerID: "o1"}
	w := newInstanceWorld(t)
	w.minter.Signer = func() (*jwt.Signer, error) { return nil, errors.New("none") }
	if _, err := w.minter.IssueInstance(ctx, w.request(), caller); err == nil {
		t.Fatal("tokens with no signer")
	}
	w = newInstanceWorld(t)
	w.minter.Sources = nil
	_, err := w.minter.IssueInstance(ctx, w.request(), caller)
	if m, _ := heldOf(t, err); m.Reason != ReasonEngineRefused {
		t.Fatalf("no checker = %+v", m)
	}
}

// TestIssueInstance_ALifeIsItsEntrys: a token lives what its own entry
// asks, held between min_ttl and the instance's ceiling.
func TestIssueInstance_ALifeIsItsEntrys(t *testing.T) {
	w := newInstanceWorld(t)
	rec := stillRecord(w.digest)
	rec.Save = "sv-03"
	rec.Table = []artifacts.SourceAdmitted{
		{Name: "broker", Audience: "https://a.example", TTLSeconds: 900},
		{Name: "metrics", Audience: "https://b.example", TTLSeconds: 3600},
	}
	w.writeRecord(rec)
	req := w.request()
	req.Digest, req.Save, req.Newest = rec.ServiceSpecSHA256, "sv-03", &SourceSave{Save: "sv-03", Digest: rec.ServiceSpecSHA256}
	req.Tokens = []TokenAsk{{Name: "broker", Audience: "https://a.example"}}
	w.still.record = artifacts.RecordRead[artifacts.SourceAdmission]{Answer: artifacts.RecordFound, Value: rec}
	w.still.policies[0].p.Audiences = []string{"https://a.example", "https://b.example"}
	issued, err := w.minter.IssueInstance(context.Background(), req, Caller{Principal: "orker:o1", OrkerID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(issued.Tokens) != 1 || issued.Tokens[0].ExpiresIn != 15*time.Minute || len(issued.Grants) != 0 {
		t.Fatalf("issued = %+v, want one token living its entry's 15m and no grant", issued)
	}
}

// TestIssueInstance_ALifeAboveTheCeilingIsCapped: an entry that asks more
// than identity.token.instance_max_ttl is issued for the ceiling.
func TestIssueInstance_ALifeAboveTheCeilingIsCapped(t *testing.T) {
	w := newInstanceWorld(t)
	rec := stillRecord(w.digest)
	rec.Save = "sv-03"
	rec.Table = []artifacts.SourceAdmitted{{Name: "broker", Audience: "https://a.example", TTLSeconds: int64(4 * time.Hour / time.Second)}}
	w.writeRecord(rec)
	req := w.request()
	req.Digest, req.Save, req.Newest = rec.ServiceSpecSHA256, "sv-03", &SourceSave{Save: "sv-03", Digest: rec.ServiceSpecSHA256}
	req.Tokens = []TokenAsk{{Name: "broker", Audience: "https://a.example"}}
	w.still.record = artifacts.RecordRead[artifacts.SourceAdmission]{Answer: artifacts.RecordFound, Value: rec}
	w.still.policies[0].p.Audiences = []string{"https://a.example"}
	if w.minter.InstanceMaxTTL >= 4*time.Hour || w.minter.TTL.Max < 4*time.Hour {
		t.Fatalf("the world's ceiling %v and max %v do not test the cap", w.minter.InstanceMaxTTL, w.minter.TTL.Max)
	}
	issued, err := w.minter.IssueInstance(context.Background(), req, Caller{Principal: "orker:o1", OrkerID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(issued.Tokens) != 1 || issued.Tokens[0].ExpiresIn != w.minter.InstanceMaxTTL {
		t.Fatalf("issued = %+v, want one token living the ceiling %v", issued, w.minter.InstanceMaxTTL)
	}
}

// TestIssueInstance_AReservedAudienceIsRefused: an instance is never issued a
// token for an audience the deployment reserves, even one its save admitted
// before the audience was reserved (the task mint's seam 7).
func TestIssueInstance_AReservedAudienceIsRefused(t *testing.T) {
	w := newInstanceWorld(t)
	rec := stillRecord(w.digest)
	rec.Save = "sv-03"
	rec.Table = []artifacts.SourceAdmitted{{Name: "broker", Audience: "https://a.example", TTLSeconds: 900}}
	w.writeRecord(rec)
	req := w.request()
	req.Digest, req.Save, req.Newest = rec.ServiceSpecSHA256, "sv-03", &SourceSave{Save: "sv-03", Digest: rec.ServiceSpecSHA256}
	req.Tokens = []TokenAsk{{Name: "broker", Audience: "https://a.example"}}
	w.still.record = artifacts.RecordRead[artifacts.SourceAdmission]{Answer: artifacts.RecordFound, Value: rec}
	w.still.policies[0].p.Audiences = []string{"https://a.example"}
	w.minter.ReservedAudiences = []string{"https://a.example"}
	_, err := w.minter.IssueInstance(context.Background(), req, Caller{Principal: "orker:o1", OrkerID: "o1"})
	var m *MintError
	if !errors.As(err, &m) || m.Reason != ReasonAudienceReserved {
		t.Fatalf("err = %v, want %s", err, ReasonAudienceReserved)
	}
}

// TestIssueInstance_EveryWaitNamesItsHeldValue: whatever cannot be read,
// the answer is a wait that names a value of the closed set.
func TestIssueInstance_EveryWaitNamesItsHeldValue(t *testing.T) {
	closed := map[string]bool{HeldNotHeld: true, HeldTombstoned: true, HeldOtherID: true, HeldNoDocument: true, HeldPausedOrMarked: true,
		HeldUnanswered: true, HeldRevokePending: true, HeldRequestNotDeclared: true, HeldRecordMissing: true}
	ctx := context.Background()
	caller := Caller{Principal: "orker:o1", OrkerID: "o1"}
	for name, edit := range map[string]func(w *instanceWorld){
		"the spec unread":      func(w *instanceWorld) { w.still.spec, w.still.specErr = nil, errors.New("503") },
		"the access unread":    func(w *instanceWorld) { w.still.accesses = []stillAccess{{err: errors.New("503")}} },
		"the record not found": func(w *instanceWorld) { w.minter.SourceRecords = failingSourceRecords{w.store, nil, errors.New("503")} },
		"the record unwritten": func(w *instanceWorld) { w.minter.SourceRecords = failingSourceRecords{w.store, errors.New("503"), nil} },
	} {
		w := newInstanceWorld(t)
		edit(w)
		_, err := w.minter.IssueInstance(ctx, w.request(), caller)
		m, held := heldOf(t, err)
		if !m.Unavailable || !closed[held] {
			t.Errorf("%s: %s held=%q (%s)", name, m.Reason, held, m.Message)
		}
	}
}

// failingSourceRecords fails its write or its read, as a store that does not
// answer.
type failingSourceRecords struct {
	store             *artifacts.RecordStore
	writeErr, readErr error
}

func (f failingSourceRecords) ReadSourceAdmission(ctx context.Context, ns, id, sha, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error) {
	if f.readErr != nil {
		return artifacts.RecordRead[artifacts.SourceAdmission]{}, f.readErr
	}
	return f.store.ReadSourceAdmission(ctx, ns, id, sha, save)
}

func (f failingSourceRecords) WriteSourceIssued(ctx context.Context, r artifacts.SourceIssuedRecord) (string, error) {
	if f.writeErr != nil {
		return "", f.writeErr
	}
	return f.store.WriteSourceIssued(ctx, r)
}
