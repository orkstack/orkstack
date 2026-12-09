package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/held"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/internal/jwt"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// audienceProvider is a declared provider as the mint meets one.
type audienceProvider struct{ provider.Provider }

func (audienceProvider) Audience() string { return "sts.amazonaws.com" }

// sourceReads are SourceStillAllowed's reads over a real record store,
// with a spec, a policy and an access document stated.
type sourceReads struct {
	spec   []byte
	store  *artifacts.RecordStore
	policy artifacts.NamespacePolicy
	access *authz.Policy
}

func (r *sourceReads) ReadSpec(context.Context, string, string) ([]byte, bool, error) {
	return r.spec, true, nil
}

func (r *sourceReads) ReadSourceAdmission(ctx context.Context, ns, id, sha, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error) {
	return r.store.ReadSourceAdmission(ctx, ns, id, sha, save)
}

func (r *sourceReads) NamespacePolicy(context.Context, string, time.Time) (artifacts.NamespacePolicy, time.Time, error) {
	return r.policy, time.Now(), nil
}

func (r *sourceReads) AccessPolicy(context.Context, time.Time) (*authz.Policy, time.Time, error) {
	return r.access, time.Now(), nil
}

// revokes records each revoke relayed to a source's workflow.
type revokes struct {
	toldWorkflows
	revoked []string
	err     error
}

func (r *revokes) Revoked(_ context.Context, sourceID, digest, save, _ string) error {
	r.revoked = append(r.revoked, sourceID+"/"+digest+"/"+save)
	return r.err
}

// instanceMintWorld is the door's world with a source whose save declares
// identity broker and grant sqs-read, its record written, and a minter
// that can issue for it.
type instanceMintWorld struct {
	*hostWorld
	still   *sourceReads
	relay   *revokes
	digest  string
	newest  *identity.SourceSave
	service *Service
}

func newInstanceMintWorld(t *testing.T) *instanceMintWorld {
	t.Helper()
	store, err := artifacts.NewRecordStore(context.Background(), artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	spec := eventsources.ServiceSpec{
		Format: eventsources.SpecFormat, Source: eventsources.SpecSource{ID: hostSource, Name: "orders"},
		Image: "registry.example/src@sha256:" + strings.Repeat("1", 64), Contracts: []int32{1}, Profiles: []int32{1},
		Pool: "main", Concurrency: 1, Delivery: "at-least-once",
		Limits: eventsources.SpecLimits{StatusSeconds: 1, StartupSeconds: 1, StopSeconds: 1, AliveSeconds: 1, OrphanSeconds: 1,
			MaxBodyBytes: 1, MaxAttributesBytes: 1, AnswerSeconds: 1, SettleSeconds: 1, HoldSeconds: 1},
		Secrets: []eventsources.SpecSecret{{Name: "queue", Source: "vault:kv/queue", Grant: "sqs-read"}},
	}
	raw, digest, err := eventsources.EncodeServiceSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	rec := artifacts.SourceAdmission{Namespace: "payments", EventSource: "orders", EventSourceID: hostSource, Pool: "main", Orkflow: "ingest",
		ServiceSpecSHA256: digest, Save: "save-1", BuiltBy: artifacts.SourceBuiltBySave,
		Table: []artifacts.SourceAdmitted{{Name: "broker", Audience: "https://broker.example"},
			{Name: "queue", Grant: "sqs-read", Provider: "aws", Principal: "arn:aws:iam::1:role/r"}},
		Writer:        "user:corp:alice",
		WriterBinding: artifacts.SourceWriterBinding{Name: "writers", Selector: "user:corp:alice", Role: "writer", Scope: "namespace:payments"},
		SubjectFormat: artifacts.SubjectFormatOrk, AdmittedAt: time.Now().UTC(), Build: "b1"}
	if _, _, err := store.WriteSourceAdmission(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	doc := &orkstackv1.AccessDocument{SchemaVersion: 1,
		Roles:    []*orkstackv1.Role{{Name: "writer", Permissions: []string{"eventsource.write"}}},
		Bindings: []*orkstackv1.Binding{{Name: "writers", Role: "writer", Scope: "namespace:payments", Subjects: []string{"user:corp:alice"}}}}
	access, err := authz.Compile(doc, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	reads := &sourceReads{spec: raw, store: store, access: access, policy: artifacts.NamespacePolicy{
		Audiences: []string{"https://broker.example"},
		Grants: map[string]artifacts.Grant{"sqs-read": {Provider: "aws", Principal: "arn:aws:iam::1:role/r",
			EventSources: []artifacts.GrantEventSource{{Source: "orders", Orkflow: "ingest"}}}}}}

	host := newHostWorld()
	host.doc.Source.(*orkstackv1.EventSource).OrkflowName = "ingest"
	host.wf.Memo.Slots[0] = held.Slot{Current: held.SlotEpoch{Epoch: 7, Digest: digest, AdmissionSave: "save-1"}}
	host.rec.ServiceDigest = digest
	w := &instanceMintWorld{hostWorld: host, still: reads, relay: &revokes{}, digest: digest, newest: &identity.SourceSave{Save: "save-1", Digest: digest}}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jwt.NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	s := host.service(t)
	s.minter = &identity.Minter{Sources: identity.NewSourceChecker(reads), SourceRecords: store,
		Providers: func(name string) (provider.Provider, bool) { return audienceProvider{}, name == "aws" },
		Signer:    func() (*jwt.Signer, error) { return signer, nil },
		Issuer:    "https://ork.example", Deployment: "prod", RecordIssuance: true,
		TTL:            identity.TTLBounds{Default: time.Hour, Min: 10 * time.Minute, Max: 12 * time.Hour},
		InstanceMaxTTL: 2 * time.Hour, Now: time.Now, NewJTI: func() string { return "jti" }}
	s.mintLimits = identity.NewMintLimits(nil)
	s.sourceWorkflows = w.relay
	s.newestSave = func(held.Result) *identity.SourceSave { return w.newest }
	w.service = s
	return w
}

func (w *instanceMintWorld) request() *orkstackv1.MintAttemptTokensRequest {
	ref := hostRef()
	ref.ServiceDigest = w.digest
	return &orkstackv1.MintAttemptTokensRequest{Instance: ref, ServiceSpecSha256: w.digest,
		Tokens: []*orkstackv1.TokenRequest{{Name: "broker", Audience: "https://broker.example"}, {Name: "grant:sqs-read", Audience: "sts.amazonaws.com"}}}
}

func (w *instanceMintWorld) mint(ctx context.Context, req *orkstackv1.MintAttemptTokensRequest) (*connect.Response[orkstackv1.MintAttemptTokensResponse], error) {
	return w.service.MintAttemptTokens(ctx, connect.NewRequest(req))
}

// TestMintInstance_IssuesForAHeldInstance: an Orker that holds an
// instance whose save declares what it asks is issued its tokens.
func TestMintInstance_IssuesForAHeldInstance(t *testing.T) {
	w := newInstanceMintWorld(t)
	resp, err := w.mint(asHost(hostOrker), w.request())
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Msg.GetTokens(); len(got) != 2 || got[0].GetName() != "broker" || got[1].GetName() != "grant:sqs-read" || got[0].GetToken() == "" {
		t.Fatalf("tokens = %+v", got)
	}
	if got := resp.Msg.GetInstanceMaxTtlSeconds(); got != int64((2 * time.Hour).Seconds()) {
		t.Fatalf("instance_max_ttl_seconds = %d, want the engine's 2h", got)
	}
	grants := resp.Msg.GetInstanceGrants()
	if len(grants) != 1 || grants[0].GetName() != "sqs-read" || grants[0].GetProvider() != "aws" ||
		grants[0].GetPrincipal() != "arn:aws:iam::1:role/r" || grants[0].GetAudience() != "sts.amazonaws.com" {
		t.Fatalf("instance_grants = %+v", grants)
	}
}

// TestMintInstance_Answers: every way an instance's mint issues nothing,
// and what it is answered. Nothing about the calling Orker and nothing the
// request chooses pauses a source; an unavailable answer names its held
// value in the error's metadata and never in its message.
func TestMintInstance_Answers(t *testing.T) {
	for name, tc := range map[string]struct {
		edit  func(w *instanceMintWorld, r *orkstackv1.MintAttemptTokensRequest)
		ctx   func() context.Context
		code  connect.Code
		msg   string
		held  string
		reads int // -1: any
	}{
		"a run's fields beside the instance": {edit: func(_ *instanceMintWorld, r *orkstackv1.MintAttemptTokensRequest) { r.RunId = "ork-1" },
			code: connect.CodeInvalidArgument, reads: 0},
		"two digests that differ": {edit: func(_ *instanceMintWorld, r *orkstackv1.MintAttemptTokensRequest) {
			r.ServiceSpecSha256 = strings.Repeat("f", 64)
		}, code: connect.CodeInvalidArgument, reads: 0},
		"no tokens": {edit: func(_ *instanceMintWorld, r *orkstackv1.MintAttemptTokensRequest) { r.Tokens = nil },
			code: connect.CodeInvalidArgument, reads: 0},
		"a credential that names no Orker": {ctx: func() context.Context { return asHost("") },
			code: connect.CodePermissionDenied, msg: eventsources.ReasonHostNotPermitted, reads: 0},
		"no credential": {ctx: func() context.Context { return authn.WithMode(context.Background(), authn.ModeEnforce) },
			code: connect.CodeUnauthenticated, reads: 0},
		"not permitted at the pool": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) { w.grant = false },
			code: connect.CodePermissionDenied, msg: eventsources.ReasonHostNotPermitted, reads: -1},
		"not held": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) {
			w.wf.Pending[0].LastWorker = "orker-b"
		},
			code: connect.CodeUnavailable, msg: identity.ReasonUnavailable, held: identity.HeldNotHeld, reads: -1},
		"deleted": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) { w.tomb = true },
			code: connect.CodeUnavailable, held: identity.HeldTombstoned, reads: -1},
		"paused": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) { w.doc.Paused = true },
			code: connect.CodeUnavailable, held: identity.HeldPausedOrMarked, reads: -1},
		"no document": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) { w.doc = held.Document{} },
			code: connect.CodeUnavailable, held: identity.HeldNoDocument, reads: -1},
		"another source's document": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) { w.doc.ID = "evs-fedcba9876543210" },
			code: connect.CodeUnavailable, held: identity.HeldOtherID, reads: -1},
		"the cluster down": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) {
			w.failOn, w.err = "describe", errors.New("unavailable")
		}, code: connect.CodeUnavailable, held: identity.HeldUnanswered, reads: -1},
		"a revoke of its save pending": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) {
			w.wf.Memo.Revoke = &held.Revoke{Save: "save-1"}
		}, code: connect.CodeUnavailable, held: identity.HeldRevokePending, reads: -1},
		"the newest save not known": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) { w.newest = nil },
			code: connect.CodeUnavailable, held: identity.HeldRecordMissing, reads: -1},
		"tokens too short for the readmit": {edit: func(w *instanceMintWorld, _ *orkstackv1.MintAttemptTokensRequest) {
			w.service.sourceIdentityUnavailable = "too short"
		}, code: connect.CodeFailedPrecondition, msg: identity.ReasonEngineRefused, reads: 0},
		"a token the save does not declare": {edit: func(_ *instanceMintWorld, r *orkstackv1.MintAttemptTokensRequest) {
			r.Tokens = []*orkstackv1.TokenRequest{{Name: "other", Audience: "x"}}
		}, code: connect.CodeUnavailable, held: identity.HeldRequestNotDeclared, reads: -1},
	} {
		t.Run(name, func(t *testing.T) {
			w := newInstanceMintWorld(t)
			req := w.request()
			if tc.edit != nil {
				tc.edit(w, req)
			}
			ctx := asHost(hostOrker)
			if tc.ctx != nil {
				ctx = tc.ctx()
			}
			_, err := w.mint(ctx, req)
			var cerr *connect.Error
			if !errors.As(err, &cerr) || cerr.Code() != tc.code {
				t.Fatalf("err = %v, want %v", err, tc.code)
			}
			if tc.msg != "" && !strings.HasPrefix(cerr.Message(), tc.msg) {
				t.Fatalf("message = %q, want it to begin %s", cerr.Message(), tc.msg)
			}
			if got := cerr.Meta().Get(heldHeader); got != tc.held {
				t.Fatalf("%s = %q, want %q", heldHeader, got, tc.held)
			}
			if tc.held != "" && strings.Contains(cerr.Message(), tc.held) {
				t.Fatalf("the held value is in the message %q", cerr.Message())
			}
			if tc.reads >= 0 && w.reads != tc.reads {
				t.Fatalf("%d reads before the answer, want %d", w.reads, tc.reads)
			}
			if len(w.relay.revoked) != 0 {
				t.Fatalf("revokes relayed: %v", w.relay.revoked)
			}
		})
	}
}

// TestMintInstance_ARevokeIsRelayed: 7i's revoked is IDENTITY_REVOKED, and
// the engine that answered tells the source's workflow; a relay that fails
// changes nothing of the answer.
func TestMintInstance_ARevokeIsRelayed(t *testing.T) {
	for _, relayErr := range []error{nil, errors.New("frontend down")} {
		w := newInstanceMintWorld(t)
		w.still.policy.Audiences = nil
		w.relay.err = relayErr
		_, err := w.mint(asHost(hostOrker), w.request())
		var cerr *connect.Error
		if !errors.As(err, &cerr) || cerr.Code() != connect.CodeFailedPrecondition || !strings.HasPrefix(cerr.Message(), identity.ReasonRevoked) {
			t.Fatalf("relay %v: err = %v, want IDENTITY_REVOKED", relayErr, err)
		}
		if len(w.relay.revoked) != 1 || w.relay.revoked[0] != hostSource+"/"+w.digest+"/save-1" {
			t.Fatalf("relayed %v", w.relay.revoked)
		}
	}
}

// TestMintInstance_TheCeilingComesFirst: an instance's mints, answered or
// not, are held to its bucket before anything is read.
func TestMintInstance_TheCeilingComesFirst(t *testing.T) {
	w := newInstanceMintWorld(t)
	w.wf.Pending = nil // every mint is not-held
	exhausted := false
	for range 20 {
		_, err := w.mint(asHost(hostOrker), w.request())
		var cerr *connect.Error
		if errors.As(err, &cerr) && cerr.Code() == connect.CodeResourceExhausted {
			exhausted = true
			break
		}
	}
	if !exhausted {
		t.Fatal("twenty mints of one instance in an instant were all read")
	}
	before := w.reads
	_, err := w.mint(asHost(hostOrker), w.request())
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeResourceExhausted || w.reads != before {
		t.Fatalf("past the ceiling: %v, %d reads made", err, w.reads-before)
	}
}

// TestMintInstance_TheNewestSaveIsTheMemos: with the engine's own newest-save
// answer (newestSaveOf), not a test's, an instance's mint holds the save to
// the one the source's workflow applies, as its memo names it: named, the
// instance is issued its tokens; not named, the mint waits
// (held=record-missing).
func TestMintInstance_TheNewestSaveIsTheMemos(t *testing.T) {
	named := newInstanceMintWorld(t)
	named.service.newestSave = newestSaveOf
	named.wf.Memo.Newest = &held.Save{Digest: named.digest, AdmissionSave: "save-1"}
	if resp, err := named.mint(asHost(hostOrker), named.request()); err != nil || len(resp.Msg.GetTokens()) != 2 {
		t.Fatalf("a newest save the memo names: %v, %v; want the two tokens", resp, err)
	}

	unnamed := newInstanceMintWorld(t)
	unnamed.service.newestSave = newestSaveOf
	unnamed.wf.Memo.Newest = nil
	_, err := unnamed.mint(asHost(hostOrker), unnamed.request())
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeUnavailable || cerr.Meta().Get(heldHeader) != identity.HeldRecordMissing {
		t.Fatalf("a memo that names no newest save: %v; want UNAVAILABLE held=%s", err, identity.HeldRecordMissing)
	}
}

// TestMintInstance_TheMemoNotTheStoreSaysTheNewestSave: a save stored and
// not yet applied by the source's workflow does not move what an instance's
// mint holds a save to; until the workflow loads it (its sync, or the pass's
// within one reconcile interval) the memo's target is the newest save, and an
// attempt of that save is issued its tokens.
func TestMintInstance_TheMemoNotTheStoreSaysTheNewestSave(t *testing.T) {
	w := newInstanceMintWorld(t)
	w.service.newestSave = newestSaveOf
	w.wf.Memo.Newest = &held.Save{Digest: w.digest, AdmissionSave: "save-1"}
	stored := w.doc.Source.(*orkstackv1.EventSource)
	stored.ServiceDigest, stored.ServiceRevision = strings.Repeat("e", 64), stored.GetServiceRevision()+1
	if resp, err := w.mint(asHost(hostOrker), w.request()); err != nil || len(resp.Msg.GetTokens()) != 2 {
		t.Fatalf("a newer save stored, the memo's applied: %v, %v; want the attempt's tokens", resp, err)
	}
}
