package identity

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

const stillSourceID = "evs-0123456789abcdef"

var stillT0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// stillReads is the reads SourceStillAllowed makes, each answer stated, and
// how often each was asked.
type stillReads struct {
	spec      []byte
	specErr   error
	record    artifacts.RecordRead[artifacts.SourceAdmission]
	recordErr error
	// policies and accesses answer in turn: the first for a read that may
	// rest on a copy, the second for a read sent after a time.
	policies   []stillPolicy
	accesses   []stillAccess
	specReads  int
	recordRead int
	afters     []time.Time
}

type stillPolicy struct {
	p   artifacts.NamespacePolicy
	at  time.Time
	err error
}

type stillAccess struct {
	p   *authz.Policy
	at  time.Time
	err error
}

func (r *stillReads) ReadSpec(_ context.Context, id, digest string) ([]byte, bool, error) {
	r.specReads++
	return r.spec, r.spec != nil, r.specErr
}

func (r *stillReads) ReadSourceAdmission(_ context.Context, ns, id, sha, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error) {
	r.recordRead++
	return r.record, r.recordErr
}

func (r *stillReads) NamespacePolicy(_ context.Context, ns string, after time.Time) (artifacts.NamespacePolicy, time.Time, error) {
	r.afters = append(r.afters, after)
	i := 0
	if !after.IsZero() && len(r.policies) > 1 {
		i = 1
	}
	got := r.policies[i]
	return got.p, got.at, got.err
}

func (r *stillReads) AccessPolicy(_ context.Context, after time.Time) (*authz.Policy, time.Time, error) {
	i := 0
	if !after.IsZero() && len(r.accesses) > 1 {
		i = 1
	}
	got := r.accesses[i]
	return got.p, got.at, got.err
}

// declaringSpec is a service spec, whose secret is a grant's when declares.
func declaringSpec(t *testing.T, declares bool) ([]byte, string) {
	t.Helper()
	spec := eventsources.ServiceSpec{
		Format: eventsources.SpecFormat, Source: eventsources.SpecSource{ID: stillSourceID, Name: "orders"},
		Image: "registry.example/src@sha256:" + strings.Repeat("1", 64), Contracts: []int32{1}, Profiles: []int32{1},
		Pool: "main", Concurrency: 1, Delivery: "at-least-once",
		Limits: eventsources.SpecLimits{StatusSeconds: 1, StartupSeconds: 1, StopSeconds: 1, AliveSeconds: 1, OrphanSeconds: 1,
			MaxBodyBytes: 1, MaxAttributesBytes: 1, AnswerSeconds: 1, SettleSeconds: 1, HoldSeconds: 1},
	}
	if declares {
		spec.Secrets = []eventsources.SpecSecret{{Name: "queue", Source: "vault:kv/queue", Grant: "sqs-read"}}
	}
	raw, digest, err := eventsources.EncodeServiceSpec(spec)
	if err != nil {
		t.Fatal(err)
	}
	return raw, digest
}

func stillRecord(digest string) artifacts.SourceAdmission {
	return artifacts.SourceAdmission{
		Namespace: "payments", EventSource: "orders", EventSourceID: stillSourceID, Pool: "main", Orkflow: "ingest",
		ServiceSpecSHA256: digest, Save: "sv-01", BuiltBy: artifacts.SourceBuiltBySave,
		Table: []artifacts.SourceAdmitted{
			{Name: "broker", Audience: "https://broker.example"},
			{Name: "queue", Grant: "sqs-read", Provider: "aws", Principal: "arn:aws:iam::1:role/r"},
		},
		Writer:        "user:corp:alice",
		WriterBinding: artifacts.SourceWriterBinding{Name: "writers", Selector: "group:corp:payments", Role: "writer", Scope: "namespace:payments"},
		SubjectFormat: artifacts.SubjectFormatOrk, AdmittedAt: stillT0, Build: "b1",
	}
}

func stillPolicyAllowing() artifacts.NamespacePolicy {
	return artifacts.NamespacePolicy{
		Audiences: []string{"https://broker.example"},
		Grants: map[string]artifacts.Grant{"sqs-read": {Provider: "aws", Principal: "arn:aws:iam::1:role/r",
			EventSources: []artifacts.GrantEventSource{{Source: "orders", Orkflow: "ingest"}}}},
	}
}

func stillAccessDoc(t *testing.T, bindings ...*orkstackv1.Binding) *authz.Policy {
	t.Helper()
	doc := &orkstackv1.AccessDocument{SchemaVersion: 1,
		Roles:    []*orkstackv1.Role{{Name: "writer", Permissions: []string{"eventsource.write"}}, {Name: "reader", Permissions: []string{"eventsource.read"}}},
		Bindings: bindings}
	p, err := authz.Compile(doc, nil, stillT0)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func writersBinding() *orkstackv1.Binding {
	return &orkstackv1.Binding{Name: "writers", Role: "writer", Scope: "namespace:payments", Subjects: []string{"group:corp:payments"}}
}

func stillAsk(digest string, purpose SourcePurpose) SourceAsk {
	return SourceAsk{Namespace: "payments", SourceID: stillSourceID, Source: "orders", Orkflow: "ingest",
		Resource: authz.Resource{Namespace: "payments", Orkflow: "ingest"},
		Digest:   digest, Save: "sv-01", Purpose: purpose, Since: stillT0}
}

func allowingReads(t *testing.T) (*stillReads, string) {
	t.Helper()
	raw, digest := declaringSpec(t, true)
	return &stillReads{
		spec:     raw,
		record:   artifacts.RecordRead[artifacts.SourceAdmission]{Answer: artifacts.RecordFound, Value: stillRecord(digest)},
		policies: []stillPolicy{{p: stillPolicyAllowing(), at: stillT0.Add(-5 * time.Second)}},
		accesses: []stillAccess{{p: stillAccessDoc(t, writersBinding()), at: stillT0.Add(-5 * time.Second)}},
	}, digest
}

// SourceStillAllowed answers allowed only on what it read: a spec that
// declares nothing on the spec alone; a declaring one on its record, the
// policy and the access document. Anything unread is unavailable, naming
// the read; a fact that no longer holds is revoked, naming its kind and
// name.
func TestSourceStillAllowed_Answers(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		change func(*stillReads, *SourceAsk)
		want   SourceAnswer
	}{
		{name: "allowed", want: SourceAnswer{Verdict: SourceAllowed}},
		{name: "spec unread", change: func(r *stillReads, _ *SourceAsk) { r.spec, r.specErr = nil, errors.New("down") },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadSpec}},
		{name: "spec missing", change: func(r *stillReads, _ *SourceAsk) { r.spec = nil },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadSpec}},
		{name: "spec not its digest", change: func(r *stillReads, _ *SourceAsk) { r.spec = append(append([]byte(nil), r.spec...), ' ') },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadSpec}},
		{name: "no save", change: func(_ *stillReads, a *SourceAsk) { a.Save = "" },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadRecord}},
		{name: "record not found", change: func(r *stillReads, _ *SourceAsk) { r.record.Answer = artifacts.RecordNone },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadRecord}},
		{name: "record invalid", change: func(r *stillReads, _ *SourceAsk) { r.record.Answer = artifacts.RecordInvalid },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadRecord}},
		{name: "record of another source", change: func(r *stillReads, _ *SourceAsk) { r.record.Value.EventSource = "invoices" },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadRecord}},
		{name: "record unread", change: func(r *stillReads, _ *SourceAsk) { r.recordErr = errors.New("down") },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadRecord}},
		{name: "policy unread", change: func(r *stillReads, _ *SourceAsk) { r.policies[0].err = errors.New("stale") },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadPolicy}},
		{name: "access unread", change: func(r *stillReads, _ *SourceAsk) { r.accesses[0].err = errors.New("stale") },
			want: SourceAnswer{Verdict: SourceUnavailable, Unread: UnreadAccess}},
		{name: "audience unlisted", change: func(r *stillReads, _ *SourceAsk) {
			r.policies[0].p.Audiences, r.policies[0].at = []string{"https://other.example"}, stillT0.Add(time.Second)
		}, want: SourceAnswer{Verdict: SourceRevoked, Kind: RevokedAudience, Name: "https://broker.example"}},
		{name: "grant gone", change: func(r *stillReads, _ *SourceAsk) {
			r.policies[0].p.Grants, r.policies[0].at = nil, stillT0.Add(time.Second)
		}, want: SourceAnswer{Verdict: SourceRevoked, Kind: RevokedGrant, Name: "sqs-read"}},
		{name: "grant repointed", change: func(r *stillReads, _ *SourceAsk) {
			g := r.policies[0].p.Grants["sqs-read"]
			g.Principal = "arn:aws:iam::1:role/other"
			r.policies[0].p.Grants["sqs-read"], r.policies[0].at = g, stillT0.Add(time.Second)
		}, want: SourceAnswer{Verdict: SourceRevoked, Kind: RevokedGrant, Name: "sqs-read"}},
		{name: "grant lists the source bound to another Orkflow", change: func(r *stillReads, a *SourceAsk) {
			a.Orkflow, a.Resource.Orkflow = "other", "other"
			r.policies[0].at, r.accesses[0].at = stillT0.Add(time.Second), stillT0.Add(time.Second)
		}, want: SourceAnswer{Verdict: SourceRevoked, Kind: RevokedGrant, Name: "sqs-read"}},
		{name: "writer's binding removed", change: func(r *stillReads, _ *SourceAsk) {
			r.accesses[0] = stillAccess{p: stillAccessDoc(t), at: stillT0.Add(time.Second)}
		}, want: SourceAnswer{Verdict: SourceRevoked, Kind: RevokedWriter, Name: "writers"}},
		{name: "writer's role no longer writes", change: func(r *stillReads, _ *SourceAsk) {
			b := writersBinding()
			b.Role = "reader"
			r.accesses[0] = stillAccess{p: stillAccessDoc(t, b), at: stillT0.Add(time.Second)}
		}, want: SourceAnswer{Verdict: SourceRevoked, Kind: RevokedWriter, Name: "writers"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads, digest := allowingReads(t)
			ask := stillAsk(digest, SourcePurposeMint)
			if tc.change != nil {
				tc.change(reads, &ask)
			}
			if tc.want.Verdict == SourceRevoked {
				// A revocation stands only on reads sent after the request.
				reads.policies[0].at, reads.accesses[0].at = stillT0.Add(time.Second), stillT0.Add(time.Second)
			}
			got, err := NewSourceChecker(reads).SourceStillAllowed(ctx, ask)
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if got.Verdict != tc.want.Verdict || got.Unread != tc.want.Unread || got.Kind != tc.want.Kind || got.Name != tc.want.Name {
				t.Fatalf("answer = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// A spec that declares nothing is allowed on the spec alone when it names no
// save, and when its save wrote no record. A record its save wrote is judged
// whatever the spec's own fields say: an identity or a credential the spec
// cannot yet carry is still withdrawn when its audience or writer is. A
// verified spec is kept.
func TestSourceStillAllowed_ASpecThatDeclaresNothing(t *testing.T) {
	raw, digest := declaringSpec(t, false)
	reads := &stillReads{spec: raw, record: artifacts.RecordRead[artifacts.SourceAdmission]{Answer: artifacts.RecordNone}}
	c := NewSourceChecker(reads)
	ask := stillAsk(digest, SourcePurposeConfirm)
	for _, save := range []string{"", "sv-01"} {
		ask.Save = save
		got, err := c.SourceStillAllowed(context.Background(), ask)
		if err != nil || got.Verdict != SourceAllowed {
			t.Fatalf("save %q: answer = %+v, %v", save, got, err)
		}
	}
	if len(reads.afters) != 0 || reads.specReads != 1 {
		t.Fatalf("reads: spec %d, policy %d; want the spec once and no policy", reads.specReads, len(reads.afters))
	}

	reads, _ = allowingReads(t)
	reads.spec = raw
	rec := stillRecord(digest)
	rec.Table = rec.Table[:1]
	reads.record.Value = rec
	reads.policies[0].p.Audiences, reads.policies[0].at = nil, stillT0.Add(time.Second)
	reads.accesses[0].at = stillT0.Add(time.Second)
	got, err := NewSourceChecker(reads).SourceStillAllowed(context.Background(), stillAsk(digest, SourcePurposeMint))
	if err != nil || got.Verdict != SourceRevoked || got.Kind != RevokedAudience {
		t.Fatalf("a record of an identity the spec does not show = %+v, %v; want its audience revoked", got, err)
	}
}

// For a mint and a confirmation, a revocation seen in a copy read before the
// request arrived is confirmed by a read sent after it: a fresh read that
// still lists the fact is allowed. For a hold-down nothing kept is used:
// every read is one sent after its attempt began.
func TestSourceStillAllowed_HowOldAReadMayBe(t *testing.T) {
	ctx := context.Background()
	reads, digest := allowingReads(t)
	stale := stillPolicyAllowing()
	stale.Audiences = nil
	reads.policies = []stillPolicy{{p: stale, at: stillT0.Add(-5 * time.Second)}, {p: stillPolicyAllowing(), at: stillT0.Add(time.Second)}}
	reads.accesses = []stillAccess{reads.accesses[0], {p: stillAccessDoc(t, writersBinding()), at: stillT0.Add(time.Second)}}
	got, err := NewSourceChecker(reads).SourceStillAllowed(ctx, stillAsk(digest, SourcePurposeMint))
	if err != nil || got.Verdict != SourceAllowed {
		t.Fatalf("a revocation seen only in an older copy = %+v, %v; want allowed on the fresh read", got, err)
	}
	if len(reads.afters) != 2 || !reads.afters[0].IsZero() || !reads.afters[1].Equal(stillT0) {
		t.Fatalf("policy reads after %v; want a copy, then a read after the request", reads.afters)
	}

	reads, digest = allowingReads(t)
	reads.policies = []stillPolicy{{p: stillPolicyAllowing(), at: stillT0.Add(-5 * time.Second)}, {p: stillPolicyAllowing(), at: stillT0.Add(time.Second)}}
	reads.accesses = []stillAccess{reads.accesses[0], {p: stillAccessDoc(t, writersBinding()), at: stillT0.Add(time.Second)}}
	got, err = NewSourceChecker(reads).SourceStillAllowed(ctx, stillAsk(digest, SourcePurposeHoldDown))
	if err != nil || got.Verdict != SourceAllowed {
		t.Fatalf("hold-down = %+v, %v", got, err)
	}
	if len(reads.afters) != 1 || !reads.afters[0].Equal(stillT0) {
		t.Fatalf("hold-down's policy reads after %v; want one, sent after its attempt began", reads.afters)
	}

	reads, digest = allowingReads(t)
	got, err = NewSourceChecker(reads).SourceStillAllowed(ctx, stillAsk(digest, SourcePurposeHoldDown))
	if err != nil || got.Verdict != SourceUnavailable || got.Unread != UnreadPolicy {
		t.Fatalf("hold-down answered by a read older than its attempt = %+v, %v; want unavailable", got, err)
	}
}

// Its caller's faults are errors, which every caller reads as unavailable.
func TestSourceStillAllowed_CallerFaults(t *testing.T) {
	reads, digest := allowingReads(t)
	if _, err := NewSourceChecker(reads).SourceStillAllowed(context.Background(), stillAsk(digest, "rotate")); err == nil {
		t.Fatal("an unknown purpose answered")
	}
	if _, err := NewSourceChecker(nil).SourceStillAllowed(context.Background(), stillAsk(digest, SourcePurposeMint)); err == nil {
		t.Fatal("a checker with no reads answered")
	}
	for _, purpose := range []SourcePurpose{SourcePurposeMint, SourcePurposeConfirm, SourcePurposeHoldDown} {
		ask := stillAsk(digest, purpose)
		ask.Since = time.Time{}
		if _, err := NewSourceChecker(reads).SourceStillAllowed(context.Background(), ask); err == nil {
			t.Errorf("%s with no time answered", purpose)
		}
	}
}
