package api

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// fallbackFixture is a deployment whose stored access document an earlier
// release wrote: hyphenated role names that authz.Compile refuses now.
type fallbackFixture struct {
	cas     *artifacts.MemoryCAS
	store   *artifacts.AccessStore
	cfg     []authz.Binding
	log     *bytes.Buffer
	mu      sync.Mutex
	now     time.Time
	counted []string // "reason|document"
}

func newFallbackFixture(t *testing.T) *fallbackFixture {
	t.Helper()
	cfg, err := authz.CompileConfiguration(authz.Configuration{
		Admins: []string{"user:corp:alice"},
		Orkers: []authz.OrkerEntry{
			{Subject: "user:corp:mallory", Pool: "main"},
			{Subject: "user:corp:orker1", Pool: "main"},
			{Subject: "user:corp:orker2", Pool: "main"},
		}})
	if err != nil {
		t.Fatal(err)
	}
	cas := artifacts.NewMemoryCAS()
	return &fallbackFixture{cas: cas, store: artifacts.NewAccessStoreOn(cas), cfg: cfg, log: &bytes.Buffer{},
		now: time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)}
}

func (f *fallbackFixture) clock() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fallbackFixture) advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

// preE158Doc has a role name and a binding scope the snake_case rule
// refuses, and disables a principal and an Orker credential.
func preE158Doc() *orkstackv1.AccessDocument {
	return &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion, Revision: 2,
		Bindings: []*orkstackv1.Binding{{Name: "pay-team", Role: "namespace-admin", Scope: "namespace:pay-ments",
			Subjects: []string{"user:corp:dev"}}},
		Disabled: []string{"user:corp:mallory", "orker:o1"}}
}

func (f *fallbackFixture) putHead(t *testing.T, doc *orkstackv1.AccessDocument) {
	t.Helper()
	body, err := artifacts.EncodeAccessObject(doc, artifacts.AccessRevisionMeta{Revision: doc.GetRevision(), WrittenAt: f.clock()})
	if err != nil {
		t.Fatal(err)
	}
	f.cas.PutRaw(artifacts.AccessDocumentKey, body)
}

func (f *fallbackFixture) control() *AccessControl {
	cache := NewPolicyCache(f.store, PolicyCacheOptions{Configured: f.cfg, Now: f.clock,
		Logger: slog.New(slog.NewTextHandler(f.log, nil)),
		OnUncompilable: func(reason, document string) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.counted = append(f.counted, reason+"|"+document)
		}})
	return &AccessControl{Policies: cache, Configured: f.cfg, Now: f.clock}
}

func orkerSubject(id, orker string) *authz.Subject {
	return &authz.Subject{ID: id, Kind: "user", Issuer: "corp", OrkerID: orker}
}

func mayUseKey(p *authz.Policy, sub *authz.Subject) bool {
	_, err := authz.Authorize(authz.Request{Action: authz.Action(authz.PermPayloadKeyUse), Subject: sub,
		Resource: authz.Resource{Pool: "main"}, Policy: p})
	return err == nil
}

func mayAdminister(p *authz.Policy, sub *authz.Subject) bool {
	_, err := authz.Authorize(authz.Request{Action: authz.Action(authz.PermAccessWrite), Subject: sub, Policy: p})
	return err == nil
}

// A stored document that does not compile still disables the principals it
// names, on an engine that never read a good copy.
func TestAccessFallback_FreshEngineHonorsTheUncompilableDocumentsDisabledList(t *testing.T) {
	f := newFallbackFixture(t)
	f.putHead(t, preE158Doc())
	a := f.control()
	a.Policies.Refresh(context.Background())

	p, unavailable := a.policy(context.Background())
	if !unavailable {
		t.Fatal("a document that does not compile left the policy available")
	}
	if mayUseKey(p, orkerSubject("user:corp:mallory", "")) {
		t.Error("a principal the stored document disabled regained its configured grants")
	}
	if mayUseKey(p, orkerSubject("user:corp:orker1", "o1")) {
		t.Error("an Orker credential the stored document disabled (orker:o1) regained its configured grants")
	}
	if !mayUseKey(p, orkerSubject("user:corp:orker2", "o2")) {
		t.Error("an Orker the document did not disable lost its configured grant")
	}
	if !mayAdminister(p, orkerSubject("user:corp:alice", "")) {
		t.Error("a configured admin was refused")
	}
}

// The last good copy is replaced by what the new head disables, within the
// stale limit and past it.
func TestAccessFallback_LastGoodCopyHonorsTheUncompilableHeadsDisabledList(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	good := &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion}
	if _, err := f.store.Write(ctx, good, nil, artifacts.AccessWrite{At: f.clock()}); err != nil {
		t.Fatal(err)
	}
	a := f.control()
	a.Policies.Refresh(ctx)
	if a.Policies.Last() == nil {
		t.Fatal("fixture: no good copy was read")
	}
	f.putHead(t, preE158Doc())
	f.advance(time.Minute)
	a.Policies.Refresh(ctx)

	check := func(label string) {
		t.Helper()
		p, _ := a.policy(ctx)
		if mayUseKey(p, orkerSubject("user:corp:mallory", "")) || mayUseKey(p, orkerSubject("user:corp:orker1", "o1")) {
			t.Errorf("%s: a principal or credential the stored document disabled is allowed", label)
		}
		if !mayUseKey(p, orkerSubject("user:corp:orker2", "o2")) || !mayAdminister(p, orkerSubject("user:corp:alice", "")) {
			t.Errorf("%s: a principal the document did not disable lost its configured grant", label)
		}
	}
	check("within the stale limit")

	f.cas.SetFailure(errors.New("store down"))
	f.advance(DefaultPolicyRefresh + DefaultPolicyStaleLimit + time.Second)
	a.Policies.Refresh(ctx)
	if _, unavailable := a.policy(ctx); !unavailable {
		t.Fatal("fixture: the copy is not past its stale limit")
	}
	check("past the stale limit")
}

// A head that does not decode names nobody: everyone but a configured admin
// is refused, on a fresh engine and on the last good copy.
func TestAccessFallback_UnreadableHeadFailsClosedExceptConfiguredAdmins(t *testing.T) {
	for _, withLast := range []bool{false, true} {
		f := newFallbackFixture(t)
		ctx := context.Background()
		a := f.control()
		if withLast {
			if _, err := f.store.Write(ctx, &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion}, nil,
				artifacts.AccessWrite{At: f.clock()}); err != nil {
				t.Fatal(err)
			}
			a.Policies.Refresh(ctx)
			f.advance(time.Minute)
		}
		f.cas.PutRaw(artifacts.AccessDocumentKey, []byte("{not json"))
		a.Policies.Refresh(ctx)
		p, _ := a.policy(ctx)
		for _, sub := range []*authz.Subject{
			orkerSubject("user:corp:mallory", ""), orkerSubject("user:corp:orker1", "o1"), orkerSubject("user:corp:orker2", "o2")} {
			if mayUseKey(p, sub) {
				t.Errorf("withLast=%v: %s was allowed under a document that does not decode", withLast, sub.ID)
			}
		}
		if !mayAdminister(p, orkerSubject("user:corp:alice", "")) {
			t.Errorf("withLast=%v: a configured admin was refused", withLast)
		}
	}
}

// The log line and the counter name the document.
func TestAccessFallback_LogAndMetricNameTheDocument(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		put          func(*testing.T, *fallbackFixture)
	}{
		{"does not compile", "does_not_compile", func(t *testing.T, f *fallbackFixture) { f.putHead(t, preE158Doc()) }},
		{"does not decode", "unreadable", func(_ *testing.T, f *fallbackFixture) {
			f.cas.PutRaw(artifacts.AccessDocumentKey, []byte("{not json"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFallbackFixture(t)
			tc.put(t, f)
			a := f.control()
			a.Policies.Refresh(context.Background())
			doc := f.store.Location()
			want := tc.reason + "|" + doc
			if len(f.counted) != 1 || f.counted[0] != want {
				t.Errorf("counted %v; want [%s]", f.counted, want)
			}
			out := f.log.String()
			if !strings.Contains(out, "level=ERROR") || !strings.Contains(out, doc) || !strings.Contains(out, tc.reason) {
				t.Errorf("the log does not name the document and the reason:\n%s", out)
			}
		})
	}
}

// Once the document compiles again the restrictions are gone.
func TestAccessFallback_RecoversWhenTheDocumentCompiles(t *testing.T) {
	f := newFallbackFixture(t)
	ctx := context.Background()
	f.putHead(t, preE158Doc())
	a := f.control()
	a.Policies.Refresh(ctx)
	fixed := &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion, Revision: 3}
	f.putHead(t, fixed)
	a.Policies.Refresh(ctx)
	p, unavailable := a.policy(ctx)
	if unavailable || !mayUseKey(p, orkerSubject("user:corp:mallory", "")) {
		t.Fatalf("after a compiling document: unavailable=%v, mallory allowed=%v; want available and allowed",
			unavailable, mayUseKey(p, orkerSubject("user:corp:mallory", "")))
	}
}
