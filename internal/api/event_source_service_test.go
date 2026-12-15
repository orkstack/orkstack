package api_test

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/consent"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

const sourceDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"

// sourceResolver answers Inspect from a table of labels by reference and
// counts each reference it was asked, so a test sees when a reference is
// resolved again.
type sourceResolver struct {
	mu     sync.Mutex
	labels map[string]map[string]string
	asked  map[string]int
}

func newSourceResolver(t *testing.T) *sourceResolver {
	t.Helper()
	iface, err := protojson.Marshal(&orkstackv1.ServiceInterface{SchemaVersion: 1, Profile: eventsources.ProfileEventSource,
		With:        map[string]*orkstackv1.FieldSchema{"stream": {Type: "string", Required: true}},
		EventSource: &orkstackv1.EventSourceDeclaration{MaxConcurrency: 4}})
	must.OKf(t, err, "pack")
	good := map[string]string{eventsources.ContractLabel: "1", eventsources.ProfileLabel: "event-source/1", eventsources.InterfaceLabel: string(iface)}
	return &sourceResolver{asked: map[string]int{}, labels: map[string]map[string]string{
		"ghcr.io/acme/source:1":                    good,
		"ghcr.io/acme/source@" + sourceDigest:      good,
		"ghcr.io/acme/activity:1":                  {},
		eventsources.BuiltinSourceImages()["nats"]: good,
		eventsources.BuiltinSourceImages()["sqs"]:  good,
		"localhost:5001/orkstack/source-nats:dev":  good,
	}}
}

func (r *sourceResolver) ResolveOrkflow(context.Context, dsl.Catalog, *orkstackv1.Orkflow) (dsl.Resolutions, error) {
	return dsl.Resolutions{}, nil
}

func (r *sourceResolver) Inspect(_ context.Context, uses, reference string) (*dsl.Resolution, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.asked[reference]++
	labels, ok := r.labels[reference]
	if !ok {
		return nil, &dsl.ResolveError{Reference: reference, Code: dsl.ReasonImageResolveUnsupported, Detail: "no such image"}
	}
	repo := reference
	if i := strings.IndexAny(reference, "@"); i >= 0 {
		repo = reference[:i]
	} else if i := strings.LastIndex(reference, ":"); i >= 0 {
		repo = reference[:i]
	}
	return &dsl.Resolution{Image: &orkstackv1.ImageRef{Reference: uses, Pinned: repo + "@" + sourceDigest}, ServiceLabels: labels}, nil
}

func (r *sourceResolver) count(reference string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.asked[reference]
}

type sourceFixture struct {
	*fixture
	resolver *sourceResolver
	orkflows *engine.MemoryOrkflowStore
	client   orkstackv1connect.EventSourceServiceClient
	// storeDir is the local event source store's root.
	storeDir string
	told     *startedSources
}

// startedSources is the workflows a write starts, as the API sees them.
type startedSources struct {
	api.SourceWorkflows
	started []*orkstackv1.EventSource
	outcome engine.SourceStart
	err     error
}

func (s *startedSources) Start(_ context.Context, src *orkstackv1.EventSource) (engine.SourceStart, error) {
	s.started = append(s.started, src)
	return cmp.Or(s.outcome, engine.SourceStarted), s.err
}

func newSourceFixture(t *testing.T, edit func(*api.Config)) *sourceFixture {
	t.Helper()
	resolver := newSourceResolver(t)
	orkflows := engine.NewMemoryOrkflowStore()
	put := func(ns, name string, inputs map[string]any, tasks ...*orkstackv1.Task) {
		data, err := structpb.NewStruct(inputs)
		must.OKf(t, err, "inputs")
		if len(tasks) == 0 {
			tasks = []*orkstackv1.Task{{Id: "process", Uses: "ghcr.io/acme/process:1"}}
		}
		_, _, err = orkflows.Put(context.Background(), &orkstackv1.Orkflow{Namespace: ns, Name: name, Version: "1.0.0", Inputs: data, Tasks: tasks}, artifacts.HeadExpectation{})
		must.OKf(t, err, "put orkflow")
	}
	orderInputs := map[string]any{
		"order_id": map[string]any{"type": "string", "required": true},
		"region":   map[string]any{"type": "string", "default": "eu"},
	}
	put("default", "handle_order", orderInputs)
	put("payments", "handle_order", orderInputs)
	put("team_a.prod", "handle_order", orderInputs)
	put("default", "callback", map[string]any{}, &orkstackv1.Task{Id: "wait", Await: &orkstackv1.AwaitSpec{Callback: true}})
	put("default", "granted", map[string]any{}, &orkstackv1.Task{Id: "read", Uses: "ghcr.io/acme/read:1",
		Secrets: []*orkstackv1.SecretRef{{Name: "db", Source: "vault:secret/data/db", Grant: "reader"}}})
	put("default", "holds", map[string]any{}, &orkstackv1.Task{Id: "push", Uses: "ghcr.io/acme/push:1",
		Identities: []*orkstackv1.IdentityRef{{Name: "reg", Audience: "registry"}}})
	put("default", "composes", map[string]any{}, &orkstackv1.Task{Id: "child", Uses: "orkflow:holds@1.0.0",
		Orkflow: &orkstackv1.OrkflowRef{Name: "holds", Version: "1.0.0"}})
	storeDir := t.TempDir()
	store, err := artifacts.NewLocalEventSourceStore(storeDir)
	must.OKf(t, err, "store")
	records, err := artifacts.NewLocalEventSourceInstanceStore(storeDir)
	must.OKf(t, err, "records")
	told := &startedSources{}
	settings := eventsources.DefaultSettings()
	settings.Enabled, settings.AllowAsserted = true, true
	f := newFixtureWith(t, func(cfg *api.Config) {
		cfg.Orkflows = orkflows
		cfg.Resolver = resolver
		cfg.EventSources = store
		cfg.EventSourceSettings = settings
		cfg.SourceWorkflows, cfg.SourceRecords = told, records
		cfg.System = api.SystemInfo{DeploymentName: "ork", BuildID: "b1"}
		cfg.Namespaces = newFakeRegistry(&orkstackv1.Namespace{Name: "payments"}, &orkstackv1.Namespace{Name: "team_a.prod"})
		if edit != nil {
			edit(cfg)
		}
	})
	return &sourceFixture{fixture: f, resolver: resolver, orkflows: orkflows, storeDir: storeDir, told: told,
		client: orkstackv1connect.NewEventSourceServiceClient(f.client, f.baseURL)}
}

func orderSource(ns string) *orkstackv1.EventSource {
	with, _ := structpb.NewStruct(map[string]any{"stream": "ORDERS"})
	return &orkstackv1.EventSource{
		Namespace: ns, Name: "orders", OrkflowName: "handle_order", Uses: "ghcr.io/acme/source:1",
		With: with, Format: orkstackv1.MessageFormat_MESSAGE_FORMAT_JSON,
		Map: map[string]*orkstackv1.MapRule{"order_id": {Pointer: "/id"}},
	}
}

func (f *sourceFixture) create(t *testing.T, src *orkstackv1.EventSource) *orkstackv1.EventSource {
	t.Helper()
	resp, err := f.client.CreateEventSource(context.Background(), connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: src}))
	must.OKf(t, err, "CreateEventSource")
	return resp.Msg.GetEventSource()
}

func wantRefusal(t *testing.T, err error, code connect.Code, reason string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want %s %s, got success", code, reason)
	}
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Code() != code || !strings.Contains(ce.Message(), reason) {
		t.Fatalf("got %v, want %s with %s", err, code, reason)
	}
}

func TestEventSourceService_CreateStoresTheDocument(t *testing.T) {
	f := newSourceFixture(t, nil)
	got := f.create(t, orderSource(""))
	if !eventsources.ValidID(got.GetId()) || got.GetNamespace() != "default" {
		t.Fatalf("created %v", got)
	}
	if got.GetServiceRevision() != 1 || got.GetJudgingRevision() != 1 {
		t.Errorf("counters %d %d, want 1 and 1", got.GetServiceRevision(), got.GetJudgingRevision())
	}
	if got.GetImage() != "ghcr.io/acme/source@"+sourceDigest || got.GetUses() != "ghcr.io/acme/source:1" {
		t.Errorf("image %q uses %q: the reference is stored as written and resolved to its digest", got.GetImage(), got.GetUses())
	}
	if got.GetEtag() == "" || got.GetConsented().GetDigest() == "" || got.GetAsksFor().GetDigest() == "" {
		t.Errorf("etag, consent and asks_for are output: %v", got)
	}
	_, err := f.client.CreateEventSource(context.Background(), connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: orderSource("")}))
	wantRefusal(t, err, connect.CodeAlreadyExists, "orders")
	if specs, err := os.ReadDir(filepath.Join(f.storeDir, "metadata", "event-source-specs")); err != nil || len(specs) != 1 {
		t.Errorf("a create under a taken name left specs: %v, %v", specs, err)
	}

	read, err := f.client.GetEventSource(context.Background(), connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Get")
	if st := read.Msg.GetStatus(); st.GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DISABLED ||
		st.GetReason() != eventsources.ReasonRequireAuthentication {
		t.Errorf("status %v: a source written under the opt-in reads DISABLED until authentication is enforced", st)
	}
}

// TestEventSourceService_StoresATypedServiceSpec: a save stores the source's
// service spec under its id and digest, and the bytes read back as a
// ServiceSpec of this release's format, named by their own SHA-256.
func TestEventSourceService_StoresATypedServiceSpec(t *testing.T) {
	f := newSourceFixture(t, nil)
	got := f.create(t, orderSource(""))
	paths, err := filepath.Glob(filepath.Join(f.storeDir, "metadata", "event-source-specs", got.GetId(), "*.json"))
	must.OKf(t, err, "glob")
	if len(paths) != 1 {
		t.Fatalf("specs %v: want one", paths)
	}
	body, err := os.ReadFile(paths[0])
	must.OKf(t, err, "read")
	spec, err := eventsources.ReadServiceSpec(body)
	must.OKf(t, err, "the stored spec reads")
	sum := sha256.Sum256(body)
	if got.GetServiceDigest() != hex.EncodeToString(sum[:]) {
		t.Errorf("the document names the spec %q", got.GetServiceDigest())
	}
	if filepath.Base(paths[0]) != hex.EncodeToString(sum[:])+".json" || spec.Source.ID != got.GetId() || spec.Image != got.GetImage() ||
		spec.Limits.HoldSeconds != eventsources.HoldSeconds(0) {
		t.Fatalf("spec %s at %s", body, paths[0])
	}
}

func TestEventSourceService_Guards(t *testing.T) {
	for _, tt := range []struct {
		name   string
		edit   func(*api.Config)
		reason string
	}{
		{"not authenticated, no opt-in", func(c *api.Config) { c.EventSourceSettings.AllowAsserted = false }, eventsources.ReasonRequireAuthentication},
		{"off", func(c *api.Config) { c.EventSourceSettings.Enabled = false }, eventsources.ReasonDisabled},
		{"unversioned", func(c *api.Config) { c.System.BuildID = "" }, eventsources.ReasonRequireVersioning},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newSourceFixture(t, tt.edit)
			_, err := f.client.CreateEventSource(context.Background(), connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: orderSource("")}))
			wantRefusal(t, err, connect.CodeFailedPrecondition, tt.reason)
		})
	}
	t.Run("reads need authentication too", func(t *testing.T) {
		f := newSourceFixture(t, func(c *api.Config) { c.EventSourceSettings.AllowAsserted = false })
		_, err := f.client.ListEventSources(context.Background(), connect.NewRequest(&orkstackv1.ListEventSourcesRequest{}))
		wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonRequireAuthentication)
		_, err = f.client.EvaluateEventSourceMessage(context.Background(), connect.NewRequest(&orkstackv1.EvaluateEventSourceMessageRequest{
			Source: &orkstackv1.EvaluateEventSourceMessageRequest_Candidate{Candidate: orderSource("")}}))
		wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonRequireAuthentication)
	})
}

func TestEventSourceService_CreateRefusals(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*orkstackv1.EventSource)
		consent string
		code    connect.Code
		reason  string
	}{
		{"a bound broken", func(s *orkstackv1.EventSource) { s.Instances = 99 }, "", connect.CodeInvalidArgument, eventsources.ReasonInvalid},
		{"a hyphenated pool", func(s *orkstackv1.EventSource) { s.Pool = "build-x" }, "", connect.CodeInvalidArgument, "write it build_x"},
		{"a pool in the reserved suffix", func(s *orkstackv1.EventSource) { s.Pool = "x__internal_session_creation" }, "", connect.CodeInvalidArgument, "OrkStack reserves"},
		{"no such Orkflow", func(s *orkstackv1.EventSource) { s.OrkflowName = "nope" }, "", connect.CodeNotFound, "nope"},
		{"a mapping the Orkflow does not declare", func(s *orkstackv1.EventSource) { s.Map["other"] = &orkstackv1.MapRule{Pointer: "/x"} }, "", connect.CodeInvalidArgument, eventsources.ReasonMappingInvalid},
		{"an Orkflow a source cannot start", func(s *orkstackv1.EventSource) { s.OrkflowName = "callback"; s.Map = nil }, "", connect.CodeFailedPrecondition, eventsources.ReasonOrkflowUnsupported},
		{"an Orkflow that reads a secret through a grant, with no consent", func(s *orkstackv1.EventSource) { s.OrkflowName = "granted"; s.Map = nil }, "", connect.CodeFailedPrecondition, "IDENTITY_CONSENT_MISMATCH"},
		{"an Orkflow that composes one that holds an identity, with no consent", func(s *orkstackv1.EventSource) { s.OrkflowName = "composes"; s.Map = nil }, "", connect.CodeFailedPrecondition, "IDENTITY_CONSENT_MISMATCH"},
		{"an image that is no source", func(s *orkstackv1.EventSource) { s.Uses = "ghcr.io/acme/activity:1" }, "", connect.CodeFailedPrecondition, eventsources.ReasonServiceContractUnknown},
		{"with: against the interface", func(s *orkstackv1.EventSource) { s.With, _ = structpb.NewStruct(map[string]any{}) }, "", connect.CodeInvalidArgument, eventsources.ReasonConfigInvalid},
		{"delivery against the image's class", func(s *orkstackv1.EventSource) {
			s.Delivery = orkstackv1.DeliveryClass_DELIVERY_CLASS_AT_MOST_ONCE
		}, "", connect.CodeInvalidArgument, eventsources.ReasonDeliveryMismatch},
		{"memory below a message in hand", func(s *orkstackv1.EventSource) { s.Resources = &orkstackv1.ResourceRequest{Memory: "16Mi"} }, "", connect.CodeInvalidArgument, "resources.memory"},
		{"a consent nothing asks for", func(*orkstackv1.EventSource) {}, "c1:" + strings.Repeat("0", 64), connect.CodeFailedPrecondition, "IDENTITY_CONSENT_MISMATCH"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newSourceFixture(t, nil)
			src := orderSource("")
			tt.edit(src)
			_, err := f.client.CreateEventSource(context.Background(), connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: src, Consent: tt.consent}))
			wantRefusal(t, err, tt.code, tt.reason)
		})
	}
}

func TestEventSourceService_Quotas(t *testing.T) {
	f := newSourceFixture(t, func(c *api.Config) { c.EventSourceSettings.Limits.MaxPerNamespace = 1 })
	f.create(t, orderSource(""))
	second := orderSource("")
	second.Name = "orders_two"
	_, err := f.client.CreateEventSource(context.Background(), connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: second}))
	wantRefusal(t, err, connect.CodeResourceExhausted, eventsources.ReasonLimit)
}

func TestEventSourceService_UpdateBumpsExactlyItsCounter(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	asked := f.resolver.count("ghcr.io/acme/source:1")
	update := func(edit func(*orkstackv1.EventSource)) *orkstackv1.EventSource {
		t.Helper()
		edit(src)
		resp, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
		must.OKf(t, err, "Update")
		src = resp.Msg.GetEventSource()
		return src
	}
	got := update(func(s *orkstackv1.EventSource) { s.Rate = 5 })
	if got.GetServiceRevision() != 1 || got.GetJudgingRevision() != 2 {
		t.Fatalf("rate: %d %d, want 1 2", got.GetServiceRevision(), got.GetJudgingRevision())
	}
	digest := got.GetServiceDigest()
	// A bound that judges, and is in the spec, restarts nothing.
	got = update(func(s *orkstackv1.EventSource) { s.MaxBytes = 4096 })
	if got.GetServiceRevision() != 1 || got.GetJudgingRevision() != 3 || got.GetServiceDigest() != digest {
		t.Fatalf("max_bytes: %v", got)
	}
	// What is OrkStack's is never the request's.
	got = update(func(s *orkstackv1.EventSource) {
		s.Concurrency, s.ResumeSeq, s.TrialCode, s.InPlaceRevision, s.ServiceDigest, s.RestartRevision = 2, 9, "X", 9, "x", 9
	})
	if got.GetServiceRevision() != 2 || got.GetJudgingRevision() != 3 {
		t.Fatalf("concurrency: %d %d, want 2 3", got.GetServiceRevision(), got.GetJudgingRevision())
	}
	if got.GetServiceDigest() == digest || len(got.GetServiceDigest()) != 64 || got.GetResumeSeq() != 0 || got.GetTrialCode() != "" ||
		got.GetInPlaceRevision() != 0 || got.GetRestartRevision() != 0 {
		t.Fatalf("a write's output-only fields were kept: %v", got)
	}
	got = update(func(s *orkstackv1.EventSource) { s.Description = "d"; s.Instances = 2 })
	if got.GetServiceRevision() != 2 || got.GetJudgingRevision() != 3 {
		t.Fatalf("neither: %d %d, want 2 3", got.GetServiceRevision(), got.GetJudgingRevision())
	}
	if n := f.resolver.count("ghcr.io/acme/source:1"); n != asked {
		t.Fatalf("an update that left uses: as it was resolved the tag again (%d times, was %d)", n, asked)
	}
	stale := orderSource("")
	stale.Etag = "stale"
	_, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: stale}))
	wantRefusal(t, err, connect.CodeAborted, "changed since it was read")
}

func TestEventSourceService_BindingAndConsentAreExplicit(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	at := src.GetConsented().GetAt().AsTime()
	// A change of uses:, with: or a credential changes neither the binder
	// nor the consent; a change of what the source submits rebinds.
	src.With, _ = structpb.NewStruct(map[string]any{"stream": "OTHER"})
	resp, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
	must.OKf(t, err, "update with")
	if !resp.Msg.GetEventSource().GetConsented().GetAt().AsTime().Equal(at) {
		t.Fatal("a change of with: rebound the source")
	}
	src = resp.Msg.GetEventSource()
	src.Map["region"] = &orkstackv1.MapRule{Attribute: "Region"}
	resp, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
	must.OKf(t, err, "update map")
	if resp.Msg.GetEventSource().GetConsented().GetAt().AsTime().Equal(at) {
		t.Fatal("a change of map: did not rebind the source")
	}
}

func TestEventSourceService_UpdateNamespaceMismatch(t *testing.T) {
	f := newSourceFixture(t, nil)
	src := f.create(t, orderSource(""))
	src.OrkflowName = "callback"
	_, err := f.client.UpdateEventSource(context.Background(), connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
	wantRefusal(t, err, connect.CodeInvalidArgument, eventsources.ReasonNamespaceMismatch)
	if !strings.Contains(err.Error(), "callback") || strings.Contains(err.Error(), "handle_order") {
		t.Fatalf("the refusal names the Orkflow the request named and never the stored one, which the caller may not read: %v", err)
	}
}

func TestEventSourceService_OneNamespace(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	got := f.create(t, orderSource("payments"))
	if got.GetNamespace() != "payments" {
		t.Fatalf("created in %q, want the source's own namespace", got.GetNamespace())
	}
	if _, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("the default namespace holds no source: %v", err)
	}
	for _, bad := range []string{"Default", "a ", "payments/x"} {
		_, err := f.client.CreateEventSource(ctx, connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: orderSource(bad)}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("namespace %q: %v, want refused, never folded", bad, err)
		}
	}
}

func TestEventSourceService_PauseResume(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	f.create(t, orderSource(""))
	_, err := f.client.PauseEventSource(ctx, connect.NewRequest(&orkstackv1.PauseEventSourceRequest{Name: "orders"}))
	wantRefusal(t, err, connect.CodeInvalidArgument, "reason")
	paused, err := f.client.PauseEventSource(ctx, connect.NewRequest(&orkstackv1.PauseEventSourceRequest{Name: "orders", Reason: "broker maintenance"}))
	must.OKf(t, err, "Pause")
	if !paused.Msg.GetEventSource().GetPaused() || paused.Msg.GetEventSource().GetPause().GetReason() != "broker maintenance" {
		t.Fatalf("paused %v", paused.Msg.GetEventSource())
	}
	before := paused.Msg.GetEventSource()
	resumed, err := f.client.ResumeEventSource(ctx, connect.NewRequest(&orkstackv1.ResumeEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Resume")
	after := resumed.Msg.GetEventSource()
	if after.GetPaused() || resumed.Msg.GetNotice() != "" || after.GetResumeSeq() != 1 || after.GetTrialCode() != "" {
		t.Fatalf("resumed %v notice %q", after, resumed.Msg.GetNotice())
	}
	if after.GetBoundBy() != before.GetBoundBy() || !after.GetConsented().GetAt().AsTime().Equal(before.GetConsented().GetAt().AsTime()) {
		t.Fatal("a resume neither rebinds nor consents")
	}
	again, err := f.client.ResumeEventSource(ctx, connect.NewRequest(&orkstackv1.ResumeEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Resume again")
	if again.Msg.GetNotice() != "source was not paused; nothing changed" || again.Msg.GetEventSource().GetResumeSeq() != 1 {
		t.Fatalf("notice %q, %v", again.Msg.GetNotice(), again.Msg.GetEventSource())
	}

	// A resume of one OrkStack paused is on trial for what it was paused for.
	store, err := artifacts.NewLocalEventSourceStore(f.storeDir)
	must.OKf(t, err, "open the store")
	src, err := store.Get(ctx, "default", "orders")
	must.OKf(t, err, "read")
	src.Pause = &orkstackv1.EventSourcePause{Cause: orkstackv1.PauseCause_PAUSE_CAUSE_ENGINE, Code: eventsources.PauseInstanceFailed, Reason: "x"}
	_, err = store.Replace(ctx, src, src.GetEtag())
	must.OKf(t, err, "pause it")
	resumed, err = f.client.ResumeEventSource(ctx, connect.NewRequest(&orkstackv1.ResumeEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Resume a breaker's")
	if after := resumed.Msg.GetEventSource(); after.GetResumeSeq() != 2 || after.GetTrialCode() != eventsources.PauseInstanceFailed {
		t.Fatalf("resumed %v", after)
	}
}

func TestEventSourceService_DeleteByID(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	_, err := f.client.DeleteEventSource(ctx, connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: "evs-ffffffffffffffff"}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonIDMismatch)
	if !strings.Contains(err.Error(), src.GetId()) {
		t.Fatalf("the mismatch names the id the name holds: %v", err)
	}
	_, err = f.client.DeleteEventSource(ctx, connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: src.GetId()}))
	must.OKf(t, err, "Delete")
}

// remove is what the engines' pass does once the source's workflow has purged
// and ended.
func (f *sourceFixture) remove(t *testing.T, ns, name string) {
	t.Helper()
	store, err := artifacts.NewLocalEventSourceStore(f.storeDir)
	must.OKf(t, err, "open the store")
	src, err := store.Get(context.Background(), ns, name)
	must.OKf(t, err, "read the marked source")
	must.OKf(t, store.Remove(context.Background(), ns, name, src.GetEtag()), "remove it")
}

// TestEventSourceService_DeleteMarks: a delete marks the document, leaves the
// tombstone and tells the source's workflow; the document stays, with its
// name, and takes no write but a delete, which writes no second mark.
func TestEventSourceService_DeleteMarks(t *testing.T) {
	f := newSourceFixture(t, func(c *api.Config) { c.EventSourceSettings.Limits.MaxPerNamespace = 1 })
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	del := func(name, id string) error {
		_, err := f.client.DeleteEventSource(ctx, connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: name, Id: id}))
		return err
	}
	get := func() *orkstackv1.GetEventSourceResponse {
		t.Helper()
		read, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"}))
		must.OKf(t, err, "Get")
		return read.Msg
	}
	f.told.started = nil
	must.OKf(t, del("orders", src.GetId()), "Delete")
	marked := get()
	if marked.GetEventSource().GetDeletingSince() == nil || marked.GetStatus().GetState() != orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DELETING ||
		marked.GetStatus().GetReason() != eventsources.ReasonDeleting {
		t.Fatalf("%v", marked)
	}
	if len(f.told.started) != 1 || f.told.started[0].GetId() != src.GetId() || f.told.started[0].GetDeletingSince() == nil {
		t.Fatalf("told %v", f.told.started)
	}
	records, err := artifacts.NewLocalEventSourceInstanceStore(f.storeDir)
	must.OKf(t, err, "records")
	if ns, name, found, err := records.TombstoneOf(ctx, src.GetId()); !found || err != nil || ns != "default" || name != "orders" {
		t.Fatalf("its tombstone: %q %q %v %v", ns, name, found, err)
	}

	// Every write but a delete is refused; a delete again is the same delete.
	src.Etag, src.Rate = marked.GetEventSource().GetEtag(), 3
	_, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonDeleting)
	_, err = f.client.PauseEventSource(ctx, connect.NewRequest(&orkstackv1.PauseEventSourceRequest{Name: "orders", Reason: "x"}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonDeleting)
	_, err = f.client.ResumeEventSource(ctx, connect.NewRequest(&orkstackv1.ResumeEventSourceRequest{Name: "orders"}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonDeleting)
	_, err = f.client.CreateEventSource(ctx, connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: orderSource("")}))
	wantRefusal(t, err, connect.CodeAlreadyExists, "orders")
	must.OKf(t, del("orders", src.GetId()), "Delete again")
	must.OKf(t, del("orders", ""), "Delete whatever the name holds")
	if again := get(); again.GetEventSource().GetEtag() != marked.GetEventSource().GetEtag() || len(f.told.started) != 3 {
		t.Fatalf("a second delete wrote the document, or told nobody: %v, told %d", again, len(f.told.started))
	}

	// It counts toward no quota of its namespace.
	other := orderSource("")
	other.Name = "others"
	f.create(t, other)

	// Once it is gone, the id's tombstone answers for it, under its own name
	// alone.
	f.remove(t, "default", "orders")
	must.OKf(t, del("orders", src.GetId()), "Delete of one that is gone")
	wantRefusal(t, del("orders", "evs-ffffffffffffffff"), connect.CodeNotFound, "orders")
	wantRefusal(t, del("elsewhere", src.GetId()), connect.CodeNotFound, "elsewhere")
	wantRefusal(t, del("orders", ""), connect.CodeNotFound, "orders")
	// Its name given away: the same, and the other is not touched.
	must.OKf(t, del("others", ""), "make room")
	second := f.create(t, orderSource(""))
	must.OKf(t, del("orders", src.GetId()), "Delete of the first, by its id")
	if got := get().GetEventSource(); got.GetId() != second.GetId() || got.GetDeletingSince() != nil {
		t.Fatalf("a delete of the first marked the second: %v", got)
	}
}

// A delete whose tombstone cannot be left tells the workflow all the same,
// which leaves it, and is answered as one to repeat.
func TestEventSourceService_DeleteWithoutATombstone(t *testing.T) {
	records := &awayRecords{away: 1}
	f := newSourceFixture(t, func(c *api.Config) {
		records.SourceRecords = c.SourceRecords
		c.SourceRecords = records
	})
	src := f.create(t, orderSource(""))
	f.told.started = nil
	del := func() error {
		_, err := f.client.DeleteEventSource(context.Background(), connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: src.GetId()}))
		return err
	}
	must.OKf(t, del(), "a write that fails once")
	if len(f.told.started) != 1 || records.away != 0 {
		t.Fatalf("told %v", f.told.started)
	}
	records.away = 2
	wantRefusal(t, del(), connect.CodeUnavailable, "delete it again")
	if len(f.told.started) != 2 {
		t.Fatalf("told %v", f.told.started)
	}
	must.OKf(t, del(), "Delete again")
}

// awayRecords fails its first writes, as a store that is away for a moment.
type awayRecords struct {
	api.SourceRecords
	away int
}

func (r *awayRecords) Tombstone(ctx context.Context, id, ns, name string, at time.Time) error {
	if r.away > 0 {
		r.away--
		return errors.New("the store is away")
	}
	return r.SourceRecords.Tombstone(ctx, id, ns, name, at)
}

// A document that cannot be decoded is deleted by its id, and marks a source
// only where the id is its own.
func TestEventSourceService_DeleteUnreadable(t *testing.T) {
	const id = "evs-0123456789abcdef"
	for body, marks := range map[string]bool{
		`{"format":9,"eventSource":{"id":"` + id + `","namespace":"default","name":"orders"}}`: true,
		`{"format":9,"eventSource":{"id":"` + id + `","namespace":"default","name":"others"}}`: false,
		`garbage`: false,
	} {
		f := newSourceFixture(t, nil)
		ctx := context.Background()
		path := filepath.Join(f.storeDir, artifacts.EventSourcePrefix, "default", "orders.json")
		must.OKf(t, os.MkdirAll(filepath.Dir(path), 0o755), "dir")
		must.OKf(t, os.WriteFile(path, []byte(body), 0o600), "write")
		del := func(id string) error {
			_, err := f.client.DeleteEventSource(ctx, connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: id}))
			return err
		}
		wantRefusal(t, del(""), connect.CodeFailedPrecondition, eventsources.ReasonDocumentUnreadable)
		if marks {
			wantRefusal(t, del("evs-ffffffffffffffff"), connect.CodeFailedPrecondition, eventsources.ReasonIDMismatch)
		}
		must.OKf(t, del(id), "Delete")
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s: still there: %v", body, err)
		}
		records, err := artifacts.NewLocalEventSourceInstanceStore(f.storeDir)
		must.OKf(t, err, "records")
		if gone, err := records.Tombstoned(ctx, id); gone != marks || err != nil || (len(f.told.started) == 1) != marks {
			t.Errorf("%s: tombstone %v, %v, told %v", body, gone, err, f.told.started)
		}
	}
}

// TestEventSourceService_EveryWriteMakesTheStart: what is written is told to
// the source's workflow, and a write is done whether it could be told or not.
func TestEventSourceService_EveryWriteMakesTheStart(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	told := func(want int) {
		t.Helper()
		if len(f.told.started) != want || f.told.started[want-1].GetId() != src.GetId() {
			t.Fatalf("told %d times, want %d", len(f.told.started), want)
		}
	}
	told(1)
	src.Rate = 5
	updated, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
	must.OKf(t, err, "Update")
	told(2)
	if f.told.started[1].GetRate() != 5 || len(updated.Msg.GetSaveWarnings()) != 0 {
		t.Fatalf("told %v, warned %v", f.told.started[1], updated.Msg.GetSaveWarnings())
	}
	_, err = f.client.ResumeEventSource(ctx, connect.NewRequest(&orkstackv1.ResumeEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Resume of one that is not paused")
	told(3)
	f.told.err = errors.New("the cluster is away")
	paused, err := f.client.PauseEventSource(ctx, connect.NewRequest(&orkstackv1.PauseEventSourceRequest{Name: "orders", Reason: "x"}))
	must.OKf(t, err, "Pause")
	told(4)
	if len(paused.Msg.GetWarnings()) != 1 || !strings.Contains(paused.Msg.GetWarnings()[0], "next pass") {
		t.Fatalf("warned %v", paused.Msg.GetWarnings())
	}
	f.told.err, f.told.outcome = nil, engine.SourceDeletedCopy
	resumed, err := f.client.ResumeEventSource(ctx, connect.NewRequest(&orkstackv1.ResumeEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Resume")
	told(5)
	if !strings.Contains(resumed.Msg.GetNotice(), eventsources.ReasonDeletedDocumentReappeared) {
		t.Fatalf("notice %q", resumed.Msg.GetNotice())
	}
	f.told.outcome = engine.SourceNewerCarry
	src = resumed.Msg.GetEventSource()
	src.Rate = 6
	updated, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
	must.OKf(t, err, "Update")
	if len(updated.Msg.GetSaveWarnings()) != 1 || !strings.Contains(updated.Msg.GetSaveWarnings()[0], "newer release") {
		t.Fatalf("warned %v", updated.Msg.GetSaveWarnings())
	}
}

func TestEvaluate_CandidateAndStored(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	candidate := orderSource("")
	candidate.Match = []*orkstackv1.MatchRule{{Pointer: "/status", Equals: structpb.NewStringValue("PAID")}}
	eval := func(src *orkstackv1.EventSource, name, body string) *orkstackv1.EvaluateEventSourceMessageResponse {
		t.Helper()
		req := &orkstackv1.EvaluateEventSourceMessageRequest{Body: []byte(body)}
		if src != nil {
			req.Source = &orkstackv1.EvaluateEventSourceMessageRequest_Candidate{Candidate: src}
		} else {
			req.Source = &orkstackv1.EvaluateEventSourceMessageRequest_Name{Name: name}
		}
		resp, err := f.client.EvaluateEventSourceMessage(ctx, connect.NewRequest(req))
		must.OKf(t, err, "Evaluate")
		return resp.Msg
	}
	got := eval(candidate, "", `{"id":"o-1","status":"PAID"}`)
	if got.GetOutcome() != orkstackv1.EvaluationOutcome_EVALUATION_OUTCOME_ACCEPTED || got.GetInput().GetData().GetFields()["order_id"].GetStringValue() != "o-1" {
		t.Fatalf("accepted: %v", got)
	}
	if got.GetOrkflowVersion() != "1.0.0" {
		t.Fatalf("version judged against: %q", got.GetOrkflowVersion())
	}
	if got := eval(candidate, "", `{"id":"o-1","status":"NEW"}`); got.GetOutcome() != orkstackv1.EvaluationOutcome_EVALUATION_OUTCOME_FILTERED {
		t.Fatalf("filtered: %v", got)
	}
	if got := eval(candidate, "", `{"status":"PAID"}`); got.GetReason() != eventsources.ReasonMessageFieldMissing {
		t.Fatalf("missing: %v", got)
	}
	f.create(t, orderSource(""))
	if got := eval(nil, "orders", `{"id":7}`); got.GetReason() != eventsources.ReasonMessageFieldType {
		t.Fatalf("stored: %v", got)
	}
	list, err := f.client.ListEventSources(ctx, connect.NewRequest(&orkstackv1.ListEventSourcesRequest{}))
	must.OKf(t, err, "List")
	if len(list.Msg.GetEventSources()) != 1 {
		t.Fatalf("an evaluation wrote a source: %d listed", len(list.Msg.GetEventSources()))
	}
}

func TestEvaluate_Bounds(t *testing.T) {
	f := newSourceFixture(t, func(c *api.Config) { c.EventSourceSettings.Limits.MaxMessageBytes = 8 })
	_, err := f.client.EvaluateEventSourceMessage(context.Background(), connect.NewRequest(&orkstackv1.EvaluateEventSourceMessageRequest{
		Source: &orkstackv1.EvaluateEventSourceMessageRequest_Candidate{Candidate: orderSource("")}, Body: []byte("123456789")}))
	wantRefusal(t, err, connect.CodeInvalidArgument, "max_message_bytes")
	_, err = f.client.EvaluateEventSourceMessage(context.Background(), connect.NewRequest(&orkstackv1.EvaluateEventSourceMessageRequest{}))
	wantRefusal(t, err, connect.CodeInvalidArgument, "candidate")
}

func TestEventSourceService_InspectSourceImage(t *testing.T) {
	f := newSourceFixture(t, nil)
	resp, err := f.client.InspectSourceImage(context.Background(), connect.NewRequest(&orkstackv1.InspectSourceImageRequest{Reference: "ghcr.io/acme/source:1"}))
	must.OKf(t, err, "Inspect")
	img := resp.Msg.GetImages()[0]
	if img.GetImage() != "ghcr.io/acme/source@"+sourceDigest || img.GetInterface().GetWith()["stream"] == nil || img.GetContractVersions()[0] != 1 {
		t.Fatalf("image %v", img)
	}
	listed, err := f.client.InspectSourceImage(context.Background(), connect.NewRequest(&orkstackv1.InspectSourceImageRequest{}))
	must.OKf(t, err, "list first-party")
	var names []string
	for _, img := range listed.Msg.GetImages() {
		names = append(names, img.GetReference())
		if !strings.HasPrefix(img.GetImage(), "ghcr.io/orkstack/source-") || img.GetContractVersions()[0] != 1 {
			t.Fatalf("first-party image %v", img)
		}
	}
	if !reflect.DeepEqual(names, eventsources.FirstPartyNames()) {
		t.Fatalf("an empty reference lists %v, want every first-party name %v", names, eventsources.FirstPartyNames())
	}
}

// TestEventSourceService_FirstPartyNameResolves: `uses: nats` reads the image
// the deployment's source catalog names, the built-in one by default, and the
// source keeps the name it was written with beside the digest it resolved to.
func TestEventSourceService_FirstPartyNameResolves(t *testing.T) {
	for _, tc := range []struct {
		name    string
		catalog dsl.Catalog
		want    string
	}{
		{"the built-in table", nil, "ghcr.io/orkstack/source-nats@"},
		{"a deployment's own registry", dsl.Catalog{"nats": "localhost:5001/orkstack/source-nats:dev"}, "localhost:5001/orkstack/source-nats@"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSourceFixture(t, func(c *api.Config) { c.SourceCatalog = tc.catalog })
			src := orderSource("")
			src.Uses = "nats"
			got := f.create(t, src)
			if got.GetUses() != "nats" || !strings.HasPrefix(got.GetImage(), tc.want) {
				t.Fatalf("uses %q stored image %q, want the name kept and an image under %s", got.GetUses(), got.GetImage(), tc.want)
			}
		})
	}
}

func TestDeleteNamespace_RefusedWhileItHoldsASource(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	src := f.create(t, orderSource("payments"))
	must.OKf(t, f.orkflows.Delete(ctx, "payments", "handle_order"), "delete the Orkflow")
	namespaces := orkstackv1connect.NewNamespaceServiceClient(f.fixture.client, f.baseURL)
	_, err := namespaces.DeleteNamespace(ctx, connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "payments"}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, "event source")
	_, err = f.client.DeleteEventSource(ctx, connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Namespace: "payments", Name: "orders", Id: src.GetId()}))
	must.OKf(t, err, "delete the source")
	// It holds its namespace until it is gone.
	_, err = namespaces.DeleteNamespace(ctx, connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "payments"}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, "event source")
	f.remove(t, "payments", "orders")
	_, err = namespaces.DeleteNamespace(ctx, connect.NewRequest(&orkstackv1.DeleteNamespaceRequest{Name: "payments"}))
	must.OKf(t, err, "delete the namespace once it holds no source")
}

func TestEventSourceService_PauseKeepsAPauseAndNamesAreValidated(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	f.create(t, orderSource(""))
	first, err := f.client.PauseEventSource(ctx, connect.NewRequest(&orkstackv1.PauseEventSourceRequest{Name: "orders", Reason: "first"}))
	must.OKf(t, err, "Pause")
	again, err := f.client.PauseEventSource(ctx, connect.NewRequest(&orkstackv1.PauseEventSourceRequest{Name: "orders", Reason: "second"}))
	must.OKf(t, err, "Pause again")
	if again.Msg.GetEventSource().GetPause().GetReason() != "first" || len(again.Msg.GetWarnings()) == 0 ||
		!again.Msg.GetEventSource().GetPause().GetSince().AsTime().Equal(first.Msg.GetEventSource().GetPause().GetSince().AsTime()) {
		t.Fatalf("a second pause replaced the first: %v", again.Msg)
	}
	for _, bad := range []string{"", "Bad_Name"} {
		_, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: bad}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("name %q: %v, want InvalidArgument", bad, err)
		}
		_, err = f.client.DeleteEventSource(ctx, connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: bad, Id: "evs-0123456789abcdef"}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("delete of %q: %v, want InvalidArgument", bad, err)
		}
	}
}

func TestEventSourceService_ImagePolicyBeforeAnyRegistryIsAsked(t *testing.T) {
	f := newSourceFixture(t, func(c *api.Config) {
		c.ImagePolicies = &memImagePolicies{policy: &orkstackv1.ImagePolicy{AllowedRegistries: []string{"registry.example/"}}}
	})
	ctx := context.Background()
	_, err := f.client.InspectSourceImage(ctx, connect.NewRequest(&orkstackv1.InspectSourceImageRequest{Reference: "ghcr.io/acme/source:1"}))
	wantRefusal(t, err, connect.CodeInvalidArgument, "IMAGE_NOT_PERMITTED")
	_, err = f.client.CreateEventSource(ctx, connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: orderSource("")}))
	wantRefusal(t, err, connect.CodeInvalidArgument, "IMAGE_NOT_PERMITTED")
	if n := f.resolver.count("ghcr.io/acme/source:1"); n != 0 {
		t.Fatalf("the engine asked a registry the namespace may not use %d times", n)
	}
	_, err = f.client.InspectSourceImage(ctx, connect.NewRequest(&orkstackv1.InspectSourceImageRequest{Namespace: "nope", Reference: "registry.example/s:1"}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("a namespace that does not exist: %v", err)
	}
}

// TestEventSourceService_ConsentToTheDigestShown: a consent given leaves
// the binder as it is, and a rebind keeps the consent; once the Orkflow a
// source follows asks for an identity, the source shows what it asks for
// and that its consent is stale, until the digest it shows is consented to.
func TestEventSourceService_ConsentToTheDigestShown(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	resp, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src, Consent: consent.Empty()}))
	must.OKf(t, err, "consent")
	after := resp.Msg.GetEventSource()
	if after.GetConsented().GetDigest() != consent.Empty() || after.GetBoundBy() != src.GetBoundBy() || after.GetBoundByVerified() != src.GetBoundByVerified() {
		t.Fatalf("after consenting: consented = %v bound_by = %q", after.GetConsented(), after.GetBoundBy())
	}
	at := after.GetConsented().GetAt().AsTime()
	resp, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: after, Rebind: true}))
	must.OKf(t, err, "rebind")
	if !resp.Msg.GetEventSource().GetConsented().GetAt().AsTime().Equal(at) {
		t.Fatalf("a rebind changed the consent: %v", resp.Msg.GetEventSource().GetConsented())
	}
	_, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: resp.Msg.GetEventSource(),
		Consent: "c1:" + strings.Repeat("0", 64)}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, "IDENTITY_CONSENT_MISMATCH")

	v1, err := f.orkflows.Get(ctx, "default", "handle_order", "1.0.0")
	must.OK(t, err)
	v2 := proto.Clone(v1).(*orkstackv1.Orkflow)
	v2.Version = "2.0.0"
	v2.Tasks[0].Identities = []*orkstackv1.IdentityRef{{Name: "tok", Audience: "sts"}}
	_, _, err = f.orkflows.Put(ctx, v2, artifacts.HeadExpectation{})
	must.OK(t, err)
	_, err = f.orkflows.SetCurrentVersion(ctx, "default", "handle_order", "2.0.0", artifacts.CurrentExpectation{})
	must.OK(t, err)
	got, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"}))
	must.OK(t, err)
	shown := got.Msg.GetEventSource()
	if !shown.GetConsentStale() || shown.GetAsksFor().GetDigest() == consent.Empty() || strings.Join(shown.GetAsksFor().GetAudiences(), ",") != "sts" {
		t.Fatalf("after the pointer moved: stale = %v asks_for = %v", shown.GetConsentStale(), shown.GetAsksFor())
	}
	resp, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: shown,
		Consent: shown.GetAsksFor().GetDigest()}))
	must.OKf(t, err, "consent to what it asks for now")
	if c := resp.Msg.GetEventSource(); c.GetConsentStale() || c.GetConsented().GetDigest() != shown.GetAsksFor().GetDigest() {
		t.Fatalf("after consenting again: stale = %v consented = %v", c.GetConsentStale(), c.GetConsented())
	}
}

// TestEventSourceService_ASpecThatCannotBeStored refuses the save: a document
// never names a spec that is not there.
func TestEventSourceService_ASpecThatCannotBeStored(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	specs := filepath.Join(f.storeDir, "metadata", "event-source-specs")
	must.OKf(t, os.RemoveAll(specs), "remove the specs")
	must.OKf(t, os.WriteFile(specs, nil, 0o600), "block the prefix")

	src.Concurrency = 3
	_, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: src}))
	wantRefusal(t, err, connect.CodeUnavailable, "nothing was written")
	other := orderSource("")
	other.Name = "others"
	_, err = f.client.CreateEventSource(ctx, connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: other}))
	wantRefusal(t, err, connect.CodeUnavailable, "nothing was written")
	read, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Get")
	if got := read.Msg.GetEventSource(); got.GetEtag() != src.GetEtag() || got.GetConcurrency() == 3 {
		t.Errorf("the refused update wrote %v", got)
	}
	_, err = f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "others"}))
	wantRefusal(t, err, connect.CodeNotFound, "others")
}

// TestEventSourceService_ASaveKeepsWhatIsOrkStacks: a user's save of the
// document keeps the engine's counters as they were, under the write that is
// conditional on what was read, and a stale one changes nothing.
func TestEventSourceService_ASaveKeepsWhatIsOrkStacks(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	f.create(t, orderSource(""))
	store, err := artifacts.NewLocalEventSourceStore(f.storeDir)
	must.OKf(t, err, "open the store")
	src, err := store.Get(ctx, "default", "orders")
	must.OKf(t, err, "read")
	stale := proto.Clone(src).(*orkstackv1.EventSource)
	digest := src.GetServiceDigest()
	src.ResumeSeq, src.TrialCode, src.InPlaceRevision, src.RestartRevision = 5, eventsources.PauseInstanceFailed, 1, 1
	_, err = store.Replace(ctx, src, src.GetEtag())
	must.OKf(t, err, "the engine's values")
	read, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Get")

	mine := read.Msg.GetEventSource()
	mine.Rate, mine.ResumeSeq, mine.TrialCode, mine.InPlaceRevision, mine.ServiceDigest, mine.RestartRevision = 7, 0, "MINE", 9, "", 9
	saved, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: mine}))
	must.OKf(t, err, "Update")
	for name, got := range map[string]*orkstackv1.EventSource{"answered": saved.Msg.GetEventSource(), "stored": func() *orkstackv1.EventSource {
		got, err := store.Get(ctx, "default", "orders")
		must.OKf(t, err, "read")
		return got
	}()} {
		if got.GetRate() != 7 || got.GetResumeSeq() != 5 || got.GetTrialCode() != eventsources.PauseInstanceFailed || got.GetInPlaceRevision() != 1 ||
			got.GetRestartRevision() != 1 || got.GetServiceDigest() != digest {
			t.Errorf("%s: %v", name, got)
		}
	}
	stale.Rate = 9
	_, err = f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: stale}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("a save over an older read: %v", err)
	}
	if got, err := store.Get(ctx, "default", "orders"); err != nil || got.GetRate() != 7 || got.GetResumeSeq() != 5 {
		t.Errorf("it wrote %v, %v", got, err)
	}

	// A trial is for a code of the closed set alone.
	src, err = store.Get(ctx, "default", "orders")
	must.OKf(t, err, "read")
	src.Pause = &orkstackv1.EventSourcePause{Code: "A_CODE_OF_NO_PAUSE", Reason: "x"}
	_, err = store.Replace(ctx, src, src.GetEtag())
	must.OKf(t, err, "pause it")
	resumed, err := f.client.ResumeEventSource(ctx, connect.NewRequest(&orkstackv1.ResumeEventSourceRequest{Name: "orders"}))
	must.OKf(t, err, "Resume")
	if got := resumed.Msg.GetEventSource(); got.GetTrialCode() != "" || got.GetResumeSeq() != 6 {
		t.Errorf("resumed %v", got)
	}
}

// A create that loses its name to another between the look and the write
// leaves no spec under an id that is no source's.
func TestEventSourceService_ACreateThatLosesItsName(t *testing.T) {
	var store *raceCreate
	f := newSourceFixture(t, func(c *api.Config) {
		store = &raceCreate{Store: c.EventSources}
		c.EventSources = store
	})
	_, err := f.client.CreateEventSource(context.Background(), connect.NewRequest(&orkstackv1.CreateEventSourceRequest{EventSource: orderSource("")}))
	wantRefusal(t, err, connect.CodeAlreadyExists, "orders")
	files, err := filepath.Glob(filepath.Join(f.storeDir, "metadata", "event-source-specs", "*", "*"))
	must.OKf(t, err, "glob")
	if len(files) != 0 || store.put == 0 {
		t.Errorf("left %v, %d written", files, store.put)
	}
}

// raceCreate gives the name to another source as it is created.
type raceCreate struct {
	eventsources.Store
	put int
}

func (r *raceCreate) PutSpec(ctx context.Context, id, digest string, body []byte) error {
	r.put++
	return r.Store.PutSpec(ctx, id, digest, body)
}

func (r *raceCreate) Create(context.Context, *orkstackv1.EventSource) (*orkstackv1.EventSource, error) {
	return nil, eventsources.ErrNameTaken
}

// TestEventSourceService_DeleteUnreadableThatChanges: once its tombstone is
// left the source is deleted, and what its document became meanwhile is
// deleted with it; another source under the name is not.
func TestEventSourceService_DeleteUnreadableThatChanges(t *testing.T) {
	const id = "evs-0123456789abcdef"
	ours := &orkstackv1.EventSource{Id: id, Namespace: "default", Name: "orders", OrkflowName: "handle_order", Uses: "ghcr.io/acme/s:1"}
	other := proto.Clone(ours).(*orkstackv1.EventSource)
	other.Id = "evs-0123456789abcde0"
	for name, tc := range map[string]struct {
		becomes func(*eventsources.UnreadableError) (*orkstackv1.EventSource, error)
		removes int
		code    connect.Code
		marks   bool
	}{
		"readable": {becomes: func(*eventsources.UnreadableError) (*orkstackv1.EventSource, error) { return ours, nil }, removes: 1, marks: true},
		"gone": {becomes: func(*eventsources.UnreadableError) (*orkstackv1.EventSource, error) {
			return nil, eventsources.ErrNotFound
		}, removes: 1},
		"another's":            {becomes: func(*eventsources.UnreadableError) (*orkstackv1.EventSource, error) { return other, nil }, removes: 1},
		"unreadable for ever":  {becomes: func(u *eventsources.UnreadableError) (*orkstackv1.EventSource, error) { return nil, u }, removes: 3, code: connect.CodeUnavailable},
		"a store that is away": {becomes: func(*eventsources.UnreadableError) (*orkstackv1.EventSource, error) { return nil, errors.New("away") }, removes: 1, code: connect.CodeUnavailable},
	} {
		t.Run(name, func(t *testing.T) {
			store := &changingUnreadable{err: &eventsources.UnreadableError{Namespace: "default", Name: "orders", ID: id, Etag: "1"}, becomes: tc.becomes}
			f := newSourceFixture(t, func(c *api.Config) {
				store.Store = c.EventSources
				c.EventSources = store
			})
			_, err := f.client.DeleteEventSource(context.Background(), connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: id}))
			if (tc.code == 0) != (err == nil) || (err != nil && connect.CodeOf(err) != tc.code) || store.removes != tc.removes || (store.replaced != nil) != tc.marks {
				t.Errorf("%v, %d removes, replaced %v", err, store.removes, store.replaced)
			}
			if tc.marks && store.replaced.GetDeletingSince() == nil {
				t.Errorf("not marked: %v", store.replaced)
			}
			want := 1
			if tc.marks {
				want = 2
			}
			if len(f.told.started) != want || f.told.started[0].GetId() != id || f.told.started[0].GetDeletingSince() == nil {
				t.Errorf("told %v", f.told.started)
			}
		})
	}
}

// What runs is told of a delete before the document that names it is removed:
// one that could not be told is deleted again by it.
func TestEventSourceService_DeleteUnreadableIsToldFirst(t *testing.T) {
	const id = "evs-0123456789abcdef"
	f := newSourceFixture(t, nil)
	path := filepath.Join(f.storeDir, artifacts.EventSourcePrefix, "default", "orders.json")
	must.OKf(t, os.MkdirAll(filepath.Dir(path), 0o755), "dir")
	must.OKf(t, os.WriteFile(path, []byte(`{"format":9,"eventSource":{"id":"`+id+`","namespace":"default","name":"orders"}}`), 0o600), "write")
	del := func() error {
		_, err := f.client.DeleteEventSource(context.Background(), connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: id}))
		return err
	}
	for _, away := range []func(){func() { f.told.err = errors.New("the cluster is away") }, func() { f.told.err, f.told.outcome = nil, engine.SourceUnanswered }} {
		away()
		wantRefusal(t, del(), connect.CodeUnavailable, "delete it again")
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("its document is gone and nothing was told: %v", err)
		}
	}
	f.told.outcome = engine.SourceNewerCarry
	wantRefusal(t, del(), connect.CodeFailedPrecondition, "newer release")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("its document is gone, and no release removes what it kept: %v", err)
	}
	f.told.outcome = engine.SourceSignalled
	must.OKf(t, del(), "Delete again")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("still there: %v", err)
	}
}

// changingUnreadable is a document that cannot be decoded, and has become
// something else each time it is to be removed.
type changingUnreadable struct {
	eventsources.Store
	err      *eventsources.UnreadableError
	becomes  func(*eventsources.UnreadableError) (*orkstackv1.EventSource, error)
	removes  int
	replaced *orkstackv1.EventSource
}

func (c *changingUnreadable) Get(context.Context, string, string) (*orkstackv1.EventSource, error) {
	if c.removes == 0 {
		return nil, c.err
	}
	return c.becomes(c.err)
}

func (c *changingUnreadable) Remove(context.Context, string, string, string) error {
	c.removes++
	return eventsources.ErrChanged
}

func (c *changingUnreadable) Replace(_ context.Context, src *orkstackv1.EventSource, _ string) (*orkstackv1.EventSource, error) {
	c.replaced = src
	return src, nil
}

// An engine that is no release refuses a delete and writes nothing: nothing
// there would finish it.
func TestEventSourceService_DeleteNeedsARelease(t *testing.T) {
	f := newSourceFixture(t, func(c *api.Config) { c.System.BuildID = "" })
	store, err := artifacts.NewLocalEventSourceStore(f.storeDir)
	must.OKf(t, err, "open the store")
	src, err := store.Create(context.Background(), &orkstackv1.EventSource{Id: "evs-0123456789abcdef", Namespace: "default", Name: "orders", OrkflowName: "handle_order", Uses: "ghcr.io/acme/s:1"})
	must.OKf(t, err, "create")
	_, err = f.client.DeleteEventSource(context.Background(), connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "orders", Id: src.GetId()}))
	wantRefusal(t, err, connect.CodeFailedPrecondition, eventsources.ReasonRequireVersioning)
	got, err := store.Get(context.Background(), "default", "orders")
	must.OKf(t, err, "read")
	if !proto.Equal(got, src) || len(f.told.started) != 0 {
		t.Errorf("it wrote %v, told %v", got, f.told.started)
	}
	// What needs no workflow is not refused: a delete that was made, and a
	// document nothing can be told of.
	records, err := artifacts.NewLocalEventSourceInstanceStore(f.storeDir)
	must.OKf(t, err, "records")
	must.OKf(t, records.Tombstone(context.Background(), "evs-0123456789abcde0", "default", "gone", time.Now()), "tombstone")
	_, err = f.client.DeleteEventSource(context.Background(), connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "gone", Id: "evs-0123456789abcde0"}))
	must.OKf(t, err, "Delete of one that is gone")
	path := filepath.Join(f.storeDir, artifacts.EventSourcePrefix, "default", "broken.json")
	must.OKf(t, os.WriteFile(path, []byte("garbage"), 0o600), "write")
	_, err = f.client.DeleteEventSource(context.Background(), connect.NewRequest(&orkstackv1.DeleteEventSourceRequest{Name: "broken", Id: "evs-0123456789abcdef"}))
	must.OKf(t, err, "Delete of a damaged document")
}

// TestEventSourceService_AClientsBinderBindingIsNeverStored: binder_binding
// is the engine's, set only for a verified binder. A create, a judging-only
// update and an update that binds, each sending one of its own, store none
// and answer none: here the binder is asserted, so the engine sets none. A
// verified binder's own binding, set by the engine on the same paths, is
// TestIntegration_EventSourceRunHoldsItsOrkflowsIdentity's; both rest on the
// one output-only class table, which this test holds.
func TestEventSourceService_AClientsBinderBindingIsNeverStored(t *testing.T) {
	f := newSourceFixture(t, nil)
	ctx := context.Background()
	forged := func() *orkstackv1.BindingRef {
		return &orkstackv1.BindingRef{Name: "forged", Selector: "user:corp:mallory", Role: "admin", Scope: "deployment"}
	}
	store, err := artifacts.NewLocalEventSourceStore(f.storeDir)
	must.OKf(t, err, "open the store")
	check := func(what string, answered *orkstackv1.EventSource) {
		t.Helper()
		stored, err := store.Get(ctx, "default", "orders")
		must.OKf(t, err, "read")
		if answered.GetBinderBinding() != nil || stored.GetBinderBinding() != nil {
			t.Fatalf("%s: answered %v, stored %v; want no binder_binding", what, answered.GetBinderBinding(), stored.GetBinderBinding())
		}
	}
	src := orderSource("")
	src.BinderBinding = forged()
	check("a create", f.create(t, src))

	for _, c := range []struct {
		name   string
		change func(*orkstackv1.EventSource)
		rebind bool
	}{
		{"a judging-only update", func(s *orkstackv1.EventSource) { s.Rate++ }, false},
		{"an update that changes what it submits", func(s *orkstackv1.EventSource) {
			s.Map["region"] = &orkstackv1.MapRule{Pointer: "/region"}
		}, false},
		{"a --rebind", func(*orkstackv1.EventSource) {}, true},
	} {
		read, err := f.client.GetEventSource(ctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Name: "orders"}))
		must.OKf(t, err, "Get")
		mine := read.Msg.GetEventSource()
		c.change(mine)
		mine.BinderBinding = forged()
		saved, err := f.client.UpdateEventSource(ctx, connect.NewRequest(&orkstackv1.UpdateEventSourceRequest{EventSource: mine, Rebind: c.rebind}))
		must.OKf(t, err, "%s", c.name)
		check(c.name, saved.Msg.GetEventSource())
	}
}

// TestEventSourceService_ListSaysWhySourcesCannotRun: a list answers why this
// deployment's sources cannot run, beside the sources it holds, by the first
// prerequisite it lacks (docs/EVENT_SOURCES.md, "Before you start").
func TestEventSourceService_ListSaysWhySourcesCannotRun(t *testing.T) {
	for _, c := range []struct {
		name string
		edit func(*api.Config)
		want string
	}{
		{"callers asserted", nil, eventsources.ReasonRequireAuthentication},
		{"no release", func(cfg *api.Config) { cfg.System.BuildID = "" }, eventsources.ReasonRequireVersioning},
		{"off", func(cfg *api.Config) { cfg.EventSourceSettings.Enabled = false }, eventsources.ReasonDisabled},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newSourceFixture(t, c.edit)
			resp, err := f.client.ListEventSources(context.Background(), connect.NewRequest(&orkstackv1.ListEventSourcesRequest{}))
			must.OKf(t, err, "List")
			if got := resp.Msg.GetUnavailableReason(); got != c.want || resp.Msg.GetUnavailableMessage() == "" {
				t.Fatalf("unavailable %q: %q; want %s with its sentence", got, resp.Msg.GetUnavailableMessage(), c.want)
			}
		})
	}
}
