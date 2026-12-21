package api_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.temporal.io/api/serviceerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/archive"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// peekReader is fakeReader with the cluster's first-start read the peek uses.
type peekReader struct {
	*fakeReader
	firstStart func(ctx context.Context, runID string) (engine.FirstStartRead, error)
}

func (r *peekReader) FirstStart(ctx context.Context, runID string) (engine.FirstStartRead, error) {
	if r.firstStart != nil {
		return r.firstStart(ctx, runID)
	}
	return engine.FirstStartRead{}, nil
}

type peekFailure struct{ stage, verdict string }

// switchableOrkflows is the memory Orkflow store with a way to hide every
// version after a claim is bound, as a deleted Orkflow does.
type switchableOrkflows struct {
	engine.OrkflowStore
	mu     sync.Mutex
	hidden bool
}

func (o *switchableOrkflows) Get(ctx context.Context, namespace, name, version string) (*orkstackv1.Orkflow, error) {
	o.mu.Lock()
	hidden := o.hidden
	o.mu.Unlock()
	if hidden {
		return nil, artifacts.ErrNotFound
	}
	return o.OrkflowStore.Get(ctx, namespace, name, version)
}

func (o *switchableOrkflows) hide(hidden bool) {
	o.mu.Lock()
	o.hidden = hidden
	o.mu.Unlock()
}

// peekHarness is one replica over a stand-in cluster, a shared claimer, an
// archive and a reader, with the peek's failure hook recorded.
type peekHarness struct {
	svc        *api.Service
	runs       *engine.RunStore
	bus        *engine.EventBus
	starter    *scriptedStarter
	claimer    *sharedClaimer
	archive    *breakableArchive
	reader     *fakeReader
	namespaces *fakeRegistry
	orkflows   *switchableOrkflows
	mu         sync.Mutex
	peeks      []peekFailure
	legacy     int
	now        time.Time
}

func newPeekHarness(t *testing.T, mutate ...func(*api.Config, *peekHarness)) *peekHarness {
	t.Helper()
	h := &peekHarness{
		runs:       engine.NewRunStore(),
		bus:        engine.NewEventBus(),
		starter:    &scriptedStarter{foreign: map[string]bool{}},
		claimer:    newSharedClaimer(),
		archive:    &breakableArchive{RunArchiver: newArchiver(t)},
		reader:     &fakeReader{runs: map[string]*orkstackv1.Run{}, starts: map[string]*engine.RunStartRecord{}},
		namespaces: newFakeRegistry(),
		orkflows:   &switchableOrkflows{OrkflowStore: engine.NewMemoryOrkflowStore()},
		now:        time.Now(),
	}
	reader := &peekReader{fakeReader: h.reader, firstStart: h.starter.FirstStart}
	cfg := api.Config{
		Orkflows:    h.orkflows,
		Namespaces:  h.namespaces,
		Runs:        h.runs,
		Bus:         h.bus,
		Reader:      reader,
		Starter:     h.starter,
		Archive:     h.archive,
		Idempotency: h.claimer,
		Now:         func() time.Time { return h.now },
		// The keyed entry gate needs a live capable engine fleet; this
		// harness stands for a deployment whose engines advertise the claim
		// protocol.
		Capabilities: &fakeCapabilities{},
		Incarnations: testIncarnationStore(t),
		OnLegacyPending: func(context.Context) {
			h.mu.Lock()
			h.legacy++
			h.mu.Unlock()
		},
		OnPeekReadFailure: func(_ context.Context, stage, verdict string) {
			h.mu.Lock()
			h.peeks = append(h.peeks, peekFailure{stage, verdict})
			h.mu.Unlock()
		},
	}
	for _, m := range mutate {
		m(&cfg, h)
	}
	h.svc = api.NewService(cfg)
	if _, err := h.svc.ApplyOrkflow(context.Background(),
		connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: helloYAML(t)})); err != nil {
		t.Fatalf("ApplyOrkflow: %v", err)
	}
	return h
}

func (h *peekHarness) submit(msg *orkstackv1.SubmitRunRequest) (*orkstackv1.SubmitRunResponse, error) {
	resp, err := h.svc.SubmitRun(context.Background(), connect.NewRequest(msg))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (h *peekHarness) peekFailures() []peekFailure {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]peekFailure(nil), h.peeks...)
}

func (h *peekHarness) key(k string) string { return claimKeyIn("default", k) }

func (h *peekHarness) binding(t *testing.T, k string) engine.Claim {
	t.Helper()
	b, bound, err := h.claimer.Lookup(context.Background(), h.key(k))
	must.OKf(t, err, "Lookup")
	if !bound {
		t.Fatalf("key %q is unbound", k)
	}
	return b
}

func inputURL(t *testing.T, url string) *orkstackv1.Payload {
	t.Helper()
	data, err := structpb.NewStruct(map[string]any{"url": url})
	must.OKf(t, err, "NewStruct")
	return &orkstackv1.Payload{Data: data}
}

// seedSource puts a live source run in the reader.
func (h *peekHarness) seedSource(id, orkflow string) *orkstackv1.Run {
	run := &orkstackv1.Run{Id: id, Namespace: "default", OrkflowName: orkflow, OrkflowVersion: "0.2.0",
		Status: orkstackv1.Status_STATUS_SUCCEEDED}
	h.reader.setRun(run)
	return run
}

// archiveSourceReduced archives id as a run whose rows and payloads were
// dropped, keeping its origin, Orkflow name and version, and removes the live
// reader row so the archive answers it.
func (h *peekHarness) archiveSourceReduced(t *testing.T, id, orkflow string) {
	t.Helper()
	big, _ := structpb.NewStruct(map[string]any{"blob": strings.Repeat("x", 4096)})
	full := &orkstackv1.Run{Id: id, Namespace: "default", OrkflowName: orkflow, OrkflowVersion: "0.2.0",
		Status:   orkstackv1.Status_STATUS_SUCCEEDED,
		Input:    &orkstackv1.Payload{Data: big},
		TaskRuns: []*orkstackv1.TaskRun{{TaskId: "a", Status: orkstackv1.Status_STATUS_SUCCEEDED}}}
	bare := proto.Clone(full).(*orkstackv1.Run)
	bare.TaskRuns, bare.Input, bare.Output = nil, nil, nil
	fits, err := engine.MarshalRunArchiveStating(bare, nil, []string{engine.RunRowsTooLargeSentence, engine.RunPayloadsTooLargeSentence})
	must.OKf(t, err, "MarshalRunArchiveStating")
	must.OKf(t, h.archive.WithBodyLimit(int64(len(fits))).Archive(context.Background(), full, nil), "archive reduced source")
	h.reader.mu.Lock()
	delete(h.reader.runs, id)
	h.reader.mu.Unlock()
}

func (h *peekHarness) forgetSource(id string) {
	h.reader.mu.Lock()
	delete(h.reader.runs, id)
	h.reader.mu.Unlock()
}

// setDefaultHold puts the default namespace on or off hold.
func (h *peekHarness) setDefaultHold(t *testing.T, reason string) {
	t.Helper()
	ns, err := h.namespaces.Get(context.Background(), "default")
	must.OKf(t, err, "get default namespace")
	doc := proto.Clone(ns).(*orkstackv1.Namespace)
	if reason == "" {
		doc.Hold = nil
	} else {
		doc.Hold = &orkstackv1.NamespaceHold{Reason: reason}
	}
	_, err = h.namespaces.Put(context.Background(), doc, artifacts.PutConditions{})
	must.OKf(t, err, "update default namespace")
}

// submitRunAgainFirst submits the first run-again request carrying its input,
// so the claim's fingerprint is the one a later key-only retry does not match.
func (h *peekHarness) submitRunAgainFirst(t *testing.T, source, key string) (*orkstackv1.Run, engine.Claim) {
	t.Helper()
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: source,
		Input: inputURL(t, "https://a.example"), IdempotencyKey: key}
	resp, err := h.submit(msg)
	must.OKf(t, err, "first run again")
	return resp.GetRun(), h.binding(t, key)
}

// strandRunAgain submits a first run again whose start never lands, leaving
// the key naming an id nobody started (attached with no unresolved start
// token), and returns its claim binding.
func (h *peekHarness) strandRunAgain(t *testing.T, source, key string) engine.Claim {
	t.Helper()
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: source,
		Input: inputURL(t, "https://a.example"), IdempotencyKey: key}
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding run again = %v, want Unavailable", err)
	}
	h.claimer.clearPendingStarts(h.key(key))
	return h.binding(t, key)
}

func TestSubmitRun_ARunAgainRetryByKeyAloneIsAnswered(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source func(*testing.T, *peekHarness, string)
	}{
		{"source reduced", func(t *testing.T, h *peekHarness, id string) { h.archiveSourceReduced(t, id, "hello_ork") }},
		{"source gone", func(_ *testing.T, h *peekHarness, id string) { h.forgetSource(id) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPeekHarness(t)
			h.seedSource("src", "hello_ork")
			first, binding := h.submitRunAgainFirst(t, "src", "k")
			tc.source(t, h, "src")
			for _, msg := range []*orkstackv1.SubmitRunRequest{
				{SourceRunId: "src", IdempotencyKey: "k", OrkflowName: "hello_ork", OrkflowVersion: "0.2.0"},
				{SourceRunId: "src", IdempotencyKey: "k"},
			} {
				got, err := h.submit(msg)
				must.OKf(t, err, "key-only retry %+v", msg)
				if got.GetRun().GetId() != first.GetId() || got.GetRun().GetId() != binding.RunID {
					t.Fatalf("answered %s, want the key's run %s", got.GetRun().GetId(), first.GetId())
				}
			}
			if started := h.starter.startedRuns(); len(started) != 1 {
				t.Fatalf("started %v, want only the first", started)
			}
		})
	}
}

func TestSubmitRun_ARunAgainRetryByKeyAloneIsAnsweredWhileItsRunIsLive(t *testing.T) {
	for _, live := range []bool{false, true} {
		t.Run(fmt.Sprintf("readerShows=%v", live), func(t *testing.T) {
			h := newPeekHarness(t)
			h.seedSource("src", "hello_ork")
			first, _ := h.submitRunAgainFirst(t, "src", "k")
			h.archiveSourceReduced(t, "src", "hello_ork")
			if live {
				h.reader.setRun(&orkstackv1.Run{Id: first.GetId(), Namespace: "default", OrkflowName: "hello_ork",
					OrkflowVersion: "0.2.0", Status: orkstackv1.Status_STATUS_RUNNING,
					Origin:      &orkstackv1.RunOrigin{Kind: orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_RUN_AGAIN, Id: "src"},
					Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"})
			}
			got, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
			must.OKf(t, err, "key-only retry")
			if got.GetRun().GetId() != first.GetId() {
				t.Fatalf("answered %s, want %s (live=%v)", got.GetRun().GetId(), first.GetId(), live)
			}
			if got.GetRun().GetTraceparent() != "" {
				t.Fatal("a peek answer carried the trace context")
			}
		})
	}
}

func TestSubmitRun_AnIdenticalRunAgainRetryIsAnsweredAfterItsSourceWasArchivedReduced(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"}
	first, err := h.submit(msg)
	must.OKf(t, err, "first run again")
	h.archiveSourceReduced(t, "src", "hello_ork")
	repeat, err := h.submit(proto.Clone(msg).(*orkstackv1.SubmitRunRequest))
	must.OKf(t, err, "identical retry after source reduced")
	if repeat.GetRun().GetId() != first.GetRun().GetId() || len(h.starter.startedRuns()) != 1 {
		t.Fatalf("answered %s, started %v; want %s", repeat.GetRun().GetId(), h.starter.startedRuns(), first.GetRun().GetId())
	}
}

func TestSubmitRun_ARunAgainByKeyAloneWhoseClaimNeverStartedIsActionableOnceOld(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sourceGone bool
	}{
		{"input dropped", false},
		{"source gone", true},
	} {
		t.Run(tc.name+"/young", func(t *testing.T) {
			h := newPeekHarness(t)
			h.seedSource("src", "hello_ork")
			claim := h.strandRunAgain(t, "src", "k")
			if tc.sourceGone {
				h.forgetSource("src")
			} else {
				h.archiveSourceReduced(t, "src", "hello_ork")
			}
			_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
			requireRefusal(t, err, connect.CodeUnavailable, "has not started yet", "submit again under the same key later")
			if len(h.starter.startedRuns()) != 0 {
				t.Fatalf("started %v", h.starter.startedRuns())
			}
			_ = claim
		})
		t.Run(tc.name+"/old", func(t *testing.T) {
			h := newPeekHarness(t)
			h.seedSource("src", "hello_ork")
			claim := h.strandRunAgain(t, "src", "k")
			if tc.sourceGone {
				h.forgetSource("src")
			} else {
				h.archiveSourceReduced(t, "src", "hello_ork")
			}
			old := h.now.Add(-5 * time.Minute)
			freeBy := old.Add(24*time.Hour + 5*time.Minute)
			h.claimer.lifeOf = func(string, time.Time) (time.Time, time.Time, time.Time, error) {
				return old, old.Add(24 * time.Hour), freeBy, nil
			}
			_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
			want := "SOURCE_INPUT_DROPPED"
			if tc.sourceGone {
				want = "SOURCE_RUN_GONE"
			}
			requireRefusal(t, err, connect.CodeFailedPrecondition, want, "idempotency key \"k\"", "names run \""+claim.RunID+"\"",
				"the key is free again by "+freeBy.UTC().Format(time.RFC3339))
			if tc.sourceGone {
				if strings.Contains(err.Error(), "resending exactly that input") {
					t.Fatal("a gone source gave resend advice")
				}
			} else if !strings.Contains(err.Error(), "resending exactly that input under the same key starts it") {
				t.Fatalf("input_dropped gave no resend advice: %v", err)
			}
			if len(h.starter.startedRuns()) != 0 {
				t.Fatalf("started %v", h.starter.startedRuns())
			}
			if !tc.sourceGone {
				// Resending the original input under the same key starts the claimed id.
				_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
					Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
				must.OKf(t, err, "resend the original input")
				if started := h.starter.startedRuns(); len(started) != 1 || started[0] != claim.RunID {
					t.Fatalf("started %v, want [%s]", started, claim.RunID)
				}
			} else {
				_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
					Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
				requireRefusal(t, err, connect.CodeFailedPrecondition, "SOURCE_RUN_GONE")
				if len(h.starter.startedRuns()) != 0 {
					t.Fatal("a gone source's resend started a run")
				}
			}
		})
	}
}

func TestSubmitRun_AnUnstartedClaimOfAGoneSourceNamesWhenItsKeyIsFree(t *testing.T) {
	for _, shape := range []string{"exact", "key-only"} {
		t.Run(shape, func(t *testing.T) {
			h := newPeekHarness(t)
			h.seedSource("src", "hello_ork")
			claim := h.strandRunAgain(t, "src", "k")
			h.forgetSource("src")
			old := h.now.Add(-5 * time.Minute)
			freeBy := old.Add(24*time.Hour + 5*time.Minute)
			h.claimer.lifeOf = func(string, time.Time) (time.Time, time.Time, time.Time, error) {
				return old, old.Add(24 * time.Hour), freeBy, nil
			}
			msg := &orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"}
			if shape == "exact" {
				msg = &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
					Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"}
			}
			_, err := h.submit(msg)
			requireRefusal(t, err, connect.CodeFailedPrecondition, "SOURCE_RUN_GONE",
				claim.RunID, "the key is free again by "+freeBy.UTC().Format(time.RFC3339))
		})
	}
}

func TestSubmitRun_AYoungClaimedKeyWhoseSourceLostItsInputSaysSubmitAgain(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	claim := h.strandRunAgain(t, "src", "k")
	h.archiveSourceReduced(t, "src", "hello_ork")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeUnavailable, "has not started yet", "submit again under the same key later",
		"SOURCE_INPUT_DROPPED")
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v", h.starter.startedRuns())
	}
	_ = claim
}

func TestSubmitRun_AYoungUnstartedClaimKeepsTheRefusalsReason(t *testing.T) {
	h := newPeekHarness(t)
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"}
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding submit = %v", err)
	}
	h.claimer.clearPendingStarts(h.key("k"))
	h.setDefaultHold(t, "partner CI loop")
	_, err := h.submit(msg)
	requireRefusal(t, err, connect.CodeUnavailable, "has not started yet", "submit again under the same key later", "partner CI loop")
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v", h.starter.startedRuns())
	}
}

func TestSubmitRun_AClaimedKeyRefusedByAHoldStartsItsIdOnceReleased(t *testing.T) {
	h := newPeekHarness(t)
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"}
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding submit = %v", err)
	}
	h.claimer.clearPendingStarts(h.key("k"))
	claim := h.binding(t, "k")
	h.setDefaultHold(t, "partner CI loop")
	_, err := h.submit(msg)
	requireRefusal(t, err, connect.CodeUnavailable, "has not started yet", "partner CI loop")
	h.setDefaultHold(t, "")
	resp, err := h.submit(msg)
	must.OKf(t, err, "retry after release")
	if resp.GetRun().GetId() != claim.RunID {
		t.Fatalf("answered %s, want the claimed %s", resp.GetRun().GetId(), claim.RunID)
	}
	if started := h.starter.startedRuns(); len(started) != 1 || started[0] != claim.RunID {
		t.Fatalf("started %v, want [%s]", started, claim.RunID)
	}
}

func TestSubmitRun_AnOldClaimedKeyWhosePinnedVersionIsGoneIsFailedPreconditionWithTheSameKey(t *testing.T) {
	h := newPeekHarness(t)
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", OrkflowVersion: "0.2.0", IdempotencyKey: "k"}
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding submit = %v", err)
	}
	h.claimer.clearPendingStarts(h.key("k"))
	claim := h.binding(t, "k")
	h.orkflows.hide(true)
	old := h.now.Add(-5 * time.Minute)
	freeBy := old.Add(24*time.Hour + 5*time.Minute)
	h.claimer.lifeOf = func(string, time.Time) (time.Time, time.Time, time.Time, error) {
		return old, old.Add(24 * time.Hour), freeBy, nil
	}
	_, err := h.submit(msg)
	requireRefusal(t, err, connect.CodeFailedPrecondition, "ORKFLOW_NOT_FOUND", "idempotency key \"k\"",
		claim.RunID, "the key is free again by "+freeBy.UTC().Format(time.RFC3339))
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v", h.starter.startedRuns())
	}
}

func TestSubmitRun_AClaimedKeyPastALoweredClusterRetentionNamesANewKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*testing.T, *peekHarness)
	}{
		{"a transient hold", func(t *testing.T, h *peekHarness) { h.setDefaultHold(t, "operator hold") }},
		{"a deleted version", func(_ *testing.T, h *peekHarness) { h.orkflows.hide(true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin := &retentionAdmin{retention: time.Hour}
			h := newPeekHarness(t, func(c *api.Config, h *peekHarness) {
				c.Retention = archive.NewRetentionController(nil, admin, "ork-main", time.Hour, nil)
			})
			msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", OrkflowVersion: "0.2.0", IdempotencyKey: "k"}
			h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
			if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
				t.Fatalf("stranding submit = %v", err)
			}
			h.claimer.clearPendingStarts(h.key("k"))
			tc.prepare(t, h)
			old := h.now.Add(-2 * time.Hour)
			h.claimer.claimedAt = old
			h.claimer.lifeOf = func(string, time.Time) (time.Time, time.Time, time.Time, error) {
				return old, old.Add(24 * time.Hour), old.Add(24*time.Hour + 5*time.Minute), nil
			}
			_, err := h.submit(msg)
			requireRefusal(t, err, connect.CodeUnavailable, "use a new key")
			if len(h.starter.startedRuns()) != 0 {
				t.Fatalf("started %v", h.starter.startedRuns())
			}
		})
	}
}

func TestSubmitRun_ARunAgainByKeyAloneWithAnotherVersionNamesTheKeysVersion(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	first, _ := h.submitRunAgainFirst(t, "src", "k")
	h.archiveSourceReduced(t, "src", "hello_ork")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", OrkflowVersion: "9.9.9",
		SourceRunId: "src", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeFailedPrecondition,
		`idempotency key "k" names run "`+first.GetId()+`" of version "0.2.0"`,
		"repeat that version under the same key")
	// A request naming no version is answered.
	got, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
	must.OKf(t, err, "no version")
	if got.GetRun().GetId() != first.GetId() {
		t.Fatalf("answered %s, want %s", got.GetRun().GetId(), first.GetId())
	}
}

func TestSubmitRun_ARunAgainByKeyAloneNamingAnotherOrkflowIsNotAnswered(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	_, binding := h.submitRunAgainFirst(t, "src", "k")
	h.archiveSourceReduced(t, "src", "hello_ork")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "other_ork", SourceRunId: "src", IdempotencyKey: "k"})
	if err == nil {
		t.Fatal("a request naming another Orkflow was answered")
	}
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "cannot be run again") {
		t.Fatalf("refusal = %v, want the source refusal", err)
	}
	if strings.Contains(err.Error(), binding.RunID) {
		t.Fatalf("refusal names the key's run: %v", err)
	}
}

func TestSubmitRun_ARunAgainByKeyAloneIsNotAnsweredForAnotherSource(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sourceGone bool
		wantCode   connect.Code
		wantText   string
	}{
		{"source gone", true, connect.CodeNotFound, `run "srcB" not found in namespace "default"`},
		{"source reduced", false, connect.CodeFailedPrecondition, "cannot be run again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPeekHarness(t)
			h.seedSource("srcA", "hello_ork")
			first, binding := h.submitRunAgainFirst(t, "srcA", "k")
			h.seedSource("srcB", "hello_ork")
			if tc.sourceGone {
				h.forgetSource("srcB")
			} else {
				h.archiveSourceReduced(t, "srcB", "hello_ork")
			}
			_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "srcB", IdempotencyKey: "k"})
			requireRefusal(t, err, tc.wantCode, tc.wantText)
			if strings.Contains(err.Error(), first.GetId()) || strings.Contains(err.Error(), binding.RunID) {
				t.Fatalf("another source's request named the key's run: %v", err)
			}
			if started := h.starter.startedRuns(); len(started) != 1 || started[0] != first.GetId() {
				t.Fatalf("started %v, want only [%s]", started, first.GetId())
			}
		})
	}
}

func TestSubmitRun_ANoInputRunAgainWhoseSourceStillHoldsItsInputIsAlreadyExists(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
	must.OKf(t, err, "first run again")
	_, err = h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeAlreadyExists, "another submission")
}

func TestSubmitRun_ANoInputRequestNamingAnOrkflowAgainstAKeyWithInputIsStillAlreadyExists(t *testing.T) {
	h := newPeekHarness(t)
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
	must.OKf(t, err, "first submit")
	_, err = h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeAlreadyExists, "another submission")
}

func TestSubmitRun_ARunAgainByKeyAloneWhoseFirstStartIsAnotherFingerprintFallsThrough(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	_, binding := h.submitRunAgainFirst(t, "src", "k")
	h.archiveSourceReduced(t, "src", "hello_ork")
	h.starter.markForeign(binding.RunID)
	_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
	if err == nil || connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "cannot be run again") {
		t.Fatalf("idForeign retry = %v, want the source refusal, not the run", err)
	}
}

func TestSubmitRun_ARunAgainByKeyAloneAgainstAnUnstartedClaimOfAnotherSourceGetsTheSourceRefusal(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("srcA", "hello_ork")
	_ = h.strandRunAgain(t, "srcA", "k")
	// srcB is gone.
	_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "srcB", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeNotFound, `run "srcB" not found in namespace "default"`)
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v", h.starter.startedRuns())
	}
}

func TestSubmitRun_ARunAgainByKeyAloneNotYetStartedSaysSubmitAgainLater(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	_ = h.strandRunAgain(t, "src", "k")
	h.forgetSource("src")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeUnavailable, "has not started yet", "submit again under the same key later")
}

// A legacy v0.3.0 active slot is never joined or advanced by a new claim: a
// D4 run-again request under the key is held, naming no metadata and
// starting nothing.
func TestSubmitRun_ALegacyBindingHoldsTheKey(t *testing.T) {
	h := newPeekHarness(t)
	h.claimer.bind(h.key("k"), &orkstackv1.Run{Id: "ork-legacy", OrkflowName: "hello_ork",
		Status: orkstackv1.Status_STATUS_PENDING})
	// A D4-shaped request against a legacy binding is never answered by it.
	_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
	if connect.CodeOf(err) != connect.CodeUnavailable || !strings.Contains(err.Error(), "IDEMPOTENCY_KEY_HELD") ||
		!strings.Contains(err.Error(), "legacy claim") {
		t.Fatalf("legacy D4 retry = %v, want unavailable IDEMPOTENCY_KEY_HELD legacy claim", err)
	}
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v beside a legacy claim", h.starter.startedRuns())
	}
}

func TestSubmitRun_AClaimedKeyNotYetStartedStartsNothingAndSaysSubmitAgain(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	_ = h.strandRunAgain(t, "src", "k")
	h.archiveSourceReduced(t, "src", "hello_ork")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeUnavailable, "has not started yet", "submit again under the same key later")
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v", h.starter.startedRuns())
	}
}

func TestSubmitRun_AKeyThatCannotBeReadIsUnavailable(t *testing.T) {
	h := newPeekHarness(t)
	h.claimer.setHeadPrefixFailure(serviceerror.NewUnavailable("lookup down"))
	h.setDefaultHold(t, "operator hold")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeUnavailable, `idempotency key "k" could not be read`, "submit again under the same key")
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v", h.starter.startedRuns())
	}
}

func TestSubmitRun_AnInvalidKeyIsInvalidArgumentBeforeTheSourceCheck(t *testing.T) {
	h := newPeekHarness(t)
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "bad\xffkey",
		SourceRunId: "ork-nowhere"})
	requireRefusal(t, err, connect.CodeInvalidArgument, "not valid UTF-8")
	h.reader.mu.Lock()
	reads := h.reader.runStartCount
	h.reader.mu.Unlock()
	if reads != 0 {
		t.Fatalf("the source was read %d times; an invalid key must be refused first", reads)
	}
}

func TestSubmitRun_APeekAnswerHasNoTraceparent(t *testing.T) {
	h := newPeekHarness(t)
	first, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
	must.OKf(t, err, "first submit")
	h.reader.setRun(&orkstackv1.Run{Id: first.GetRun().GetId(), Namespace: "default", OrkflowName: "hello_ork",
		OrkflowVersion: "0.2.0", Status: orkstackv1.Status_STATUS_RUNNING,
		Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"})
	repeat, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
	must.OKf(t, err, "peek answer")
	if repeat.GetRun().GetTraceparent() != "" {
		t.Fatal("a peek answer carried a traceparent")
	}
	h.reader.mu.Lock()
	stored := h.reader.runs[first.GetRun().GetId()].GetTraceparent()
	h.reader.mu.Unlock()
	if stored == "" {
		t.Fatal("the test changed the stored run instead of a copy")
	}
}

func TestSourceCheck_ADatalessPayloadAgainstADroppedInputIsRefused(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	h.archiveSourceReduced(t, "src", "hello_ork")
	for name, msg := range map[string]*orkstackv1.SubmitRunRequest{
		"keyless": {OrkflowName: "hello_ork", SourceRunId: "src", Input: &orkstackv1.Payload{}},
		"keyed":   {OrkflowName: "hello_ork", SourceRunId: "src", Input: &orkstackv1.Payload{}, IdempotencyKey: "k2"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := h.submit(msg)
			requireRefusal(t, err, connect.CodeFailedPrecondition, "does not hold its input", "src")
		})
	}
}

func TestSubmitRun_AnEmptyObjectInputIsNotTheKeyOnlyShape(t *testing.T) {
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
	must.OKf(t, err, "first run again")
	h.archiveSourceReduced(t, "src", "hello_ork")
	_, err = h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
		Input: &orkstackv1.Payload{Data: &structpb.Struct{}}, IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeAlreadyExists, "another submission")
}

func TestSubmitRun_ARunAgainByKeyAloneWhosePeekFailsOnceIsNeverAlreadyExists(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  *orkstackv1.SubmitRunRequest
	}{
		{"key only", &orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"}},
		{"data-less payload", &orkstackv1.SubmitRunRequest{SourceRunId: "src", Input: &orkstackv1.Payload{}, IdempotencyKey: "k"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPeekHarness(t)
			h.seedSource("src", "hello_ork")
			first, _ := h.submitRunAgainFirst(t, "src", "k")
			h.archiveSourceReduced(t, "src", "hello_ork")
			h.claimer.setHeadPrefixFailure(serviceerror.NewUnavailable("lookup blip"))
			_, err := h.submit(tc.msg)
			requireRefusal(t, err, connect.CodeUnavailable, "could not be read", "SOURCE_INPUT_DROPPED")
			if connect.CodeOf(err) == connect.CodeAlreadyExists {
				t.Fatal("a failed peek reached ALREADY_EXISTS")
			}
			h.claimer.setHeadPrefixFailure(nil)
			got, err := h.submit(&orkstackv1.SubmitRunRequest{SourceRunId: "src", IdempotencyKey: "k"})
			must.OKf(t, err, "retry after the blip")
			if got.GetRun().GetId() != first.GetId() {
				t.Fatalf("answered %s, want %s", got.GetRun().GetId(), first.GetId())
			}
		})
	}
}

func TestSubmitRun_APersistentKeyReadFailureNamesTheRefusalBehindIt(t *testing.T) {
	h := newPeekHarness(t)
	h.setDefaultHold(t, "partner CI loop")
	h.claimer.setHeadPrefixFailure(serviceerror.NewUnavailable("lookup blip"))
	_, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"})
	requireRefusal(t, err, connect.CodeUnavailable, `idempotency key "k" could not be read`,
		"submit again under the same key", "it would also be refused now", "NAMESPACE_HELD")
	found := false
	for _, f := range h.peekFailures() {
		if f.stage == "head" && f.verdict != "" {
			found = true
		}
	}
	if !found {
		t.Fatalf("peek failures = %v, want the lookup stage counted", h.peekFailures())
	}
}

// The read-then-start time fence is gone: a claimed id whose claim is still
// active near its TTL is admitted and started through the claim execution's
// per-attempt admission, never refused by a clock margin.
func TestSubmitRun_AClaimedIdNearItsTTLIsAdmittedAndStarted(t *testing.T) {
	h := newPeekHarness(t)
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"}
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding submit = %v", err)
	}
	claim := h.binding(t, "k")
	h.claimer.lifeOf = func(string, time.Time) (time.Time, time.Time, time.Time, error) {
		// Within the old fence margin (2*submitWorkBound) of earliestFree.
		return h.now, h.now.Add(30 * time.Second), h.now.Add(32 * time.Minute), nil
	}
	resp, err := h.submit(msg)
	must.OKf(t, err, "retry of an active claim")
	if resp.GetRun().GetId() != claim.RunID {
		t.Fatalf("answered %s, want the claimed %s", resp.GetRun().GetId(), claim.RunID)
	}
	if started := h.starter.startedRuns(); len(started) != 1 || started[0] != claim.RunID {
		t.Fatalf("started %v, want [%s]", started, claim.RunID)
	}
}

// A claim whose life cannot be read refuses INTERNAL CLAIM_LIFE_UNREADABLE
// rather than guessing, and starts nothing.
func TestSubmitRun_AnUnreadableClaimLifeStartsNothing(t *testing.T) {
	h := newPeekHarness(t)
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"}
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding submit = %v", err)
	}
	h.claimer.clearPendingStarts(h.key("k"))
	h.setDefaultHold(t, "partner CI loop")
	h.claimer.lifeOf = func(string, time.Time) (time.Time, time.Time, time.Time, error) {
		return time.Time{}, time.Time{}, time.Time{}, fmt.Errorf("%w: no timeout", engine.ErrClaimLifeUnreadable)
	}
	_, err := h.submit(msg)
	requireRefusal(t, err, connect.CodeInternal, engine.ClaimLifeUnreadableCode)
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v, want no StartRun", h.starter.startedRuns())
	}
}

// endedClaimC1 stands in for a cluster where the claim execution a head slot
// names has ended while the slot still reads active. It fakes the exact
// execution's life read ending on demand, which a real claim cannot be made to
// do at a chosen instant in a unit test.
type endedClaimC1 struct {
	*sharedClaimer
	c1    string
	asked []string
}

func (c *endedClaimC1) QueryClaimLife(ctx context.Context, workflowID, execution string) (engine.ClaimLife, error) {
	c.mu.Lock()
	c.asked = append(c.asked, execution)
	c.mu.Unlock()
	if execution == c.c1 {
		return engine.ClaimLife{}, engine.ErrClaimEnded
	}
	return c.sharedClaimer.QueryClaimLife(ctx, workflowID, execution)
}

// The claim path observes an ended claim execution through the head slot,
// poisons and retires the slot before refusing, and never starts it.
func TestSubmitRun_AnEndedClaimSlotIsPoisonedBeforeItRefuses(t *testing.T) {
	var ended *endedClaimC1
	h := newPeekHarness(t, func(c *api.Config, h *peekHarness) {
		ended = &endedClaimC1{sharedClaimer: h.claimer}
		c.Idempotency = ended
	})
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"}
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding submit = %v", err)
	}
	h.claimer.clearPendingStarts(h.key("k"))
	c1 := h.binding(t, "k")
	if c1.Execution == "" {
		t.Fatal("the claim stub returned no execution")
	}
	ended.c1 = c1.Execution
	_, err := h.submit(msg)
	requireRefusal(t, err, connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_RETIRED")
	if len(ended.asked) == 0 || ended.asked[len(ended.asked)-1] != c1.Execution {
		t.Fatalf("QueryClaimLife asked about %v, want the slot's execution %q", ended.asked, c1.Execution)
	}
	if len(h.starter.startedRuns()) != 0 {
		t.Fatalf("started %v, want no StartRun", h.starter.startedRuns())
	}
	head, _, gerr := h.claimer.headStore.GetHead(context.Background(), claimHeadKeyOf(t, h.key("k")))
	must.OKf(t, gerr, "read head")
	if head.State != artifacts.ClaimHeadStateRetired {
		t.Fatalf("head state = %q, want retired after the claim path observed the ended execution", head.State)
	}
	if slot := head.Slot(artifacts.ClaimSlotShared); slot == nil || slot.SlotState != artifacts.ClaimSlotStatePoisoned {
		t.Fatalf("shared slot = %+v, want poisoned", slot)
	}
}

func TestSubmitRun_TheSameKeyAfterItsClaimEndsGetsThePlainRefusal(t *testing.T) {
	h := newPeekHarness(t)
	msg := &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", IdempotencyKey: "k"}
	h.starter.next(startScript{land: false, err: serviceerror.NewUnavailable("frontend gone")})
	if _, err := h.submit(msg); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("stranding submit = %v", err)
	}
	h.claimer.clearPendingStarts(h.key("k"))
	h.setDefaultHold(t, "partner CI loop")
	// The stub fakes a claim whose execution ended between the peek's lookup
	// and its life read: ClaimLifeOf reports ErrClaimEnded.
	h.claimer.lifeOf = func(string, time.Time) (time.Time, time.Time, time.Time, error) {
		return time.Time{}, time.Time{}, time.Time{}, engine.ErrClaimEnded
	}
	_, err := h.submit(msg)
	requireRefusal(t, err, connect.CodeFailedPrecondition, "partner CI loop")
	if strings.Contains(err.Error(), "idempotency key") {
		t.Fatalf("the plain refusal named the key: %v", err)
	}
}

func TestSubmitRun_AKeyedRetryOnAnotherReplicaIsAnswered(t *testing.T) {
	// Two replicas sharing the claimer's cluster, an archive and their own
	// readers: A starts the run, B answers the retry.
	h := newPeekHarness(t)
	h.seedSource("src", "hello_ork")
	first, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
	must.OKf(t, err, "submit on A")
	// B has the same claimer, archive and cluster (through the starter), and
	// none of A's run store.
	hB := newPeekHarness(t, func(c *api.Config, b *peekHarness) {
		c.Idempotency = h.claimer
		c.Archive = h.archive
		c.Runs = engine.NewRunStore()
		c.Starter = h.starter
		b.reader = h.reader
		c.Reader = &peekReader{fakeReader: h.reader, firstStart: h.starter.FirstStart}
	})
	got, err := hB.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork", SourceRunId: "src",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "k"})
	must.OKf(t, err, "repeat on B")
	if got.GetRun().GetId() != first.GetRun().GetId() || len(h.starter.startedRuns()) != 1 {
		t.Fatalf("B answered %s, started %v; want %s", got.GetRun().GetId(), h.starter.startedRuns(), first.GetRun().GetId())
	}
}

func TestSubmitRun_AKeyedRetryIsAnsweredWhileTheNamespaceIsHeld(t *testing.T) {
	t.Run("hold", func(t *testing.T) {
		f := newAdmissionFixture(t)
		first, err := f.submit("order-42", false)
		must.OKf(t, err, "first keyed submit")
		f.hold(t, heldReason)
		repeat, err := f.submit("order-42", false)
		must.OKf(t, err, "keyed retry under a hold")
		if repeat.GetId() != first.GetId() || len(f.starter.startedRuns()) != 1 {
			t.Fatalf("answered %s, started %v; want %s", repeat.GetId(), f.starter.startedRuns(), first.GetId())
		}
	})
	t.Run("max_running", func(t *testing.T) {
		f := newAdmissionFixture(t)
		first, err := f.submit("order-42", false)
		must.OKf(t, err, "first keyed submit")
		f.setCap(t, 1)
		repeat, err := f.submit("order-42", false)
		must.OKf(t, err, "keyed retry at max_running")
		if repeat.GetId() != first.GetId() || len(f.starter.startedRuns()) != 1 {
			t.Fatalf("answered %s, started %v; want %s", repeat.GetId(), f.starter.startedRuns(), first.GetId())
		}
		if _, err := f.submit("order-43", false); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("a new key at max_running = %v, want FailedPrecondition", err)
		}
	})
	t.Run("budget", func(t *testing.T) {
		f := newBudgetFixture(t, 0)
		f.setBudget(t, 10, true)
		first, err := f.submit("order-42", false)
		must.OKf(t, err, "first keyed submit")
		f.spend(t, 12)
		repeat, err := f.submit("order-42", false)
		must.OKf(t, err, "keyed retry over budget")
		if repeat.GetId() != first.GetId() || len(f.starter.startedRuns()) != 1 {
			t.Fatalf("answered %s, started %v; want %s", repeat.GetId(), f.starter.startedRuns(), first.GetId())
		}
	})
	t.Run("concurrency refuse", func(t *testing.T) {
		gate := engine.GateID("default", "", "db:staging")
		conc := &fakeConcReader{lines: map[string]engine.GateLine{}}
		starter := &concStarter{fakeStarter: &fakeStarter{}, indexed: true}
		claimer := newSharedClaimer()
		reader := &fakeReader{runs: map[string]*orkstackv1.Run{}}
		svc := api.NewService(api.Config{Orkflows: engine.NewMemoryOrkflowStore(), Starter: starter,
			Capabilities: &fakeCapabilities{}, ConcurrencyReader: conc, Idempotency: claimer,
			Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
			Reader: &peekReader{fakeReader: reader, firstStart: starter.FirstStart}})
		must.OK(t, applyDoc(t, svc, limitedYAML(templatedLimit+"\n  on_limit: refuse\n  max_queued: 1")))
		submit := func() (*orkstackv1.Run, error) {
			resp, err := svc.SubmitRun(context.Background(), connect.NewRequest(&orkstackv1.SubmitRunRequest{
				OrkflowName: "migrate", IdempotencyKey: "order-9",
				Input: &orkstackv1.Payload{Data: peekStruct(t, map[string]any{"env": "staging"})}}))
			if err != nil {
				return nil, err
			}
			return resp.Msg.GetRun(), nil
		}
		first, err := submit()
		must.OKf(t, err, "first submit")
		conc.mu.Lock()
		conc.lines[gate] = engine.GateLine{Present: true, Holders: 2, Queued: 0, HolderRuns: []string{"ork-a", "ork-b"}}
		conc.mu.Unlock()
		repeat, err := submit()
		must.OKf(t, err, "keyed retry at a full concurrency key")
		if repeat.GetId() != first.GetId() || len(starter.startedRuns()) != 1 {
			t.Fatalf("answered %s, started %v; want %s", repeat.GetId(), starter.startedRuns(), first.GetId())
		}
	})
}

func peekStruct(t *testing.T, m map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(m)
	must.OKf(t, err, "NewStruct")
	return s
}

// inMode puts h's service into an access mode with the same policy the
// keyed-deployment tests use: alice reads and submits, nina submits only.
func (h *peekHarness) inMode(t *testing.T, mode string, modes *artifacts.ModeStore, now time.Time) {
	t.Helper()
	if mode == authn.ModeAsserted {
		h.svc.SetAccessForTest(nil)
		return
	}
	store := artifacts.NewAccessStoreOn(artifacts.NewMemoryCAS())
	if _, err := store.Write(context.Background(), &orkstackv1.AccessDocument{SchemaVersion: 1,
		Roles: []*orkstackv1.Role{{Name: "submits", Permissions: []string{string(authz.PermRunSubmit)}}},
		Bindings: []*orkstackv1.Binding{
			{Name: "alice", Role: authz.RoleOperator, Scope: "deployment", Subjects: []string{keyAlice}},
			{Name: "nina", Role: "submits", Scope: "deployment", Subjects: []string{keyNina}},
		}}, nil, artifacts.AccessWrite{At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	guard := &api.ModeGuard{Store: modes, Mode: mode, ClaimTTL: time.Hour, Now: func() time.Time { return now }}
	if err := guard.Boot(context.Background()); err != nil {
		t.Fatalf("boot in %s: %v", mode, err)
	}
	h.svc.SetAccessForTest(&api.AccessControl{Mode: mode, ModeRecord: guard, Policies: api.NewPolicyCache(store, api.PolicyCacheOptions{})})
}

func TestSubmitRun_ASharedClaimIsCheckedOnlyAtTheOtherSharedCoordinate(t *testing.T) {
	h := newPeekHarness(t)
	modes := artifacts.NewModeStoreOn(artifacts.NewMemoryCAS())
	now := time.Now()
	h.inMode(t, authn.ModeAsserted, modes, now)
	first, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "nightly"})
	must.OKf(t, err, "asserted submit")
	h.inMode(t, authn.ModeAsserted, modes, now) // no change; a shared claim stands
	// Under enforce alice may read and is answered; nina only submits and is
	// refused at the other (shared) coordinate.
	h.inMode(t, authn.ModeEnforce, modes, now)
	alice := asKeyCaller(authn.ModeEnforce, keyAlice)
	if got, err := h.submitAs(alice, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "nightly"}); err != nil || got.GetRun().GetId() != first.GetRun().GetId() {
		t.Fatalf("alice's shared retry = %v / %v, want %s", got.GetRun().GetId(), err, first.GetRun().GetId())
	}
	nina := asKeyCaller(authn.ModeEnforce, keyNina)
	if _, err := h.submitAs(nina, &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "nightly"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("nina's shared retry = %v, want permission_denied", err)
	}
	// In observe the shared coordinate is the caller's own, so it is not
	// checked: nina, who still may not read, is answered the namespace's claim.
	rec, etag, err := modes.Get(context.Background())
	must.OKf(t, err, "mode record")
	rec.LeftEnforceAt = now
	rec.Mode = artifacts.AuthModeObserve
	_, err = modes.Put(context.Background(), rec, artifacts.PutConditions{IfMatch: etag})
	must.OKf(t, err, "lower mode record")
	h.inMode(t, authn.ModeObserve, modes, now)
	got, err := h.submitAs(asKeyCaller(authn.ModeObserve, keyNina), &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "nightly"})
	must.OKf(t, err, "observe shared retry")
	if got.GetRun().GetId() != first.GetRun().GetId() {
		t.Fatalf("observe answered %s, want %s", got.GetRun().GetId(), first.GetRun().GetId())
	}
	if started := h.starter.startedRuns(); len(started) != 1 {
		t.Fatalf("started %v, want only the first", started)
	}
}

func (h *peekHarness) submitAs(ctx context.Context, msg *orkstackv1.SubmitRunRequest) (*orkstackv1.SubmitRunResponse, error) {
	resp, err := h.svc.SubmitRun(ctx, connect.NewRequest(msg))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func TestSubmitRun_AnotherPrincipalsSharedClaimIsNotAnswered(t *testing.T) {
	h := newPeekHarness(t)
	modes := artifacts.NewModeStoreOn(artifacts.NewMemoryCAS())
	now := time.Now()
	h.inMode(t, authn.ModeAsserted, modes, now)
	if _, err := h.submit(&orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "nightly"}); err != nil {
		t.Fatalf("asserted submit = %v", err)
	}
	h.inMode(t, authn.ModeEnforce, modes, now)
	_, err := h.submitAs(asKeyCaller(authn.ModeEnforce, keyNina), &orkstackv1.SubmitRunRequest{OrkflowName: "hello_ork",
		Input: inputURL(t, "https://a.example"), IdempotencyKey: "nightly"})
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("another principal's shared claim = %v, want permission_denied", err)
	}
	if len(h.starter.startedRuns()) != 1 {
		t.Fatalf("started %v, want only the first", h.starter.startedRuns())
	}
}
