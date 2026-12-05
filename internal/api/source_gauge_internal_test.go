package api

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// readsByID answers StatusRead with each source's own read.
type readsByID map[string]engine.SourceStatusRead

func (r readsByID) StatusRead(_ context.Context, id string) (engine.SourceStatusRead, error) {
	return r[id], nil
}

// countedPools answers whether a source host polls, counting the asks.
type countedPools struct {
	asked   atomic.Int32
	polling bool
}

func (p *countedPools) ObservePool(context.Context, string) (engine.PoolLiveness, error) {
	return engine.PoolLiveness{}, nil
}

func (p *countedPools) PollingOrkers(context.Context, string) ([]engine.OrkerPresence, error) {
	p.asked.Add(1)
	if !p.polling {
		return nil, nil
	}
	return []engine.OrkerPresence{{Identity: "orker-a"}}, nil
}

// countedReleases answers the releases, counting the asks; nothing else of
// a release cluster is asked here.
type countedReleases struct {
	engine.ReleaseCluster
	obs   engine.ReleaseObservation
	asked atomic.Int32
}

func (r *countedReleases) ObserveReleases(context.Context) (engine.ReleaseObservation, error) {
	r.asked.Add(1)
	return r.obs, nil
}

// gaugeWorld is a service whose sources may run, each read from reads, on a
// deployment whose current release is v2 and whose release r1 still has an
// engine.
func gaugeWorld(reads readsByID) (*Service, *countedPools, *countedReleases, *atomic.Int32) {
	pools := &countedPools{polling: true}
	rel := &countedReleases{}
	rel.obs = engine.ReleaseObservation{Routing: engine.Routing{Current: "v2"}, EngineReplicas: map[string]int{"r1": 1, "v2": 1}}
	var confirms atomic.Int32
	s := &Service{logger: slog.New(slog.DiscardHandler), now: func() time.Time { return statusNow },
		eventSourceSettings: eventsources.Settings{Enabled: true}, system: SystemInfo{BuildID: "v2"},
		access: &AccessControl{Mode: authn.ModeEnforce}, router: engine.NewSingleRouter(engine.Binding{Pools: pools}),
		releases: rel, sourceStatusOf: reads,
		sourceConfirms: func(context.Context, artifacts.InstanceAttempt) (artifacts.ConfirmRecord, bool, error) {
			confirms.Add(1)
			return artifacts.ConfirmRecord{}, true, nil
		}}
	return s, pools, rel, &confirms
}

// gaugeSource is a source document of the default namespace.
func gaugeSource(id, name string, edit func(*orkstackv1.EventSource)) *orkstackv1.EventSource {
	src := &orkstackv1.EventSource{Id: id, Namespace: "default", Name: name, Uses: "ghcr.io/acme/source:1"}
	if edit != nil {
		edit(src)
	}
	return src
}

// The gauge's state of every source is the state a person's read of it
// shows, from the same describe: for a consuming source, one whose revision
// failed, one whose new revision waits for a host, one being started, one on
// a release no longer routed to, one whose release has no engine left, a
// paused one and one whose describe could not be read. The one exception is
// ACCEPT_FAILING, which the gauge does not read (GaugeStates): a person's
// read says WAITING where the gauge says active.
func TestGaugeStates_DeriveWhatAStatusReadShows(t *testing.T) {
	failed := statusRead()
	failed.Carry.Target = &eventsource.Spec{Revision: 4, Digest: "d4", Queue: "ork-source-main"}
	failed.Carry.Failed = &eventsource.FailedSpec{Spec: *failed.Carry.Target, Reason: "CONFIG_INVALID", At: statusNow.Add(-time.Hour)}
	waiting := statusRead()
	waiting.Carry.Target = &eventsource.Spec{Revision: 5, Digest: "d5", Queue: "ork-source-main"}
	slot := waiting.Now.Slots[0]
	slot.Replacement = &eventsource.SlotEpoch{Epoch: 7, Digest: "d5"}
	waiting.Now.Slots = map[int32]eventsource.SlotMemo{0: slot, 1: waiting.Now.Slots[1]}
	waiting.Activities = append(waiting.Activities, engine.SourceActivityRead{Index: 0, Epoch: 7, Attempt: 1, ScheduledAt: statusNow.Add(-2 * time.Minute)})
	onV2 := statusRead()
	onV2.Release = "v2"
	gone := statusRead()
	gone.Release = "r0"

	reads := readsByID{"evs-1": statusRead(), "evs-2": failed, "evs-3": waiting, "evs-4": {}, "evs-5": onV2, "evs-6": gone}
	s, _, _, _ := gaugeWorld(reads)
	paused := gaugeSource("evs-7", "paused", func(s *orkstackv1.EventSource) { s.Pause = &orkstackv1.EventSourcePause{Reason: "by hand"} })
	var sources []engine.PassSource
	for _, id := range []string{"evs-1", "evs-2", "evs-3", "evs-4", "evs-5", "evs-6"} {
		sources = append(sources, engine.PassSource{Document: gaugeSource(id, id, nil), Read: reads[id]})
	}
	sources = append(sources, engine.PassSource{Document: paused}, engine.PassSource{Document: gaugeSource("evs-8", "unread", nil), ReadFailed: true})
	reads["evs-8"] = engine.SourceStatusRead{}

	got, err := s.GaugeStates(t.Context(), sources)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Sources) != len(sources) {
		t.Fatalf("%d states for %d sources", len(got.Sources), len(sources))
	}
	for i, ps := range sources {
		want := gaugeStates[s.sourceStatus(t.Context(), ps.Document).GetState()]
		if ps.ReadFailed {
			// A person's read makes its own describe; the walk's could not be read.
			want = telemetry.ESStateStarting
		}
		if g := got.Sources[i]; g.State != want || g.Namespace != "default" || g.Name != ps.Document.GetName() || g.Uses != ps.Document.GetUses() {
			t.Errorf("%s: the gauge says %+v; a status read says %q", ps.Document.GetId(), g, want)
		}
	}
	if got.Sources[0].State != telemetry.ESStateActive || got.Sources[6].State != telemetry.ESStatePaused {
		t.Fatalf("the consuming and the paused source: %+v", got.Sources)
	}

	// The one exception: accepts that fail.
	s.sourceReceipts = receiptsOf{keys: []artifacts.ReceiptKeyFacts{{Key: "k", Taken: statusNow.Add(-time.Minute), Outcome: artifacts.ReceiptReleased}},
		body: map[string]*orkstackv1.Receipt{"k": {Reason: eventsources.ReasonMessageReleasedAcceptFailing, Cause: "outage"}}}
	if st := s.sourceStatus(t.Context(), sources[0].Document); st.GetReason() != eventsources.ReasonAcceptFailing {
		t.Fatalf("a person's read: %v", st)
	}
	again, err := s.GaugeStates(t.Context(), sources[:1])
	if err != nil {
		t.Fatal(err)
	}
	if again.Sources[0].State != telemetry.ESStateActive {
		t.Errorf("the gauge read the receipts: %+v", again.Sources[0])
	}
}

// Why each source's instances are not what its document asks for: a source
// counts once for each why that is so of it, and every why is reported, 0
// included. A delete's mark counts after ten minutes, and only while its
// workflow is open; a deleted source's document that came back counts as
// such; a deleting source is in no state.
func TestGaugeStates_CountWhyNothingIsApplied(t *testing.T) {
	failed := statusRead()
	failed.Carry.Target = &eventsource.Spec{Revision: 4, Digest: "d4", Queue: "ork-source-main"}
	failed.Carry.Failed = &eventsource.FailedSpec{Spec: *failed.Carry.Target, Reason: "CONFIG_INVALID"}
	waitFor := func(retrying bool) engine.SourceStatusRead {
		r := statusRead()
		r.Release = "v2"
		r.Carry.Target = &eventsource.Spec{Revision: 5, Digest: "d5", Queue: "ork-source-main"}
		slot := r.Now.Slots[0]
		slot.Replacement = &eventsource.SlotEpoch{Epoch: 7, Digest: "d5"}
		r.Now.Slots = map[int32]eventsource.SlotMemo{0: slot, 1: r.Now.Slots[1]}
		r.Activities = append(r.Activities, engine.SourceActivityRead{Index: 0, Epoch: 7, Attempt: 2, Retrying: retrying,
			NextAttemptAt: statusNow.Add(time.Minute), ScheduledAt: statusNow.Add(-2 * time.Minute)})
		return r
	}
	gone := statusRead()
	gone.Release = "r0"
	deleting := func(ago time.Duration) func(*orkstackv1.EventSource) {
		return func(s *orkstackv1.EventSource) { s.DeletingSince = timestamppb.New(statusNow.Add(-ago)) }
	}
	open := engine.SourceStatusRead{Found: true, Open: true}
	reads := readsByID{"evs-1": failed, "evs-2": waitFor(false), "evs-3": waitFor(true), "evs-4": {}, "evs-5": statusRead(), "evs-6": gone}
	s, _, _, _ := gaugeWorld(reads)
	sources := []engine.PassSource{
		{Document: gaugeSource("evs-1", "failed", nil), Read: reads["evs-1"]},
		{Document: gaugeSource("evs-2", "room", nil), Read: reads["evs-2"]},
		{Document: gaugeSource("evs-3", "retrying", nil), Read: reads["evs-3"]},
		{Document: gaugeSource("evs-4", "starting", nil), Read: reads["evs-4"]},
		{Document: gaugeSource("evs-5", "old-release", nil), Read: reads["evs-5"]},
		{Document: gaugeSource("evs-6", "blocked", nil), Read: reads["evs-6"]},
		{Document: gaugeSource("evs-7", "deleting", deleting(11*time.Minute)), Read: open},
		{Document: gaugeSource("evs-8", "just-deleted", deleting(9*time.Minute)), Read: open},
		{Document: gaugeSource("evs-9", "deleted-ended", deleting(time.Hour))},
		{Document: gaugeSource("evs-a", "came-back", nil), DeletedCopy: true},
	}
	got, err := s.GaugeStates(t.Context(), sources)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{
		telemetry.ESUnappliedRevisionFailed: 1, telemetry.ESUnappliedWaitingForRoom: 1, telemetry.ESUnappliedRetrying: 1,
		// evs-4, and evs-a, which has no workflow either.
		telemetry.ESUnappliedNotConverged: 2,
		// evs-1 and evs-5 run on r1, which is not routed to; evs-6 on r0,
		// which has no engine left.
		telemetry.ESUnappliedHandoverPending: 2, telemetry.ESUnappliedBlocked: 1,
		telemetry.ESUnappliedDeleting: 1, telemetry.ESUnappliedDeletedReappeared: 1,
	}
	if !maps.Equal(got.Unapplied, want) {
		t.Errorf("unapplied %v, want %v", got.Unapplied, want)
	}
	for _, i := range []int{6, 7, 8} {
		if got.Sources[i].State != "" {
			t.Errorf("%s is being deleted and is in state %q", got.Sources[i].Name, got.Sources[i].State)
		}
	}

	// Nothing to say is every why at 0.
	none, err := s.GaugeStates(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(none.Unapplied) != len(telemetry.ESUnappliedWhys) {
		t.Errorf("unapplied %v: every why is reported", none.Unapplied)
	}
	for why, n := range none.Unapplied {
		if n != 0 {
			t.Errorf("%s = %d with no source", why, n)
		}
	}
}

// One derivation asks whether a source host polls once for each namespace's
// pool and reads the releases once, however many sources; an attempt seen
// confirmed is not read again by a later one. One whose context ended
// reports nothing.
func TestGaugeStates_ReadEachThingOnce(t *testing.T) {
	reads := readsByID{}
	var sources []engine.PassSource
	for _, id := range []string{"evs-1", "evs-2", "evs-3"} {
		reads[id] = statusRead()
		sources = append(sources, engine.PassSource{Document: gaugeSource(id, id, nil), Read: reads[id]})
	}
	s, pools, rel, confirms := gaugeWorld(reads)
	if _, err := s.GaugeStates(t.Context(), sources); err != nil {
		t.Fatal(err)
	}
	if pools.asked.Load() != 1 || rel.asked.Load() != 1 || confirms.Load() != 3 {
		t.Fatalf("one derivation of three sources asked the pool %d times, the releases %d and the confirms %d; want 1, 1, 3",
			pools.asked.Load(), rel.asked.Load(), confirms.Load())
	}
	if _, err := s.GaugeStates(t.Context(), sources); err != nil {
		t.Fatal(err)
	}
	if confirms.Load() != 3 {
		t.Errorf("a second derivation read %d confirm records again", confirms.Load()-3)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := s.GaugeStates(ctx, sources); err == nil || got.Sources != nil {
		t.Errorf("a derivation whose context ended reported %+v, %v", got, err)
	}
}

// Every state a person's read can show is either a state of the gauge or one
// it leaves out on purpose, so a new state is never dropped unseen: HELD is
// deferred until something derives it (events/09 §3), DISABLED and DELETING
// are in no series, UNSPECIFIED is none.
func TestGaugeStates_EveryStateIsMappedOrLeftOut(t *testing.T) {
	leftOut := map[orkstackv1.EventSourceState]bool{
		orkstackv1.EventSourceState_EVENT_SOURCE_STATE_UNSPECIFIED: true,
		orkstackv1.EventSourceState_EVENT_SOURCE_STATE_HELD:        true,
		orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DISABLED:    true,
		orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DELETING:    true,
	}
	var mapped []string
	for n := range orkstackv1.EventSourceState_name {
		st := orkstackv1.EventSourceState(n)
		label, ok := gaugeStates[st]
		switch {
		case ok == leftOut[st]:
			t.Errorf("%s is neither a gauge state nor left out on purpose (or is both)", st)
		case ok:
			mapped = append(mapped, label)
		}
	}
	if !slices.Equal(slices.Sorted(slices.Values(mapped)), slices.Sorted(slices.Values(telemetry.ESStates))) {
		t.Errorf("the mapped states %v are not the gauge's closed set %v", mapped, telemetry.ESStates)
	}
}

// A service that cannot read confirm records says each running source is
// starting, as a person's read of it does, and counts it as nothing but that.
func TestGaugeStates_NoConfirmReader(t *testing.T) {
	reads := readsByID{"evs-1": statusRead()}
	s, _, _, _ := gaugeWorld(reads)
	s.sourceConfirms = nil
	src := gaugeSource("evs-1", "orders", nil)
	got, err := s.GaugeStates(t.Context(), []engine.PassSource{{Document: src, Read: reads["evs-1"]}})
	if err != nil {
		t.Fatal(err)
	}
	want := gaugeStates[s.sourceStatus(t.Context(), src).GetState()]
	if got.Sources[0].State != want || want != telemetry.ESStateStarting {
		t.Errorf("the gauge says %q, a status read %q; want starting", got.Sources[0].State, want)
	}
	for why, n := range got.Unapplied {
		if n != 0 {
			t.Errorf("%s = %d for a source whose runner cannot be read", why, n)
		}
	}
}
