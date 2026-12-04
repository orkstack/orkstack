package telemetry

import (
	"slices"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/internal/testsupport/metriccatalog"
)

const (
	esNamespace = "payments"
	esName      = "orders"
)

// esInstrument is one row of events/09 §2 and §2.1 the Orker measures.
type esInstrument struct {
	name, method, unit, prom string
	labels                   []string
	twin                     bool
}

var (
	esN = []string{AttrNamespace, AttrESName, AttrESImage}
	esP = []string{AttrESImage}
)

func labelsOfRow(base []string, more ...string) []string { return append(slices.Clone(base), more...) }

// esContract is the Orker's half of the metric contract, spelled as the
// contract spells it (names, kinds, units, labels, and the Prometheus series
// events/09 §3.1 gives).
var esContract = []esInstrument{
	{EventSourceMessagesMetric, "Int64Counter", "{message}", "ork_event_source_messages_total", labelsOfRow(esN, AttrESOutcome, AttrESReason, AttrESCause), false},
	{EventSourceAcceptDurationMetric, "Float64Histogram", "s", "ork_event_source_accept_duration_seconds_bucket", labelsOfRow(esN, AttrESOutcome), false},
	{EventSourceMessageAgeMetric, "Float64Histogram", "s", "ork_event_source_message_age_seconds_bucket", esN, false},
	{EventSourceMessageSizeMetric, "Int64Histogram", "By", "ork_event_source_message_size_bytes_bucket", esN, false},
	{EventSourceInFlightMetric, "Int64UpDownCounter", "{message}", "ork_event_source_in_flight", labelsOfRow(esN, AttrESPhase), false},
	{EventSourceOldestInFlightMetric, "Float64ObservableGauge", "s", "ork_event_source_oldest_in_flight_seconds", esN, false},
	{EventSourceWaitsMetric, "Int64Counter", "{wait}", "ork_event_source_waits_total", labelsOfRow(esN, AttrESWaitCause), false},
	{EventSourceWaitDurationMetric, "Float64Histogram", "s", "ork_event_source_wait_duration_seconds_bucket", labelsOfRow(esN, AttrESWaitCause), false},
	{EventSourceRecurrencesMetric, "Int64Counter", "{recurrence}", "ork_event_source_recurrences_total", labelsOfRow(esN, AttrESWaitCause), false},
	{EventSourceProbesMetric, "Int64Counter", "{probe}", "ork_event_source_probes_total", labelsOfRow(esN, AttrESProbeResult), false},
	{EventSourceThrottledMetric, "Int64Counter", "{poll}", "ork_event_source_throttled_total", esN, false},
	{EventSourceLeasesLostMetric, "Int64Counter", "{message}", "ork_event_source_leases_lost_total", labelsOfRow(esN, AttrESLeaseLost), false},
	{EventSourceErrorsMetric, "Int64Counter", "{error}", "ork_event_source_errors_total", labelsOfRow(esN, AttrESErrorKind), false},
	{EventSourceLanesWedgedMetric, "Int64ObservableGauge", "{lane}", "ork_event_source_lanes_wedged", esN, false},
	{EventSourceConfirmAgeMetric, "Float64ObservableGauge", "s", "ork_event_source_confirm_age_seconds", esN, false},
	{EventSourceLogsDroppedMetric, "Int64Counter", "By", "ork_event_source_logs_dropped_bytes_total", esN, false},
	{EventSourceBufferDroppedMetric, "Int64Counter", "{message}", "ork_event_source_buffer_dropped_total", labelsOfRow(esN, AttrESBufferWhen), false},
	{EventSourceConsumersMetric, "Int64ObservableGauge", "{consumer}", "ork_event_source_consumers", esN, false},
	{EventSourceReceiveLastSuccessMetric, "Float64ObservableGauge", "s", "ork_event_source_receive_last_success_seconds", esN, false},
	{EventSourceInstanceEndsMetric, "Int64Counter", "{attempt}", "ork_event_source_instance_ends_total", labelsOfRow(esN, AttrESInstanceEnd), false},
	{EventSourceBacklogMessagesMetric, "Int64ObservableGauge", "{message}", "ork_event_source_backlog_messages", esN, false},
	{EventSourceBacklogUnackedMetric, "Int64ObservableGauge", "{message}", "ork_event_source_backlog_unacknowledged", esN, false},
	{EventSourceBacklogRedeliveredMetric, "Int64ObservableGauge", "{message}", "ork_event_source_backlog_redelivered", esN, false},
	{EventSourceDeadLetterMetric, "Int64ObservableGauge", "{message}", "ork_event_source_dead_letter_messages", esN, false},
	{EventSourceReceiptsMetric, "Int64Counter", "{record}", "ork_event_source_receipts_total", []string{AttrESReceiptResult}, true},

	{DeploymentEventSourceMessagesMetric, "Int64Counter", "{message}", "ork_deployment_event_source_messages_total", labelsOfRow(esP, AttrESOutcome, AttrESReason, AttrESCause), true},
	{DeploymentEventSourceErrorsMetric, "Int64Counter", "{error}", "ork_deployment_event_source_errors_total", labelsOfRow(esP, AttrESErrorKind), true},
	{DeploymentEventSourceRecurrencesMetric, "Int64Counter", "{recurrence}", "ork_deployment_event_source_recurrences_total", labelsOfRow(esP, AttrESWaitCause), true},
	{DeploymentEventSourceInstanceEndsMetric, "Int64Counter", "{attempt}", "ork_deployment_event_source_instance_ends_total", labelsOfRow(esP, AttrESInstanceEnd, AttrPool), true},
	{DeploymentEventSourceDeadLetterMetric, "Int64ObservableGauge", "{message}", "ork_deployment_event_source_dead_letter_messages", esP, true},
	{DeploymentEventSourceConsumersMetric, "Int64ObservableGauge", "{consumer}", "ork_deployment_event_source_consumers", labelsOfRow(esP, AttrPool), true},
	{DeploymentEventSourceOldestMetric, "Float64ObservableGauge", "s", "ork_deployment_event_source_oldest_in_flight_seconds", esP, true},
	{DeploymentEventSourceLanesWedgedMetric, "Int64ObservableGauge", "{lane}", "ork_deployment_event_source_lanes_wedged", labelsOfRow(esP, AttrPool), true},
	{DeploymentEventSourceConfirmAgeMetric, "Float64ObservableGauge", "s", "ork_deployment_event_source_confirm_age_seconds", []string{AttrPool}, true},
	{DeploymentEventSourceStalestAgeMetric, "Float64ObservableGauge", "s", "ork_deployment_event_source_receive_stalest_age_seconds", esP, true},
}

type esRig struct {
	obs               *SourceObserver
	defRead, teamRead *sdkmetric.ManualReader
}

func newESRig(t *testing.T) esRig {
	t.Helper()
	def, _, defRead := newObserverProviders(t)
	team, _, teamRead := newObserverProviders(t)
	return esRig{obs: NewSourceObserver(newSinksForTest(def, map[string]*Providers{"team": team}), discardLogger()), defRead: defRead, teamRead: teamRead}
}

func (r esRig) instance(pool string) sourcehost.InstanceMetrics {
	return r.obs.Instance(sourcehost.Binding{Namespace: esNamespace, Name: esName, Pool: pool})
}

func (r esRig) routed(pool string) sourcehost.InstanceMetrics {
	m := r.instance(pool)
	m.Route(&orkstackv1.TelemetrySelection{Sink: "team"}, "")
	return m
}

func pointsOf(t *testing.T, reader *sdkmetric.ManualReader) map[string][]gcPoint {
	return collectGC(t, reader)
}

// TestSourceInstruments_AreTheContracts: every instrument the Orker measures is
// the contract's, by name, kind and unit, and exports under the series name the
// contract gives (events/09 §2, §2.1, §3.1), and nothing else of the event
// sources is created here: the engine's are another's.
func TestSourceInstruments_AreTheContracts(t *testing.T) {
	rec := metriccatalog.NewRecorder()
	p := &Providers{Meter: rec}
	o := NewSourceObserver(sinksOf(p), discardLogger())
	if _, err := newSourceRoute(o, p); err != nil {
		t.Fatal(err)
	}
	if _, err := newSourceTwins(o, p); err != nil {
		t.Fatal(err)
	}
	built := map[string]metriccatalog.Instrument{}
	for _, in := range rec.Instruments() {
		built[in.Name] = in
	}
	prom := metriccatalog.PrometheusNames(t, rec.Instruments())
	for _, want := range esContract {
		got, ok := built[want.name]
		if !ok {
			t.Errorf("%s is not created", want.name)
			continue
		}
		if got.Method != want.method || got.Unit != want.unit {
			t.Errorf("%s is %s in %q; the contract says %s in %q", want.name, got.Method, got.Unit, want.method, want.unit)
		}
		if !prom[want.prom] {
			t.Errorf("%s does not export as %s", want.name, want.prom)
		}
	}
	for name := range built {
		known := slices.ContainsFunc(esContract, func(r esInstrument) bool { return r.name == name })
		if !known && (strings.HasPrefix(name, "ork.event_source.") || strings.HasPrefix(name, "ork.deployment.event_source.")) {
			t.Errorf("%s is created and the Orker's contract does not name it", name)
		}
	}
}

// TestSourceObserver_EveryRecordCarriesItsContractsLabels: driven through every
// recorder method and every gauge, each series carries exactly the labels the
// contract gives it. Namespaced records are on the instance's own sink and the
// twins and the deployment-wide receipts on the default sink alone, with no
// namespace and no name.
func TestSourceObserver_EveryRecordCarriesItsContractsLabels(t *testing.T) {
	r := newESRig(t)
	m := r.routed("main")
	driveEverything(m)
	def, team := pointsOf(t, r.defRead), pointsOf(t, r.teamRead)
	for _, want := range esContract {
		on, off := team, def
		if want.twin {
			on, off = def, team
		}
		pts := on[want.name]
		if len(pts) == 0 {
			t.Errorf("%s has no point on the sink it belongs to", want.name)
			continue
		}
		for _, p := range pts {
			keys := make([]string, 0, len(p.labels))
			for k := range p.labels {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			wantKeys := slices.Clone(want.labels)
			slices.Sort(wantKeys)
			if !slices.Equal(keys, wantKeys) {
				t.Errorf("%s carries %v; the contract says %v", want.name, keys, wantKeys)
			}
			if !want.twin && (p.labels[AttrNamespace] != esNamespace || p.labels[AttrESName] != esName) {
				t.Errorf("%s names %q/%q", want.name, p.labels[AttrNamespace], p.labels[AttrESName])
			}
		}
		if n := len(off[want.name]); n != 0 {
			t.Errorf("%s has %d points on the sink it does not belong to", want.name, n)
		}
	}
}

// driveEverything makes every recorder method and gauge of an instance say
// something.
func driveEverything(m sourcehost.InstanceMetrics) {
	m.Settled(sourcehost.MessageSettled{Outcome: "accepted", Accept: 2 * time.Second, Age: time.Minute})
	m.Settled(sourcehost.MessageSettled{Outcome: "dead_lettered", Reason: "MESSAGE_DELIVERIES_EXHAUSTED", Cause: "outage", Accept: time.Second})
	m.Size(100)
	m.InFlight("accepting", 1)
	m.InFlight("parked", 1)
	m.WaitBegan("outage")
	m.WaitEnded("outage", 90*time.Second)
	m.Recurrence("engine")
	m.Probe("admitted")
	m.Throttled()
	m.LeaseLost("hold_expired")
	m.Error("offer")
	m.LogsDropped(512)
	m.BufferDropped("running", 3)
	m.Receipt("written")
	m.End("failed")
	redelivered, depth := int64(2), int64(3)
	m.Watch(func() sourcehost.Readings {
		return sourcehost.Readings{Ready: true, Polling: true, Started: time.Now().Add(-time.Hour), LastPollOK: time.Now().Add(-5 * time.Second),
			Wedged: 1, OldestInFlight: 4 * time.Second, ConfirmAge: time.Minute, ConfirmKnown: true,
			Backlog: &sourcehost.Backlog{Pending: 10, Unacknowledged: 2, Redelivered: &redelivered, DeadLetter: &depth}}
	})
}

// TestSourceObserver_CountsWhatTheContractSays: values, and the closed words.
func TestSourceObserver_CountsWhatTheContractSays(t *testing.T) {
	r := newESRig(t)
	m := r.routed("main")
	m.Settled(sourcehost.MessageSettled{Outcome: "accepted", Accept: 2 * time.Second, Age: time.Minute})
	m.Settled(sourcehost.MessageSettled{Outcome: "accepted", Accept: 2 * time.Second})
	m.Settled(sourcehost.MessageSettled{Outcome: "rejected", Reason: "MESSAGE_FIELD_TYPE"})
	m.Size(100)
	m.InFlight("accepting", 1)
	m.InFlight("accepting", -1)
	m.InFlight("parked", 2)
	m.LogsDropped(10)
	m.LogsDropped(5)
	m.Receipt("dropped")
	m.End("rotated")
	team, def := pointsOf(t, r.teamRead), pointsOf(t, r.defRead)
	base := map[string]string{AttrNamespace: esNamespace, AttrESName: esName, AttrESImage: "other"}
	with := func(kv ...string) map[string]string {
		out := map[string]string{}
		for k, v := range base {
			out[k] = v
		}
		for i := 0; i < len(kv); i += 2 {
			out[kv[i]] = kv[i+1]
		}
		return out
	}
	checks := []struct {
		points map[string][]gcPoint
		name   string
		labels map[string]string
		want   float64
	}{
		{team, EventSourceMessagesMetric, with(AttrESOutcome, "accepted", AttrESReason, "", AttrESCause, ""), 2},
		{team, EventSourceMessagesMetric, with(AttrESOutcome, "rejected", AttrESReason, "MESSAGE_FIELD_TYPE", AttrESCause, ""), 1},
		{team, EventSourceAcceptDurationMetric, with(AttrESOutcome, "accepted"), 2},
		{team, EventSourceMessageAgeMetric, base, 1},
		{team, EventSourceMessageSizeMetric, base, 1},
		{team, EventSourceInFlightMetric, with(AttrESPhase, "accepting"), 0},
		{team, EventSourceInFlightMetric, with(AttrESPhase, "parked"), 2},
		{team, EventSourceLogsDroppedMetric, base, 15},
		{team, EventSourceInstanceEndsMetric, with(AttrESInstanceEnd, "rotated"), 1},
		{def, EventSourceReceiptsMetric, map[string]string{AttrESReceiptResult: "dropped"}, 1},
		{def, DeploymentEventSourceMessagesMetric, map[string]string{AttrESImage: "other", AttrESOutcome: "accepted", AttrESReason: "", AttrESCause: ""}, 2},
		{def, DeploymentEventSourceInstanceEndsMetric, map[string]string{AttrESImage: "other", AttrESInstanceEnd: "rotated", AttrPool: "main"}, 1},
	}
	for _, c := range checks {
		if got := value(t, c.points, c.name, c.labels); got != c.want {
			t.Errorf("%s %v = %v, want %v", c.name, c.labels, got, c.want)
		}
	}
}

// TestSourceObserver_HistogramsHaveTheContractsBuckets: the buckets of
// accept.duration, message.age and wait.duration are the contract's.
func TestSourceObserver_HistogramsHaveTheContractsBuckets(t *testing.T) {
	if want := []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}; !slices.Equal(acceptBuckets, want) {
		t.Errorf("accept.duration buckets %v", acceptBuckets)
	}
	if want := []float64{0.1, 0.5, 1, 5, 15, 60, 300, 900, 3600, 21600, 86400}; !slices.Equal(messageAgeBuckets, want) {
		t.Errorf("message.age buckets %v", messageAgeBuckets)
	}
	if want := []float64{1, 5, 15, 60, 300, 900, 3600, 21600, 86400}; !slices.Equal(waitBuckets, want) {
		t.Errorf("wait.duration buckets %v", waitBuckets)
	}
}

// TestSourceObserver_AnUnroutedRecordIsDroppedAndCountedNeverSentToTheDefaultSink:
// until the first accepted confirmation says where a namespace's records go,
// nothing namespaced is sent anywhere; an operator twin does not wait for it. A
// sink this Orker does not declare is the same.
func TestSourceObserver_AnUnroutedRecordIsDroppedAndCountedNeverSentToTheDefaultSink(t *testing.T) {
	tests := []struct {
		name   string
		route  func(sourcehost.InstanceMetrics)
		reason string
	}{
		{"not routed yet", func(sourcehost.InstanceMetrics) {}, DropReasonUnrouted},
		{"a sink nobody declared", func(m sourcehost.InstanceMetrics) { m.Route(&orkstackv1.TelemetrySelection{Sink: "ghost"}, "") }, DropReasonSinkUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newESRig(t)
			m := r.instance("main")
			tt.route(m)
			m.Settled(sourcehost.MessageSettled{Outcome: "accepted"})
			m.Error("confirm")
			def, team := pointsOf(t, r.defRead), pointsOf(t, r.teamRead)
			for name, pts := range def {
				for _, p := range pts {
					if _, ok := p.labels[AttrNamespace]; ok {
						t.Errorf("the default sink carries %s with a namespace: %v", name, p)
					}
				}
			}
			if len(team[EventSourceMessagesMetric]) != 0 || len(def[EventSourceMessagesMetric]) != 0 {
				t.Errorf("a namespaced record was sent: team %v default %v", team[EventSourceMessagesMetric], def[EventSourceMessagesMetric])
			}
			if got := value(t, def, DeploymentEventSourceMessagesMetric, map[string]string{AttrESImage: "other", AttrESOutcome: "accepted", AttrESReason: "", AttrESCause: ""}); got != 1 {
				t.Errorf("the twin counted %v", got)
			}
			if got := value(t, def, RecordsDroppedMetric, map[string]string{AttrSignal: SignalMetrics, AttrDropReason: tt.reason}); got != 2 {
				t.Errorf("records dropped for %s = %v, want the 2 namespaced records", tt.reason, got)
			}
		})
	}
}

// TestSourceObserver_NoSinksRecordsNothingAndFailsNothing: a process with no
// telemetry hands the Orker an observer that never fails a delivery.
func TestSourceObserver_NoSinksRecordsNothingAndFailsNothing(t *testing.T) {
	m := NewSourceObserver(nil, nil).Instance(sourcehost.Binding{Namespace: "a", Name: "b", Pool: "p"})
	m.Route(nil, "")
	driveEverything(m)
	m.Close()
}

// TestSourceObserver_GaugesAreReadAtCollectionAndAggregatedAsTheContractSays: the
// instances of one source on this process add their consumers and wedged lanes
// and take the largest oldest and confirm age; the broker's counts are one
// object's, so the largest, and absent where no instance has them; the twins add
// a dead-letter depth once for each source, and leave nothing once an instance
// is closed.
func TestSourceObserver_GaugesAreReadAtCollectionAndAggregatedAsTheContractSays(t *testing.T) {
	r := newESRig(t)
	now := time.Now()
	depth9, depth4 := int64(9), int64(4)
	a, b := r.routed("main"), r.routed("main")
	other := r.obs.Instance(sourcehost.Binding{Namespace: esNamespace, Name: "refunds", Pool: "main"})
	other.Route(&orkstackv1.TelemetrySelection{Sink: "team"}, "")
	a.Watch(func() sourcehost.Readings {
		return sourcehost.Readings{Ready: true, Polling: true, Started: now.Add(-time.Hour), LastPollOK: now.Add(-10 * time.Second), Wedged: 1, OldestInFlight: 3 * time.Second,
			ConfirmAge: time.Minute, ConfirmKnown: true, Backlog: &sourcehost.Backlog{Pending: 5, Unacknowledged: 1, DeadLetter: &depth9}}
	})
	b.Watch(func() sourcehost.Readings {
		return sourcehost.Readings{Ready: true, Started: now.Add(-time.Hour), LastPollOK: now.Add(-2 * time.Second), Wedged: 2, OldestInFlight: 8 * time.Second,
			ConfirmAge: 5 * time.Minute, ConfirmKnown: true, Backlog: &sourcehost.Backlog{Pending: 7, Unacknowledged: 0, Redelivered: new(int64), DeadLetter: &depth4}}
	})
	other.Watch(func() sourcehost.Readings {
		return sourcehost.Readings{Ready: false, Started: now.Add(-time.Hour)}
	})
	team, def := pointsOf(t, r.teamRead), pointsOf(t, r.defRead)
	orders := map[string]string{AttrNamespace: esNamespace, AttrESName: esName, AttrESImage: "other"}
	for name, want := range map[string]float64{
		EventSourceConsumersMetric: 2, EventSourceLanesWedgedMetric: 3, EventSourceOldestInFlightMetric: 8, EventSourceConfirmAgeMetric: 300,
		EventSourceBacklogMessagesMetric: 7, EventSourceBacklogUnackedMetric: 1, EventSourceBacklogRedeliveredMetric: 0, EventSourceDeadLetterMetric: 9,
	} {
		if got := value(t, team, name, orders); got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	if got := value(t, team, EventSourceReceiveLastSuccessMetric, orders); got < float64(now.Add(-3*time.Second).Unix()) || got > float64(now.Unix())+1 {
		t.Errorf("receive.last_success = %v; want the later of the two polls, as unix seconds", got)
	}
	refunds := map[string]string{AttrNamespace: esNamespace, AttrESName: "refunds", AttrESImage: "other"}
	if got := value(t, team, EventSourceConsumersMetric, refunds); got != 0 {
		t.Errorf("an instance that is not ready counts %v consumers, want 0 reported", got)
	}
	for _, name := range []string{EventSourceBacklogMessagesMetric, EventSourceDeadLetterMetric, EventSourceConfirmAgeMetric, EventSourceReceiveLastSuccessMetric, EventSourceBacklogRedeliveredMetric} {
		for _, p := range team[name] {
			if p.labels[AttrESName] == "refunds" {
				t.Errorf("%s reports %v for a source whose instance has nothing to say: absent is not zero", name, p)
			}
		}
	}
	image := map[string]string{AttrESImage: "other"}
	imagePool := map[string]string{AttrESImage: "other", AttrPool: "main"}
	for _, c := range []struct {
		name   string
		labels map[string]string
		want   float64
	}{
		{DeploymentEventSourceConsumersMetric, imagePool, 2}, {DeploymentEventSourceLanesWedgedMetric, imagePool, 3},
		{DeploymentEventSourceOldestMetric, image, 8}, {DeploymentEventSourceConfirmAgeMetric, map[string]string{AttrPool: "main"}, 300},
		{DeploymentEventSourceDeadLetterMetric, image, 9}, {DeploymentEventSourceStalestAgeMetric, image, 10},
	} {
		if got := value(t, def, c.name, c.labels); got != c.want && !(c.name == DeploymentEventSourceStalestAgeMetric && got >= 9.5 && got < 12) {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}
	a.Close()
	b.Close()
	other.Close()
	team, def = pointsOf(t, r.teamRead), pointsOf(t, r.defRead)
	for _, name := range []string{EventSourceConsumersMetric, EventSourceOldestInFlightMetric} {
		if len(team[name]) != 0 {
			t.Errorf("%s still reports %v after every instance closed", name, team[name])
		}
	}
	if len(def[DeploymentEventSourceConsumersMetric]) != 0 {
		t.Errorf("the twin still reports %v", def[DeploymentEventSourceConsumersMetric])
	}
}

// TestSourceObserver_TwinDeadLetterSumsSourcesNotInstances: two sources' depths
// are added, one source's instances are one object and count once, and with no
// depth known there is no series.
func TestSourceObserver_TwinDeadLetterSumsSourcesNotInstances(t *testing.T) {
	r := newESRig(t)
	three, five := int64(3), int64(5)
	depth := func(n *int64) func() sourcehost.Readings {
		return func() sourcehost.Readings {
			rd := sourcehost.Readings{Ready: true}
			if n != nil {
				rd.Backlog = &sourcehost.Backlog{DeadLetter: n}
			}
			return rd
		}
	}
	for _, in := range []struct {
		name  string
		depth *int64
	}{{"orders", &three}, {"orders", &three}, {"refunds", &five}, {"none", nil}} {
		m := r.obs.Instance(sourcehost.Binding{Namespace: esNamespace, Name: in.name, Pool: "main"})
		m.Route(&orkstackv1.TelemetrySelection{Sink: "team"}, "")
		m.Watch(depth(in.depth))
	}
	if got := value(t, pointsOf(t, r.defRead), DeploymentEventSourceDeadLetterMetric, map[string]string{AttrESImage: "other"}); got != 8 {
		t.Errorf("twin dead letter = %v, want 3 + 5", got)
	}
	r2 := newESRig(t)
	m := r2.routed("main")
	m.Watch(depth(nil))
	if pts := pointsOf(t, r2.defRead)[DeploymentEventSourceDeadLetterMetric]; len(pts) != 0 {
		t.Errorf("a series %v where no depth is known", pts)
	}
}

// TestSourceObserver_TwinStalestAgeLeavesOutWhatIsNotPolling: an instance
// waiting on purpose is not stale, and with none polling the age is 0.
func TestSourceObserver_TwinStalestAgeLeavesOutWhatIsNotPolling(t *testing.T) {
	r := newESRig(t)
	m := r.routed("main")
	m.Watch(func() sourcehost.Readings {
		return sourcehost.Readings{Ready: true, Polling: false, Started: time.Now().Add(-time.Hour), LastPollOK: time.Now().Add(-time.Hour)}
	})
	if got := value(t, pointsOf(t, r.defRead), DeploymentEventSourceStalestAgeMetric, map[string]string{AttrESImage: "other"}); got != 0 {
		t.Errorf("stalest age %v of an instance that is waiting; want 0", got)
	}
}

// TestSourceObserver_APanickingReadingDoesNotFailACollection: telemetry never
// fails anything (AGENTS.md §11): an instance whose reading panics is left out.
func TestSourceObserver_APanickingReadingDoesNotFailACollection(t *testing.T) {
	r := newESRig(t)
	bad, good := r.routed("main"), r.obs.Instance(sourcehost.Binding{Namespace: esNamespace, Name: "refunds", Pool: "main"})
	good.Route(&orkstackv1.TelemetrySelection{Sink: "team"}, "")
	bad.Watch(func() sourcehost.Readings { panic("a reading that is not one") })
	good.Watch(func() sourcehost.Readings { return sourcehost.Readings{Ready: true} })
	team := pointsOf(t, r.teamRead)
	if got := value(t, team, EventSourceConsumersMetric, map[string]string{AttrNamespace: esNamespace, AttrESName: "refunds", AttrESImage: "other"}); got != 1 {
		t.Errorf("the instance beside it reads %v", got)
	}
}
