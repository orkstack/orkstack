package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker/sourcehost"
)

// probeProvider wraps a meter provider to see what is built through it, to
// make one counter fail to build, and to make one panic when it is added to.
// A real SDK cannot be made to do either on demand, which is the only reason
// there is a wrapper here (AGENTS.md §11.1, step 3).
type probeProvider struct {
	metric.MeterProvider
	built                     *atomic.Int64
	failCounter, panicCounter string
}

func (p probeProvider) Meter(name string, o ...metric.MeterOption) metric.Meter {
	return probeMeter{p.MeterProvider.Meter(name, o...), p}
}

type probeMeter struct {
	metric.Meter
	p probeProvider
}

func (m probeMeter) Int64Counter(name string, o ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	m.p.built.Add(1)
	if name == m.p.failCounter {
		return nil, errors.New("the instrument cannot be built")
	}
	c, err := m.Meter.Int64Counter(name, o...)
	if err == nil && name == m.p.panicCounter {
		return panickingCounter{c}, nil
	}
	return c, err
}

func (m probeMeter) Int64UpDownCounter(name string, o ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	m.p.built.Add(1)
	return m.Meter.Int64UpDownCounter(name, o...)
}

func (m probeMeter) Int64Histogram(name string, o ...metric.Int64HistogramOption) (metric.Int64Histogram, error) {
	m.p.built.Add(1)
	return m.Meter.Int64Histogram(name, o...)
}

func (m probeMeter) Float64Histogram(name string, o ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	m.p.built.Add(1)
	return m.Meter.Float64Histogram(name, o...)
}

func (m probeMeter) Int64ObservableGauge(name string, o ...metric.Int64ObservableGaugeOption) (metric.Int64ObservableGauge, error) {
	m.p.built.Add(1)
	return m.Meter.Int64ObservableGauge(name, o...)
}

func (m probeMeter) Float64ObservableGauge(name string, o ...metric.Float64ObservableGaugeOption) (metric.Float64ObservableGauge, error) {
	m.p.built.Add(1)
	return m.Meter.Float64ObservableGauge(name, o...)
}

func (m probeMeter) RegisterCallback(f metric.Callback, i ...metric.Observable) (metric.Registration, error) {
	m.p.built.Add(1)
	return m.Meter.RegisterCallback(f, i...)
}

type panickingCounter struct{ metric.Int64Counter }

func (panickingCounter) Add(context.Context, int64, ...metric.AddOption) {
	panic("a counter that panics")
}

// probed is a default sink with a real SDK behind a probeProvider, and the
// reader of what it exports.
func probed(t *testing.T, failCounter, panicCounter string) (*Providers, *sdkmetric.ManualReader, *atomic.Int64) {
	t.Helper()
	p, _, reader := newObserverProviders(t)
	built := &atomic.Int64{}
	p.Meter = probeProvider{p.Meter, built, failCounter, panicCounter}
	return p, reader, built
}

// TestSourceObserver_WatchBuildsNothing: Watch is called by a host holding its
// own lock, which a collection takes through a reading, and a collection holds
// the SDK's pipeline lock while it runs the gauges' callbacks; creating an
// instrument or registering a callback takes that same lock (sdk/metric
// pipeline.go: addSync, addMultiCallback, produce). So nothing an instance does
// while it is made live may build one.
func TestSourceObserver_WatchBuildsNothing(t *testing.T) {
	def, _, built := probed(t, "", "")
	team, _, _ := newObserverProviders(t)
	o := NewSourceObserver(newSinksForTest(def, map[string]*Providers{"team": team}), discardLogger())
	m := o.Instance(sourcehost.Binding{Namespace: esNamespace, Name: esName, Pool: "main"})
	m.Route(&orkstackv1.TelemetrySelection{Sink: "team"}, "")
	before := built.Load()
	m.Watch(func() sourcehost.Readings { return sourcehost.Readings{Ready: true} })
	if after := built.Load(); after != before {
		t.Fatalf("Watch built %d instruments or callbacks on the default sink; it must build none", after-before)
	}
	if before == 0 {
		t.Fatal("the operator twins were not built before the first instance")
	}
}

// TestSourceObserver_ALockAReadingNeedsIsNeverHeldAcrossABuild: instances are
// watched, each under a lock their reading needs, while the sinks collect.
// Where Watch built the twins lazily this was a lock-order deadlock between the
// host's lock and the SDK's.
func TestSourceObserver_ALockAReadingNeedsIsNeverHeldAcrossABuild(t *testing.T) {
	r := newESRig(t)
	var hostMu sync.Mutex
	stop := make(chan struct{})
	var collecting sync.WaitGroup
	for _, reader := range []*sdkmetric.ManualReader{r.defRead, r.teamRead} {
		collecting.Add(1)
		go func() {
			defer collecting.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var rm metricdata.ResourceMetrics
				_ = reader.Collect(context.Background(), &rm)
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 50 {
			m := r.routed("main")
			hostMu.Lock()
			m.Watch(func() sourcehost.Readings {
				hostMu.Lock()
				defer hostMu.Unlock()
				return sourcehost.Readings{Ready: true}
			})
			hostMu.Unlock()
			m.Close()
		}
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("deadlock: Watch under a lock a reading needs never returned while the sinks collected")
	}
	close(stop)
	collecting.Wait()
}

// TestSourceObserver_RecordsOfASinkThatExportsNoMetricsAreCountedDrops: a
// namespace whose sink exports no metrics is not recorded into a provider that
// discards it; the drop is counted, with its reason, on the default sink.
func TestSourceObserver_RecordsOfASinkThatExportsNoMetricsAreCountedDrops(t *testing.T) {
	def, _, defRead := newObserverProviders(t)
	quiet, _, _ := newObserverProviders(t)
	quiet.cfg = Config{}
	o := NewSourceObserver(newSinksForTest(def, map[string]*Providers{"quiet": quiet}), discardLogger())
	m := o.Instance(sourcehost.Binding{Namespace: esNamespace, Name: esName, Pool: "main"})
	m.Route(&orkstackv1.TelemetrySelection{Sink: "quiet"}, "")
	m.Settled(sourcehost.MessageSettled{Outcome: "accepted"})
	m.Error("offer")
	got := collectGC(t, defRead)
	if n := value(t, got, RecordsDroppedMetric, map[string]string{AttrSignal: SignalMetrics, AttrDropReason: DropReasonSinkNoMetrics}); n != 2 {
		t.Fatalf("dropped for a sink with no metrics = %v; want the 2 namespaced records", n)
	}
	if v := got[DeploymentEventSourceMessagesMetric]; len(v) != 1 {
		t.Fatalf("the twin, on the default sink, is still counted: %v", v)
	}
}

// TestSourceObserver_ADefaultSinkThatExportsNoMetricsDropsTheTwinsCounted: the
// twins and the receipts live on the default sink alone; with it exporting no
// metrics they are counted drops too (and logged once, as every drop is
// there), not records into a discarding provider.
func TestSourceObserver_ADefaultSinkThatExportsNoMetricsDropsTheTwinsCounted(t *testing.T) {
	def, _, defRead := newObserverProviders(t)
	def.cfg = Config{}
	o := NewSourceObserver(newSinksForTest(def, nil), discardLogger())
	m := o.Instance(sourcehost.Binding{Namespace: esNamespace, Name: esName, Pool: "main"})
	m.Settled(sourcehost.MessageSettled{Outcome: "accepted"})
	m.Receipt("written")
	if n := value(t, collectGC(t, defRead), RecordsDroppedMetric, map[string]string{AttrSignal: SignalMetrics, AttrDropReason: DropReasonSinkNoMetrics}); n < 2 {
		t.Fatalf("dropped = %v; want the twin and the receipt counted", n)
	}
}

// TestSinks_DefaultMetrics: what a source host says it exports is the default
// sink's, because the twins, the receipts and every namespace that selects no
// sink live there.
func TestSinks_DefaultMetrics(t *testing.T) {
	on := Config{MetricsExporters: []string{ExporterOTLP}}
	for _, tc := range []struct {
		name string
		s    *Sinks
		want bool
	}{
		{"nil", nil, false},
		{"none", newSinksForTest(&Providers{}, map[string]*Providers{"team": {}}), false},
		{"default", newSinksForTest(&Providers{cfg: on}, nil), true},
		{"named only", newSinksForTest(&Providers{}, map[string]*Providers{"team": {cfg: on}}), false},
	} {
		if got := tc.s.DefaultMetrics(); got != tc.want {
			t.Errorf("%s: DefaultMetrics = %v; want %v", tc.name, got, tc.want)
		}
	}
}

// TestSourceObserver_RecordsThatHaveNoTwinsAreCountedDrops: where the operator
// twins could not be built, what would have been recorded into them is counted,
// not skipped.
func TestSourceObserver_RecordsThatHaveNoTwinsAreCountedDrops(t *testing.T) {
	def, defRead, _ := probed(t, DeploymentEventSourceErrorsMetric, "")
	o := NewSourceObserver(newSinksForTest(def, nil), discardLogger())
	m := o.Instance(sourcehost.Binding{Namespace: esNamespace, Name: esName, Pool: "main"})
	m.Error("offer")
	m.Receipt("written")
	if n := value(t, collectGC(t, defRead), RecordsDroppedMetric, map[string]string{AttrSignal: SignalMetrics, AttrDropReason: DropReasonInstrumentsFailed}); n < 2 {
		t.Fatalf("dropped = %v; want the twin's error and the receipt counted (the build failed once and is not retried)", n)
	}
}

// TestSourceObserver_APanicInARecordIsCountedAndNeverFailsIt: telemetry never
// fails a delivery, and a record it could not make is a counted drop.
func TestSourceObserver_APanicInARecordIsCountedAndNeverFailsIt(t *testing.T) {
	def, defRead, _ := probed(t, "", EventSourceErrorsMetric)
	o := NewSourceObserver(newSinksForTest(def, nil), discardLogger())
	m := o.Instance(sourcehost.Binding{Namespace: esNamespace, Name: esName, Pool: "main"})
	m.Route(nil, "")
	m.Error("offer")
	m.Error("offer")
	if n := value(t, collectGC(t, defRead), RecordsDroppedMetric, map[string]string{AttrSignal: SignalMetrics, AttrDropReason: DropReasonRecordPanicked}); n != 2 {
		t.Fatalf("dropped for a panic = %v; want 2", n)
	}
}

// TestSourceObserver_APanicIsLoggedOnceInAWhile: a counter that panics on every
// record does not write a line for each.
func TestSourceObserver_APanicIsLoggedOnceInAWhile(t *testing.T) {
	def, _, _ := probed(t, "", EventSourceErrorsMetric)
	var buf strings.Builder
	o := NewSourceObserver(newSinksForTest(def, nil), slogTo(&buf))
	m := o.Instance(sourcehost.Binding{Namespace: esNamespace, Name: esName, Pool: "main"})
	m.Route(nil, "")
	for range 20 {
		m.Error("offer")
	}
	if n := strings.Count(buf.String(), "could not be made"); n != 1 {
		t.Fatalf("%d lines for 20 panics; want 1", n)
	}
}

// TestSourceObserver_AnUnroutedLiveInstanceCountsOneDropHoweverOftenItIsCollected:
// its gauges have nowhere to go, which is one dropped record for each reason it
// has none, not one for each scrape: the count must not scale with the
// collection rate.
func TestSourceObserver_AnUnroutedLiveInstanceCountsOneDropHoweverOftenItIsCollected(t *testing.T) {
	r := newESRig(t)
	m := r.instance("main")
	m.Watch(func() sourcehost.Readings { return sourcehost.Readings{Ready: true} })
	for range 5 {
		pointsOf(t, r.teamRead)
		pointsOf(t, r.defRead)
	}
	got := pointsOf(t, r.defRead)
	if n := value(t, got, RecordsDroppedMetric, map[string]string{AttrSignal: SignalMetrics, AttrDropReason: DropReasonUnrouted}); n != 1 {
		t.Fatalf("dropped = %v over 6 collections; want 1", n)
	}
	// Routed to a sink nobody declared, it has a new reason, counted once too.
	m.Route(&orkstackv1.TelemetrySelection{Sink: "ghost"}, "")
	for range 3 {
		pointsOf(t, r.defRead)
	}
	if n := value(t, pointsOf(t, r.defRead), RecordsDroppedMetric, map[string]string{AttrSignal: SignalMetrics, AttrDropReason: DropReasonSinkUnknown}); n != 1 {
		t.Fatalf("dropped for an undeclared sink = %v; want 1", n)
	}
}

// TestSourceObserver_TwinAgesAreZeroWhenNothingIsLive: "0 when it holds nothing"
// (events/09 §2.1) is a series that says 0, not one that is gone.
func TestSourceObserver_TwinAgesAreZeroWhenNothingIsLive(t *testing.T) {
	r := newESRig(t)
	m := r.routed("main")
	m.Watch(func() sourcehost.Readings { return sourcehost.Readings{Ready: true} })
	m.Close()
	def := pointsOf(t, r.defRead)
	for _, name := range []string{DeploymentEventSourceOldestMetric, DeploymentEventSourceStalestAgeMetric} {
		if got := value(t, def, name, map[string]string{AttrESImage: "other"}); got != 0 {
			t.Errorf("%s = %v with nothing live; want 0", name, got)
		}
		if len(def[name]) != 1 {
			t.Errorf("%s has %d series with nothing live; want one, of 0", name, len(def[name]))
		}
	}
}

func slogTo(w *strings.Builder) *slog.Logger { return slog.New(slog.NewTextHandler(w, nil)) }
