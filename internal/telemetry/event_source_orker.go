package telemetry

import (
	"context"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/orker/sourcehost"
)

// The Orker's event-source instruments (docs/EVENT_SOURCES.md, "Metrics";
// events/09 §2 and §2.1): what a source host measures of the messages its
// instances receive, of their waits and of their containers. The engine's own
// (the door, the reconcile pass, a source's derived state) are another file's.
//
// Routing is prod-kit's one rule (docs/DEPLOY.md, "Where a namespace's records
// go"): an Orker's namespaced record is bound to the instance it belongs to,
// whose namespace's telemetry selection the first accepted confirmation
// carried, and goes to that sink and no other. The operator twins carry no
// namespace and no name, and go to the default sink for every namespace
// whatever sink it selected. Telemetry is best-effort and never blocks or
// fails a delivery: every record is a few atomic adds, and a panic in one is
// recovered and logged.
const (
	EventSourceMessagesMetric           = "ork.event_source.messages"
	EventSourceAcceptDurationMetric     = "ork.event_source.accept.duration"
	EventSourceMessageAgeMetric         = "ork.event_source.message.age"
	EventSourceMessageSizeMetric        = "ork.event_source.message.size"
	EventSourceInFlightMetric           = "ork.event_source.in_flight"
	EventSourceOldestInFlightMetric     = "ork.event_source.oldest_in_flight"
	EventSourceWaitsMetric              = "ork.event_source.waits"
	EventSourceWaitDurationMetric       = "ork.event_source.wait.duration"
	EventSourceRecurrencesMetric        = "ork.event_source.recurrences"
	EventSourceProbesMetric             = "ork.event_source.probes"
	EventSourceThrottledMetric          = "ork.event_source.throttled"
	EventSourceLeasesLostMetric         = "ork.event_source.leases.lost"
	EventSourceErrorsMetric             = "ork.event_source.errors"
	EventSourceLanesWedgedMetric        = "ork.event_source.lanes.wedged"
	EventSourceConfirmAgeMetric         = "ork.event_source.confirm.age"
	EventSourceLogsDroppedMetric        = "ork.event_source.logs.dropped"
	EventSourceBufferDroppedMetric      = "ork.event_source.buffer.dropped"
	EventSourceConsumersMetric          = "ork.event_source.consumers"
	EventSourceReceiveLastSuccessMetric = "ork.event_source.receive.last_success"
	EventSourceInstanceEndsMetric       = "ork.event_source.instance.ends"
	EventSourceBacklogMessagesMetric    = "ork.event_source.backlog.messages"
	EventSourceBacklogUnackedMetric     = "ork.event_source.backlog.unacknowledged"
	EventSourceBacklogRedeliveredMetric = "ork.event_source.backlog.redelivered"
	EventSourceDeadLetterMetric         = "ork.event_source.dead_letter.messages"
	EventSourceReceiptsMetric           = "ork.event_source.receipts"

	DeploymentEventSourceMessagesMetric     = "ork.deployment.event_source.messages"
	DeploymentEventSourceErrorsMetric       = "ork.deployment.event_source.errors"
	DeploymentEventSourceRecurrencesMetric  = "ork.deployment.event_source.recurrences"
	DeploymentEventSourceInstanceEndsMetric = "ork.deployment.event_source.instance.ends"
	DeploymentEventSourceDeadLetterMetric   = "ork.deployment.event_source.dead_letter.messages"
	DeploymentEventSourceConsumersMetric    = "ork.deployment.event_source.consumers"
	DeploymentEventSourceOldestMetric       = "ork.deployment.event_source.oldest_in_flight"
	DeploymentEventSourceLanesWedgedMetric  = "ork.deployment.event_source.lanes.wedged"
	DeploymentEventSourceConfirmAgeMetric   = "ork.deployment.event_source.confirm.age"
	DeploymentEventSourceStalestAgeMetric   = "ork.deployment.event_source.receive.stalest_age"
)

// The attributes of the event-source instruments (events/09 §3). ES is
// "event source".
const (
	AttrESName          = "ork.event_source.name"
	AttrESImage         = "ork.event_source.image"
	AttrESOutcome       = "ork.event_source.outcome"
	AttrESReason        = "ork.event_source.reason"
	AttrESCause         = "ork.event_source.cause"
	AttrESPhase         = "ork.event_source.phase"
	AttrESWaitCause     = "ork.event_source.wait.cause"
	AttrESProbeResult   = "ork.event_source.probe.result"
	AttrESErrorKind     = "ork.event_source.error.kind"
	AttrESLeaseLost     = "ork.event_source.lease.lost"
	AttrESBufferWhen    = "ork.event_source.buffer.when"
	AttrESInstanceEnd   = "ork.event_source.instance.end"
	AttrESReceiptResult = "ork.event_source.receipt.result"
)

// acceptBuckets are the bounds of ork.event_source.accept.duration, in seconds.
var acceptBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}

// messageAgeBuckets and waitBuckets are the bounds of the message age and the
// wait duration, in seconds.
var (
	messageAgeBuckets = []float64{0.1, 0.5, 1, 5, 15, 60, 300, 900, 3600, 21600, 86400}
	waitBuckets       = []float64{1, 5, 15, 60, 300, 900, 3600, 21600, 86400}
)

// SourceObserver is the Orker's telemetry for the event sources it hosts, the
// one implementation of sourcehost.Observer. internal/orker never imports this
// package: the seam is the plain interface there.
type SourceObserver struct {
	sinks  *Sinks
	logger *slog.Logger

	routes providerCache[*sourceRoute]
	// twins are built once, in NewSourceObserver, and never change: nil where
	// they could not be, with twinsDrop the reason the records bound for them
	// are counted as dropped. A build that failed is not tried again: it would
	// fail the same way, and a retry would build instruments again where a
	// collection may be holding the SDK's lock.
	twins     *sourceTwins
	twinsDrop string

	// lastPanicLog is when a recovered panic was last logged, in unix nanos.
	lastPanicLog atomic.Int64

	mu   sync.Mutex
	live map[*sourceInstance]struct{}
}

var _ sourcehost.Observer = (*SourceObserver)(nil)

// NewSourceObserver builds the observer over sinks. A nil sinks records
// nothing.
//
// The operator twins are built here and nowhere later. The SDK takes one lock to
// create an instrument or register a callback and holds it while a collection
// runs the gauges' callbacks, which read the instances, whose hosts hold their
// own locks while they make an instance live: building anything at that point
// is a lock-order deadlock waiting for a collection.
func NewSourceObserver(sinks *Sinks, logger *slog.Logger) *SourceObserver {
	o := &SourceObserver{sinks: sinks, logger: logger, live: map[*sourceInstance]struct{}{}}
	switch {
	case sinks == nil || sinks.Default() == nil:
		o.twinsDrop = DropReasonInstrumentsFailed
	case !sinks.DefaultMetrics():
		o.twinsDrop = DropReasonSinkNoMetrics
	default:
		// The drop count is built here too: a drop made by a gauge's callback
		// must not be the first, which would build it under the same lock.
		_ = sinks.droppedCounter()
		t, err := newSourceTwins(o, sinks.Default())
		if err != nil {
			o.twinsDrop = DropReasonInstrumentsFailed
			o.warn("telemetry: the event-source operator twins could not be built; they are not exported", err)
			break
		}
		o.twins = t
	}
	return o
}

// sourceRoute is one sink's instruments for the records of the sources routed
// to it, built once per sink.
type sourceRoute struct {
	messages       metric.Int64Counter
	acceptDuration metric.Float64Histogram
	messageAge     metric.Float64Histogram
	messageSize    metric.Int64Histogram
	inFlight       metric.Int64UpDownCounter
	waits          metric.Int64Counter
	waitDuration   metric.Float64Histogram
	recurrences    metric.Int64Counter
	probes         metric.Int64Counter
	throttled      metric.Int64Counter
	leasesLost     metric.Int64Counter
	errors         metric.Int64Counter
	logsDropped    metric.Int64Counter
	bufferDropped  metric.Int64Counter
	instanceEnds   metric.Int64Counter

	oldest       metric.Float64ObservableGauge
	wedged       metric.Int64ObservableGauge
	confirmAge   metric.Float64ObservableGauge
	consumers    metric.Int64ObservableGauge
	lastSuccess  metric.Float64ObservableGauge
	backlog      metric.Int64ObservableGauge
	unacked      metric.Int64ObservableGauge
	redelivered  metric.Int64ObservableGauge
	deadLetter   metric.Int64ObservableGauge
	registration metric.Registration
}

// sourceTwins are the operator twins and the deployment-wide receipts, on the
// default sink.
type sourceTwins struct {
	messages     metric.Int64Counter
	errors       metric.Int64Counter
	recurrences  metric.Int64Counter
	instanceEnds metric.Int64Counter
	receipts     metric.Int64Counter

	deadLetter metric.Int64ObservableGauge
	consumers  metric.Int64ObservableGauge
	oldest     metric.Float64ObservableGauge
	wedged     metric.Int64ObservableGauge
	confirmAge metric.Float64ObservableGauge
	stalestAge metric.Float64ObservableGauge
	registered metric.Registration
}

func newSourceRoute(o *SourceObserver, p *Providers) (*sourceRoute, error) {
	meter := meterFor(p)
	r := &sourceRoute{}
	var err error
	counter := func(dst *metric.Int64Counter, name, desc, unit string) {
		if err == nil {
			*dst, err = meter.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit(unit))
		}
	}
	counter(&r.messages, EventSourceMessagesMetric, "Deliveries of an event source's messages settled, by outcome; a reason and a cause where the outcome has one.", "{message}")
	counter(&r.waits, EventSourceWaitsMetric, "Times an instance of an event source began waiting, by cause.", "{wait}")
	counter(&r.recurrences, EventSourceRecurrencesMetric, "Times a message tried after every probe passed still could not be accepted.", "{recurrence}")
	counter(&r.probes, EventSourceProbesMetric, "Rounds of probes an event source's instance made while waiting, and retries of a parked message, by result.", "{probe}")
	counter(&r.throttled, EventSourceThrottledMetric, "Polls of an event source that had to wait for its rate first.", "{poll}")
	counter(&r.leasesLost, EventSourceLeasesLostMetric, "Messages the container gave back without an acknowledgement taking effect: the broker's lease ended, or the Orker gave no verdict in time.", "{message}")
	counter(&r.errors, EventSourceErrorsMetric, "Failures of an event source's instances that are not an outcome, by kind.", "{error}")
	counter(&r.logsDropped, EventSourceLogsDroppedMetric, "Bytes of an instance's output its log budget dropped.", "By")
	counter(&r.bufferDropped, EventSourceBufferDroppedMetric, "Messages an at-most-once image reported it received and never handed over.", "{message}")
	counter(&r.instanceEnds, EventSourceInstanceEndsMetric, "Attempts of an event source's instance that ended, by reason.", "{attempt}")
	if err != nil {
		return nil, err
	}
	if r.acceptDuration, err = meter.Float64Histogram(EventSourceAcceptDurationMetric,
		metric.WithDescription("From a message being handed over to its verdict, parking included."), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(acceptBuckets...)); err != nil {
		return nil, err
	}
	if r.messageAge, err = meter.Float64Histogram(EventSourceMessageAgeMetric,
		metric.WithDescription("For each accepted delivery whose message has a publish time: from that time to the run's start."), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(messageAgeBuckets...)); err != nil {
		return nil, err
	}
	if r.messageSize, err = meter.Int64Histogram(EventSourceMessageSizeMetric,
		metric.WithDescription("Body size of each message handed over."), metric.WithUnit("By")); err != nil {
		return nil, err
	}
	if r.inFlight, err = meter.Int64UpDownCounter(EventSourceInFlightMetric,
		metric.WithDescription("Messages this process's instances hold now, by phase."), metric.WithUnit("{message}")); err != nil {
		return nil, err
	}
	if r.waitDuration, err = meter.Float64Histogram(EventSourceWaitDurationMetric,
		metric.WithDescription("How long a wait lasted, recorded when it ends."), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(waitBuckets...)); err != nil {
		return nil, err
	}
	if err := r.gauges(o, meter); err != nil {
		return nil, err
	}
	return r, nil
}

func newSourceTwins(o *SourceObserver, p *Providers) (*sourceTwins, error) {
	meter := meterFor(p)
	t := &sourceTwins{}
	var err error
	counter := func(dst *metric.Int64Counter, name, desc, unit string) {
		if err == nil {
			*dst, err = meter.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit(unit))
		}
	}
	counter(&t.messages, DeploymentEventSourceMessagesMetric, "Deliveries settled by every event source's instances, by image, outcome, reason and cause.", "{message}")
	counter(&t.errors, DeploymentEventSourceErrorsMetric, "Failures of event-source instances that are not an outcome, by image and kind.", "{error}")
	counter(&t.recurrences, DeploymentEventSourceRecurrencesMetric, "Messages tried after every probe passed that still could not be accepted, by image and wait cause.", "{recurrence}")
	counter(&t.instanceEnds, DeploymentEventSourceInstanceEndsMetric, "Attempts of event-source instances that ended, by image, reason and pool.", "{attempt}")
	counter(&t.receipts, EventSourceReceiptsMetric, "Receipt records attempted, written or dropped.", "{record}")
	if err != nil {
		return nil, err
	}
	if err := t.gauges(o, meter); err != nil {
		return nil, err
	}
	return t, nil
}

// routeFor is the instruments of p's sink, built once.
func (o *SourceObserver) routeFor(p *Providers) *sourceRoute {
	r, err := o.routes.getOrBuild(p, func() (*sourceRoute, error) { return newSourceRoute(o, p) })
	if err != nil {
		o.warn("telemetry: a sink's event-source instruments could not be built; its event-source records are dropped", err)
		return nil
	}
	return r
}

func (o *SourceObserver) warn(msg string, err error) {
	if o.logger != nil {
		o.logger.Warn(msg, "error", err)
	}
}

// Instance binds the measurements of one attempt of one instance.
func (o *SourceObserver) Instance(b sourcehost.Binding) sourcehost.InstanceMetrics {
	return &sourceInstance{o: o, b: b, image: "other"}
}

// sourceInstance is one attempt's recorder.
type sourceInstance struct {
	o *SourceObserver
	b sourcehost.Binding

	mu    sync.Mutex
	image string
	// route is where its namespaced records go, nil until Route, or for good
	// where its sink is not declared or its instruments could not be built.
	route *sourceRoute
	// dropReason is why they go nowhere, "" while the instance is not routed
	// yet.
	dropReason string
	routed     bool
	read       func() sourcehost.Readings
	// gaugeDropped is the reason its gauges' drop was last counted: once for each
	// reason, not once for each collection, so that the count does not scale
	// with the scrape rate.
	gaugeDropped string
}

var _ sourcehost.InstanceMetrics = (*sourceInstance)(nil)

// Route builds nothing under the instance's lock: a route's instruments are
// built here, before the instance is live, and its gauges' callbacks take that
// lock to read it.
func (m *sourceInstance) Route(sel *orkstackv1.TelemetrySelection, uses string) {
	defer m.guard()
	var (
		route  *sourceRoute
		reason string
	)
	p, ok := m.o.sinks.ForNamespaced(sel.GetSink())
	switch {
	case !ok || p == nil:
		reason = DropReasonSinkUnknown
	case !p.cfg.MetricsEnabled():
		// Recording into a provider that exports nothing would discard the
		// record where nobody counts it.
		reason = DropReasonSinkNoMetrics
	default:
		if route = m.o.routeFor(p); route == nil {
			reason = DropReasonInstrumentsFailed
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.image, m.routed, m.route, m.dropReason = sourcehost.ImageLabel(uses), true, route, reason
}

// firstGaugeDrop reports whether a drop of the gauges for reason is yet to be
// counted, and takes it as counted.
func (m *sourceInstance) firstGaugeDrop(reason string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gaugeDropped == reason {
		return false
	}
	m.gaugeDropped = reason
	return true
}

// where is the route a namespaced record goes to and the attributes every one
// carries; nil when it goes nowhere, in which case the drop is counted.
func (m *sourceInstance) where() (*sourceRoute, []attribute.KeyValue) {
	m.mu.Lock()
	route, reason, routed, image := m.route, m.dropReason, m.routed, m.image
	m.mu.Unlock()
	if route != nil {
		return route, []attribute.KeyValue{
			attribute.String(AttrNamespace, m.b.Namespace), attribute.String(AttrESName, m.b.Name), attribute.String(AttrESImage, image)}
	}
	if !routed {
		reason = DropReasonUnrouted
	}
	m.o.sinks.DropRecords(context.Background(), SignalMetrics, reason, 1)
	return nil, nil
}

// twin is the default sink's twins and the instance's image, for a record that
// has one. Where there are none the record is a counted drop.
func (m *sourceInstance) twin() (*sourceTwins, string) {
	m.mu.Lock()
	image := m.image
	m.mu.Unlock()
	if t := m.o.twins; t != nil {
		return t, image
	}
	m.o.drop(m.o.twinsDrop)
	return nil, image
}

// drop counts one record dropped for reason. It never fails: a drop that cannot
// be counted is not.
func (o *SourceObserver) drop(reason string) {
	defer func() { _ = recover() }()
	o.sinks.DropRecords(context.Background(), SignalMetrics, reason, 1)
}

// guard recovers a panic in a record: it is counted as dropped and logged with
// its stack, at most once a minute, and never reaches the delivery.
func (m *sourceInstance) guard() {
	if r := recover(); r != nil {
		m.o.panicked("an event-source record could not be made; it is not recorded", r)
	}
}

func (o *SourceObserver) panicked(msg string, r any) {
	o.drop(DropReasonRecordPanicked)
	if o.logger == nil {
		return
	}
	now := time.Now().UnixNano()
	last := o.lastPanicLog.Load()
	if now-last < int64(time.Minute) || !o.lastPanicLog.CompareAndSwap(last, now) {
		return
	}
	o.logger.Warn("telemetry: "+msg, "panic", r, "stack", string(debug.Stack()))
}

func with(base []attribute.KeyValue, more ...attribute.KeyValue) metric.MeasurementOption {
	return metric.WithAttributes(append(base[:len(base):len(base)], more...)...)
}

func (m *sourceInstance) Settled(s sourcehost.MessageSettled) {
	defer m.guard()
	ctx := context.Background()
	outcome := []attribute.KeyValue{attribute.String(AttrESOutcome, s.Outcome)}
	full := append(outcome[:1:1], attribute.String(AttrESReason, s.Reason), attribute.String(AttrESCause, s.Cause))
	if t, image := m.twin(); t != nil {
		t.messages.Add(ctx, 1, with([]attribute.KeyValue{attribute.String(AttrESImage, image)}, full...))
	}
	r, base := m.where()
	if r == nil {
		return
	}
	r.messages.Add(ctx, 1, with(base, full...))
	r.acceptDuration.Record(ctx, s.Accept.Seconds(), with(base, outcome...))
	if s.Age > 0 {
		r.messageAge.Record(ctx, s.Age.Seconds(), with(base))
	}
}

func (m *sourceInstance) Size(bytes int64) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.messageSize.Record(context.Background(), bytes, with(base))
	}
}

func (m *sourceInstance) InFlight(phase string, delta int64) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.inFlight.Add(context.Background(), delta, with(base, attribute.String(AttrESPhase, phase)))
	}
}

func (m *sourceInstance) WaitBegan(cause string) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.waits.Add(context.Background(), 1, with(base, attribute.String(AttrESWaitCause, cause)))
	}
}

func (m *sourceInstance) WaitEnded(cause string, lasted time.Duration) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.waitDuration.Record(context.Background(), lasted.Seconds(), with(base, attribute.String(AttrESWaitCause, cause)))
	}
}

func (m *sourceInstance) Recurrence(cause string) {
	defer m.guard()
	if t, image := m.twin(); t != nil {
		t.recurrences.Add(context.Background(), 1, with([]attribute.KeyValue{attribute.String(AttrESImage, image)}, attribute.String(AttrESWaitCause, cause)))
	}
	if r, base := m.where(); r != nil {
		r.recurrences.Add(context.Background(), 1, with(base, attribute.String(AttrESWaitCause, cause)))
	}
}

func (m *sourceInstance) Probe(result string) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.probes.Add(context.Background(), 1, with(base, attribute.String(AttrESProbeResult, result)))
	}
}

func (m *sourceInstance) Throttled() {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.throttled.Add(context.Background(), 1, with(base))
	}
}

func (m *sourceInstance) LeaseLost(how string) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.leasesLost.Add(context.Background(), 1, with(base, attribute.String(AttrESLeaseLost, how)))
	}
}

func (m *sourceInstance) Error(kind string) {
	defer m.guard()
	if t, image := m.twin(); t != nil {
		t.errors.Add(context.Background(), 1, with([]attribute.KeyValue{attribute.String(AttrESImage, image)}, attribute.String(AttrESErrorKind, kind)))
	}
	if r, base := m.where(); r != nil {
		r.errors.Add(context.Background(), 1, with(base, attribute.String(AttrESErrorKind, kind)))
	}
}

func (m *sourceInstance) LogsDropped(bytes int64) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.logsDropped.Add(context.Background(), bytes, with(base))
	}
}

func (m *sourceInstance) BufferDropped(when string, n int64) {
	defer m.guard()
	if r, base := m.where(); r != nil {
		r.bufferDropped.Add(context.Background(), n, with(base, attribute.String(AttrESBufferWhen, when)))
	}
}

// Receipt is deployment-wide: it never had a namespace, so it is counted on
// the default sink and nowhere else.
func (m *sourceInstance) Receipt(result string) {
	defer m.guard()
	if t, _ := m.twin(); t != nil {
		t.receipts.Add(context.Background(), 1, metric.WithAttributes(attribute.String(AttrESReceiptResult, result)))
	}
}

func (m *sourceInstance) End(word string) {
	defer m.guard()
	if t, image := m.twin(); t != nil {
		t.instanceEnds.Add(context.Background(), 1, with([]attribute.KeyValue{attribute.String(AttrESImage, image)},
			attribute.String(AttrESInstanceEnd, word), attribute.String(AttrPool, m.b.Pool)))
	}
	if r, base := m.where(); r != nil {
		r.instanceEnds.Add(context.Background(), 1, with(base, attribute.String(AttrESInstanceEnd, word)))
	}
}

// Watch registers what the gauges read; Close takes it away. It builds nothing
// (see NewSourceObserver).
func (m *sourceInstance) Watch(read func() sourcehost.Readings) {
	defer m.guard()
	m.mu.Lock()
	m.read = read
	m.mu.Unlock()
	m.o.mu.Lock()
	m.o.live[m] = struct{}{}
	m.o.mu.Unlock()
}

func (m *sourceInstance) Close() {
	defer m.guard()
	m.o.mu.Lock()
	delete(m.o.live, m)
	m.o.mu.Unlock()
}

// reading is what one live instance's gauges read now.
type reading struct {
	inst  *sourceInstance
	route *sourceRoute
	// dropReason is why an instance with no route has none.
	dropReason string
	image      string
	r          sourcehost.Readings
}

// collect reads every live instance, outside the observer's lock: a reading
// takes the instance's own.
func (o *SourceObserver) collect() []reading {
	o.mu.Lock()
	live := make([]*sourceInstance, 0, len(o.live))
	for m := range o.live {
		live = append(live, m)
	}
	o.mu.Unlock()
	out := make([]reading, 0, len(live))
	for _, m := range live {
		m.mu.Lock()
		read, route, image, reason := m.read, m.route, m.image, m.dropReason
		m.mu.Unlock()
		if read == nil {
			continue
		}
		if r, ok := o.read(read); ok {
			if reason == "" {
				reason = DropReasonUnrouted
			}
			out = append(out, reading{inst: m, route: route, dropReason: reason, image: image, r: r})
		}
	}
	return out
}

// read is one reading, which may panic: a collection that fails would take
// every other series with it, so an instance that cannot be read is left out
// of it (telemetry never fails anything: AGENTS.md §11).
func (o *SourceObserver) read(read func() sourcehost.Readings) (r sourcehost.Readings, ok bool) {
	defer func() {
		if p := recover(); p != nil {
			o.panicked("an event-source instance could not be read; it is left out of this collection", p)
			ok = false
		}
	}()
	return read(), true
}

type sourceKey struct{ ns, name, image string }

// perSource folds the readings of the instances of one source this process runs
// into one, as events/09 §4 aggregates them: consumers add, a broker's own
// counts are one object's and take the largest, a process's oldest takes the
// largest.
type perSource struct {
	consumers, wedged int64
	oldest            time.Duration
	confirm           time.Duration
	confirmKnown      bool
	lastOK            time.Time
	backlog           *sourcehost.Backlog
}

func (a *perSource) add(r sourcehost.Readings) {
	if r.Ready {
		a.consumers++
	}
	a.wedged += int64(r.Wedged)
	a.oldest = max(a.oldest, r.OldestInFlight)
	if r.ConfirmKnown && (!a.confirmKnown || r.ConfirmAge > a.confirm) {
		a.confirm, a.confirmKnown = r.ConfirmAge, true
	}
	if r.LastPollOK.After(a.lastOK) {
		a.lastOK = r.LastPollOK
	}
	if r.Backlog != nil {
		a.backlog = maxBacklog(a.backlog, r.Backlog)
	}
}

func maxInt64Ptr(a, b *int64) *int64 {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	if *b > *a {
		return b
	}
	return a
}

func maxBacklog(a, b *sourcehost.Backlog) *sourcehost.Backlog {
	if a == nil {
		c := *b
		return &c
	}
	return &sourcehost.Backlog{
		Pending: max(a.Pending, b.Pending), Unacknowledged: max(a.Unacknowledged, b.Unacknowledged),
		Redelivered: maxInt64Ptr(a.Redelivered, b.Redelivered), DeadLetter: maxInt64Ptr(a.DeadLetter, b.DeadLetter),
	}
}

func (r *sourceRoute) gauges(o *SourceObserver, meter metric.Meter) error {
	var err error
	i64 := func(dst *metric.Int64ObservableGauge, name, desc, unit string) {
		if err == nil {
			*dst, err = meter.Int64ObservableGauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
		}
	}
	f64 := func(dst *metric.Float64ObservableGauge, name, desc, unit string) {
		if err == nil {
			*dst, err = meter.Float64ObservableGauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
		}
	}
	f64(&r.oldest, EventSourceOldestInFlightMetric, "Age of the oldest message this process holds for the source; 0 when none.", "s")
	i64(&r.wedged, EventSourceLanesWedgedMetric, "Lanes of this process's instances waiting on a step that is past its deadline.", "{lane}")
	f64(&r.confirmAge, EventSourceConfirmAgeMetric, "Seconds since the engine last confirmed this process's instances of the source; the largest among them.", "s")
	i64(&r.consumers, EventSourceConsumersMetric, "How many instances of the source this process is running, ready, whether polling or waiting.", "{consumer}")
	f64(&r.lastSuccess, EventSourceReceiveLastSuccessMetric, "Unix time of the last poll of the source this process had answered without error, quiet polls included.", "s")
	i64(&r.backlog, EventSourceBacklogMessagesMetric, "The broker's count of messages not yet delivered to this source, as the image last reported it.", "{message}")
	i64(&r.unacked, EventSourceBacklogUnackedMetric, "The broker's count of messages delivered and not yet acknowledged.", "{message}")
	i64(&r.redelivered, EventSourceBacklogRedeliveredMetric, "The broker's count of messages delivered more than once and not yet acknowledged; absent where the image reports none.", "{message}")
	i64(&r.deadLetter, EventSourceDeadLetterMetric, "Depth of the source's dead-letter queue, where the image could read one; absent otherwise, never zero.", "{message}")
	if err != nil {
		return err
	}
	r.registration, err = meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		sources := map[sourceKey]*perSource{}
		for _, rd := range o.collect() {
			if rd.route != r {
				continue
			}
			key := sourceKey{rd.inst.b.Namespace, rd.inst.b.Name, rd.image}
			a := sources[key]
			if a == nil {
				a = &perSource{}
				sources[key] = a
			}
			a.add(rd.r)
		}
		for key, a := range sources {
			set := metric.WithAttributes(attribute.String(AttrNamespace, key.ns), attribute.String(AttrESName, key.name), attribute.String(AttrESImage, key.image))
			obs.ObserveInt64(r.consumers, a.consumers, set)
			obs.ObserveInt64(r.wedged, a.wedged, set)
			obs.ObserveFloat64(r.oldest, a.oldest.Seconds(), set)
			if a.confirmKnown {
				obs.ObserveFloat64(r.confirmAge, a.confirm.Seconds(), set)
			}
			if !a.lastOK.IsZero() {
				obs.ObserveFloat64(r.lastSuccess, float64(a.lastOK.UnixNano())/1e9, set)
			}
			if b := a.backlog; b != nil {
				obs.ObserveInt64(r.backlog, b.Pending, set)
				obs.ObserveInt64(r.unacked, b.Unacknowledged, set)
				if b.Redelivered != nil {
					obs.ObserveInt64(r.redelivered, *b.Redelivered, set)
				}
				if b.DeadLetter != nil {
					obs.ObserveInt64(r.deadLetter, *b.DeadLetter, set)
				}
			}
		}
		return nil
	}, r.oldest, r.wedged, r.confirmAge, r.consumers, r.lastSuccess, r.backlog, r.unacked, r.redelivered, r.deadLetter)
	return err
}

func (t *sourceTwins) gauges(o *SourceObserver, meter metric.Meter) error {
	var err error
	i64 := func(dst *metric.Int64ObservableGauge, name, desc, unit string) {
		if err == nil {
			*dst, err = meter.Int64ObservableGauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
		}
	}
	f64 := func(dst *metric.Float64ObservableGauge, name, desc, unit string) {
		if err == nil {
			*dst, err = meter.Float64ObservableGauge(name, metric.WithDescription(desc), metric.WithUnit(unit))
		}
	}
	i64(&t.deadLetter, DeploymentEventSourceDeadLetterMetric, "The sum, by image, over the sources whose dead-letter depth this process knows now; no series where it knows none. Aggregate across processes with max, never sum.", "{message}")
	i64(&t.consumers, DeploymentEventSourceConsumersMetric, "How many event-source instances this process is running, by image and pool.", "{consumer}")
	f64(&t.oldest, DeploymentEventSourceOldestMetric, "The largest age of the oldest message held among this process's instances, by image; 0 when it holds nothing.", "s")
	i64(&t.wedged, DeploymentEventSourceLanesWedgedMetric, "Lanes of this process's instances waiting on a step past its deadline, by image and pool.", "{lane}")
	f64(&t.confirmAge, DeploymentEventSourceConfirmAgeMetric, "The largest time since the engine last confirmed this process's instances, by pool.", "s")
	f64(&t.stalestAge, DeploymentEventSourceStalestAgeMetric, "Among this process's instances that are polling, the longest time since one's last poll was answered without error, by image; 0 when none is polling.", "s")
	if err != nil {
		return err
	}
	t.registered, err = meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		type imagePool struct{ image, pool string }
		var (
			readings          = o.collect()
			now               = time.Now()
			consumers, wedged = map[imagePool]int64{}, map[imagePool]int64{}
			oldest, stalest   = map[string]time.Duration{}, map[string]time.Duration{}
			confirm           = map[string]time.Duration{}
			deadLetter        = map[string]int64{}
			bySource          = map[sourceKey]*int64{}
		)
		for _, rd := range readings {
			if rd.route == nil && rd.inst.firstGaugeDrop(rd.dropReason) {
				// Its namespaced gauges have nowhere to go: one dropped record for
				// each reason, however often it is collected. (A callback may count
				// a drop: the count was built at boot, not here.)
				o.drop(rd.dropReason)
			}
			ip := imagePool{rd.image, rd.inst.b.Pool}
			if rd.r.Ready {
				consumers[ip]++
			} else {
				consumers[ip] += 0
			}
			wedged[ip] += int64(rd.r.Wedged)
			oldest[rd.image] = max(oldest[rd.image], rd.r.OldestInFlight)
			if rd.r.ConfirmKnown {
				confirm[rd.inst.b.Pool] = max(confirm[rd.inst.b.Pool], rd.r.ConfirmAge)
			}
			if _, ok := stalest[rd.image]; !ok {
				stalest[rd.image] = 0
			}
			if rd.r.Polling {
				since := rd.r.LastPollOK
				if since.IsZero() {
					since = rd.r.Started
				}
				if !since.IsZero() {
					stalest[rd.image] = max(stalest[rd.image], max(now.Sub(since), 0))
				}
			}
			if b := rd.r.Backlog; b != nil && b.DeadLetter != nil {
				key := sourceKey{rd.inst.b.Namespace, rd.inst.b.Name, rd.image}
				bySource[key] = maxInt64Ptr(bySource[key], b.DeadLetter)
			}
		}
		for key, depth := range bySource {
			deadLetter[key.image] += *depth
		}
		for ip, n := range consumers {
			set := metric.WithAttributes(attribute.String(AttrESImage, ip.image), attribute.String(AttrPool, ip.pool))
			obs.ObserveInt64(t.consumers, n, set)
			obs.ObserveInt64(t.wedged, wedged[ip], set)
		}
		if len(oldest) == 0 {
			// "0 when it holds nothing": a series that says so, for the image no
			// instance names, rather than one that is gone.
			oldest["other"], stalest["other"] = 0, 0
		}
		for image, age := range oldest {
			obs.ObserveFloat64(t.oldest, age.Seconds(), metric.WithAttributes(attribute.String(AttrESImage, image)))
			obs.ObserveFloat64(t.stalestAge, stalest[image].Seconds(), metric.WithAttributes(attribute.String(AttrESImage, image)))
		}
		for pool, age := range confirm {
			obs.ObserveFloat64(t.confirmAge, age.Seconds(), metric.WithAttributes(attribute.String(AttrPool, pool)))
		}
		for image, n := range deadLetter {
			obs.ObserveInt64(t.deadLetter, n, metric.WithAttributes(attribute.String(AttrESImage, image)))
		}
		return nil
	}, t.deadLetter, t.consumers, t.oldest, t.wedged, t.confirmAge, t.stalestAge)
	return err
}
