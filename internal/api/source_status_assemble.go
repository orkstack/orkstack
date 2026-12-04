package api

import (
	"slices"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// confirmedOf says what the store holds of one attempt's confirm record.
type confirmedOf func(index int32, epoch int64, attempt int32) confirmFact

// continuedNote is how long OrkStack's own restart of a source is noted.
const continuedNote = 24 * time.Hour

// sourceConfirmEvery is how often an Orker confirms a running instance at
// the door (the Orker's sourcehost.ConfirmEvery; a test holds them equal).
const sourceConfirmEvery = 5 * time.Minute

// instanceStates are the proto's words for an instance's state.
var instanceStates = map[string]orkstackv1.InstanceState{
	instanceStarting:    orkstackv1.InstanceState_INSTANCE_STATE_STARTING,
	instanceActive:      orkstackv1.InstanceState_INSTANCE_STATE_ACTIVE,
	instanceWaiting:     orkstackv1.InstanceState_INSTANCE_STATE_WAITING,
	instanceInvalid:     orkstackv1.InstanceState_INSTANCE_STATE_INVALID,
	instanceUnreachable: orkstackv1.InstanceState_INSTANCE_STATE_UNREACHABLE,
	instanceStopping:    orkstackv1.InstanceState_INSTANCE_STATE_STOPPING,
}

// sourceStates is the source's state for the best of its instances, best
// first: the one closest to consuming.
var sourceStates = []struct {
	instance string
	source   orkstackv1.EventSourceState
}{
	{instanceActive, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_ACTIVE},
	{instanceWaiting, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_WAITING},
	{instanceUnreachable, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_UNREACHABLE},
	{instanceInvalid, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_INVALID},
	{instanceStarting, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING},
	{instanceStopping, orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING},
}

// assembleStatus is a running source's status from one describe of its
// workflow, the confirm records of the attempts it shows started, and what
// is known of the source hosts of each channel. It decides nothing.
func assembleStatus(now time.Time, read engine.SourceStatusRead, confirmed confirmedOf, hosts map[string]hostFacts) *orkstackv1.EventSourceStatus {
	st := &orkstackv1.EventSourceStatus{Release: read.Release, Pending: -1, Unacknowledged: -1, Redelivered: -1, WaitingConsumers: -1, DeadLetterDepth: -1}
	if !read.Found || !read.Open {
		st.State, st.Reason, st.Message = orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING, eventsources.ReasonNotConverged, "being started"
		return st
	}
	if read.CarryUnknown {
		st.State, st.Reason, st.Message = orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING, eventsources.ReasonNotConverged,
			"what runs it is in a format this engine does not read: ask an engine of the release that last ran it"
		return st
	}
	c := read.Carry
	bounds := instanceTimes{Beat: c.Pinned.Heartbeat, Confirm: sourceConfirmEvery, RestartBase: c.Pinned.RestartBase, RestartMax: c.Pinned.RestartMax}
	revisions := revisionsOf(c)
	listed := listedEpochs(read.Now)

	// The activities of each index; an index the workflow wants with none is
	// listed too.
	byIndex := map[int32][]sourceActivity{}
	for i := range read.Now.Wanted {
		byIndex[i] = nil
	}
	for _, a := range read.Activities {
		digest, isListed := listed[epochKey{a.Index, a.Epoch}]
		act := sourceActivity{Epoch: a.Epoch, Revision: revisions[digest], Started: a.Started, CancelRequested: a.CancelRequested,
			Attempt: a.Attempt, ScheduledAt: a.ScheduledAt, StartedAt: a.StartedAt, HeartbeatAt: a.HeartbeatAt, Details: a.Details,
			DetailsOK: a.DetailsOK, Retrying: a.Retrying, LastFailure: a.LastFailure, NextAttemptAt: a.NextAttemptAt, Orker: a.Worker,
			GoneOnWithout: a.CancelRequested && !isListed}
		if a.Started {
			act.Confirm = confirmed(a.Index, a.Epoch, a.Attempt)
		}
		byIndex[a.Index] = append(byIndex[a.Index], act)
	}
	indexes := make([]int32, 0, len(byIndex))
	for i := range byIndex {
		indexes = append(indexes, i)
	}
	slices.Sort(indexes)

	pool := hosts[queueOf(c)]
	best := len(sourceStates)
	var bestView instanceView
	var reported *eventsources.BrokerDetails
	for _, i := range indexes {
		acts := byIndex[i]
		v := instanceOf(now, i, acts, poolFacts(pool, acts), bounds)
		st.Instances = append(st.Instances, instanceRow(v))
		if v.State == instanceActive {
			st.InstancesReady++
			for _, a := range acts {
				if reported == nil && a.Started && a.DetailsOK && a.Details.Epoch == a.Epoch && a.Details.Broker != nil {
					reported = a.Details.Broker
				}
			}
		}
		for rank, s := range sourceStates {
			if s.instance == v.State && rank < best {
				best, bestView = rank, v
			}
		}
		if st.WaitingRevision == nil {
			st.WaitingRevision = waitingOf(now, c, acts, pool)
		}
	}
	switch {
	case best == 0:
		st.State = sourceStates[best].source
	case best < len(sourceStates):
		st.State, st.Reason, st.Message = sourceStates[best].source, bestView.Reason, bestView.Message
	default:
		st.State, st.Reason, st.Message = orkstackv1.EventSourceState_EVENT_SOURCE_STATE_STARTING, eventsources.ReasonNotConverged, "nothing is running yet"
	}
	if c.Good != nil {
		st.AppliedRevision = c.Good.Revision
	}
	if f := c.Failed; f != nil {
		st.FailedRevision = &orkstackv1.RevisionFailure{Revision: f.Revision, Reason: f.Reason}
		if !f.At.IsZero() {
			st.FailedRevision.At = timestamppb.New(f.At)
		}
		st.Warnings = append(st.Warnings, eventsources.ReasonRevisionFailed)
	}
	if reported != nil {
		brokerFacts(st, reported)
	}
	if b := c.Pinned; b.BudgetEvents > 0 && read.Now.Events > 2*b.BudgetEvents || b.BudgetBytes > 0 && read.Now.Bytes > 2*b.BudgetBytes {
		st.Warnings = append(st.Warnings, eventsources.ReasonHistoryHigh)
	}
	if k := c.Continued; k != nil && k.How != eventsource.EndedPurged && now.Sub(k.When) < continuedNote {
		st.Warnings = append(st.Warnings, eventsources.ReasonContinued)
	}
	return st
}

// queueOf is the channel of the source hosts its instances run on.
func queueOf(c eventsource.Carry) string {
	if c.Good != nil && c.Good.Queue != "" {
		return c.Good.Queue
	}
	if c.Target != nil {
		return c.Target.Queue
	}
	return ""
}

type epochKey struct {
	index int32
	epoch int64
}

// listedEpochs is the digest of every epoch the workflow's memo lists.
func listedEpochs(n eventsource.Now) map[epochKey]string {
	out := map[epochKey]string{}
	for i, s := range n.Slots {
		if s.Current.Epoch > 0 {
			out[epochKey{i, s.Current.Epoch}] = s.Current.Digest
		}
		if s.Replacement != nil {
			out[epochKey{i, s.Replacement.Epoch}] = s.Replacement.Digest
		}
	}
	return out
}

// revisionsOf is the revision of each digest the carry knows.
func revisionsOf(c eventsource.Carry) map[string]int64 {
	out := map[string]int64{}
	if c.Failed != nil {
		out[c.Failed.Digest] = c.Failed.Revision
	}
	for _, s := range []*eventsource.Spec{c.Target, c.Good} {
		if s != nil {
			out[s.Digest] = s.Revision
		}
	}
	return out
}

// poolFacts is the pool's facts, with a namespace no host serves where an
// attempt's own failure says so.
func poolFacts(pool hostFacts, acts []sourceActivity) hostFacts {
	for _, a := range acts {
		if !a.Started && a.LastFailure == eventsources.ReasonNamespaceNotServed {
			pool.NamespaceNotServed = true
		}
	}
	return pool
}

// waitingOf is the revision whose replacement waits beside a running
// instance of an index, if one does.
func waitingOf(now time.Time, c eventsource.Carry, acts []sourceActivity, pool hostFacts) *orkstackv1.RevisionWaiting {
	if c.Target == nil || !slices.ContainsFunc(acts, func(a sourceActivity) bool { return a.Started }) {
		return nil
	}
	for _, a := range acts {
		if a.Started || a.Revision != c.Target.Revision {
			continue
		}
		reason, _ := waitReason(now, a, poolFacts(pool, []sourceActivity{a}))
		if reason == "" {
			return nil
		}
		w := &orkstackv1.RevisionWaiting{Revision: a.Revision, Reason: reason, LastFailure: a.LastFailure}
		if !a.ScheduledAt.IsZero() {
			w.Since = timestamppb.New(a.ScheduledAt)
		}
		if a.Retrying && !a.NextAttemptAt.IsZero() {
			w.NextStartAt = timestamppb.New(a.NextAttemptAt)
		}
		return w
	}
	return nil
}

// instanceRow is one instance as the proto says it.
func instanceRow(v instanceView) *orkstackv1.EventSourceInstance {
	row := &orkstackv1.EventSourceInstance{Index: v.Index, State: instanceStates[v.State], Reason: v.Reason, Attempt: v.Attempt,
		OrkerId: v.Orker, LastFailure: v.LastFailure, Revision: v.Revision, Held: v.Held}
	for _, t := range []struct {
		at  time.Time
		set **timestamppb.Timestamp
	}{{v.StartedAt, &row.StartedAt}, {v.ReportedAt, &row.ReportedAt}, {v.NextStartAt, &row.NextStartAt}, {v.HeldSince, &row.HeldSince}} {
		if !t.at.IsZero() {
			*t.set = timestamppb.New(t.at)
		}
	}
	if v.RestartDelay > 0 {
		row.RestartDelay = durationpb.New(v.RestartDelay)
	}
	return row
}

// brokerFacts copies what the image last reported of its broker.
func brokerFacts(st *orkstackv1.EventSourceStatus, b *eventsources.BrokerDetails) {
	st.Pending, st.Unacknowledged, st.Redelivered, st.DeadLetterDepth = b.Pending, b.Unacknowledged, b.Redelivered, b.DeadLetterDepth
	st.MaxDeliveries = int32(min(b.MaxDeliveries, 1<<31-1))
	st.Lease = durationpb.New(time.Duration(b.LeaseSeconds) * time.Second)
	st.Retention = durationpb.New(time.Duration(b.RetentionSeconds) * time.Second)
	if !b.CheckedAt.IsZero() {
		st.CheckedAt = timestamppb.New(b.CheckedAt)
	}
}

// statusHandover is what a source on a release the deployment no longer
// routes to waits for, from its own describe and one read of the releases;
// nil for one on a routed release. A walk's count of the pool's room is not
// made here, so the pool's free slots are not known (-1).
func statusHandover(read engine.SourceStatusRead, obs engine.ReleaseObservation, self string) *orkstackv1.EventSourceHandover {
	r := obs.Routing
	if read.Release == "" || read.Release == r.Current || read.Release == r.Ramping && r.RampPercent > 0 {
		return nil
	}
	h := &orkstackv1.EventSourceHandover{SlotsNeeded: max(read.Now.Wanted, read.Now.Source.Instances, 0), PoolSlotsFree: -1,
		CarryJudged: self != "" && self == r.Current}
	if f := read.Carry.Failed; f != nil && f.Refused {
		h.AdmissionRefusal = f.Reason
	}
	switch {
	case obs.EngineReplicas[read.Release] == 0:
		h.State, h.Block = orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED, orkstackv1.HandoverBlock_HANDOVER_BLOCK_NO_ENGINE
		h.Detail = `no engine of its release is left to run it; see the operator's guide, docs/DEPLOY.md, "A blocked event source"`
	case r.Ramping != "" && r.RampPercent > 0:
		h.State, h.Block = orkstackv1.HandoverState_HANDOVER_STATE_HELD, orkstackv1.HandoverBlock_HANDOVER_BLOCK_RAMP
		h.Detail = "a ramp stands; it is handed over once the ramp ends"
	default:
		h.State = orkstackv1.HandoverState_HANDOVER_STATE_WAITING
	}
	return h
}
