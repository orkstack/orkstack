package api

import (
	"cmp"
	"slices"
	"time"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// What an instance's status is read from. A source's status is derived on
// read and never stored: from one describe of its workflow, the confirm
// records of the attempts that describe shows started, and the pool's source
// hosts. Every fact keeps the time it is of.

// confirmFact is what the store says of an attempt's confirm record.
type confirmFact int

const (
	// confirmNotAsked: the attempt is not started, so nothing was read.
	confirmNotAsked confirmFact = iota
	confirmPresent
	// confirmAbsent: the record is definitely not there.
	confirmAbsent
	// confirmUnread: the read failed; nothing is concluded from it.
	confirmUnread
)

// sourceActivity is one activity of an index, as the describe shows it.
type sourceActivity struct {
	Epoch           int64
	Revision        int64
	Started         bool
	CancelRequested bool
	Attempt         int32
	ScheduledAt     time.Time
	// StartedAt is when this attempt was taken.
	StartedAt time.Time
	// HeartbeatAt is the cluster's time of the last heartbeat, of whichever
	// attempt sent it.
	HeartbeatAt time.Time
	// Details is the last heartbeat's details; DetailsOK false where there
	// are none or they do not read.
	Details   eventsources.HeartbeatDetails
	DetailsOK bool
	// Retrying: an attempt failed and the next waits for NextAttemptAt.
	Retrying      bool
	LastFailure   string
	NextAttemptAt time.Time
	Orker         string
	Confirm       confirmFact
	// GoneOnWithout: its stop was asked, and the workflow's memo no longer
	// lists it, which it does once the stop has taken past its cancel wait.
	GoneOnWithout bool
}

// hostFacts is what is known of the pool's source hosts.
type hostFacts struct {
	// Polled: a source host asked for work on the pool in the last minute.
	// PolledKnown is false where that could not be read.
	PolledKnown, Polled bool
	// NamespaceNotServed is true only where the pool's answered source hosts
	// are known and none of them serves the source's namespace.
	NamespaceNotServed bool
}

// instanceTimes are the bounds the rules read.
type instanceTimes struct {
	// Beat is how old a heartbeat may be and still be read: three beats.
	Beat time.Duration
	// Confirm is the Orker's confirmation interval.
	Confirm time.Duration
	// RestartBase and RestartMax are the run's pinned restart spacing: a restart
	// waits RestartBase doubled per attempt, at most RestartMax. 0 pins none.
	RestartBase, RestartMax time.Duration
}

// instanceView is one row of a source's instances.
type instanceView struct {
	Index       int32
	State       string
	Reason      string
	Message     string
	Attempt     int32
	Orker       string
	StartedAt   time.Time
	ReportedAt  time.Time
	LastFailure string
	Revision    int64
	NextStartAt time.Time
	Held        string
	HeldSince   time.Time
	// RestartDelay is how long a restart of it would wait now: 0 for none.
	RestartDelay time.Duration
}

// The instance states, as EventSourceInstance names them.
const (
	instanceStarting    = "STARTING"
	instanceActive      = "ACTIVE"
	instanceWaiting     = "WAITING"
	instanceInvalid     = "INVALID"
	instanceUnreachable = "UNREACHABLE"
	instanceStopping    = "STOPPING"
)

// heartbeatTextMax bounds a reason or a wait read from a heartbeat.
const heartbeatTextMax = 256

// unscheduledFor is how long an activity may wait for a host before the
// wait is named.
const unscheduledFor = 30 * time.Second

// waitReason is why an activity that no host holds now waits; "" for one
// scheduled under 30 seconds ago.
func waitReason(now time.Time, a sourceActivity, hosts hostFacts) (reason, message string) {
	switch {
	case hosts.NamespaceNotServed:
		return eventsources.ReasonSourceHostUnavailable, "none of the pool's source hosts serves this source's namespace (orker.namespaces)"
	case a.Retrying:
		return eventsources.ReasonSourceRestarting, "its last attempt failed; it is started again when its next start is due"
	case now.Sub(a.ScheduledAt) < unscheduledFor:
		return "", ""
	case !hosts.PolledKnown:
		// Never said full where nobody could tell.
		return "", "it waits for a source host; whether one asks for work on this pool could not be read just now"
	case !hosts.Polled:
		return eventsources.ReasonSourceHostUnavailable, "no source host has asked for work on this pool in the last minute"
	default:
		return eventsources.ReasonSourceHostFull, "every source host of the pool is at its maximum or has no room"
	}
}

// instanceOf is one index's row, from its activities: none, one, or one and
// its replacement. Nothing an attempt says of itself is shown until the
// engine has its confirmation and a heartbeat of that attempt.
func instanceOf(now time.Time, index int32, acts []sourceActivity, hosts hostFacts, bounds instanceTimes) instanceView {
	v := instanceView{Index: index, State: instanceStarting}
	if len(acts) == 0 {
		v.Reason, v.Message = eventsources.ReasonNotConverged, "it is being scheduled"
		return v
	}
	acts = slices.Clone(acts)
	slices.SortFunc(acts, func(a, b sourceActivity) int { return cmp.Compare(a.Epoch, b.Epoch) })
	// The started one is the instance; with none started, the older one's
	// wait is the reason.
	shown := acts[0]
	for _, a := range acts {
		if a.Started {
			shown = a
			break
		}
	}
	v.Attempt, v.Revision, v.LastFailure = shown.Attempt, shown.Revision, shown.LastFailure
	v.RestartDelay = restartDelay(bounds.RestartBase, bounds.RestartMax, shown.Attempt)
	if !shown.Started {
		if shown.Retrying {
			v.NextStartAt = shown.NextAttemptAt
		}
		v.Reason, v.Message = waitReason(now, shown, hosts)
		return v
	}
	v.Orker, v.StartedAt = shown.Orker, shown.StartedAt
	switch {
	case shown.CancelRequested:
		v.State = instanceStopping
		if shown.GoneOnWithout {
			v.Reason, v.Message = eventsources.ReasonInstanceStopStuck, "its container did not stop in time; OrkStack went on without it"
		}
		return v
	case shown.Confirm == confirmUnread:
		v.Message = "the engine could not read its record just now"
		return v
	case shown.Confirm == confirmAbsent:
		if now.Sub(shown.StartedAt) > 2*bounds.Confirm {
			v.Reason, v.Message = eventsources.ReasonInstanceUnconfirmed, "what holds it has not shown the engine who it is; it is scheduled again"
		}
		return v
	case shown.Confirm != confirmPresent:
		return v
	}
	// A heartbeat of this attempt: later than its start, of its epoch, and no
	// older than three beats. Details an earlier attempt left are not its.
	if !shown.DetailsOK || shown.Details.Epoch != shown.Epoch || !shown.HeartbeatAt.After(shown.StartedAt) || now.Sub(shown.HeartbeatAt) > bounds.Beat {
		return v
	}
	d := shown.Details
	// What a container's Orker reported is held to the bounds it is written
	// with, whatever wrote it.
	v.ReportedAt, v.Held, v.HeldSince = shown.HeartbeatAt, eventsources.SafeText(d.Held, heartbeatTextMax), d.HeldSince
	if state, ok := heartbeatStates[d.State]; ok {
		v.State, v.Reason = state, eventsources.SafeText(d.Reason, heartbeatTextMax)
	}
	return v
}

// restartDelay is how long a restart of the activity's attempt waits under the
// engine's retry policy (initial interval base, coefficient 2, maximum bound,
// internal/engine's source workflow): base doubled attempt-1 times, at most
// bound. 0 for no attempt yet or no pinned spacing.
func restartDelay(base, bound time.Duration, attempt int32) time.Duration {
	if attempt < 1 || base <= 0 || bound <= 0 {
		return 0
	}
	d := min(base, bound)
	for n := int32(1); n < attempt && d < bound; n++ {
		if d > bound/2 {
			return bound
		}
		d *= 2
	}
	return min(d, bound)
}

// heartbeatStates are the words an Orker's heartbeat says of an instance it
// runs, and the state each is shown as. A word not here leaves STARTING.
var heartbeatStates = map[string]string{
	"active":      instanceActive,
	"waiting":     instanceWaiting,
	"invalid":     instanceInvalid,
	"unreachable": instanceUnreachable,
	"starting":    instanceStarting,
}
