package orker

import (
	"time"

	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// The words an attempt's end is counted under (events/09 §3), beyond a reason's
// own: what it was stopped for, and what became of it.
const (
	endStopped = "stopped"
	endRotated = "rotated"
	endFailed  = "failed"
)

// instanceEndWords place the reasons an attempt ends with that are not a
// failure of the source's own plain and simple, in the closed set an operator's
// alerts group by.
var instanceEndWords = map[string]string{
	eventsources.ReasonNotHeld:                   "not_held",
	eventsources.ReasonHostNotPermitted:          "not_permitted",
	eventsources.ReasonServiceStopStuck:          "stop_stuck",
	eventsources.ReasonServiceHostUnfit:          "unfit",
	eventsources.ReasonOrkerCordoned:             "evicted",
	eventsources.ReasonServiceNotReadyInTime:     "not_ready_in_time",
	eventsources.ReasonOrkerStopped:              endStopped,
	eventsources.ReasonPaused:                    endStopped,
	eventsources.ReasonDeleting:                  endStopped,
	eventsources.ReasonDeletedDocumentReappeared: endStopped,
	eventsources.ReasonDisabled:                  endStopped,
	eventsources.ReasonServiceContractUnknown:    "contract",
	eventsources.ReasonServiceProfileUnknown:     "contract",
	eventsources.ReasonServiceContractViolation:  "contract",
	eventsources.ReasonServiceConfigRejected:     "contract",
	eventsources.ReasonImageNotPermitted:         "policy",
	eventsources.ReasonSecretNotPermitted:        "policy",
	eventsources.ReasonGrantNotPermitted:         "policy",
	eventsources.ReasonIdentityNotAdmitted:       "policy",
	eventsources.ReasonMaskCapacityExceeded:      "policy",
	eventsources.ReasonResourcesUnsatisfiable:    "policy",
	eventsources.ReasonSpoolUnsatisfiable:        "policy",
	eventsources.ReasonSourceRefreshBestEffort:   "policy",
	eventsources.ReasonCredentialRefused:         "credentials",
	eventsources.ReasonCredentialNotReloaded:     "credentials",
	eventsources.ReasonCredentialRefreshFailed:   "credentials",
	eventsources.ReasonIdentityRefreshFailed:     "credentials",
	eventsources.ReasonIdentityUnavailable:       "credentials",
	eventsources.ReasonSecretUnresolved:          "credentials",
}

// instanceEndWord is how an attempt ended as the label of
// ork.event_source.instance.ends: its reason placed in the closed set, a reason
// nobody here knows being a failure, and an end with no reason, the cluster's
// own cancel, a stop.
func instanceEndWord(e instanceEnding) string {
	switch {
	case e.Reason == eventsources.ReasonServiceHostUnfit:
		return "unfit"
	case e.Evicted:
		return "evicted"
	case e.Rotated:
		return endRotated
	case e.Cancelled || e.Reason == "":
		return endStopped
	}
	if w, ok := instanceEndWords[e.Reason]; ok {
		return w
	}
	return endFailed
}

// readingsOf is what the gauges read of an instance whose Snapshot is s: it
// started at started and was last confirmed at acceptedAt (zero for never).
// A broker's count is the image's word, and is absent once the report it comes
// from is older than three status intervals, as it is where the image gave none.
func readingsOf(s sourcehost.Snapshot, started, acceptedAt, now time.Time, statusSeconds int) sourcehost.Readings {
	r := sourcehost.Readings{Ready: !s.ReadySince.IsZero(), Polling: s.State == sourcehost.StateActive, Started: started,
		LastPollOK: s.LastPollOkAt, Wedged: s.Lanes.Wedged, OldestInFlight: s.OldestInFlight}
	if !acceptedAt.IsZero() {
		r.ConfirmAge, r.ConfirmKnown = max(now.Sub(acceptedAt), 0), true
	}
	if b := s.Broker; b != nil && !b.CheckedAt.IsZero() && now.Sub(b.CheckedAt) <= 3*time.Duration(statusSeconds)*time.Second {
		r.Backlog = &sourcehost.Backlog{Pending: b.Pending, Unacknowledged: b.Unacknowledged}
		if s.RedeliveredKnown {
			n := b.Redelivered
			r.Backlog.Redelivered = &n
		}
		if s.DeadLetterKnown {
			n := b.DeadLetterDepth
			r.Backlog.DeadLetter = &n
		}
	}
	return r
}

// readings is the gauges' read of this attempt's instance now; none before it
// runs. The snapshot is taken without the attempt's lock, which what it shows
// is held back for needs.
func (h *instanceHost) readings() sourcehost.Readings {
	in := h.running()
	if in == nil {
		return sourcehost.Readings{}
	}
	s := in.Snapshot()
	h.mu.Lock()
	acceptedAt, started := h.judgment.AcceptedAt(), h.started
	status := 0
	if h.spec != nil {
		status = h.spec.Limits.StatusSeconds
	}
	h.mu.Unlock()
	return readingsOf(s, started, acceptedAt, time.Now(), status)
}
