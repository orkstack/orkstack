package orker

import (
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestInstanceEndWord: how an attempt ended is one word of a closed set
// (events/09 §3), whatever the engine, the container or a later release says.
func TestInstanceEndWord(t *testing.T) {
	fail := func(reason string) instanceEnding {
		return instanceEnding{instanceFailure: instanceFailure{Reason: reason}}
	}
	tests := []struct {
		name string
		e    instanceEnding
		want string
	}{
		{"a cancellation", instanceEnding{Cancelled: true}, "stopped"},
		{"no reason at all", instanceEnding{}, "stopped"},
		{"its age", instanceEnding{Rotated: true}, "rotated"},
		{"the Orker stopping", fail(eventsources.ReasonOrkerStopped), "stopped"},
		{"a pause", fail(eventsources.ReasonPaused), "stopped"},
		{"a delete", fail(eventsources.ReasonDeleting), "stopped"},
		{"a tombstone", fail(eventsources.ReasonDeletedDocumentReappeared), "stopped"},
		{"a disabled source", fail(eventsources.ReasonDisabled), "stopped"},
		{"not held", fail(eventsources.ReasonNotHeld), "not_held"},
		{"not permitted", fail(eventsources.ReasonHostNotPermitted), "not_permitted"},
		{"a stop it could not finish", fail(eventsources.ReasonServiceStopStuck), "stop_stuck"},
		{"a host unfit", fail(eventsources.ReasonServiceHostUnfit), "unfit"},
		{"a cordon", fail(eventsources.ReasonOrkerCordoned), "evicted"},
		{"an eviction", instanceEnding{instanceFailure: instanceFailure{Reason: eventsources.ReasonOrkerStopped}, Evicted: true}, "evicted"},
		{"an eviction for being unfit", instanceEnding{instanceFailure: instanceFailure{Reason: eventsources.ReasonServiceHostUnfit}, Evicted: true}, "unfit"},
		{"a replacement never ready", fail(eventsources.ReasonServiceNotReadyInTime), "not_ready_in_time"},
		{"a contract violation", fail(eventsources.ReasonServiceContractViolation), "contract"},
		{"a config it rejected", fail(eventsources.ReasonServiceConfigRejected), "contract"},
		{"an image not permitted", fail(eventsources.ReasonImageNotPermitted), "policy"},
		{"a secret not permitted", fail(eventsources.ReasonSecretNotPermitted), "policy"},
		{"a refused credential", fail(eventsources.ReasonCredentialRefused), "credentials"},
		{"a credential that would not refresh", fail(eventsources.ReasonCredentialRefreshFailed), "credentials"},
		{"a container that failed", fail(eventsources.ReasonServiceFailed), "failed"},
		{"a pull that failed", fail(eventsources.ReasonImagePullFailed), "failed"},
		{"a reason nobody here knows", fail("MADE_UP_BY_ANOTHER_RELEASE"), "failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := instanceEndWord(tt.e); got != tt.want {
				t.Errorf("instanceEndWord = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestReadingsOf: what the gauges read of an instance now, from what it shows of
// itself. A broker's count is the image's word and absent once its report is
// older than three status intervals, and absent where the image gave none.
func TestReadingsOf(t *testing.T) {
	now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	started, accepted := now.Add(-time.Hour), now.Add(-2*time.Minute)
	three := int64(3)
	broker := func(checked time.Time) *eventsources.BrokerDetails {
		return &eventsources.BrokerDetails{CheckedAt: checked, Pending: 40, Unacknowledged: 5, Redelivered: 2, DeadLetterDepth: 3}
	}
	tests := []struct {
		name string
		s    sourcehost.Snapshot
		want sourcehost.Readings
	}{
		{"an instance not ready", sourcehost.Snapshot{State: sourcehost.StateStarting},
			sourcehost.Readings{Started: started, ConfirmAge: 2 * time.Minute, ConfirmKnown: true}},
		{"polling", sourcehost.Snapshot{State: sourcehost.StateActive, ReadySince: now.Add(-time.Minute), LastPollOkAt: now.Add(-time.Second)},
			sourcehost.Readings{Ready: true, Polling: true, Started: started, LastPollOK: now.Add(-time.Second), ConfirmAge: 2 * time.Minute, ConfirmKnown: true}},
		{"waiting is ready and not polling", sourcehost.Snapshot{State: sourcehost.StateWaiting, ReadySince: now.Add(-time.Minute)},
			sourcehost.Readings{Ready: true, Started: started, ConfirmAge: 2 * time.Minute, ConfirmKnown: true}},
		{"lanes and the oldest held", sourcehost.Snapshot{State: sourcehost.StateActive, ReadySince: now, OldestInFlight: 7 * time.Second,
			Lanes: eventsources.LaneDetails{Wedged: 2}},
			sourcehost.Readings{Ready: true, Polling: true, Started: started, Wedged: 2, OldestInFlight: 7 * time.Second, ConfirmAge: 2 * time.Minute, ConfirmKnown: true}},
		{"a broker fresh, every count given", sourcehost.Snapshot{State: sourcehost.StateActive, ReadySince: now, Broker: broker(now.Add(-time.Minute)), RedeliveredKnown: true, DeadLetterKnown: true},
			sourcehost.Readings{Ready: true, Polling: true, Started: started, ConfirmAge: 2 * time.Minute, ConfirmKnown: true,
				Backlog: &sourcehost.Backlog{Pending: 40, Unacknowledged: 5, Redelivered: ptr(int64(2)), DeadLetter: &three}}},
		{"a broker's redelivered and dead letter not given", sourcehost.Snapshot{State: sourcehost.StateActive, ReadySince: now, Broker: broker(now.Add(-time.Minute))},
			sourcehost.Readings{Ready: true, Polling: true, Started: started, ConfirmAge: 2 * time.Minute, ConfirmKnown: true,
				Backlog: &sourcehost.Backlog{Pending: 40, Unacknowledged: 5}}},
		{"a report older than three status intervals is absent", sourcehost.Snapshot{State: sourcehost.StateActive, ReadySince: now, Broker: broker(now.Add(-91 * time.Second)), DeadLetterKnown: true},
			sourcehost.Readings{Ready: true, Polling: true, Started: started, ConfirmAge: 2 * time.Minute, ConfirmKnown: true}},
		{"a report at three status intervals is there", sourcehost.Snapshot{State: sourcehost.StateActive, ReadySince: now, Broker: broker(now.Add(-90 * time.Second)), DeadLetterKnown: true},
			sourcehost.Readings{Ready: true, Polling: true, Started: started, ConfirmAge: 2 * time.Minute, ConfirmKnown: true,
				Backlog: &sourcehost.Backlog{Pending: 40, Unacknowledged: 5, DeadLetter: &three}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := readingsOf(tt.s, started, accepted, now, 30)
			if !readingsEqual(got, tt.want) {
				t.Errorf("readings %+v (backlog %+v), want %+v (backlog %+v)", got, got.Backlog, tt.want, tt.want.Backlog)
			}
		})
	}
	t.Run("no confirmation yet", func(t *testing.T) {
		got := readingsOf(sourcehost.Snapshot{State: sourcehost.StateStarting}, started, time.Time{}, now, 30)
		if got.ConfirmKnown || got.ConfirmAge != 0 {
			t.Errorf("a confirmation age %v of one that never came", got.ConfirmAge)
		}
	})
}

func ptr[T any](v T) *T { return &v }

func readingsEqual(a, b sourcehost.Readings) bool {
	ab, bb := a.Backlog, b.Backlog
	a.Backlog, b.Backlog = nil, nil
	if a != b || (ab == nil) != (bb == nil) {
		return false
	}
	if ab == nil {
		return true
	}
	eq := func(x, y *int64) bool { return (x == nil) == (y == nil) && (x == nil || *x == *y) }
	return ab.Pending == bb.Pending && ab.Unacknowledged == bb.Unacknowledged && eq(ab.Redelivered, bb.Redelivered) && eq(ab.DeadLetter, bb.DeadLetter)
}

// TestInstanceHost_EveryLanePanicIsSaid: a lane's failures of a kind are said
// once a minute, except a panic, whose stack is always said.
func TestInstanceHost_EveryLanePanicIsSaid(t *testing.T) {
	h := &instanceHost{laneSaid: map[string]time.Time{}}
	for i := range 3 {
		if !h.laneSays("panic") {
			t.Fatalf("panic %d was not said", i)
		}
	}
	if !h.laneSays("receipt") || h.laneSays("receipt") {
		t.Fatal("another kind is said once a minute")
	}
}
