package api

import (
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/orker/sourcehost"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

var statusNow = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

var statusBounds = instanceTimes{Beat: 30 * time.Second, Confirm: 5 * time.Minute}

// running is an activity a host took a minute ago, confirmed, with a fresh
// heartbeat of its own.
func running(epoch int64, state, reason string) sourceActivity {
	return sourceActivity{Epoch: epoch, Revision: 3, Started: true, Attempt: 1, Orker: "orker-a",
		ScheduledAt: statusNow.Add(-2 * time.Minute), StartedAt: statusNow.Add(-time.Minute), HeartbeatAt: statusNow.Add(-5 * time.Second),
		Details: eventsources.HeartbeatDetails{V: 1, Epoch: epoch, State: state, Reason: reason}, DetailsOK: true, Confirm: confirmPresent}
}

// waiting is an activity no host has taken since it was scheduled ago.
func waiting(epoch int64, ago time.Duration) sourceActivity {
	return sourceActivity{Epoch: epoch, Revision: 4, Attempt: 1, ScheduledAt: statusNow.Add(-ago)}
}

func with(a sourceActivity, edit func(*sourceActivity)) sourceActivity { edit(&a); return a }

// TestInstanceOf_ByTheRulesOfASourcesStatus: each row of the rules, and that
// nothing an attempt says of itself is shown before it has confirmed.
func TestInstanceOf_ByTheRulesOfASourcesStatus(t *testing.T) {
	polled := hostFacts{PolledKnown: true, Polled: true}
	cases := []struct {
		name          string
		acts          []sourceActivity
		hosts         hostFacts
		state, reason string
		orker         string
	}{
		{name: "no activity", state: instanceStarting, reason: eventsources.ReasonNotConverged},
		{name: "scheduled under 30 s", acts: []sourceActivity{waiting(1, 10*time.Second)}, hosts: polled, state: instanceStarting},
		{name: "scheduled, no host polled", acts: []sourceActivity{waiting(1, time.Minute)}, hosts: hostFacts{PolledKnown: true},
			state: instanceStarting, reason: eventsources.ReasonSourceHostUnavailable},
		{name: "scheduled, hosts polled", acts: []sourceActivity{waiting(1, time.Minute)}, hosts: polled,
			state: instanceStarting, reason: eventsources.ReasonSourceHostFull},
		{name: "scheduled, whether hosts polled not known", acts: []sourceActivity{waiting(1, time.Minute)},
			state: instanceStarting, reason: eventsources.ReasonSourceHostFull},
		{name: "no host serves the namespace", acts: []sourceActivity{waiting(1, 5*time.Second)}, hosts: hostFacts{PolledKnown: true, Polled: true, NamespaceNotServed: true},
			state: instanceStarting, reason: eventsources.ReasonSourceHostUnavailable},
		{name: "waiting to be retried", acts: []sourceActivity{with(waiting(1, time.Minute), func(a *sourceActivity) {
			a.Retrying, a.Attempt, a.LastFailure, a.NextAttemptAt = true, 3, "SERVICE_EXITED", statusNow.Add(20*time.Second)
		})}, hosts: polled, state: instanceStarting, reason: eventsources.ReasonSourceRestarting},
		{name: "started, confirmed, fresh heartbeat", acts: []sourceActivity{running(1, sourcehost.StateActive, "")}, state: instanceActive, orker: "orker-a"},
		{name: "started, heartbeat says invalid", acts: []sourceActivity{running(1, sourcehost.StateInvalid, "CONFIG_INVALID")},
			state: instanceInvalid, reason: "CONFIG_INVALID", orker: "orker-a"},
		{name: "started, heartbeat stale", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) {
			a.HeartbeatAt = statusNow.Add(-31 * time.Second)
		})}, state: instanceStarting, orker: "orker-a"},
		{name: "started, heartbeat older than the attempt", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) {
			a.HeartbeatAt = a.StartedAt.Add(-time.Second)
		})}, state: instanceStarting, orker: "orker-a"},
		{name: "started, heartbeat of another epoch", acts: []sourceActivity{with(running(2, sourcehost.StateActive, ""), func(a *sourceActivity) {
			a.Details.Epoch = 1
		})}, state: instanceStarting, orker: "orker-a"},
		{name: "started, no heartbeat yet", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) { a.DetailsOK = false })},
			state: instanceStarting, orker: "orker-a"},
		{name: "started, not confirmed yet", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) { a.Confirm = confirmAbsent })},
			state: instanceStarting, orker: "orker-a"},
		{name: "started, unconfirmed past two intervals", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) {
			a.Confirm, a.StartedAt = confirmAbsent, statusNow.Add(-11*time.Minute)
		})}, state: instanceStarting, reason: eventsources.ReasonInstanceUnconfirmed, orker: "orker-a"},
		{name: "started, confirm record unread", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) { a.Confirm = confirmUnread })},
			state: instanceStarting, orker: "orker-a"},
		{name: "stopping", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) {
			a.CancelRequested = true
		})}, state: instanceStopping, orker: "orker-a"},
		{name: "stop stuck", acts: []sourceActivity{with(running(1, sourcehost.StateActive, ""), func(a *sourceActivity) {
			a.CancelRequested, a.GoneOnWithout = true, true
		})}, state: instanceStopping, reason: eventsources.ReasonInstanceStopStuck, orker: "orker-a"},
		{name: "a replacement waits beside a running one", acts: []sourceActivity{waiting(2, time.Minute), running(1, sourcehost.StateActive, "")},
			hosts: polled, state: instanceActive, orker: "orker-a"},
		{name: "neither started: the older one's wait", acts: []sourceActivity{waiting(2, 5*time.Second), waiting(1, time.Minute)},
			hosts: polled, state: instanceStarting, reason: eventsources.ReasonSourceHostFull},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := instanceOf(statusNow, 0, c.acts, c.hosts, statusBounds)
			if got.State != c.state || got.Reason != c.reason || got.Orker != c.orker {
				t.Fatalf("%+v; want %s %q on %q", got, c.state, c.reason, c.orker)
			}
			if got.State != instanceActive && got.State != instanceInvalid && !got.ReportedAt.IsZero() {
				t.Fatalf("a report was shown for an instance whose report is not read: %+v", got)
			}
		})
	}
}

// What is read of a retried instance: its attempt, its failure and its next
// start.
func TestInstanceOf_ARetriedInstanceSaysWhenItStartsAgain(t *testing.T) {
	next := statusNow.Add(20 * time.Second)
	got := instanceOf(statusNow, 2, []sourceActivity{with(waiting(1, time.Minute), func(a *sourceActivity) {
		a.Retrying, a.Attempt, a.LastFailure, a.NextAttemptAt = true, 3, "SERVICE_EXITED", next
	})}, hostFacts{}, statusBounds)
	if got.Index != 2 || got.Attempt != 3 || got.LastFailure != "SERVICE_EXITED" || !got.NextStartAt.Equal(next) {
		t.Fatalf("%+v", got)
	}
}

// Every word an Orker's heartbeat can say of an instance is read, and
// stopping is the workflow's to say, never the heartbeat's.
func TestHeartbeatStates_AreTheOrkersWords(t *testing.T) {
	for _, word := range []string{sourcehost.StateStarting, sourcehost.StateActive, sourcehost.StateWaiting, sourcehost.StateInvalid, sourcehost.StateUnreachable} {
		if _, ok := heartbeatStates[word]; !ok {
			t.Errorf("the Orker's %q is not read", word)
		}
	}
	if _, ok := heartbeatStates[sourcehost.StateStopping]; ok {
		t.Error("a heartbeat's stopping is read; a stop is the workflow's")
	}
}

// The engine reads an instance as unconfirmed past two of the Orker's own
// confirmation intervals, so the two are one figure.
func TestSourceConfirmEvery_IsTheOrkers(t *testing.T) {
	if sourceConfirmEvery != sourcehost.ConfirmEvery {
		t.Fatalf("the engine reads %s; the Orker confirms every %s", sourceConfirmEvery, sourcehost.ConfirmEvery)
	}
}
