package webhooks_test

import (
	"context"
	"encoding/json/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/testsupport/webhooktest"
	"github.com/orkstack/orkstack/pkg/webhooks"
)

// withheldCounter records what the notifier says it withheld.
type withheldCounter struct {
	mu      sync.Mutex
	reasons []string
}

func (c *withheldCounter) count(_ context.Context, namespace, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reasons = append(c.reasons, namespace+"/"+reason)
}

func (c *withheldCounter) got() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.reasons)
}

// sealedFixture is a registry of two subscriptions, a launcher that records
// what it was handed, and a notifier that counts what it withheld.
func sealedFixture(t *testing.T) (*webhooks.Notifier, *dedupingLauncher, *withheldCounter) {
	t.Helper()
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook"})
	mustRegister(t, registry, webhooks.Registration{URL: "https://b.example/hook"})
	launcher := &dedupingLauncher{}
	withheld := &withheldCounter{}
	notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{Launcher: launcher, OnWithheld: withheld.count})
	return notifier, launcher, withheld
}

// TestNotifier_WithholdsARunWhoseDataIsEncrypted: a delivery of a run whose
// payloads are encrypted would carry its input, output and origin to the
// subscriber in plaintext, so it is started for no subscription that has not
// accepted that, and no subscription can yet: each one withheld is counted,
// with its reason, and nothing reaches the launcher. (control: the same
// delivery of a run that is not encrypted is started for both.)
func TestNotifier_WithholdsARunWhoseDataIsEncrypted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
		started   int
		withheld  []string
	}{
		{"a run whose data is encrypted", true, 0, []string{"default/plaintext_not_acknowledged", "default/plaintext_not_acknowledged"}},
		{"a run whose data is not", false, 2, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notifier, launcher, withheld := sealedFixture(t)
			delivery := sampleDelivery()
			delivery.Namespace = "default"
			delivery.PayloadEncrypted = tc.encrypted
			notifier.Notify(context.Background(), delivery)
			if err := notifier.Wait(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(launcher.started) != tc.started {
				t.Errorf("started %d deliveries, want %d", len(launcher.started), tc.started)
			}
			if got := withheld.got(); !slices.Equal(got, tc.withheld) {
				t.Errorf("withheld %v, want %v", got, tc.withheld)
			}
		})
	}
}

// TestQueueEnding_WithholdsARunWhoseDataIsEncrypted: the ending the archive
// sweep queues for a run that did not publish it is withheld the same way,
// and is not a delivery the launcher refused, so the sweep does not try it
// again. (control: an ending of a run that is not encrypted is queued.)
func TestQueueEnding_WithholdsARunWhoseDataIsEncrypted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
		started   int
		withheld  int
	}{
		{"a run whose data is encrypted", true, 0, 2},
		{"a run whose data is not", false, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notifier, launcher, withheld := sealedFixture(t)
			ending := sampleDelivery()
			ending.Namespace = "default"
			ending.Event, ending.Status = webhooks.EventRunFailed, "FAILED"
			ending.PayloadEncrypted = tc.encrypted
			refused, err := notifier.QueueEnding(context.Background(), ending)
			if err != nil || len(refused) != 0 {
				t.Fatalf("QueueEnding = %v, %v; want nothing refused", refused, err)
			}
			if len(launcher.started) != tc.started || len(withheld.got()) != tc.withheld {
				t.Errorf("started %d and withheld %d, want %d and %d", len(launcher.started), len(withheld.got()), tc.started, tc.withheld)
			}
		})
	}
}

// TestDelivery_EncryptedIsNeverEncoded: the mark is the notifier's to read,
// and is part of neither the body a subscriber is sent nor the delivery a
// workflow records as its input.
func TestDelivery_EncryptedIsNeverEncoded(t *testing.T) {
	plain, sealed := sampleDelivery(), sampleDelivery()
	sealed.PayloadEncrypted = true
	a, err := plain.Body()
	if err != nil {
		t.Fatal(err)
	}
	b, err := sealed.Body()
	if err != nil {
		t.Fatal(err)
	}
	if string(a) != string(b) {
		t.Fatalf("the mark changed the body:\n%s\n%s", a, b)
	}
	for _, encode := range []func(any) ([]byte, error){stablejson.Marshal, func(v any) ([]byte, error) { return json.Marshal(v) }} {
		a, err := encode(plain)
		if err != nil {
			t.Fatal(err)
		}
		b, err := encode(sealed)
		if err != nil {
			t.Fatal(err)
		}
		if string(a) != string(b) {
			t.Fatalf("the mark is encoded with the delivery:\n%s\n%s", a, b)
		}
	}
}

// TestNotifier_DeliversAnEncryptedRunOnlyWhereItWasAcknowledged: a
// subscription registered as accepting encrypted runs' data in plaintext is
// sent such a run; one that was not is not. (control: the same run, not
// encrypted, goes to both.)
func TestNotifier_DeliversAnEncryptedRunOnlyWhereItWasAcknowledged(t *testing.T) {
	registry := webhooks.NewRegistry(webhooks.WithDestinationPolicy(webhooktest.LoopbackPolicy()))
	accepted := mustRegister(t, registry, webhooks.Registration{URL: "https://a.example/hook", AcknowledgePlaintextRuns: true})
	mustRegister(t, registry, webhooks.Registration{URL: "https://b.example/hook"})
	if !accepted.AcceptsPlaintextRuns() {
		t.Fatal("a subscription registered as accepting does not say so")
	}
	for _, encrypted := range []bool{true, false} {
		launcher, withheld := &recordingLauncher{}, &withheldCounter{}
		notifier := webhooks.NewNotifier(registry, nil, webhooks.NotifierOptions{Launcher: launcher, OnWithheld: withheld.count})
		delivery := sampleDelivery()
		delivery.Namespace, delivery.PayloadEncrypted = "default", encrypted
		notifier.Notify(context.Background(), delivery)
		if err := notifier.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		want := []string{"https://a.example/hook", "https://b.example/hook"}
		if encrypted {
			want = []string{"https://a.example/hook"}
		}
		if got := launcher.urls(); !slices.Equal(got, want) {
			t.Errorf("encrypted=%v: started for %v, want %v", encrypted, got, want)
		}
	}
}

// TestWebhook_AnAcknowledgmentIsForOneURLAndOneScope: consent to send a
// sealed run's data somewhere is not carried to another address, nor to a
// wider or other reach, when only the subscription's URL or scope is changed.
func TestWebhook_AnAcknowledgmentIsForOneURLAndOneScope(t *testing.T) {
	base := webhooks.Webhook{ID: "wh-1", URL: "https://a.example/hook", Namespace: "payments"}
	base.PlaintextAck = webhooks.AcknowledgmentOf(base)
	if !base.AcceptsPlaintextRuns() {
		t.Fatal("an acknowledgment of the subscription as it is does not count")
	}
	for name, change := range map[string]func(*webhooks.Webhook){
		"another URL":            func(w *webhooks.Webhook) { w.URL = "https://b.example/hook" },
		"the whole deployment":   func(w *webhooks.Webhook) { w.Namespace = "" },
		"another namespace":      func(w *webhooks.Webhook) { w.Namespace = "billing" },
		"narrowed to an Orkflow": func(w *webhooks.Webhook) { w.OrkflowName = "deploy" },
	} {
		moved := base
		change(&moved)
		if moved.AcceptsPlaintextRuns() {
			t.Errorf("%s: the acknowledgment came along", name)
		}
	}
	unchanged := base
	unchanged.Events = []webhooks.Event{webhooks.EventRunFailed}
	unchanged.Name = "renamed"
	if !unchanged.AcceptsPlaintextRuns() {
		t.Error("a change of events or name dropped the acknowledgment")
	}
}

// recordingLauncher records the URL of each subscription a delivery was
// started for.
type recordingLauncher struct {
	mu   sync.Mutex
	hits []string
}

func (l *recordingLauncher) Launch(_ context.Context, hook webhooks.Webhook, _ webhooks.Delivery) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.hits = append(l.hits, hook.URL)
	return nil
}

func (l *recordingLauncher) urls() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := slices.Clone(l.hits)
	slices.Sort(out)
	return out
}

// TestApplyChange_DropsAnAcknowledgmentAMoveLeftBehind: whoever moves a
// subscription's URL or scope without giving the acknowledgment again leaves
// none stored, so moving it back does not revive it. (control: a change of
// its name keeps it.)
func TestApplyChange_DropsAnAcknowledgmentAMoveLeftBehind(t *testing.T) {
	base := webhooks.Webhook{ID: "wh-1", URL: "https://a.example/hook", Namespace: "payments", CreatedAt: time.Unix(1, 0)}
	base.PlaintextAck = webhooks.AcknowledgmentOf(base)
	moved, err := webhooks.ApplyChange(base, func(w *webhooks.Webhook) error { w.URL = "https://b.example/hook"; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if moved.PlaintextAck != nil {
		t.Fatalf("a move kept %+v", moved.PlaintextAck)
	}
	back, err := webhooks.ApplyChange(moved, func(w *webhooks.Webhook) error { w.URL = "https://a.example/hook"; return nil })
	if err != nil || back.AcceptsPlaintextRuns() {
		t.Fatalf("moving back = %+v, %v; want no acknowledgment", back.PlaintextAck, err)
	}
	renamed, err := webhooks.ApplyChange(base, func(w *webhooks.Webhook) error { w.Name = "sink"; return nil })
	if err != nil || !renamed.AcceptsPlaintextRuns() {
		t.Fatalf("a rename = %+v, %v; want it kept", renamed.PlaintextAck, err)
	}
}
