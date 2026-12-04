package lane

import (
	"context"
	json "encoding/json/v2"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// fakeBroker hands over the messages queued in it and records what each
// delivery was told. It stands in for a broker only in these unit tests of
// the conversation; the images are proven against real NATS and SQS
// (cmd/orkctl's source image tests).
type fakeBroker struct {
	mu      sync.Mutex
	queue   []Message
	settled []string
	health  Health
}

func (b *fakeBroker) Health(context.Context) Health { return b.health }

func (b *fakeBroker) Receive(ctx context.Context, _, _ time.Duration) (Delivery, error) {
	b.mu.Lock()
	if len(b.queue) > 0 {
		m := b.queue[0]
		b.queue = b.queue[1:]
		b.mu.Unlock()
		return &fakeDelivery{b: b, m: m}, nil
	}
	b.mu.Unlock()
	<-ctx.Done()
	return nil, nil
}

func (b *fakeBroker) LeaseEvery() time.Duration { return time.Second }
func (b *fakeBroker) Close()                    {}

func (b *fakeBroker) record(s string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.settled = append(b.settled, s)
}

func (b *fakeBroker) outcomes() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.settled...)
}

type fakeDelivery struct {
	b *fakeBroker
	m Message
}

func (d *fakeDelivery) Message() Message             { return d.m }
func (d *fakeDelivery) Extend(context.Context) error { return nil }
func (d *fakeDelivery) Ack(context.Context) error {
	d.b.record("ack " + d.m.ID)
	return nil
}
func (d *fakeDelivery) Release(context.Context, time.Duration) error {
	d.b.record("release " + d.m.ID)
	return nil
}
func (d *fakeDelivery) Reject(context.Context, time.Duration) error {
	d.b.record("reject " + d.m.ID)
	return nil
}

// orker plays the Orker's side over a temporary tree.
type orker struct {
	t      *testing.T
	ask    string
	answer string
	c      *Context
}

func newOrker(t *testing.T, mutate func(*Limits)) *orker {
	t.Helper()
	root := t.TempDir()
	o := &orker{t: t, ask: filepath.Join(root, "ask"), answer: filepath.Join(root, "answer")}
	if err := os.MkdirAll(filepath.Join(o.ask, "lanes", "0"), 0o755); err != nil {
		t.Fatal(err)
	}
	svc := map[string]any{
		"schemaVersion": 1, "lanes": 1,
		"limits": map[string]any{"statusSeconds": 30, "orphanSeconds": 60, "holdSeconds": 960, "stopSeconds": 5, "settleSeconds": 10, "maxBodyBytes": 16, "maxAttributesBytes": 64},
		"paths":  map[string]any{"ask": o.ask, "answer": o.answer, "config": filepath.Join(root, "config.json"), "secrets": filepath.Join(root, "secrets")},
	}
	raw, err := json.Marshal(svc)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "service.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := ReadContext(path)
	if err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(&c.Limits)
	}
	o.c = c
	o.write("alive.json", map[string]any{"schemaVersion": 1, "beat": 1})
	return o
}

func (o *orker) write(name string, v any) {
	o.t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		o.t.Fatal(err)
	}
	tmp := filepath.Join(o.ask, ".tmp")
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		o.t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(o.ask, name)); err != nil {
		o.t.Fatal(err)
	}
}

func (o *orker) poll(seq int) {
	o.write("lanes/0/poll.json", map[string]any{"schemaVersion": 1, "seq": seq, "waitSeconds": 1, "leaseSeconds": 60})
}

// wait reads answer/name until pred holds for it, or fails the test.
func (o *orker) wait(name string, pred func(map[string]any) bool) map[string]any {
	o.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(filepath.Join(o.answer, name))
		if err == nil {
			var m map[string]any
			if json.Unmarshal(raw, &m) == nil && pred(m) {
				return m
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	o.t.Fatalf("answer/%s never held what was waited for", name)
	return nil
}

func seqIs(n int) func(map[string]any) bool {
	return func(m map[string]any) bool { s, _ := m["seq"].(float64); return int(s) == n }
}

func start(t *testing.T, o *orker, b Broker) (*runner, <-chan int) {
	t.Helper()
	r := newRunner(o.c, b, io.Discard)
	code := make(chan int, 1)
	go func() { code <- r.run(context.Background()) }()
	t.Cleanup(func() { r.stop(false) })
	return r, code
}

func startHealthy(t *testing.T, o *orker, b Broker) (*runner, <-chan int) {
	t.Helper()
	r, code := start(t, o, b)
	o.wait("status.json", func(m map[string]any) bool {
		c, _ := m["check"].(map[string]any)
		return c["ok"] == true
	})
	return r, code
}

func okBroker(msgs ...Message) *fakeBroker {
	return &fakeBroker{queue: msgs, health: Health{OK: true, Info: BrokerInfo{Object: "fake", MaxDeliveries: 5, MessageLimitBytes: 1024}}}
}

func exitCode(t *testing.T, code <-chan int) int {
	t.Helper()
	select {
	case c := <-code:
		return c
	case <-time.After(10 * time.Second):
		t.Fatal("the container did not exit")
		return -1
	}
}

func TestRun_HandsOverAndSettlesTheVerdictItWasGiven(t *testing.T) {
	tests := []struct {
		action string
		want   string
	}{
		{"ack", "ack m1"},
		{"release", "release m1"},
		{"reject", "reject m1"},
	}
	for _, tt := range tests {
		t.Run(tt.action, func(t *testing.T) {
			o := newOrker(t, nil)
			b := okBroker(Message{ID: "m1", Body: []byte("hello"), DeliveryCount: 1, Attributes: map[string][]string{"k": {"v"}}})
			r, code := startHealthy(t, o, b)
			o.poll(1)
			msg := o.wait("lanes/0/message.json", seqIs(1))
			if msg["id"] != "m1" || msg["bodyBytes"] != float64(5) || msg["deliveryCount"] != float64(1) {
				t.Fatalf("message.json = %v", msg)
			}
			if body, _ := os.ReadFile(filepath.Join(o.answer, "lanes/0/body")); string(body) != "hello" {
				t.Fatalf("body = %q", body)
			}
			o.write("lanes/0/verdict.json", map[string]any{"schemaVersion": 1, "seq": 1, "verdictId": "1-abc", "action": tt.action})
			settled := o.wait("lanes/0/settled.json", seqIs(1))
			if settled["verdictId"] != "1-abc" || settled["ok"] != true {
				t.Fatalf("settled.json = %v", settled)
			}
			if got := b.outcomes(); len(got) != 1 || got[0] != tt.want {
				t.Fatalf("the broker was told %v, want [%s]", got, tt.want)
			}
			r.stop(false)
			if c := exitCode(t, code); c != 0 {
				t.Fatalf("exit %d after a stop, want 0", c)
			}
		})
	}
}

func TestRun_AQuietPollIsAnsweredEmpty(t *testing.T) {
	o := newOrker(t, nil)
	startHealthy(t, o, okBroker())
	o.poll(1)
	if e := o.wait("lanes/0/empty.json", seqIs(1)); e["error"] != nil {
		t.Fatalf("empty.json = %v, want a quiet poll", e)
	}
}

func TestRun_AStopReleasesWhatHasNoVerdictAndSettlesNothing(t *testing.T) {
	o := newOrker(t, nil)
	b := okBroker(Message{ID: "m1", Body: []byte("x")})
	r, code := startHealthy(t, o, b)
	o.poll(1)
	o.wait("lanes/0/message.json", seqIs(1))
	r.stop(false)
	if c := exitCode(t, code); c != 0 {
		t.Fatalf("exit %d, want 0", c)
	}
	if got := b.outcomes(); len(got) != 1 || got[0] != "release m1" {
		t.Fatalf("the broker was told %v, want [release m1]", got)
	}
	if _, err := os.Stat(filepath.Join(o.answer, "lanes/0/settled.json")); !os.IsNotExist(err) {
		t.Fatalf("a settled.json was written for a message with no verdict: %v", err)
	}
}

func TestRun_ALostBeatReleasesAndExitsOrphaned(t *testing.T) {
	o := newOrker(t, func(l *Limits) { l.OrphanSeconds = 1 })
	b := okBroker(Message{ID: "m1", Body: []byte("x")})
	_, code := startHealthy(t, o, b)
	o.poll(1)
	o.wait("lanes/0/message.json", seqIs(1))
	if c := exitCode(t, code); c != ExitOrphaned {
		t.Fatalf("exit %d, want %d", c, ExitOrphaned)
	}
	if got := b.outcomes(); len(got) != 1 || got[0] != "release m1" {
		t.Fatalf("the broker was told %v, want [release m1]", got)
	}
}

func TestRun_TheHoldBoundReleasesAndClosesTheExchange(t *testing.T) {
	o := newOrker(t, func(l *Limits) { l.HoldSeconds = 1 })
	b := okBroker(Message{ID: "m1", Body: []byte("x")})
	startHealthy(t, o, b)
	o.poll(1)
	s := o.wait("lanes/0/settled.json", seqIs(1))
	e, _ := s["error"].(map[string]any)
	if s["ok"] != false || e["kind"] != "hold_expired" || s["verdictId"] != nil {
		t.Fatalf("settled.json = %v, want hold_expired naming no verdict", s)
	}
	if got := b.outcomes(); len(got) != 1 || got[0] != "release m1" {
		t.Fatalf("the broker was told %v, want [release m1]", got)
	}
}

func TestRun_ABodyOverTheBoundIsHandedAsItsSizeOnly(t *testing.T) {
	o := newOrker(t, nil) // maxBodyBytes 16
	startHealthy(t, o, okBroker(Message{ID: "big", Body: make([]byte, 17)}))
	o.poll(1)
	m := o.wait("lanes/0/message.json", seqIs(1))
	if m["oversizeBytes"] != float64(17) || m["bodyBytes"] != nil {
		t.Fatalf("message.json = %v, want oversizeBytes 17 and no bodyBytes", m)
	}
}

func TestRun_NoMessageIsTakenWhileTheBrokerIsNotHealthy(t *testing.T) {
	o := newOrker(t, nil)
	b := &fakeBroker{queue: []Message{{ID: "m1"}}, health: Health{Reason: "UNREACHABLE"}}
	start(t, o, b)
	o.wait("status.json", func(m map[string]any) bool {
		c, _ := m["check"].(map[string]any)
		return c["reason"] == "UNREACHABLE" && c["ok"] == false
	})
	o.poll(1)
	o.wait("lanes/0/empty.json", seqIs(1))
	if b.mu.Lock(); len(b.queue) != 1 {
		t.Fatal("a broker that is not healthy was asked for a message")
	}
	b.mu.Unlock()
}

func TestRun_ACheckIsAnsweredWithItsSequence(t *testing.T) {
	o := newOrker(t, nil)
	startHealthy(t, o, okBroker())
	o.write("check.json", map[string]any{"schemaVersion": 1, "seq": 7})
	o.wait("status.json", func(m map[string]any) bool { return m["checkSeq"] == float64(7) })
}

func TestRun_ALeftoverPollIsNotAnsweredTwice(t *testing.T) {
	o := newOrker(t, nil)
	b := okBroker(Message{ID: "m1", Body: []byte("x")}, Message{ID: "m2", Body: []byte("y")})
	startHealthy(t, o, b)
	o.poll(1)
	o.wait("lanes/0/message.json", seqIs(1))
	o.write("lanes/0/verdict.json", map[string]any{"schemaVersion": 1, "seq": 1, "verdictId": "1-a", "action": "ack"})
	o.wait("lanes/0/settled.json", seqIs(1))
	// poll.json still says seq 1: nothing more is taken until seq 2. A
	// check answered meanwhile shows the container was making progress.
	o.write("check.json", map[string]any{"schemaVersion": 1, "seq": 3})
	o.wait("status.json", func(m map[string]any) bool { return m["checkSeq"] == float64(3) })
	if b.mu.Lock(); len(b.queue) != 1 {
		t.Fatal("a second message was taken for a poll already answered")
	}
	b.mu.Unlock()
	o.poll(2)
	if m := o.wait("lanes/0/message.json", seqIs(2)); m["id"] != "m2" {
		t.Fatalf("message.json = %v, want m2", m)
	}
}

func TestBoundAttributes(t *testing.T) {
	big := string(make([]byte, 1<<20))
	tests := []struct {
		name  string
		attrs map[string][]string
		limit int64
		over  bool
	}{
		{"within", map[string][]string{"a": {"1"}, "b": {"2"}}, 64, false},
		{"over stops just past the limit", map[string][]string{"a": {string(make([]byte, 40))}, "b": {string(make([]byte, 40))}, "c": {"x"}}, 64, true},
		{"one huge value is cut to one byte past the limit", map[string][]string{"a": {big}}, 64, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var size int64
			for n, vs := range boundAttributes(tt.attrs, tt.limit) {
				for _, v := range vs {
					size += int64(len(n) + len(v))
				}
			}
			if (size > tt.limit) != tt.over {
				t.Fatalf("size %d against limit %d: over = %v, want %v", size, tt.limit, size > tt.limit, tt.over)
			}
			if size > tt.limit*2+64 {
				t.Fatalf("size %d runs far past the limit %d", size, tt.limit)
			}
		})
	}
}

func TestBoundFacts(t *testing.T) {
	facts := map[string]string{}
	for i := range 20 {
		facts[string(rune('a'+i))] = "v"
	}
	if got := boundFacts(facts); len(got) != 16 {
		t.Fatalf("%d facts kept, want 16", len(got))
	}
	if got := boundFacts(map[string]string{"a": string(make([]byte, 2000))}); len(got) != 0 {
		t.Fatalf("a fact over 1 KiB was kept: %d", len(got))
	}
}

func TestPrintable(t *testing.T) {
	if got := printable("a\x00b\nc7", 3); got != "abc" {
		t.Fatalf("printable = %q", got)
	}
}
