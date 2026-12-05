package lane

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Error kinds of a receive or a settlement (EVENT_SOURCE_IMAGES.md).
const (
	KindTransient = "transient"
	KindRefused   = "refused"
	KindLocal     = "local"
	KindLeaseLost = "lease_lost"
)

// Error is a broker failure the image reports in its own words: a kind of
// the profile's and the broker's short code.
type Error struct {
	Kind string
	Code string
	Err  error
}

func (e *Error) Error() string {
	if e.Err != nil {
		return e.Kind + " " + e.Code + ": " + e.Err.Error()
	}
	return e.Kind + " " + e.Code
}

func (e *Error) Unwrap() error { return e.Err }

// Message is one message as the broker delivered it.
type Message struct {
	// ID is the same on every delivery of the message and different for
	// every other message the source will hand over.
	ID string
	// Body is the exact payload.
	Body []byte
	// Subject is the broker's subject, "" when it has none.
	Subject string
	// Attributes are a name to every value it was sent with.
	Attributes map[string][]string
	// Binary are attributes whose values are bytes.
	Binary map[string][]byte
	// PublishedAt is the broker's time; zero when unknown.
	PublishedAt time.Time
	// DeliveryCount is the broker's count, 1 on the first delivery.
	DeliveryCount int64
	// Broker holds at most 16 short facts.
	Broker map[string]string
}

// Delivery is a message in hand, leased at its broker until it is settled.
type Delivery interface {
	Message() Message
	// Extend keeps the lease.
	Extend(ctx context.Context) error
	// Ack tells the broker the message is done and waits for its answer.
	Ack(ctx context.Context) error
	// Release gives the message back for another delivery after delay.
	Release(ctx context.Context, delay time.Duration) error
	// Reject gives it back in the way that lets the broker's own maximum
	// dead-letter it. It never deletes or terminates the message.
	Reject(ctx context.Context, delay time.Duration) error
}

// Health is what the image says of its broker in status.json.
type Health struct {
	// Fatal: the configuration can never work.
	Fatal bool
	// OK: the broker may be used now. When false, Reason (and Field for a
	// configuration reason) say why.
	OK       bool
	Reason   string
	Field    string
	Warnings []string
	// Info is status.json's broker block.
	Info BrokerInfo
}

// BrokerInfo is the status's broker block. A count the broker cannot give
// is -1.
type BrokerInfo struct {
	Object            string `json:"object"`
	LeaseSeconds      int64  `json:"leaseSeconds"`
	MaxDeliveries     int64  `json:"maxDeliveries"`
	MessageLimitBytes int64  `json:"messageLimitBytes"`
	RetentionSeconds  int64  `json:"retentionSeconds"`
	Pending           int64  `json:"pending"`
	Unacknowledged    int64  `json:"unacknowledged"`
	Redelivered       int64  `json:"redelivered"`
	WaitingPulls      int64  `json:"waitingPulls"`
	DeadLetter        struct {
		Name  string `json:"name"`
		Depth int64  `json:"depth"`
	} `json:"deadLetter"`
	Dropped int64 `json:"dropped"`
}

// Broker is what a source image supplies.
type Broker interface {
	// Health asks the broker how it is: called at start, after each
	// check.json and at least every statusSeconds.
	Health(ctx context.Context) Health
	// Receive waits up to wait for one message, leased for lease where the
	// broker lets a consumer choose. No message is (nil, nil). It returns
	// promptly when ctx ends.
	Receive(ctx context.Context, wait, lease time.Duration) (Delivery, error)
	// LeaseEvery is how often a message in hand is extended: a third of its
	// lease.
	LeaseEvery() time.Duration
	// Close ends the broker's connection.
	Close()
}

// ReadConfig decodes config.json, the source's with:, into v.
func ReadConfig(c *Context, v any) error {
	raw, err := os.ReadFile(c.Paths.Config)
	if errors.Is(err, os.ErrNotExist) {
		raw = []byte("{}")
	} else if err != nil {
		return fmt.Errorf("read config.json: %w", err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("config.json does not parse: %w", err)
	}
	return nil
}

// Secret reads one of the source's own secrets; ok is false when the
// source declares none of that name.
func Secret(c *Context, name string) (string, bool, error) {
	b, err := os.ReadFile(filepath.Join(c.Paths.Secrets, name))
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read secret %s: %w", name, err)
	}
	return string(b), true, nil
}

// Exit codes: 0 after a stop, ExitOrphaned when the Orker's beat stopped.
const ExitOrphaned = 3

// tick is how often the runner and every lane look at the Orker's files.
const tick = 100 * time.Millisecond

// Run keeps the conversation until a stop or a lost beat and returns the
// exit code. A configuration that cannot work is reported fatal by the
// Broker's Health, never by an exit.
func Run(c *Context, b Broker, log io.Writer) int {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(term)
	r := newRunner(c, b, log)
	go func() {
		select {
		case <-term:
			r.stop(false)
		case <-ctx.Done():
		}
	}()
	return r.run(ctx)
}

type runner struct {
	c   *Context
	b   Broker
	log io.Writer
	fs  files

	// stopping is set once, by SIGTERM or a lost beat; orphaned says which.
	stopping atomic.Bool
	orphaned atomic.Bool
	done     chan struct{}
	once     sync.Once

	health atomic.Pointer[Health]
	// laneFailed is set when a lane ended because it could not answer; the
	// others are stopped with it and the container exits non-zero.
	laneFailed atomic.Bool
}

func newRunner(c *Context, b Broker, log io.Writer) *runner {
	return &runner{c: c, b: b, log: log, fs: files{ask: c.Paths.Ask, answer: c.Paths.Answer}, done: make(chan struct{})}
}

// stop ends taking messages: what is in hand is settled or released by its
// lane, and the lanes end.
func (r *runner) stop(orphaned bool) {
	r.once.Do(func() {
		r.orphaned.Store(orphaned)
		r.stopping.Store(true)
		close(r.done)
	})
}

func (r *runner) logf(format string, a ...any) {
	fmt.Fprintf(r.log, format+"\n", a...)
}

func (r *runner) run(ctx context.Context) int {
	dirs := []string{filepath.Join(r.c.Paths.Answer, "tmp")}
	for k := 0; k < r.c.Lanes; k++ {
		dirs = append(dirs, filepath.Join(r.c.Paths.Answer, "lanes", strconv.Itoa(k)))
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o755); err != nil {
			r.logf("make %s: %v", d, err)
			return 1
		}
	}
	// The first status says only that the container is alive; the broker's
	// health follows as soon as it answers.
	r.health.Store(&Health{Reason: "UNREACHABLE"})
	checkSeq := r.fs.readInt("check.json", "seq")
	if err := r.writeStatus(checkSeq); err != nil {
		r.logf("write status.json: %v", err)
		return 1
	}
	checks := make(chan int64, 1)
	hctx, hcancel := context.WithCancel(ctx)
	healthDone := make(chan struct{})
	go func() { defer close(healthDone); r.healthLoop(hctx, checks, checkSeq) }()
	// The broker is closed only once nothing else asks it anything.
	closeBroker := func() { hcancel(); <-healthDone; r.b.Close() }

	var wg sync.WaitGroup
	for k := 0; k < r.c.Lanes; k++ {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			(&laneRunner{r: r, k: k, dir: filepath.Join("lanes", strconv.Itoa(k))}).run(ctx)
		}(k)
	}
	lanesDone := make(chan struct{})
	go func() { wg.Wait(); close(lanesDone) }()

	beat, beatAt := r.fs.readString("alive.json", "beat"), time.Now()
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-lanesDone:
			closeBroker()
			if r.laneFailed.Load() {
				r.logf("a lane could not write its answer: the container stops")
				return 1
			}
			if r.orphaned.Load() {
				r.logf("the Orker's beat stopped for %ds: everything in hand was released", r.c.Limits.OrphanSeconds)
				return ExitOrphaned
			}
			return 0
		case <-t.C:
		}
		if b := r.fs.readString("alive.json", "beat"); b != beat {
			beat, beatAt = b, time.Now()
		}
		if time.Since(beatAt) > seconds(r.c.Limits.OrphanSeconds) {
			r.stop(true)
		}
		if s := r.fs.readInt("check.json", "seq"); s != checkSeq {
			checkSeq = s
			select {
			case checks <- s:
			default:
				// Replace a queued check with the newer one. healthLoop may
				// take the queued one meanwhile, so neither step may block.
				select {
				case <-checks:
				default:
				}
				select {
				case checks <- s:
				default:
				}
			}
		}
	}
}

// healthLoop asks the broker how it is at start, on every check and at
// least every half statusSeconds (at most 15 s), and rewrites status.json.
func (r *runner) healthLoop(ctx context.Context, checks <-chan int64, checkSeq int64) {
	every := min(seconds(r.c.Limits.StatusSeconds)/2, 15*time.Second)
	t := time.NewTimer(0)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case s := <-checks:
			checkSeq = s
		case <-t.C:
		}
		hctx, cancel := context.WithTimeout(ctx, min(every, 10*time.Second))
		h := r.b.Health(hctx)
		cancel()
		r.health.Store(&h)
		if err := r.writeStatus(checkSeq); err != nil {
			r.logf("write status.json: %v", err)
		}
		t.Reset(every)
	}
}

func (r *runner) writeStatus(checkSeq int64) error {
	h := r.health.Load()
	warnings := h.Warnings
	if warnings == nil {
		warnings = []string{}
	}
	st := map[string]any{
		"schemaVersion": 1,
		"checkSeq":      checkSeq,
		"ready":         true,
		"fatal":         h.Fatal,
		"check":         map[string]any{"ok": h.OK, "reason": h.Reason, "field": h.Field, "warnings": warnings},
		"broker":        h.Info,
	}
	return r.fs.say("status.json", "status", st)
}

// laneRunner is one lane's strictly sequential conversation.
type laneRunner struct {
	r        *runner
	k        int
	dir      string
	answered int64
}

func (l *laneRunner) path(name string) string { return filepath.Join(l.dir, name) }

func (l *laneRunner) say(name string, v any) error {
	return l.r.fs.say(l.path(name), "l"+strconv.Itoa(l.k)+"-"+name, v)
}

func (l *laneRunner) run(ctx context.Context) {
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		var poll struct {
			Seq          int64 `json:"seq"`
			WaitSeconds  int   `json:"waitSeconds"`
			LeaseSeconds int   `json:"leaseSeconds"`
		}
		if l.r.fs.readJSON(l.path("poll.json"), &poll) && poll.Seq > l.answered {
			if err := l.exchange(ctx, poll.Seq, seconds(poll.WaitSeconds), seconds(poll.LeaseSeconds)); err != nil {
				l.r.logf("lane %d, exchange %d: %v", l.k, poll.Seq, err)
				l.r.laneFailed.Store(true)
				l.r.stop(false)
				return
			}
			l.answered = poll.Seq
			continue
		}
		if l.r.stopping.Load() {
			return
		}
		select {
		case <-t.C:
		case <-l.r.done:
		}
	}
}

// exchange answers one poll. An error is the container's own (it could not
// write its answer filesystem) and ends the lane.
func (l *laneRunner) exchange(ctx context.Context, seq int64, wait, lease time.Duration) error {
	empty := map[string]any{"schemaVersion": 1, "seq": seq}
	if l.r.stopping.Load() || !l.r.health.Load().OK {
		return l.say("empty.json", empty)
	}
	if wait <= 0 {
		wait = time.Second
	}
	if lease <= 0 {
		lease = 60 * time.Second
	}
	rctx, cancel := context.WithTimeout(ctx, wait)
	go func() {
		select {
		case <-l.r.done:
			cancel()
		case <-rctx.Done():
		}
	}()
	d, err := l.r.b.Receive(rctx, wait, lease)
	cancel()
	if err != nil {
		empty["error"] = stepError(err, KindTransient)
		return l.say("empty.json", empty)
	}
	if d == nil {
		return l.say("empty.json", empty)
	}
	if l.r.stopping.Load() {
		// Received in the instant of a stop: given back, and the poll is
		// answered empty.
		l.release(d)
		return l.say("empty.json", empty)
	}
	if err := l.hand(seq, d.Message()); err != nil {
		l.release(d)
		return err
	}
	return l.hold(seq, d)
}

// hand writes the body, then message.json, the marker that the message is
// complete.
func (l *laneRunner) hand(seq int64, m Message) error {
	lim := l.r.c.Limits
	msg := map[string]any{
		"schemaVersion":    1,
		"seq":              seq,
		"id":               m.ID,
		"subject":          m.Subject,
		"attributes":       boundAttributes(m.Attributes, lim.MaxAttributesBytes),
		"binaryAttributes": binary(m.Binary),
		"deliveryCount":    max(m.DeliveryCount, 0),
		"group":            "",
		"broker":           boundFacts(m.Broker),
	}
	if !m.PublishedAt.IsZero() {
		msg["publishedAt"] = m.PublishedAt.UTC().Format(time.RFC3339Nano)
	}
	if int64(len(m.Body)) > lim.MaxBodyBytes {
		msg["oversizeBytes"] = len(m.Body)
	} else {
		if err := l.r.fs.writeRaw(l.path("body"), "l"+strconv.Itoa(l.k)+"-body", m.Body); err != nil {
			return err
		}
		msg["bodyBytes"] = len(m.Body)
	}
	return l.say("message.json", msg)
}

// hold keeps the lease until the Orker's verdict, applies it and settles;
// past holdSeconds it releases the message itself. A stop or a lost beat
// with no verdict releases it with no settled.json.
func (l *laneRunner) hold(seq int64, d Delivery) error {
	lim := l.r.c.Limits
	heldAt := time.Now()
	extend := time.NewTicker(max(l.r.b.LeaseEvery(), time.Second))
	defer extend.Stop()
	t := time.NewTicker(tick)
	defer t.Stop()
	var leaseErr error
	for {
		var v struct {
			Seq          int64  `json:"seq"`
			VerdictID    string `json:"verdictId"`
			Action       string `json:"action"`
			DelaySeconds int    `json:"delaySeconds"`
		}
		if l.r.fs.readJSON(l.path("verdict.json"), &v) && v.Seq == seq && v.Action != "" {
			return l.settle(seq, d, v.VerdictID, v.Action, seconds(v.DelaySeconds), leaseErr)
		}
		switch {
		case l.r.stopping.Load():
			l.release(d)
			return nil
		case time.Since(heldAt) >= seconds(lim.HoldSeconds):
			l.release(d)
			return l.say("settled.json", map[string]any{"schemaVersion": 1, "seq": seq, "ok": false, "error": map[string]string{"kind": "hold_expired"}})
		}
		select {
		case <-extend.C:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := d.Extend(ctx); err != nil {
				l.r.logf("lane %d: extend the lease of %s: %v", l.k, d.Message().ID, err)
				leaseErr = err
			}
			cancel()
		case <-t.C:
		case <-l.r.done:
		}
	}
}

func (l *laneRunner) settle(seq int64, d Delivery, verdictID, action string, delay time.Duration, leaseErr error) error {
	ctx, cancel := context.WithTimeout(context.Background(), seconds(max(l.r.c.Limits.SettleSeconds-5, 5)))
	defer cancel()
	var err error
	switch action {
	case "ack":
		err = d.Ack(ctx)
	case "reject":
		err = d.Reject(ctx, delay)
	default:
		err = d.Release(ctx, delay)
	}
	out := map[string]any{"schemaVersion": 1, "seq": seq, "verdictId": verdictID, "ok": err == nil}
	if err != nil {
		kind := KindTransient
		if leaseErr != nil {
			kind = KindLeaseLost
		}
		out["error"] = stepError(err, kind)
	}
	return l.say("settled.json", out)
}

// release gives a message back with no verdict to name: at a stop, a lost
// beat, the hold bound, or a message the lane could not hand over.
func (l *laneRunner) release(d Delivery) {
	ctx, cancel := context.WithTimeout(context.Background(), seconds(max(l.r.c.Limits.StopSeconds-5, 2)))
	defer cancel()
	if err := d.Release(ctx, 0); err != nil {
		l.r.logf("lane %d: release %s: %v (its lease ends by itself)", l.k, d.Message().ID, err)
	}
}

// stepError is the error object of an empty.json or a settled.json.
func stepError(err error, fallback string) map[string]string {
	var e *Error
	if errors.As(err, &e) {
		return map[string]string{"kind": e.Kind, "code": printable(e.Code, 64)}
	}
	return map[string]string{"kind": fallback, "code": ""}
}

// printable keeps at most n bytes of printable ASCII.
func printable(s string, n int) string {
	out := make([]byte, 0, min(len(s), n))
	for i := 0; i < len(s) && len(out) < n; i++ {
		if c := s[i]; c >= 0x20 && c < 0x7f {
			out = append(out, c)
		}
	}
	return string(out)
}

// boundAttributes hands attributes over in name order. Where they are over
// limit it stops just past it, so the Orker rejects the message
// MESSAGE_ATTRIBUTES_TOO_LARGE, and message.json stays far within its own
// bound.
func boundAttributes(attrs map[string][]string, limit int64) map[string][]string {
	out := map[string][]string{}
	names := make([]string, 0, len(attrs))
	for n := range attrs {
		names = append(names, n)
	}
	sort.Strings(names)
	var size int64
	for _, n := range names {
		if size > limit {
			break
		}
		for _, v := range attrs[n] {
			if size > limit {
				break
			}
			if room := limit + 1 - size - int64(len(n)); int64(len(v)) > room {
				v = v[:max(room, 0)]
			}
			out[n] = append(out[n], v)
			size += int64(len(n) + len(v))
		}
	}
	return out
}

// boundFacts keeps the broker facts within 16 entries and 1 KiB.
func boundFacts(facts map[string]string) map[string]string {
	out := map[string]string{}
	names := make([]string, 0, len(facts))
	for n := range facts {
		names = append(names, n)
	}
	sort.Strings(names)
	size := 0
	for _, n := range names {
		v := facts[n]
		if len(out) == 16 || size+len(n)+len(v) > 1024 {
			break
		}
		out[n] = v
		size += len(n) + len(v)
	}
	return out
}

func binary(b map[string][]byte) map[string]string {
	out := make(map[string]string, len(b))
	for k, v := range b {
		out[k] = base64.StdEncoding.EncodeToString(v)
	}
	return out
}

// files reads the Orker's ask/ and writes the container's answer/.
type files struct{ ask, answer string }

// say writes v as JSON under answer/tmp, then renames it into place: no
// reader sees half a file. tmp names the staging file, one per writer.
func (f files) say(name, tmp string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return f.writeRaw(name, tmp, b)
}

func (f files) writeRaw(name, tmp string, b []byte) error {
	staged := filepath.Join(f.answer, "tmp", tmp)
	if err := os.WriteFile(staged, b, 0o644); err != nil {
		return err
	}
	return os.Rename(staged, filepath.Join(f.answer, name))
}

// readJSON reads one of the Orker's files into v; a file not yet there, or
// of a schemaVersion this image does not read, reads as nothing.
func (f files) readJSON(name string, v any) bool {
	b, err := os.ReadFile(filepath.Join(f.ask, name))
	if err != nil {
		return false
	}
	var h struct {
		SchemaVersion int `json:"schemaVersion"`
	}
	if json.Unmarshal(b, &h) != nil || h.SchemaVersion > 1 {
		return false
	}
	return json.Unmarshal(b, v) == nil
}

func (f files) readInt(name, key string) int64 {
	var raw map[string]jsontext.Value
	b, err := os.ReadFile(filepath.Join(f.ask, name))
	if err != nil || json.Unmarshal(b, &raw) != nil {
		return 0
	}
	i, err := strconv.ParseInt(string(raw[key]), 10, 64)
	if err != nil {
		return 0
	}
	return i
}

func (f files) readString(name, key string) string {
	b, err := os.ReadFile(filepath.Join(f.ask, name))
	if err != nil {
		return ""
	}
	var raw map[string]jsontext.Value
	if json.Unmarshal(b, &raw) != nil {
		return ""
	}
	return string(raw[key])
}
