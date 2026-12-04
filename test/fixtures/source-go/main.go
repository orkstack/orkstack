// Command source-go is the event-source fixture in Go
// (docs/EVENT_SOURCE_IMAGES.md): the Bash fixture's broker and exchange,
// test/fixtures/source-bash/entry.sh, written with the standard library and
// nothing of OrkStack's, to show the profile is files in any language.
//
// Its "broker" is a directory under the container's memory-backed /tmp: a
// file in ready/ is a message, held/ is the lease, done/ the acknowledgement,
// dead/ the dead letter, and count/<id> its delivery count.
// `orkctl service test --publish-exec` writes a file into ready/ through the
// container's own root.
//
// It serves every lane its Orker opens (up to the interface's
// maxConcurrency), each in a goroutine of its own, while the main loop keeps
// the beat, answers checks and rewrites the status. SOURCE_FIXTURE_BEHAVIOUR,
// a comma-separated list as the Bash fixture reads it, makes it misbehave for
// tests; the one it knows:
//
//	stall-lane:<n>  lane n stops answering, while the status stays fresh and
//	                every other lane works
//
// Any other behaviour exits 64. `source-go publish ID BODY` puts a message
// in the broker, for a test to run with docker exec, and
// `source-go publish-many N SIZE` puts N messages of exactly SIZE bytes there,
// keeping at most 16 ready and clearing what the fixture acknowledged, so a
// test can push a thousand full-size bodies through a 64 MiB /tmp, and
// `source-go counts` prints how many messages ready/, held/, done/ and dead/
// hold, as "ready=N held=N done=N dead=N", for a test to watch publishing land.
package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	ask        = "/orkstack/service/ask"
	ans        = "/orkstack/service/answer"
	broker     = "/tmp/broker"
	maxDeliver = 5
	maxLanes   = 4 // the interface's maxConcurrency
)

var (
	stopping atomic.Bool
	orphaned atomic.Bool
	// lease serialises taking and giving back a message, so two lanes never
	// hold one.
	lease sync.Mutex
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "publish" {
		if err := publish(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "source-go publish:", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "counts" {
		fmt.Println(counts(broker))
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "publish-many" {
		if err := publishManyArgs(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "source-go publish-many:", err)
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "source-go:", err)
		os.Exit(1)
	}
}

type limits struct {
	HoldSeconds   int `json:"holdSeconds"`
	OrphanSeconds int `json:"orphanSeconds"`
}

// publish is `source-go publish ID BODY`, which a test runs with docker exec
// in the image that has no shell: it puts BODY in the broker as message ID,
// written whole and then renamed into ready/, so the fixture never reads half.
func publish(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: source-go publish ID BODY")
	}
	id, body := args[0], args[1]
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, "/\x00") {
		return fmt.Errorf("id %q is not one file name", id)
	}
	if err := os.MkdirAll(broker+"/ready", 0o755); err != nil {
		return err
	}
	tmp := broker + "/.publish-" + id
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, broker+"/ready/"+id)
}

// counts reports how many files each state directory of the broker in dir
// holds; a directory that cannot be read counts as zero.
func counts(dir string) string {
	var parts []string
	for _, d := range []string{"ready", "held", "done", "dead"} {
		names, _ := os.ReadDir(dir + "/" + d)
		parts = append(parts, fmt.Sprintf("%s=%d", d, len(names)))
	}
	return strings.Join(parts, " ")
}

// maxReady is how many messages publish-many leaves ready at once.
const maxReady = 16

// publishManyArgs is `source-go publish-many N SIZE`.
func publishManyArgs(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: source-go publish-many N SIZE")
	}
	n, err1 := strconv.Atoi(args[0])
	size, err2 := strconv.Atoi(args[1])
	if err1 != nil || err2 != nil {
		return errors.New("usage: source-go publish-many N SIZE (both whole numbers)")
	}
	return publishMany(context.Background(), broker, n, size, maxReady, 200*time.Millisecond)
}

// publishMany writes n messages named m0001, m0002, ... of exactly size bytes
// into dir/ready, each written whole under dir and then renamed into place as
// publish does. Before each it waits, polling every poll, until fewer than
// limit messages are ready, and removes what the fixture acknowledged
// (dir/done), which would otherwise fill the memory-backed /tmp with bodies.
// A body is "body" and its six-digit number, a colon, and x to the size, so
// no two are alike; size must hold that 11-byte prefix.
func publishMany(ctx context.Context, dir string, n, size, limit int, poll time.Duration) error {
	const prefix = 11
	if n < 0 || size < prefix || limit < 1 {
		return fmt.Errorf("n %d, size %d, limit %d: want n >= 0, size >= %d, limit >= 1", n, size, limit, prefix)
	}
	if err := os.MkdirAll(dir+"/ready", 0o755); err != nil {
		return err
	}
	pad := []byte(strings.Repeat("x", size-prefix))
	for i := 1; i <= n; i++ {
		for {
			ready, err := os.ReadDir(dir + "/ready")
			if err != nil {
				return err
			}
			if len(ready) < limit {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(poll):
			}
		}
		if done, err := filepath.Glob(dir + "/done/*"); err == nil {
			for _, f := range done {
				_ = os.Remove(f)
			}
		}
		id := fmt.Sprintf("m%04d", i)
		tmp := dir + "/.publish-" + id
		body := append([]byte(fmt.Sprintf("body%06d:", i)), pad...)
		if err := os.WriteFile(tmp, body, 0o644); err != nil {
			return err
		}
		if err := os.Rename(tmp, dir+"/ready/"+id); err != nil {
			return err
		}
	}
	return nil
}

// behaviours are SOURCE_FIXTURE_BEHAVIOUR's: the lanes that stall.
type behaviours struct {
	stalled map[int]bool
}

func parseBehaviours(raw string) (behaviours, error) {
	b := behaviours{stalled: map[int]bool{}}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if n, ok := strings.CutPrefix(item, "stall-lane:"); ok {
			k, err := strconv.Atoi(n)
			if err != nil || k < 0 || k >= maxLanes {
				return b, fmt.Errorf("behaviour %q: a lane is 0 to %d", item, maxLanes-1)
			}
			b.stalled[k] = true
			continue
		}
		return b, fmt.Errorf("behaviour %q is not one this fixture knows", item)
	}
	return b, nil
}

func run() error {
	behave, err := parseBehaviours(os.Getenv("SOURCE_FIXTURE_BEHAVIOUR"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "source-go:", err)
		os.Exit(64)
	}
	var svc struct {
		Limits limits `json:"limits"`
	}
	raw, err := os.ReadFile("/orkstack/input/service.json")
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, &svc); err != nil {
		return fmt.Errorf("service.json: %w", err)
	}
	for _, d := range []string{ans + "/tmp", broker + "/ready", broker + "/held", broker + "/done", broker + "/dead", broker + "/count"} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	go func() { <-term; stopping.Store(true) }()

	s := &source{lim: svc.Limits, beatAt: time.Now()}
	if err := s.status(); err != nil {
		return err
	}
	var (
		busy    sync.WaitGroup // exchanges in flight, which a stop lets finish
		started = map[int]bool{}
		failed  = make(chan error, maxLanes)
	)
	for {
		if err := s.tick(); err != nil {
			return err
		}
		if orphaned.Load() {
			// A lane holding a message sees the lost beat at its next look
			// (every 200 ms) and gives the message back; the exit waits for
			// that, within a bound, so no message is left held by a dead
			// container (14 §6.1).
			done := make(chan struct{})
			go func() { busy.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
			}
			os.Exit(3)
		}
		select {
		case err := <-failed:
			return err
		default:
		}
		// A lane begins when the Orker opens it: its ask directory appears.
		for k := range maxLanes {
			if started[k] {
				continue
			}
			if _, err := os.Stat(fmt.Sprintf("%s/lanes/%d", ask, k)); err != nil {
				continue
			}
			started[k] = true
			l := &lane{k: k, src: s, stalled: behave.stalled[k], busy: &busy}
			go func() { failed <- fmt.Errorf("lane %d: %w", k, l.serve()) }() // serve returns only on failure
		}
		if stopping.Load() {
			busy.Wait()
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// source is what the main loop keeps: the beat, the check and the status.
type source struct {
	lim      limits
	beat     string
	beatAt   time.Time
	check    int64
	statusAt time.Time
}

// say writes a step, then renames it into place: a reader never sees half.
// Each name has its own temporary file, so lanes never share one.
func say(name string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tmp := ans + "/tmp/" + strings.ReplaceAll(name, "/", "_")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, ans+"/"+name)
}

func (s *source) status() error {
	s.statusAt = time.Now()
	return say("status.json", map[string]any{
		"schemaVersion": 1, "checkSeq": s.check, "ready": true, "check": map[string]any{"ok": true},
		"broker": map[string]any{"object": "dir:" + broker, "maxDeliveries": maxDeliver, "messageLimitBytes": 1 << 20, "leaseSeconds": 60},
	})
}

// tick is everything owed whatever the lanes are doing: the beat, a check
// asked for, and the status at least every 20 seconds.
func (s *source) tick() error {
	if b := readString(ask+"/alive.json", "beat"); b != s.beat {
		s.beat, s.beatAt = b, time.Now()
	}
	orphaned.Store(time.Since(s.beatAt) > time.Duration(s.lim.OrphanSeconds)*time.Second)
	c := readInt(ask+"/check.json", "seq")
	if c != s.check || time.Since(s.statusAt) >= 20*time.Second {
		s.check = c
		return s.status()
	}
	return nil
}

// lane is one sequential conversation with the Orker.
type lane struct {
	k        int
	src      *source
	stalled  bool
	busy     *sync.WaitGroup
	answered int64
}

func (l *lane) path(step string) string { return fmt.Sprintf("lanes/%d/%s", l.k, step) }

func (l *lane) serve() error {
	if err := os.MkdirAll(fmt.Sprintf("%s/lanes/%d", ans, l.k), 0o755); err != nil {
		return err
	}
	if l.stalled {
		fmt.Fprintf(os.Stderr, "behaviour stall-lane: lane %d stops answering\n", l.k)
		select {} // the status stays fresh: the main loop keeps it
	}
	for {
		seq := readInt(ask+"/"+l.path("poll.json"), "seq")
		// A lost beat takes no new message: the exit is about to come, and a
		// message taken now would be held by a dead container.
		if seq == 0 || seq == l.answered || stopping.Load() || orphaned.Load() {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		l.busy.Add(1)
		err := l.exchange(seq)
		l.busy.Done()
		if err != nil {
			return err
		}
	}
}

func (l *lane) exchange(seq int64) error {
	defer func() { l.answered = seq }()
	id, n, err := take()
	if err != nil {
		return err
	}
	if id == "" || stopping.Load() {
		if id != "" {
			if err := giveBack(id, n); err != nil {
				return err
			}
		}
		if !stopping.Load() {
			time.Sleep(time.Second)
		}
		return say(l.path("empty.json"), map[string]any{"schemaVersion": 1, "seq": seq})
	}
	body, err := os.ReadFile(broker + "/held/" + id)
	if err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s/tmp/body-%d", ans, l.k)
	if err := os.WriteFile(tmp, body, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, ans+"/"+l.path("body")); err != nil {
		return err
	}
	if err := say(l.path("message.json"), map[string]any{"schemaVersion": 1, "seq": seq, "id": "dir:" + id, "bodyBytes": len(body), "deliveryCount": n}); err != nil {
		return err
	}
	heldAt, action, vid := time.Now(), "", ""
	for action == "" {
		switch v, named := l.verdict(seq); {
		case v != "":
			action, vid = v, named
		case stopping.Load() || orphaned.Load():
			// No verdict to settle: the message goes back, and the exit ends
			// the exchange.
			return giveBack(id, n)
		case time.Since(heldAt) >= time.Duration(l.src.lim.HoldSeconds)*time.Second:
			action = "hold_expired"
		default:
			time.Sleep(200 * time.Millisecond)
		}
	}
	settled := map[string]any{"schemaVersion": 1, "seq": seq, "ok": true}
	if vid != "" {
		// The settle names the verdict it answers.
		settled["verdictId"] = vid
	}
	switch action {
	case "ack":
		err = settle(id)
	case "hold_expired":
		err = giveBack(id, n)
		settled["ok"], settled["error"] = false, map[string]any{"kind": "hold_expired"}
	default:
		err = giveBack(id, n)
	}
	if err != nil {
		return err
	}
	return say(l.path("settled.json"), settled)
}

// take leases the first ready message and counts the delivery: its id and
// count, or "" when none is ready.
func take() (string, int, error) {
	lease.Lock()
	defer lease.Unlock()
	id := firstReady()
	if id == "" {
		return "", 0, nil
	}
	if err := os.Rename(broker+"/ready/"+id, broker+"/held/"+id); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", 0, nil // taken through the root meanwhile
		}
		return "", 0, err
	}
	n := readCount(id) + 1
	if err := os.WriteFile(broker+"/count/"+id, []byte(strconv.Itoa(n)), 0o644); err != nil {
		return "", 0, err
	}
	return id, n, nil
}

func settle(id string) error {
	lease.Lock()
	defer lease.Unlock()
	return os.Rename(broker+"/held/"+id, broker+"/done/"+id)
}

// giveBack ends a lease: back to ready, or to the dead letter at the limit.
func giveBack(id string, n int) error {
	lease.Lock()
	defer lease.Unlock()
	to := broker + "/ready/" + id
	if n >= maxDeliver {
		to = broker + "/dead/" + id
	}
	return os.Rename(broker+"/held/"+id, to)
}

func firstReady() string {
	names, err := filepath.Glob(broker + "/ready/*")
	if err != nil || len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	return filepath.Base(names[0])
}

func readCount(id string) int {
	b, err := os.ReadFile(broker + "/count/" + id)
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(strings.TrimSpace(string(b)))
	return n
}

// verdict is the Orker's action for this exchange and the id that names
// it, "" while there is none.
func (l *lane) verdict(seq int64) (string, string) {
	var v struct {
		Seq       int64  `json:"seq"`
		VerdictID string `json:"verdictId"`
		Action    string `json:"action"`
	}
	b, err := os.ReadFile(ask + "/" + l.path("verdict.json"))
	if err != nil || json.Unmarshal(b, &v) != nil || v.Seq != seq {
		return "", ""
	}
	return v.Action, v.VerdictID
}

// readJSON reads one of the Orker's files; a file not yet there, or caught
// mid-replace, reads as nothing, and the next tick reads it again.
func readJSON(path string) map[string]any {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var m map[string]any
	if json.Unmarshal(b, &m) != nil {
		return nil
	}
	return m
}

func readInt(path, key string) int64 {
	f, _ := readJSON(path)[key].(float64)
	return int64(f)
}

func readString(path, key string) string {
	switch v := readJSON(path)[key].(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return ""
}
