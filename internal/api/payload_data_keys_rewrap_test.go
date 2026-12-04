package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

const (
	oldKeyName = "alias/ork-payments"
	newKeyName = "alias/ork-next"
)

// rewrapWorld is a namespace whose data key was made under oldKeyName and
// whose policy then moved to newKeyName, both still allowed.
func rewrapWorld(t *testing.T) (*dataKeysWorld, string, *payloadcrypt.Key) {
	t.Helper()
	w := newDataKeysWorld(t)
	w.keys.Allowed = func(artifacts.PayloadKey) bool { return true }
	id, key, err := w.keys.DataKey(context.Background(), "payments")
	if err != nil {
		t.Fatal(err)
	}
	w.policy.Key = newKeyName
	return w, id, key
}

func remainingOf(r RewrapResult, id string) *RewrapRemaining {
	for i := range r.Remaining {
		if r.Remaining[i].ID == id {
			return &r.Remaining[i]
		}
	}
	return nil
}

// A rewrap wraps the stored data key under the key the namespace selects now,
// keeps what identifies the record, stamps when, zeroes the plaintext it held
// and leaves a data key that opens, to the same key, under the new one.
func TestPayloadDataKeys_RewrapMovesAKeyToTheSelectedKey(t *testing.T) {
	ctx := context.Background()
	w, id, made := rewrapWorld(t)
	before := w.store.written[0]
	w.now = w.now.Add(time.Minute)
	got, err := w.keys.Rewrap(ctx, "payments")
	if err != nil || got.Rewrapped != 1 || got.Current != 0 || len(got.Remaining) != 0 {
		t.Fatalf("Rewrap = %+v, %v", got, err)
	}
	r := w.store.written[0]
	if r.Key != newKeyName || string(r.Wrapped) != "wrapped-"+newKeyName || !r.RewrappedAt.Equal(w.now) ||
		r.ID != id || r.NamespaceID != before.NamespaceID || !r.CreatedAt.Equal(before.CreatedAt) || r.By != before.By {
		t.Fatalf("record after = %+v, before %+v", r, before)
	}
	if len(w.stub.encrypted) != 1 || !bytes.Equal(w.stub.encrypted[0], make([]byte, provider.DataKeySize)) {
		t.Fatalf("the plaintext handed to the wrap was not zeroed: %v", w.stub.encrypted)
	}
	opened, err := w.keys.OpenStored(ctx, "payments", id)
	if err != nil || opened.ID() != made.ID() {
		t.Fatalf("OpenStored after the rewrap = %v, %v; want the key made", opened, err)
	}
}

// A rewrap is safe to repeat: a record already under the selected key is
// counted and left alone, its provider never asked.
func TestPayloadDataKeys_RewrapIsIdempotent(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	if _, err := w.keys.Rewrap(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	opened, wrapped, at := w.stub.opened, len(w.stub.encrypted), w.store.written[0].RewrappedAt
	w.now = w.now.Add(time.Hour)
	got, err := w.keys.Rewrap(ctx, "payments")
	if err != nil || got.Rewrapped != 0 || got.Current != 1 || len(got.Remaining) != 0 {
		t.Fatalf("a second Rewrap = %+v, %v", got, err)
	}
	if w.stub.opened != opened || len(w.stub.encrypted) != wrapped || !w.store.written[0].RewrappedAt.Equal(at) {
		t.Fatal("a record already current was opened, wrapped or rewritten")
	}
}

// A namespace that selects no key, or a key no longer allowed, has no target:
// the rewrap is refused whole.
func TestPayloadDataKeys_RewrapNeedsAnAllowedTarget(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	w.none = true
	if _, err := w.keys.Rewrap(ctx, "payments"); !errors.Is(err, ErrPayloadKeyRefused) {
		t.Fatalf("no selected key = %v", err)
	}
	w.none = false
	w.keys.Allowed = func(k artifacts.PayloadKey) bool { return k.Key == oldKeyName }
	if _, err := w.keys.Rewrap(ctx, "payments"); !errors.Is(err, ErrPayloadKeyRefused) {
		t.Fatalf("a target no longer allowed = %v", err)
	}
	w.keys.Policy = func(context.Context, string) (*artifacts.PayloadKey, string, error) {
		return nil, "", errors.New("away")
	}
	if _, err := w.keys.Rewrap(ctx, "payments"); !errors.Is(err, ErrPayloadKeyUnavailable) {
		t.Fatalf("a policy that cannot be read = %v", err)
	}
	if w.stub.opened != 0 || len(w.stub.encrypted) != 0 {
		t.Fatal("the provider was asked with no target")
	}
}

// Every way a record stays where it is: each is reported with its reason and
// the record is untouched.
func TestPayloadDataKeys_RewrapReportsWhatRemains(t *testing.T) {
	unavailable := &provider.Error{Class: provider.Unavailable, Op: "data-key", Code: "Throttling"}
	refused := &provider.Error{Class: provider.Refused, Op: "data-key", Code: "AccessDeniedException"}
	for _, tc := range []struct {
		name   string
		change func(w *dataKeysWorld)
		reason string
	}{
		{name: "the old key is no longer allowed", reason: "KeyNotAllowed", change: func(w *dataKeysWorld) {
			w.keys.Allowed = func(k artifacts.PayloadKey) bool { return k.Key == newKeyName }
		}},
		{name: "the old key refuses to open it", reason: "AccessDeniedException", change: func(w *dataKeysWorld) {
			w.stub.decrypt = func(string) error { return refused }
		}},
		{name: "the old key's provider is away", reason: "UNAVAILABLE", change: func(w *dataKeysWorld) {
			w.stub.decrypt = func(string) error { return unavailable }
		}},
		{name: "the new key refuses to wrap it", reason: "AccessDeniedException", change: func(w *dataKeysWorld) {
			w.stub.encrypt = func(string) error { return refused }
		}},
		{name: "the new key's provider is away", reason: "UNAVAILABLE", change: func(w *dataKeysWorld) {
			w.stub.encrypt = func(string) error { return unavailable }
		}},
		{name: "a provider that is not declared", reason: "ProviderNotDeclared", change: func(w *dataKeysWorld) {
			w.store.written[0].Provider = "vault"
		}},
		{name: "a record of another namespace of the name", reason: "RecordMismatch", change: func(w *dataKeysWorld) {
			w.store.written[0].NamespaceID = "ns_old"
		}},
		{name: "a record the store cannot read", reason: "UNAVAILABLE", change: func(w *dataKeysWorld) {
			w.store.readErr = errors.New("store away")
		}},
		{name: "a change that wins twice", reason: "CAS_CONFLICT", change: func(w *dataKeysWorld) {
			w.store.conflicts = 2
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, id, _ := rewrapWorld(t)
			before := w.store.written[0]
			tc.change(w)
			got, err := w.keys.Rewrap(context.Background(), "payments")
			if err != nil || got.Rewrapped != 0 {
				t.Fatalf("Rewrap = %+v, %v", got, err)
			}
			rem := remainingOf(got, id)
			if rem == nil || rem.Reason != tc.reason || rem.Detail == "" {
				t.Fatalf("remaining = %+v, want %s", got.Remaining, tc.reason)
			}
			if w.store.written[0].Key != before.Key || !w.store.written[0].RewrappedAt.IsZero() {
				t.Fatal("a record that remains was changed")
			}
			for _, p := range w.stub.encrypted {
				if !bytes.Equal(p, make([]byte, len(p))) {
					t.Fatal("a plaintext was left unzeroed")
				}
			}
		})
	}
}

// A change that wins once is retried against what it left: the rewrite then
// goes through, or finds another replica already moved the key and counts it
// as current.
func TestPayloadDataKeys_RewrapRetriesAChangeOnce(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	w.store.conflicts = 1
	got, err := w.keys.Rewrap(ctx, "payments")
	if err != nil || got.Rewrapped != 1 || len(got.Remaining) != 0 || w.store.written[0].Key != newKeyName {
		t.Fatalf("one conflict: %+v, %v", got, err)
	}

	w, _, _ = rewrapWorld(t)
	w.store.beforeRewrite = func(m *memPayloadKeys) {
		// Another replica moves the key between this one's read and write.
		m.beforeRewrite = nil
		m.written[0].Key, m.written[0].Wrapped = newKeyName, []byte("wrapped-"+newKeyName)
		m.versions[m.written[0].ID]++
	}
	got, err = w.keys.Rewrap(ctx, "payments")
	if err != nil || got.Rewrapped != 0 || got.Current != 1 || len(got.Remaining) != 0 {
		t.Fatalf("another replica won: %+v, %v", got, err)
	}
}

// One record that cannot move does not hold the others.
func TestPayloadDataKeys_RewrapMovesTheRestPastOneThatCannot(t *testing.T) {
	ctx := context.Background()
	w, first, _ := rewrapWorld(t)
	w.keys.Rotate = time.Nanosecond
	w.now = w.now.Add(time.Second)
	w.policy.Key = oldKeyName
	second, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil || second == first {
		t.Fatalf("second data key = %q, %v", second, err)
	}
	w.policy.Key = newKeyName
	w.store.written[0].Provider = "vault"
	got, err := w.keys.Rewrap(ctx, "payments")
	if err != nil || got.Rewrapped != 1 || len(got.Remaining) != 1 || got.Remaining[0].ID != first || got.Remaining[0].Reason != "ProviderNotDeclared" {
		t.Fatalf("Rewrap = %+v, %v", got, err)
	}
}

// A store that cannot list is no answer: the whole rewrap is unavailable.
func TestPayloadDataKeys_RewrapListFailureIsUnavailable(t *testing.T) {
	w, _, _ := rewrapWorld(t)
	w.store.listErr = errors.New("store away")
	if _, err := w.keys.Rewrap(context.Background(), "payments"); !errors.Is(err, ErrPayloadKeyUnavailable) {
		t.Fatalf("Rewrap = %v", err)
	}
}

// A rotation by another engine stamps the namespace, and this engine drops a
// data key it holds the next time its cached stamp is read: within
// payloadKeyStampTTL, never sooner than the cache says.
func TestPayloadDataKeys_ARotationDropsTheHeldKeyWithinTheCacheBound(t *testing.T) {
	ctx := context.Background()
	if payloadKeyStampTTL > 30*time.Second {
		t.Fatalf("the stamp is cached for %s; the bound is 30 s", payloadKeyStampTTL)
	}
	w := newDataKeysWorld(t)
	first, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.store.RotatePayloadKeyAfter(ctx, "payments", w.now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if again, _, _ := w.keys.DataKey(ctx, "payments"); again != first {
		t.Fatalf("inside the cache bound the held key was dropped (%s)", again)
	}
	w.now = w.now.Add(payloadKeyStampTTL)
	next, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil || next == first || w.stub.calls != 2 {
		t.Fatalf("past the cache bound: %q after %d makes, %v; want a new key", next, w.stub.calls, err)
	}
	// The key made under the stamp stays: no key is made again for it.
	w.now = w.now.Add(2 * payloadKeyStampTTL)
	if again, _, _ := w.keys.DataKey(ctx, "payments"); again != next || w.stub.calls != 2 {
		t.Fatalf("the new key was dropped again (%s after %d makes)", again, w.stub.calls)
	}
}

// A stamp that is earlier than the key's own creation on this engine's clock
// still drops it: another engine's clock may be behind, and the stamp moved
// since the key was made.
func TestPayloadDataKeys_ARotationFromASlowClockStillDrops(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	first, _, _ := w.keys.DataKey(ctx, "payments")
	w.store.stamp = w.now.Add(-time.Hour)
	w.now = w.now.Add(payloadKeyStampTTL)
	if next, _, err := w.keys.DataKey(ctx, "payments"); err != nil || next == first {
		t.Fatalf("DataKey = %q, %v; want a new key", next, err)
	}
}

// A stamp that cannot be read keeps the last one read; with none read yet the
// key is unrotated. Neither stops a key being made, and the read is tried
// again after the bound, not at every ask.
func TestPayloadDataKeys_AStampThatCannotBeReadKeepsTheLastOne(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	w.store.stampErr = errors.New("store away")
	first, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil {
		t.Fatalf("a stamp never read stopped a key: %v", err)
	}
	for range 3 {
		w.keys.DataKey(ctx, "payments")
	}
	if w.store.stampReads != 1 {
		t.Fatalf("the stamp was read %d times inside the bound, want 1", w.store.stampReads)
	}
	// Now the store answers: the namespace was rotated meanwhile.
	w.store.stampErr, w.store.stamp = nil, w.now
	w.now = w.now.Add(payloadKeyStampTTL)
	second, _, _ := w.keys.DataKey(ctx, "payments")
	if second == first {
		t.Fatal("a stamp read at last did not drop the key made while it could not be read")
	}
	// It stops answering again: the last stamp read stands, and the key is kept.
	w.store.stampErr = errors.New("store away")
	w.now = w.now.Add(2 * payloadKeyStampTTL)
	if third, _, _ := w.keys.DataKey(ctx, "payments"); third != second {
		t.Fatalf("a stamp that could not be read dropped the key (%s)", third)
	}
}

// RotateNow stamps the namespace and this engine honours it at once, with no
// wait for its cache; a second rotation at the same instant still moves the
// stamp, so it is never a no-op.
func TestPayloadDataKeys_RotateNowStampsAndDropsAtOnce(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	first, _, _ := w.keys.DataKey(ctx, "payments")
	at, err := w.keys.RotateNow(ctx, "payments")
	if err != nil || !at.Equal(w.now.Truncate(time.Millisecond)) || !w.store.stamp.Equal(at) {
		t.Fatalf("RotateNow = %v, %v; stamp %v", at, err, w.store.stamp)
	}
	second, _, _ := w.keys.DataKey(ctx, "payments")
	if second == first {
		t.Fatal("the engine that rotated kept its key")
	}
	again, err := w.keys.RotateNow(ctx, "payments")
	if err != nil || !again.After(at) {
		t.Fatalf("a second rotation at the same instant = %v, %v; want a later stamp", again, err)
	}
	if third, _, _ := w.keys.DataKey(ctx, "payments"); third == second {
		t.Fatal("a second rotation at the same instant dropped nothing")
	}
}

// A rotation that cannot be recorded is unavailable, and drops nothing.
func TestPayloadDataKeys_RotateNowNeedsTheStamp(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	first, _, _ := w.keys.DataKey(ctx, "payments")
	w.store.stampErr = errors.New("store away")
	if _, err := w.keys.RotateNow(ctx, "payments"); !errors.Is(err, ErrPayloadKeyUnavailable) {
		t.Fatalf("RotateNow = %v", err)
	}
	if again, _, _ := w.keys.DataKey(ctx, "payments"); again != first {
		t.Fatal("a rotation that was not recorded dropped the key")
	}
}

// logBuffer is a log a test can read while engines write to it.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func logTo(w *dataKeysWorld) *logBuffer {
	l := &logBuffer{}
	w.keys.Log = slog.New(slog.NewTextHandler(l, nil))
	return l
}

// A wrap is opened again, in the target's own session, and compared with the
// plaintext before anything is written: a wrap that does not open to the key,
// or that cannot be opened, is reported and the record is left as it was.
func TestPayloadDataKeys_RewrapVerifiesTheWrapBeforeWritingIt(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(w *dataKeysWorld)
		reason string
	}{
		"a wrap to other bytes": {func(w *dataKeysWorld) { w.stub.wrongWrap = true }, "IncompleteAnswer"},
		"a wrap that cannot be opened": {func(w *dataKeysWorld) {
			w.stub.decrypt = func(key string) error {
				if key == newKeyName {
					return &provider.Error{Class: provider.Refused, Op: "data-key", Code: "AccessDeniedException"}
				}
				return nil
			}
		}, "AccessDeniedException"},
		"a wrap whose check cannot be asked": {func(w *dataKeysWorld) {
			w.stub.decrypt = func(key string) error {
				if key == newKeyName {
					return &provider.Error{Class: provider.Unavailable, Op: "data-key", Code: "Throttling"}
				}
				return nil
			}
		}, "UNAVAILABLE"},
	} {
		t.Run(name, func(t *testing.T) {
			w, id, _ := rewrapWorld(t)
			before := w.store.written[0]
			tc.change(w)
			got, err := w.keys.Rewrap(context.Background(), "payments")
			rem := remainingOf(got, id)
			if err != nil || got.Rewrapped != 0 || rem == nil || rem.Reason != tc.reason {
				t.Fatalf("Rewrap = %+v, %v; want %s remaining", got, err, tc.reason)
			}
			if w.store.written[0].Key != before.Key || !bytes.Equal(w.store.written[0].Wrapped, before.Wrapped) || !w.store.written[0].RewrappedAt.IsZero() {
				t.Fatalf("a wrap that did not verify was written: %+v", w.store.written[0])
			}
			for _, p := range w.stub.encrypted {
				if !bytes.Equal(p, make([]byte, len(p))) {
					t.Fatal("a plaintext was left unzeroed")
				}
			}
		})
	}
}

// A rewrap that stops partway answers what it did before it stopped, with the
// error, so the caller can say so and repeat it.
func TestPayloadDataKeys_RewrapKeepsWhatMovedWhenItStops(t *testing.T) {
	ctx := context.Background()
	w, first, _ := rewrapWorld(t)
	w.keys.Rotate = time.Nanosecond
	w.now = w.now.Add(time.Second)
	w.policy.Key = oldKeyName
	if _, _, err := w.keys.DataKey(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	w.policy.Key = newKeyName
	w.stub.encrypt = func(string) error {
		// The target leaves allowed_keys after the first record is wrapped.
		w.keys.Allowed = func(k artifacts.PayloadKey) bool { return k.Key == oldKeyName }
		return nil
	}
	got, err := w.keys.Rewrap(ctx, "payments")
	if !errors.Is(err, ErrPayloadKeyRefused) || got.Rewrapped != 1 || w.store.written[0].ID != first || w.store.written[0].Key != newKeyName {
		t.Fatalf("Rewrap = %+v, %v; want the first moved and the refusal", got, err)
	}
}

// The rewrap's handler names what moved in its error and in the audit record
// it appends even on error.
func TestRewrapPayloadKeys_AnErrorNamesWhatMoved(t *testing.T) {
	ctx := context.Background()
	w, _, _ := rewrapWorld(t)
	w.keys.Rotate = time.Nanosecond
	w.now = w.now.Add(time.Second)
	w.policy.Key = oldKeyName
	if _, _, err := w.keys.DataKey(ctx, "payments"); err != nil {
		t.Fatal(err)
	}
	w.policy.Key = newKeyName
	w.stub.encrypt = func(string) error {
		w.keys.Allowed = func(k artifacts.PayloadKey) bool { return k.Key == oldKeyName }
		return nil
	}
	note := &auditNote{}
	_, err := adminService(t, w, nil).RewrapPayloadKeys(context.WithValue(ctx, auditNoteKey{}, note),
		req(&orkstackv1.RewrapPayloadKeysRequest{Namespace: "payments"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || err == nil || !strings.Contains(err.Error(), "1 rewrapped, 0 already current and 0 remaining before it stopped") {
		t.Fatalf("RewrapPayloadKeys = %v", err)
	}
	if !strings.Contains(note.always, "rewrapped=1 current=0 remaining=0 stopped") {
		t.Fatalf("audit note = %q", note.always)
	}
}

// A stamp that is not one fails closed: no key is served under a rotation that
// cannot be read. A store that does not answer does not: the last stamp read
// stands. Both recover when the store answers.
func TestPayloadDataKeys_ACorruptStampFailsClosed(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	first, _, err := w.keys.DataKey(ctx, "payments")
	if err != nil {
		t.Fatal(err)
	}
	w.store.stampErr = fmt.Errorf("%w: not a stamp", artifacts.ErrInvalidRecordKey)
	w.now = w.now.Add(payloadKeyStampTTL)
	if _, _, err := w.keys.DataKey(ctx, "payments"); !errors.Is(err, ErrPayloadKeyUnavailable) {
		t.Fatalf("DataKey with a corrupt stamp = %v, want ErrPayloadKeyUnavailable", err)
	}
	if w.stub.calls != 1 {
		t.Fatalf("a key was made under a stamp that cannot be read (%d makes)", w.stub.calls)
	}
	// Mended, it serves again, and the rotation it holds is honoured.
	w.store.stampErr, w.store.stamp = nil, w.now
	w.now = w.now.Add(payloadKeyStampTTL)
	if next, _, err := w.keys.DataKey(ctx, "payments"); err != nil || next == first {
		t.Fatalf("after the stamp was mended: %q, %v; want a new key", next, err)
	}
}

// A caller that finds another reading a namespace's stamp for the first time
// takes a never-read zero stamp, and the log says so once, not at every ask.
func TestPayloadDataKeys_AnUnreadStampIsLoggedOnce(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	l := logTo(w)
	c := w.keys.stampOf("payments")
	c.mu.Lock()
	c.reading = true
	c.mu.Unlock()
	for range 3 {
		w.keys.rotateAfter(ctx, "payments")
	}
	if n := strings.Count(l.String(), "never read"); n != 1 {
		t.Fatalf("logged %d times:\n%s", n, l.String())
	}
}

// A stamp read is bounded by the caller's context, and a read that was cut
// short is not a read: the next ask tries again at once and the last stamp
// stands meanwhile.
func TestPayloadDataKeys_AStampReadFollowsTheCallersContext(t *testing.T) {
	w := newDataKeysWorld(t)
	w.store.stamp = w.now
	w.store.stampBlock = true
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	at, err := w.keys.rotateAfter(ctx, "payments")
	if err != nil || !at.IsZero() || time.Since(start) > 5*time.Second {
		t.Fatalf("rotateAfter = %v, %v after %s", at, err, time.Since(start))
	}
	w.store.stampBlock = false
	if at, err := w.keys.rotateAfter(context.Background(), "payments"); err != nil || !at.Equal(w.store.stamp) {
		t.Fatalf("the read after a cut-short one = %v, %v; want it read at once", at, err)
	}
}

// The cause behind a record's UNAVAILABLE is in the engine's log, with the
// namespace and the key's id; a store answer that is no record of its key is
// RecordInvalid, not an outage.
func TestPayloadDataKeys_RewrapLogsTheCauseOfWhatRemains(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(w *dataKeysWorld)
		reason string
		cause  string
	}{
		"a store that cannot read": {func(w *dataKeysWorld) { w.store.readErr = errors.New("bucket secret-bucket away") }, "UNAVAILABLE", "bucket secret-bucket away"},
		"a record that is not one": {func(w *dataKeysWorld) {
			w.store.readErr = fmt.Errorf("%w: garbled", artifacts.ErrInvalidRecordKey)
		}, "RecordInvalid", "garbled"},
		"a store that cannot write": {func(w *dataKeysWorld) { w.store.refuse = errors.New("put refused at endpoint-x") }, "UNAVAILABLE", "put refused at endpoint-x"},
		"a provider error that is no provider's": {func(w *dataKeysWorld) {
			w.stub.decrypt = func(string) error { return errors.New("dial tcp 10.0.0.1: refused") }
		}, "UNAVAILABLE", "dial tcp 10.0.0.1: refused"},
	} {
		t.Run(name, func(t *testing.T) {
			w, id, _ := rewrapWorld(t)
			l := logTo(w)
			tc.change(w)
			if w.store.refuse != nil {
				// Only the write fails: reads pass, so the rewrite is reached.
				refuse := w.store.refuse
				w.store.refuse = nil
				w.store.rewriteErr = refuse
			}
			got, err := w.keys.Rewrap(context.Background(), "payments")
			rem := remainingOf(got, id)
			if err != nil || rem == nil || rem.Reason != tc.reason {
				t.Fatalf("Rewrap = %+v, %v; want %s", got, err, tc.reason)
			}
			text := l.String()
			if !strings.Contains(text, id) || !strings.Contains(text, "payments") || !strings.Contains(text, tc.cause) {
				t.Fatalf("the log does not name the namespace, the key and the cause %q:\n%s", tc.cause, text)
			}
		})
	}
}
