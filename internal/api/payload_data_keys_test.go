package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// stubKeys is a provider whose data keys answer as a test says. It stands in
// for a provider only for what a real one does not do on demand: refuse, be
// away, answer late. The real types' data keys are tested against Moto and
// Vault (TestIntegration_AWSProviderMakesAndOpensADataKey,
// TestIntegration_VaultMakesAndOpensADataKey).
type stubKeys struct {
	provider.Provider
	mu     sync.Mutex
	calls  int
	answer func(n int) error
	// plain is each wrapped key's plaintext, as made; opened counts the
	// opens asked of the provider.
	plain  map[string][]byte
	opened int
	// decrypt and encrypt, when set, answer an open or a wrap before the stub does.
	decrypt func(key string) error
	encrypt func(key string) error
	// encrypted is each plaintext a wrap was handed, as the slice itself, so
	// that a test can see it cleared.
	encrypted [][]byte
	// wrongWrap makes a wrap that does not open to the plaintext it was made
	// from: the wrapped bytes are as any other, the key behind them is not.
	wrongWrap bool
}

func (s *stubKeys) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *stubKeys) Name() string     { return "kms" }
func (s *stubKeys) Type() string     { return "aws" }
func (s *stubKeys) Audience() string { return "sts.amazonaws.com" }
func (s *stubKeys) Login(_ context.Context, _ string, who provider.Attempt, token provider.TokenSource) (provider.Session, error) {
	if _, _, err := token(context.Background()); err != nil {
		return nil, err
	}
	return &stubSession{p: s, ns: who.Namespace}, nil
}

type stubSession struct {
	provider.Session
	p  *stubKeys
	ns string
}

func (s *stubSession) Close(context.Context) error { return nil }
func (s *stubSession) GenerateDataKey(_ context.Context, key string) ([]byte, []byte, error) {
	s.p.mu.Lock()
	s.p.calls++
	n := s.p.calls
	s.p.mu.Unlock()
	if s.p.answer != nil {
		if err := s.p.answer(n); err != nil {
			return nil, nil, err
		}
	}
	plain := bytes.Repeat([]byte{byte(n)}, provider.DataKeySize)
	s.p.mu.Lock()
	if s.p.plain == nil {
		s.p.plain = map[string][]byte{}
	}
	s.p.plain["wrapped-"+key] = bytes.Clone(plain)
	s.p.mu.Unlock()
	return plain, []byte("wrapped-" + key), nil
}
func (s *stubSession) EncryptDataKey(_ context.Context, key string, plaintext []byte) ([]byte, error) {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	if s.p.encrypt != nil {
		if err := s.p.encrypt(key); err != nil {
			return nil, err
		}
	}
	s.p.encrypted = append(s.p.encrypted, plaintext)
	if s.p.plain == nil {
		s.p.plain = map[string][]byte{}
	}
	s.p.plain["wrapped-"+key] = bytes.Clone(plaintext)
	if s.p.wrongWrap {
		s.p.plain["wrapped-"+key][0] ^= 0xff
	}
	return []byte("wrapped-" + key), nil
}
func (s *stubSession) DecryptDataKey(_ context.Context, key string, wrapped []byte) ([]byte, error) {
	s.p.mu.Lock()
	defer s.p.mu.Unlock()
	s.p.opened++
	if s.p.decrypt != nil {
		if err := s.p.decrypt(key); err != nil {
			return nil, err
		}
	}
	if string(wrapped) != "wrapped-"+key {
		return nil, &provider.Error{Class: provider.Refused, Op: "decrypt", Code: "InvalidCiphertext"}
	}
	return bytes.Clone(s.p.plain[string(wrapped)]), nil
}

type memPayloadKeys struct {
	mu      sync.Mutex
	written []artifacts.PayloadKeyRecord
	refuse  error
	// misname answers a read with a record of another id.
	misname bool

	// versions counts each record's writes, by id: a version is its count.
	versions map[string]int
	// conflicts is how many rewrites are refused as a change that won first.
	conflicts int
	// beforeRewrite, when set, runs under the store's lock before a rewrite
	// is judged: another replica's change.
	beforeRewrite func(m *memPayloadKeys)
	listErr       error
	// readErr refuses the read of one record (ReadPayloadKeyVersion).
	readErr error
	// stamp is the namespace's rotate-after stamp; stampErr refuses its read.
	stamp      time.Time
	stampErr   error
	stampReads int
	// stampBlock holds a stamp read until its context ends.
	stampBlock bool
	// rewriteErr refuses a rewrite alone.
	rewriteErr error
	// extra is keys the count reports beyond those written.
	extra int
}

func (m *memPayloadKeys) WritePayloadKey(_ context.Context, r artifacts.PayloadKeyRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refuse != nil {
		return m.refuse
	}
	if m.versions == nil {
		m.versions = map[string]int{}
	}
	m.written = append(m.written, r)
	return nil
}

func (m *memPayloadKeys) ListPayloadKeys(_ context.Context, namespace string) ([]artifacts.PayloadKeyRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.listErr != nil {
		return nil, m.listErr
	}
	var out []artifacts.PayloadKeyRecord
	for _, r := range m.written {
		if r.Namespace == namespace {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memPayloadKeys) ReadPayloadKeyVersion(_ context.Context, namespace, id string) (artifacts.PayloadKeyRecord, string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refuse != nil {
		return artifacts.PayloadKeyRecord{}, "", false, m.refuse
	}
	if m.readErr != nil {
		return artifacts.PayloadKeyRecord{}, "", false, m.readErr
	}
	for _, r := range m.written {
		if r.Namespace == namespace && r.ID == id {
			return r, fmt.Sprint(m.versions[id]), true, nil
		}
	}
	return artifacts.PayloadKeyRecord{}, "", false, nil
}

func (m *memPayloadKeys) RewritePayloadKey(_ context.Context, next artifacts.PayloadKeyRecord, version string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.beforeRewrite != nil {
		m.beforeRewrite(m)
	}
	if m.refuse != nil {
		return m.refuse
	}
	if m.rewriteErr != nil {
		return m.rewriteErr
	}
	if m.conflicts > 0 {
		m.conflicts--
		return fmt.Errorf("a change won: %w", artifacts.ErrPayloadKeyChanged)
	}
	for i, r := range m.written {
		if r.Namespace == next.Namespace && r.ID == next.ID {
			if fmt.Sprint(m.versions[r.ID]) != version {
				return artifacts.ErrPayloadKeyChanged
			}
			m.written[i] = next
			m.versions[r.ID]++
			return nil
		}
	}
	return artifacts.ErrPayloadKeyChanged
}

func (m *memPayloadKeys) CountPayloadKeys(_ context.Context, namespace string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.listErr != nil {
		return 0, m.listErr
	}
	n := m.extra
	for _, r := range m.written {
		if r.Namespace == namespace {
			n++
		}
	}
	return n, nil
}

func (m *memPayloadKeys) ReadPayloadKeyRotateAfter(ctx context.Context, _ string) (time.Time, bool, error) {
	m.mu.Lock()
	block := m.stampBlock
	m.mu.Unlock()
	if block {
		<-ctx.Done()
		return time.Time{}, false, ctx.Err()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stampReads++
	if m.stampErr != nil {
		return time.Time{}, false, m.stampErr
	}
	return m.stamp, !m.stamp.IsZero(), nil
}

func (m *memPayloadKeys) RotatePayloadKeyAfter(_ context.Context, _ string, at time.Time) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stampErr != nil {
		return time.Time{}, m.stampErr
	}
	if at.After(m.stamp) {
		m.stamp = at
	}
	return m.stamp, nil
}

func (m *memPayloadKeys) ReadPayloadKey(_ context.Context, namespace, id string) (artifacts.PayloadKeyRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refuse != nil {
		return artifacts.PayloadKeyRecord{}, false, m.refuse
	}
	for _, r := range m.written {
		if r.Namespace == namespace && r.ID == id {
			if m.misname {
				r.ID = "pk_11111111111111111111111111"
			}
			return r, true, nil
		}
	}
	return artifacts.PayloadKeyRecord{}, false, nil
}

type dataKeysWorld struct {
	keys   *PayloadDataKeys
	stub   *stubKeys
	store  *memPayloadKeys
	now    time.Time
	policy artifacts.PayloadKey
	nsID   string
	none   bool
	// policyErr, when set, is what reading the namespace's key answers.
	policyErr error
}

func newDataKeysWorld(t *testing.T) *dataKeysWorld {
	t.Helper()
	w := &dataKeysWorld{stub: &stubKeys{}, store: &memPayloadKeys{}, now: time.Unix(1700000000, 0), nsID: "ns_x",
		policy: artifacts.PayloadKey{Provider: "kms", Principal: "role", Key: "alias/ork-payments"}}
	w.keys = &PayloadDataKeys{
		Policy: func(context.Context, string) (*artifacts.PayloadKey, string, error) {
			if w.policyErr != nil {
				return nil, "", w.policyErr
			}
			if w.none {
				return nil, w.nsID, nil
			}
			p := w.policy
			return &p, w.nsID, nil
		},
		Provider: func(name string) (provider.Provider, bool) { return w.stub, name == "kms" },
		Token:    func(context.Context, string, string, string) (string, error) { return "token", nil },
		Store:    w.store, Rotate: time.Hour, By: "engine-1", Now: func() time.Time { return w.now },
	}
	return w
}

// A data key is made once and kept for its rotation: written, wrapped,
// before it is first used; a policy that names another key, or a key past
// its rotation, makes a new one.
func TestPayloadDataKeys_MakesKeepsAndRotates(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	id, key, err := w.keys.DataKey(ctx, "payments")
	if err != nil || key == nil || len(w.store.written) != 1 || w.store.written[0].ID != id ||
		string(w.store.written[0].Wrapped) != "wrapped-alias/ork-payments" {
		t.Fatalf("DataKey = %q, %v; written %v", id, err, w.store.written)
	}
	if again, _, _ := w.keys.DataKey(ctx, "payments"); again != id || w.stub.calls != 1 {
		t.Fatalf("within its rotation: %q after %d calls, want %q kept", again, w.stub.calls, id)
	}
	w.now = w.now.Add(time.Hour)
	if next, _, _ := w.keys.DataKey(ctx, "payments"); next == id || w.stub.calls != 2 {
		t.Fatalf("past its rotation: %q after %d calls, want a new key", next, w.stub.calls)
	}
	w.policy.Key = "alias/ork-other"
	if _, _, err := w.keys.DataKey(ctx, "payments"); err != nil || w.stub.calls != 3 {
		t.Fatalf("another policy key: %v after %d calls, want a new key", err, w.stub.calls)
	}
	st := w.keys.State("payments")
	if st.GetState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_ADMITS || st.GetCurrentKeyId() != w.store.written[2].ID {
		t.Fatalf("state = %v", st)
	}
}

// A provider that does not answer refuses new runs at once until it is
// asked again, no sooner than a delay that doubles from 5 s to 60 s; one
// that refused three times in 30 s is asked again after 5 min. Each says so
// in the namespace's state, with the provider's code and since when.
func TestPayloadDataKeys_PacesAProviderThatFails(t *testing.T) {
	ctx := context.Background()
	w := newDataKeysWorld(t)
	away := &provider.Error{Class: provider.Unavailable, Op: "data-key", Code: "Throttling"}
	w.stub.answer = func(int) error { return away }
	if _, _, err := w.keys.DataKey(ctx, "payments"); !errors.Is(err, ErrPayloadKeyUnavailable) {
		t.Fatalf("= %v, want ErrPayloadKeyUnavailable", err)
	}
	if st := w.keys.State("payments"); st.GetState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_NOT_ANSWERING || st.GetStateCode() != "Throttling" {
		t.Fatalf("state = %v", st)
	}
	for _, step := range []struct {
		wait  time.Duration
		calls int
	}{{4 * time.Second, 1}, {time.Second, 2}, {9 * time.Second, 2}, {time.Second, 3}} {
		w.now = w.now.Add(step.wait)
		_, _, _ = w.keys.DataKey(ctx, "payments")
		if w.stub.calls != step.calls {
			t.Fatalf("after %v more: %d calls, want %d", step.wait, w.stub.calls, step.calls)
		}
	}

	w = newDataKeysWorld(t)
	refused := &provider.Error{Class: provider.Refused, Op: "data-key", Code: "DisabledException"}
	w.stub.answer = func(int) error { return refused }
	// Paced as an outage is (5 s, then 10 s), three refusals fall in 30 s.
	for _, wait := range []time.Duration{0, 5 * time.Second, 10 * time.Second} {
		w.now = w.now.Add(wait)
		if _, _, err := w.keys.DataKey(ctx, "payments"); !errors.Is(err, ErrPayloadKeyRefused) {
			t.Fatalf("= %v, want ErrPayloadKeyRefused", err)
		}
	}
	w.now = w.now.Add(4 * time.Minute)
	_, _, _ = w.keys.DataKey(ctx, "payments")
	if w.stub.calls != 3 {
		t.Fatalf("within 5 min of a third refusal: %d calls, want 3", w.stub.calls)
	}
	w.now = w.now.Add(time.Minute)
	_, _, _ = w.keys.DataKey(ctx, "payments")
	if st := w.keys.State("payments"); w.stub.calls != 4 || st.GetState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_REFUSED {
		t.Fatalf("after 5 min: %d calls, state %v", w.stub.calls, st)
	}
}

// A data key whose wrapped form the store does not take is never used: the
// namespace's own way back to its runs' keys is never silently absent.
func TestPayloadDataKeys_AKeyNotStoredIsNotUsed(t *testing.T) {
	w := newDataKeysWorld(t)
	w.store.refuse = errors.New("store away")
	if _, key, err := w.keys.DataKey(context.Background(), "payments"); key != nil || !errors.Is(err, ErrPayloadKeyUnavailable) {
		t.Fatalf("= %v, %v; want no key and ErrPayloadKeyUnavailable", key, err)
	}
}

// A key the deployment no longer allows makes no new data key: removing an
// allowed_keys entry takes effect at the namespace's next data key.
func TestPayloadDataKeys_AKeyNoLongerAllowedIsRefused(t *testing.T) {
	w := newDataKeysWorld(t)
	w.keys.Allowed = func(artifacts.PayloadKey) bool { return false }
	if _, key, err := w.keys.DataKey(context.Background(), "payments"); key != nil || !errors.Is(err, ErrPayloadKeyRefused) || w.stub.calls != 0 {
		t.Fatalf("= %v, %v after %d calls; want ErrPayloadKeyRefused and no provider call", key, err, w.stub.calls)
	}
	if st := w.keys.State("payments"); st.GetState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_REFUSED || st.GetStateCode() != "KeyNotAllowed" {
		t.Fatalf("state = %v, want REFUSED KeyNotAllowed", st)
	}
}

// A namespace whose policy names another key while its old one is paced is
// asked at once: the wait was the old key's.
func TestPayloadDataKeys_AChangedPolicyIsNotHeldToTheOldWait(t *testing.T) {
	w := newDataKeysWorld(t)
	w.stub.answer = func(n int) error {
		if n == 1 {
			return &provider.Error{Class: provider.Refused, Op: "data-key", Code: "NotFoundException"}
		}
		return nil
	}
	_, _, _ = w.keys.DataKey(context.Background(), "payments")
	w.policy.Key = "alias/ork-fixed"
	if _, _, err := w.keys.DataKey(context.Background(), "payments"); err != nil || w.stub.calls != 2 {
		t.Fatalf("= %v after %d calls, want the fixed key asked at once", err, w.stub.calls)
	}
}

// A key that keeps refusing is asked again no sooner than 5 min, every time
// after its third refusal, until it answers.
func TestPayloadDataKeys_ARefusingKeyStaysAtFiveMinutes(t *testing.T) {
	w := newDataKeysWorld(t)
	w.stub.answer = func(int) error {
		return &provider.Error{Class: provider.Refused, Op: "data-key", Code: "DisabledException"}
	}
	for _, wait := range []time.Duration{0, 5 * time.Second, 10 * time.Second, 5 * time.Minute} {
		w.now = w.now.Add(wait)
		_, _, _ = w.keys.DataKey(context.Background(), "payments")
	}
	w.now = w.now.Add(4 * time.Minute)
	_, _, _ = w.keys.DataKey(context.Background(), "payments")
	if w.stub.calls != 4 {
		t.Fatalf("4 min after a fourth refusal: %d calls, want 4", w.stub.calls)
	}
}

// A key the engine cannot use as named (a provider not declared, a
// reference the provider does not take) is refused, never paced as one the
// provider refused.
func TestPayloadDataKeys_AMisnamedKeyIsNotPenalised(t *testing.T) {
	w := newDataKeysWorld(t)
	w.stub.answer = func(int) error { return &provider.Error{Class: provider.Invalid, Op: "data-key", Code: "reference"} }
	for _, wait := range []time.Duration{0, 5 * time.Second, 10 * time.Second, 20 * time.Second} {
		w.now = w.now.Add(wait)
		if _, _, err := w.keys.DataKey(context.Background(), "payments"); !errors.Is(err, ErrPayloadKeyRefused) {
			t.Fatalf("= %v, want ErrPayloadKeyRefused", err)
		}
	}
	if w.stub.calls != 4 {
		t.Fatalf("%d calls, want 4: no 5 min penalty", w.stub.calls)
	}
}

// A namespace's state is read without waiting for its provider, and a caller
// that leaves does not end the key's make for the others.
func TestPayloadDataKeys_StateAndOthersDoNotWaitOnACaller(t *testing.T) {
	w := newDataKeysWorld(t)
	release := make(chan struct{})
	w.stub.answer = func(int) error { <-release; return nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, _, err := w.keys.DataKey(ctx, "payments"); done <- err }()
	for w.stub.count() == 0 {
		time.Sleep(time.Millisecond)
	}
	read := make(chan *orkstackv1.PayloadEncryption, 1)
	go func() { read <- w.keys.State("payments") }()
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		t.Fatal("State waited on the provider")
	}
	cancel()
	<-done
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for w.keys.State("payments").GetState() != orkstackv1.PayloadKeyState_PAYLOAD_KEY_STATE_ADMITS {
		if time.Now().After(deadline) {
			t.Fatalf("the make the first caller left did not finish: %v", w.keys.State("payments"))
		}
		time.Sleep(time.Millisecond)
	}
}

// A stored data key is opened only as the namespace's own, under the key it
// selects now (B21): the record must be of this namespace and its live id, of
// the provider, principal and key the policy names, and that key still
// allowed; anything else is refused before the provider is asked. One that
// passes opens to the key it was made as.
func TestPayloadDataKeys_OpenStoredChecksTheRecordAgainstTheLivePolicy(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		change func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord)
		want   error // nil: opens
	}{
		{name: "the namespace's own record opens"},
		{name: "a record that names another key", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) {
			w.store.misname = true
		}, want: ErrPayloadKeyRefused},
		{name: "another namespace id", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { r.NamespaceID = "ns_old" }, want: ErrPayloadKeyRefused},
		{name: "a namespace recreated under the same name", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { w.nsID = "ns_new" }, want: ErrPayloadKeyRefused},
		{name: "another provider", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { r.Provider = "vault" }, want: ErrPayloadKeyRefused},
		{name: "another principal", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { r.Principal = "other" }, want: ErrPayloadKeyRefused},
		{name: "another key than the policy's", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { w.policy.Key = "alias/ork-next" }, want: ErrPayloadKeyRefused},
		{name: "a key no longer allowed", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) {
			w.keys.Allowed = func(artifacts.PayloadKey) bool { return false }
		}, want: ErrPayloadKeyRefused},
		{name: "a namespace that selects no key", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { w.none = true }, want: ErrPayloadKeyRefused},
		{name: "a record not stored", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { r.ID = "pk_00000000000000000000000000" }, want: ErrPayloadKeyRefused},
		{name: "a store that does not answer", change: func(w *dataKeysWorld, r *artifacts.PayloadKeyRecord) { w.store.refuse = errors.New("store away") }, want: ErrPayloadKeyUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newDataKeysWorld(t)
			id, made, err := w.keys.DataKey(ctx, "payments")
			if err != nil {
				t.Fatal(err)
			}
			r := &w.store.written[0]
			if tc.change != nil {
				tc.change(w, r)
			}
			opensBefore := w.stub.opened
			key, err := w.keys.OpenStored(ctx, "payments", id)
			if tc.want == nil {
				if err != nil || key == nil || key.ID() != made.ID() {
					t.Fatalf("OpenStored = %v, %v; want the key made, %v", key, err, made)
				}
				return
			}
			if !errors.Is(err, tc.want) || key != nil {
				t.Fatalf("OpenStored = %v, %v; want %v", key, err, tc.want)
			}
			if w.stub.opened != opensBefore {
				t.Fatalf("the provider was asked to open a record that failed its checks")
			}
		})
	}
}
