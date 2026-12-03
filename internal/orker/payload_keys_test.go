package orker

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// keyEngine answers GetPayloadKey from answers, one a call, then the last
// one again. It stands in for the engine's refusals, which a real engine
// gives only on a cluster in a given state.
type keyEngine struct {
	mu      sync.Mutex
	answers []func() (*orkstackv1.GetPayloadKeyResponse, error)
	asked   []string
}

func (e *keyEngine) GetPayloadKey(_ context.Context, req *orkstackv1.GetPayloadKeyRequest) (*orkstackv1.GetPayloadKeyResponse, error) {
	e.mu.Lock()
	e.asked = append(e.asked, req.GetNamespace()+"/"+req.GetRunId())
	i := min(len(e.asked), len(e.answers)) - 1
	answer := e.answers[i]
	e.mu.Unlock()
	return answer()
}

func keyBytes(b byte) []byte { return bytes.Repeat([]byte{b}, payloadcrypt.KeySize) }

func give(b byte) func() (*orkstackv1.GetPayloadKeyResponse, error) {
	return func() (*orkstackv1.GetPayloadKeyResponse, error) {
		return &orkstackv1.GetPayloadKeyResponse{Key: keyBytes(b), Algorithm: "AES-256-GCM", KeepSeconds: 60}, nil
	}
}

func refuseKey(code connect.Code, words string) func() (*orkstackv1.GetPayloadKeyResponse, error) {
	return func() (*orkstackv1.GetPayloadKeyResponse, error) {
		return nil, connect.NewError(code, errors.New(words))
	}
}

// testKeys is EngineTaskKeys on a clock the test moves, whose waits only
// count and move it.
func testKeys(e *keyEngine) (*EngineTaskKeys, *time.Time, *[]time.Duration) {
	now := time.Unix(1700000000, 0)
	var waits []time.Duration
	k := NewEngineTaskKeys(e)
	k.now = func() time.Time { return now }
	k.wait = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		now = now.Add(d)
		var total time.Duration
		for _, w := range waits {
			total += w
		}
		if total > payloadKeyBudget {
			return context.DeadlineExceeded
		}
		return nil
	}
	return k, &now, &waits
}

// A run's key is asked of the engine with the run's id and no namespace,
// kept while it is used, and asked again only once it has gone unused for
// its keep.
func TestEngineTaskKeys_AsksOnceAndKeepsWhileUsed(t *testing.T) {
	ctx := context.Background()
	e := &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){give(7), give(8)}}
	k, now, _ := testKeys(e)
	key, err := k.KeyFor(ctx, payloadcrypt.RunContext("ork-1"))
	if err != nil || key == nil || len(e.asked) != 1 || e.asked[0] != "/ork-1" {
		t.Fatalf("KeyFor = %v, %v; asked %q", key, err, e.asked)
	}
	*now = now.Add(50 * time.Second)
	if again, _ := k.KeyFor(ctx, payloadcrypt.RunContext("ork-1")); again != key || len(e.asked) != 1 {
		t.Fatalf("within its keep: asked %d times", len(e.asked))
	}
	*now = now.Add(50 * time.Second) // 50 s after its last use
	if again, _ := k.KeyFor(ctx, payloadcrypt.RunContext("ork-1")); again != key || len(e.asked) != 1 {
		t.Fatal("a key in use was dropped at its first keep")
	}
	*now = now.Add(61 * time.Second)
	if next, _ := k.KeyFor(ctx, payloadcrypt.RunContext("ork-1")); next == key || len(e.asked) != 2 {
		t.Fatalf("past its keep: asked %d times, want the engine asked again", len(e.asked))
	}
}

// A refusal that lags a moment is asked again at a doubling spacing, and a
// key is had once the engine gives it; a refusal the engine would repeat
// is ErrPayloadKeyNotAdmitted at once; an engine that keeps refusing past
// the budget is an error that is not that one.
func TestEngineTaskKeys_AsksAgainWithinTheBudget(t *testing.T) {
	ctx := context.Background()
	e := &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){
		refuseKey(connect.CodeFailedPrecondition, "ATTEMPT_NOT_HELD: the caller does not hold this attempt"),
		refuseKey(connect.CodeUnavailable, "PAYLOAD_KEY_UNAVAILABLE: ask again"),
		give(7),
	}}
	k, _, waits := testKeys(e)
	if key, err := k.KeyFor(ctx, payloadcrypt.RunContext("ork-1")); err != nil || key == nil {
		t.Fatalf("KeyFor = %v, %v", key, err)
	}
	if len(*waits) != 2 || (*waits)[0] != time.Second || (*waits)[1] != 2*time.Second {
		t.Fatalf("waits = %v, want 1s then 2s", *waits)
	}

	e = &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){
		refuseKey(connect.CodeFailedPrecondition, "PAYLOAD_KEY_NOT_ADMITTED: the run is not an encrypted run an engine admitted")}}
	k, _, waits = testKeys(e)
	if _, err := k.KeyFor(ctx, payloadcrypt.RunContext("ork-1")); !errors.Is(err, ErrPayloadKeyNotAdmitted) || len(*waits) != 0 {
		t.Fatalf("KeyFor = %v after %d waits; want ErrPayloadKeyNotAdmitted at once", err, len(*waits))
	}

	e = &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){refuseKey(connect.CodeUnavailable, "PAYLOAD_KEY_UNAVAILABLE")}}
	k, _, waits = testKeys(e)
	_, err := k.KeyFor(ctx, payloadcrypt.RunContext("ork-1"))
	if err == nil || errors.Is(err, ErrPayloadKeyNotAdmitted) {
		t.Fatalf("KeyFor past the budget = %v", err)
	}
	for _, w := range *waits {
		if w > payloadKeyMaxWait {
			t.Fatalf("a wait of %v, over %v", w, payloadKeyMaxWait)
		}
	}
}

// An answer that is not a key is not kept and is an error.
func TestEngineTaskKeys_AnAnswerThatIsNoKey(t *testing.T) {
	e := &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){func() (*orkstackv1.GetPayloadKeyResponse, error) {
		return &orkstackv1.GetPayloadKeyResponse{Key: []byte("short"), KeepSeconds: 60}, nil
	}}}
	k, _, _ := testKeys(e)
	if key, err := k.KeyFor(context.Background(), payloadcrypt.RunContext("ork-1")); err == nil || key != nil {
		t.Fatalf("KeyFor = %v, %v", key, err)
	}
}

// A refusal the engine would give again is not asked again: the caller may
// not use the key, asked for no run, or the engine refused by a reason that
// does not change. Each fails at once, as not admitted.
func TestEngineTaskKeys_ARefusalForGoodIsNotAskedAgain(t *testing.T) {
	for _, answer := range []func() (*orkstackv1.GetPayloadKeyResponse, error){
		refuseKey(connect.CodePermissionDenied, "the caller may not use this run's key"),
		refuseKey(connect.CodeInvalidArgument, "run_id must be a name"),
		refuseKey(connect.CodeFailedPrecondition, "IDENTITY_ENGINE_REFUSED: this engine issues no token for this request"),
		// The reason is the message's first word, not a word anywhere in it.
		refuseKey(connect.CodeFailedPrecondition, "IDENTITY_ENGINE_REFUSED: not ATTEMPT_NOT_HELD"),
		refuseKey(connect.CodeFailedPrecondition, "PAYLOAD_KEY_NOT_ADMITTED: the run is not an encrypted run an engine admitted"),
		refuseKey(connect.CodeNotFound, "no such run"),
	} {
		e := &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){answer}}
		k, _, waits := testKeys(e)
		if _, err := k.KeyFor(context.Background(), payloadcrypt.RunContext("ork-1")); !errors.Is(err, ErrPayloadKeyNotAdmitted) || len(*waits) != 0 || len(e.asked) != 1 {
			t.Errorf("KeyFor = %v after %d asks and %d waits; want a refusal at once", err, len(e.asked), len(*waits))
		}
	}
}

// Callers asking for one run's key at once all get the one key; a caller
// that leaves ends nothing for the others.
func TestEngineTaskKeys_CallersAtOnceShareTheAnswer(t *testing.T) {
	release := make(chan struct{})
	e := &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){func() (*orkstackv1.GetPayloadKeyResponse, error) {
		<-release
		return give(7)()
	}}}
	k := NewEngineTaskKeys(e)
	left, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := k.KeyFor(left, payloadcrypt.RunContext("ork-1")); !errors.Is(err, context.Canceled) {
		t.Fatalf("a caller that left = %v, want its own cancellation", err)
	}
	const callers = 8
	keys := make(chan *payloadcrypt.Key, callers)
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			key, err := k.KeyFor(context.Background(), payloadcrypt.RunContext("ork-1"))
			if err != nil {
				t.Error(err)
			}
			keys <- key
		})
	}
	close(release)
	wg.Wait()
	close(keys)
	var first *payloadcrypt.Key
	for key := range keys {
		if first == nil {
			first = key
		}
		if key == nil || key.ID() != first.ID() {
			t.Fatalf("callers got different keys")
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.asked) > callers {
		t.Fatalf("the engine was asked %d times for %d callers", len(e.asked), callers)
	}
}

// A fault that may pass is asked again, never taken as a refusal for good:
// a connection the engine dropped as it restarted, its own internal fault,
// a credential being rotated, an engine of another release that does not
// know the call yet.
func TestEngineTaskKeys_AFaultThatMayPassIsAskedAgain(t *testing.T) {
	for _, answer := range []func() (*orkstackv1.GetPayloadKeyResponse, error){
		refuseKey(connect.CodeUnknown, "unexpected EOF"),
		refuseKey(connect.CodeInternal, "the key's release failed"),
		refuseKey(connect.CodeUnauthenticated, "token expired"),
		refuseKey(connect.CodeUnimplemented, "unknown procedure"),
		refuseKey(connect.CodeFailedPrecondition, "ATTEMPT_NOT_HELD: the caller does not hold this attempt"),
	} {
		e := &keyEngine{answers: []func() (*orkstackv1.GetPayloadKeyResponse, error){answer, give(7)}}
		k, _, waits := testKeys(e)
		if key, err := k.KeyFor(context.Background(), payloadcrypt.RunContext("ork-1")); err != nil || key == nil || len(*waits) != 1 {
			t.Errorf("KeyFor = %v, %v after %d waits; want the key on the second ask", key, err, len(*waits))
		}
	}
}
