package orker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"golang.org/x/sync/singleflight"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// ErrPayloadKeyNotAdmitted is the engine's refusal of a run's key that it
// would give again: the attempt fails PAYLOAD_KEY_NOT_ADMITTED, not retried.
var ErrPayloadKeyNotAdmitted = errors.New("PAYLOAD_KEY_NOT_ADMITTED")

// The bounds of asking the engine for a run's key (docs/PAYLOAD_ENCRYPTION.md,
// "How an Orker gets a run's key"): a refusal that can lag a moment (the
// cluster's record of a hand-over, a start record) is asked again inside
// the budget, at a spacing that doubles.
const (
	payloadKeyBudget    = 2 * time.Minute
	payloadKeyFirstWait = time.Second
	payloadKeyMaxWait   = 10 * time.Second
	// payloadKeyKeepMax bounds how long a key is kept after its last use,
	// whatever the engine says.
	payloadKeyKeepMax = time.Hour
)

// payloadKeyAsker is the engine's GetPayloadKey (EngineClient).
type payloadKeyAsker interface {
	GetPayloadKey(ctx context.Context, req *orkstackv1.GetPayloadKeyRequest) (*orkstackv1.GetPayloadKeyResponse, error)
}

// EngineTaskKeys is an Orker's source of run keys: the engine, asked for the
// key of a run whose task this Orker holds, and its answers kept in memory
// for as long as the engine allows after their last use. Asks for one run
// at once are one ask. It is a TaskKeys.
type EngineTaskKeys struct {
	engine payloadKeyAsker
	now    func() time.Time
	wait   func(ctx context.Context, d time.Duration) error
	asks   singleflight.Group

	mu   sync.Mutex
	held map[string]heldRunKey
}

type heldRunKey struct {
	key   *payloadcrypt.Key
	keep  time.Duration
	until time.Time
}

var _ TaskKeys = (*EngineTaskKeys)(nil)

// NewEngineTaskKeys asks engine for run keys.
func NewEngineTaskKeys(engine payloadKeyAsker) *EngineTaskKeys {
	return &EngineTaskKeys{engine: engine, now: time.Now, wait: waitKey, held: map[string]heldRunKey{}}
}

func waitKey(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// KeyFor is the key of the run c names: kept, or asked of the engine once
// for every caller asking at the same time. An answer the engine would give
// again (the run is not admitted, the caller may not use its key, the engine
// releases none) is ErrPayloadKeyNotAdmitted at once; one that can lag a
// moment is asked again until the budget is spent.
func (k *EngineTaskKeys) KeyFor(ctx context.Context, c payloadcrypt.Context) (*payloadcrypt.Key, error) {
	if c.Kind != payloadcrypt.KindRun {
		return nil, fmt.Errorf("%w: a %s's context names no run", payloadcrypt.ErrKeyless, c.Kind)
	}
	if key := k.kept(c.ID); key != nil {
		return key, nil
	}
	// The ask is nobody's own: a caller that leaves does not end the others'.
	asked := k.asks.DoChan(c.ID, func() (any, error) {
		if key := k.kept(c.ID); key != nil {
			return key, nil
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), payloadKeyBudget)
		defer cancel()
		return k.ask(ctx, c.ID)
	})
	select {
	case res := <-asked:
		key, _ := res.Val.(*payloadcrypt.Key)
		return key, res.Err
	case <-ctx.Done():
		return nil, fmt.Errorf("the key of run %s: %w", c.ID, ctx.Err())
	}
}

// ask asks the engine for runID's key until it answers, refuses for good,
// or the budget ctx carries is spent.
func (k *EngineTaskKeys) ask(ctx context.Context, runID string) (*payloadcrypt.Key, error) {
	wait := payloadKeyFirstWait
	for {
		resp, err := k.engine.GetPayloadKey(ctx, &orkstackv1.GetPayloadKeyRequest{RunId: runID})
		if err == nil {
			return k.keep(runID, resp)
		}
		if !askAgain(err) {
			return nil, fmt.Errorf("%w: run %s: %w", ErrPayloadKeyNotAdmitted, runID, err)
		}
		if werr := k.wait(ctx, wait); werr != nil {
			return nil, fmt.Errorf("the key of run %s was not had within %s: %w", runID, payloadKeyBudget, err)
		}
		wait = min(2*wait, payloadKeyMaxWait)
	}
}

// askAgain reports whether the engine's refusal can change by asking again
// soon. Only an answer that says it would be given again is final: the
// caller may not use the key or asked for a run of no shape, or the engine
// refused by a reason code that does not change (PAYLOAD_KEY_NOT_ADMITTED,
// IDENTITY_ENGINE_REFUSED), the first word of its message. Anything else,
// a transport fault, an engine restarting or one of another release
// included, is asked again until the budget is spent, and is then
// unavailable, which the task's policy retries.
func askAgain(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodePermissionDenied, connect.CodeInvalidArgument, connect.CodeNotFound:
		return false
	case connect.CodeFailedPrecondition:
		var cerr *connect.Error
		if !errors.As(err, &cerr) {
			return true
		}
		reason, _, _ := strings.Cut(cerr.Message(), ":")
		return reason != "PAYLOAD_KEY_NOT_ADMITTED" && reason != "IDENTITY_ENGINE_REFUSED"
	}
	return true
}

// kept is a key still kept, its keep renewed by this use. Keys past their
// keep are let go.
func (k *EngineTaskKeys) kept(runID string) *payloadcrypt.Key {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.now()
	k.sweep(now)
	h, ok := k.held[runID]
	if !ok {
		return nil
	}
	h.until = now.Add(h.keep)
	k.held[runID] = h
	return h.key
}

// sweep lets go of every key past its keep. Locked.
func (k *EngineTaskKeys) sweep(now time.Time) {
	for id, h := range k.held {
		if !now.Before(h.until) {
			delete(k.held, id)
		}
	}
}

// keep keeps an answer's key for its keep after its last use.
func (k *EngineTaskKeys) keep(runID string, resp *orkstackv1.GetPayloadKeyResponse) (*payloadcrypt.Key, error) {
	key, err := payloadcrypt.NewKey(resp.GetKey())
	if err != nil {
		return nil, fmt.Errorf("the engine answered run %s's key with no key: %w", runID, err)
	}
	keep := min(time.Duration(resp.GetKeepSeconds())*time.Second, payloadKeyKeepMax)
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.now()
	k.sweep(now)
	k.held[runID] = heldRunKey{key: key, keep: keep, until: now.Add(keep)}
	return key, nil
}
