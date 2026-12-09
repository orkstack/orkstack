package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"golang.org/x/sync/singleflight"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// runKeyClient is what RunKeys asks the cluster: the run's execution (its
// memo) and that execution's first event (its start).
type runKeyClient interface {
	DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
	GetWorkflowHistory(ctx context.Context, workflowID, runID string, isLongPoll bool,
		filterType enumspb.HistoryEventFilterType) client.HistoryEventIterator
}

// runKeysCacheSize bounds how many runs' keys an engine keeps at once; past
// it the cache starts again empty.
const runKeysCacheSize = 4096

// runKeyRefusalKept is how long a refusal that asking again soon would only
// repeat is kept: a run that has no key to give, or whose key this process,
// whose key files were read at boot, cannot open.
const runKeyRefusalKept = 30 * time.Second

// RunKeys is an engine's way to a run's key outside workflow code
// (payload-encryption.md §4.1 rule 5): one describe of the run for its memo,
// and one read of the described execution's first event, which must hold
// the run to rule 6's test, before the key is used for anything. It needs the
// cluster and the engines' keys, and no provider. A key is kept for the run
// it was read for: every execution of a run carries its tree's one key. Asks
// for one run at once are one ask of the cluster.
type RunKeys struct {
	client atomic.Pointer[boundKeyClient] // nil until Bind
	keys   *payloadcrypt.EngineKeys
	asks   singleflight.Group // by run id

	mu      sync.Mutex
	cache   map[string]RunKeyHeld // by run id
	refused map[string]runKeyRefused
}

// runKeyRefused is a refusal kept until a time.
type runKeyRefused struct {
	err   error
	until time.Time
}

// ErrRunNotEncrypted is RunKeyFor's answer for a run whose memo holds no key
// field: a run that is not encrypted, which has no key to give. It is
// payloadcrypt.ErrKeyless too, so every reader that cannot open a run without
// a key reads it as before; a sender tells it apart, and sends that run's
// payloads plain.
var ErrRunNotEncrypted = errors.New("the run is not encrypted")

// boundKeyClient is the client a RunKeys asks, once it is given one.
type boundKeyClient struct{ runKeyClient }

// NewRunKeys reads runs' keys through c with keys. A nil c is given later,
// by Bind: until then every ask is refused, and kept by nobody.
func NewRunKeys(c runKeyClient, keys *payloadcrypt.EngineKeys) *RunKeys {
	r := &RunKeys{keys: keys, cache: map[string]RunKeyHeld{}, refused: map[string]runKeyRefused{}}
	if c != nil {
		r.Bind(c)
	}
	return r
}

// Bind gives r the client it asks: the one an engine dialed with the
// converters whose reader keys r is (ReadRunsWith). The first client
// given stays.
func (r *RunKeys) Bind(c runKeyClient) {
	r.client.CompareAndSwap(nil, &boundKeyClient{c})
}

// errRunKeysUnbound is an ask before the engine's client was dialed.
var errRunKeysUnbound = errors.New("the engine's client is not dialed yet")

// ReadRunsWith readies options ClientOptions built for an engine process,
// whose own activities (PublishEvent first) read a sealed run's arguments:
// with keys, its data converter's root face opens a payload sealed for a run
// with that run's key (payload-encryption.md §4.1 rule 5), read by the
// RunKeys it returns, which the caller binds to the client it dials with o
// (RunKeys reads only a run's memo and start, never through the converter).
// It changes o's converters only, in place, so the options stay the ones
// telemetry.ClientOptions built. Without keys o is left as it is, and the
// RunKeys is nil.
func ReadRunsWith(o *client.Options, keys *payloadcrypt.EngineKeys) *RunKeys {
	if keys == nil {
		return nil
	}
	rk := NewRunKeys(nil, keys)
	dc := NewDataConverter(keys).WithReaderKeys(rk.KeyFor)
	o.DataConverter, o.FailureConverter = dc, payloadcrypt.NewFailureConverter(dc, true)
	return rk
}

// RunKeyHeld is a run's key, and the memo field it was opened from, verified.
type RunKeyHeld struct {
	Key   *payloadcrypt.Key
	Field payloadcrypt.KeyMemo
	// AdmissionSHA256 is the admission digest the plan of the start that
	// opened names: what a key's release reads the run's admission by.
	AdmissionSHA256 string
	// Since is when this engine had the key, by its own clock: what a run's
	// key state is dated by while it admits.
	Since time.Time
}

// KeyFor is the key of the run c names, for a data converter.
func (r *RunKeys) KeyFor(ctx context.Context, c payloadcrypt.Context) (*payloadcrypt.Key, error) {
	held, err := r.RunKeyFor(ctx, c)
	return held.Key, err
}

// RunKeyFor is the key of the run c names, for its current execution.
func (r *RunKeys) RunKeyFor(ctx context.Context, c payloadcrypt.Context) (RunKeyHeld, error) {
	if c.Kind != payloadcrypt.KindRun {
		return RunKeyHeld{}, fmt.Errorf("payload key: a %s's context names no run", c.Kind)
	}
	// Every execution of a run carries the one key of its tree, so a key
	// read for the run is kept for it, by its id.
	if held, err, kept := r.kept(c.ID); kept {
		return held, err
	}
	// The ask is nobody's own: a caller that leaves does not end the others'.
	asked := r.asks.DoChan(c.ID, func() (any, error) {
		// Kept by an ask that ended since this caller looked.
		if held, err, kept := r.kept(c.ID); kept {
			return held, err
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), runKeyWait)
		defer cancel()
		held, err := r.ask(ctx, c)
		r.keep(c.ID, held, err)
		return held, err
	})
	select {
	case res := <-asked:
		held, _ := res.Val.(RunKeyHeld)
		return held, res.Err
	case <-ctx.Done():
		return RunKeyHeld{}, fmt.Errorf("payload key: run %s: %w", c.ID, ctx.Err())
	}
}

// kept is the answer kept for a run, if one is.
func (r *RunKeys) kept(id string) (RunKeyHeld, error, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if held, ok := r.cache[id]; ok {
		return held, nil, true
	}
	if refused, ok := r.refused[id]; ok {
		if time.Now().Before(refused.until) {
			return RunKeyHeld{}, refused.err, true
		}
		delete(r.refused, id)
	}
	return RunKeyHeld{}, nil, false
}

// keep keeps an answer: a key, or a refusal that does not change by asking
// again at once. What the cluster did not answer is not kept.
func (r *RunKeys) keep(id string, held RunKeyHeld, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case err == nil:
		if len(r.cache) >= runKeysCacheSize {
			r.cache = map[string]RunKeyHeld{}
		}
		r.cache[id] = held
	case errors.Is(err, payloadcrypt.ErrKeyless), errors.Is(err, payloadcrypt.ErrUnreadable), errors.Is(err, payloadcrypt.ErrEngineKeyMissing):
		r.makeRoom()
		r.refused[id] = runKeyRefused{err: err, until: time.Now().Add(runKeyRefusalKept)}
	}
}

// makeRoom keeps the refusals under their bound: what has ended goes, or else
// one, whichever. Locked.
func (r *RunKeys) makeRoom() {
	if len(r.refused) < runKeysCacheSize {
		return
	}
	now := time.Now()
	maps.DeleteFunc(r.refused, func(_ string, refused runKeyRefused) bool { return !now.Before(refused.until) })
	for id := range r.refused {
		if len(r.refused) < runKeysCacheSize {
			return
		}
		delete(r.refused, id)
	}
}

// ask reads the key of the run c names from the cluster.
func (r *RunKeys) ask(ctx context.Context, c payloadcrypt.Context) (RunKeyHeld, error) {
	bound := r.client.Load()
	if bound == nil {
		return RunKeyHeld{}, fmt.Errorf("payload key: run %s: %w", c.ID, errRunKeysUnbound)
	}
	described, err := bound.DescribeWorkflowExecution(ctx, c.ID, "")
	if err != nil {
		return RunKeyHeld{}, fmt.Errorf("payload key: describe run %s: %w", c.ID, err)
	}
	info := described.GetWorkflowExecutionInfo()
	execution := info.GetExecution()
	if execution.GetWorkflowId() != c.ID {
		return RunKeyHeld{}, fmt.Errorf("payload key: run %s was described as another", c.ID)
	}
	st := payloadcrypt.RunKeyOf(info.GetMemo(), r.keys, c.ID, "")
	if st.Err() != nil {
		return RunKeyHeld{}, fmt.Errorf("payload key: run %s: %w", c.ID, st.Err())
	}
	if !st.Sealed() {
		return RunKeyHeld{}, fmt.Errorf("%w: %w: run %s", payloadcrypt.ErrKeyless, ErrRunNotEncrypted, c.ID)
	}
	admission, err := r.checkStart(ctx, bound, st, info.GetMemo(), execution)
	if err != nil {
		return RunKeyHeld{}, fmt.Errorf("payload key: run %s: %w", c.ID, err)
	}
	field, err := payloadcrypt.ParseKeyMemo(info.GetMemo().GetFields()[payloadcrypt.MemoField].GetData())
	if err != nil {
		return RunKeyHeld{}, fmt.Errorf("payload key: run %s: %w", c.ID, err)
	}
	return RunKeyHeld{Key: st.Key(), Field: field, AdmissionSHA256: admission, Since: time.Now()}, nil
}

// checkStart is rule 6's test of the described execution's own start: its
// run id, definition, input and plan (and, continuing another, its carry)
// are each sealed and open for the run's own id, and the start names the
// namespace and Orkflow its memo does. A run that fails it is keyless to
// every reader.
func (r *RunKeys) checkStart(ctx context.Context, c runKeyClient, st payloadcrypt.KeyState, memo *commonpb.Memo, execution *commonpb.WorkflowExecution) (string, error) {
	events := c.GetWorkflowHistory(ctx, execution.GetWorkflowId(), execution.GetRunId(), false,
		enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	if !events.HasNext() {
		return "", fmt.Errorf("%w: the execution has no start", payloadcrypt.ErrKeyless)
	}
	first, err := events.Next()
	if err != nil {
		return "", fmt.Errorf("read the run's start: %w", err)
	}
	started := first.GetWorkflowExecutionStartedEventAttributes()
	if started == nil {
		return "", fmt.Errorf("%w: the first event is not a start", payloadcrypt.ErrKeyless)
	}
	plan, err := startIsTheRuns(st.Scope(), st.Namespace(), memo, started)
	return plan.AdmissionSHA256(), err
}

// startIsTheRuns is rule 6's test of one execution's start, for every reader
// of it: each argument is sealed and opens for the run's own id, and the
// start names the namespace its key is bound to, and the namespace and
// Orkflow of its memo.
func startIsTheRuns(scope *payloadcrypt.Scope, keyNamespace string, memo *commonpb.Memo, started *historypb.WorkflowExecutionStartedEventAttributes) (RunPlan, error) {
	args := started.GetInput().GetPayloads()
	need := 4
	if started.GetContinuedExecutionRunId() != "" {
		need = 5
	}
	if len(args) != need {
		return RunPlan{}, fmt.Errorf("%w: the start has %d arguments, want %d", payloadcrypt.ErrKeyless, len(args), need)
	}
	var runID string
	var wf *orkstackv1.Orkflow
	var input *orkstackv1.Payload
	var plan RunPlan
	var carry *orkstackv1.RunContinuation
	targets := []any{&runID, &wf, &input, &plan, &carry}
	for i := 0; i < need; i++ {
		if _, err := payloadcrypt.OpenRaw(scope, DataConverter(), converter.NewRawValue(args[i]), targets[i]); err != nil {
			return RunPlan{}, fmt.Errorf("%w: start argument %d: %v", payloadcrypt.ErrKeyless, i, err)
		}
	}
	field := func(name string) string {
		var v string
		if p, ok := memo.GetFields()[name]; ok {
			if DataConverter().FromPayload(p, &v) != nil {
				return "\x00unreadable"
			}
		}
		return v
	}
	own := namespaceOrDefault(wf.GetNamespace())
	if wf == nil || own != namespaceOrDefault(keyNamespace) || own != namespaceOrDefault(field(MemoNamespace)) ||
		wf.GetName() != field(MemoOrkflowName) {
		return RunPlan{}, fmt.Errorf("%w: the start names another namespace or Orkflow than its memo", payloadcrypt.ErrKeyless)
	}
	return plan, nil
}
