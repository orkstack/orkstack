package identity

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The refusals of a run key's release (docs/PAYLOAD_ENCRYPTION.md, "How an
// Orker gets a run's key"). ATTEMPT_NOT_HELD is the mint's.
const (
	// ReasonPayloadKeyUnavailable: a fact the release needs could not be
	// read, or this engine holds no file the run's memo names; ask again.
	ReasonPayloadKeyUnavailable = "PAYLOAD_KEY_UNAVAILABLE"
	// ReasonPayloadKeyNotAdmitted: the run is not encrypted, does not open,
	// or is not the run its admission was written for.
	ReasonPayloadKeyNotAdmitted = "PAYLOAD_KEY_NOT_ADMITTED"
)

// RunKey is a run's key as an engine reads it from the run's memo and its
// start (engine.RunKeys): the key, the namespace its memo binds it to, and
// the admission digest its start's plan names.
type RunKey struct {
	Key             *payloadcrypt.Key
	Namespace       string
	AdmissionSHA256 string
}

// KeyRelease is the checks of a run key's release, the mint's made for a
// request that names only a namespace and a run: the caller holds an attempt
// of the run, the run has a key, the run is the one its admission was
// written for, and the pools its admission gives the tasks the caller holds.
// It asks no provider and writes nothing: a start record that is missing is
// unavailable, never completed from a request for a key.
type KeyRelease struct {
	Describe func(ctx context.Context, runID string) (ExecutionFacts, error)
	Starts   StartReader
	RunKey   func(ctx context.Context, runID string) (RunKey, error)
}

// KeyAsk is a release's request and its caller's Orker. An empty Namespace
// is the run's own, as its key's memo binds it: an Orker reads only a run
// id from a sealed payload.
type KeyAsk struct {
	Namespace, RunID, OrkerID string
}

// ReleasedKey is a run's key and the pools of the tasks the caller holds an
// attempt of, as the run's admission gives them: the caller must hold
// payload.key.use at one of them.
type ReleasedKey struct {
	Key   *payloadcrypt.Key
	Pools []string
	// Namespace is the run's, as its key binds it: what a denial is
	// recorded under.
	Namespace string
}

// Release runs steps 2 to 4 of a key's release; the handler holds step 1,
// the caller, and step 5, the permission at a pool. A step that could not
// ask is PAYLOAD_KEY_UNAVAILABLE; one that was asked and said no is
// ATTEMPT_NOT_HELD or PAYLOAD_KEY_NOT_ADMITTED. None of them is audited:
// they come before the caller's permission is known, so, as the mint's
// step 2, they tell the caller the reason only and write nothing.
func (k *KeyRelease) Release(ctx context.Context, ask KeyAsk) (ReleasedKey, error) {
	// Step 2: the caller's Orker holds a started attempt of the open run.
	facts, err := k.Describe(ctx, ask.RunID)
	if err != nil {
		return ReleasedKey{}, keyUnavailable("describe run %s: %v", ask.RunID, err)
	}
	if facts.WorkflowID == "" || facts.ExecutionID == "" {
		return ReleasedKey{}, keyUnavailable("the cluster reported no execution of run %s", ask.RunID)
	}
	tasks := heldTasks(facts, ask)
	if len(tasks) == 0 {
		return ReleasedKey{}, refuse(ReasonAttemptNotHeld, false, "Orker %q holds no started attempt of run %s", ask.OrkerID, ask.RunID)
	}
	// Step 3: the run has a key, from its memo and its own start.
	rk, err := k.RunKey(ctx, ask.RunID)
	switch {
	case errors.Is(err, payloadcrypt.ErrKeyless) || errors.Is(err, payloadcrypt.ErrUnreadable):
		return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "run %s has no key: %v", ask.RunID, err)
	case err != nil:
		return ReleasedKey{}, keyUnavailable("run %s's key: %v", ask.RunID, err)
	case rk.Key == nil:
		return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "run %s is not encrypted", ask.RunID)
	case ask.Namespace != "" && artifacts.ResolveNamespace(rk.Namespace) != artifacts.ResolveNamespace(ask.Namespace):
		return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "run %s's key is bound to another namespace than %q", ask.RunID, ask.Namespace)
	case rk.AdmissionSHA256 == "":
		return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "run %s's start names no admission", ask.RunID)
	}
	// Step 4: the admission its start names, under the run's own prefix,
	// and the start check, which writes nothing here.
	namespace := artifacts.ResolveNamespace(rk.Namespace)
	read, err := k.Starts.ReadAdmission(ctx, namespace, ask.RunID, rk.AdmissionSHA256)
	if err != nil {
		return ReleasedKey{}, keyUnavailable("read run %s's admission: %v", ask.RunID, err)
	}
	switch read.Answer {
	case artifacts.RecordFound:
	case artifacts.RecordNone, artifacts.RecordInvalid:
		return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "run %s's start names an admission that is not on record", ask.RunID)
	default:
		return ReleasedKey{}, keyUnavailable("run %s's admission could not be read", ask.RunID)
	}
	adm := read.Value
	if adm.RunID != ask.RunID || artifacts.ResolveNamespace(adm.Namespace) != namespace {
		return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "run %s's admission is of another run", ask.RunID)
	}
	switch start := CheckStart(ctx, readOnlyStarts{k.Starts}, adm, rk.AdmissionSHA256, facts); start.Verdict {
	case StartAdmitted:
	case StartNotAdmitted:
		return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "%s", start.Reason)
	default:
		return ReleasedKey{}, keyUnavailable("%s", start.Reason)
	}
	// The pools the admission gives the tasks the caller holds.
	var pools []string
	for _, id := range tasks {
		t, ok := adm.Tasks[id]
		if !ok {
			return ReleasedKey{}, refuse(ReasonPayloadKeyNotAdmitted, false, "run %s's admission names no task %q", ask.RunID, id)
		}
		if !slices.Contains(pools, t.Pool) {
			pools = append(pools, t.Pool)
		}
	}
	return ReleasedKey{Key: rk.Key, Pools: pools, Namespace: namespace}, nil
}

// heldTasks is every task of the run a started attempt of which the
// caller's Orker holds, each once.
func heldTasks(f ExecutionFacts, ask KeyAsk) []string {
	if f.WorkflowID != ask.RunID || !f.Open || ask.OrkerID == "" {
		return nil
	}
	var tasks []string
	for _, p := range f.Pending {
		if !p.Started || p.LastWorker != ask.OrkerID || p.StartedAt.IsZero() {
			continue
		}
		rest, ok := strings.CutPrefix(p.ActivityID, "ork/")
		if !ok {
			continue
		}
		task, _, _ := strings.Cut(rest, "/")
		if taskIDPattern.MatchString(task) && len(task) <= maxTaskID && !slices.Contains(tasks, task) {
			tasks = append(tasks, task)
		}
	}
	return tasks
}

func keyUnavailable(format string, args ...any) *MintError {
	return &MintError{Reason: ReasonPayloadKeyUnavailable, Unavailable: true, Message: fmt.Sprintf(format, args...), cause: firstError(args)}
}

// readOnlyStarts is a StartReader that completes no chain record: a request
// for a key reads a run's start record and never writes it.
type readOnlyStarts struct{ StartReader }

var errNoChainWrite = errors.New("a request for a run's key writes no start record")

func (readOnlyStarts) CompleteChain(context.Context, string, string, artifacts.Chain) error {
	return &artifacts.RecordStoreUnanswered{Class: artifacts.UnansweredUnavailable, Err: errNoChainWrite}
}
