package identity

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestKeyRelease: a run's key is released to an Orker that holds a started
// attempt of the open run, for a run whose memo and start give it a key,
// whose start names its admission, and whose start check holds, with the
// pools its admission gives the tasks the Orker holds; every other request
// is refused with its reason, and nothing is ever written.
func TestKeyRelease(t *testing.T) {
	ctx := context.Background()
	adm, sha := admitted(t, "ork-1", artifacts.Starter{Kind: artifacts.StarterEngine}, nil)
	adm.Tasks["push"] = artifacts.AdmittedTask{Pool: "gpu", SpecSHA256: adm.Tasks["build"].SpecSHA256}
	_, sha, err := artifacts.EncodeAdmission(adm)
	if err != nil {
		t.Fatal(err)
	}
	key, err := payloadcrypt.NewKey(bytes.Repeat([]byte{5}, payloadcrypt.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	held := ExecutionFacts{WorkflowID: "ork-1", Open: true, ExecutionID: "e2", FirstExecutionID: "e1", Pending: []PendingAttempt{
		{ActivityID: "ork/build", Started: true, Attempt: 1, LastWorker: "o-1", StartedAt: started},
		{ActivityID: "ork/push/3", Started: true, Attempt: 2, LastWorker: "o-1", StartedAt: started},
		{ActivityID: "ork/other", Started: true, Attempt: 1, LastWorker: "o-2", StartedAt: started},
	}}
	ask := KeyAsk{Namespace: "ns", RunID: "ork-1", OrkerID: "o-1"}
	for _, c := range []struct {
		name   string
		world  func(w *startWorld, f *ExecutionFacts, rk *RunKey, rkErr *error, a *KeyAsk)
		reason string // "" releases
	}{
		{name: "an Orker that holds attempts of the run"},
		{name: "an Orker that holds none", reason: ReasonAttemptNotHeld,
			world: func(_ *startWorld, _ *ExecutionFacts, _ *RunKey, _ *error, a *KeyAsk) { a.OrkerID = "o-9" }},
		{name: "an attempt not yet started", reason: ReasonAttemptNotHeld,
			world: func(_ *startWorld, f *ExecutionFacts, _ *RunKey, _ *error, _ *KeyAsk) {
				f.Pending = []PendingAttempt{{ActivityID: "ork/build", Attempt: 1, LastWorker: "o-1"}}
			}},
		{name: "a closed run", reason: ReasonAttemptNotHeld,
			world: func(_ *startWorld, f *ExecutionFacts, _ *RunKey, _ *error, _ *KeyAsk) { f.Open = false }},
		{name: "a run that is not encrypted", reason: ReasonPayloadKeyNotAdmitted,
			world: func(_ *startWorld, _ *ExecutionFacts, _ *RunKey, e *error, _ *KeyAsk) {
				*e = fmt.Errorf("%w: run ork-1 is not encrypted", payloadcrypt.ErrKeyless)
			}},
		{name: "an engine without the run's key file", reason: ReasonPayloadKeyUnavailable,
			world: func(_ *startWorld, _ *ExecutionFacts, _ *RunKey, e *error, _ *KeyAsk) {
				*e = payloadcrypt.ErrEngineKeyMissing
			}},
		{name: "a key of another namespace", reason: ReasonPayloadKeyNotAdmitted,
			world: func(_ *startWorld, _ *ExecutionFacts, rk *RunKey, _ *error, _ *KeyAsk) { rk.Namespace = "other" }},
		{name: "a start that names no admission", reason: ReasonPayloadKeyNotAdmitted,
			world: func(_ *startWorld, _ *ExecutionFacts, rk *RunKey, _ *error, _ *KeyAsk) { rk.AdmissionSHA256 = "" }},
		{name: "an admission not on record", reason: ReasonPayloadKeyNotAdmitted,
			world: func(_ *startWorld, _ *ExecutionFacts, rk *RunKey, _ *error, _ *KeyAsk) { rk.AdmissionSHA256 = otherSHA }},
		{name: "a start record of another first execution", reason: ReasonPayloadKeyNotAdmitted,
			world: func(w *startWorld, _ *ExecutionFacts, _ *RunKey, _ *error, _ *KeyAsk) {
				w.chains["ork-1"] = found(artifacts.Chain{FirstExecutionID: "e0", AdmissionSHA256: sha})
			}},
		{name: "a start record that is missing is not written", reason: ReasonPayloadKeyUnavailable,
			world: func(w *startWorld, _ *ExecutionFacts, _ *RunKey, _ *error, _ *KeyAsk) {
				delete(w.chains, "ork-1")
				w.firstStart["ork-1/e1"] = sha
			}},
		{name: "a task the admission does not name", reason: ReasonPayloadKeyNotAdmitted,
			world: func(_ *startWorld, f *ExecutionFacts, _ *RunKey, _ *error, _ *KeyAsk) {
				f.Pending = append(f.Pending, PendingAttempt{ActivityID: "ork/smuggled", Started: true, Attempt: 1, LastWorker: "o-1", StartedAt: started})
			}},
		{name: "no namespace asks for the run's own",
			world: func(_ *startWorld, _ *ExecutionFacts, _ *RunKey, _ *error, a *KeyAsk) { a.Namespace = "" }},
		{name: "a describe that fails", reason: ReasonPayloadKeyUnavailable,
			world: func(w *startWorld, _ *ExecutionFacts, _ *RunKey, _ *error, _ *KeyAsk) {
				w.describeErr = errors.New("frontend away")
			}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := &startWorld{
				chains:     map[string]artifacts.RecordRead[artifacts.Chain]{"ork-1": found(artifacts.Chain{FirstExecutionID: "e1", AdmissionSHA256: sha})},
				admissions: map[string]artifacts.RecordRead[artifacts.Admission]{"ork-1/" + sha: found(adm)},
				firstStart: map[string]string{},
			}
			f := held
			f.Pending = slices.Clone(held.Pending)
			rk := RunKey{Key: key, Namespace: "ns", AdmissionSHA256: sha}
			var rkErr error
			a := ask
			if c.world != nil {
				c.world(w, &f, &rk, &rkErr, &a)
			}
			release := &KeyRelease{
				Describe: func(ctx context.Context, runID string) (ExecutionFacts, error) {
					if w.describeErr != nil {
						return ExecutionFacts{}, w.describeErr
					}
					return f, nil
				},
				Starts: w,
				RunKey: func(context.Context, string) (RunKey, error) { return rk, rkErr },
			}
			got, err := release.Release(ctx, a)
			if len(w.completed) != 0 {
				t.Fatalf("a request for a key wrote a start record: %+v", w.completed)
			}
			if c.reason == "" {
				if err != nil || got.Key != key || !slices.Equal(got.Pools, []string{"main", "gpu"}) {
					t.Fatalf("Release = %+v, %v; want the key and pools main, gpu", got, err)
				}
				return
			}
			var m *MintError
			if !errors.As(err, &m) || m.Reason != c.reason || got.Key != nil {
				t.Fatalf("Release = %+v, %v; want %s and no key", got, err, c.reason)
			}
			if m.Unavailable != (c.reason == ReasonPayloadKeyUnavailable) {
				t.Fatalf("unavailable = %v for %s", m.Unavailable, c.reason)
			}
		})
	}
}
