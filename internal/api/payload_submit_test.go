package api

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/provider"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// sealingStarter records every start, plaintext or sealed. It stands in for
// the cluster.
type sealingStarter struct {
	engine.RunStarter
	mu     sync.Mutex
	plain  []engine.RunPlan
	sealed []sealedCall
}

type sealedCall struct {
	runID string
	plan  engine.RunPlan
	start engine.SealedStart
}

func (s *sealingStarter) StartRun(_ context.Context, _ string, _ *orkstackv1.Orkflow, _ *orkstackv1.Payload, plan engine.RunPlan) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.plain = append(s.plain, plan)
	return nil
}

func (s *sealingStarter) StartSealedRunExecution(_ context.Context, runID string, _ *orkstackv1.Orkflow, _ *orkstackv1.Payload, plan engine.RunPlan, sealed engine.SealedStart) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sealed = append(s.sealed, sealedCall{runID: runID, plan: plan, start: sealed})
	return "exec-1", nil
}

// fleetCaps answers the fleet check per capability: lacking[c] lacks c.
type fleetCaps struct {
	lacking map[string][]string
	err     error
}

func (f *fleetCaps) MissingCapability(_ context.Context, capability string, scope engine.CapabilityScope) ([]string, error) {
	if scope != engine.ScopeWorkflowAndEvents && strings.HasPrefix(capability, "payload-") {
		return []string{"asked of the workflow channel only"}, nil
	}
	return f.lacking[capability], f.err
}

const sealedDoc = `apiVersion: orkstack/v1
kind: Orkflow
name: sealed
tasks:
  - id: a
    uses: busybox:latest
`

type sealedSubmitWorld struct {
	*dataKeysWorld
	svc        *Service
	starter    *sealingStarter
	caps       *fleetCaps
	keys       *payloadcrypt.EngineKeys
	records    *artifacts.RecordStore
	recordsDir string
	first      *payloadcrypt.Key
	second     *payloadcrypt.Key
}

func newSealedSubmitWorld(t *testing.T) *sealedSubmitWorld {
	t.Helper()
	w := &sealedSubmitWorld{dataKeysWorld: newDataKeysWorld(t), starter: &sealingStarter{}, caps: &fleetCaps{}}
	var err error
	w.first, err = payloadcrypt.NewKey(bytes.Repeat([]byte{3}, payloadcrypt.KeySize))
	must.OK(t, err)
	w.second, err = payloadcrypt.NewKey(bytes.Repeat([]byte{4}, payloadcrypt.KeySize))
	must.OK(t, err)
	w.keys, err = payloadcrypt.NewEngineKeys(w.first, w.second)
	must.OK(t, err)
	ctx := context.Background()
	w.recordsDir = t.TempDir()
	w.records, err = artifacts.NewRecordStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: w.recordsDir})
	must.OK(t, err)
	incarnations, err := artifacts.NewIncarnationStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	must.OK(t, err)
	w.svc = NewService(Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
		Starter: w.starter, Capabilities: w.caps, PayloadDataKeys: w.keys0(), PayloadEngineKeys: w.keys, PayloadEngineKeyIndexed: true,
		Issuer: signingIssuer(t), IdentityAdmissions: w.records, Incarnations: incarnations, NamespacePolicies: incarnations,
		EngineBuild: "build-test"})
	// A sealed tree is admitted, which only an engine that enforces
	// authentication does.
	w.svc.access = &AccessControl{Mode: authn.ModeEnforce}
	_, err = w.svc.ApplyOrkflow(context.Background(), connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: sealedDoc}))
	must.OK(t, err)
	return w
}

func (w *sealedSubmitWorld) keys0() *PayloadDataKeys { return w.dataKeysWorld.keys }

func (w *sealedSubmitWorld) submit() error {
	_, err := w.svc.SubmitRun(context.Background(), connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "sealed"}))
	return err
}

// A run of a namespace that selects a key is started sealed: its tree's key
// derived for its own id from the namespace's data key and wrapped under the
// first engines' key every engine process holds, its plan naming both.
func TestSubmitRun_ARunOfAnEncryptingNamespaceIsStartedSealed(t *testing.T) {
	w := newSealedSubmitWorld(t)
	must.OK(t, w.submit())
	if len(w.starter.plain) != 0 || len(w.starter.sealed) != 1 {
		t.Fatalf("starts: %d plaintext, %d sealed; want one sealed", len(w.starter.plain), len(w.starter.sealed))
	}
	call := w.starter.sealed[0]
	pk := call.plan.PayloadKey
	if pk == nil || pk.Format != payloadKeyFormat || pk.DataKeyID != w.store.written[0].ID || pk.EngineKeyID != w.first.ID() || !pk.Indexed {
		t.Fatalf("plan's payload key = %+v; want data key %s under engines' key %s", pk, w.store.written[0].ID, w.first.ID())
	}
	if call.start.Memo.DataKeyID != pk.DataKeyID || call.start.Memo.EngineKeyID != pk.EngineKeyID || call.start.Memo.RootRunID != call.runID {
		t.Fatalf("memo = %+v; want the plan's keys and the run's own id", call.start.Memo)
	}
	if call.start.Scope.Context() != payloadcrypt.RunContext(call.runID) {
		t.Fatalf("sealed for %v, want the run %s", call.start.Scope.Context(), call.runID)
	}
	if _, err := call.start.Memo.Open(w.keys, ""); err != nil {
		t.Fatalf("the memo does not open under the engines' keys: %v", err)
	}
	// A sealed tree is an admitted tree: its record is written under its
	// run's id, and its plan names it on its payload key, never as an
	// identity, so the engine does not record its results.
	if call.plan.Identity != nil {
		t.Fatal("a sealed tree that holds no identity was given an identity plan")
	}
	if pk.AdmissionSHA256 == "" || pk.AdmissionSHA256 == placeholderAdmission() {
		t.Fatalf("plan's admission = %q; want the written record's digest", pk.AdmissionSHA256)
	}
	read, err := w.records.ReadAdmission(context.Background(), "default", call.runID, pk.AdmissionSHA256)
	if err != nil || read.Answer != artifacts.RecordFound || read.Value.RunID != call.runID {
		t.Fatalf("admission record = %+v, %v; want the run's own", read, err)
	}
	if admissionObjects(t, w.recordsDir) == 0 {
		t.Fatal("the admission counter finds no record where one was written")
	}

	// A key the fleet does not all hold is passed over for one it does.
	w2 := newSealedSubmitWorld(t)
	w2.caps.lacking = map[string][]string{engine.PayloadKeyCapability(w2.first.ID()): {"1@old"}}
	must.OK(t, w2.submit())
	if got := w2.starter.sealed[0].plan.PayloadKey.EngineKeyID; got != w2.second.ID() {
		t.Fatalf("wrapped under %s, want the key every engine holds, %s", got, w2.second.ID())
	}
}

// A namespace that selects no key starts its runs as before.
func TestSubmitRun_ANamespaceWithNoKeyStartsInPlaintext(t *testing.T) {
	w := newSealedSubmitWorld(t)
	w.none = true
	must.OK(t, w.submit())
	if len(w.starter.sealed) != 0 || len(w.starter.plain) != 1 || w.starter.plain[0].PayloadKey != nil {
		t.Fatalf("starts: %d sealed, %d plaintext; want one plaintext run with no payload key", len(w.starter.sealed), len(w.starter.plain))
	}
}

// A sealed run that cannot be admitted sealed is refused, and nothing is
// started: never a plaintext start in its place.
func TestSubmitRun_ASealedRunThatCannotBeSealedIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name     string
		set      func(w *sealedSubmitWorld)
		code     connect.Code
		words    string
		madeKeys bool
	}{
		{name: "an engine process lacks payload encryption", code: connect.CodeFailedPrecondition, words: "ENGINES_NO_PAYLOAD_ENCRYPTION",
			set: func(w *sealedSubmitWorld) {
				w.caps.lacking = map[string][]string{engine.CapabilityPayloadEncryption: {"1@old"}}
			}},
		{name: "no engines' key is held by every process", code: connect.CodeFailedPrecondition, words: "ENGINES_NO_PAYLOAD_ENCRYPTION",
			set: func(w *sealedSubmitWorld) {
				w.caps.lacking = map[string][]string{engine.PayloadKeyCapability(w.first.ID()): {"1@a"}, engine.PayloadKeyCapability(w.second.ID()): {"2@b"}}
			}},
		{name: "the engine processes cannot be listed", code: connect.CodeUnavailable, words: "could not be read",
			set: func(w *sealedSubmitWorld) { w.caps.err = context.DeadlineExceeded }},
		{name: "the provider does not answer", code: connect.CodeUnavailable, words: "PAYLOAD_KEY_UNAVAILABLE", madeKeys: true,
			set: func(w *sealedSubmitWorld) {
				w.stub.answer = func(int) error {
					return &provider.Error{Class: provider.Unavailable, Op: "data-key", Code: "Throttling"}
				}
			}},
		{name: "the namespace was made again while its key was had", code: connect.CodeUnavailable, words: "changed while its key was had", madeKeys: true,
			set: func(w *sealedSubmitWorld) {
				reads := 0
				w.keys0().Policy = func(context.Context, string) (*artifacts.PayloadKey, string, error) {
					reads++
					p := w.policy
					return &p, fmt.Sprintf("ns_%d", reads), nil
				}
			}},
		{name: "the provider says no", code: connect.CodeFailedPrecondition, words: "PAYLOAD_KEY_REFUSED", madeKeys: true,
			set: func(w *sealedSubmitWorld) {
				w.stub.answer = func(int) error { return &provider.Error{Class: provider.Refused, Op: "data-key", Code: "AccessDenied"} }
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newSealedSubmitWorld(t)
			tc.set(w)
			err := w.submit()
			if connect.CodeOf(err) != tc.code || !strings.Contains(err.Error(), tc.words) {
				t.Fatalf("submit = %v; want %v naming %s", err, tc.code, tc.words)
			}
			if len(w.starter.sealed)+len(w.starter.plain) != 0 {
				t.Fatal("a refused submit started a run")
			}
			if !tc.madeKeys && w.stub.count() != 0 {
				t.Fatal("the provider was asked for a run the engines could not read")
			}
			if n := admissionObjects(t, w.recordsDir); n != 0 {
				t.Fatalf("a refused submit left %d admission records", n)
			}
		})
	}
}

// admissionObjects counts the admission records under dir.
func admissionObjects(t *testing.T, dir string) int {
	t.Helper()
	n := 0
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.Contains(path, "admission") {
			n++
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// A namespace that selects a key on an engine that cannot encrypt a run is
// refused, never started in plaintext.
func TestSubmitRun_AnEncryptingNamespaceOnAnEngineThatCannotSealIsRefused(t *testing.T) {
	ctx := context.Background()
	incarnations, err := artifacts.NewIncarnationStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	must.OK(t, err)
	_, err = incarnations.SetNamespacePolicy(ctx, artifacts.DefaultNamespace, time.Unix(0, 0).UTC(),
		artifacts.NamespacePolicy{PayloadKey: &artifacts.PayloadKey{Provider: "kms", Principal: "role", Key: "alias/k"}}, 0, artifacts.PolicyWriter{Principal: "admin"})
	must.OK(t, err)
	starter := &sealingStarter{}
	svc := NewService(Config{Orkflows: engine.NewMemoryOrkflowStore(), Runs: engine.NewRunStore(), Bus: engine.NewEventBus(),
		Starter: starter, Incarnations: incarnations, NamespacePolicies: incarnations})
	_, err = svc.ApplyOrkflow(ctx, connect.NewRequest(&orkstackv1.ApplyOrkflowRequest{Yaml: sealedDoc}))
	must.OK(t, err)
	_, err = svc.SubmitRun(ctx, connect.NewRequest(&orkstackv1.SubmitRunRequest{OrkflowName: "sealed"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), reasonPayloadEncryptionOff) {
		t.Fatalf("submit = %v; want %s", err, reasonPayloadEncryptionOff)
	}
	if len(starter.plain)+len(starter.sealed) != 0 {
		t.Fatal("a run was started")
	}
}

// A sealed start that failed before it reached the cluster is a refused
// start, never one whose outcome is unknown.
func TestClassifyStart_ALocalSealedStartFailureIsRefused(t *testing.T) {
	for _, err := range []error{
		fmt.Errorf("start run ork-1: derive its key: boom: %w", errSealedStartLocal),
		fmt.Errorf("start run ork-1: %w", engine.ErrSealedStartMismatch),
	} {
		if got := classifyStart(err); got != startRefused {
			t.Errorf("classifyStart(%v) = %v, want refused", err, got)
		}
	}
}

// A schedule is not saved in a namespace whose runs are encrypted: its
// action would hold their input in plaintext. One that selects no key saves
// as before.
func TestSchedules_AnEncryptingNamespaceSavesNone(t *testing.T) {
	w := newSealedSubmitWorld(t)
	// A controller that is never asked: the refusal comes before it.
	w.svc.schedules = untouchedSchedules{}
	spec := &orkstackv1.ScheduleSpec{Cron: []string{"0 * * * *"}}
	_, err := w.svc.CreateSchedule(context.Background(), connect.NewRequest(&orkstackv1.CreateScheduleRequest{
		Name: "nightly", OrkflowName: "sealed", Spec: spec}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), reasonScheduleNotEncrypted) {
		t.Fatalf("CreateSchedule = %v; want %s", err, reasonScheduleNotEncrypted)
	}
	_, err = w.svc.UpdateSchedule(context.Background(), connect.NewRequest(&orkstackv1.UpdateScheduleRequest{
		Name: "nightly", Spec: spec}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), reasonScheduleNotEncrypted) {
		t.Fatalf("UpdateSchedule = %v; want %s", err, reasonScheduleNotEncrypted)
	}
	w.none = true
	if err := w.svc.refuseUnsealedSchedule(context.Background(), "default"); err != nil {
		t.Fatalf("a namespace that selects no key is refused: %v", err)
	}
}

// untouchedSchedules is a schedule controller a test expects never to be
// asked: every call panics.
type untouchedSchedules struct{ ScheduleController }
