package api

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// reasonEnginesNoPayloadEncryption refuses a sealed run while a process that
// could take its workflow tasks or its event publishes could not read it: it
// lacks payload encryption, or holds no engines' key this engine holds
// (docs/PAYLOAD_ENCRYPTION.md).
const reasonEnginesNoPayloadEncryption = "ENGINES_NO_PAYLOAD_ENCRYPTION"

// reasonPayloadEncryptionOff refuses a run of a namespace that selects a
// payload key on an engine that cannot seal: payload encryption is off, or
// it has no issuer or key store. Never a plaintext run in its place.
const reasonPayloadEncryptionOff = "PAYLOAD_ENCRYPTION_OFF"

// reasonScheduleNotEncrypted refuses saving a schedule in a namespace that
// selects a payload key: a schedule's stored action holds its runs' input,
// and this engine does not yet encrypt a schedule.
const reasonScheduleNotEncrypted = "SCHEDULE_NOT_ENCRYPTED"

// refuseUnsealedSchedule refuses saving a schedule of namespace while its
// runs are encrypted: the schedule would hold their input in plaintext.
func (s *Service) refuseUnsealedSchedule(ctx context.Context, namespace string) error {
	ns, err := s.namespace(ctx, namespace)
	if err != nil {
		return err
	}
	nk, err := s.payloadKeyOfNamespace(ctx, ns)
	if err != nil {
		return err
	}
	if nk == nil {
		return nil
	}
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%s: namespace %q encrypts its runs' payloads, and a schedule's action would hold their input in plaintext; this engine does not yet encrypt a schedule",
		reasonScheduleNotEncrypted, namespace))
}

// schedulesNamed is how many of a namespace's schedules a refusal names.
const schedulesNamed = 10

// refuseKeyOverSchedules refuses selecting a payload key for a namespace
// that holds schedules: their stored actions keep their runs' input in
// plaintext, which selecting a key would not change. They are named, so
// they can be deleted first. A list that cannot be read refuses, never
// allows.
func (s *Service) refuseKeyOverSchedules(ctx context.Context, namespace string) error {
	if s.schedules == nil {
		return nil
	}
	views, err := s.schedules.List(ctx, namespace, nil)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf(
			"namespace %q's schedules could not be listed, so whether any holds its runs' input in plaintext is unknown: %w", namespace, err)))
	}
	if len(views) == 0 {
		return nil
	}
	names := make([]string, 0, min(len(views), schedulesNamed))
	for _, v := range views[:min(len(views), schedulesNamed)] {
		names = append(names, v.Name)
	}
	more := ""
	if len(views) > schedulesNamed {
		more = fmt.Sprintf(" and %d more", len(views)-schedulesNamed)
	}
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%s: namespace %q holds schedules (%s%s) whose actions keep their runs' input in plaintext, which selecting a payload key would not change; delete them first",
		reasonScheduleNotEncrypted, namespace, strings.Join(names, ", "), more))
}

// errSealedStartLocal is a sealed start that failed before anything was
// sent to the cluster.
var errSealedStartLocal = errors.New("a sealed start failed before it was sent")

// payloadKeyFormat is the sealing format a sealed run's plan names.
const payloadKeyFormat = 1

// payloadSealing is how a submission's tree is sealed: the namespace's data
// key the tree's key is derived from, once its root's id is known, and the
// engines' key that wraps it in the memo.
type payloadSealing struct {
	namespace   string
	namespaceID string
	dataKeyID   string
	dataKey     *payloadcrypt.Key
	engineKey   *payloadcrypt.Key
}

// namespacePayloadKey is a namespace's selected payload key and its id.
type namespacePayloadKey struct {
	namespace   string
	namespaceID string
}

// payloadKeyOfNamespace is whether runs of ns are sealed: nil when the
// namespace selects no key. A namespace that selects one on an engine that
// cannot seal is refused, never run in plaintext.
func (s *Service) payloadKeyOfNamespace(ctx context.Context, ns *orkstackv1.Namespace) (*namespacePayloadKey, error) {
	namespace := ns.GetName()
	if s.payloadDataKeys == nil {
		policy, err := s.namespacePolicy(ctx, ns)
		if err != nil {
			return nil, policyReadError(namespace, err)
		}
		if policy.PayloadKey != nil {
			return nil, connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, reasonPayloadEncryptionOff, fmt.Errorf(
				"%s: namespace %q selects a payload key, and this engine cannot encrypt a run: payload encryption is off, or it has no identity issuer or key store",
				reasonPayloadEncryptionOff, namespace)))
		}
		return nil, nil
	}
	policy, namespaceID, err := s.payloadDataKeys.Policy(ctx, namespace)
	if err != nil {
		// A refusal of the namespace's own keeps its code; only what could
		// not be read is unavailable.
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, payloadKeyError(fmt.Errorf("%w: read namespace %q's payload key: %w", ErrPayloadKeyUnavailable, namespace, err))
	}
	if policy == nil {
		return nil, nil
	}
	return &namespacePayloadKey{namespace: namespace, namespaceID: namespaceID}, nil
}

// planPayloadKey seals a tree whose namespace selects a key (nk non-nil):
// it asks every process that could take the tree's workflow tasks or event
// publishes whether it can read a run sealed under one of this engine's
// keys, has the namespace's data key, which is where the provider is asked,
// and pins the keys' ids on the plan of the run and of every child it plans.
// Nil for a tree that is not sealed, whose plans encode exactly as before.
func (s *Service) planPayloadKey(ctx context.Context, nk *namespacePayloadKey, planned *orkstackv1.Orkflow, plan *engine.RunPlan, starter engine.RunStarter) (*payloadSealing, error) {
	if nk == nil {
		return nil, nil
	}
	namespace := nk.namespace
	if s.payloadEngineKeys == nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf(
			"namespace %q selects a payload key, and this engine holds no engines' key to wrap a run's key under", namespace))
	}
	if _, ok := starter.(engine.SealedStarter); !ok {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf(
			"namespace %q selects a payload key, and this engine's starter cannot start a run sealed", namespace))
	}
	engineKey, err := s.payloadEngineKey(ctx, planned)
	if err != nil {
		return nil, err
	}
	dataKeyID, dataKey, dataKeyNamespaceID, err := s.payloadDataKeys.DataKeyOf(ctx, namespace)
	if err != nil {
		return nil, payloadKeyError(err)
	}
	// The data key and the run's key are bound to one namespace id: one that
	// changed between the two reads is the namespace made again, and is
	// refused rather than bound to both.
	if dataKeyNamespaceID != nk.namespaceID {
		return nil, connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf(
			"%s: namespace %q changed while its key was had; submit again", ErrPayloadKeyUnavailable, namespace)))
	}
	setPayloadKey(plan, engine.PayloadKeyPlan{Format: payloadKeyFormat, DataKeyID: dataKeyID, EngineKeyID: engineKey.ID(),
		Indexed: s.payloadEngineKeyIndexed})
	return &payloadSealing{namespace: namespace, namespaceID: nk.namespaceID, dataKeyID: dataKeyID, dataKey: dataKey, engineKey: engineKey}, nil
}

// payloadEngineKey is the engines' key a sealed run is wrapped under: the
// first of this engine's that every process that could take the run's
// workflow tasks or event publishes holds, each of them advertising payload
// encryption. It fails closed, as every fleet check does.
func (s *Service) payloadEngineKey(ctx context.Context, planned *orkstackv1.Orkflow) (*payloadcrypt.Key, error) {
	what := fmt.Sprintf("orkflow %s@%s runs in a namespace whose payloads are encrypted", planned.GetName(), planned.GetVersion())
	if err := s.requireCapability(ctx, capabilityNeed{
		capability: engine.CapabilityPayloadEncryption, wf: planned, what: what,
		ability: "read an encrypted run (" + reasonEnginesNoPayloadEncryption + ")", scope: engine.ScopeWorkflowAndEvents,
	}); err != nil {
		return nil, err
	}
	ids := s.payloadEngineKeys.IDs()
	for _, id := range ids {
		lacking, err := s.capabilities.MissingCapability(ctx, engine.PayloadKeyCapability(id), engine.ScopeWorkflowAndEvents)
		if err != nil {
			return nil, connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf(
				"%s; the cluster's list of engine processes could not be read, so whether every engine process holds an engines' key this engine holds is unknown; try again", what)))
		}
		if len(lacking) == 0 {
			key, ok := s.payloadEngineKeys.Get(id)
			if !ok {
				return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("the engines' key %s this engine lists is not one it holds", id))
			}
			return key, nil
		}
	}
	s.logger.Warn("submit refused: no engines' payload key is held by every engine process", "engine_key_ids", ids,
		"orkflow", planned.GetName(), "version", planned.GetVersion())
	return nil, connect.NewError(connect.CodeFailedPrecondition, refused(refusalWait, waitRollout, fmt.Errorf(
		"%s: %s; no engines' payload key this engine holds is held by every engine process, so the run could not be read by all of them; give them a key file in common first",
		reasonEnginesNoPayloadEncryption, what)))
}

// payloadKeyError is a submit's refusal for a namespace key it could not
// have: unavailable while the provider or the store could not be asked, a
// failed precondition when the provider said no.
func payloadKeyError(err error) error {
	if errors.Is(err, ErrPayloadKeyRefused) {
		// Every run of the namespace would be refused alike until its key
		// or its provider changes.
		return connect.NewError(connect.CodeFailedPrecondition, refused(refusalPause, "PAYLOAD_KEY_REFUSED", err))
	}
	return connect.NewError(connect.CodeUnavailable, outage(err))
}

// setPayloadKey pins pk on plan and on the plan of every child it starts,
// at every depth: a tree is sealed under one key.
func setPayloadKey(plan *engine.RunPlan, pk engine.PayloadKeyPlan) {
	plan.PayloadKey = &pk
	for _, child := range plan.Children {
		if child != nil {
			setPayloadKey(&child.Plan, pk)
		}
	}
}

// start starts runID of a sealed tree: its tree's key derived from
// the namespace's data key for runID, wrapped under the engines' key for
// its memo, and its start sealed under it. Never a plaintext start.
func (p *payloadSealing) start(ctx context.Context, starter engine.RunStarter, runID string, wf *orkstackv1.Orkflow, input *orkstackv1.Payload, plan engine.RunPlan) (string, error) {
	sealed, ok := starter.(engine.SealedStarter)
	if !ok {
		return "", fmt.Errorf("start run %s: this engine's starter cannot start a run sealed: %w", runID, errSealedStartLocal)
	}
	tree, memo, err := payloadcrypt.NewRunTree(ctx, payloadcrypt.NewStaticDataKeys(p.dataKeyID, p.dataKey), p.engineKey, p.namespace, p.namespaceID, runID)
	if err != nil {
		return "", fmt.Errorf("start run %s: derive its key: %w: %w", runID, err, errSealedStartLocal)
	}
	return sealed.StartSealedRunExecution(ctx, runID, wf, input, plan, engine.SealedStart{
		Scope: payloadcrypt.NewScope(tree, payloadcrypt.RunContext(runID)), Memo: memo})
}
