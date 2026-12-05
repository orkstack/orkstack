package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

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

// reasonScheduleNotEncrypted refuses selecting a payload key for a
// namespace that holds schedules saved in plaintext: their stored actions
// keep their runs' input, which selecting a key would not seal.
const reasonScheduleNotEncrypted = "SCHEDULE_NOT_ENCRYPTED"

// scheduleSealFor is how a schedule of namespace is saved: nil for a
// namespace that selects no payload key, else a key of the schedule's own,
// derived from the namespace's data key for the id the cluster holds it
// under and wrapped under an engines' key every engine process holds.
func (s *Service) scheduleSealFor(ctx context.Context, namespace, name string, wf *orkstackv1.Orkflow) (*engine.ScheduleSeal, error) {
	ns, err := s.namespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	nk, err := s.payloadKeyOfNamespace(ctx, ns)
	if err != nil || nk == nil {
		return nil, err
	}
	if s.payloadEngineKeys == nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf(
			"namespace %q selects a payload key, and this engine holds no engines' key to wrap a schedule's key under", namespace))
	}
	engineKey, err := s.payloadEngineKey(ctx, wf,
		fmt.Sprintf("schedule %q of namespace %q is saved encrypted, as its runs will be", name, namespace))
	if err != nil {
		return nil, err
	}
	dataKeyID, dataKey, dataKeyNamespaceID, err := s.payloadDataKeys.DataKeyOf(ctx, namespace)
	if err != nil {
		return nil, payloadKeyError(err)
	}
	if dataKeyNamespaceID != nk.namespaceID {
		return nil, connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf(
			"%s: namespace %q changed while its key was had; save again", ErrPayloadKeyUnavailable, namespace)))
	}
	key, memo, err := payloadcrypt.NewSchedule(ctx, payloadcrypt.NewStaticDataKeys(dataKeyID, dataKey), engineKey, namespace,
		nk.namespaceID, engine.TemporalScheduleID(namespace, name))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("derive schedule %s/%s's key: %w", namespace, name, err))
	}
	return &engine.ScheduleSeal{Key: key, Memo: memo}, nil
}

// refuseUnsealedScheduleUpdate refuses an update of a schedule saved in
// plaintext once its namespace selects a payload key: the update would
// write its runs' input into the cluster in plaintext again. Selecting a key
// is refused while such a schedule exists, so only a create that raced the
// selection leaves one. A schedule whose state cannot be read refuses.
func (s *Service) refuseUnsealedScheduleUpdate(ctx context.Context, namespace, name string) error {
	ns, err := s.namespace(ctx, namespace)
	if err != nil {
		return err
	}
	nk, err := s.payloadKeyOfNamespace(ctx, ns)
	if err != nil || nk == nil {
		return err
	}
	view, err := s.schedules.Describe(ctx, namespace, name)
	if err != nil {
		return scheduleConnectError(ctx, err, namespace, name)
	}
	if view.Sealed {
		return nil
	}
	if view.Unavailable != "" {
		return connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf(
			"schedule %q of namespace %q could not be read, so whether it is encrypted is unknown: %s", name, namespace, view.Unavailable)))
	}
	return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%s: schedule %q of namespace %q is saved in plaintext and the namespace selects a payload key; delete it and create it again, encrypted",
		reasonScheduleNotEncrypted, name, namespace))
}

// refusePlaintextScheduleCreated undoes a schedule just created in
// plaintext when its namespace selected a payload key meanwhile: the
// selection listed no such schedule, and this create read no key. The
// schedule and its binding are removed and the save is refused. A key that
// cannot be read now removes it too, since a plaintext schedule may not be
// left standing on a guess, and the save is refused as unavailable.
func (s *Service) refusePlaintextScheduleCreated(ctx context.Context, namespace, name, id string) error {
	ns, err := s.namespace(ctx, namespace)
	if err == nil {
		var nk *namespacePayloadKey
		nk, err = s.payloadKeyOfNamespace(ctx, ns)
		if err == nil && nk == nil {
			return nil
		}
	}
	refusal := connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
		"%s: namespace %q selected a payload key while schedule %q was saved in plaintext; it was removed, so create it again",
		reasonScheduleNotEncrypted, namespace, name))
	if err != nil {
		refusal = connect.NewError(connect.CodeUnavailable, outage(fmt.Errorf(
			"schedule %q was saved in plaintext and namespace %q's payload key could not be read to check it; it was removed, so create it again: %w",
			name, namespace, err)))
	}
	keep := context.WithoutCancel(ctx)
	if err := s.schedules.Delete(keep, namespace, name); err != nil {
		return connect.NewError(connect.CodeInternal, fmt.Errorf(
			"%s: namespace %q selected a payload key while schedule %q was saved in plaintext, and it could not be removed; delete it: %w",
			reasonScheduleNotEncrypted, namespace, name, err))
	}
	if s.scheduleBindings != nil {
		if err := s.scheduleBindings.Delete(keep, namespace, id); err != nil {
			s.logger.ErrorContext(ctx, "a removed schedule's binding could not be removed; it binds nothing until a schedule of that id exists",
				"namespace", namespace, "schedule", name, "id", id, "error", err)
		}
	}
	return refusal
}

// schedulesNamed is how many of a namespace's schedules a refusal names.
const schedulesNamed = 10

// refuseKeyOverSchedules refuses selecting a payload key for a namespace
// that holds schedules saved in plaintext: their stored actions keep their
// runs' input, which selecting a key would not seal. They are named, so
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
	// A sealed schedule holds nothing in plaintext; only the others refuse.
	views = slices.DeleteFunc(views, func(v engine.ScheduleView) bool { return v.Sealed })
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
	engineKey, err := s.payloadEngineKey(ctx, planned,
		fmt.Sprintf("orkflow %s@%s runs in a namespace whose payloads are encrypted", planned.GetName(), planned.GetVersion()))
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
// encryption. It fails closed, as every fleet check does; what says what was
// asked, for its refusal. planned, when set, is the run's Orkflow, for the
// log.
func (s *Service) payloadEngineKey(ctx context.Context, planned *orkstackv1.Orkflow, what string) (*payloadcrypt.Key, error) {
	if s.payloadEngineKeys == nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf(
			"%s; this engine holds no engines' key to wrap a run's key under", what))
	}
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

// refuseKeyBeforeEngines refuses a namespace's selection of a payload key
// while a submit of it would be refused for want of engines that can read
// it, or that share an engines' key with this one: the same question,
// asked first, and refused the same way (payload-encryption.md §5, N2). It
// is a read and then an act, best-effort by a bounded overshoot; the check
// at each admission stands behind it.
func (s *Service) refuseKeyBeforeEngines(ctx context.Context, namespace string) error {
	_, err := s.payloadEngineKey(ctx, nil, fmt.Sprintf(
		"namespace %q cannot select a payload key yet: every run it starts would be encrypted; wait until the release before this one has finished its runs", namespace))
	return err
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

// sealedStart is runID's start, sealed under its tree's key, as a fire is
// handed it (ScheduledRunPreparation.sealed_start): each of its four start
// arguments a payload sealed for the run, in its binary encoding; the memo
// field that carries its key, wrapped; and, where the cluster indexes it,
// the engines' key id the wrap was made with.
func (p *payloadSealing) sealedStart(ctx context.Context, runID string, wf *orkstackv1.Orkflow, input *orkstackv1.Payload, plan engine.RunPlan, indexed bool) (*orkstackv1.SealedRunStart, error) {
	tree, memo, err := payloadcrypt.NewRunTree(ctx, payloadcrypt.NewStaticDataKeys(p.dataKeyID, p.dataKey), p.engineKey, p.namespace, p.namespaceID, runID)
	if err != nil {
		return nil, fmt.Errorf("derive run %s's key: %w", runID, err)
	}
	scope := payloadcrypt.NewScope(tree, payloadcrypt.RunContext(runID))
	dc := payloadcrypt.NewConverter(engine.DataConverter(), nil)
	out := &orkstackv1.SealedRunStart{}
	for _, arg := range []any{runID, wf, input, plan} {
		sealed, err := dc.ToPayload(payloadcrypt.Seal(scope, arg))
		if err != nil {
			return nil, fmt.Errorf("seal run %s's start: %w", runID, err)
		}
		raw, err := proto.Marshal(sealed)
		if err != nil {
			return nil, fmt.Errorf("encode run %s's start: %w", runID, err)
		}
		out.Arguments = append(out.Arguments, raw)
	}
	field, err := engine.DataConverter().ToPayload(memo)
	if err != nil {
		return nil, fmt.Errorf("encode run %s's key field: %w", runID, err)
	}
	if out.KeyMemo, err = proto.Marshal(field); err != nil {
		return nil, fmt.Errorf("encode run %s's key field: %w", runID, err)
	}
	if indexed {
		out.EngineKeyId = memo.EngineKeyID
	}
	return out, nil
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
