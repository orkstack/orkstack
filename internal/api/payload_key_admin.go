package api

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The administration of a namespace's payload keys (docs/PAYLOAD_ENCRYPTION.md):
// list, rotate, rewrap. Each needs payload.keys.manage on the namespace
// (access_rows.go), and every one that changes anything is audited.

// noScheduleKeysYet is why the schedules' side of every answer is empty: no
// schedule holds a data key until schedules are sealed.
const noScheduleKeysYet = "no schedule holds a key yet"

// payloadKeyAdmin is this engine's data keys, or FAILED_PRECONDITION where
// payload encryption is off or has no store to keep keys in.
func (s *Service) payloadKeyAdmin() (*PayloadDataKeys, error) {
	if s.payloadDataKeys == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(
			"payload encryption is not available on this engine: it needs payload_encryption.enabled, an identity issuer and a store for the keys (docs/PAYLOAD_ENCRYPTION.md)"))
	}
	return s.payloadDataKeys, nil
}

// payloadKeyAdminError is an error of the data keys as a connect error: a
// code it already carries (the namespace not found) is kept with its words, a
// key the namespace may not use is a failed precondition with ours, and a
// provider or store that could not be asked is UNAVAILABLE and anything else
// INTERNAL, each with words that name no bucket, endpoint or address. The
// full error is the engine's log's.
func (s *Service) payloadKeyAdminError(op string, err error) error {
	if s.logger != nil {
		s.logger.Warn("a payload key administration call failed", "call", op, "error", err)
	}
	switch code := connect.CodeOf(err); {
	case code != connect.CodeUnknown:
		return connect.NewError(code, err)
	case errors.Is(err, artifacts.ErrTooManyPayloadKeys):
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"the namespace holds more stored data keys than a list reads (%d): rewrap them and prune the old ones", artifacts.MaxListedPayloadKeys()))
	case errors.Is(err, artifacts.ErrInvalidRecordKey):
		// The listing found an object that is no data key; its text names it.
		return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("the namespace's stored keys hold an object that is not a data key: %s", shortReason(err)))
	case errors.Is(err, ErrPayloadKeyRefused):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, ErrPayloadKeyUnavailable):
		return connect.NewError(connect.CodeUnavailable, errors.New("the payload key store or provider could not be asked; the engine's log has why"))
	default:
		return connect.NewError(connect.CodeInternal, errors.New("the payload key call failed; the engine's log has why"))
	}
}

// readPolicy is the policy a read asks: one that makes no namespace id.
func (d *PayloadDataKeys) readPolicy() func(context.Context, string) (*artifacts.PayloadKey, string, error) {
	if d.PolicyRead != nil {
		return d.PolicyRead
	}
	return d.Policy
}

// rotateRefusedAtKeys is how many stored data keys a namespace may hold before
// it is no longer rotated: each rotation adds one, and the list is capped
// (artifacts.MaxListedPayloadKeys) with room to spare.
const rotateRefusedAtKeys = 9000

// ListPayloadKeys lists a namespace's stored data keys and counts the runs
// sealed under each key of the engines. It never answers a key's bytes.
func (s *Service) ListPayloadKeys(ctx context.Context, req *connect.Request[orkstackv1.ListPayloadKeysRequest]) (*connect.Response[orkstackv1.ListPayloadKeysResponse], error) {
	d, err := s.payloadKeyAdmin()
	if err != nil {
		return nil, err
	}
	namespace, err := namespaceOf(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	// A read: it makes no namespace id.
	target, _, err := d.readPolicy()(ctx, namespace)
	if err != nil {
		return nil, s.payloadKeyAdminError("ListPayloadKeys", errors.Join(ErrPayloadKeyUnavailable, err))
	}
	records, err := d.Store.ListPayloadKeys(ctx, namespace)
	if err != nil {
		return nil, s.payloadKeyAdminError("ListPayloadKeys", errors.Join(ErrPayloadKeyUnavailable, err))
	}
	stamp, found, err := d.Store.ReadPayloadKeyRotateAfter(ctx, namespace)
	if err != nil {
		return nil, s.payloadKeyAdminError("ListPayloadKeys", errors.Join(ErrPayloadKeyUnavailable, err))
	}
	sort.SliceStable(records, func(i, j int) bool {
		if !records[i].CreatedAt.Equal(records[j].CreatedAt) {
			return records[i].CreatedAt.Before(records[j].CreatedAt)
		}
		return records[i].ID < records[j].ID
	})
	out := &orkstackv1.ListPayloadKeysResponse{}
	for _, r := range records {
		info := &orkstackv1.PayloadKeyInfo{Id: r.ID, CreatedAt: timestamppb.New(r.CreatedAt), Provider: r.Provider, Principal: r.Principal,
			Key: r.Key, By: r.By,
			Current: target != nil && *target == artifacts.PayloadKey{Provider: r.Provider, Principal: r.Principal, Key: r.Key}}
		if !r.RewrappedAt.IsZero() {
			info.RewrappedAt = timestamppb.New(r.RewrappedAt)
		}
		out.Keys = append(out.Keys, info)
	}
	if found {
		out.RotateAfter = timestamppb.New(stamp)
	}
	for _, id := range s.payloadEngineKeys.IDs() {
		out.EngineKeys = append(out.EngineKeys, s.engineKeyCount(ctx, id))
	}
	return connect.NewResponse(out), nil
}

// engineKeyCount counts the runs under one key of the engines from the
// cluster's index. A count that cannot be had says why and is never a zero;
// no schedule holds a key yet.
func (s *Service) engineKeyCount(ctx context.Context, id string) *orkstackv1.PayloadEngineKeyCount {
	c := &orkstackv1.PayloadEngineKeyCount{EngineKeyId: id, SchedulesUnavailableReason: noScheduleKeysYet}
	if s.payloadKeyRuns == nil {
		c.RunsUnavailableReason = "this engine cannot count runs"
		return c
	}
	n, ok, err := s.payloadKeyRuns(ctx, id)
	switch {
	case err != nil:
		c.RunsUnavailableReason = "the cluster could not be asked: " + shortReason(err)
	case !ok:
		c.RunsUnavailableReason = "the cluster does not index runs by their payload key"
	default:
		c.Runs = n
	}
	return c
}

// shortReason is err as one bounded line.
func shortReason(err error) string {
	msg := strings.Join(strings.Fields(err.Error()), " ")
	if len(msg) > 200 {
		msg = msg[:200]
	}
	return msg
}

// RotatePayloadKey stamps the namespace so that every engine drops its data
// key for it, within payloadKeyStampTTL, and the next run makes a new one.
func (s *Service) RotatePayloadKey(ctx context.Context, req *connect.Request[orkstackv1.RotatePayloadKeyRequest]) (*connect.Response[orkstackv1.RotatePayloadKeyResponse], error) {
	d, err := s.payloadKeyAdmin()
	if err != nil {
		return nil, err
	}
	namespace, err := namespaceOf(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	// The namespace must exist, and a namespace near the cap is not rotated.
	if _, _, err := d.readPolicy()(ctx, namespace); err != nil {
		return nil, s.payloadKeyAdminError("RotatePayloadKey", errors.Join(ErrPayloadKeyUnavailable, err))
	}
	n, err := d.Store.CountPayloadKeys(ctx, namespace)
	if err != nil {
		return nil, s.payloadKeyAdminError("RotatePayloadKey", errors.Join(ErrPayloadKeyUnavailable, err))
	}
	if n >= rotateRefusedAtKeys {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"namespace %q already holds %d stored data keys, and a list holds at most %d: rewrap its keys and prune the old ones before rotating again",
			namespace, n, artifacts.MaxListedPayloadKeys()))
	}
	at, err := d.RotateNow(ctx, namespace)
	if err != nil {
		return nil, s.payloadKeyAdminError("RotatePayloadKey", err)
	}
	return connect.NewResponse(&orkstackv1.RotatePayloadKeyResponse{RotateAfter: timestamppb.New(at)}), nil
}

// RewrapPayloadKeys wraps the namespace's stored data keys under the key it
// selects now (PayloadDataKeys.Rewrap).
func (s *Service) RewrapPayloadKeys(ctx context.Context, req *connect.Request[orkstackv1.RewrapPayloadKeysRequest]) (*connect.Response[orkstackv1.RewrapPayloadKeysResponse], error) {
	d, err := s.payloadKeyAdmin()
	if err != nil {
		return nil, err
	}
	namespace, err := namespaceOf(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	res, err := d.Rewrap(ctx, namespace)
	if err != nil {
		// What moved before it stopped is answered, and audited: a half-done
		// rewrap is safe to repeat.
		noteAuditAlways(ctx, fmt.Sprintf("rewrapped=%d current=%d remaining=%d stopped", res.Rewrapped, res.Current, len(res.Remaining)))
		cerr := s.payloadKeyAdminError("RewrapPayloadKeys", err)
		return nil, connect.NewError(connect.CodeOf(cerr), fmt.Errorf(
			"%d rewrapped, %d already current and %d remaining before it stopped; repeat the rewrap: %s",
			res.Rewrapped, res.Current, len(res.Remaining), errors.Unwrap(cerr)))
	}
	return connect.NewResponse(rewrapPayloadKeysResponse(res)), nil
}

// rewrapRemainingListed is the most remaining keys an answer lists; its
// remaining_total counts them all.
const rewrapRemainingListed = 1000

// rewrapPayloadKeysResponse is a rewrap's answer: its counts, the first
// rewrapRemainingListed keys it left, and how many it left in all.
func rewrapPayloadKeysResponse(res RewrapResult) *orkstackv1.RewrapPayloadKeysResponse {
	out := &orkstackv1.RewrapPayloadKeysResponse{Rewrapped: res.Rewrapped, Current: res.Current, RemainingTotal: int64(len(res.Remaining))}
	for _, r := range res.Remaining[:min(len(res.Remaining), rewrapRemainingListed)] {
		out.Remaining = append(out.Remaining, &orkstackv1.PayloadKeyRemaining{Id: r.ID, Reason: r.Reason, Detail: r.Detail})
	}
	return out
}

// RewrapScheduleKeys is refused: no schedule holds a key yet.
func (s *Service) RewrapScheduleKeys(_ context.Context, req *connect.Request[orkstackv1.RewrapScheduleKeysRequest]) (*connect.Response[orkstackv1.RewrapScheduleKeysResponse], error) {
	if _, err := s.payloadKeyAdmin(); err != nil {
		return nil, err
	}
	if _, err := namespaceOf(req.Msg.GetNamespace()); err != nil {
		return nil, err
	}
	return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(noScheduleKeysYet+": a schedule's input is not sealed, so it holds no data key to wrap again"))
}
