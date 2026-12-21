package engine

import (
	"context"
	"errors"
	"fmt"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/orkstack/orkstack/pkg/artifacts"
)

// ClaimHeadReleaseActivity is the local activity a new-protocol claim
// workflow runs at its TTL to remove its own active head slot. It is local
// to the claim workflow's engine worker, which holds the engine credential
// and is the only process allowed to reach the claim head; it is the only
// slot remover. A workflow that ends abnormally (terminated, reset, failed at
// its internal deadline) never runs it and leaves the slot for the next
// claim's inspection to poison or retire.
const ClaimHeadReleaseActivity = "ClaimHeadRelease"

// ClaimHeadActivities holds the claim head store for a worker's claim
// activities. The Orker never runs it and its credential cannot reach the
// head; an engine worker registers it through RegisterClaimActivities beside
// the claim workflow.
type ClaimHeadActivities struct {
	Heads *artifacts.ClaimHeadStore
}

// claimHeadCAS is the slice of artifacts.ClaimHeadStore the release uses,
// narrowed so package tests can exercise store failures and CAS conflicts
// without a real store.
type claimHeadCAS interface {
	GetHead(ctx context.Context, key string) (*artifacts.ClaimHead, string, error)
	PutHead(ctx context.Context, key string, h *artifacts.ClaimHead, cond artifacts.PutConditions) (string, error)
}

var _ claimHeadCAS = (*artifacts.ClaimHeadStore)(nil)

// ClaimHeadRelease removes the claim execution's own active slot from its
// claim head. It derives the claim execution's **current** RunID from its
// ActivityInfo at runtime (never from start input), so a reset execution's
// new RunID cannot remove the original slot. It is idempotent: an absent
// head, absent/changed/poisoned/retired slot or retired head is a no-op. A
// corrupt head is a non-retryable error and is never overwritten; other store
// errors are returned for the activity RetryPolicy to retry.
func (a *ClaimHeadActivities) ClaimHeadRelease(ctx context.Context, rel HeadRelease) error {
	if a == nil || a.Heads == nil {
		return temporal.NewNonRetryableApplicationError(
			"claim head release: no claim head store is configured",
			"CLAIM_HEAD_RELEASE_INVALID", nil)
	}
	if !activity.IsActivity(ctx) {
		return temporal.NewNonRetryableApplicationError(
			"claim head release: called outside an activity",
			"CLAIM_HEAD_RELEASE_INVALID", nil)
	}
	info := activity.GetInfo(ctx)
	currentRunID := info.WorkflowExecution.RunID
	if currentRunID == "" {
		return temporal.NewNonRetryableApplicationError(
			"claim head release: activity carries no workflow execution run id",
			"CLAIM_HEAD_RELEASE_INVALID", nil)
	}
	return releaseClaimHead(ctx, a.Heads, rel, currentRunID)
}

// Release is the claim head release activity under its short name; it is the
// same function as ClaimHeadRelease.
func (a *ClaimHeadActivities) Release(ctx context.Context, rel HeadRelease) error {
	return a.ClaimHeadRelease(ctx, rel)
}

// releaseClaimHead performs the CAS removal of rel's own slot. currentRunID
// is the claim workflow execution the activity is running under; the slot
// must carry both rel.Token and that exact claim_execution.
func releaseClaimHead(ctx context.Context, store claimHeadCAS, rel HeadRelease, currentRunID string) error {
	key, err := artifacts.ClaimHeadKeyFromDigest(rel.RawDigest)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(
			"claim head release: invalid head digest", "CLAIM_HEAD_RELEASE_INVALID", err)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		head, etag, err := store.GetHead(ctx, key)
		if err != nil {
			switch {
			case errors.Is(err, artifacts.ErrNotFound):
				return nil
			case errors.Is(err, artifacts.ErrClaimHeadUnreadable):
				return temporal.NewNonRetryableApplicationError(
					"claim head is unreadable; refusing to overwrite it", "IDEMPOTENCY_HEAD_UNREADABLE", err)
			case errors.Is(err, artifacts.ErrClaimHeadInvalid):
				return temporal.NewNonRetryableApplicationError(
					"claim head release: head key is invalid", "CLAIM_HEAD_RELEASE_INVALID", err)
			default:
				return fmt.Errorf("claim head release %s: %w", key, err)
			}
		}
		if head == nil || head.State == artifacts.ClaimHeadStateRetired {
			return nil
		}
		slot := head.Slot(rel.Slot)
		if slot == nil {
			return nil
		}
		if slot.SlotState != artifacts.ClaimSlotStateActive {
			return nil
		}
		// Only the execution that holds the token and whose current RunID is
		// the slot's claim_execution may remove it. A changed slot (a newer
		// claim), a reset execution's new RunID or a stale token is a no-op.
		if slot.Token != rel.Token || slot.ClaimExecution != currentRunID {
			return nil
		}
		next := artifacts.NormalizeClaimHead(head)
		slots := make([]artifacts.ClaimSlot, 0, len(next.Slots))
		for _, s := range next.Slots {
			if s.Slot != rel.Slot {
				slots = append(slots, s)
			}
		}
		next.Slots = slots
		_, err = store.PutHead(ctx, key, next, artifacts.PutConditions{IfMatch: etag})
		if err != nil {
			if errors.Is(err, artifacts.ErrPreconditionFailed) {
				// The head moved between read and swap; re-read and
				// re-evaluate against whatever slot now exists.
				continue
			}
			if errors.Is(err, artifacts.ErrClaimHeadInvalid) {
				return temporal.NewNonRetryableApplicationError(
					"claim head release: computed head is invalid", "CLAIM_HEAD_RELEASE_INVALID", err)
			}
			return fmt.Errorf("claim head release %s: %w", key, err)
		}
		return nil
	}
}

// RegisterClaimActivities registers the claim head release local activity on
// w, the engine worker of ClaimHeadWorkflow (which is LocalActivityWorkerOnly
// and registers it beside RunWorkflow and its local activities). heads is the
// deployment's claim head store over the engine's bucket credential.
func RegisterClaimActivities(w ActivityRegistrar, heads *artifacts.ClaimHeadStore) {
	a := &ClaimHeadActivities{Heads: heads}
	w.RegisterActivityWithOptions(a.ClaimHeadRelease, activity.RegisterOptions{Name: ClaimHeadReleaseActivity})
}
