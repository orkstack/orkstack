package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// sourceStillReads are SourceStillAllowed's reads on this replica: the
// spec store, the record store, the namespace's identity policy read fresh,
// and the access document's cache, a read sent after a time when asked.
type sourceStillReads struct {
	specs interface {
		ReadSpec(ctx context.Context, id, digest string) ([]byte, bool, error)
	}
	records    *artifacts.RecordStore
	namespaces engine.NamespaceReader
	policies   *artifacts.IncarnationStore
	access     *api.PolicyCache
	now        func() time.Time
}

var _ identity.SourceReads = sourceStillReads{}

func (r sourceStillReads) ReadSpec(ctx context.Context, id, digest string) ([]byte, bool, error) {
	return r.specs.ReadSpec(ctx, id, digest)
}

func (r sourceStillReads) ReadSourceAdmission(ctx context.Context, namespace, sourceID, sha256Hex, save string) (artifacts.RecordRead[artifacts.SourceAdmission], error) {
	return r.records.ReadSourceAdmission(ctx, namespace, sourceID, sha256Hex, save)
}

// NamespacePolicy reads the policy afresh every time, so its read is sent
// after any time asked of it. A namespace that holds no policy has the empty
// one, which admits nothing; one that cannot be read, or is not found, is
// unavailable.
func (r sourceStillReads) NamespacePolicy(ctx context.Context, namespace string, _ time.Time) (artifacts.NamespacePolicy, time.Time, error) {
	sent := r.now()
	ns, err := r.namespaces.Get(ctx, namespace)
	if err != nil {
		// A namespace not found is not read as one that admits nothing: a
		// revoke rests on a policy read, never on an absence.
		return artifacts.NamespacePolicy{}, time.Time{}, fmt.Errorf("read namespace %q: %w", namespace, err)
	}
	p, _, err := r.policies.NamespacePolicy(ctx, namespace, createdAt(ns))
	if err != nil {
		return artifacts.NamespacePolicy{}, time.Time{}, fmt.Errorf("read namespace %q's identity policy: %w", namespace, err)
	}
	return p, sent, nil
}

// AccessPolicy answers the replica's copy within its bound, or with after
// set a copy read at or after it, with the instant its own read was sent.
func (r sourceStillReads) AccessPolicy(ctx context.Context, after time.Time) (*authz.Policy, time.Time, error) {
	return r.access.PolicyAt(ctx, after)
}

// sourceAdmitStore is a source's admission at save on this replica: the
// reads SourceStillAllowed makes, and the record store's create-only write.
type sourceAdmitStore struct{ sourceStillReads }

var _ api.SourceAdmitStore = sourceAdmitStore{}

func (r sourceAdmitStore) WriteSourceAdmission(ctx context.Context, a artifacts.SourceAdmission) (artifacts.SourceAdmission, bool, error) {
	return r.records.WriteSourceAdmission(ctx, a)
}

// wireInstanceMint gives the minter what an event source's instance's mint
// reads besides a task's: SourceStillAllowed over this replica's reads, the
// source records, the declared providers and the instance's ceiling. Done
// before the API serves; a minter left without them refuses every instance
// IDENTITY_ENGINE_REFUSED, which boot logs where event sources are on.
func wireInstanceMint(logger *slog.Logger, minter *identity.Minter, cfg config, sourcesOn bool, reads sourceStillReads) {
	if minter == nil || reads.records == nil || reads.access == nil {
		if sourcesOn && cfg.identity.enabled() {
			logger.Error("an event source's instance is issued no identity token on this engine: its mint is not wired",
				"minter", minter != nil, "records", reads.records != nil, "access_document", reads.access != nil)
		}
		return
	}
	if reads.now == nil {
		reads.now = time.Now
	}
	minter.Sources = identity.NewSourceChecker(reads)
	minter.SourceRecords = reads.records
	minter.Providers = cfg.providers.ByName
	minter.InstanceMaxTTL = cfg.identity.instanceMaxTTL
}
