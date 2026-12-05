package artifacts

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// A namespace's identity policy history is followed back from its record:
// each generation names the revision it replaced (Previous) and the
// incarnation it was written for (NamespaceID), as the access document's
// revisions do. A revision a lost swap left is on no chain, and a revision
// of an earlier incarnation of the same name is not in this one's.

// PolicyRevision is one generation of a namespace's identity policy and the
// SHA-256 of its bytes, which names its revision.
type PolicyRevision struct {
	Policy NamespacePolicy
	SHA256 string
}

// policyRevisionKey is where a policy's revision is written.
func policyRevisionKey(namespace string, generation int64, sha string) string {
	return fmt.Sprintf("%s/namespaces/%s/revisions/%012d-%s.json", IncarnationPrefix, namespace, generation, sha)
}

// NamespacePolicyHead reads the policy the record of the namespace
// incarnation created at createdAt holds, with its digest: ok false when
// it holds none. A policy made empty is still a head.
func (s *IncarnationStore) NamespacePolicyHead(ctx context.Context, namespace string, createdAt time.Time) (PolicyRevision, bool, error) {
	ref, err := namespaceRef(namespace)
	if err != nil {
		return PolicyRevision{}, false, err
	}
	rec, _, found, err := s.get(ctx, ref)
	if err != nil || !found || !holdsPolicyOf(ref, rec, createdAt) || len(rec.Policy) == 0 {
		return PolicyRevision{}, false, err
	}
	p, err := decodePolicy(rec.Policy)
	if err != nil {
		return PolicyRevision{}, false, fmt.Errorf("artifacts: %s: %w", s.b.uri(ref.key), err)
	}
	return PolicyRevision{Policy: p, SHA256: hexDigest(rec.Policy)}, true, nil
}

// NamespacePolicyRevision reads generation's revision named by sha, of the
// incarnation whose id is namespaceID: ok false when there is none, its
// name is malformed, or it is another incarnation's. Bytes that are not
// the digest they are named by, or a policy of another generation, are
// ErrPolicyUnreadable, never another revision.
func (s *IncarnationStore) NamespacePolicyRevision(ctx context.Context, namespace string, generation int64, sha, namespaceID string) (PolicyRevision, bool, error) {
	if _, err := namespaceRef(namespace); err != nil {
		return PolicyRevision{}, false, err
	}
	if generation < 1 || !shaPattern.MatchString(sha) {
		return PolicyRevision{}, false, nil
	}
	key := policyRevisionKey(namespace, generation, sha)
	raw, _, err := s.b.get(ctx, key, MaxPolicyBytes+1)
	if errors.Is(err, errBlobNotFound) {
		return PolicyRevision{}, false, nil
	}
	if err != nil {
		return PolicyRevision{}, false, fmt.Errorf("artifacts: read %s: %w", s.b.uri(key), err)
	}
	if hexDigest(raw) != sha {
		return PolicyRevision{}, false, fmt.Errorf("artifacts: %s: its bytes are not the digest it is named by: %w", s.b.uri(key), ErrPolicyUnreadable)
	}
	p, err := decodePolicy(raw)
	if err != nil {
		return PolicyRevision{}, false, fmt.Errorf("artifacts: %s: %w", s.b.uri(key), err)
	}
	if p.Generation != generation {
		return PolicyRevision{}, false, fmt.Errorf("artifacts: %s holds revision %d: %w", s.b.uri(key), p.Generation, ErrPolicyUnreadable)
	}
	if p.NamespaceID != namespaceID {
		return PolicyRevision{}, false, nil
	}
	return PolicyRevision{Policy: p, SHA256: sha}, true, nil
}
