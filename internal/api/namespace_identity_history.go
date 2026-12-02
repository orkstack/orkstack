package api

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// A namespace's identity policy history (docs/TASK_IDENTITY.md): followed
// back from the policy its record holds by each generation's link to the
// one it replaced, within the namespace's current incarnation, as the
// access document's history is (ListAccessRevisions). Every revision it
// answers is reached from the head: a page token names where to read on,
// and is followed to from the head again, so no token reaches a revision a
// lost swap left or another incarnation's.

// errHistoryGap is a revision on the chain that is not there: a bucket's
// lifecycle rule removed it, or it was written before revisions named the
// one they replaced.
var errHistoryGap = errors.New("a revision on the history's chain is missing")

// policyHistory walks one namespace's history back from its head.
type policyHistory struct {
	s    *Service
	ns   string
	head artifacts.PolicyRevision
}

// before is the revision r replaced: ok false at the history's start, and
// errHistoryGap when the one it names is not there.
func (h policyHistory) before(ctx context.Context, r artifacts.PolicyRevision) (artifacts.PolicyRevision, bool, error) {
	gen, sha := r.Policy.Generation-1, r.Policy.Previous
	if gen < 1 || sha == "" {
		return artifacts.PolicyRevision{}, false, nil
	}
	got, ok, err := h.s.namespacePolicies.NamespacePolicyRevision(ctx, h.ns, gen, sha, h.head.Policy.NamespaceID)
	if err != nil {
		return artifacts.PolicyRevision{}, false, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"revision %d of namespace %q's identity policy history cannot be read: %w", gen, h.ns, err))
	}
	if !ok {
		h.s.logger.Info("a namespace's identity policy history ends early: a revision on its chain is missing",
			"namespace", h.ns, "revision", gen, "sha256", sha)
		return artifacts.PolicyRevision{}, false, fmt.Errorf("revision %d: %w", gen, errHistoryGap)
	}
	return got, true, nil
}

// at is generation want of the history, walked to from the head, at most
// maxRevisionWalk steps: ok false when it is not in the history.
func (h policyHistory) at(ctx context.Context, want int64) (artifacts.PolicyRevision, bool, error) {
	if want < 1 || want > h.head.Policy.Generation {
		return artifacts.PolicyRevision{}, false, nil
	}
	if h.head.Policy.Generation-want > maxRevisionWalk {
		return artifacts.PolicyRevision{}, false, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"revision %d is more than %d revisions behind the policy; list the history to read it", want, maxRevisionWalk))
	}
	got := h.head
	for got.Policy.Generation > want {
		next, ok, err := h.before(ctx, got)
		if err != nil || !ok {
			return artifacts.PolicyRevision{}, false, err
		}
		got = next
	}
	return got, got.Policy.Generation == want, nil
}

// ListNamespaceIdentityRevisions lists the history newest first. A
// revision missing from the chain ends the list there.
func (s *Service) ListNamespaceIdentityRevisions(
	ctx context.Context,
	req *connect.Request[orkstackv1.ListNamespaceIdentityRevisionsRequest],
) (*connect.Response[orkstackv1.ListNamespaceIdentityRevisionsResponse], error) {
	size := int(req.Msg.GetPageSize())
	switch {
	case size == 0:
		size = defaultRevisionPage
	case size < 0 || size > maxRevisionPage:
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("page_size %d is outside 1..%d", size, maxRevisionPage))
	}
	var tokenGen int64
	var tokenSHA string
	if token := req.Msg.GetPageToken(); token != "" {
		parts := revisionToken.FindStringSubmatch(token)
		if parts == nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid page_token"))
		}
		tokenGen, _ = strconv.ParseInt(parts[1], 10, 64)
		tokenSHA = parts[2]
	}
	ns, err := s.namespace(ctx, req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	out := &orkstackv1.ListNamespaceIdentityRevisionsResponse{}
	h, ok, err := s.policyHistory(ctx, ns)
	if err != nil || !ok {
		return connect.NewResponse(out), err
	}
	from := h.head
	if tokenSHA != "" {
		got, ok, err := h.at(ctx, tokenGen)
		if errors.Is(err, errHistoryGap) {
			return connect.NewResponse(out), nil
		}
		if err != nil {
			return nil, err
		}
		if !ok || got.SHA256 != tokenSHA {
			// A token of an earlier namespace of this name, or of a history
			// since rewritten, reads nothing of this one.
			return connect.NewResponse(out), nil
		}
		from = got
	}
	for r, ok := from, true; ok; {
		if len(out.Revisions) == size {
			out.NextPageToken = strconv.FormatInt(r.Policy.Generation, 10) + ":" + r.SHA256
			break
		}
		out.Revisions = append(out.Revisions, policyRevisionProto(r, false))
		next, more, err := h.before(ctx, r)
		if errors.Is(err, errHistoryGap) {
			break
		}
		if err != nil {
			return nil, err
		}
		r, ok = next, more
	}
	return connect.NewResponse(out), nil
}

// GetNamespaceIdentityRevision reads one generation of the history, found
// by following it back from the head.
func (s *Service) GetNamespaceIdentityRevision(
	ctx context.Context,
	req *connect.Request[orkstackv1.GetNamespaceIdentityRevisionRequest],
) (*connect.Response[orkstackv1.GetNamespaceIdentityRevisionResponse], error) {
	want := req.Msg.GetRevision()
	if want < 1 {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("revision %d is not a revision; the first is 1", want))
	}
	ns, err := s.namespace(ctx, req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	missing := connect.NewError(connect.CodeNotFound, fmt.Errorf("revision %d is not in namespace %q's identity policy history", want, ns.GetName()))
	h, ok, err := s.policyHistory(ctx, ns)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, missing
	}
	got, ok, err := h.at(ctx, want)
	if errors.Is(err, errHistoryGap) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf(
			"namespace %q's identity policy history ends before revision %d: %w", ns.GetName(), want, err))
	}
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, missing
	}
	return connect.NewResponse(&orkstackv1.GetNamespaceIdentityRevisionResponse{Revision: policyRevisionProto(got, true)}), nil
}

// policyHistory is ns's history, from the policy its record holds now: none
// when no store is wired or none is stored for its incarnation.
func (s *Service) policyHistory(ctx context.Context, ns *orkstackv1.Namespace) (policyHistory, bool, error) {
	if s.namespacePolicies == nil {
		return policyHistory{}, false, nil
	}
	head, ok, err := s.namespacePolicies.NamespacePolicyHead(ctx, ns.GetName(), ns.GetCreatedAt().AsTime())
	if err != nil {
		return policyHistory{}, false, policyReadError(ns.GetName(), err)
	}
	return policyHistory{s: s, ns: ns.GetName(), head: head}, ok, nil
}

// policyRevisionProto is r on the wire, with the policy it held when
// withPolicy. The policy carries no etag, which only the head has, and no
// deployment bound, which is today's and not the revision's.
func policyRevisionProto(r artifacts.PolicyRevision, withPolicy bool) *orkstackv1.NamespaceIdentityRevision {
	out := &orkstackv1.NamespaceIdentityRevision{
		Revision:          r.Policy.Generation,
		Sha256:            r.SHA256,
		WrittenBy:         r.Policy.ChangedBy,
		WrittenByVerified: r.Policy.ChangedByVerified,
	}
	if !r.Policy.ChangedAt.IsZero() {
		out.WrittenAt = timestamppb.New(r.Policy.ChangedAt)
	}
	if withPolicy {
		ns := &orkstackv1.Namespace{}
		fillPolicy(ns, r.Policy, 0)
		ns.Identity.Etag = ""
		ns.Identity.NamespaceId = r.Policy.NamespaceID
		out.Identity = ns.Identity
	}
	return out
}
