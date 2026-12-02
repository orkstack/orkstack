package api

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/accessdoc"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// storedAccess reads the stored access document and its etag; an absent
// one is empty, and an engine that keeps none answers failed_precondition.
func (h accessHandler) storedAccess(ctx context.Context) (*orkstackv1.AccessDocument, string, error) {
	a := h.svc.access
	if a.Policies == nil {
		return nil, "", connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine keeps no access document"))
	}
	readCtx, cancel := context.WithTimeout(ctx, a.Policies.readTime)
	defer cancel()
	head, err := a.Policies.store.Get(readCtx)
	switch {
	case errors.Is(err, artifacts.ErrNotFound):
		return &orkstackv1.AccessDocument{SchemaVersion: authz.AccessSchemaVersion}, artifacts.AccessAbsentETag, nil
	case err != nil:
		return nil, "", connect.NewError(connect.CodeUnavailable, err)
	}
	return head.Document, head.ETag, nil
}

// PlanAccess plans the writes that make the stored access document declare
// what an authored one (kind: Access) declares (docs/ACCESS.md). A document
// that does not read, or one whose result the engine would refuse, answers
// ERROR issues and no step a client may send; a stale pin is a warning,
// outside the digest.
func (h accessHandler) PlanAccess(ctx context.Context, req *connect.Request[orkstackv1.PlanAccessRequest]) (*connect.Response[orkstackv1.PlanAccessResponse], error) {
	authored, err := accessdoc.Parse([]byte(req.Msg.GetYaml()))
	if err != nil {
		issue := &orkstackv1.ValidationIssue{Message: err.Error(), Severity: orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_ERROR}
		var at *dsl.AuthoredDataError
		if errors.As(err, &at) {
			issue.Field = at.Path
		}
		return connect.NewResponse(&orkstackv1.PlanAccessResponse{Issues: []*orkstackv1.ValidationIssue{issue}}), nil
	}
	stored, etag, err := h.storedAccess(ctx)
	if err != nil {
		return nil, err
	}
	opts := accessdoc.Options{Prune: req.Msg.GetPrune(), Repin: req.Msg.GetRepin(), Stale: map[string]bool{}}
	var warnings []string
	unread := 0
	var firstUnread error
	for _, b := range stored.GetBindings() {
		answered, err := h.svc.answerAccessBinding(ctx, b)
		switch {
		case err != nil:
			if unread == 0 {
				firstUnread = err
			}
			unread++
		case answered.GetPin() == orkstackv1.BindingPin_BINDING_PIN_STALE:
			opts.Stale[b.GetName()] = true
		}
	}
	if unread > 0 {
		h.svc.logger.Warn("an access plan was made without telling which pins are stale: the ids could not be read",
			"bindings", unread, "error", firstUnread)
		warnings = append(warnings, "whether a binding's pin is stale could not be read for some bindings; a stale pin among them is not named here")
	}
	plan, err := accessdoc.PlanAccess(stored, authored, opts)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	warnings = append(warnings, callersOwnAccess(authn.FromContext(ctx), stored, plan.Steps)...)
	out := &orkstackv1.PlanAccessResponse{Steps: plan.Steps, Etag: etag}
	found, err := authz.Validate(plan.Target, h.validateOptions(ctx))
	if errors.Is(err, authz.ErrFactUnreadable) {
		// Not the document's fault: nothing is planned until it can be read.
		return nil, validateError(err)
	}
	if err != nil {
		out.Issues = append(out.Issues, &orkstackv1.ValidationIssue{Message: err.Error(), Severity: orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_ERROR})
		out.Warnings = append(warnings, plan.Warnings...)
		// The steps still say what the document would change, and none
		// carries a write: a plan with an error is never sent, by orkctl or
		// by any other client.
		for _, s := range out.Steps {
			s.Request = nil
		}
		return connect.NewResponse(out), nil
	}
	out.Warnings = append(append(warnings, plan.Warnings...), found...)
	out.PlanDigest = accessdoc.Digest(plan.Steps)
	return connect.NewResponse(out), nil
}

// ExportAccess renders the stored access document as the kind: Access
// document an apply makes no change from.
func (h accessHandler) ExportAccess(ctx context.Context, _ *connect.Request[orkstackv1.ExportAccessRequest]) (*connect.Response[orkstackv1.ExportAccessResponse], error) {
	stored, _, err := h.storedAccess(ctx)
	if err != nil {
		return nil, err
	}
	yaml, err := accessdoc.Export(stored)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&orkstackv1.ExportAccessResponse{Yaml: yaml}), nil
}

// callersOwnAccess warns of the plan's steps that take the caller's own
// access away: a deleted binding whose subjects match the caller, one
// changed so that it no longer grants them what it did, the
// caller's own service account deleted, the caller disabled. The writes
// before such a step land, and those after it may be refused, so the plan
// says it first. Configuration's grants are not in the stored document and
// stay whatever the plan does.
func callersOwnAccess(p *authn.Principal, stored *orkstackv1.AccessDocument, steps []*orkstackv1.AccessStep) []string {
	if p == nil {
		return nil
	}
	sub := subjectOf(p)
	grants := func(b *orkstackv1.Binding) bool {
		for _, raw := range b.GetSubjects() {
			// A stored subject that does not parse matches nobody, as the
			// engine decides it; Validate names it.
			if sel, err := authz.ParseSubject(raw); err == nil && sel.Matches(sub) {
				return true
			}
		}
		return false
	}
	bindings := map[string]*orkstackv1.Binding{}
	for _, b := range stored.GetBindings() {
		bindings[b.GetName()] = b
	}
	var out []string
	for _, s := range steps {
		switch {
		case s.GetDeleteBinding() != nil:
			if b := bindings[s.GetName()]; grants(b) {
				out = append(out, fmt.Sprintf("binding %q, which this plan deletes, grants you (%s) role %q at %s: "+
					"the changes after it may be refused once it is gone", b.GetName(), p.ID, b.GetRole(), b.GetScope()))
			}
		case s.GetUpdateBinding() != nil:
			was, now := bindings[s.GetName()], s.GetUpdateBinding().GetBinding()
			if grants(was) && (!grants(now) || now.GetRole() != was.GetRole() || now.GetScope() != was.GetScope()) {
				out = append(out, fmt.Sprintf("binding %q, which this plan changes, grants you (%s) role %q at %s, and will not after: "+
					"the changes after it may be refused", was.GetName(), p.ID, was.GetRole(), was.GetScope()))
			}
		case s.GetDeleteServiceAccount() != nil && p.ID == "serviceaccount:"+s.GetName():
			out = append(out, fmt.Sprintf("service account %q, which this plan deletes, is the one you (%s) call as", s.GetName(), p.ID))
		case s.GetSetPrincipalDisabled().GetDisabled() && s.GetSetPrincipalDisabled().GetPrincipalId() == p.ID:
			out = append(out, fmt.Sprintf("this plan disables you (%s), which the engine refuses: another admin disables you", p.ID))
		}
	}
	return out
}
