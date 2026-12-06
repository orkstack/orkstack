package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/identity"
)

// sourceStillAsker is SourceStillAllowed: *identity.SourceChecker.
type sourceStillAsker interface {
	SourceStillAllowed(ctx context.Context, ask identity.SourceAsk) (identity.SourceAnswer, error)
}

// sourceDocumentReader reads a source's document, as the mint's does.
type sourceDocumentReader interface {
	Get(ctx context.Context, namespace, name string) (*orkstackv1.EventSource, error)
}

// holdDownCheck is the source workflow's hold-down check on this replica:
// SourceStillAllowed asked for every spec its slots run, as of when the
// check began. It is allowed when every spec is, refused when any is
// revoked, and otherwise neither (no spec to read included), which decides
// nothing: a revoke the workflow holds is asked again. It never errs, so a
// check that could not be had is an answer of neither, never a retried
// activity.
func holdDownCheck(still sourceStillAsker, docs sourceDocumentReader, now func() time.Time) func(context.Context, engine.SourceCheckAsk) (engine.SourceCheckAnswer, error) {
	return func(ctx context.Context, ask engine.SourceCheckAsk) (engine.SourceCheckAnswer, error) {
		since := now()
		doc, err := docs.Get(ctx, ask.Namespace, ask.Name)
		switch {
		case err != nil:
			return engine.SourceCheckAnswer{Detail: fmt.Sprintf("its document could not be read: %v", err)}, nil
		case doc.GetId() != ask.ID:
			return engine.SourceCheckAnswer{Detail: "its name is another source's now"}, nil
		}
		if len(ask.Specs) == 0 {
			// Nothing read, nothing allowed: a revoke held while no instance
			// runs is asked again, and a mint refuses its save meanwhile.
			return engine.SourceCheckAnswer{Detail: "no spec runs to be read"}, nil
		}
		orkflow := doc.GetOrkflowName()
		var unavailable []string
		for _, spec := range ask.Specs {
			got, err := still.SourceStillAllowed(ctx, identity.SourceAsk{Namespace: ask.Namespace, SourceID: ask.ID, Source: ask.Name,
				Orkflow: orkflow, Resource: authz.Resource{Namespace: ask.Namespace, Orkflow: orkflow},
				Digest: spec.Digest, Save: spec.AdmissionSave, Purpose: identity.SourcePurposeHoldDown, Since: since})
			switch {
			case err != nil:
				unavailable = append(unavailable, fmt.Sprintf("spec %s: %v", spec.Digest, err))
			case got.Verdict == identity.SourceRevoked:
				return engine.SourceCheckAnswer{Refused: true,
					Detail: fmt.Sprintf("revoked kind=%s name=%s: %s (spec %s, save %s)", got.Kind, got.Name, got.Why, spec.Digest, spec.AdmissionSave)}, nil
			case got.Verdict != identity.SourceAllowed:
				unavailable = append(unavailable, fmt.Sprintf("spec %s: unread=%s: %s", spec.Digest, got.Unread, got.Why))
			}
		}
		if len(unavailable) > 0 {
			return engine.SourceCheckAnswer{Detail: strings.Join(unavailable, "; ")}, nil
		}
		return engine.SourceCheckAnswer{Allowed: true}, nil
	}
}
