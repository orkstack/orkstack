package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/eventsource"
	"github.com/orkstack/orkstack/internal/identity"
)

// stillAsker answers SourceStillAllowed by digest and records each ask.
type stillAsker struct {
	answers map[string]identity.SourceAnswer
	err     error
	asked   []identity.SourceAsk
}

func (s *stillAsker) SourceStillAllowed(_ context.Context, ask identity.SourceAsk) (identity.SourceAnswer, error) {
	s.asked = append(s.asked, ask)
	if s.err != nil {
		return identity.SourceAnswer{}, s.err
	}
	return s.answers[ask.Digest], nil
}

// checkDocs serves one document, or an error.
type checkDocs struct {
	doc *orkstackv1.EventSource
	err error
}

func (d checkDocs) Get(context.Context, string, string) (*orkstackv1.EventSource, error) {
	return d.doc, d.err
}

func TestHoldDownCheck(t *testing.T) {
	t0 := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	allowed := identity.SourceAnswer{Verdict: identity.SourceAllowed}
	revoked := identity.SourceAnswer{Verdict: identity.SourceRevoked, Kind: identity.RevokedWriter, Name: "writers", Why: "no longer bound"}
	unavailable := identity.SourceAnswer{Verdict: identity.SourceUnavailable, Unread: identity.UnreadPolicy, Why: "policy unread"}
	doc := &orkstackv1.EventSource{Id: "evs-1", Namespace: "payments", Name: "orders", OrkflowName: "ingest"}
	two := []eventsource.Spec{{Digest: "d1", AdmissionSave: "s1"}, {Digest: "d2", AdmissionSave: "s2"}}
	for name, tc := range map[string]struct {
		answers  map[string]identity.SourceAnswer
		err      error
		docs     checkDocs
		specs    []eventsource.Spec
		want     engine.SourceCheckAnswer
		inDetail string
	}{
		"every spec allowed":         {answers: map[string]identity.SourceAnswer{"d1": allowed, "d2": allowed}, docs: checkDocs{doc: doc}, specs: two, want: engine.SourceCheckAnswer{Allowed: true}},
		"one revoked":                {answers: map[string]identity.SourceAnswer{"d1": allowed, "d2": revoked}, docs: checkDocs{doc: doc}, specs: two, want: engine.SourceCheckAnswer{Refused: true}, inDetail: "revoked kind=writer name=writers"},
		"one unavailable":            {answers: map[string]identity.SourceAnswer{"d1": unavailable, "d2": allowed}, docs: checkDocs{doc: doc}, specs: two, inDetail: "unread=policy"},
		"revoked beats unavailable":  {answers: map[string]identity.SourceAnswer{"d1": unavailable, "d2": revoked}, docs: checkDocs{doc: doc}, specs: two, want: engine.SourceCheckAnswer{Refused: true}},
		"the checker errs":           {err: errors.New("no reads"), docs: checkDocs{doc: doc}, specs: two, inDetail: "no reads"},
		"the document is unreadable": {docs: checkDocs{err: errors.New("store down")}, specs: two, inDetail: "store down"},
		"the document is another":    {docs: checkDocs{doc: &orkstackv1.EventSource{Id: "evs-2", OrkflowName: "ingest"}}, specs: two, inDetail: "another source"},
		"nothing runs":               {docs: checkDocs{doc: doc}, inDetail: "no spec runs"},
	} {
		t.Run(name, func(t *testing.T) {
			asker := &stillAsker{answers: tc.answers, err: tc.err}
			check := holdDownCheck(asker, tc.docs, func() time.Time { return t0 })
			got, err := check(context.Background(), engine.SourceCheckAsk{SourceRef: engine.SourceRef{Namespace: "payments", Name: "orders", ID: "evs-1"}, Specs: tc.specs})
			if err != nil {
				t.Fatalf("err = %v; a check answers, never errs", err)
			}
			if got.Allowed != tc.want.Allowed || got.Refused != tc.want.Refused {
				t.Fatalf("answer = %+v, want allowed=%t refused=%t", got, tc.want.Allowed, tc.want.Refused)
			}
			if !strings.Contains(got.Detail, tc.inDetail) {
				t.Fatalf("detail = %q, want it to hold %q", got.Detail, tc.inDetail)
			}
			for _, a := range asker.asked {
				if a.Purpose != identity.SourcePurposeHoldDown || !a.Since.Equal(t0) || a.Namespace != "payments" || a.SourceID != "evs-1" ||
					a.Source != "orders" || a.Orkflow != "ingest" || a.Resource.Namespace != "payments" || a.Resource.Orkflow != "ingest" {
					t.Fatalf("asked %+v", a)
				}
			}
			if tc.answers != nil && len(asker.asked) > 0 && (asker.asked[0].Digest != "d1" || asker.asked[0].Save != "s1") {
				t.Fatalf("first ask = %+v, want d1/s1", asker.asked[0])
			}
		})
	}
}
