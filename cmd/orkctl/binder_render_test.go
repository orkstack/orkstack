package main

import (
	"bytes"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestScheduleGet_ShowsTheBinder: schedule get names the binder and whether
// OrkStack verified it; a schedule with no binder shows a dash, and a binder
// that carries a terminal escape is rendered inert.
func TestScheduleGet_ShowsTheBinder(t *testing.T) {
	for _, tc := range []struct {
		name, by string
		verified bool
		want     string
	}{
		{"verified", "user:corp:alice", true, "user:corp:alice (verified)"},
		{"asserted", "gateway-says-bob", false, "gateway-says-bob (asserted)"},
		{"none", "", false, "Bound by"},
		{"escape", "evil\x1b[2Jname", false, "evil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := goldenSchedule()
			s.CreatedBy, s.CreatedByVerified = tc.by, tc.verified
			out := renderScheduleString(t, s)
			line := lineWith(out, "Bound by")
			if !strings.Contains(line, tc.want) {
				t.Fatalf("Bound by line = %q, want it to contain %q\n%s", line, tc.want, out)
			}
			if strings.ContainsRune(out, '\x1b') {
				t.Fatalf("a terminal escape reached the output:\n%q", out)
			}
			if tc.by == "" && (strings.Contains(line, "verified") || strings.Contains(line, "asserted")) {
				t.Fatalf("no binder is marked %q", line)
			}
		})
	}
}

// TestRenderTriggerList_ShowsTheBinder: trigger list has a BOUND BY column
// naming each binder as verified or asserted.
func TestRenderTriggerList_ShowsTheBinder(t *testing.T) {
	var out bytes.Buffer
	must.OKf(t, renderTriggerList(&out, []*orkstackv1.Trigger{
		{Id: "trg-aaa", Namespace: "default", OrkflowName: "hello", CreatedAt: timestamppb.New(fixedNow),
			CreatedBy: "user:corp:alice", CreatedByVerified: true},
		{Id: "trg-bbb", Namespace: "default", OrkflowName: "hello", CreatedAt: timestamppb.New(fixedNow),
			CreatedBy: "gateway-says-bob"},
		{Id: "trg-ccc", Namespace: "default", OrkflowName: "hello", CreatedAt: timestamppb.New(fixedNow)},
	}), "renderTriggerList")
	if !strings.Contains(lineWith(out.String(), "ID"), "BOUND BY") {
		t.Fatalf("no BOUND BY column:\n%s", out.String())
	}
	for id, want := range map[string]string{
		"trg-aaa": "user:corp:alice (verified)",
		"trg-bbb": "gateway-says-bob (asserted)",
	} {
		if line := lineWith(out.String(), id); !strings.Contains(line, want) {
			t.Errorf("%s row = %q, want %q", id, line, want)
		}
	}
	if line := lineWith(out.String(), "trg-ccc"); strings.Contains(line, "verified") || strings.Contains(line, "asserted") {
		t.Errorf("a trigger with no binder is marked: %q", line)
	}
}

func lineWith(text, fragment string) string {
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, fragment) {
			return line
		}
	}
	return ""
}

// TestRenderSource_ShowsTheBindingThatLetItBind: event-source get names the
// binding its binder bound it through, and shows none where it records none.
func TestRenderSource_ShowsTheBindingThatLetItBind(t *testing.T) {
	src := &orkstackv1.EventSource{Namespace: "default", Name: "orders", OrkflowName: "deploy", BoundBy: "user:corp:alice", BoundByVerified: true,
		CreatedAt: timestamppb.New(fixedNow)}
	var out bytes.Buffer
	must.OKf(t, renderSource(&out, src, nil), "renderSource")
	if strings.Contains(out.String(), "Binding") {
		t.Fatalf("a binding where none is recorded:\n%s", out.String())
	}
	src.BinderBinding = &orkstackv1.BindingRef{Name: "deployers", Selector: "group:corp:deployers", Role: "submitter", Scope: "namespace:default"}
	out.Reset()
	must.OKf(t, renderSource(&out, src, nil), "renderSource")
	if line := lineWith(out.String(), "Binding"); !strings.Contains(line, "deployers (submitter at namespace:default, by group:corp:deployers)") {
		t.Fatalf("Binding line = %q\n%s", line, out.String())
	}
}
