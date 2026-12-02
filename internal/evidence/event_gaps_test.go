package evidence

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// gappedFixture is the fixture bundle of a run that lost events 1201–2400
// before it was archived.
func gappedFixture() fixtureBundle {
	f := newFixture()
	f.manifest.EventGaps = []EventGap{{First: 1201, Last: 2400, Reason: "segment object missing"}}
	return f
}

// A bundle may name event gaps or none; a gap is a range.
func TestParseManifest_EventGaps(t *testing.T) {
	for _, f := range []fixtureBundle{newFixture(), gappedFixture()} {
		document, err := f.manifest.MarshalJSON()
		must.OK(t, err)
		parsed, err := ParseManifest(document)
		must.OKf(t, err, "ParseManifest(%d gaps)", len(f.manifest.EventGaps))
		if parsed.SchemaVersion != 3 || len(parsed.EventGaps) != len(f.manifest.EventGaps) {
			t.Fatalf("parsed schema %d, %d gaps", parsed.SchemaVersion, len(parsed.EventGaps))
		}
	}
	document, err := gappedFixture().manifest.MarshalJSON()
	must.OK(t, err)
	backwards := bytes.Replace(document, []byte(`"first": 1201`), []byte(`"first": 2401`), 1)
	if _, err := ParseManifest(backwards); err == nil {
		t.Fatal("a gap whose first is after its last was accepted")
	}
}

// Only the version an engine writes is read: a bundle of another, earlier or
// later, with gaps or without, is refused by name with what does read it.
func TestVerify_RefusesEveryOtherSchemaVersion(t *testing.T) {
	for _, version := range []int{0, 1, 2, 4} {
		for _, f := range []fixtureBundle{newFixture(), gappedFixture()} {
			f.manifest.SchemaVersion = version
			report, err := Verify(bytes.NewReader(writeFixture(t, f)))
			if err == nil || report != nil {
				t.Fatalf("version %d with %d gaps was read: %+v", version, len(f.manifest.EventGaps), report)
			}
			for _, want := range []string{fmt.Sprintf("schema_version %d", version), "reads only schema_version 3",
				"verify it with the orkctl that exported it"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("version %d: %q does not say %q", version, err, want)
				}
			}
		}
	}
}

func TestVerify_ReportsEventGapsAsANotice(t *testing.T) {
	report, err := Verify(bytes.NewReader(writeFixture(t, gappedFixture())))
	must.OKf(t, err, "Verify")
	if !report.OK() {
		t.Fatalf("a gapped bundle failed verification: %+v", report.Failures)
	}
	if len(report.EventGaps) != 1 || report.EventGaps[0].Sentence() !=
		"events 1201–2400 of this run were lost from object storage before it was archived (segment object missing)" {
		t.Fatalf("report gaps = %+v", report.EventGaps)
	}
}

// TestEventGapSentence_NamesTheCause: a gap's notice names its cause — never
// published for the engine's unpublished reason, lost from object storage
// for every other — so a gap the run never published is never said to be
// lost.
func TestEventGapSentence_NamesTheCause(t *testing.T) {
	for _, tc := range []struct {
		gap  EventGap
		want string
	}{
		{EventGap{First: 1, Last: 1, Reason: UnpublishedEventsReason},
			"events 1–1 of this run were never published (the run's history holds no event under these numbers)"},
		{EventGap{First: 1201, Last: 2400, Reason: "segment object missing"},
			"events 1201–2400 of this run were lost from object storage before it was archived (segment object missing)"},
		{EventGap{First: 3, Last: 4, Reason: "the run's history holds no event under these numbers, and more"},
			"events 3–4 of this run were lost from object storage before it was archived " +
				"(the run's history holds no event under these numbers, and more)"},
	} {
		if got := tc.gap.Sentence(); got != tc.want {
			t.Errorf("Sentence(%+v) = %q, want %q", tc.gap, got, tc.want)
		}
	}
}

// withRunBody is f with its run.jsonl replaced by body.
func withRunBody(f fixtureBundle, body string) fixtureBundle {
	f.bytes["run.jsonl"] = []byte(body)
	for i, m := range f.manifest.Members {
		if m.Path == "run.jsonl" {
			f.manifest.Members[i].SizeBytes, f.manifest.Members[i].SHA256 = int64(len(body)), digestOf([]byte(body))
		}
	}
	return f
}

// TestVerify_ReportsRecordLossesAsANotice: a bundle whose run's record says
// part of it was lost (its plan, its tasks' record) reports each such
// sentence as a stated loss: a notice, like a gap, never silently passed.
// The manifest must state exactly the losses the body states: one that
// leaves one out under-reports, and one that adds one states a loss the run
// never had.
func TestVerify_ReportsRecordLossesAsANotice(t *testing.T) {
	lost := "the plan this run started with can no longer be read from its history, so its ending names no task"
	body := "{\"kind\":\"run\",\"run\":{\"id\":\"ork-20260910-1\"}}\n{\"kind\":\"loss\",\"loss\":\"" + lost + "\"}\n"
	f := withRunBody(newFixture(), body)
	f.manifest.RecordLosses = []RecordLoss{{Reason: lost}}
	report, err := Verify(bytes.NewReader(writeFixture(t, f)))
	must.OKf(t, err, "Verify")
	if !report.OK() {
		t.Fatalf("a bundle stating a loss failed verification: %+v", report.Failures)
	}
	if len(report.RecordLosses) != 1 || report.RecordLosses[0].Reason != lost {
		t.Fatalf("report losses = %+v, want %q", report.RecordLosses, lost)
	}
	for name, tc := range map[string]struct {
		body   string
		losses []RecordLoss
	}{
		"a manifest that leaves the body's loss out": {body: body},
		"a manifest stating a loss the body does not": {body: "{\"kind\":\"run\",\"run\":{\"id\":\"ork-20260910-1\"}}\n",
			losses: []RecordLoss{{Reason: lost}}},
	} {
		f := withRunBody(newFixture(), tc.body)
		f.manifest.RecordLosses = tc.losses
		report, err := Verify(bytes.NewReader(writeFixture(t, f)))
		must.OKf(t, err, "Verify")
		if report.OK() || report.Failures[0].Reason != FailureLossMismatch {
			t.Errorf("%s: failures %+v, want %q", name, report.Failures, FailureLossMismatch)
		}
	}
	for name, losses := range map[string][]RecordLoss{
		"an empty loss":                 {{Reason: " "}},
		"a loss of an ending not named": {{Scope: 3, Reason: lost}},
		"a loss over its bound":         {{Reason: strings.Repeat("x", RecordLossMaxBytes+1)}},
	} {
		f.manifest.RecordLosses = losses
		if _, err := Verify(bytes.NewReader(writeFixture(t, f))); err == nil {
			t.Errorf("a manifest stating %s was read", name)
		}
	}
}

// TestLossCheck_KeepsNoMoreThanItNeeds: a body of endless loss lines is
// refused holding one more than the manifest states, and its failure's text
// is bounded.
func TestLossCheck_KeepsNoMoreThanItNeeds(t *testing.T) {
	c := newLossCheck(&Manifest{RecordLosses: []RecordLoss{{Reason: "a"}}}, runPath)
	line := []byte(`{"kind":"loss","loss":"` + strings.Repeat("b", 2000) + `"}` + "\n")
	for range 10000 {
		if _, err := c.Write(line); err != nil {
			t.Fatal(err)
		}
	}
	failure := c.end()
	if failure == nil || failure.Reason != FailureLossMismatch || len(c.found) > 2 || len(failure.Got) > 1100 {
		t.Fatalf("failure %+v, kept %d", failure, len(c.found))
	}
}
