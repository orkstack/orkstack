package engine

import (
	"errors"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

func rowsByName(r HandoverReport) map[string]*orkstackv1.EventSourceHandoverRow {
	out := map[string]*orkstackv1.EventSourceHandoverRow{}
	for _, row := range r.Rows {
		out[row.GetName()] = row
	}
	return out
}

// TestReport_WhatEachSourceWaitsFor: three sources on v1, which is no longer
// routed to, wait to be handed over into v2's two free slots; the pool's room
// is the count a hand-over makes; nobody is told anything.
func TestReport_WhatEachSourceWaitsFor(t *testing.T) {
	w := newHandWorld(t, 3, 2)
	got, err := w.Report(t.Context(), HandoverScope{All: true, Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	rows := rowsByName(got)
	if len(rows) != 4 || rows["orders"].GetRelease() != "v2" || rows["orders"].GetHandover() != nil {
		t.Fatalf("rows %v", got.Rows)
	}
	h := rows["s0"].GetHandover()
	if rows["s0"].GetRelease() != "v1" || h.GetState() != orkstackv1.HandoverState_HANDOVER_STATE_WAITING || h.GetSlotsNeeded() != 1 ||
		h.GetPoolSlotsFree() != 2 || !h.GetCarryJudged() {
		t.Fatalf("s0: %v", rows["s0"])
	}
	if len(got.Pools) != 1 || got.Pools[0].GetPool() != "gpu" || !got.Pools[0].GetKnown() || got.Pools[0].GetSlots() != 2 || got.Pools[0].GetWaitingNeeds() != 3 {
		t.Fatalf("pools %v", got.Pools)
	}
	w.c.mu.Lock()
	signals := len(w.c.signals)
	w.c.mu.Unlock()
	if signals != 0 {
		t.Fatalf("a report told %d workflows", signals)
	}

	// One release only, and a namespace's rows have no room.
	got, err = w.Report(t.Context(), HandoverScope{Namespace: "team", Release: "v1", Size: 100})
	if err != nil || len(got.Rows) != 3 || got.Pools != nil {
		t.Fatalf("%v %v %v", got.Rows, got.Pools, err)
	}

	// Paged: two, then the rest from the cursor.
	first, err := w.Report(t.Context(), HandoverScope{All: true, Size: 2})
	if err != nil || len(first.Rows) != 2 || first.Next == "" {
		t.Fatalf("%v %q %v", first.Rows, first.Next, err)
	}
	rest, err := w.Report(t.Context(), HandoverScope{All: true, Size: 2, After: first.Next})
	if err != nil || len(rest.Rows) != 2 || rest.Pools != nil || rest.Rows[0].GetName() == first.Rows[1].GetName() {
		t.Fatalf("%v %v %v", rest.Rows, rest.Pools, err)
	}
}

func TestReport_HeldAndBlocked(t *testing.T) {
	w := newHandWorld(t, 1, 2)
	w.releases = []ReleaseObservation{routed("v2", "v3", 10)}
	got, err := w.Report(t.Context(), HandoverScope{All: true, Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	if h := rowsByName(got)["s0"].GetHandover(); h.GetState() != orkstackv1.HandoverState_HANDOVER_STATE_HELD || h.GetBlock() != orkstackv1.HandoverBlock_HANDOVER_BLOCK_RAMP {
		t.Fatalf("a ramp holds it: %v", h)
	}

	w.releases = []ReleaseObservation{routed("v2", "", 0)}
	w.releases[0].EngineReplicas["v1"] = 0
	got, err = w.Report(t.Context(), HandoverScope{All: true, Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	if h := rowsByName(got)["s0"].GetHandover(); h.GetState() != orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED || h.GetBlock() != orkstackv1.HandoverBlock_HANDOVER_BLOCK_NO_ENGINE || h.GetOnRoutedRelease() {
		t.Fatalf("no engine of v1 is left: %v", h)
	}
}

// A workflow no document names is a row of its own, missing only where the
// store this engine reads holds its spec and no document of its id.
func TestReport_AWorkflowNoDocumentNames(t *testing.T) {
	w := newHandWorld(t, 1, 2)
	const lost = "evs-00000000000000ff"
	w.on(t, lost, "gone", "v1", 1, nil)
	w.c.by[lost].Execution = &commonpb.WorkflowExecution{WorkflowId: lost, RunId: "r-gone"}
	w.indexed = []SourceIndexed{{ID: lost, Open: true}}
	got, err := w.Report(t.Context(), HandoverScope{All: true, Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	row := rowsByName(got)["gone"]
	if row.GetId() != lost || !row.GetDocumentMissing() || row.GetDocumentNotKnown() || row.GetRelease() != "v1" || row.GetInstances() != 1 {
		t.Fatalf("%v", row)
	}
	w.spec = nil
	got, err = w.Report(t.Context(), HandoverScope{All: true, Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	if row := rowsByName(got)["gone"]; row.GetDocumentMissing() || !row.GetDocumentNotKnown() {
		t.Fatalf("a store that holds nothing of it says nothing of its document: %v", row)
	}
}

// Paged with more documents than a page holds, every row comes once: the
// documents in key order, then the workflows no document names, by id, on
// whichever page reaches them.
func TestReport_EveryRowOnceAcrossPages(t *testing.T) {
	w := newHandWorld(t, 3, 2)
	for _, lost := range []string{"evs-00000000000000fe", "evs-00000000000000fd"} {
		w.on(t, lost, "gone-"+lost[len(lost)-2:], "v1", 1, nil)
		w.c.by[lost].Execution = &commonpb.WorkflowExecution{WorkflowId: lost, RunId: "r-" + lost}
		w.indexed = append(w.indexed, SourceIndexed{ID: lost, Open: true})
	}
	seen := map[string]int{}
	var order []string
	after := ""
	for page := 0; page < 10; page++ {
		got, err := w.Report(t.Context(), HandoverScope{All: true, Size: 2, After: after})
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range got.Rows {
			seen[row.GetName()]++
			order = append(order, row.GetName())
		}
		if got.Next == "" {
			break
		}
		after = got.Next
	}
	if len(seen) != 6 {
		t.Fatalf("rows %v; want 4 documents and 2 workflows with no document", order)
	}
	for name, n := range seen {
		if n != 1 {
			t.Fatalf("%s listed %d times: %v", name, n, order)
		}
	}
	if order[4] != "gone-fd" || order[5] != "gone-fe" {
		t.Fatalf("the workflows with no document come last, by id: %v", order)
	}
}

// What could not be read is said, never shown as a fact: with the Orkers
// unread nothing is judged to be carried or not, and a source whose workflow
// could not be described is a row that says so.
func TestReport_WhatCouldNotBeReadIsSaid(t *testing.T) {
	w := newHandWorld(t, 2, 2)
	w.fleetErr = errors.New("presence unread")
	got, err := w.Report(t.Context(), HandoverScope{All: true, Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	if h := rowsByName(got)["s0"].GetHandover(); h.GetCarryJudged() || h.GetBlock() == orkstackv1.HandoverBlock_HANDOVER_BLOCK_CANNOT_CARRY {
		t.Fatalf("judged with no Orker read: %v", h)
	}

	w = newHandWorld(t, 2, 2)
	w.c.fail["describe2"] = errors.New("cluster busy")
	got, err = w.Report(t.Context(), HandoverScope{All: true, Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	var notKnown int
	for _, row := range got.Rows {
		if h := row.GetHandover(); h != nil && h.GetState() == orkstackv1.HandoverState_HANDOVER_STATE_UNSPECIFIED && strings.HasPrefix(h.GetDetail(), "not known") {
			notKnown++
		}
	}
	if notKnown != 1 || len(got.Rows) != 3 {
		t.Fatalf("one row of three is not known; got %d of %v", notKnown, got.Rows)
	}
}

// An engine that is not a release lists each source as its document says,
// never as one it could not read.
func TestReport_AnEngineThatIsNotARelease(t *testing.T) {
	w := newHandWorld(t, 2, 2)
	w.Handover = nil
	got, err := w.Report(t.Context(), HandoverScope{Namespace: "team", Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Rows) != 3 {
		t.Fatalf("rows %v", got.Rows)
	}
	for _, row := range got.Rows {
		if row.GetHandover() != nil || row.GetId() == "" {
			t.Fatalf("a row of an engine that is not a release: %v", row)
		}
	}
}
