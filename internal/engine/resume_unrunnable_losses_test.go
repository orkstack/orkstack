package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestEndResumeUnrunnable_CarriesTheEarlierArchivesOtherLosses: a reset run
// whose plan cannot be run ends from its base's archived ending, and its
// ending snapshot carries every loss that archive stated, not only its
// reductions.
func TestEndResumeUnrunnable_CarriesTheEarlierArchivesOtherLosses(t *testing.T) {
	h := newResetHarness(t)
	wf := compile(t, resumeHolderDocument)
	const otherLoss = "the record of this run's tasks was lost from object storage before the run was archived"
	earlier := &orkstackv1.Run{Id: "ork-reset-1", OrkflowName: "wf", Status: orkstackv1.Status_STATUS_FAILED,
		Error: &orkstackv1.Error{Code: "RUN_FAILED", Message: "build failed"}}
	store, err := artifacts.NewLocalRunArchive(t.TempDir())
	must.OKf(t, err, "NewLocalRunArchive")
	t.Cleanup(func() { _ = store.Close() })
	archiver := engine.NewRunArchiver(store)
	events := []*orkstackv1.Event{{RunId: "ork-reset-1", Sequence: 1, Type: orkstackv1.EventType_EVENT_TYPE_RUN_FAILED,
		Status: orkstackv1.Status_STATUS_FAILED}}
	must.OKf(t, archiver.ArchiveRead(context.Background(), earlier, engine.ArchiveRead{
		Events: events, Losses: []string{engine.RunRowsTooLargeSentence, otherLoss}}), "ArchiveRead")
	h.env.RegisterActivityWithOptions(engine.NewSnapshotActivities(h.snapshots).WithArchivedEndings(archiver).WriteResumeEnding,
		activity.RegisterOptions{Name: engine.ActivityWriteResumeEnding})
	h.facts = engine.ResetFacts{Reason: engine.ResumePlanKey{Scope: 42, N: 0, PlanDigest: strings.Repeat("ab", 32)}.String()}
	err = h.runReset(t)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != engine.ReasonResumePlanInvalid {
		t.Fatalf("reset run error = %v, want %s", err, engine.ReasonResumePlanInvalid)
	}
	raw, ok := h.snapshots.get(fmt.Sprintf("memory://snapshots/%s/ork-reset-1/42.pb", wf.GetNamespace()))
	if !ok {
		t.Fatalf("no ending at 42; stored: %v", h.snapshots.keys())
	}
	got := &orkstackv1.Run{}
	must.OKf(t, proto.Unmarshal(raw, got), "unmarshal ending")
	want := []string{engine.RunRowsTooLargeSentence, otherLoss}
	if !slices.Equal(got.GetArchiveLosses(), want) {
		t.Fatalf("ending archive_losses = %q, want %q", got.GetArchiveLosses(), want)
	}
}
