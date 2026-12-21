package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// tooLargeStore is a store that refuses every continuation write for its size.
type tooLargeStore struct{ *memSnapshotStore }

func (tooLargeStore) WriteContinuation(context.Context, string, string, int64, string, []byte) (string, error) {
	return "", fmt.Errorf("refused: %w", artifacts.ErrObjectTooLarge)
}

// A write the store refuses for its size will be refused again, so the
// activity says so as an error its local activity does not retry.
func TestWriteSwitchSnapshot_ASizeRefusalIsPermanent(t *testing.T) {
	a := NewSnapshotActivities(tooLargeStore{newMemSnapshotStore()})
	_, err := a.WriteSwitchSnapshot(context.Background(), observedRun(), "team_a", 0, ContinuationObservationInput{})
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != ErrTypeSavedStateTooLarge || !app.NonRetryable() {
		t.Fatalf("WriteSwitchSnapshot = %v; want a non-retryable %s error", err, ErrTypeSavedStateTooLarge)
	}
	if !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("the refusal's cause is lost: %v", err)
	}
	_, err = a.WriteEventSegment(context.Background(), &orkstackv1.RunEventSegment{RunId: "ork-1", Events: nil}, "team_a", ContinuationObservationInput{})
	if !errors.As(err, &app) || app.Type() != ErrTypeSavedStateTooLarge {
		t.Fatalf("WriteEventSegment = %v; want a %s error", err, ErrTypeSavedStateTooLarge)
	}
}

// snapshotTooLargeStore refuses every event snapshot for its size, with the
// store's own message, which names where the object would have lived.
type snapshotTooLargeStore struct {
	*memSnapshotStore
	overlays *int
}

func (snapshotTooLargeStore) WriteSnapshot(context.Context, string, string, int64, []byte) (string, error) {
	return "", fmt.Errorf("artifacts: snapshot s3://bucket/runs/ork-1/snapshots/7.pb is 9 bytes, over the 8 bytes it can be read back at: %w", artifacts.ErrObjectTooLarge)
}

func (snapshotTooLargeStore) WriteSnapshotVersion(context.Context, string, string, int64, []byte) (string, string, error) {
	return "", "", fmt.Errorf("artifacts: snapshot s3://bucket/runs/ork-1/snapshots/7.pb is 9 bytes, over the 8 bytes it can be read back at: %w", artifacts.ErrObjectTooLarge)
}

func (s snapshotTooLargeStore) WriteSnapshotOverlay(context.Context, string, string, int64, []byte) (string, error) {
	if s.overlays != nil {
		*s.overlays++
	}
	return "", fmt.Errorf("artifacts: snapshot s3://bucket/runs/ork-1/snapshots/7.ovl is 9 bytes, over the 8 bytes it can be read back at: %w", artifacts.ErrObjectTooLarge)
}

// An event snapshot the store refuses for its size is refused again however
// often it is tried, and it ends the run: the activity says so as an error its
// local activity does not retry, in the run's words and naming no storage
// location.
func TestWriteSnapshot_ASizeRefusalIsPermanentAndNamesNoLocation(t *testing.T) {
	mem := newMemSnapshotStore()
	overlays := 0
	a := NewSnapshotActivities(snapshotTooLargeStore{mem, &overlays})
	check := func(what string, err error) {
		t.Helper()
		var app *temporal.ApplicationError
		if !errors.As(err, &app) || app.Type() != ErrTypeSavedStateTooLarge || !app.NonRetryable() {
			t.Fatalf("%s = %v; want a non-retryable %s error", what, err, ErrTypeSavedStateTooLarge)
		}
		if !errors.Is(err, artifacts.ErrObjectTooLarge) {
			t.Fatalf("%s: the refusal's cause is lost: %v", what, err)
		}
		if strings.Contains(err.Error(), "s3://") || strings.Contains(err.Error(), "bucket") {
			t.Fatalf("%s names a storage location: %v", what, err)
		}
	}
	_, err := a.WriteSnapshot(context.Background(), observedRun(), 7, "")
	check("WriteSnapshot", err)
	_, err = a.WriteSnapshotOrOverlay(context.Background(), observedRun(), 7, SnapshotBase{}, DefaultOverlayPolicy(), "")
	check("WriteSnapshotOrOverlay (full)", err)

	// An overlay: a base the store holds, and the same run a little changed.
	run := observedRun()
	base := NewSnapshotActivities(mem)
	written, err := base.WriteSnapshotOrOverlay(context.Background(), run, 8, SnapshotBase{}, DefaultOverlayPolicy(), "")
	if err != nil || !written.Full {
		t.Fatalf("the base snapshot = %+v, %v", written, err)
	}
	changed := proto.Clone(run).(*orkstackv1.Run)
	changed.TaskRuns[0].Status = orkstackv1.Status_STATUS_RUNNING
	_, err = a.WriteSnapshotOrOverlay(context.Background(), changed, 9, SnapshotBase{URI: written.URI, SHA256: written.SHA256}, DefaultOverlayPolicy(), "")
	check("WriteSnapshotOrOverlay (overlay)", err)
	if overlays != 1 {
		t.Fatalf("the overlay writer was called %d times; the test must reach it once", overlays)
	}
}
