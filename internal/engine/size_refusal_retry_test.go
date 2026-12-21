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

// createTooLarge is a snapshot store that refuses every create for its size.
type createTooLarge struct{ *memSnapshotStore }

func (createTooLarge) SnapshotURI(_, runID string, sequence int64) (string, error) {
	return fmt.Sprintf("mem://%s/%d", runID, sequence), nil
}

func (createTooLarge) CreateSnapshot(context.Context, string, string, int64, []byte) (string, error) {
	return "", fmt.Errorf("artifacts: snapshot s3://bucket/x/42.pb is 9 bytes, over the ceiling: %w", artifacts.ErrObjectTooLarge)
}

func (createTooLarge) WriteSnapshot(context.Context, string, string, int64, []byte) (string, error) {
	return "", fmt.Errorf("artifacts: snapshot s3://bucket/x/42.pb is 9 bytes, over the ceiling: %w", artifacts.ErrObjectTooLarge)
}

func (createTooLarge) WriteSnapshotVersion(context.Context, string, string, int64, []byte) (string, string, error) {
	return "", "", fmt.Errorf("artifacts: snapshot s3://bucket/x/42.pb is 9 bytes, over the ceiling: %w", artifacts.ErrObjectTooLarge)
}

func requirePermanent(t *testing.T, what string, err error) {
	t.Helper()
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || !app.NonRetryable() {
		t.Fatalf("%s = %v; a size refusal is the same on every try, so it must not be retried", what, err)
	}
	if !errors.Is(err, artifacts.ErrObjectTooLarge) {
		t.Fatalf("%s lost the refusal's cause: %v", what, err)
	}
}

// A resumed run's ending that the store refuses for its size is refused on
// every try: the activity's error says so and is not retried.
func TestWriteResumeEnding_ASizeRefusalIsNotRetried(t *testing.T) {
	store := newMemSnapshotStore()
	base, _ := proto.Marshal(&orkstackv1.Run{Id: "ork-r", Status: orkstackv1.Status_STATUS_FAILED})
	store.put("mem://ork-r/41", base)
	a := NewSnapshotActivities(createTooLarge{store})
	_, err := a.WriteResumeEnding(context.Background(), ResumeEndingInput{Namespace: "default", RunID: "ork-r", From: 41, To: 42,
		Code: ReasonResumePlanInvalid, Message: "no such plan"})
	requirePermanent(t, "WriteResumeEnding", err)
	if strings.Contains(err.Error(), "s3://") {
		t.Fatalf("the refusal names a storage location: %v", err)
	}
}

// The same for the terminal snapshot a force cancel writes.
func TestForceCancelWriteEndedRun_ASizeRefusalIsNotRetried(t *testing.T) {
	a := &ForceCancelActivities{snapshots: createTooLarge{newMemSnapshotStore()}}
	_, err := a.writeEndedRun(context.Background(), ForceCancelDecision{Namespace: "default", RunID: "ork-r"}, 9, []byte("x"))
	requirePermanent(t, "writeEndedRun", err)
	if strings.Contains(err.Error(), "s3://") {
		t.Fatalf("the refusal names a storage location: %v", err)
	}
}
