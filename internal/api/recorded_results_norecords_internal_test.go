package api

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	"golang.org/x/time/rate"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// On an engine without records a listing still reads the cluster once, so it
// spends this replica's budget for these calls as one with records does: a
// replica that has spent it puts the listing off and reads nothing.
func TestListWithoutRecords_SpendsTheReplicaBudget(t *testing.T) {
	s := &Service{recordedReads: &recordedReads{replica: rate.NewLimiter(0, 0)}}
	_, err := s.listWithoutRecords(context.Background(), &orkstackv1.Run{Id: "ork-1"})
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("err = %v (%v), want %v", err, connect.CodeOf(err), connect.CodeUnavailable)
	}
}
