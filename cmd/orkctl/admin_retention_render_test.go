package main

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// TestRenderRetentionPolicy_SaysTheClusterRetentionWarning: `admin retention
// get` leads with the engine's warning about the cluster's retention, and
// says nothing of it when there is none.
func TestRenderRetentionPolicy_SaysTheClusterRetentionWarning(t *testing.T) {
	policy := &orkstackv1.RetentionPolicy{MaxRunRetention: durationpb.New(72 * time.Hour)}
	var out strings.Builder
	warning := "The cluster keeps finished runs for 48h, and OrkStack needs at least 96h."
	must.OK(t, renderRetentionPolicy(&out, &orkstackv1.GetRetentionPolicyResponse{Policy: policy, ClusterRetentionWarning: warning}))
	if !strings.HasPrefix(out.String(), "WARNING: "+warning) {
		t.Fatalf("output does not lead with the warning:\n%s", out.String())
	}
	out.Reset()
	must.OK(t, renderRetentionPolicy(&out, &orkstackv1.GetRetentionPolicyResponse{Policy: policy}))
	if strings.Contains(out.String(), "WARNING") {
		t.Fatalf("a warning with none to give:\n%s", out.String())
	}
}
