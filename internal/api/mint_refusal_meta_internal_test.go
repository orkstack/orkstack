package api

import (
	"testing"

	"connectrpc.com/connect"

	"github.com/orkstack/orkstack/internal/identity"
)

// TestMintRefusalError_NamesTheUnrecordedUpstream: a refusal for a result
// not on record names the task in its metadata, where an Orker reads it,
// and no other refusal carries the header.
func TestMintRefusalError_NamesTheUnrecordedUpstream(t *testing.T) {
	named := mintRefusalError(connect.CodeFailedPrecondition, &identity.MintError{Reason: identity.ReasonRequiredResultNotRecorded, Task: "approve"})
	if got := named.Meta().Get("Ork-Unrecorded-Task"); got != "approve" {
		t.Fatalf("the refusal names %q, want approve", got)
	}
	other := mintRefusalError(connect.CodeFailedPrecondition, &identity.MintError{Reason: identity.ReasonNotAdmitted, Task: "approve", EngineBuild: "b1"})
	if got := other.Meta().Get("Ork-Unrecorded-Task"); got != "" {
		t.Fatalf("another refusal names %q", got)
	}
	if got := other.Meta().Get("Ork-Engine-Build"); got != "b1" {
		t.Fatalf("the engine build is %q, want b1", got)
	}
}
