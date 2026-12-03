package orker

import (
	"errors"
	"testing"

	"connectrpc.com/connect"
	"go.temporal.io/sdk/temporal"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/identity"
)

func unrecordedRefusal(task string) error {
	cerr := connect.NewError(connect.CodeFailedPrecondition,
		errors.New(identity.ReasonRequiredResultNotRecorded+`: task "approve", which this one follows, has no result on record`))
	if task != "" {
		cerr.Meta().Set(unrecordedTaskHeader, task)
	}
	return cerr
}

// TestUnrecordedUpstream_ReachesTheFailureOnlyAsATaskID: the task the engine
// names in a REQUIRED_RESULT_NOT_RECORDED refusal, at the mint and at the
// commit, reaches the attempt's failure detail; a value that is not a task
// id, and the same header on any other refusal, reach nothing.
func TestUnrecordedUpstream_ReachesTheFailureOnlyAsATaskID(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"named", unrecordedRefusal("approve"), "approve"},
		{"none named", unrecordedRefusal(""), ""},
		{"not a task id", unrecordedRefusal("Approve\x1b[2J"), ""},
		{"too long", unrecordedRefusal(longID()), ""},
		{"another refusal", func() error {
			cerr := connect.NewError(connect.CodeFailedPrecondition, errors.New(identity.ReasonNotAdmitted+": no"))
			cerr.Meta().Set(unrecordedTaskHeader, "approve")
			return cerr
		}(), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mint := mapMintAnswer(tc.err, "orker-1")
			if mint.Upstream != tc.want {
				t.Errorf("mint answer names %q, want %q", mint.Upstream, tc.want)
			}
			commit := mapCommitAnswer(tc.err, false, "orker-1")
			if commit.Upstream != tc.want {
				t.Errorf("commit answer names %q, want %q", commit.Upstream, tc.want)
			}
			for side, f := range map[string]*Failure{"mint": mint.fail(), "commit": commit.fail()} {
				var app *temporal.ApplicationError
				if !errors.As(f.TemporalError(), &app) {
					t.Fatalf("%s: not an application error: %v", side, f.TemporalError())
				}
				var detail *orkstackv1.ActivityFailureDetail
				if err := app.Details(&detail); err != nil {
					t.Fatal(err)
				}
				if detail.GetUnrecordedUpstream() != tc.want {
					t.Errorf("%s: the failure's detail names %q, want %q", side, detail.GetUnrecordedUpstream(), tc.want)
				}
			}
		})
	}
}

func longID() string {
	b := make([]byte, 201)
	for i := range b {
		b[i] = 'a'
	}
	return string(b)
}
