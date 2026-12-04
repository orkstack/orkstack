package orker

import (
	"context"
	"fmt"
	"io/fs"
	"testing"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
)

// pidOnly is a service networker that knows one container's process, and
// nothing else a reach probe's answer check asks.
type pidOnly struct{ pid int }

func (p pidOnly) CreateServiceNetwork(context.Context, string, map[string]string) (string, error) {
	return "", fmt.Errorf("not asked")
}
func (p pidOnly) RemoveServiceNetwork(context.Context, string) error { return nil }
func (p pidOnly) ContainerAddress(context.Context, ContainerID, string) (string, error) {
	return "", fmt.Errorf("not asked")
}
func (p pidOnly) NetworkGateway(context.Context, string) (string, error) {
	return "", fmt.Errorf("not asked")
}
func (p pidOnly) ContainerPid(context.Context, ContainerID) (int, error) { return p.pid, nil }

// TestReachProbe_AStartingListenerIsNotAMissingAnswer: the probe's listener
// refuses its root for a moment after its start answered (its init has not
// executed yet, and runc keeps it undumpable), which once read as a missing
// answer filesystem and made a loaded host unfit. Opened through
// servicehost.StartingBounds, as OpenContainerAnswer opens, the refusal
// is asked again and the answer filesystem is found.
func TestReachProbe_AStartingListenerIsNotAMissingAnswer(t *testing.T) {
	refusals := 2
	opened := 0
	r := &reachRun{d: &OCIDispatcher{}, sn: pidOnly{pid: 4242}, open: func(ctx context.Context, pid int, path string) (*servicehost.AnswerDir, error) {
		if pid != 4242 || path != servicehost.PathAnswer {
			t.Fatalf("opened pid %d at %q", pid, path)
		}
		return servicehost.StartingBounds().Retry(ctx, func() (*servicehost.AnswerDir, error) {
			opened++
			if refusals > 0 {
				refusals--
				return nil, fmt.Errorf("servicehost: open the root of %d: %w", pid, fs.ErrPermission)
			}
			return servicehost.OpenAnswerDir(t.TempDir())
		})
	}}
	if found := r.openAnswer(t.Context(), "listener"); !found || opened != 3 {
		t.Fatalf("a listener still starting: answer found=%v after %d opens; want found after 3", found, opened)
	}

	// The control: an answer that cannot be opened at all is still missing.
	r.open = func(context.Context, int, string) (*servicehost.AnswerDir, error) { return nil, fs.ErrNotExist }
	if r.openAnswer(t.Context(), "listener") {
		t.Fatal("an answer filesystem that is not there was found")
	}
}
