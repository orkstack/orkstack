//go:build linux

package orker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/orkstack/orkstack/internal/orker/servicehost"
)

// TestOpenThroughHolder_WaitsForAHolderStillStarting: the runtime answers a
// start before the holder's init has executed, and until it has the kernel
// refuses to open its root (runc keeps it undumpable). Such a refusal is
// asked again, a short bounded while, and an open that then succeeds is the
// answer; one refused throughout is the refusal, with its words; any other
// error is not waited out.
func TestOpenThroughHolder_WaitsForAHolderStillStarting(t *testing.T) {
	refused := fmt.Errorf("servicehost: open the root of 42: %w", unix.EACCES)
	dirOf := func(t *testing.T) *servicehost.AnswerDir {
		fd, err := unix.Open(t.TempDir(), unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		dir, err := servicehost.NewAnswerDir(fd)
		if err != nil {
			t.Fatal(err)
		}
		return dir
	}
	defer func(o func(int, string) (*servicehost.AnswerDir, error), w, s time.Duration) {
		openContainerAnswer, holderReadyWait, holderReadyStep = o, w, s
	}(openContainerAnswer, holderReadyWait, holderReadyStep)
	holderReadyStep = time.Millisecond

	for name, tc := range map[string]struct {
		refusals int
		other    error
		wait     time.Duration
		ok       bool
		calls    int
	}{
		"refused while it starts, then opened": {refusals: 3, wait: time.Second, ok: true, calls: 4},
		"refused throughout":                   {refusals: 1 << 20, wait: 20 * time.Millisecond},
		"another error is not waited out":      {other: errors.New("servicehost: the answer mount is not a memory filesystem"), wait: time.Second, calls: 1},
	} {
		t.Run(name, func(t *testing.T) {
			holderReadyWait = tc.wait
			calls := 0
			openContainerAnswer = func(pid int, path string) (*servicehost.AnswerDir, error) {
				calls++
				switch {
				case tc.other != nil:
					return nil, tc.other
				case calls <= tc.refusals:
					return nil, refused
				}
				return dirOf(t), nil
			}
			dir, err := openThroughHolder(context.Background(), &stateRecorder{}, "c-1")
			if dir != nil {
				_ = dir.Close()
			}
			switch {
			case tc.ok && err != nil:
				t.Fatalf("open = %v", err)
			case !tc.ok && err == nil:
				t.Fatal("opened")
			case !tc.ok && tc.other == nil && !errors.Is(err, unix.EACCES):
				t.Fatalf("open = %v; want the refusal", err)
			case tc.calls != 0 && calls != tc.calls:
				t.Fatalf("asked %d times; want %d", calls, tc.calls)
			case tc.refusals > 1000 && calls < 2:
				t.Fatalf("a refusal was not asked again (%d)", calls)
			}
		})
	}
}
