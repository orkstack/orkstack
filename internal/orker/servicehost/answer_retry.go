package servicehost

import (
	"context"
	"errors"
	"io/fs"
	"time"
)

// Starting is how long, and how often, a container that refuses its root is
// asked again: Wait bounds it, and the pause starts at Step and doubles to
// StepMax. The runtime answers a start before the container's init has
// executed: runc keeps the process undumpable until its init executes, so
// the kernel refuses the ptrace-read open of /proc/<pid>/root; seen on a
// loaded CI runner, never on a quiet host; a refusal past the bound is the
// refusal (S4's P17c, Train S).
type Starting struct {
	Wait, Step, StepMax time.Duration
}

// StartingBounds is what every opener of a container just started asks
// again within: an instance's answer filesystem, a reach probe's listener's
// and a provider's answer holder's (OpenContainerAnswer, and the provider's
// openStartedHolder in internal/orker). One set, so a change reaches all; a
// copy each call, so no caller can change it for the others.
func StartingBounds() Starting {
	return Starting{Wait: 10 * time.Second, Step: 5 * time.Millisecond, StepMax: 250 * time.Millisecond}
}

// Retry runs open, and again while it is refused for want of permission,
// within b.Wait: the refusal a container whose init has not yet executed
// gives. Any other error, a success, or ctx ending ends it at once.
func (b Starting) Retry(ctx context.Context, open func() (*AnswerDir, error)) (*AnswerDir, error) {
	deadline := time.Now().Add(b.Wait)
	step := b.Step
	for {
		dir, err := open()
		if err == nil || !errors.Is(err, fs.ErrPermission) || !time.Now().Add(step).Before(deadline) {
			return dir, err
		}
		t := time.NewTimer(step)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, errors.Join(err, ctx.Err())
		case <-t.C:
		}
		step = min(2*step, b.StepMax)
	}
}
