package servicehost

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"testing"
	"time"
)

// TestStartingRetry: a refusal for want of permission, what a container
// still starting gives, is asked again until it clears, and is the refusal
// once the bound has passed or the caller's context ends; any other error
// ends it at the first answer.
func TestStartingRetry(t *testing.T) {
	b := Starting{Wait: 200 * time.Millisecond, Step: time.Millisecond, StepMax: 10 * time.Millisecond}
	refused := fmt.Errorf("servicehost: open the root of 7: %w", fs.ErrPermission)
	opened := &AnswerDir{}

	calls := 0
	dir, err := b.Retry(t.Context(), func() (*AnswerDir, error) {
		if calls++; calls < 3 {
			return nil, refused
		}
		return opened, nil
	})
	if err != nil || dir != opened || calls != 3 {
		t.Fatalf("a container that finished starting: %v, %v after %d asks; want its answer after 3", dir, err, calls)
	}

	calls = 0
	began := time.Now()
	if _, err := b.Retry(t.Context(), func() (*AnswerDir, error) { calls++; return nil, refused }); !errors.Is(err, fs.ErrPermission) || calls < 2 {
		t.Fatalf("a refusal past the bound: %v after %d asks; want the refusal, asked again first", err, calls)
	}
	if d := time.Since(began); d > 2*time.Second {
		t.Fatalf("a refusal held the open for %s, past its bound", d)
	}

	calls = 0
	if _, err := b.Retry(t.Context(), func() (*AnswerDir, error) { calls++; return nil, fs.ErrNotExist }); !errors.Is(err, fs.ErrNotExist) || calls != 1 {
		t.Fatalf("another error: %v after %d asks; want it at once", err, calls)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	calls = 0
	if _, err := (Starting{Wait: 2 * time.Hour, Step: time.Hour, StepMax: time.Hour}).Retry(ctx, func() (*AnswerDir, error) { calls++; return nil, refused }); !errors.Is(err, context.Canceled) || !errors.Is(err, fs.ErrPermission) || calls != 1 {
		t.Fatalf("a cancelled wait: %v after %d asks; want the refusal and the cancel at once", err, calls)
	}
}
