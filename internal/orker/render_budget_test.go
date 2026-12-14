package orker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orkstack/orkstack/internal/dsl"
)

// A cancel cannot interrupt text/template, so a with: value that loops
// without printing must end on the render's own step budget, cancelled or not.
func TestRenderer_ALoopingTemplateEndsOnItsBudgetWhateverACancelDoes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := testRenderer(nil, nil, nil, nil, nil)
	done := make(chan error, 1)
	go func() {
		_, err := r.render(ctx, map[string]any{"x": "{{range 9223372036854775807}}{{end}}"})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, dsl.ErrRenderBudget) {
			t.Fatalf("err = %v, want ErrRenderBudget", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the render was still running 10s; a cancel cannot reach it: nothing ends it")
	}
}

// Between two strings a cancel is honoured.
func TestRenderer_StopsBetweenStringsOnceCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := testRenderer(nil, nil, nil, nil, nil)
	_, err := r.render(ctx, map[string]any{"x": "{{ 1 }}"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// sh grows a string of quotes fourfold per call, so a chain of it is charged.
func TestRenderer_AChainOfShIsCharged(t *testing.T) {
	r := testRenderer(nil, nil, nil, nil, nil)
	_, err := r.render(context.Background(), map[string]any{
		"x": `{{$x := "'"}}{{range 40}}{{$x = sh $x}}{{end}}{{len $x}}`,
	})
	if !errors.Is(err, dsl.ErrRenderBudget) {
		t.Fatalf("err = %v, want ErrRenderBudget", err)
	}
	if _, err := r.render(context.Background(), map[string]any{"x": `{{ sh "it's" }}`}); err != nil {
		t.Fatalf("a plain sh: %v", err)
	}
}
