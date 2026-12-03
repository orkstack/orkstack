package engine_test

import (
	"context"
	"errors"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// startClient records the one start it is asked for.
type startClient struct {
	client.Client
	options client.StartWorkflowOptions
	args    []any
	started bool
}

func (c *startClient) ExecuteWorkflow(_ context.Context, options client.StartWorkflowOptions, _ any, args ...any) (client.WorkflowRun, error) {
	c.options, c.args, c.started = options, args, true
	return nil, nil
}

// A sealed run is started with each of its four arguments sealed for its
// own run id under its tree's key, its memo carrying the wrapped key, and,
// where the cluster indexes it, the engines' key id the wrap was made with.
// Its plan says so; a start whose plan and key disagree starts nothing.
func TestStartSealedRunExecution_SealsTheStartAndStampsTheKey(t *testing.T) {
	ctx := context.Background()
	const runID = "ork-sealed"
	s := newSealedRun(t, runID)
	tree := s.scope
	plan := defaultPlan()
	plan.PayloadKey = &engine.PayloadKeyPlan{Format: 1, DataKeyID: s.memo.DataKeyID, EngineKeyID: s.memo.EngineKeyID, Indexed: true}
	wf := compile(t, linearDocument)

	fake := &startClient{}
	_, err := engine.NewTemporalStarter(fake, "").StartSealedRunExecution(ctx, runID, wf, payload(t, nil), plan, engine.SealedStart{Scope: tree, Memo: s.memo})
	must.OK(t, err)
	if len(fake.args) != 4 {
		t.Fatalf("started with %d arguments, want the run's four", len(fake.args))
	}
	dc := payloadcrypt.NewConverter(engine.DataConverter(), s.keys)
	for i, arg := range fake.args {
		p, err := dc.ToPayload(arg)
		must.OK(t, err)
		if !payloadcrypt.IsSealed(p) {
			t.Fatalf("argument %d is started in plaintext", i)
		}
		if _, err := tree.Open(p); err != nil {
			t.Fatalf("argument %d does not open for the run: %v", i, err)
		}
	}
	field, ok := fake.options.Memo[payloadcrypt.MemoField]
	if !ok {
		t.Fatal("the memo carries no wrapped key")
	}
	p, err := dc.ToPayload(field)
	must.OK(t, err)
	memo := &commonpb.Memo{Fields: map[string]*commonpb.Payload{payloadcrypt.MemoField: p}}
	if st := payloadcrypt.RunKeyOf(memo, s.keys, runID, ""); st.Err() != nil || !st.Sealed() {
		t.Fatalf("the started memo does not give the run its key: %v", st.Err())
	}
	stamped := fake.options.TypedSearchAttributes
	if got, ok := stamped.GetKeyword(task.SearchKeyOrkflowPayloadEngineKey); !ok || got != s.memo.EngineKeyID {
		t.Fatalf("payload engine key attribute = %q, %t; want %q", got, ok, s.memo.EngineKeyID)
	}

	for _, tc := range []struct {
		name string
		plan func() engine.RunPlan
	}{
		{"a plan that says nothing of its key", func() engine.RunPlan { return defaultPlan() }},
		{"another data key", func() engine.RunPlan {
			p := defaultPlan()
			p.PayloadKey = &engine.PayloadKeyPlan{Format: 1, DataKeyID: "pk_other", EngineKeyID: s.memo.EngineKeyID}
			return p
		}},
		{"another engines' key", func() engine.RunPlan {
			p := defaultPlan()
			p.PayloadKey = &engine.PayloadKeyPlan{Format: 1, DataKeyID: s.memo.DataKeyID, EngineKeyID: "0000000000000000"}
			return p
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &startClient{}
			_, err := engine.NewTemporalStarter(fake, "").StartSealedRunExecution(ctx, runID, wf, payload(t, nil), tc.plan(), engine.SealedStart{Scope: tree, Memo: s.memo})
			if !errors.Is(err, engine.ErrSealedStartMismatch) || fake.started {
				t.Fatalf("start = %v, started %t; want ErrSealedStartMismatch and nothing started", err, fake.started)
			}
		})
	}
	t.Run("a sealed plan started in plaintext", func(t *testing.T) {
		fake := &startClient{}
		_, err := engine.NewTemporalStarter(fake, "").StartRunExecution(ctx, runID, wf, payload(t, nil), plan)
		if !errors.Is(err, engine.ErrSealedStartMismatch) || fake.started {
			t.Fatalf("start = %v, started %t; want ErrSealedStartMismatch and nothing started", err, fake.started)
		}
	})
	t.Run("a key of another run", func(t *testing.T) {
		other := newSealedRun(t, "ork-other")
		fake := &startClient{}
		_, err := engine.NewTemporalStarter(fake, "").StartSealedRunExecution(ctx, runID, wf, payload(t, nil), plan, engine.SealedStart{Scope: other.scope, Memo: s.memo})
		if !errors.Is(err, engine.ErrSealedStartMismatch) || fake.started {
			t.Fatalf("start = %v, started %t; want ErrSealedStartMismatch and nothing started", err, fake.started)
		}
	})
}

// A plaintext run's attributes carry no payload key.
func TestRunStartSearchAttributes_APlaintextRunNamesNoPayloadKey(t *testing.T) {
	attrs := temporal.NewSearchAttributes(engine.RunStartSearchAttributes(compile(t, linearDocument), defaultPlan(), true, true)...)
	if got, ok := attrs.GetKeyword(task.SearchKeyOrkflowPayloadEngineKey); ok {
		t.Fatalf("a plaintext run is stamped with payload engine key %q", got)
	}
}
