package engine_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// signalKeys answers RunKeyFor as the engine's RunKeys would: a key, or a
// refusal. A test double for answers the cluster gives only to a run in a
// given state (sealed, plain, keyless, gone) or not at all.
type signalKeys struct {
	key   *payloadcrypt.Key
	err   error
	asked []string
}

func (k *signalKeys) RunKeyFor(_ context.Context, c payloadcrypt.Context) (engine.RunKeyHeld, error) {
	k.asked = append(k.asked, c.ID)
	if k.err != nil {
		return engine.RunKeyHeld{}, k.err
	}
	return engine.RunKeyHeld{Key: k.key}, nil
}

// signalSealClient records what SignalAwait (SignalWorkflow) and SignalPause
// (the service's SignalWorkflowExecution) send.
type signalSealClient struct {
	client.Client
	service   *pauseService
	signalled []any
}

func (c *signalSealClient) SignalWorkflow(_ context.Context, _, _, _ string, arg any) error {
	c.signalled = append(c.signalled, arg)
	return nil
}

func (c *signalSealClient) WorkflowService() workflowservice.WorkflowServiceClient { return c.service }

// sent is each payload the starter handed the cluster: an await's argument
// as the client's converter writes it, then a pause request's input.
func (c *signalSealClient) sent(t *testing.T) []*commonpb.Payload {
	t.Helper()
	var out []*commonpb.Payload
	for _, arg := range c.signalled {
		p, err := engine.DataConverter().ToPayload(arg)
		must.OKf(t, err, "encode the await signal")
		out = append(out, p)
	}
	for _, request := range c.service.requests {
		out = append(out, request.GetInput().GetPayloads()...)
	}
	return out
}

// What the API signals a run (an await's resolution, a pause request) is
// sealed under the run's key when the run is encrypted, plain when it is
// not, and never sent when its key cannot be had: a signal of an encrypted
// run never reaches the cluster in plaintext.
func TestTemporalStarter_SignalsAreSealedForAnEncryptedRun(t *testing.T) {
	key, err := payloadcrypt.NewKey(bytes.Repeat([]byte{3}, payloadcrypt.KeySize))
	must.OK(t, err)
	const runID = "ork-sealed"
	scope := payloadcrypt.NewScope(key, payloadcrypt.RunContext(runID))
	await := &orkstackv1.AwaitSignal{TaskId: "approve", ValuesJson: []byte(`{"said":"` + engine.Canary + `"}`),
		Reason: engine.Canary, Principal: "user:ada"}
	pause := &orkstackv1.RunPauseSignal{Format: 1, Pause: true, Principal: "user:ada", Reason: engine.Canary,
		TimeoutSeconds: 3600, RequestId: "req-1"}
	reader := engine.NewDataConverter(nil).WithReaderKeys(func(context.Context, payloadcrypt.Context) (*payloadcrypt.Key, error) {
		return key, nil
	})

	for _, tc := range []struct {
		name   string
		keys   *signalKeys
		sealed bool
		// refused: nothing is sent; ended: the refusal is ErrRunEnded.
		refused, ended bool
	}{
		{name: "encrypted run", keys: &signalKeys{key: key}, sealed: true},
		{name: "unencrypted run", keys: &signalKeys{err: fmt.Errorf("%w: %w: run %s", payloadcrypt.ErrKeyless, engine.ErrRunNotEncrypted, runID)}},
		{name: "engine lacks the run's engine key", keys: &signalKeys{err: payloadcrypt.ErrEngineKeyMissing}, refused: true},
		{name: "keyless run", keys: &signalKeys{err: payloadcrypt.ErrKeyless}, refused: true},
		{name: "cluster unreachable", keys: &signalKeys{err: serviceerror.NewUnavailable("frontend down")}, refused: true},
		{name: "run gone", keys: &signalKeys{err: fmt.Errorf("payload key: describe run %s: %w", runID,
			serviceerror.NewNotFound("workflow not found"))}, refused: true, ended: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &signalSealClient{service: &pauseService{}}
			clock := &cancelClock{}
			starter := engine.NewTemporalStarter(c, "").WithClusterIdentity("ork-main", "engine-a").
				WithCancelClockForTest(clock.bound, clock.wait).WithSignalKeys(tc.keys)
			awaitErr := starter.SignalAwait(context.Background(), runID, proto.Clone(await).(*orkstackv1.AwaitSignal))
			pauseErr := starter.SignalPause(context.Background(), runID, proto.Clone(pause).(*orkstackv1.RunPauseSignal))
			if tc.refused {
				for what, err := range map[string]error{"await": awaitErr, "pause": pauseErr} {
					if err == nil {
						t.Fatalf("%s: sent with no key to seal it", what)
					}
					if errors.Is(err, engine.ErrRunEnded) != tc.ended {
						t.Fatalf("%s: error %v: ErrRunEnded %v, want %v", what, err, errors.Is(err, engine.ErrRunEnded), tc.ended)
					}
				}
				if n := len(c.signalled) + len(c.service.requests); n != 0 {
					t.Fatalf("sent %d signals to a run whose key could not be had", n)
				}
				return
			}
			must.OKf(t, awaitErr, "SignalAwait")
			must.OKf(t, pauseErr, "SignalPause")
			sent := c.sent(t)
			if len(sent) != 2 {
				t.Fatalf("sent %d payloads, want 2", len(sent))
			}
			for i, p := range sent {
				plain := bytes.Contains(p.GetData(), []byte(engine.Canary))
				encoding := string(p.GetMetadata()[payloadcrypt.MetaEncoding])
				if !tc.sealed {
					if !plain {
						t.Fatalf("payload %d of an unencrypted run does not carry its data: %s", i, p)
					}
					continue
				}
				if plain || encoding != payloadcrypt.Encoding {
					t.Fatalf("payload %d of an encrypted run is not sealed (encoding %q): %s", i, encoding, p)
				}
				opened, err := scope.Open(p)
				must.OKf(t, err, "open payload %d with the run's key", i)
				if !bytes.Contains(opened.GetData(), []byte(engine.Canary)) {
					t.Fatalf("payload %d opens to %s, not the signal", i, opened)
				}
			}
			if len(tc.keys.asked) == 0 {
				t.Fatal("the run's key was never asked for")
			}
			var got *orkstackv1.AwaitSignal
			must.OKf(t, reader.FromPayload(sent[0], &got), "decode the await signal as the run does")
			if !proto.Equal(got, await) {
				t.Fatalf("the run reads %v, want %v", got, await)
			}
			var gotPause *orkstackv1.RunPauseSignal
			must.OKf(t, reader.FromPayload(sent[1], &gotPause), "decode the pause request as the run does")
			if !proto.Equal(gotPause, pause) {
				t.Fatalf("the run reads %v, want %v", gotPause, pause)
			}
			if !tc.sealed {
				// A plain run's pause request is the bytes it always was.
				before, err := converter.GetDefaultDataConverter().ToPayload(pause)
				must.OKf(t, err, "encode the pause request as before")
				if !proto.Equal(before, sent[1]) {
					t.Fatalf("a plain run's pause request is %s, was %s", sent[1], before)
				}
			}
		})
	}
}

// describedClient answers Describe with a run's memo, for the RunKeys a
// starter makes when it was given none.
type describedClient struct {
	signalSealClient
	memo *commonpb.Memo
}

func (c *describedClient) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
		Execution: &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: "r1"}, Memo: c.memo}}, nil
}

// A starter given no keys reads each run with none: a plain run is signalled
// plain, and an encrypted one, whose key it cannot open, is refused with
// nothing sent.
func TestTemporalStarter_WithoutKeysRefusesAnEncryptedRun(t *testing.T) {
	const runID = "ork-unkeyed"
	ek, err := payloadcrypt.NewKey(bytes.Repeat([]byte{7}, payloadcrypt.KeySize))
	must.OK(t, err)
	dk, err := payloadcrypt.NewKey(bytes.Repeat([]byte{9}, payloadcrypt.KeySize))
	must.OK(t, err)
	_, field, err := payloadcrypt.NewRunTree(context.Background(), payloadcrypt.NewStaticDataKeys("pk_t", dk), ek, "default", "ns_default", runID)
	must.OK(t, err)
	sealedField, err := engine.DataConverter().ToPayload(field)
	must.OK(t, err)
	for _, tc := range []struct {
		name    string
		memo    *commonpb.Memo
		refused bool
	}{
		{"plain run", &commonpb.Memo{}, false},
		{"encrypted run", &commonpb.Memo{Fields: map[string]*commonpb.Payload{payloadcrypt.MemoField: sealedField}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &describedClient{signalSealClient: signalSealClient{service: &pauseService{}}, memo: tc.memo}
			clock := &cancelClock{}
			starter := engine.NewTemporalStarter(c, "").WithClusterIdentity("ork-main", "engine-a").
				WithCancelClockForTest(clock.bound, clock.wait)
			awaitErr := starter.SignalAwait(context.Background(), runID, &orkstackv1.AwaitSignal{TaskId: "approve", Reason: engine.Canary})
			pauseErr := starter.SignalPause(context.Background(), runID, &orkstackv1.RunPauseSignal{Format: 1, Pause: true,
				Reason: engine.Canary, RequestId: "req-1"})
			sent := len(c.signalled) + len(c.service.requests)
			if !tc.refused {
				must.OKf(t, awaitErr, "SignalAwait")
				must.OKf(t, pauseErr, "SignalPause")
				if sent != 2 {
					t.Fatalf("sent %d signals, want 2", sent)
				}
				return
			}
			for what, err := range map[string]error{"await": awaitErr, "pause": pauseErr} {
				if !errors.Is(err, engine.ErrSignalKeyRefused) || !errors.Is(err, payloadcrypt.ErrEngineKeyMissing) {
					t.Fatalf("%s: error %v, want ErrSignalKeyRefused for a missing engines' key", what, err)
				}
			}
			if sent != 0 {
				t.Fatalf("sent %d signals to an encrypted run with no key", sent)
			}
		})
	}
}
