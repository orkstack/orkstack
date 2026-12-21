package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"go.temporal.io/api/serviceerror"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/evidence"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The error text a client may see never names a cluster, a store or an
// internal workflow id: each door logs the raw error and answers with its own
// fixed sentence, code and guidance.
const (
	leakAddress  = "dial tcp 10.0.0.5:7233: connection refused"
	leakStoreURL = "https://s3.us-east-1.amazonaws.com/secret-bucket/metadata/x?X-Amz-Signature=abc"
	leakWorkflow = "workflow id ork-secret-workflow"
)

var redactionLeaks = []string{"10.0.0.5", "secret-bucket", "s3://", "https://", "ork-secret-workflow"}

var errRedaction = fmt.Errorf("%s: %s: %s", leakAddress, leakStoreURL, leakWorkflow)

// leakReader is a run reader whose one read fails with the fault the test
// selected. It embeds the interface so only the methods a door reads need be
// given.
type leakReader struct {
	engine.RunReader
	startErr      error
	getErr        error
	definitionErr error
}

func (r leakReader) RunStart(context.Context, string) (*engine.RunStartRecord, error) {
	if r.startErr != nil {
		return nil, r.startErr
	}
	return &engine.RunStartRecord{Orkflow: &orkstackv1.Orkflow{Name: "flow", Version: "1", Namespace: "default"}}, nil
}

func (r leakReader) GetRun(context.Context, string) (*orkstackv1.Run, error) {
	if r.getErr != nil {
		return nil, r.getErr
	}
	return nil, engine.ErrRunNotFound
}

func (r leakReader) RunDefinition(context.Context, string, *engine.RunStartRecord) (*orkstackv1.Orkflow, error) {
	if r.definitionErr != nil {
		return nil, r.definitionErr
	}
	return &orkstackv1.Orkflow{Name: "flow", Version: "1"}, nil
}

func (r leakReader) FirstStart(context.Context, string) (engine.FirstStartRead, error) {
	return engine.FirstStartRead{}, nil
}

// leakArchive is a run archive whose read fails with the fault the test
// selected. Its CleanupState and ObjectReferences make it an
// ObjectReferenceReader, as the retirement check asks.
type leakArchive struct {
	RunArchive
	loadErr    error
	cleanupErr error
}

func (a leakArchive) LoadRun(context.Context, string) (*orkstackv1.Run, error) {
	if a.loadErr != nil {
		return nil, a.loadErr
	}
	return nil, artifacts.ErrNotFound
}

func (a leakArchive) CleanupState(context.Context, string) (artifacts.RunCleanupState, error) {
	if a.cleanupErr != nil {
		return artifacts.RunCleanupState{}, a.cleanupErr
	}
	return artifacts.RunCleanupState{}, artifacts.ErrNotFound
}

func (a leakArchive) ObjectReferences(context.Context, string) ([]string, error) { return nil, nil }

// leakRouter is a namespace router whose Locate fails as the test says.
type leakRouter struct {
	binding engine.Binding
	err     error
}

func (r leakRouter) For(string) (engine.Binding, error) { return r.binding, nil }
func (r leakRouter) Locate(context.Context, string) (engine.Binding, error) {
	if r.err != nil {
		return engine.Binding{}, r.err
	}
	return r.binding, nil
}

// peekReadFailure runs one key-read failure classification, as the peek's
// read of the claim head does.
func peekReadFailure(t *testing.T, err error) error {
	t.Helper()
	s := quietService(Config{})
	answer, transient := s.keyReadFailure(context.Background(), "head", "k-1", err)
	if answer != nil {
		return answer
	}
	return transient
}

// leakRecords is an engine that keeps records, for a door that fails before
// reading one.
type leakRecords struct{ RecordedResults }

// testHeadCaps is a capability guard whose live engine fleet lacks no
// claim-head capability, for unit tests of the keyed entry paths.
type testHeadCaps struct{}

func (testHeadCaps) MissingEngineCapability(context.Context, string) ([]string, error) {
	return nil, nil
}
func (testHeadCaps) MissingCapability(context.Context, string, engine.CapabilityScope) ([]string, error) {
	return nil, nil
}

func quietService(cfg Config) *Service {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return NewService(cfg)
}

// assertRedacted holds err to the door's code, its required words, and no
// deployment or workflow address.
func assertRedacted(t *testing.T, err error, wantCode connect.Code, wantText ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want a refusal")
	}
	if got := connect.CodeOf(err); got != wantCode {
		t.Fatalf("code = %v (%v), want %v", got, err, wantCode)
	}
	text := err.Error()
	for _, leak := range redactionLeaks {
		if strings.Contains(text, leak) {
			t.Fatalf("reply names %q: %v", leak, err)
		}
	}
	for _, want := range wantText {
		if !strings.Contains(text, want) {
			t.Fatalf("reply %q does not say %q", text, want)
		}
	}
}

// TestErrors_NoReplyNamesAClusterOrStoreAddress: every door in the redacted
// set keeps its Connect code and guidance, and none carries a cluster
// address, an S3 URL or an internal workflow id into its reply.
func TestErrors_NoReplyNamesAClusterOrStoreAddress(t *testing.T) {
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	t.Cleanup(func() { slog.SetDefault(previous) })
	ctx := context.Background()
	run := &orkstackv1.Run{Id: "ork-1", Namespace: "default"}

	t.Run("redacted itself", func(t *testing.T) {
		err := redacted(connect.CodeInternal,
			`idempotency key "k" could not be read`, "submit again under the same key", errRedaction)
		assertRedacted(t, err, connect.CodeInternal, `idempotency key "k" could not be read; submit again under the same key`)
		var ce *connect.Error
		if !errors.As(err, &ce) || ce.Message() != `idempotency key "k" could not be read; submit again under the same key` {
			t.Fatalf("Connect message = %q, want only the safe sentence", ce.Message())
		}
		if !errors.Is(err, errRedaction) {
			t.Fatal("the cause is not kept for errors.Is")
		}
	})

	t.Run("the raw error is logged at Warn", func(t *testing.T) {
		var logs bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		t.Cleanup(func() { slog.SetDefault(previous) })
		err := redacted(connect.CodeUnavailable, `run "ork-1" could not be read`, "try again", errRedaction)
		assertRedacted(t, err, connect.CodeUnavailable)
		for _, raw := range []string{"10.0.0.5", "secret-bucket", "ork-secret-workflow", "WARN"} {
			if !strings.Contains(logs.String(), raw) {
				t.Fatalf("log %q does not hold the raw %q", logs.String(), raw)
			}
		}
		if !strings.Contains(logs.String(), "ork-1") {
			t.Fatalf("log %q does not name the run", logs.String())
		}
	})

	doors := []struct {
		name     string
		call     func(t *testing.T) error
		wantCode connect.Code
		wantText []string
	}{
		{
			name: "unavailableRead",
			call: func(t *testing.T) error {
				return unavailableRead("k-1", "ork-1", errRedaction)
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`idempotency key "k-1"`, `run "ork-1"`, "submit again under the same key"},
		},
		{
			name: "unavailableRead archive Internal",
			call: func(t *testing.T) error {
				return unavailableRead("k-1", "ork-1",
					redacted(connect.CodeInternal, `run "ork-1" could not be read from the archive`, "try again", errRedaction))
			},
			wantCode: connect.CodeInternal,
			wantText: []string{`idempotency key "k-1"`, `run "ork-1"`, "submit again under the same key"},
		},
		{
			name: "errOtherClaimUnread",
			call: func(t *testing.T) error {
				return errOtherClaimUnread("k-1", errRedaction)
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`idempotency key "k-1"`, "submit again under the same key"},
		},
		{
			name: "claim start refused by the cluster",
			call: func(t *testing.T) error {
				s := quietService(Config{})
				return s.clusterRefused("k-1", "start", errRedaction)
			},
			wantCode: connect.CodeInternal,
			wantText: []string{"CLUSTER_REFUSED", `idempotency key "k-1"`, "submit again under the same key"},
		},
		{
			name: "claim held while attaching",
			call: func(t *testing.T) error {
				return errKeyHeldClaiming("k-1", "attaching")
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{"IDEMPOTENCY_KEY_HELD", `idempotency key "k-1"`, "submit again under the same key"},
		},
		{
			name: "rebind refused by the cluster",
			call: func(t *testing.T) error {
				s := quietService(Config{})
				return s.clusterRefused("k-1", "rebind", errRedaction)
			},
			wantCode: connect.CodeInternal,
			wantText: []string{"CLUSTER_REFUSED", `idempotency key "k-1"`, "submit again under the same key"},
		},
		{
			name: "peek head read 403",
			call: func(t *testing.T) error {
				return peekReadFailure(t, fmt.Errorf("get: %w", s3Status(http.StatusForbidden)))
			},
			wantCode: connect.CodeInternal,
			wantText: []string{"STORE_REFUSED", `idempotency key "k-1" could not be read`, "submit again under the same key"},
		},
		{
			name: "peek head read missing bucket",
			call: func(t *testing.T) error {
				return peekReadFailure(t, fmt.Errorf("get: %w", s3Status(http.StatusNotFound)))
			},
			wantCode: connect.CodeInternal,
			wantText: []string{"STORE_REFUSED", "submit again under the same key"},
		},
		{
			name: "peek head read cluster PermissionDenied",
			call: func(t *testing.T) error {
				return peekReadFailure(t, outage(serviceerror.NewPermissionDenied(errRedaction.Error(), "")))
			},
			wantCode: connect.CodeInternal,
			wantText: []string{"CLUSTER_REFUSED", "submit again under the same key"},
		},
		{
			name: "peek invalid continuation object",
			call: func(t *testing.T) error {
				return peekReadFailure(t, fmt.Errorf("%s: %w", errRedaction, engine.ErrContinuationObjectInvalid))
			},
			wantCode: connect.CodeInternal,
			wantText: []string{engine.RunStateUnreadableCode, "submit again under the same key"},
		},
		{
			name: "peek undecodable archive",
			call: func(t *testing.T) error {
				return peekReadFailure(t, fmt.Errorf("%s: %w", errRedaction, engine.ErrRunRecordUndecodable))
			},
			wantCode: connect.CodeInternal,
			wantText: []string{engine.RunStateUnreadableCode, "submit again under the same key"},
		},
		{
			name: "peek head decode",
			call: func(t *testing.T) error {
				return peekReadFailure(t, fmt.Errorf("%s: %w", errRedaction, engine.ErrClaimUndecodable))
			},
			wantCode: connect.CodeInternal,
			wantText: []string{`idempotency key "k-1" could not be read`, "submit again under the same key"},
		},
		{
			name: "peek wait refused later with an address",
			call: func(t *testing.T) error {
				peekErr := redacted(connect.CodeUnavailable,
					`idempotency key "k-1" could not be read`, "submit again under the same key", errRedaction)
				later := connect.NewError(connect.CodeFailedPrecondition,
					refused(refusalPause, "ORKFLOW_NOT_FOUND", errRedaction))
				return foldPeekRefusal(peekErr, later)
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`idempotency key "k-1" could not be read`, "submit again under the same key",
				"it would also be refused now", "ORKFLOW_NOT_FOUND"},
		},
		{
			name: "runFactsIn reader",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{startErr: errRedaction}})
				_, err := s.runFactsIn(ctx, "ork-1", "default")
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`run "ork-1" could not be read`, "try again"},
		},
		{
			name: "runFactsIn archive",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{startErr: engine.ErrRunNotFound}, Archive: leakArchive{loadErr: errRedaction}})
				_, err := s.runFactsIn(ctx, "ork-1", "default")
				return err
			},
			wantCode: connect.CodeInternal,
			wantText: []string{`run "ork-1" could not be read from the archive`, "try again"},
		},
		{
			name: "LookupRun reader",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{getErr: errRedaction}})
				_, err := s.LookupRun(ctx, "ork-1")
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`run "ork-1" could not be read`, "try again"},
		},
		{
			name: "LookupRun archive",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{getErr: engine.ErrRunNotFound}, Archive: leakArchive{loadErr: errRedaction}})
				_, err := s.LookupRun(ctx, "ork-1")
				return err
			},
			wantCode: connect.CodeInternal,
			wantText: []string{`run "ork-1" could not be read from the archive`, "try again"},
		},
		{
			name: "locate",
			call: func(t *testing.T) error {
				s := quietService(Config{Router: leakRouter{err: errRedaction}})
				_, err := s.locate(ctx, "ork-1")
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`run "ork-1" could not be located`, "try again"},
		},
		{
			name: "locate no cluster",
			call: func(t *testing.T) error {
				s := quietService(Config{Router: leakRouter{err: fmt.Errorf("%s: %w", errRedaction, engine.ErrRunNotLocated)}})
				_, err := s.locate(ctx, "ork-1")
				return err
			},
			wantCode: connect.CodeNotFound,
			wantText: []string{"no cluster holds this run"},
		},
		{
			name: "recorded_results listWithoutRecords start",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{startErr: errRedaction}})
				_, err := s.listWithoutRecords(ctx, run)
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`the start of run "ork-1" could not be read`, "try again"},
		},
		{
			name: "recorded_results recordedRunOf start",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{startErr: errRedaction}})
				s.recordedResults = leakRecords{}
				_, err := s.recordedRunOf(ctx, run)
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`the start of run "ork-1" could not be read`, "try again"},
		},
		{
			name: "evidence records-less start",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{startErr: errRedaction}})
				e := &evidenceExport{s: s, small: map[string][]byte{}, runID: "ork-1"}
				withAwait := &orkstackv1.Run{Id: "ork-1", Namespace: "default", TaskRuns: []*orkstackv1.TaskRun{{
					TaskId: "gate", Status: orkstackv1.Status_STATUS_SUCCEEDED, Await: &orkstackv1.TaskAwait{}}}}
				return e.records(ctx, &evidence.Manifest{}, withAwait, &orkstackv1.ExportRunEvidenceRequest{})
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`the start of run "ork-1" could not be read`, "try again"},
		},
		{
			name: "attempts retirement record",
			call: func(t *testing.T) error {
				s := quietService(Config{Archive: leakArchive{cleanupErr: errRedaction}})
				_, err := s.retired(ctx, "ork-1")
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`the retirement record of run "ork-1" could not be read`, "try again"},
		},
		{
			name: "attempts cluster retired",
			call: func(t *testing.T) error {
				s := quietService(Config{Reader: leakReader{startErr: errRedaction}})
				_, err := s.executionRetired(ctx, "ork-1")
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`whether run "ork-1" was retired could not be asked`, "try again"},
		},
		{
			name: "attempts locate",
			call: func(t *testing.T) error {
				s := quietService(Config{Router: leakRouter{err: errRedaction}})
				_, err := s.executionRetired(ctx, "ork-1")
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`the cluster of run "ork-1" could not be located`, "try again"},
		},
		{
			name: "awaits start",
			call: func(t *testing.T) error {
				_, err := awaitStartOf(ctx, engine.Binding{Reader: leakReader{startErr: errRedaction}}, "ork-1")
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`the start of run "ork-1" could not be read`, "try again"},
		},
		{
			name: "awaits definition",
			call: func(t *testing.T) error {
				_, err := resolvedStart(ctx, engine.Binding{Reader: leakReader{definitionErr: errRedaction}}, "ork-1",
					&engine.RunStartRecord{ByReference: true})
				return err
			},
			wantCode: connect.CodeUnavailable,
			wantText: []string{`the definition of run "ork-1" could not be read`, "try again"},
		},
		{
			name: "resume history read",
			call: func(t *testing.T) error {
				s := quietService(Config{})
				err := s.historyReadError(ctx, "ork-1", errRedaction)
				if err == nil {
					t.Fatal("historyReadError = nil")
				}
				if _, ok := errors.AsType[*resumeRefusal](err); !ok {
					t.Fatalf("historyReadError = %T, want a resume refusal", err)
				}
				return err
			},
			// A resume refusal is not a Connect error: resumeError wraps it in
			// FailedPrecondition with its detail; the message stays safe.
			wantCode: connect.CodeUnknown,
			wantText: []string{`run ork-1 can't be read right now; try again shortly`},
		},
	}
	for _, door := range doors {
		t.Run(door.name, func(t *testing.T) {
			assertRedacted(t, door.call(t), door.wantCode, door.wantText...)
		})
	}

	t.Run("callback door", func(t *testing.T) {
		s := quietService(Config{Reader: leakReader{startErr: errRedaction}})
		req := httptest.NewRequest(http.MethodPost, "/v1/runs/ork-1/awaits/gate", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer nope")
		w := httptest.NewRecorder()
		NewAwaitHandler(s).ServeHTTP(w, req)
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, body %s", w.Code, w.Body.String())
		}
		body := w.Body.String()
		for _, leak := range redactionLeaks {
			if strings.Contains(body, leak) {
				t.Fatalf("callback body names %q: %s", leak, body)
			}
		}
		if !strings.Contains(body, "the run could not be read; try again") {
			t.Fatalf("callback body = %s, want its fixed unavailable words", body)
		}
	})

	t.Run("classification is unchanged", func(t *testing.T) {
		storeRefused := redacted(connect.CodeInternal, "idempotency key k could not be read", "submit again under the same key",
			fmt.Errorf("get: %w", s3Status(http.StatusForbidden)))
		if got := outageVerdict(storeRefused); got != uncertainOf(codeStoreRefused) {
			t.Fatalf("outageVerdict(redacted 403) = %+v, want STORE_REFUSED", got)
		}
		marked := redacted(connect.CodeInternal, "idempotency key k could not be read", "submit again under the same key",
			outage(fmt.Errorf("get: %w", s3Status(http.StatusForbidden))))
		if got := classifyRefusal(marked); got != uncertainOf(codeStoreRefused) {
			t.Fatalf("classifyRefusal(redacted outage 403) = %+v, want STORE_REFUSED", got)
		}
		timedOut := redacted(connect.CodeUnavailable, `run "ork-1" could not be read`, "try again", context.DeadlineExceeded)
		if got := outageVerdict(timedOut); got != waits(waitTimeout) {
			t.Fatalf("outageVerdict(redacted timeout) = %+v, want timeout", got)
		}
		if got := classifyRefusal(timedOut); got != waits(waitTimeout) {
			t.Fatalf("classifyRefusal(redacted timeout) = %+v, want timeout", got)
		}
		undecodable := redacted(connect.CodeUnavailable, "the start of run could not be read", "try again",
			fmt.Errorf("decode: %w", engine.ErrRunRecordUndecodable))
		if !errors.Is(undecodable, engine.ErrRunRecordUndecodable) {
			t.Fatal("the redacted error no longer matches ErrRunRecordUndecodable")
		}
	})
}
