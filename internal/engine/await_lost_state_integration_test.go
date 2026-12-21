//go:build integration

package engine_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/task"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// recordedStartStarter is the API's RunStarter for a stack whose runs keep
// their results in the engine's records. SubmitRun decides no admission for
// a definition that holds no identity, so this wrapper writes the run's
// admission and pins plan.Identity before starting it; everything it writes
// is the record format the doors read.
type recordedStartStarter struct {
	*engine.TemporalStarter
	records *artifacts.RecordStore
}

func (r *recordedStartStarter) StartRun(
	ctx context.Context,
	runID string,
	wf *orkstackv1.Orkflow,
	input *orkstackv1.Payload,
	plan engine.RunPlan,
) error {
	_, err := r.StartRunExecution(ctx, runID, wf, input, plan)
	return err
}

func (r *recordedStartStarter) StartRunExecution(
	ctx context.Context,
	runID string,
	wf *orkstackv1.Orkflow,
	input *orkstackv1.Payload,
	plan engine.RunPlan,
) (string, error) {
	sha, adm, err := r.admit(ctx, runID, wf)
	if err != nil {
		return "", err
	}
	budget := engine.DefaultRecordBudget
	plan.Identity = &engine.IdentityPlan{
		AdmissionSHA256:    sha,
		Issuer:             adm.Issuer,
		TokenTTLSeconds:    adm.TokenTTL,
		SpecVersion:        uint32(adm.SpecVersion),
		AttemptsExtra:      adm.AttemptsExtra,
		CommitWaitSeconds:  adm.CommitWait,
		ValueRecords:       adm.ValueRecords,
		RecordBudget:       &budget,
		ResolutionsPerPass: engine.DefaultResolutionsPerPass,
		NonesPerAwait:      engine.DefaultNonesPerAwait,
	}
	return r.TemporalStarter.StartRunExecution(ctx, runID, wf, input, plan)
}

func (r *recordedStartStarter) admit(ctx context.Context, runID string, wf *orkstackv1.Orkflow) (string, artifacts.Admission, error) {
	digest := strings.TrimPrefix(wf.GetDefinitionDigest(), "sha256:")
	if len(digest) != 64 {
		full, err := dsl.DefinitionDigest(wf)
		if err != nil {
			return "", artifacts.Admission{}, err
		}
		digest = strings.TrimPrefix(full, "sha256:")
	}
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return "", artifacts.Admission{}, err
	}
	adm := artifacts.Admission{
		Version:          1,
		RunID:            runID,
		Namespace:        artifacts.ResolveNamespace(wf.GetNamespace()),
		Orkflow:          wf.GetName(),
		OrkflowVersion:   wf.GetVersion(),
		DefinitionDigest: digest,
		Starter:          artifacts.Starter{Kind: artifacts.StarterEngine},
		Origin:           artifacts.AdmittedOrigin{Kind: "submit"},
		Nonce:            hex.EncodeToString(nonce),
		AdmittedAt:       time.Now().UTC(),
		EngineBuild:      "await-integration",
		SubjectFormat:    artifacts.SubjectFormatOrk,
		SpecVersion:      int(task.IdentitySpecVersion),
		ValueRecords:     artifacts.RecordFormat,
		CommitWait:       120,
		TokenTTL:         3600,
		Tasks:            map[string]artifacts.AdmittedTask{},
	}
	sha, _, err := r.records.WriteAdmission(ctx, adm)
	if err != nil {
		return "", artifacts.Admission{}, fmt.Errorf("write admission for run %s: %w", runID, err)
	}
	return sha, adm, nil
}

// lostStateAwaitDocument is a run declaring more rows than an overlay's floor:
// one await, and dependents that wait on it so its awaiting state differs from
// the first snapshot in one row only.
func lostStateAwaitDocument(name string, dependents int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "apiVersion: orkstack/v1\nkind: Orkflow\nname: %s\nversion: \"1.0.0\"\ntasks:\n", name)
	b.WriteString("  - id: gate\n    await: {timeout_seconds: 3600}\n")
	for i := range dependents {
		fmt.Fprintf(&b, "  - id: t%d\n    uses: shell\n    needs: [gate]\n    with: {op: exec, command: [echo, ok]}\n", i)
	}
	return b.String()
}

// lostStateHandlerDocument is the same shape on a failing run: its tasks
// succeed, a task that needs them all fails, and a failure handler that is an
// await waits to be resolved.
func lostStateHandlerDocument(name string, workers int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "apiVersion: orkstack/v1\nkind: Orkflow\nname: %s\nversion: \"1.0.0\"\ntasks:\n", name)
	needs := make([]string, 0, workers)
	for i := range workers {
		fmt.Fprintf(&b, "  - id: t%d\n    uses: shell\n    with: {op: exec, command: [echo, ok]}\n", i)
		needs = append(needs, fmt.Sprintf("t%d", i))
	}
	fmt.Fprintf(&b, "  - id: fails\n    uses: shell\n    needs: [%s]\n    with: {op: exec, command: [echo, fail]}\n", strings.Join(needs, ", "))
	b.WriteString("  - id: handler\n    needs: [fails]\n    join: any_failed\n    await: {timeout_seconds: 3600}\n")
	return b.String()
}

func (s *awaitStack) getRun(runID string) (*orkstackv1.Run, error) {
	resp, err := s.runs().GetRun(s.ctx, connect.NewRequest(&orkstackv1.GetRunRequest{RunId: runID}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetRun(), nil
}

func (s *awaitStack) resolveAwait(runID, taskID, values string) (*orkstackv1.ResolveAwaitResponse, error) {
	req := connect.NewRequest(&orkstackv1.ResolveAwaitRequest{RunId: runID, TaskId: taskID, ValuesJson: values})
	req.Header().Set(api.AuditPrincipalHeader, "alice")
	resp, err := s.runs().ResolveAwait(s.ctx, req)
	if resp == nil {
		return nil, err
	}
	return resp.Msg, err
}

func (s *awaitStack) waitRunStatus(runID string, want orkstackv1.Status) *orkstackv1.Run {
	s.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	var last *orkstackv1.Run
	var lastErr error
	for {
		run, err := s.getRun(runID)
		if err == nil {
			last = run
			if run.GetStatus() == want {
				return run
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("run %s never reached %v (last %v, err %v)", runID, want, last, lastErr)
		}
		<-tick.C
	}
}

func (s *awaitStack) waitNoReadLosses(runID string) *orkstackv1.Run {
	s.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	var last *orkstackv1.Run
	var lastErr error
	for {
		run, err := s.getRun(runID)
		if err == nil {
			last = run
			if len(run.GetReadLosses()) == 0 {
				return run
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("run %s still shows read_losses %v (last %v, err %v)", runID, last.GetReadLosses(), last, lastErr)
		}
		<-tick.C
	}
}

func (s *awaitStack) assertDegraded(runID string) *orkstackv1.Run {
	s.t.Helper()
	run, err := s.getRun(runID)
	must.OKf(s.t, err, "GetRun %s after losing its snapshots", runID)
	if len(run.GetReadLosses()) == 0 {
		s.t.Fatalf("GetRun of run %s shows no read_losses after its state was deleted", runID)
	}
	if len(run.GetTaskRuns()) != 0 {
		s.t.Fatalf("GetRun of run %s still shows %d task rows after its newest snapshot and base were deleted", runID, len(run.GetTaskRuns()))
	}
	return run
}

// resolveAwaitSignals counts the resolution Signals the cluster holds for run.
func (s *awaitStack) resolveAwaitSignals(runID string) int {
	s.t.Helper()
	iter := s.client.GetWorkflowHistory(s.ctx, runID, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	n := 0
	for iter.HasNext() {
		ev, err := iter.Next()
		must.OKf(s.t, err, "read history of run %s", runID)
		if attrs := ev.GetWorkflowExecutionSignaledEventAttributes(); attrs != nil && attrs.GetSignalName() == engine.ResolveAwaitSignal {
			n++
		}
	}
	return n
}

func requireAwaitUnreadable(t *testing.T, err error, wants ...string) string {
	t.Helper()
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("ResolveAwait error = %v (code %v), want Unavailable", err, connect.CodeOf(err))
	}
	var ce *connect.Error
	if !errors.As(err, &ce) {
		t.Fatalf("ResolveAwait error %v is not a Connect error", err)
	}
	msg := ce.Message()
	if !strings.HasPrefix(msg, "RUN_TASKS_UNREADABLE: ") {
		t.Fatalf("ResolveAwait message = %q, want the RUN_TASKS_UNREADABLE prefix", msg)
	}
	for _, want := range wants {
		if !strings.Contains(msg, want) {
			t.Fatalf("ResolveAwait message %q lacks %q", msg, want)
		}
	}
	return msg
}

type snapshotListing struct {
	key     string
	seq     int64
	overlay bool
}

// deleteBaseAndNewestSnapshot deletes the newest snapshot object of run and
// the full snapshot its overlay names (or, for a newest full snapshot, the
// full base the prior overlays name). What remains cannot be read back: the
// newest object is gone and its fallback names the base that is gone too.
func (s *awaitStack) deleteBaseAndNewestSnapshot(run *orkstackv1.Run) {
	s.t.Helper()
	raw, err := s3bucket.Client(s.ctx, s.cfg)
	must.OKf(s.t, err, "open object-store client")
	prefix, err := artifacts.RunSnapshotPrefix(artifacts.ResolveNamespace(run.GetNamespace()), run.GetId())
	must.OKf(s.t, err, "snapshot prefix of run %s", run.GetId())

	var keys []string
	var token *string
	for {
		page, err := raw.ListObjectsV2(s.ctx, &s3.ListObjectsV2Input{
			Bucket: aws.String(s.cfg.S3Bucket), Prefix: aws.String(prefix), ContinuationToken: token,
		})
		must.OKf(s.t, err, "list snapshots of run %s", run.GetId())
		for _, o := range page.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
		if !aws.ToBool(page.IsTruncated) {
			break
		}
		token = page.NextContinuationToken
	}
	var snaps []snapshotListing
	for _, key := range keys {
		leaf := strings.TrimPrefix(key, prefix)
		var item snapshotListing
		switch {
		case strings.HasSuffix(leaf, ".pb"):
			item.key, item.overlay = key, false
			item.seq, err = strconv.ParseInt(strings.TrimSuffix(leaf, ".pb"), 10, 64)
		case strings.HasSuffix(leaf, ".ovl"):
			item.key, item.overlay = key, true
			item.seq, err = strconv.ParseInt(strings.TrimSuffix(leaf, ".ovl"), 10, 64)
		default:
			continue
		}
		must.OKf(s.t, err, "parse snapshot key %s", key)
		snaps = append(snaps, item)
	}
	if len(snaps) == 0 {
		s.t.Fatalf("run %s has no snapshot objects under %s", run.GetId(), prefix)
	}
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].seq > snaps[j].seq })
	newest := snaps[0]
	var baseKey string
	if newest.overlay {
		out, err := raw.GetObject(s.ctx, &s3.GetObjectInput{Bucket: aws.String(s.cfg.S3Bucket), Key: aws.String(newest.key)})
		must.OKf(s.t, err, "read newest overlay %s", newest.key)
		data, readErr := io.ReadAll(out.Body)
		_ = out.Body.Close()
		must.OKf(s.t, readErr, "read newest overlay body %s", newest.key)
		overlay := &orkstackv1.RunSnapshotOverlay{}
		must.OKf(s.t, proto.Unmarshal(data, overlay), "decode newest overlay %s", newest.key)
		u, err := url.Parse(overlay.GetBaseUri())
		must.OKf(s.t, err, "parse base uri %q of overlay %s", overlay.GetBaseUri(), newest.key)
		baseKey = strings.TrimPrefix(u.Path, "/")
	} else {
		for _, snap := range snaps[1:] {
			if !snap.overlay {
				baseKey = snap.key
				break
			}
		}
	}
	for _, key := range []string{newest.key, baseKey} {
		if key == "" {
			continue
		}
		_, err := raw.DeleteObject(s.ctx, &s3.DeleteObjectInput{Bucket: aws.String(s.cfg.S3Bucket), Key: aws.String(key)})
		must.OKf(s.t, err, "delete snapshot %s", key)
	}
}

// TestIntegration_Awaits_ARecordedRunWithLostStateIsRepairedByItsTelling:
// E157-D2 on a real cluster and object store, all through the API. A run
// whose results the engine records and that declares more than 256 rows loses
// its base and newest snapshot:
//   - with the answer on record, a repeat through ResolveAwait answers
//     RUN_TASKS_UNREADABLE and tells the run, which takes the record, heals
//     the read and succeeds;
//   - with no record, the answer is refused and nothing is told until a pause
//     and unpause repair the rows, and the repeat is recorded and applied;
//   - the same on a failing run's handler await.
func TestIntegration_Awaits_ARecordedRunWithLostStateIsRepairedByItsTelling(t *testing.T) {
	const rows = 256

	t.Run("a record on file is told and the run takes it", func(t *testing.T) {
		s := newAwaitStack(t, awaitStackOptions{s3Snapshots: true, recordedResults: true})
		s.apply(lostStateAwaitDocument("lost_state_record", rows))
		runID := s.submit("lost_state_record").GetRun().GetId()
		run := s.waitTask(runID, "gate", orkstackv1.Status_STATUS_AWAITING)
		if got := len(run.GetTaskRuns()); got <= rows {
			t.Fatalf("run has %d task rows, want more than %d", got, rows)
		}

		// The answer is recorded while the run does not process the telling.
		s.stopRunWorker()
		resp, err := s.resolveAwait(runID, "gate", `{"approved":true}`)
		must.OKf(t, err, "first ResolveAwait")
		if resp.GetToldAt() == nil {
			t.Fatalf("first ResolveAwait response = %v, want the record's telling", resp)
		}

		s.deleteBaseAndNewestSnapshot(run)
		s.assertDegraded(runID)

		_, err = s.resolveAwait(runID, "gate", `{"approved":true}`)
		requireAwaitUnreadable(t, err, "was told of it at", "repeat the same answer for its outcome")

		s.startRunWorker()
		s.waitNoReadLosses(runID)
		done := s.waitRun(runID)
		if done.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
			t.Fatalf("run = %v (%s), want SUCCEEDED", done.GetStatus(), done.GetError().GetMessage())
		}
		if len(done.GetReadLosses()) != 0 {
			t.Fatalf("finished run still carries read_losses: %v", done.GetReadLosses())
		}
		gate := taskRunNamed(done, "gate")
		if gate.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || gate.GetRecord().GetSha256() == "" {
			t.Fatalf("gate = %v, record %v; want SUCCEEDED from its record", gate.GetStatus(), gate.GetRecord())
		}
	})

	t.Run("no record is refused until pause and unpause repair the rows", func(t *testing.T) {
		s := newAwaitStack(t, awaitStackOptions{s3Snapshots: true, recordedResults: true})
		s.apply(lostStateAwaitDocument("lost_state_none", rows))
		runID := s.submit("lost_state_none").GetRun().GetId()
		run := s.waitTask(runID, "gate", orkstackv1.Status_STATUS_AWAITING)
		if got := len(run.GetTaskRuns()); got <= rows {
			t.Fatalf("run has %d task rows, want more than %d", got, rows)
		}

		s.deleteBaseAndNewestSnapshot(run)
		s.assertDegraded(runID)
		if got := s.resolveAwaitSignals(runID); got != 0 {
			t.Fatalf("history holds %d resolution signals before any answer", got)
		}

		_, err := s.resolveAwait(runID, "gate", `{"approved":true}`)
		requireAwaitUnreadable(t, err, "the run's state could not be read, so this answer was not recorded; repeat the same answer later")
		if got := s.resolveAwaitSignals(runID); got != 0 {
			t.Fatalf("history holds %d resolution signals after an unrecorded answer; none should be told", got)
		}

		pauseResp, err := s.runs().PauseRun(s.ctx, connect.NewRequest(&orkstackv1.PauseRunRequest{
			RunId: runID, Reason: "repair the run's saved state",
		}))
		must.OKf(t, err, "PauseRun")
		if got := strings.Join(pauseResp.Msg.GetWarnings(), " "); !strings.Contains(got, "task deadlines could not be checked") {
			t.Fatalf("PauseRun warnings = %q, want the degraded-read warning", got)
		}
		s.waitRunStatus(runID, orkstackv1.Status_STATUS_PAUSED)
		if healed := s.waitNoReadLosses(runID); healed.GetStatus() != orkstackv1.Status_STATUS_PAUSED {
			t.Fatalf("run status after the pause healed the read = %v, want PAUSED", healed.GetStatus())
		}

		_, err = s.runs().UnpauseRun(s.ctx, connect.NewRequest(&orkstackv1.UnpauseRunRequest{
			RunId: runID, Reason: "rows repaired",
		}))
		must.OKf(t, err, "UnpauseRun")
		s.waitRunStatus(runID, orkstackv1.Status_STATUS_RUNNING)
		if healed := s.waitNoReadLosses(runID); healed.GetStatus() != orkstackv1.Status_STATUS_RUNNING {
			t.Fatalf("run status after the unpause = %v, want RUNNING", healed.GetStatus())
		}

		resp, err := s.resolveAwait(runID, "gate", `{"approved":true}`)
		must.OKf(t, err, "repeat ResolveAwait after the repair")
		if resp.GetRepeat() {
			t.Fatalf("first recorded answer reported as a repeat: %v", resp)
		}
		done := s.waitRun(runID)
		if done.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || len(done.GetReadLosses()) != 0 {
			t.Fatalf("run = %v (%s), read_losses %v; want SUCCEEDED with no losses", done.GetStatus(), done.GetError().GetMessage(), done.GetReadLosses())
		}
		gate := taskRunNamed(done, "gate")
		if gate.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || gate.GetRecord().GetSha256() == "" {
			t.Fatalf("gate = %v, record %v; want SUCCEEDED from its record", gate.GetStatus(), gate.GetRecord())
		}
	})

	t.Run("the same on a failing run's handler await", func(t *testing.T) {
		s := newAwaitStack(t, awaitStackOptions{
			s3Snapshots: true, recordedResults: true,
			taskErr: func(in *orkstackv1.ExecuteTaskInput) error {
				if in.GetTaskId() == "fails" {
					return temporal.NewNonRetryableApplicationError("fails failed", "TASK_FAILED", nil)
				}
				return nil
			},
		})
		s.apply(lostStateHandlerDocument("lost_state_handler", rows))
		runID := s.submit("lost_state_handler").GetRun().GetId()
		run := s.waitTask(runID, "handler", orkstackv1.Status_STATUS_AWAITING)
		if run.GetStatus() != orkstackv1.Status_STATUS_RUNNING || run.GetError() == nil {
			t.Fatalf("failing run status %v error %v; want RUNNING with its cause", run.GetStatus(), run.GetError())
		}
		if got := len(run.GetTaskRuns()); got <= rows {
			t.Fatalf("run has %d task rows, want more than %d", got, rows)
		}

		s.deleteBaseAndNewestSnapshot(run)
		s.assertDegraded(runID)
		if got := s.resolveAwaitSignals(runID); got != 0 {
			t.Fatalf("history holds %d resolution signals before any answer", got)
		}

		_, err := s.resolveAwait(runID, "handler", `{"repaired":true}`)
		requireAwaitUnreadable(t, err, "the run's state could not be read, so this answer was not recorded; repeat the same answer later")
		if got := s.resolveAwaitSignals(runID); got != 0 {
			t.Fatalf("history holds %d resolution signals after an unrecorded answer; none should be told", got)
		}

		_, err = s.runs().PauseRun(s.ctx, connect.NewRequest(&orkstackv1.PauseRunRequest{
			RunId: runID, Reason: "repair the failing run's saved state",
		}))
		must.OKf(t, err, "PauseRun of failing run")
		s.waitRunStatus(runID, orkstackv1.Status_STATUS_PAUSED)
		if healed := s.waitNoReadLosses(runID); healed.GetStatus() != orkstackv1.Status_STATUS_PAUSED || healed.GetError() == nil {
			t.Fatalf("paused failing run = status %v error %v, want PAUSED with its cause", healed.GetStatus(), healed.GetError())
		}

		_, err = s.runs().UnpauseRun(s.ctx, connect.NewRequest(&orkstackv1.UnpauseRunRequest{
			RunId: runID, Reason: "rows repaired",
		}))
		must.OKf(t, err, "UnpauseRun of failing run")
		s.waitRunStatus(runID, orkstackv1.Status_STATUS_RUNNING)
		if healed := s.waitNoReadLosses(runID); healed.GetStatus() != orkstackv1.Status_STATUS_RUNNING || healed.GetError() == nil {
			t.Fatalf("unpaused failing run = status %v error %v, want RUNNING with its cause", healed.GetStatus(), healed.GetError())
		}

		resp, err := s.resolveAwait(runID, "handler", `{"repaired":true}`)
		must.OKf(t, err, "repeat ResolveAwait of the handler await")
		if resp.GetRepeat() {
			t.Fatalf("first recorded answer reported as a repeat: %v", resp)
		}
		done := s.waitRunStatus(runID, orkstackv1.Status_STATUS_FAILED)
		if len(done.GetReadLosses()) != 0 {
			t.Fatalf("finished run still carries read_losses: %v", done.GetReadLosses())
		}
		handler := taskRunNamed(done, "handler")
		if handler.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED || handler.GetRecord().GetSha256() == "" {
			t.Fatalf("handler = %v, record %v; want SUCCEEDED from its record", handler.GetStatus(), handler.GetRecord())
		}
		if got := done.GetError(); got.GetCode() != "RUN_FAILED" || got.GetTaskCode() != "TASK_FAILED" {
			t.Fatalf("failing run ended with code %q task code %q, want RUN_FAILED with TASK_FAILED (%v)", got.GetCode(), got.GetTaskCode(), got)
		}
	})
}
