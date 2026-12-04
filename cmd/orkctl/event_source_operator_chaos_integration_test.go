//go:build integration

package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/eventsources"
)

// TestIntegration_EventSourceChaos_DocumentRemovedBehindOrkStack is the case
// AGENTS.md §2.1 excepts (ET-12) and docs/DEPLOY.md's "A source with no
// document" guides, on a real cluster, for two sources whose document objects
// something other than OrkStack removes from the bucket.
//
// Nothing acts on the absence. Each workflow stays open and still takes a
// Signal: the sync an engine sends after a write, sent here by id with the
// cluster's client, makes it load, and the load finds the source missing,
// which an engine logs (EVENT_SOURCE_DOCUMENT_MISSING). The hand-over listing
// names both missing; the door refuses the holder of an instance
// (EVENT_SOURCE_DOCUMENT_MISSING); each instance keeps its slot, and a message
// published to it is consumed by nothing; no command reaches either: every
// verb of event-source that names a source answers not_found, and the list
// shows neither.
//
// Then the two ways out. One source's store is restored: its document object
// put back as it was and the workflow signalled, it consumes again, the
// message that waited and a new one each starting a run. The other the
// operator ends, that one execution, the workflow whose id is the source's
// id, with the cluster's own client: its instance stops, and nothing starts
// it again over more than two reconcile intervals. A third source, untouched,
// consumes throughout: the control that the engines and the pass were at
// work in every window.
func TestIntegration_EventSourceChaos_DocumentRemovedBehindOrkStack(t *testing.T) {
	s := newEventSourceStack(t, "document-removed", sourceStackSpec{})
	s.ApplyEcho("on-message")
	reconcile, err := time.ParseDuration(sourcestack.Reconcile)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	steadyC := s.AwaitContainers(s.CreateSource("steady", "on-message", "instances: 1\n"), 1)[0]
	gone := s.CreateSource("gone", "on-message", "instances: 1\n")
	goneC := s.AwaitContainers(gone, 1)[0]
	back := s.CreateSource("back", "on-message", "instances: 1\n")
	backC := s.AwaitContainers(back, 1)[0]
	accepted := func(name, id, why string) *orkstackv1.Receipt {
		t.Helper()
		return s.AwaitReceipt(name, why, func(r *orkstackv1.Receipt) bool {
			return r.GetMessageId() == "dir:"+id && r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
		})
	}
	consumed := 0
	consumes := func(why string) {
		t.Helper()
		consumed++
		id := "c" + strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "")
		s.Publish(steadyC, id, why)
		accepted("steady", id, why)
	}
	consumes("before the removal")

	// Something other than OrkStack removes the two document objects; the
	// bytes of one are kept, as a backup of the store would keep them.
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	raw := auditRawS3Client(t, cfg)
	keyOf := func(name string) string {
		doc := s.Source(name).GetEventSource()
		return artifacts.EventSourcePrefix + "/" + doc.GetNamespace() + "/" + doc.GetName() + ".json"
	}
	namespace := s.Source("gone").GetEventSource().GetNamespace()
	goneRef := heldRef(t, s, namespace, "gone", goneC)
	backKey := keyOf("back")
	obj, err := raw.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(cfg.S3Bucket), Key: aws.String(backKey)})
	if err != nil {
		t.Fatalf("keep %s: %v", backKey, err)
	}
	backup, err := io.ReadAll(obj.Body)
	_ = obj.Body.Close()
	if err != nil {
		t.Fatalf("keep %s: %v", backKey, err)
	}
	for _, key := range []string{keyOf("gone"), backKey} {
		if _, err := raw.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(cfg.S3Bucket), Key: aws.String(key)}); err != nil {
			t.Fatalf("remove %s: %v", key, err)
		}
		t.Logf("removed s3://%s/%s", cfg.S3Bucket, key)
	}

	temporal, err := client.Dial(client.Options{HostPort: temporalAddress(), Namespace: s.Namespace()})
	if err != nil {
		t.Fatalf("the cluster's client: %v", err)
	}
	t.Cleanup(temporal.Close)
	execution := func(id string) (runID string, status enumspb.WorkflowExecutionStatus) {
		t.Helper()
		described, err := temporal.DescribeWorkflow(ctx, id, "")
		if err != nil {
			t.Fatalf("describe the workflow %s: %v", id, err)
		}
		d := described.RawResponse
		return d.GetWorkflowExecutionInfo().GetExecution().GetRunId(), d.GetWorkflowExecutionInfo().GetStatus()
	}
	run, status := execution(gone)
	if status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Fatalf("the source's workflow is %s before anything was done to it", status)
	}

	// Nothing acts on the absence. A workflow whose last load succeeded
	// loads again only when it is told to, or a day later: each takes the
	// Signal, and its load finds the source missing.
	for _, id := range []string{gone, back} {
		if err := temporal.SignalWorkflow(ctx, id, "", engine.SignalSourceSync, nil); err != nil {
			t.Fatalf("the workflow of a source with no document refused a Signal: %v", err)
		}
	}
	s.Await("an engine logs EVENT_SOURCE_DOCUMENT_MISSING for both", func() (bool, string) {
		var logs string
		for _, e := range s.EngineNames() {
			logs += s.Log(e)
		}
		for _, id := range []string{gone, back} {
			if !slices.ContainsFunc(strings.Split(logs, "\n"), func(l string) bool {
				return strings.Contains(l, eventsources.ReasonDocumentMissing) && strings.Contains(l, id)
			}) {
				return false, "not said of " + id
			}
		}
		return true, ""
	})
	handovers := orkstackv1connect.NewEventSourceServiceClient(http.DefaultClient, "http://"+s.Engine(s.EngineNames()[0]).API,
		connect.WithInterceptors(authn.BearerFromFile{Path: s.AdminToken(), Label: "admin"}))
	s.Await("the hand-over listing names both missing", func() (bool, string) {
		resp, err := handovers.ListEventSourceHandovers(ctx, connect.NewRequest(&orkstackv1.ListEventSourceHandoversRequest{AllNamespaces: true}))
		if err != nil {
			return false, err.Error()
		}
		missing := 0
		for _, row := range resp.Msg.GetRows() {
			if (row.GetId() == gone || row.GetId() == back) && row.GetDocumentMissing() {
				missing++
			}
		}
		return missing == 2, resp.Msg.String()
	})
	var holder *sourcestack.Orker
	for _, name := range []string{"orker-a", "orker-b"} {
		if o := s.Orker(name); o != nil && o.ID == goneC.OrkerID {
			holder = o
		}
	}
	if holder == nil {
		t.Fatalf("no Orker of the stack is %s", goneC.OrkerID)
	}
	door := s.HostClient(s.EngineNames()[0], holder.TokenFile())
	if answer, err := door.ProbeEventSource(ctx, connect.NewRequest(&orkstackv1.ProbeEventSourceRequest{Instance: goneRef})); err != nil ||
		answer.Msg.GetAnswer().GetDisposition() != orkstackv1.Disposition_DISPOSITION_REFUSED || answer.Msg.GetAnswer().GetReason() != eventsources.ReasonDocumentMissing {
		t.Fatalf("the door answered the holder of a source with no document %v, %v; want REFUSED %s", answer, err, eventsources.ReasonDocumentMissing)
	}
	// No command reaches either: every verb of event-source that names a
	// source is answered not_found, in the one wording they share, and the
	// list shows neither.
	missingIn := func(name string) string {
		return fmt.Sprintf("event source %q not found in namespace %q", name, namespace)
	}
	for _, name := range []string{"gone", "back"} {
		for _, args := range [][]string{{"get", name}, {"restart", name}, {"pause", name, "--reason", "an operator's check"}, {"resume", name}, {"delete", name},
			{"receipts", name}, {"logs", name}, {"tokens", name}, {"evaluate", name}} {
			if _, stderr, code := s.CLI(append([]string{"event-source"}, args...)...); code == 0 || !strings.Contains(stderr, "not_found: "+missingIn(name)) {
				t.Fatalf("event-source %s of a source with no document: exit %d\n%s", strings.Join(args, " "), code, stderr)
			}
		}
		if stdout, stderr, code := s.SourceCLI("update", name, "on-message", "instances: 1\n"); code == 0 || !strings.Contains(stdout+stderr, "not_found: "+missingIn(name)) {
			t.Fatalf("event-source update of a source with no document: exit %d\n%s%s", code, stdout, stderr)
		}
	}
	if listed := s.MustCLI("event-source", "list"); strings.Contains(listed, "gone") || strings.Contains(listed, " back") {
		t.Fatalf("the list shows a source with no document:\n%s", listed)
	}
	s.Publish(goneC, "unheard", "nobody consumes this")
	s.Publish(backC, "waited", "consumed once the store is restored")
	for end := time.Now().Add(2*reconcile + 5*time.Second); time.Now().Before(end); {
		consumes("while the documents are missing")
		for id, c := range map[string]sourcestack.Container{gone: goneC, back: backC} {
			if _, status := execution(id); status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				t.Fatalf("the workflow of a source with no document ended by itself: %s", status)
			}
			if rows := s.Containers(id); len(rows) != 1 || rows[0].ID != c.ID {
				t.Fatalf("the instance of a source with no document did not keep its slot: %v", rows)
			}
		}
	}
	if slices.Contains(brokerHolds(t, goneC, "done"), "unheard") || slices.Contains(brokerHolds(t, backC, "done"), "waited") {
		t.Fatal("a message published to a source with no document was consumed")
	}

	// One way out: the store restored. The document object is put back as
	// it was, and the workflow signalled: the source consumes again.
	if _, err := raw.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(cfg.S3Bucket), Key: aws.String(backKey), Body: bytes.NewReader(backup)}); err != nil {
		t.Fatalf("restore %s: %v", backKey, err)
	}
	if err := temporal.SignalWorkflow(ctx, back, "", engine.SignalSourceSync, nil); err != nil {
		t.Fatalf("signal the restored source: %v", err)
	}
	waited := accepted("back", "waited", "the message that waited is consumed once the store is restored")
	if run := s.AwaitRun(waited.GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("the run of the message that waited ended %v", run.GetStatus())
	}
	s.Publish(backC, "after", "a new message to the restored source")
	if run := s.AwaitRun(accepted("back", "after", "a new message to the restored source is consumed").GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("the run of a new message ended %v", run.GetStatus())
	}

	// The other: the operator, having checked that the read API says not
	// found, ends that one execution with the cluster's own client.
	if err := temporal.TerminateWorkflow(ctx, gone, run, "its document was removed behind OrkStack (docs/DEPLOY.md, \"A source with no document\")"); err != nil {
		t.Fatalf("end the execution: %v", err)
	}
	if _, status := execution(gone); status != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
		t.Fatalf("the ended execution is %s", status)
	}
	s.AwaitWithin("the ended source's instance stops", 5*time.Minute, func() (bool, string) {
		return len(s.Containers(gone)) == 0, ""
	})

	// Nothing starts it again: over more than two reconcile intervals the
	// workflow's latest execution is the one the operator ended, and no
	// instance runs, while the steady source consumes.
	for end := time.Now().Add(2*reconcile + 5*time.Second); time.Now().Before(end); {
		consumes("after the operator ended it")
		if latest, status := execution(gone); latest != run || status != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
			t.Fatalf("the ended source was started again: execution %s is %s", latest, status)
		}
		if rows := s.Containers(gone); len(rows) != 0 {
			t.Fatalf("an instance of the ended source runs again: %v", rows)
		}
	}
	if consumed < 4 {
		t.Fatalf("the control consumed %d messages; the windows saw no progress", consumed)
	}
}
