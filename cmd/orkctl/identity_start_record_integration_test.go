//go:build integration

package main

import (
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/internal/testsupport/s3bucket"
	"github.com/orkstack/orkstack/internal/testsupport/s3scope"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestIntegration_AnEngineLostBetweenAStartAndItsRecord is AGENTS.md §11's
// engine lost between a run's start and the record of it: the engine that
// started a run that holds an identity (replica b) is killed while its
// write of the run's chain record is in flight. The run goes on, on the
// other replica's workers; when its task asks for a token, the engine it
// asks (replica a, the one the Orker calls) finds no record and writes it
// from the start's own input, and the run holds its identity. The positive controls are the run in the cluster with no
// record of its start while the engine was gone, and the record written
// afterwards naming the run's first execution.
func TestIntegration_AnEngineLostBetweenAStartAndItsRecord(t *testing.T) {
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "deploy", orkflowHeader("deploy", "")+holdsToken("apply", ""))
	a := s.addr
	starter := s.replica("ork-b")
	b := s.addr

	var mu sync.Mutex
	armed := true
	held := make(chan string, 1)
	s.store.Script(func(r s3scope.Request) *s3scope.Answer {
		mu.Lock()
		defer mu.Unlock()
		if !armed || r.Verb != s3scope.Put || !strings.HasSuffix(r.Key, "/identity/chain.json") {
			return nil
		}
		armed = false
		held <- r.Key
		// Held while its engine is killed: the write never lands.
		return &s3scope.Answer{Stall: true}
	})

	// The submission goes to replica b, which starts the run and then
	// writes its record.
	s.addr = b
	sub := s.background("-n", "default", "run", "submit", "deploy")
	var key string
	select {
	case key = <-held:
	case <-sub.done:
		t.Fatalf("the submission ended before replica b wrote a chain record: %v\n%s%s", sub.exit, sub.out.String(), sub.err.String())
	case <-time.After(3 * time.Minute):
		t.Fatalf("replica b never wrote a chain record:\n%s%s", sub.out.String(), sub.err.String())
	}
	if err := starter.process.Kill(); err != nil {
		t.Fatalf("kill replica b: %v", err)
	}
	<-starter.exited
	<-sub.done
	id := strings.Split(strings.TrimPrefix(key, "metadata/snapshots/default/"), "/")[0]
	if !strings.HasPrefix(id, "ork-") {
		t.Fatalf("the chain record's key %q names no run", key)
	}
	d, err := describeExecution(s.temporal, s.ctx, id, "")
	if err != nil {
		t.Fatalf("the run whose record was in flight is not in the cluster: %v", err)
	}
	firstExecution := d.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	if got := s.recorded("metadata/snapshots", "default", id); slices.Contains(got, "identity/chain.json") {
		t.Fatalf("the record was written although its engine was killed: %v", got)
	}

	s.addr = a
	s.try("-n", "default", "run", "watch", id)
	run := s.get("default", id)
	s.succeeded(run)
	if c := s.claims("default", id, "apply", "claims.txt"); c["ork_run_id"] != id {
		t.Fatalf("the run used a token of %v", c["ork_run_id"])
	}
	if got := s.recorded("metadata/snapshots", "default", id); !slices.Contains(got, "identity/chain.json") {
		t.Fatalf("no engine wrote the record of the start: %v", got)
	}
	if body := s.object(key); !strings.Contains(body, firstExecution) {
		t.Fatalf("the record written names %s, not the run's first execution %s", body, firstExecution)
	}
	if got := s.recorded(artifacts.AttestedPrefix, "default", id); !slices.Equal(got, []string{"apply/commit.json"}) {
		t.Fatalf("the engine recorded %v", got)
	}
}

// object is the body of the bucket's object key.
func (s *identityStack) object(key string) string {
	s.t.Helper()
	cfg := artifacts.ConfigFromEnv()
	raw, err := s3bucket.Client(s.ctx, cfg)
	must.OK(s.t, err)
	obj, err := raw.GetObject(s.ctx, &s3.GetObjectInput{Bucket: aws.String(cfg.S3Bucket), Key: aws.String(key)})
	must.OKf(s.t, err, "read %s", key)
	defer obj.Body.Close()
	body, err := io.ReadAll(obj.Body)
	must.OK(s.t, err)
	return string(body)
}
