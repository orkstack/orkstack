//go:build integration

package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/testsupport/proof"
	"github.com/orkstack/orkstack/internal/testsupport/sourcestack"
	"github.com/orkstack/orkstack/internal/testsupport/testbin"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// eventSourceStack is internal/testsupport/sourcestack's stack, as this
// package's event-source integration tests run it: the proof's binaries
// (testbin), a namespace and work root of the test's own, the package's
// bucket, and the transcript written as proof.
type eventSourceStack = sourcestack.Stack

// sourceStackSpec is what a test changes of the default stack (two engines,
// two source hosts of two instances each).
type sourceStackSpec struct {
	orkers    []sourcestack.OrkerSpec
	engineEnv []string
	timeout   time.Duration
	// fixture is the source fixture the stack's sources run:
	// sourcestack.FixtureBash (the default, "") or sourcestack.FixtureGo.
	fixture string
}

func newEventSourceStack(t *testing.T, name string, spec sourceStackSpec) *eventSourceStack {
	t.Helper()
	cfg := artifacts.ConfigFromEnv()
	cfg.Backend = artifacts.BackendS3
	requireObjectStoreForIdempotency(t, cfg)
	address := temporalAddress()
	requireTemporal(t, address)
	if spec.timeout == 0 {
		spec.timeout = 20 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), spec.timeout)
	t.Cleanup(cancel)
	orkctl, ork, _ := releaseBinaries(t)
	namespace := isolatedNamespace() + "-evs"
	if err := sourcestack.ProvisionNamespace(ctx, address, namespace); err != nil {
		t.Fatalf("%v", err)
	}
	return sourcestack.New(ctx, t, sourcestack.Options{
		Name: name, Root: repoRoot(t),
		Bin: sourcestack.Binaries{Ork: ork, Orkctl: orkctl, Devtoken: testbin.Path(t, "./test/tools/devtoken"),
			// The Orkers run the one static build that is also the probe
			// image's binary: the image's distroless base has no C library.
			Orker: testbin.StaticPath(t, "./cmd/orker")},
		TemporalAddress: address, Namespace: namespace,
		Stamp:      fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()%1_000_000_000),
		WorkRoot:   bindableOrkerWorkRoot(t),
		S3Endpoint: cfg.S3Endpoint,
		ImageTag:   exampleImageTag(),
		Fixture:    spec.fixture,
		Orkers:     spec.orkers,
		EngineEnv:  spec.engineEnv,
		Transcript: func(b []byte) { proof.Write(t, "orkctl", "event-sources-"+name+".txt", b) },
	})
}

// TestIntegration_EventSourceStack_OneMessageOneRun is the stack's smoke
// test and the positive control of every case built on it: a source whose
// instance runs on a source host accepts one message, starts one run of its
// Orkflow that succeeds, and writes one ACCEPTED receipt naming the run and
// the Orker.
func TestIntegration_EventSourceStack_OneMessageOneRun(t *testing.T) {
	s := newEventSourceStack(t, "smoke", sourceStackSpec{})
	s.ApplyEcho("on-message")
	id := s.CreateSource("orders", "on-message", "instances: 1\n")
	c := s.AwaitContainers(id, 1)[0]
	s.Publish(c, "m1", "hello")
	r := s.AwaitReceipt("orders", "one ACCEPTED receipt", func(r *orkstackv1.Receipt) bool {
		return r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED
	})
	if r.GetRunId() == "" || r.GetOrkerId() != c.OrkerID || r.GetMessageId() != "dir:m1" {
		t.Fatalf("the receipt %v; want a run, Orker %s, message dir:m1", r, c.OrkerID)
	}
	if run := s.AwaitRun(r.GetRunId()); run.GetStatus() != orkstackv1.Status_STATUS_SUCCEEDED {
		t.Fatalf("the run %s ended %v", r.GetRunId(), run.GetStatus())
	}
	if n := len(s.Receipts("orders")); n != 1 {
		t.Fatalf("%d receipts; want 1", n)
	}
}

// TestIntegration_EventSourceStack_HostsAreFit proves the stack before any
// case is built on it: both engines answer, every Orker reports it is fit to
// host event sources (its reach probe ran, its answer filesystem opened) and
// the release is current. No source is created.
func TestIntegration_EventSourceStack_HostsAreFit(t *testing.T) {
	s := newEventSourceStack(t, "fit", sourceStackSpec{})
	for _, name := range []string{"orker-a", "orker-b"} {
		row := s.AwaitOrker(name, "fit to host", func(r *orkstackv1.Orker) bool { return r.GetServiceHost().GetFit() })
		if len(row.GetServiceHost().GetUnfit()) != 0 {
			t.Fatalf("%s is fit and says why it is not: %v", name, row.GetServiceHost().GetUnfit())
		}
	}
	s.AwaitReleases("release v1 is current", func(r *orkstackv1.ListReleasesResponse) bool {
		v1 := sourcestack.ReleaseNamed(r, sourcestack.Release)
		return v1 != nil && v1.GetRole() == orkstackv1.ReleaseRole_RELEASE_ROLE_CURRENT
	})
}

// isSourceHostRow: a row that says whether its Orker may host services, so an
// unfit row is the probe's answer and not a field left unset.
func isSourceHostRow(o *orkstackv1.Orker) bool { return o.GetServiceHost() != nil }

// TestIntegration_EventSourceStack_AnInstanceWaitsForTheFirstProbe: a source
// created while its only source host is still running its first reach probe
// is not handed back to that host once a second. Its instance waits until the
// probe lets the host take it, and then starts once: ACTIVE at its first
// attempt, with no failure behind it. The Orker's log says how long each of
// the first probe's stages took, at INFO (docs/DEPLOY.md, "Source hosts").
func TestIntegration_EventSourceStack_AnInstanceWaitsForTheFirstProbe(t *testing.T) {
	s := newEventSourceStack(t, "first-probe", sourceStackSpec{orkers: []sourcestack.OrkerSpec{{Name: "orker-a", NoWait: true}}})
	s.ApplyEcho("on-message")
	// The control: the only host has not yet been let host when the source is
	// written, or the case proves nothing.
	row := s.AwaitOrker("orker-a", "reporting itself a source host", isSourceHostRow)
	if row.GetServiceHost().GetFit() {
		t.Fatal("orker-a's first reach probe answered before the source was written; the case proves nothing")
	}
	if _, stderr, code := s.SourceCLI("create", "orders", "on-message", "instances: 1\n", "--no-wait"); code != 0 {
		t.Fatalf("create: exit %d: %s", code, stderr)
	}
	if row = s.AwaitOrker("orker-a", "reporting itself a source host", isSourceHostRow); row.GetServiceHost().GetFit() {
		t.Fatal("orker-a's first reach probe answered while the source was written; the case proves nothing")
	}
	var inst *orkstackv1.EventSourceInstance
	s.AwaitWithin("orders' instance ACTIVE", 6*time.Minute, func() (bool, string) {
		got := s.Source("orders").GetStatus()
		for _, i := range got.GetInstances() {
			if i.GetState() == orkstackv1.InstanceState_INSTANCE_STATE_ACTIVE {
				inst = i
				return true, ""
			}
		}
		return false, got.String()
	})
	if inst.GetAttempt() != 1 || inst.GetLastFailure() != "" {
		t.Fatalf("the instance came ACTIVE at attempt %d after %q; want its first attempt, with no failure", inst.GetAttempt(), inst.GetLastFailure())
	}
	if log := s.Log("orker-a"); !strings.Contains(log, "reach probe: stage ended") || !strings.Contains(log, "taking event-source instances") {
		t.Fatalf("orker-a's log does not say its first probe's stages and when it began taking instances:\n%s", log)
	}
}
