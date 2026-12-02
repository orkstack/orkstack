package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/evidence"

	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// runJSONLSource serves the one present member of a gapped bundle.
type runJSONLSource []byte

func (s runJSONLSource) Open(context.Context, evidence.Member) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(s)), nil
}

// TestEvidenceVerifyCommand_PrintsTheGap: a bundle of a run whose event
// segment was lost from object storage before it was archived verifies (exit
// 0), and the gap is printed as a notice naming that cause; --json carries
// it.
func TestEvidenceVerifyCommand_PrintsTheGap(t *testing.T) {
	body := []byte(`{"kind":"run","run":{"id":"ork-gap"}}` + "\n" +
		`{"kind":"gap","gap":{"first":1201,"last":2400,"reason":"segment object missing"}}` + "\n")
	sum := sha256.Sum256(body)
	at := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	manifest := &evidence.Manifest{
		SchemaVersion: evidence.SchemaVersion, RunID: "ork-gap", Namespace: "default",
		OrkflowName: "deploy", OrkflowVersion: "1.0.0", RunStatus: "SUCCEEDED",
		RunCreatedAt: at, RunFinishedAt: at, ExportedAt: at, EngineVersion: "v0.9.3",
		Definition: evidence.Definition{State: evidence.StateReclaimed, Reason: evidence.ReasonDefinitionDeleted},
		Tasks:      []evidence.TaskEntry{},
		Members: []evidence.Member{{Path: "run.jsonl", Kind: evidence.KindRun, Origin: "metadata/runs/ork-gap.jsonl",
			SizeBytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:]), State: evidence.StatePresent}},
		EventGaps: []evidence.EventGap{{First: 1201, Last: 2400, Reason: "segment object missing"}},
	}
	manifest.Counts = evidence.CountMembers(manifest.Members)
	var bundle bytes.Buffer
	must.OK(t, evidence.Write(context.Background(), &bundle, manifest, runJSONLSource(body)))
	path := filepath.Join(t.TempDir(), "gapped.tar.gz")
	must.OK(t, os.WriteFile(path, bundle.Bytes(), 0o644))
	f := newFixture(t)
	res := f.run("run", "evidence", "verify", path)
	if res.code != exitOK {
		t.Fatalf("exit %d: %s%s", res.code, res.stdout, res.stderr)
	}
	want := "events 1201–2400 of this run were lost from object storage before it was archived (segment object missing)"
	if !strings.Contains(res.stdout, want) {
		t.Fatalf("verify output lacks the gap notice:\n%s", res.stdout)
	}
	t.Logf("verify:\n%s", res.stdout)
	jsonRes := f.run("run", "evidence", "verify", path, "--json")
	if jsonRes.code != exitOK {
		t.Fatalf("--json exit %d: %s", jsonRes.code, jsonRes.stderr)
	}
	var report struct {
		EventGaps []evidence.EventGap `json:"event_gaps"`
	}
	if err := json.Unmarshal([]byte(jsonRes.stdout), &report); err != nil {
		t.Fatalf("--json: %v\n%s", err, jsonRes.stdout)
	}
	if len(report.EventGaps) != 1 || report.EventGaps[0].First != 1201 {
		t.Fatalf("--json event_gaps = %+v", report.EventGaps)
	}
}

// TestEvidenceVerifyCommand_NamesANeverPublishedGap: a bundle of a run that
// never published its first number (an ending before start whose
// RUN_CREATED object storage refused) verifies, and its gap row says never
// published — under a label that names no cause, never "lost".
func TestEvidenceVerifyCommand_NamesANeverPublishedGap(t *testing.T) {
	gap := evidence.EventGap{First: 1, Last: 1, Reason: evidence.UnpublishedEventsReason}
	body := []byte(`{"kind":"run","run":{"id":"ork-unpublished"}}` + "\n" +
		`{"kind":"gap","gap":{"first":1,"last":1,"reason":"` + gap.Reason + `"}}` + "\n" +
		`{"kind":"event","event":{"runId":"ork-unpublished","sequence":"2","type":"EVENT_TYPE_RUN_FAILED"}}` + "\n")
	sum := sha256.Sum256(body)
	at := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)
	manifest := &evidence.Manifest{
		SchemaVersion: evidence.SchemaVersion, RunID: "ork-unpublished", Namespace: "default",
		OrkflowName: "deploy", OrkflowVersion: "1.0.0", RunStatus: "FAILED",
		RunCreatedAt: at, RunFinishedAt: at, ExportedAt: at, EngineVersion: "v0.9.3",
		Definition: evidence.Definition{State: evidence.StateReclaimed, Reason: evidence.ReasonDefinitionDeleted},
		Tasks:      []evidence.TaskEntry{},
		Members: []evidence.Member{{Path: "run.jsonl", Kind: evidence.KindRun, Origin: "metadata/runs/ork-unpublished.jsonl",
			SizeBytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:]), State: evidence.StatePresent}},
		EventGaps: []evidence.EventGap{gap},
	}
	manifest.Counts = evidence.CountMembers(manifest.Members)
	var bundle bytes.Buffer
	must.OK(t, evidence.Write(context.Background(), &bundle, manifest, runJSONLSource(body)))
	path := filepath.Join(t.TempDir(), "unpublished.tar.gz")
	must.OK(t, os.WriteFile(path, bundle.Bytes(), 0o644))
	res := newFixture(t).run("run", "evidence", "verify", path)
	if res.code != exitOK {
		t.Fatalf("exit %d: %s%s", res.code, res.stdout, res.stderr)
	}
	want := "events 1–1 of this run were never published (the run's history holds no event under these numbers)"
	if !strings.Contains(res.stdout, want) || !strings.Contains(res.stdout, "event gaps") ||
		strings.Contains(res.stdout, "lost") {
		t.Fatalf("verify output does not name the gap as never published, under a causeless label:\n%s", res.stdout)
	}
	t.Logf("verify:\n%s", res.stdout)
}

// TestRunEvidence_AnEngineOfAnotherSchema: an engine that writes another
// schema_version is named as the reason, on an export and on a live
// comparison; neither is told to use the orkctl that exported the bundle,
// which is this one or none. The export leaves no file.
func TestRunEvidence_AnEngineOfAnotherSchema(t *testing.T) {
	t.Setenv(serverEnvVar, "")
	t.Setenv(namespaceEnvVar, "")
	t.Setenv(configEnvVar, filepath.Join(t.TempDir(), "config.json"))
	body := []byte(`{"kind":"run","run":{"id":"ork-x"}}` + "\n")
	sum := sha256.Sum256(body)
	bundleOf := func(version int) ([]byte, []byte) {
		manifest := &evidence.Manifest{SchemaVersion: version, RunID: "ork-x", Namespace: "default", Tasks: []evidence.TaskEntry{},
			Definition: evidence.Definition{State: evidence.StateReclaimed, Reason: evidence.ReasonDefinitionDeleted},
			Members: []evidence.Member{{Path: "run.jsonl", Kind: evidence.KindRun, Origin: "metadata/runs/ork-x.jsonl",
				SizeBytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:]), State: evidence.StatePresent}}}
		manifest.Counts = evidence.CountMembers(manifest.Members)
		var bundle bytes.Buffer
		must.OK(t, evidence.Write(context.Background(), &bundle, manifest, runJSONLSource(body)))
		document, err := manifest.MarshalJSON()
		must.OK(t, err)
		return bundle.Bytes(), document
	}
	for _, version := range []int{2, 4} {
		bundle, document := bundleOf(version)
		ours, _ := bundleOf(evidence.SchemaVersion)
		serve := func(data []byte) string {
			return startEvidenceStub(t, evidenceStub{export: func(stream *connect.ServerStream[orkstackv1.EvidenceChunk]) error {
				return stream.Send(&orkstackv1.EvidenceChunk{Data: data, Last: true})
			}})
		}
		dir := inTempDir(t)
		want := fmt.Sprintf("this engine writes evidence bundles of schema_version %d, and this orkctl reads only %d: use an orkctl of the engine's release",
			version, evidence.SchemaVersion)
		check := func(args ...string) {
			t.Helper()
			var stdout, stderr bytes.Buffer
			code := Execute(args, &stdout, &stderr)
			if code == exitOK || !strings.Contains(stderr.String(), want) || strings.Contains(stderr.String(), "exported it") {
				t.Errorf("schema %d, %v: exit %d stderr %q", version, args[:3], code, stderr.String())
			}
		}
		check("run", "evidence", "export", "ork-x", "--output", filepath.Join(dir, "out.tar.gz"), "--server", serve(bundle))
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("a refused export left %v, %v", entries, err)
		}
		held := filepath.Join(t.TempDir(), "held.tar.gz")
		must.OK(t, os.WriteFile(held, ours, 0o644))
		check("run", "evidence", "verify", held, "--against-store", "--server", serve(document))
	}
}

// TestEvidenceVerifyCommand_StatesARecordLoss: a bundle whose run's record
// states a loss verifies, and verify prints that loss under its own label,
// in text and in --json.
func TestEvidenceVerifyCommand_StatesARecordLoss(t *testing.T) {
	lost := "the plan this run started with can no longer be read from its history, so its ending names no task"
	body := []byte(`{"kind":"run","run":{"id":"ork-lost"}}` + "\n" + `{"kind":"loss","loss":"` + lost + `"}` + "\n")
	sum := sha256.Sum256(body)
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	manifest := &evidence.Manifest{
		SchemaVersion: evidence.SchemaVersion, RunID: "ork-lost", Namespace: "default",
		OrkflowName: "deploy", OrkflowVersion: "1.0.0", RunStatus: "FAILED",
		RunCreatedAt: at, RunFinishedAt: at, ExportedAt: at, EngineVersion: "v0.9.3",
		Definition: evidence.Definition{State: evidence.StateReclaimed, Reason: evidence.ReasonDefinitionDeleted},
		Tasks:      []evidence.TaskEntry{},
		Members: []evidence.Member{{Path: "run.jsonl", Kind: evidence.KindRun, Origin: "metadata/runs/ork-lost.jsonl",
			SizeBytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:]), State: evidence.StatePresent}},
		RecordLosses: []evidence.RecordLoss{{Reason: lost}},
	}
	manifest.Counts = evidence.CountMembers(manifest.Members)
	var bundle bytes.Buffer
	must.OK(t, evidence.Write(context.Background(), &bundle, manifest, runJSONLSource(body)))
	path := filepath.Join(t.TempDir(), "lost.tar.gz")
	must.OK(t, os.WriteFile(path, bundle.Bytes(), 0o644))
	f := newFixture(t)
	res := f.run("run", "evidence", "verify", path)
	if res.code != exitOK || !strings.Contains(res.stdout, "record losses") || !strings.Contains(res.stdout, lost) {
		t.Fatalf("exit %d, verify output lacks the stated loss:\n%s%s", res.code, res.stdout, res.stderr)
	}
	jsonRes := f.run("run", "evidence", "verify", path, "--json")
	var report struct {
		RecordLosses []evidence.RecordLoss `json:"record_losses"`
	}
	if err := json.Unmarshal([]byte(jsonRes.stdout), &report); err != nil || len(report.RecordLosses) != 1 {
		t.Fatalf("--json record_losses = %+v, %v\n%s", report.RecordLosses, err, jsonRes.stdout)
	}
}
