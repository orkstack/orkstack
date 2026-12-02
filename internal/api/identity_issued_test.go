package api

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestListIssuedTokens: what a run was issued is listed a page at a time
// in the order it was issued, each token's claims and never a token; a
// service that keeps no records answers unimplemented.
func TestListIssuedTokens(t *testing.T) {
	ctx := context.Background()
	store, err := artifacts.NewRecordStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	for i, task := range []string{"build", "build", "push"} {
		rec := artifacts.IssuedRecord{Namespace: "default", RunID: "ork-1", TaskID: task, Attempt: int32(i + 1), Principal: "serviceaccount:orker-1",
			OrkerID: "orker-1", IssuedAt: at.Add(time.Duration(i) * time.Second), Tokens: []artifacts.IssuedEntry{{Name: "aws", Audience: "sts",
				Subject: "ork:namespace:default:orkflow:deploy:task:" + task, JTI: strings.Repeat("0", 15) + string(rune('1'+i)), KID: "k1",
				IssuedAtUnix: at.Unix(), ExpiresAtUnix: at.Add(time.Hour).Unix()}}}
		if _, err := store.WriteIssued(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	s := &Service{issuedRecords: store}
	page, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{RunId: "ork-1", PageSize: 2}))
	if err != nil || len(page.Msg.GetRecords()) != 2 || page.Msg.GetNextPageToken() == "" {
		t.Fatalf("first page = %v, %v", page, err)
	}
	if e := page.Msg.GetRecords()[0].GetTokens()[0]; e.GetSubject() == "" || e.GetExpiresAt().AsTime() != at.Add(time.Hour) {
		t.Fatalf("entry = %v", e)
	}
	rest, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{RunId: "ork-1", PageToken: page.Msg.GetNextPageToken()}))
	if err != nil || len(rest.Msg.GetRecords()) != 1 || rest.Msg.GetRecords()[0].GetTaskId() != "push" {
		t.Fatalf("second page = %v, %v", rest, err)
	}
	one, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{RunId: "ork-1", TaskId: "push"}))
	if err != nil || len(one.Msg.GetRecords()) != 1 {
		t.Fatalf("one task = %v, %v", one, err)
	}
	if _, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{RunId: "ork-1", PageToken: "metadata/other"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("a token of another listing: %v", err)
	}
	if _, err := (&Service{}).ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{RunId: "ork-1"})); connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Fatalf("no records kept: %v", err)
	}
}

// TestListIssuedTokens_ASourcesInstances: what a source's instances were
// issued is listed by the source's name, each row naming its instance and
// epoch and no run; narrowed to one instance; a run's field beside the
// source, an instance without it, or a source that is not there is refused.
func TestListIssuedTokens_ASourcesInstances(t *testing.T) {
	ctx := context.Background()
	store, err := artifacts.NewRecordStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	sources, err := artifacts.NewLocalEventSourceStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const id = "evs-0123456789abcdef"
	if _, err := sources.Create(ctx, &orkstackv1.EventSource{Namespace: "default", Name: "orders", Id: id, OrkflowName: "ingest"}); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	for i, index := range []int32{0, 1, 1} {
		rec := artifacts.SourceIssuedRecord{Namespace: "default", EventSource: "orders", EventSourceID: id, Index: index, Epoch: 7, Attempt: int32(i + 1),
			Principal: "serviceaccount:orker-1", OrkerID: "orker-1", IssuedAt: at.Add(time.Duration(i) * time.Second),
			Tokens: []artifacts.IssuedEntry{{Name: "grant:sqs-read", Audience: "sts", Subject: "ork:namespace:default:event-source:orders:grant:sqs-read",
				JTI: "j" + string(rune('1'+i)), KID: "k1", IssuedAtUnix: at.Unix(), ExpiresAtUnix: at.Add(time.Hour).Unix()}}}
		if _, err := store.WriteSourceIssued(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	s := &Service{issuedRecords: store, eventSources: sources}
	all, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{EventSource: "orders"}))
	if err != nil || len(all.Msg.GetRecords()) != 3 {
		t.Fatalf("all = %v, %v", all, err)
	}
	row := all.Msg.GetRecords()[0]
	if row.Instance == nil || row.GetInstance() != 0 || row.GetEpoch() != 7 || row.GetTaskId() != "" || row.Item != nil || row.GetTokens()[0].GetName() != "grant:sqs-read" {
		t.Fatalf("row = %v", row)
	}
	one, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{EventSource: "orders", Instance: ptr(int32(1))}))
	if err != nil || len(one.Msg.GetRecords()) != 2 || one.Msg.GetRecords()[1].GetInstance() != 1 {
		t.Fatalf("instance 1 = %v, %v", one, err)
	}
	for name, req := range map[string]*orkstackv1.ListIssuedTokensRequest{
		"a run beside the source":    {EventSource: "orders", RunId: "ork-1"},
		"a task beside the source":   {EventSource: "orders", TaskId: "build"},
		"an instance with no source": {RunId: "ork-1", Instance: ptr(int32(1))},
		"a name no source has":       {EventSource: "Bad/Name"},
	} {
		if _, err := s.ListIssuedTokens(ctx, connect.NewRequest(req)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, want invalid argument", name, err)
		}
	}
	if _, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{EventSource: "refunds"})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("a source that is not there: %v", err)
	}
	// A run's rows name no instance.
	if _, err := store.WriteIssued(ctx, artifacts.IssuedRecord{Namespace: "default", RunID: "ork-1", TaskID: "build", Attempt: 1, Principal: "p",
		OrkerID: "o", IssuedAt: at, Tokens: []artifacts.IssuedEntry{{Name: "aws", Audience: "sts", Subject: "s", JTI: "j", KID: "k",
			IssuedAtUnix: at.Unix(), ExpiresAtUnix: at.Add(time.Hour).Unix()}}}); err != nil {
		t.Fatal(err)
	}
	run, err := s.ListIssuedTokens(ctx, connect.NewRequest(&orkstackv1.ListIssuedTokensRequest{RunId: "ork-1"}))
	if err != nil || len(run.Msg.GetRecords()) != 1 || run.Msg.GetRecords()[0].Instance != nil || run.Msg.GetRecords()[0].GetEpoch() != 0 {
		t.Fatalf("a run's rows = %v, %v", run, err)
	}
}
