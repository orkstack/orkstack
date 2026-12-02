package main

import (
	"context"
	"strings"
	"testing"
	"time"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// TestEventSourceTokens: event-source tokens lists what a source's
// instances were issued, one line a token, naming the instance and epoch;
// --instance narrows it; --json answers the records; a source that is not
// there is an error.
func TestEventSourceTokens(t *testing.T) {
	ctx := context.Background()
	records, err := artifacts.NewRecordStore(ctx, artifacts.Config{Backend: artifacts.BackendLocal, LocalDir: t.TempDir()})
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
	for i, index := range []int32{0, 1} {
		if _, err := records.WriteSourceIssued(ctx, artifacts.SourceIssuedRecord{Namespace: "default", EventSource: "orders", EventSourceID: id,
			Index: index, Epoch: 7, Attempt: 2, Principal: "serviceaccount:orker-1", OrkerID: "orker-1", IssuedAt: at.Add(time.Duration(i) * time.Second),
			Tokens: []artifacts.IssuedEntry{{Name: "grant:sqs-read", Audience: "sts.amazonaws.com", Subject: "ork:namespace:default:event-source:orders:grant:sqs-read",
				JTI: "jti-" + string(rune('a'+i)), KID: "k1", IssuedAtUnix: at.Unix(), ExpiresAtUnix: at.Add(time.Hour).Unix()}}}); err != nil {
			t.Fatal(err)
		}
	}
	f := newFixtureWith(t, func(c *api.Config) { c.IssuedRecords, c.EventSources = records, sources })
	f.run("event-source", "tokens", "orders").requireExit(t, exitOK).
		requireContains(t, "INSTANCE", "EPOCH", "grant:sqs-read", "ork:namespace:default:event-source:orders:grant:sqs-read", "jti-a", "jti-b")
	one := f.run("event-source", "tokens", "orders", "--instance", "1")
	one.requireExit(t, exitOK).requireContains(t, "jti-b")
	if strings.Contains(one.stdout, "jti-a") {
		t.Fatalf("--instance 1 listed instance 0:\n%s", one.stdout)
	}
	f.run("--json", "event-source", "tokens", "orders").requireExit(t, exitOK).requireContains(t, `"instance"`, `"epoch"`)
	if r := f.run("event-source", "tokens", "refunds"); r.code == exitOK {
		t.Fatal("a source that is not there listed tokens")
	}
}
