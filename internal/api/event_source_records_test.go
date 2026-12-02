package api_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/logstream"
)

var protoOutcomes = map[artifacts.ReceiptOutcome]orkstackv1.ReceiptOutcome{
	artifacts.ReceiptAccepted: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED, artifacts.ReceiptRejected: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_REJECTED,
	artifacts.ReceiptDeadLettered: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DEAD_LETTERED,
}

// receipt stores one receipt of src for message id, taken at, decided so.
func receipt(t *testing.T, store *artifacts.EventSourceRecordStore, src *orkstackv1.EventSource, id string, at time.Time, outcome artifacts.ReceiptOutcome) {
	t.Helper()
	key, err := artifacts.ReceiptKey(artifacts.ReceiptKeyParts{Namespace: src.GetNamespace(), SourceID: src.GetId(), Taken: at, Epoch: 1, Seq: at.Unix(), Outcome: outcome, Identity: id})
	must.OKf(t, err, "key")
	body, err := artifacts.MarshalReceipt(&orkstackv1.Receipt{Namespace: src.GetNamespace(), EventSourceId: src.GetId(), MessageId: id, Outcome: protoOutcomes[outcome]})
	must.OKf(t, err, "body")
	must.OKf(t, store.PutReceipt(context.Background(), key, body), "put")
}

func TestListReceipts_NewestFirstFilteredAndPaged(t *testing.T) {
	var records *artifacts.EventSourceRecordStore
	f := newSourceFixture(t, func(cfg *api.Config) {
		var err error
		records, err = artifacts.NewLocalEventSourceRecordStore(t.TempDir())
		must.OKf(t, err, "records")
		cfg.SourceReceipts = records
	})
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	at := time.Date(2026, 11, 30, 23, 0, 0, 0, time.UTC)
	receipt(t, records, src, "a", at, artifacts.ReceiptDeadLettered)
	receipt(t, records, src, "b", at.Add(time.Minute), artifacts.ReceiptRejected)
	receipt(t, records, src, "a", at.Add(2*time.Hour), artifacts.ReceiptAccepted)
	receipt(t, records, src, "c", at.Add(3*time.Hour), artifacts.ReceiptDeadLettered)
	// A damaged receipt is passed over: asking again would give the same.
	damaged, err := artifacts.ReceiptKey(artifacts.ReceiptKeyParts{Namespace: src.GetNamespace(), SourceID: src.GetId(), Taken: at.Add(30 * time.Minute),
		Epoch: 1, Seq: 99, Outcome: artifacts.ReceiptRejected, Identity: "broken"})
	must.OKf(t, err, "key")
	must.OKf(t, records.PutReceipt(context.Background(), damaged, []byte("{not a receipt")), "put")

	list := func(req *orkstackv1.ListReceiptsRequest) *orkstackv1.ListReceiptsResponse {
		t.Helper()
		req.Name = "orders"
		got, err := f.client.ListReceipts(ctx, connect.NewRequest(req))
		must.OKf(t, err, "list")
		return got.Msg
	}
	all := list(&orkstackv1.ListReceiptsRequest{})
	var ids []string
	for _, r := range all.GetReceipts() {
		ids = append(ids, fmt.Sprintf("%s:%v", r.GetMessageId(), r.GetSuperseded()))
	}
	if strings.Join(ids, ",") != "c:false,a:false,b:false,a:true" || all.GetNextPageToken() != "" {
		t.Fatalf("newest first, a's dead letter superseded by its later accept: %v %q", ids, all.GetNextPageToken())
	}

	dead := list(&orkstackv1.ListReceiptsRequest{Filters: []*orkstackv1.FieldFilter{{Field: "outcome",
		Op: orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, Values: []string{"RECEIPT_OUTCOME_DEAD_LETTERED"}}}})
	if len(dead.GetReceipts()) != 2 || dead.GetReceipts()[0].GetMessageId() != "c" {
		t.Fatalf("dead letters: %v", dead.GetReceipts())
	}
	one := list(&orkstackv1.ListReceiptsRequest{Filters: []*orkstackv1.FieldFilter{{Field: "message_id",
		Op: orkstackv1.FilterOperator_FILTER_OPERATOR_EQUALS, Values: []string{"a"}}}})
	if len(one.GetReceipts()) != 2 || one.GetReceipts()[0].GetMessageId() != "a" || one.GetReceipts()[1].GetMessageId() != "a" {
		t.Fatalf("message a: %v", one.GetReceipts())
	}

	// Paged by three keys: the damaged one is read and passed over, so a
	// page may hold fewer receipts than keys; together the pages hold all.
	var paged []string
	token := ""
	for range 5 {
		page := list(&orkstackv1.ListReceiptsRequest{PageSize: 3, PageToken: token})
		for _, r := range page.GetReceipts() {
			paged = append(paged, r.GetMessageId())
		}
		if token = page.GetNextPageToken(); token == "" {
			break
		}
	}
	if strings.Join(paged, ",") != "c,a,b,a" {
		t.Fatalf("paged %v", paged)
	}
	_, err = f.client.ListReceipts(ctx, connect.NewRequest(&orkstackv1.ListReceiptsRequest{Name: "orders", PageToken: "!!"}))
	wantRefusal(t, err, connect.CodeInvalidArgument, "page_token")
}

func TestStreamEventSourceLogs_OneStartOneStream(t *testing.T) {
	logs, err := artifacts.NewLocalLogStore(t.TempDir())
	must.OKf(t, err, "logs")
	f := newSourceFixture(t, func(cfg *api.Config) { cfg.Logs = logs })
	ctx := context.Background()
	src := f.create(t, orderSource(""))
	put := func(epoch int64, attempt int, seq int64, lines ...string) {
		t.Helper()
		a := artifacts.InstanceAttempt{SourceID: src.GetId(), Index: 0, Epoch: epoch, Attempt: attempt}
		must.OKf(t, logs.PutInstanceLogChunk(ctx, a, seq, []byte(strings.Join(lines, "\n")+"\n")), "put")
	}
	put(1, 1, 1, logstream.StdoutMarker+"first start")
	put(2, 1, 1, logstream.StdoutMarker+"hello", logstream.StderrMarker+"oops")
	put(2, 1, 2, "[ork] 9 bytes of stderr were dropped")

	read := func(req *orkstackv1.StreamEventSourceLogsRequest) (string, int64, error) {
		req.Name = "orders"
		stream, err := f.client.StreamEventSourceLogs(ctx, connect.NewRequest(req))
		if err != nil {
			return "", 0, err
		}
		var text strings.Builder
		var dropped int64
		for stream.Receive() {
			text.Write(stream.Msg().GetData())
			dropped += stream.Msg().GetDroppedBytes()
		}
		return text.String(), dropped, stream.Err()
	}
	got, _, err := read(&orkstackv1.StreamEventSourceLogsRequest{})
	if err != nil || got != "hello\n[ork] 9 bytes of stderr were dropped\n" {
		t.Fatalf("latest start's stdout: %q %v", got, err)
	}
	got, dropped, err := read(&orkstackv1.StreamEventSourceLogsRequest{Stderr: true})
	if err != nil || !strings.HasPrefix(got, "oops\n") || dropped != 9 {
		t.Fatalf("stderr: %q, dropped %d, %v", got, dropped, err)
	}
	if got, _, err := read(&orkstackv1.StreamEventSourceLogsRequest{Start: 1}); err != nil || got != "first start\n" {
		t.Fatalf("the first start: %q %v", got, err)
	}
	_, _, err = read(&orkstackv1.StreamEventSourceLogsRequest{Instance: 3})
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("an instance with no log: %v", err)
	}
}
