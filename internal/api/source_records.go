package api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/logstream"
)

// SourceReceipts reads a source's receipts back.
// artifacts.EventSourceRecordStore is one.
type SourceReceipts interface {
	ReceiptKeys(ctx context.Context, namespace, sourceID string, scan artifacts.ReceiptScan) ([]artifacts.ReceiptKeyFacts, string, error)
	ReadReceipt(ctx context.Context, key string) (*orkstackv1.Receipt, error)
}

// instanceLogs reads an instance's stored log. artifacts.BlobLogStore is one.
type instanceLogs interface {
	InstanceStarts(ctx context.Context, sourceID string, index int) ([]artifacts.InstanceAttempt, error)
	ReadInstanceLogChunks(ctx context.Context, a artifacts.InstanceAttempt, afterSeq int64, limit int) ([]artifacts.LogChunk, int64, error)
}

const (
	receiptPageDefault = 50
	receiptPageMax     = 100
)

// keyOutcomes is the outcome a receipt's key names, as the proto says it.
var keyOutcomes = map[artifacts.ReceiptOutcome]orkstackv1.ReceiptOutcome{
	artifacts.ReceiptAccepted:     orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED,
	artifacts.ReceiptDuplicate:    orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DUPLICATE,
	artifacts.ReceiptRejected:     orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_REJECTED,
	artifacts.ReceiptDeadLettered: orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DEAD_LETTERED,
	artifacts.ReceiptDropped:      orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DROPPED,
	artifacts.ReceiptReleased:     orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_RELEASED,
	artifacts.ReceiptFiltered:     orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_FILTERED,
}

// ListReceipts returns one source's receipts, newest first, filtered from
// their keys before any is read: by outcome, by when, and by the message's
// identity through the hash its key carries. A DEAD_LETTERED receipt is
// marked superseded when a later ACCEPTED or DUPLICATE of the same message
// was read in the same listing.
func (s *Service) ListReceipts(ctx context.Context, req *connect.Request[orkstackv1.ListReceiptsRequest]) (*connect.Response[orkstackv1.ListReceiptsResponse], error) {
	store, err := s.sourceReadGuard()
	if err != nil {
		return nil, err
	}
	full, err := compileFilters(req.Msg)
	if err != nil {
		return nil, err
	}
	// The key carries no identity, only its hash: the key's own filters
	// leave message_id out, and the hash stands for it.
	byKey := proto.Clone(req.Msg).(*orkstackv1.ListReceiptsRequest)
	byKey.Filters, byKey.PageToken = nil, ""
	identity := ""
	for _, f := range req.Msg.GetFilters() {
		if f.GetField() == "message_id" {
			identity = f.GetValues()[0]
			continue
		}
		byKey.Filters = append(byKey.Filters, f)
	}
	keySet, err := compileFilters(byKey)
	if err != nil {
		return nil, err
	}
	size := int(req.Msg.GetPageSize())
	switch {
	case size < 0 || size > receiptPageMax:
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("page_size is 0 to %d", receiptPageMax))
	case size == 0:
		size = receiptPageDefault
	}
	before := ""
	if tok := req.Msg.GetPageToken(); tok != "" {
		raw, err := base64.RawURLEncoding.DecodeString(tok)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("page_token is not one this call returned"))
		}
		before = string(raw)
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	if err := sourceName(req.Msg.GetName()); err != nil {
		return nil, err
	}
	src, err := store.Get(ctx, ns, req.Msg.GetName())
	if err != nil {
		return nil, sourceStoreError(err, ns, req.Msg.GetName())
	}
	if err := s.recheckSource(ctx, authz.PermEventSourceRead, src); err != nil {
		return nil, err
	}
	if s.sourceReceipts == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine has no receipt store configured"))
	}
	hash := ""
	if identity != "" {
		hash = artifacts.ReceiptIdentityHash(identity)
	}
	accepted, superseded := map[string]bool{}, map[string]bool{}
	keys, cursor, err := s.sourceReceipts.ReceiptKeys(ctx, ns, src.GetId(), artifacts.ReceiptScan{Before: before, Budget: size,
		Keep: func(f artifacts.ReceiptKeyFacts) bool {
			if hash != "" && f.IdentityHash != hash {
				return false
			}
			if f.Outcome == artifacts.ReceiptDeadLettered && accepted[f.IdentityHash] {
				superseded[f.Key] = true
			}
			return keySet.Match(&orkstackv1.Receipt{Outcome: keyOutcomes[f.Outcome], ReceivedAt: timestamppb.New(f.Taken)})
		},
		Seen: func(f artifacts.ReceiptKeyFacts) {
			if f.Outcome == artifacts.ReceiptAccepted || f.Outcome == artifacts.ReceiptDuplicate {
				accepted[f.IdentityHash] = true
			}
		}})
	switch {
	case errors.Is(err, artifacts.ErrReceiptScanTooLarge):
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf(
			"event source %q holds more receipts on one day than one page reads; filter by received_at to a narrower time", src.GetName()))
	case err != nil:
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("the receipts of event source %q could not be read: %w", src.GetName(), err))
	}
	out := &orkstackv1.ListReceiptsResponse{}
	for _, k := range keys {
		r, err := s.sourceReceipts.ReadReceipt(ctx, k.Key)
		switch {
		case errors.Is(err, artifacts.ErrReceiptUnreadable):
			// Gone under a lifecycle rule, or damaged: asking again gives the
			// same, so it is passed over and the log says so.
			s.logger.Warn("a receipt is gone or does not decode; it is not listed", "event_source", src.GetName(), "error", err)
			continue
		case err != nil:
			// A page is never shown as whole without one of its receipts.
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("a receipt of event source %q could not be read; ask again: %w", src.GetName(), err))
		}
		r.Superseded = superseded[k.Key]
		if full.Match(r) {
			out.Receipts = append(out.Receipts, r)
		}
	}
	if cursor != "" {
		out.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(cursor))
	}
	return connect.NewResponse(out), nil
}

// droppedNote is the line an Orker's log window writes for what it dropped
// of a stream (sourcehost.LogWindow; a test holds the two to one shape).
var droppedNote = regexp.MustCompile(`^\[ork\] (\d+) bytes of (stdout|stderr) were dropped$`)

// logFollowEvery is how often a followed log is read again, and
// logFollowRecheck how often the caller's right to it is decided again.
const (
	logFollowEvery   = time.Second
	logFollowRecheck = time.Minute
	logFollowMax     = time.Hour
)

// StreamEventSourceLogs streams one instance's stdout, or stderr, of one
// start, the latest by default, from the stored chunks. The Orker's own
// lines are in both. Where the rolling window dropped lines, dropped_bytes
// says how many. A follow ends when the instance starts again, so a reader
// asks for the newer start.
func (s *Service) StreamEventSourceLogs(ctx context.Context, req *connect.Request[orkstackv1.StreamEventSourceLogsRequest], stream *connect.ServerStream[orkstackv1.StreamEventSourceLogsResponse]) error {
	store, err := s.sourceReadGuard()
	if err != nil {
		return err
	}
	ns, err := sourceNamespace(req.Msg.GetNamespace())
	if err != nil {
		return err
	}
	if err := sourceName(req.Msg.GetName()); err != nil {
		return err
	}
	if req.Msg.GetInstance() < 0 || req.Msg.GetStart() < 0 || req.Msg.GetFromSeq() < 0 {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("instance, start and from_seq are not negative"))
	}
	src, err := store.Get(ctx, ns, req.Msg.GetName())
	if err != nil {
		return sourceStoreError(err, ns, req.Msg.GetName())
	}
	if err := s.recheckSource(ctx, authz.PermEventSourceLogsRead, src); err != nil {
		return err
	}
	logs, ok := s.logs.(instanceLogs)
	if !ok {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("this engine has no log store that holds instances' logs"))
	}
	index := int(req.Msg.GetInstance())
	starts, err := logs.InstanceStarts(ctx, src.GetId(), index)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf("instance %d's logs could not be listed: %w", index, err))
	}
	n := int(req.Msg.GetStart())
	if n == 0 {
		n = len(starts)
	}
	if len(starts) == 0 || n > len(starts) {
		return connect.NewError(connect.CodeNotFound, fmt.Errorf("instance %d of event source %q has %d starts with a log", index, src.GetName(), len(starts)))
	}
	start := starts[n-1]
	cursor := req.Msg.GetFromSeq()
	checked := s.now()
	// A follow ends after an hour; a reader that wants more asks again, from
	// the last seq it had.
	ends := checked.Add(logFollowMax)
	for {
		chunks, listed, err := logs.ReadInstanceLogChunks(ctx, start, cursor, logChunkPage)
		if err != nil {
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("instance %d's log could not be read: %w", index, err))
		}
		for _, c := range chunks {
			data, dropped := streamOf(c.Data, req.Msg.GetStderr())
			if err := stream.Send(&orkstackv1.StreamEventSourceLogsResponse{Data: data, Seq: c.Seq, DroppedBytes: dropped, Start: int32(n)}); err != nil {
				return err
			}
			cursor = c.Seq
		}
		// What was listed and gone is moved past, as what was sent is.
		more := listed > cursor
		cursor = max(cursor, listed)
		if more && len(chunks) < logChunkPage {
			continue
		}
		if len(chunks) == logChunkPage {
			continue
		}
		if !req.Msg.GetFollow() || !s.now().Before(ends) {
			return nil
		}
		// A follow is held to the caller's right to read the logs as it
		// stands, not only as it stood when it began.
		if s.now().Sub(checked) >= logFollowRecheck {
			if err := s.recheckSource(ctx, authz.PermEventSourceLogsRead, src); err != nil {
				return err
			}
			checked = s.now()
		}
		// A newer start ends the follow of this one.
		if now, err := logs.InstanceStarts(ctx, src.GetId(), index); err == nil && len(now) > n {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(logFollowEvery):
		}
	}
}

// streamOf is a chunk's lines of one stream, the Orker's own lines with
// them, and how many bytes of that stream its notes say were dropped.
func streamOf(chunk []byte, stderr bool) ([]byte, int64) {
	var out strings.Builder
	var dropped int64
	for line := range strings.SplitSeq(strings.TrimSuffix(string(chunk), "\n"), "\n") {
		if m := droppedNote.FindStringSubmatch(line); m != nil {
			if (m[2] == "stderr") == stderr {
				// Any line can look like the Orker's: the sum is bounded, not
				// trusted.
				if n, err := strconv.ParseInt(m[1], 10, 64); err == nil && n > 0 && dropped <= math.MaxInt64-n {
					dropped += n
				}
			}
		}
		text, isErr := logstream.DecodeStreamLine(line)
		if isErr != stderr && !strings.HasPrefix(line, "[ork] ") {
			continue
		}
		out.WriteString(text)
		out.WriteByte('\n')
	}
	return []byte(out.String()), dropped
}
