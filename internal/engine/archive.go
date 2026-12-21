package engine

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The archive body is JSON Lines. Line one is the run's terminal snapshot;
// every line after it is one event, in sequence order:
//
//	{"kind":"run","run":{"id":"ork-…","status":"STATUS_SUCCEEDED",…}}
//	{"kind":"event","event":{"runId":"ork-…","sequence":"1",…}}
//	{"kind":"event","event":{"runId":"ork-…","sequence":"2",…}}
//
// Events alone cannot rebuild a run — they carry no orkflow name, no task
// outputs and no artifacts — so the snapshot leads the file. Reading the first
// line is enough to answer `run get`; reading the rest replays the run's whole
// history. Each line is canonical protojson compacted to a single line, so the
// body round-trips exactly and stays greppable.
//
// A run whose stream has a gap when it is archived — an earlier generation's
// event segment missing from object storage, or altered, or numbers its
// history never published (UnpublishedEventsReason) — has one gap line per
// range, in sequence order among the events, so the archive records the gap
// explicitly rather than dropping the run:
//
//	{"kind":"gap","gap":{"first":1201,"last":2400,"reason":"segment object missing"}}
const (
	// ArchiveKindRun marks the snapshot line.
	ArchiveKindRun = "run"
	// ArchiveKindEvent marks an event line.
	ArchiveKindEvent = "event"
	// ArchiveKindGap marks a line recording a gap in the run's events: a range
	// lost before archiving, or one never published.
	ArchiveKindGap = "gap"
	// ArchiveKindLoss marks a line stating, in the engine's own sentence, a
	// part of the run's record that was lost before it was archived: the
	// record of its tasks, or the plan it started with. The run's error says
	// the same; this line is what an evidence bundle reads, since nothing a
	// task wrote can be one.
	ArchiveKindLoss = "loss"
	// ArchiveLossMaxBytes bounds one loss line's sentence: the engine's are
	// one sentence each, and a verifier reads no longer one.
	ArchiveLossMaxBytes = 4096
	// ArchiveLossesMax is how many loss lines a read of the run keeps: the engine
	// writes a handful, and the field is display only.
	ArchiveLossesMax = 16
	// DefaultArchivePageSize bounds an unlimited archive query, so a list never
	// fetches an unbounded number of bodies.
	DefaultArchivePageSize = 200
	// archiveFetchConcurrency bounds parallel body reads for one query.
	archiveFetchConcurrency = 8
)

// archiveLine is one JSONL record. The payloads stay raw so protojson owns the
// encoding of every protobuf message.
type archiveLine struct {
	Kind  string             `json:"kind"`
	Run   stablejson.RawJSON `json:"run,omitzero"`
	Event stablejson.RawJSON `json:"event,omitzero"`
	Gap   *EventGap          `json:"gap,omitzero"`
	Loss  string             `json:"loss,omitzero"`
}

// EventGap is a range of a run's event sequence its stream does not hold,
// for one of two causes: lost from object storage before the run was
// archived (an earlier generation's event segment that was missing or failed
// verification), or never published (numbers the run used without an event,
// Unpublished). First and Last are inclusive.
type EventGap struct {
	First  int64  `json:"first"`
	Last   int64  `json:"last"`
	Reason string `json:"reason"`
}

// UnpublishedEventsReason is the reason of a gap whose numbers the run never
// published (noteSkipped), and what tells it from a loss: every other
// gap's reason says how its events were lost. internal/evidence carries the
// same text, for the bundle's notice.
const UnpublishedEventsReason = "the run's history holds no event under these numbers"

// Unpublished reports whether the gap's numbers were never published, rather
// than their events lost from object storage.
func (g EventGap) Unpublished() bool { return g.Reason == UnpublishedEventsReason }

// ErrArchivedEventsLost reports an archived run whose stream records a gap:
// events lost from object storage before it was archived, numbers it never
// published, or events too large to keep in its archive. The run's outcome
// and its other events are intact.
var ErrArchivedEventsLost = errors.New("events of the run are missing from its archive")

// ArchivedEventsLostError names every range an archived run's stream does not
// hold. It wraps ErrArchivedEventsLost.
type ArchivedEventsLostError struct {
	RunID string
	Gaps  []EventGap
}

func (e *ArchivedEventsLostError) Error() string {
	var lost, unpublished, tooLarge []string
	for _, gap := range e.Gaps {
		switch {
		case gap.Unpublished():
			unpublished = append(unpublished, fmt.Sprintf("%d–%d", gap.First, gap.Last))
		case gap.TooLarge():
			tooLarge = append(tooLarge, fmt.Sprintf("%d–%d", gap.First, gap.Last))
		default:
			lost = append(lost, fmt.Sprintf("%d–%d (%s)", gap.First, gap.Last, gap.Reason))
		}
	}
	var clauses []string
	if len(lost) > 0 {
		clauses = append(clauses, fmt.Sprintf("events %s of run %s were lost from object storage before the run was archived",
			strings.Join(lost, ", "), e.RunID))
	}
	if len(unpublished) > 0 {
		clauses = append(clauses, fmt.Sprintf("events %s of run %s were never published (%s)",
			strings.Join(unpublished, ", "), e.RunID, UnpublishedEventsReason))
	}
	if len(tooLarge) > 0 {
		clauses = append(clauses, fmt.Sprintf("events %s of run %s were too large to keep in its archive (%s)",
			strings.Join(tooLarge, ", "), e.RunID, EventsTooLargeReason))
	}
	return strings.Join(clauses, "; ")
}

func (e *ArchivedEventsLostError) Unwrap() error { return ErrArchivedEventsLost }

// StreamGapEvent is what a live read of a run's stream serves for numbers the
// run used without publishing an event: a STREAM_GAP event numbered with the
// last of them, naming them all. No history, bus or archive holds it; a resume
// past its number does not see it again. at is when the event after them
// happened, or the last event before them when none follows yet.
func StreamGapEvent(runID string, first, last int64, at *timestamppb.Timestamp) *orkstackv1.Event {
	return &orkstackv1.Event{
		RunId:    runID,
		Sequence: last,
		Type:     orkstackv1.EventType_EVENT_TYPE_STREAM_GAP,
		Message: fmt.Sprintf("events %d–%d of this run were never published (%s)",
			first, last, UnpublishedEventsReason),
		Timestamp: at,
	}
}

// MarshalRunArchive renders a run and its events as the archive body, with
// one gap line per gap in the events, placed after the events that precede
// it.
func MarshalRunArchive(run *orkstackv1.Run, events []*orkstackv1.Event, gaps ...EventGap) ([]byte, error) {
	return MarshalRunArchiveStating(run, events, nil, gaps...)
}

// MarshalRunArchiveStating is MarshalRunArchive for a run whose record lost
// what losses state: one loss line each, after the run line.
func MarshalRunArchiveStating(run *orkstackv1.Run, events []*orkstackv1.Event, losses []string, gaps ...EventGap) ([]byte, error) {
	if run.GetId() == "" {
		return nil, fmt.Errorf("engine: archive run: run id is required")
	}
	var body bytes.Buffer
	runJSON, err := marshalArchiveMessage(run)
	if err != nil {
		return nil, fmt.Errorf("engine: archive run %q: %w", run.GetId(), err)
	}
	if err := appendArchiveLine(&body, archiveLine{Kind: ArchiveKindRun, Run: runJSON}); err != nil {
		return nil, fmt.Errorf("engine: archive run %q: %w", run.GetId(), err)
	}
	for _, loss := range losses {
		if strings.TrimSpace(loss) == "" || len(loss) > ArchiveLossMaxBytes {
			return nil, fmt.Errorf("engine: archive run %q: a loss that is empty or over %d bytes", run.GetId(), ArchiveLossMaxBytes)
		}
		if err := appendArchiveLine(&body, archiveLine{Kind: ArchiveKindLoss, Loss: loss}); err != nil {
			return nil, fmt.Errorf("engine: archive run %q: loss: %w", run.GetId(), err)
		}
	}
	pending := append([]EventGap(nil), gaps...)
	sort.SliceStable(pending, func(i, j int) bool { return pending[i].First < pending[j].First })
	writeGapsBefore := func(sequence int64) error {
		for len(pending) > 0 && pending[0].First < sequence {
			gap := pending[0]
			pending = pending[1:]
			if err := appendArchiveLine(&body, archiveLine{Kind: ArchiveKindGap, Gap: &gap}); err != nil {
				return fmt.Errorf("engine: archive run %q: gap %d–%d: %w", run.GetId(), gap.First, gap.Last, err)
			}
		}
		return nil
	}
	for _, event := range events {
		if err := writeGapsBefore(event.GetSequence()); err != nil {
			return nil, err
		}
		eventJSON, err := marshalArchiveMessage(event)
		if err != nil {
			return nil, fmt.Errorf("engine: archive run %q: event %d: %w",
				run.GetId(), event.GetSequence(), err)
		}
		if err := appendArchiveLine(&body, archiveLine{Kind: ArchiveKindEvent, Event: eventJSON}); err != nil {
			return nil, fmt.Errorf("engine: archive run %q: event %d: %w",
				run.GetId(), event.GetSequence(), err)
		}
	}
	if err := writeGapsBefore(math.MaxInt64); err != nil {
		return nil, err
	}
	return body.Bytes(), nil
}

// UnmarshalRunArchiveGaps returns the gap lines of an archive body, in the
// order they were written; nil for a body with no gap in its events.
func UnmarshalRunArchiveGaps(body []byte) ([]EventGap, error) {
	var gaps []EventGap
	for number, raw := range bytes.Split(body, []byte("\n")) {
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		var record archiveLine
		if err := json.Unmarshal(line, &record); err != nil {
			return nil, fmt.Errorf("engine: read archive line %d: %w", number+1, err)
		}
		if record.Kind != ArchiveKindGap {
			continue
		}
		if record.Gap == nil || record.Gap.First < 1 || record.Gap.Last < record.Gap.First {
			return nil, fmt.Errorf("engine: read archive line %d: malformed gap", number+1)
		}
		gaps = append(gaps, *record.Gap)
	}
	return gaps, nil
}

// UnmarshalRunArchiveLosses returns the loss lines of an archive body, in
// the order they were written; nil for a body that states none.
func UnmarshalRunArchiveLosses(body []byte) ([]string, error) {
	var losses []string
	for number, raw := range bytes.Split(body, []byte("\n")) {
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		var record archiveLine
		if err := json.Unmarshal(line, &record); err != nil {
			return nil, fmt.Errorf("engine: read archive line %d: %w", number+1, err)
		}
		if record.Kind != ArchiveKindLoss {
			continue
		}
		if strings.TrimSpace(record.Loss) == "" || len(record.Loss) > ArchiveLossMaxBytes {
			return nil, fmt.Errorf("engine: read archive line %d: a loss that is empty or over %d bytes", number+1, ArchiveLossMaxBytes)
		}
		losses = append(losses, record.Loss)
	}
	return losses, nil
}

// UnmarshalRunArchive reverses MarshalRunArchive. A body with no run line is
// rejected: the archive would not be able to answer `run get`.
func UnmarshalRunArchive(body []byte) (*orkstackv1.Run, []*orkstackv1.Event, error) {
	var (
		run    *orkstackv1.Run
		events []*orkstackv1.Event
		opts   = protojson.UnmarshalOptions{DiscardUnknown: true}
	)
	for number, raw := range bytes.Split(body, []byte("\n")) {
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		var record archiveLine
		if err := json.Unmarshal(line, &record); err != nil {
			return nil, nil, fmt.Errorf("engine: read archive line %d: %w", number+1, err)
		}
		switch record.Kind {
		case ArchiveKindRun:
			decoded := &orkstackv1.Run{}
			if err := opts.Unmarshal(record.Run, decoded); err != nil {
				return nil, nil, fmt.Errorf("engine: read archive line %d: run: %w", number+1, err)
			}
			BoundErrorCauses(decoded)
			run = decoded
		case ArchiveKindEvent:
			decoded := &orkstackv1.Event{}
			if err := opts.Unmarshal(record.Event, decoded); err != nil {
				return nil, nil, fmt.Errorf("engine: read archive line %d: event: %w", number+1, err)
			}
			events = append(events, decoded)
		case ArchiveKindGap, ArchiveKindLoss:
			// Read by UnmarshalRunArchiveGaps and UnmarshalRunArchiveLosses;
			// the run and its events are whole without them.
		default:
			return nil, nil, fmt.Errorf("engine: read archive line %d: unknown kind %q", number+1, record.Kind)
		}
	}
	if run == nil {
		return nil, nil, fmt.Errorf("engine: read archive: no %q line", ArchiveKindRun)
	}
	return run, events, nil
}

// errArchiveKindUnknown is a line of a kind this release does not know, as a
// later one's: it says nothing of whether the record is good.
var errArchiveKindUnknown = errors.New("unknown kind")

// UnmarshalRunLine decodes only the archive body's run line: what `run get`
// and a list page need. MarshalRunArchive writes it first, so the read stops
// at line one and no event line is decoded; a body whose run line is not the
// first is still read correctly, with every line before it skipped unparsed
// beyond its kind. A body with no run line is the error UnmarshalRunArchive
// returns.
func UnmarshalRunLine(body []byte) (*orkstackv1.Run, error) {
	opts := protojson.UnmarshalOptions{DiscardUnknown: true}
	for number := 1; len(body) > 0; number++ {
		raw := body
		if i := bytes.IndexByte(body, '\n'); i >= 0 {
			raw, body = body[:i], body[i+1:]
		} else {
			body = nil
		}
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		var kind struct {
			Kind string             `json:"kind"`
			Run  stablejson.RawJSON `json:"run,omitzero"`
		}
		if err := json.Unmarshal(line, &kind); err != nil {
			return nil, fmt.Errorf("engine: read archive line %d: %w", number, err)
		}
		switch kind.Kind {
		case ArchiveKindRun:
			decoded := &orkstackv1.Run{}
			if err := opts.Unmarshal(kind.Run, decoded); err != nil {
				return nil, fmt.Errorf("engine: read archive line %d: run: %w", number, err)
			}
			BoundErrorCauses(decoded)
			decoded.ArchiveLosses = leadingLosses(body)
			return decoded, nil
		case ArchiveKindEvent, ArchiveKindGap, ArchiveKindLoss:
		default:
			return nil, fmt.Errorf("engine: read archive line %d: %w %q", number, errArchiveKindUnknown, kind.Kind)
		}
	}
	return nil, fmt.Errorf("engine: read archive: no %q line", ArchiveKindRun)
}

// leadingLosses is the loss lines that follow the run line, where
// MarshalRunArchiveStating writes them, read by each line's kind and ending at
// the first line of another kind: a body is never read whole for them, since
// an event line can be large. A loss that cannot be read is dropped, never an
// error: the field is for display, and a run must stay readable. At most
// ArchiveLossesMax are kept. body is what follows the run line.
func leadingLosses(body []byte) []string {
	var losses []string
	for len(body) > 0 {
		raw := body
		if i := bytes.IndexByte(body, '\n'); i >= 0 {
			raw, body = body[:i], body[i+1:]
		} else {
			body = nil
		}
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}
		if len(line) > ArchiveLossMaxBytes+64 {
			return losses // not a loss line, whatever it says of itself
		}
		var record archiveLine
		if err := json.Unmarshal(line, &record); err != nil || record.Kind != ArchiveKindLoss {
			return losses
		}
		if strings.TrimSpace(record.Loss) == "" || len(record.Loss) > ArchiveLossMaxBytes {
			continue
		}
		if len(losses) == ArchiveLossesMax {
			return losses
		}
		losses = append(losses, record.Loss)
	}
	return losses
}

func appendArchiveLine(out *bytes.Buffer, line archiveLine) error {
	encoded, err := stablejson.Marshal(line)
	if err != nil {
		return fmt.Errorf("encode %s line: %w", line.Kind, err)
	}
	out.Write(encoded)
	out.WriteByte('\n')
	return nil
}

// marshalArchiveMessage renders one protobuf message as compact single-line
// JSON. protojson deliberately varies its whitespace, so the output is
// re-compacted: an archive line must be one line, and identical input must
// produce identical bytes.
func marshalArchiveMessage(m proto.Message) (stablejson.RawJSON, error) {
	raw, err := protojson.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("encode %T: %w", m, err)
	}
	var compact bytes.Buffer
	if err := stablejson.Compact(&compact, raw); err != nil {
		return nil, fmt.Errorf("compact %T: %w", m, err)
	}
	return compact.Bytes(), nil
}

// ArchiveQuery selects archived runs. Zero values mean "no filter".
type ArchiveQuery struct {
	// Namespace selects one namespace. It is the index key's outermost
	// segment, so naming one narrows the scan instead of filtering it.
	Namespace   string
	OrkflowName string
	Status      orkstackv1.Status
	// Since is the inclusive lower bound, Until the exclusive upper bound, on
	// the run's creation time.
	Since         time.Time
	Until         time.Time
	BeforeCreated time.Time
	BeforeID      string
	// OriginKind selects the origin index instead of the run index; OriginID
	// narrows it to one originating object (an origin.kind and origin.id
	// equals filter). A run archived with no origin is matched by neither.
	OriginKind orkstackv1.RunOriginKind
	OriginID   string
	// RootRunID selects the root index instead, ahead of the origin index
	// (artifacts.RunQuery.RootRunID). A run archived with no root is matched
	// by no root filter.
	RootRunID string
	// Keep is the residual filter set. It is evaluated on indexProjection of
	// each index entry during the key scan, so a key it rejects is never
	// hydrated; nil keeps every entry the fields above keep.
	Keep func(*orkstackv1.Run) bool
	// Limit caps the runs returned, newest first. 0 means DefaultArchivePageSize
	// unless Exhaustive is set, in which case zero means every matching entry.
	Limit      int
	Exhaustive bool
}

// RunArchiver is the engine's view of the run archive: it owns the protobuf
// encoding, while pkg/artifacts owns object keys, prefix scans and storage.
type RunArchiver struct {
	archive artifacts.RunArchive
	// forceCancel and authMode check the record a force-canceled run carries.
	forceCancel ForceCancelVerifier
	authMode    func() string
	// resumes are what earlier endings list.
	resumes resumeLists
	// bodyLimit is the largest body stored; see WithBodyLimit.
	bodyLimit int64
}

// EventsTooLargeReason is the reason of the one gap line that stands for a
// run's events when its whole archive body would be over what the archive
// reads back (artifacts.MaxArchiveBodyBytes). The run line, with its outcome,
// is kept.
const EventsTooLargeReason = "the run's events are larger than its archive can hold, so the archive keeps its outcome and not these events"

// TooLarge reports whether the gap's events were dropped for their size
// (EventsTooLargeReason), rather than lost from object storage or never
// published.
func (g EventGap) TooLarge() bool { return g.Reason == EventsTooLargeReason }

// WithBodyLimit sets the largest archive body this archiver stores; the
// default is artifacts.MaxArchiveBodyBytes, the largest one is read back at.
// A body over it is stored with its events as one gap line.
func (a *RunArchiver) WithBodyLimit(max int64) *RunArchiver {
	if a != nil {
		a.bodyLimit = max
	}
	return a
}

// WithForceCancelVerifier wires what checks the record of a force-canceled
// run (showForceCancel), and the deployment's authentication mode. Without it
// every archived force cancel is shown as asserted.
func (a *RunArchiver) WithForceCancelVerifier(v ForceCancelVerifier, mode func() string) *RunArchiver {
	if a != nil {
		a.forceCancel, a.authMode = v, mode
	}
	return a
}

// NewRunArchiver wraps a storage archive. A nil archive yields a nil archiver,
// which every caller treats as "archiving is switched off".
func NewRunArchiver(archive artifacts.RunArchive) *RunArchiver {
	if archive == nil {
		return nil
	}
	return &RunArchiver{archive: archive}
}

// Archive writes a finished run and all of its events. It is safe to call more
// than once for the same run: the stored body is immutable, so a retry, a
// replay or a second writer converges on the first archived copy.
//
// The index time comes from the run itself (created, else started, else
// finished), never from the clock, so repeated calls address the same keys.
//
// gaps are the ranges missing from the stream when it is archived, lost or
// never published (EventsForArchive); each becomes a gap line, so the archive
// says what it is missing.
//
// It archives a run's first ending; ArchiveEnding archives any.
func (a *RunArchiver) Archive(ctx context.Context, run *orkstackv1.Run, events []*orkstackv1.Event, gaps ...EventGap) error {
	return a.ArchiveEnding(ctx, run, 0, events, gaps...)
}

// ArchiveEnding is Archive for the ending under scope: 0 for the run's first,
// else that of the resume it followed. Each ending has a body of its own.
func (a *RunArchiver) ArchiveEnding(ctx context.Context, run *orkstackv1.Run, scope uint64, events []*orkstackv1.Event, gaps ...EventGap) error {
	return a.archiveEnding(ctx, run, scope, events, nil, gaps)
}

// ArchiveRead is ArchiveEnding for an ending read from the run's history:
// its events, its gaps and the losses its record states.
func (a *RunArchiver) ArchiveRead(ctx context.Context, run *orkstackv1.Run, read ArchiveRead) error {
	return a.archiveEnding(ctx, run, read.Scope, read.Events, read.Losses, read.Gaps)
}

func (a *RunArchiver) archiveEnding(ctx context.Context, run *orkstackv1.Run, scope uint64, events []*orkstackv1.Event,
	losses []string, gaps []EventGap) error {
	if a == nil {
		return nil
	}
	if run.GetOrkflowName() == "" {
		return fmt.Errorf("engine: archive run %q: orkflow name is required", run.GetId())
	}
	if scope > 0 {
		listed, err := a.withResumes(ctx, run, scope)
		if err != nil {
			return fmt.Errorf("engine: archive run %q ending %d: %w", run.GetId(), scope, err)
		}
		run = listed
	}
	body, err := MarshalRunArchiveStating(run, events, losses, gaps...)
	if err != nil {
		return err
	}
	if body, err = a.fitBody(ctx, run, body, events, losses, gaps); err != nil {
		return err
	}
	record := runRecordOf(run)
	record.Scope, record.JSONL, record.ObjectIDs = scope, body, runObjectIDs(run)
	if record.Status == "" {
		return fmt.Errorf("engine: archive run %q: status is unspecified", run.GetId())
	}
	if _, keeps := a.archive.(artifacts.RunEndingStore); scope > 0 && !keeps {
		return fmt.Errorf("engine: archive run %q ending %d: the archive keeps one ending a run", run.GetId(), scope)
	}
	if err := a.archive.PutRun(ctx, record); err != nil {
		return fmt.Errorf("engine: archive run %q: %w", run.GetId(), err)
	}
	return nil
}

// fitBody keeps an archive body within what the archive reads back. One that
// would be over it is stored as the run's outcome with the least dropped, and
// a loss line or gap line for what is: refusing it would leave the run
// unarchived until the cluster deletes it.
//
// When the events are what made it too large, they are replaced by gap lines
// over their whole range (the gaps the body already records keep their lines
// and reasons). When the run line itself is too large, its task rows are
// dropped first, keeping the events when all of them fit; then the events too;
// then, last, the input and output. Each step says what it dropped. A body
// that no step brings under the limit is refused, never stored over it.
func (a *RunArchiver) fitBody(ctx context.Context, run *orkstackv1.Run, body []byte, events []*orkstackv1.Event,
	losses []string, gaps []EventGap) ([]byte, error) {
	limit := a.bodyLimit
	if limit <= 0 {
		limit = artifacts.MaxArchiveBodyBytes
	}
	if int64(len(body)) <= limit {
		return body, nil
	}
	bodyBytes := len(body)
	runLine := int64(len(body))
	if i := bytes.IndexByte(body, '\n'); i >= 0 {
		runLine = int64(i)
	}
	body = nil // the alternatives below are built one at a time, beside nothing larger
	tooLarge := tooLargeGaps(events, gaps)
	fits := func(b []byte, err error) ([]byte, bool, error) {
		return b, err == nil && int64(len(b)) <= limit, err
	}
	if runLine <= limit && (len(events) > 0 || len(gaps) > 0) {
		slog.ErrorContext(ctx, "archive: the run's events are over what an archive can hold, so it keeps the run's outcome and records them as too large",
			"run_id", run.GetId(), "body_bytes", bodyBytes, "limit_bytes", limit, "events", len(events))
		if b, ok, err := fits(MarshalRunArchiveStating(run, nil, losses, tooLarge...)); err != nil || ok {
			return b, err
		}
	}
	slog.ErrorContext(ctx, "archive: the run is over what an archive can hold with its task rows, so it keeps the run's outcome and drops them",
		"run_id", run.GetId(), "body_bytes", bodyBytes, "limit_bytes", limit, "task_rows", len(run.GetTaskRuns()))
	// The sentences of the reduction come first: a read keeps at most
	// ArchiveLossesMax leading losses, and ArchiveDroppedRows and
	// ArchiveDroppedPayloads must find these among them.
	for _, payloads := range []bool{false, true} {
		reduced, lost := runWithoutRows(run, payloads), reductionsFirst([]string{RunRowsTooLargeSentence}, losses)
		if payloads {
			lost = reductionsFirst([]string{RunRowsTooLargeSentence, RunPayloadsTooLargeSentence}, losses)
		}
		if b, ok, err := fits(MarshalRunArchiveStating(reduced, events, lost, gaps...)); err != nil || ok {
			return b, err
		}
		if b, ok, err := fits(MarshalRunArchiveStating(reduced, nil, lost, tooLarge...)); err != nil || ok {
			return b, err
		}
	}
	return nil, fmt.Errorf("engine: the archive of run %s is over %d bytes even reduced to its outcome", run.GetId(), limit)
}

// runWithoutRows is run without its task rows and, with payloads set, its
// input and output too. It shares run's other fields, which it only reads.
func runWithoutRows(run *orkstackv1.Run, payloads bool) *orkstackv1.Run {
	reduced := &orkstackv1.Run{}
	run.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch fd.Name() {
		case "task_runs":
		case "input", "output":
			if !payloads {
				reduced.ProtoReflect().Set(fd, v)
			}
		default:
			reduced.ProtoReflect().Set(fd, v)
		}
		return true
	})
	return reduced
}

// tooLargeGaps is the gap lines that stand for events too large to keep: the
// gaps the body already records keep their lines and reasons, and the events
// between them become one too-large gap per run of consecutive events, so
// the lines still tile the run's sequence.
func tooLargeGaps(events []*orkstackv1.Event, gaps []EventGap) []EventGap {
	kept := append([]EventGap(nil), gaps...)
	sort.SliceStable(kept, func(i, j int) bool { return kept[i].First < kept[j].First })
	sorted := append([]*orkstackv1.Event(nil), events...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].GetSequence() < sorted[j].GetSequence() })
	var out []EventGap
	var open *EventGap
	flush := func() {
		if open != nil {
			out = append(out, *open)
			open = nil
		}
	}
	for _, e := range sorted {
		for len(kept) > 0 && kept[0].First < e.GetSequence() {
			flush()
			out = append(out, kept[0])
			kept = kept[1:]
		}
		if open != nil && e.GetSequence() != open.Last+1 {
			flush() // the numbers between belong to another ending
		}
		if open == nil {
			open = &EventGap{First: e.GetSequence(), Reason: EventsTooLargeReason}
		}
		open.Last = e.GetSequence()
	}
	flush()
	return append(out, kept...)
}

// RunRowsTooLargeSentence is the loss line of an archive whose run line was
// reduced to the run's outcome, without its task rows, because the whole of
// it was over what an archive is read back at.
const RunRowsTooLargeSentence = "this run's task rows are larger than its archive can hold, so the archive keeps its outcome and not these"

// RunPayloadsTooLargeSentence is the loss line added when dropping the task
// rows was not enough and the run's input and output were dropped too.
const RunPayloadsTooLargeSentence = "this run's input and output are not kept either, because the run is still larger than its archive can hold"

// isReduction reports whether loss says what an archive reduced of a run's
// own line (fitBody), as against what its record lost.
func isReduction(loss string) bool {
	return loss == RunRowsTooLargeSentence || loss == RunPayloadsTooLargeSentence
}

// reductionsHeld are the sentences of an earlier ending's reductions, among
// losses, that still hold for run, a resumed run that ends with that ending's
// task rows: its rows were not kept while it has none, and its input only
// while it has none, because a resumed run holds the input of its own start.
// Only a run that ended failed or canceled is resumed, so it had no output to
// lose; a run that holds its input is never read as one started from nothing
// (ArchiveDroppedPayloads).
func reductionsHeld(losses []string, run *orkstackv1.Run) []string {
	var held []string
	if slices.Contains(losses, RunRowsTooLargeSentence) && len(run.GetTaskRuns()) == 0 {
		held = append(held, RunRowsTooLargeSentence)
	}
	if slices.Contains(losses, RunPayloadsTooLargeSentence) && run.GetInput() == nil {
		held = append(held, RunPayloadsTooLargeSentence)
	}
	return held
}

// reductionsFirst is losses led by first, each sentence once.
func reductionsFirst(first, losses []string) []string {
	out := slices.Clone(first)
	for _, loss := range losses {
		if !slices.Contains(out, loss) {
			out = append(out, loss)
		}
	}
	return out
}

// orderLosses is the loss lines a run keeps of carried, what its earlier
// archive stated, and own, the losses of its own record: the earlier
// archive's reductions that still hold for run first, then its own lines,
// then the earlier archive's other lines, each sentence once, within
// ArchiveLossesMax. A sentence that is empty or over ArchiveLossMaxBytes is
// not one this engine wrote and is dropped. When anything is cut, the last
// line is always the one counting what is not listed, so nothing is dropped
// silently and the run's own lines still fit.
func orderLosses(carried, own []string, run *orkstackv1.Run) []string {
	var out []string
	add := func(sentence string) {
		if strings.TrimSpace(sentence) == "" || len(sentence) > ArchiveLossMaxBytes || slices.Contains(out, sentence) {
			return
		}
		out = append(out, sentence)
	}
	for _, loss := range reductionsHeld(carried, run) {
		add(loss)
	}
	for _, loss := range own {
		add(loss)
	}
	for _, loss := range carried {
		if isReduction(loss) {
			continue
		}
		add(loss)
	}
	if len(out) <= ArchiveLossesMax {
		return out
	}
	cut := len(out) - (ArchiveLossesMax - 1)
	kept := append([]string(nil), out[:ArchiveLossesMax-1]...)
	return append(kept, fmt.Sprintf("%d further losses are not listed; this run's earlier archive holds those it carried", cut))
}

// ArchiveDroppedRows reports whether run was read from an archive that kept
// its outcome and not its task rows (RunRowsTooLargeSentence). Such a run has
// no task to count in any figure derived from task rows.
func ArchiveDroppedRows(run *orkstackv1.Run) bool {
	return slices.Contains(run.GetArchiveLosses(), RunRowsTooLargeSentence)
}

// ArchiveDroppedPayloads reports whether run was read from an archive that
// kept neither its input nor its output (RunPayloadsTooLargeSentence): a run
// started from it again would start with no input.
func ArchiveDroppedPayloads(run *orkstackv1.Run) bool {
	return slices.Contains(run.GetArchiveLosses(), RunPayloadsTooLargeSentence)
}

// runRecordOf is run's archive record without its body: what its index rows
// are rendered from.
func runRecordOf(run *orkstackv1.Run) artifacts.RunRecord {
	return artifacts.RunRecord{
		RunID:     run.GetId(),
		Namespace: run.GetNamespace(),
		// A shared child is indexed under "<owner>/<name>" (OrkflowKey).
		Orkflow: OrkflowKey(run),
		Status:  archiveStatus(run.GetStatus()),
		Time:    RunIndexTime(run),
		// The origin row is written from the snapshot's own origin, so the
		// index carries exactly what the archived body says.
		OriginKind: run.GetOrigin().GetKind(),
		OriginID:   run.GetOrigin().GetId(),
		RootRunID:  run.GetOrigin().GetRootRunId(),
	}
}

// RetireEarlierRows removes the index rows of the endings a resume under scope
// set aside: run goes on, so no list says it ended. It does nothing once that
// resume's own ending is archived, whose rows have replaced them.
func (a *RunArchiver) RetireEarlierRows(ctx context.Context, run *orkstackv1.Run, scope uint64) error {
	if a == nil || scope == 0 || run.GetOrkflowName() == "" {
		return nil
	}
	store, ok := a.archive.(artifacts.RunEndingStore)
	if !ok {
		return fmt.Errorf("engine: retire the earlier rows of run %q: the archive keeps one ending a run", run.GetId())
	}
	endings, err := store.RunEndings(ctx, run.GetId())
	if err != nil {
		return fmt.Errorf("engine: retire the earlier rows of run %q: %w", run.GetId(), err)
	}
	for _, archived := range endings.Archived {
		if archived >= scope {
			return nil
		}
	}
	record := runRecordOf(run)
	record.Scope = scope - 1
	for _, status := range []orkstackv1.Status{
		orkstackv1.Status_STATUS_SUCCEEDED, orkstackv1.Status_STATUS_FAILED, orkstackv1.Status_STATUS_CANCELED,
	} {
		record.Status = archiveStatus(status)
		if err := store.RetireRows(ctx, record); err != nil {
			return err
		}
	}
	return nil
}

func runObjectIDs(run *orkstackv1.Run) []string {
	var ids []string
	appendRef := func(ref *orkstackv1.ArtifactRef) {
		if objectID, ok := artifacts.ObjectIDFromURI(ref.GetUri()); ok {
			ids = append(ids, objectID)
		}
	}
	appendRow := func(taskRun *orkstackv1.TaskRun) {
		for _, ref := range taskRun.GetArtifacts() {
			appendRef(ref)
		}
		for _, ref := range taskRun.GetSystemArtifacts() {
			appendRef(ref)
		}
		appendRef(taskRun.GetValuesRef())
	}
	// What a child received and what a composed task passed are objects
	// this run claimed while it was open (composed_artifacts.go): listing
	// them is what releases those claims when the run retires.
	for _, received := range run.GetInputArtifacts() {
		appendRef(received.GetArtifact())
	}
	for _, taskRun := range run.GetTaskRuns() {
		for _, passed := range taskRun.GetChild().GetInputArtifacts() {
			appendRef(passed.GetArtifact())
		}
		appendRow(taskRun)
		// A fan-out's items hold the references; the node holds none. Every
		// item's objects get their markers, so provenance and the cleanup
		// worker's reference accounting see them (docs/DSL.md "Fan-out").
		for _, item := range taskRun.GetItems() {
			appendRow(item)
		}
	}
	return ids
}

// ErrNoObjectIndex reports an archive backend that cannot list object
// references. Neither shipped backend is one; a fake may be.
var ErrNoObjectIndex = fmt.Errorf("run archive has no object reference index")

// ObjectReferences lists the run ids holding a marker on objectID: the
// reverse index PutRun maintains for cleanup refcounting, read keys only.
//
// A nil archiver is ErrNoRunArchive, not an empty list, on TallyRuns's terms:
// "no archive" and "no reference" are opposite facts and must not render
// alike.
func (a *RunArchiver) ObjectReferences(ctx context.Context, objectID string) ([]string, error) {
	if a == nil {
		return nil, ErrNoRunArchive
	}
	lister, ok := a.archive.(artifacts.ObjectReferenceLister)
	if !ok {
		return nil, ErrNoObjectIndex
	}
	return lister.ListObjectReferences(ctx, objectID)
}

// CleanupState returns a run's immutable cleanup record, or an error
// matching artifacts.ErrNotFound when cleanup has not released it.
func (a *RunArchiver) CleanupState(ctx context.Context, runID string) (artifacts.RunCleanupState, error) {
	if a == nil {
		return artifacts.RunCleanupState{}, ErrNoRunArchive
	}
	return a.archive.CleanupState(ctx, runID)
}

// Load returns the archived run and its events.
func (a *RunArchiver) Load(ctx context.Context, runID string) (*orkstackv1.Run, []*orkstackv1.Event, error) {
	if a == nil {
		return nil, nil, fmt.Errorf("engine: load run %q: %w", runID, artifacts.ErrNotFound)
	}
	body, err := a.archive.GetRun(ctx, runID)
	if err != nil {
		return nil, nil, err
	}
	run, events, err := UnmarshalRunArchive(body)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: load run %q: %w", runID, err)
	}
	a.show(ctx, run)
	return run, events, nil
}

// show makes a run read from its body say who force-canceled it only as far
// as the record it carries proves.
func (a *RunArchiver) show(ctx context.Context, run *orkstackv1.Run) {
	mode := ""
	if a.authMode != nil {
		mode = a.authMode()
	}
	showForceCancel(ctx, a.forceCancel, mode, run)
}

// LoadRunBody returns the archive body exactly as stored: the JSONL document
// MarshalRunArchive wrote, one run line then one line per event. It is Load's
// raw half, for a reader that must carry the body byte-for-byte (run evidence)
// rather than re-marshal what Load decoded. A nil archiver and an unknown run
// both answer an error matching artifacts.ErrNotFound, as Load does.
func (a *RunArchiver) LoadRunBody(ctx context.Context, runID string) ([]byte, error) {
	if a == nil {
		return nil, fmt.Errorf("engine: load run body %q: %w", runID, artifacts.ErrNotFound)
	}
	return a.archive.GetRun(ctx, runID)
}

// LoadRun returns just the archived run snapshot. It decodes the body's run
// line only (UnmarshalRunLine): the event lines are fetched with the body but
// never decoded.
func (a *RunArchiver) LoadRun(ctx context.Context, runID string) (*orkstackv1.Run, error) {
	body, err := a.LoadRunBody(ctx, runID)
	if err != nil {
		return nil, err
	}
	run, err := UnmarshalRunLine(body)
	switch {
	case errors.Is(err, errArchiveKindUnknown):
		return nil, fmt.Errorf("engine: load run %q: %w", runID, err)
	case err != nil:
		return nil, fmt.Errorf("engine: load run %q: %w: %w", runID, ErrRunRecordUndecodable, err)
	}
	a.show(ctx, run)
	return run, nil
}

// RunFinishedAt dates an archived run from its archive body's run line: the
// finish the run itself recorded. Cleanup reads it for a run whose execution
// the cluster no longer holds (internal/archive.RunFinishReader). A body that
// is missing, names another run or records no finish is an error, never a
// zero time.
func (a *RunArchiver) RunFinishedAt(ctx context.Context, runID string) (time.Time, error) {
	if a == nil {
		return time.Time{}, fmt.Errorf("engine: date run %q: archiving is switched off", runID)
	}
	run, err := a.LoadRun(ctx, runID)
	if err != nil {
		return time.Time{}, err
	}
	if run.GetId() != runID {
		return time.Time{}, fmt.Errorf("engine: archive body of %q names run %q", runID, run.GetId())
	}
	finished := run.GetFinishedAt()
	if !finished.IsValid() || finished.AsTime().IsZero() {
		return time.Time{}, fmt.Errorf("engine: archive body of %q records no finish time", runID)
	}
	return finished.AsTime(), nil
}

// LoadRunEvents returns just the archived event log, in sequence order. When
// the body records gaps it returns the events it holds AND an
// *ArchivedEventsLostError (matching ErrArchivedEventsLost) naming every
// range, so no caller can mistake a gapped stream for a whole one.
func (a *RunArchiver) LoadRunEvents(ctx context.Context, runID string) ([]*orkstackv1.Event, error) {
	body, err := a.LoadRunBody(ctx, runID)
	if err != nil {
		return nil, err
	}
	_, events, err := UnmarshalRunArchive(body)
	if err != nil {
		return nil, fmt.Errorf("engine: load run %q: %w", runID, err)
	}
	gaps, err := UnmarshalRunArchiveGaps(body)
	if err != nil {
		return nil, fmt.Errorf("engine: load run %q: %w", runID, err)
	}
	if len(gaps) > 0 {
		return events, &ArchivedEventsLostError{RunID: runID, Gaps: gaps}
	}
	return events, nil
}

// ListRuns answers a query: one scan over index keys, then one body read per
// run on the resulting page, decoding only each body's run line. Filtering
// never reads a body. A bounded page of one namespace walks the newest-first
// index and stops at the page, so its cost is set by the page size, not by how
// much history the namespace holds.
func (a *RunArchiver) ListRuns(ctx context.Context, q ArchiveQuery) ([]*orkstackv1.Run, error) {
	if a == nil {
		return nil, nil
	}
	limit := q.Limit
	if limit <= 0 && !q.Exhaustive {
		limit = DefaultArchivePageSize
	}
	entries, err := a.archive.ListRuns(ctx, artifacts.RunQuery{
		Namespace:   q.Namespace,
		Orkflow:     q.OrkflowName,
		Status:      archiveStatus(q.Status),
		Since:       q.Since,
		Until:       q.Until,
		BeforeTime:  q.BeforeCreated,
		BeforeRunID: q.BeforeID,
		OriginKind:  q.OriginKind,
		OriginID:    q.OriginID,
		RootRunID:   q.RootRunID,
		Keep:        archiveKeep(q.Keep),
		Limit:       limit,
		// A bounded page of one namespace walks the newest-first family and
		// stops at the page; the backend keeps the narrower family where one
		// serves the query better (artifacts.RunQuery.Recent).
		Recent: true,
	})
	// A root a key cannot hold was never written as one, so no row is below it.
	// A filter value is the caller's, and this is an answer, not a failure. Only
	// the root's, though: an origin id no key can hold beside it stays the
	// caller's error, as it is without a root.
	if q.RootRunID != "" && errors.Is(err, artifacts.ErrInvalidRunKey) {
		root := artifacts.RunQuery{Namespace: q.Namespace, RootRunID: q.RootRunID}
		if _, _, rootErr := root.ScanPrefix(); rootErr != nil {
			return nil, nil
		}
	}
	if err != nil {
		return nil, err
	}

	runs := make([]*orkstackv1.Run, len(entries))
	errs := make([]error, len(entries))
	var (
		wg    sync.WaitGroup
		slots = make(chan struct{}, archiveFetchConcurrency)
	)
	for i, entry := range entries {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			runs[i], errs[i] = a.loadEntry(ctx, entry)
		}()
	}
	wg.Wait()

	out := make([]*orkstackv1.Run, 0, len(entries))
	for i, run := range runs {
		if errs[i] != nil {
			// An index key whose body is missing is an archive write that
			// stopped short, not a query failure: skip it. The sweep finishes
			// it.
			if errors.Is(errs[i], artifacts.ErrNotFound) {
				continue
			}
			return nil, errs[i]
		}
		out = append(out, run)
	}
	return out, nil
}

// loadEntry loads the ending an index entry is of.
func (a *RunArchiver) loadEntry(ctx context.Context, entry artifacts.RunIndexEntry) (*orkstackv1.Run, error) {
	store, keeps := a.archive.(artifacts.RunEndingStore)
	if !keeps {
		return a.LoadRun(ctx, entry.RunID)
	}
	body, err := store.GetEnding(ctx, entry.RunID, entry.Scope)
	if err != nil {
		return nil, err
	}
	run, err := UnmarshalRunLine(body)
	if err != nil {
		return nil, fmt.Errorf("engine: load run %q: %w", entry.RunID, err)
	}
	a.show(ctx, run)
	return run, nil
}

// archiveKeep adapts a residual run filter to the index scan: the filter sees
// indexProjection(entry), never a body.
func archiveKeep(keep func(*orkstackv1.Run) bool) func(artifacts.RunIndexEntry) bool {
	if keep == nil {
		return nil
	}
	return func(entry artifacts.RunIndexEntry) bool { return keep(indexProjection(entry)) }
}

// indexProjection is the Run an archive index key describes: its id,
// namespace, Orkflow, status (parsed from the key's lowercase segment),
// created_at (the key's stamp, which the archiver wrote from RunIndexTime, so
// it is already RunFilterView's created_at) and, when the entry came from the
// origin index, its origin kind and id. A key whose status names no Status
// projects UNSPECIFIED, which no status filter selects.
func indexProjection(entry artifacts.RunIndexEntry) *orkstackv1.Run {
	owner, name := SplitOrkflowKey(entry.Orkflow)
	run := &orkstackv1.Run{
		Id:               entry.RunID,
		Namespace:        entry.Namespace,
		OrkflowName:      name,
		OrkflowNamespace: owner,
		Status:           orkstackv1.Status(orkstackv1.Status_value["STATUS_"+strings.ToUpper(entry.Status)]),
	}
	if !entry.Time.IsZero() {
		run.CreatedAt = timestamppb.New(entry.Time)
	}
	if entry.OriginKind != orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_UNSPECIFIED {
		run.Origin = &orkstackv1.RunOrigin{Kind: entry.OriginKind, Id: entry.OriginID, RootRunId: entry.RootRunID}
	}
	return run
}

// archiveStatus renders a Status the way an index key spells it: lowercase and
// unprefixed. An unspecified status renders empty, which means "any".
func archiveStatus(status orkstackv1.Status) string {
	if status == orkstackv1.Status_STATUS_UNSPECIFIED {
		return ""
	}
	return artifacts.NormalizeRunStatus(status.String())
}

// RunIndexTime is the instant a run is ordered and indexed by: when it was
// created, so a date range means "runs submitted in this window". It never
// reads the clock — a retried archive write must address the same index key as
// the first attempt, and list ordering must not drift between calls.
//
// Truncated to microseconds because the SAME run reports two different
// precisions depending on which source answers: freshly submitted, its
// CreatedAt carries the full nanosecond value ork stamped at SubmitRun; once
// archived, the value has round-tripped through Temporal's own persistence,
// which keeps only microseconds. Without normalizing, a run that transitions
// from "live only" to "also archived" between two page fetches compares as
// strictly earlier than the cursor built from its own live-precision
// timestamp, and reappears as a duplicate on the next page.
func RunIndexTime(run *orkstackv1.Run) time.Time {
	for _, ts := range []*timestamppb.Timestamp{
		run.GetCreatedAt(), run.GetStartedAt(), run.GetFinishedAt(),
	} {
		if ts != nil {
			return ts.AsTime().Truncate(time.Microsecond)
		}
	}
	return time.Time{}
}
