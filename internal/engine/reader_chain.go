package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// A run that has continued as new is a chain of Temporal executions under one
// workflow id. The reader answers for the chain as one run: the current
// generation from Temporal, earlier generations' events from the immutable
// event segments the run wrote at each switch, and its state right after a
// switch from the checkpoint (or the switch snapshot) the carry names. Neither
// object is execution state: Temporal decided everything they hold.

// ErrEventSegmentUnavailable reports that the events of an earlier
// generation could not be read. It deliberately does NOT match
// artifacts.ErrNotFound: a missing segment of a live run is "unavailable",
// never "no such run" — the inversion scan rules out for snapshots.
var ErrEventSegmentUnavailable = errors.New("engine: an earlier part of the run's event stream is unavailable")

// ErrEventSegmentLost is ErrEventSegmentUnavailable for a failure retrying
// cannot heal: the segment object is gone, or it failed verification.
// errors.Is(lost, ErrEventSegmentUnavailable) holds.
var ErrEventSegmentLost = fmt.Errorf("%w: it was lost from object storage", ErrEventSegmentUnavailable)

// eventsTooLargeError is a read over events an earlier ending's archive
// replaced because they were too large to keep (EventsTooLargeReason). It is
// ErrEventSegmentLost's class, since no retry brings them back, but it says
// what happened to them: they were not lost from object storage, and its
// sentence never says so (docs/STORAGE.md).
type eventsTooLargeError struct {
	runID       string
	first, last int64
}

func (e *eventsTooLargeError) Error() string {
	return fmt.Sprintf("%v: run %s: events %d–%d were too large to keep in its archive",
		ErrEventSegmentUnavailable, e.runID, e.first, e.last)
}

// Unwrap makes errors.Is hold for ErrEventSegmentLost and, through it, for
// ErrEventSegmentUnavailable, the class every caller branches on.
func (e *eventsTooLargeError) Unwrap() error { return ErrEventSegmentLost }

// scanState is what one scan carries across the executions of a chain.
type scanState struct {
	projection *runProjection
	// ending is the ending the walk built for a run that closed failed with
	// none of its own (SynthesizedTerminalEvent), for its webhooks; nil
	// otherwise.
	ending *orkstackv1.Event
	// failedTask is the task of the first TASK_FAILED event read since the
	// newest reset: the task a run that ends with no terminal event of its
	// own failed at (RunClose). A reset's base's failures are not this run's.
	failedTask   string
	seen         map[int64]struct{}
	lastSequence int64
	// stopped: a stream delivered the run's terminal event, so the walk ends.
	stopped bool
	// closed: the walk reached an execution's closing event (not a
	// continue-as-new), which loaded the run's snapshot already.
	closed bool
	// carried: the execution being read started from a carry. It decides how
	// its closing event is read (closedExecution).
	carried bool
	// tolerateLostSegments is set on the archive path only: a lost segment is
	// recorded as a gap rather than returned as an error.
	tolerateLostSegments bool
	gaps                 []EventGap
	// lastEventAt is when the last event the walk handled happened.
	lastEventAt *timestamppb.Timestamp
	// forArchive is the archive built from a run's history (readForArchive):
	// the closing event also loads the run's record, tolerating what is lost.
	forArchive bool
	// lastResort: a force cancel's record that cannot be verified now is read
	// as that, not as an error: the archive's last chance.
	lastResort bool
	// scope is the resume that made the execution being read, 0 for none, and
	// filledTo the last event read of the ending it set aside, 0 when that
	// was not read.
	scope    uint64
	filledTo int64
	// began: the run published an event since the reset its scope is of.
	began bool
	// carryRefused: a carry failed verification, so nothing it names was read.
	carryRefused bool
	// recordLoss says what of the run's record could not be recovered, and
	// losses each such loss on its own (lose).
	recordLoss string
	losses     []string
	// resetFrom is the execution the newest reset read was made from, and
	// publishedSinceReset whether this execution published anything after it.
	resetFrom           string
	publishedSinceReset bool
	// endedAsBase is how an execution ended that ran nothing of its own: a
	// reset whose reason names a plan it could not read ended it with no
	// event (asBase), and the run reads as its base left it, ended so.
	endedAsBase *asBaseEnding
	// readAsBase: the walk read the run from the base of such an execution.
	readAsBase bool
	// unread is the gap reason of events the archive's walk could not open
	// and has not yet bounded (skipUnreadable); unreadCount how many it set
	// aside, unreadThrough the highest number their plaintext dedupe keys
	// name, and unreadCarry that a carry did not open, so the numbers before
	// this execution are unread too. withoutKey: the run's final pass, which
	// archives it without the key no engine holds.
	unread        string
	unreadCount   int64
	unreadThrough int64
	unreadCarry   bool
	withoutKey    bool
	// carryLoss says, on the archived record, that earlier histories that
	// did not open could not be numbered (flushUnread).
	carryLoss string
}

// clearUnread forgets the events set aside: they are bounded, or have no
// numbers left to claim.
func (st *scanState) clearUnread() {
	st.unread, st.unreadCount, st.unreadThrough, st.unreadCarry = "", 0, 0, false
}

// asBaseEnding is the close of an execution read as its base (endedAsBase).
type asBaseEnding struct {
	closedAt *timestamppb.Timestamp
	cause    *orkstackv1.Error
}

func newScanState(tolerateLostSegments bool) *scanState {
	return &scanState{
		projection:           &runProjection{},
		seen:                 map[int64]struct{}{},
		tolerateLostSegments: tolerateLostSegments,
	}
}

// noteSkipped handles the numbers after the last one the walk reached, up to
// and including through: the run used them without publishing an event (emit,
// when object storage refuses an event's record). Every emit runs in the main
// coroutine, so history holds a run's events in sequence order and a number
// passed over is never published later.
//
// The archive path records them as a gap. A live event read serves a
// STREAM_GAP event naming those it has not passed, and carries on. A run read
// looks at no events.
func (st *scanState) noteSkipped(
	runID string,
	through int64,
	at *timestamppb.Timestamp,
	fromSequence int64,
	wantRun bool,
	send func(*orkstackv1.Event) error,
) error {
	first := st.lastSequence + 1
	if through < first {
		if st.tolerateLostSegments && st.unread != "" {
			// The events set aside have no number left before this one.
			slog.Error("archive: events of a run that do not open hold no number of their own; no gap is recorded for them",
				"run_id", runID, "reason", st.unread, "set_aside", st.unreadCount)
			st.clearUnread()
		}
		return nil
	}
	if st.tolerateLostSegments {
		// Events set aside as unreadable are bounded by the next that opens.
		reason := UnpublishedEventsReason
		if st.unread != "" {
			reason = st.unread
			logPayloadGap(runID, first, through, reason)
			st.clearUnread()
		}
		st.gaps = append(st.gaps, EventGap{First: first, Last: through, Reason: reason})
		return nil
	}
	if first = max(first, fromSequence+1); through < first {
		return nil
	}
	gap := StreamGapEvent(runID, first, through, at)
	if send != nil {
		return send(gap)
	}
	if !wantRun {
		st.projection.events = append(st.projection.events, gap)
	}
	return nil
}

// deliver hands one decoded event to the caller — send, or the projection's
// events for an event read — once per sequence, and reports whether the walk
// stops here (a stream at the run's terminal event).
func (st *scanState) deliver(
	event *orkstackv1.Event,
	fromSequence int64,
	wantRun bool,
	send func(*orkstackv1.Event) error,
) (bool, error) {
	if _, duplicate := st.seen[event.GetSequence()]; duplicate {
		return false, nil
	}
	st.seen[event.GetSequence()] = struct{}{}
	if err := st.noteSkipped(event.GetRunId(), event.GetSequence()-1, event.GetTimestamp(), fromSequence, wantRun, send); err != nil {
		return false, err
	}
	if event.GetSequence() > st.lastSequence {
		st.lastSequence = event.GetSequence()
		st.lastEventAt = event.GetTimestamp()
	}
	if event.GetSequence() <= fromSequence {
		if send != nil && isTerminalRunEvent(event) {
			st.stopped = true
			return true, nil
		}
		return false, nil
	}
	if send != nil {
		if err := send(event); err != nil {
			return false, err
		}
		if isTerminalRunEvent(event) {
			st.stopped = true
			return true, nil
		}
		return false, nil
	}
	if !wantRun {
		// A run read never looks at the events, so it never keeps them:
		// GetRun on a 24k-event history allocates none.
		st.projection.events = append(st.projection.events, event)
	}
	return false, nil
}

// decodeCarry decodes a started event's fifth argument: the carry of a
// generation after the first, nil when absent (generation 0, and every start
// made before carries existed).
func decodeCarry(dc converter.DataConverter, attrs *historypb.WorkflowExecutionStartedEventAttributes) (*orkstackv1.RunContinuation, error) {
	payloads := attrs.GetInput().GetPayloads()
	if len(payloads) < 5 {
		return nil, nil
	}
	var carry *orkstackv1.RunContinuation
	if err := dc.FromPayload(payloads[4], &carry); err != nil {
		return nil, fmt.Errorf("decode the saved-state reference of its start: %w", err)
	}
	return carry, nil
}

// adoptCarry folds a carried start into the scan: it checks every reference
// the carry names before anything is read, replays the earlier generations'
// events for an event read, and points the snapshot load at the checkpoint
// (falling back to the switch snapshot) for a run read.
func (r *TemporalRunReader) adoptCarry(
	ctx context.Context,
	dc converter.DataConverter,
	runID string,
	attrs *historypb.WorkflowExecutionStartedEventAttributes,
	carry *orkstackv1.RunContinuation,
	fromSequence int64,
	wantRun bool,
	send func(*orkstackv1.Event) error,
	st *scanState,
) error {
	eventRead := send != nil || !wantRun
	namespace, err := startedNamespace(dc, attrs)
	if err != nil {
		return fmt.Errorf("engine: read the start of run %s: %w", runID, err)
	}
	if err := validateCarry(runID, namespace, carry); err != nil {
		if !eventRead {
			return fmt.Errorf("engine: run %s: its saved state cannot be read: %v", runID, err)
		}
		if !st.tolerateLostSegments {
			return fmt.Errorf("%w: run %s: its saved-state references failed verification: %v",
				ErrEventSegmentLost, runID, err)
		}
		// Archive path: every earlier event is unreadable, recorded as one
		// explicit gap rather than a run that is never archived.
		if last := carry.GetEventSequence(); last > st.lastSequence {
			st.gaps = append(st.gaps, EventGap{First: st.lastSequence + 1, Last: last,
				Reason: "the run's saved-state references failed verification: " + err.Error()})
			st.lastSequence = last
		}
		st.carryRefused = true
	} else if eventRead {
		if err := r.replaySegments(ctx, runID, carry, fromSequence, send, st); err != nil {
			return err
		}
		if st.stopped {
			return nil
		}
		// A whole segment of skipped numbers holds no event for the replay to
		// reach, so what is left of the carried numbers is checked here.
		if err := st.noteSkipped(runID, carry.GetEventSequence(), st.lastEventAt, fromSequence, false, send); err != nil {
			return err
		}
	}
	st.lastSequence = max(st.lastSequence, carry.GetEventSequence())
	// Which ending this is stands even where what the carry names of its events,
	// its state or its resume does not: an ending archived as the run's first
	// would be another's (NewestEnding says the same).
	if scope := carry.GetResume().GetSeqBase(); scope > 0 {
		st.scope = scope
	}
	// Its RUN_RESUMED is in an earlier history, so what it publishes no longer
	// says whether it began.
	st.began = true
	projection := st.projection
	projection.snapshotLoaded = false
	if st.carryRefused {
		// Nothing a refused carry names is ever read.
		projection.checkpoint, projection.switchSnapshot = nil, nil
		projection.snapshotURI, projection.priorSnapshotURI = "", ""
		return nil
	}
	projection.checkpoint = carry.GetCheckpoint()
	projection.switchSnapshot = carry.GetSnapshot()
	projection.snapshotURI = carry.GetCheckpoint().GetUri()
	projection.priorSnapshotURI = carry.GetSnapshot().GetUri()
	return nil
}

// startedNamespace is the OrkStack namespace a start's planned definition
// names ("" when it does not decode, which resolves to default). A key that
// could not be had is an error.
func startedNamespace(dc converter.DataConverter, attrs *historypb.WorkflowExecutionStartedEventAttributes) (string, error) {
	payloads := attrs.GetInput().GetPayloads()
	if len(payloads) < 2 {
		return "", nil
	}
	var wf *orkstackv1.Orkflow
	if err := dc.FromPayload(payloads[1], &wf); errors.Is(err, errPayloadKeyUnavailable) {
		return "", err
	} else if err != nil && payloadcrypt.IsSealed(payloads[1]) {
		return "", err // never the built-in namespace for a run whose own cannot be read
	} else if err != nil {
		return "", nil
	}
	return wf.GetNamespace(), nil
}

// startedBy is the namespace a run was started in and what started it, from
// its first event.
func (r *TemporalRunReader) startedBy(ctx context.Context, runID string, first *historypb.HistoryEvent) (namespace string, origin *RunOrigin, err error) {
	attrs := first.GetWorkflowExecutionStartedEventAttributes()
	payloads := attrs.GetInput().GetPayloads()
	if len(payloads) < 4 {
		return "", nil, fmt.Errorf("engine: a run's start carries %d arguments, want 4", len(payloads))
	}
	dc := r.runConverter(ctx, runID)
	if err := holdOrKeyless(dc, attrs); err != nil {
		return "", nil, fmt.Errorf("engine: run %s: what started it: %w", runID, err)
	}
	var plan RunPlan
	if err := dc.FromPayload(payloads[3], &plan); err != nil {
		return "", nil, fmt.Errorf("engine: decode a run's plan: %w", err)
	}
	namespace, err = startedNamespace(dc, attrs)
	return namespace, plan.Origin, err
}

// longestTaskGrace is LongestTaskGrace of the definition a run was started
// with, LongestTaskGraceUnknown where that cannot be read.
func (r *TemporalRunReader) longestTaskGrace(ctx context.Context, runID string) time.Duration {
	start, err := r.RunStart(ctx, runID)
	var wf *orkstackv1.Orkflow
	if err == nil {
		wf, err = r.RunDefinition(ctx, runID, start)
	}
	if err != nil {
		slog.WarnContext(ctx, "force cancel: the run's definition could not be read; its tasks are taken to need the longest grace",
			"run_id", runID, "error", err)
		return LongestTaskGraceUnknown
	}
	return LongestTaskGrace(wf)
}

// validateCarry applies the carry's consistency rules — the ones a
// generation's own start checks (spec 2.8 step 2) that need no plan — before
// anything is read: a contiguous chain of segments from sequence 1 to the
// carried sequence, a checkpoint whose parts tile it, and every object's URI
// exactly this run's own key for its generation, kind and digest. A carry
// naming another run's object is refused here, and nothing is read from it.
func validateCarry(runID, namespace string, carry *orkstackv1.RunContinuation) error {
	// Every sentence below reaches a client, and an archived gap keeps it as
	// its reason: run vocabulary only (AGENTS.md §7), never the words for
	// the mechanism behind it.
	generation := carry.GetGeneration()
	segments := carry.GetSegments()
	if generation < 1 {
		return fmt.Errorf("the saved state is numbered %d, not one taken after the run started", generation)
	}
	if int64(len(segments)) != generation {
		return fmt.Errorf("the saved state names %d ranges of earlier events, want %d", len(segments), generation)
	}
	next := int64(1)
	for i, seg := range segments {
		span := fmt.Sprintf("earlier events %d–%d", seg.GetFirstSequence(), seg.GetLastSequence())
		if seg.GetGeneration() != int64(i) {
			return fmt.Errorf("%s are numbered %d, want %d", span, seg.GetGeneration(), i)
		}
		if seg.GetFirstSequence() != next {
			return fmt.Errorf("%s start at sequence %d, want %d", span, seg.GetFirstSequence(), next)
		}
		if seg.GetLastSequence() < seg.GetFirstSequence()-1 ||
			seg.GetEventCount() < 0 || seg.GetEventCount() > seg.GetLastSequence()-seg.GetFirstSequence()+1 {
			return fmt.Errorf("%s cannot hold %d events", span, seg.GetEventCount())
		}
		obj := seg.GetObject()
		if obj == nil || !artifacts.ContinuationURIMatches(obj.GetUri(), namespace, runID, int64(i),
			artifacts.ContinuationKindEvents, obj.GetSha256()) {
			return fmt.Errorf("%s are not this run's own object", span)
		}
		next = seg.GetLastSequence() + 1
	}
	if why := resumeCarryFault(carry); why != "" {
		return fmt.Errorf("the saved state's resume is none: %s", why)
	}
	if carry.GetEventSequence() != next-1 {
		return fmt.Errorf("the saved state's last event sequence %d is not the last earlier event's %d",
			carry.GetEventSequence(), next-1)
	}
	checkpoint := carry.GetCheckpoint()
	if checkpoint == nil || len(checkpoint.GetParts()) == 0 {
		return fmt.Errorf("the saved state names no parts")
	}
	var offset int64
	for i, part := range checkpoint.GetParts() {
		if part.GetOffset() != offset || part.GetSizeBytes() <= 0 {
			return fmt.Errorf("saved state part %d is not contiguous from offset 0", i)
		}
		offset += part.GetSizeBytes()
	}
	if offset != checkpoint.GetSizeBytes() {
		return fmt.Errorf("the saved state's parts cover %d of its %d bytes", offset, checkpoint.GetSizeBytes())
	}
	if !artifacts.ContinuationURIMatches(checkpoint.GetUri(), namespace, runID, generation-1,
		artifacts.ContinuationKindCheckpoint, checkpoint.GetSha256()) {
		return fmt.Errorf("the saved state is not this run's own object")
	}
	if snapshot := carry.GetSnapshot(); snapshot != nil &&
		!artifacts.ContinuationURIMatches(snapshot.GetUri(), namespace, runID, generation-1,
			artifacts.ContinuationKindSnapshot, snapshot.GetSha256()) {
		return fmt.Errorf("the saved state's full copy is not this run's own object")
	}
	return nil
}

// replaySegments hands an event read every event of the earlier generations
// after fromSequence, oldest first, each segment verified before any of its
// events is used. A failed read or check is an error wrapping
// ErrEventSegmentUnavailable (ErrEventSegmentLost when permanent), with the
// store's error formatted %v, never %w; on the archive path a lost segment is
// an EventGap instead.
func (r *TemporalRunReader) replaySegments(
	ctx context.Context,
	runID string,
	carry *orkstackv1.RunContinuation,
	fromSequence int64,
	send func(*orkstackv1.Event) error,
	st *scanState,
) error {
	for _, seg := range carry.GetSegments() {
		if seg.GetEventCount() == 0 || seg.GetLastSequence() <= max(fromSequence, st.lastSequence) {
			continue
		}
		events, reason, err := r.readSegment(ctx, runID, seg)
		if err != nil {
			if st.tolerateLostSegments && errors.Is(err, ErrEventSegmentLost) {
				st.gaps = append(st.gaps, EventGap{First: seg.GetFirstSequence(), Last: seg.GetLastSequence(), Reason: reason})
				st.lastSequence = max(st.lastSequence, seg.GetLastSequence())
				continue
			}
			return err
		}
		for _, event := range events {
			if event.GetResumed() != nil {
				// The resume whose reset made that history set aside what its
				// base published after R.
				if err := r.adoptScope(ctx, runID, uint64(event.GetSequence()), fromSequence, true, send, st); err != nil {
					return err
				}
				if err := st.checkSetAside(event); err != nil {
					return err
				}
			}
			stop, err := st.deliver(event, fromSequence, false, send)
			if err != nil {
				return err
			}
			if stop {
				return nil
			}
		}
		if err := st.noteSkipped(runID, seg.GetLastSequence(), st.lastEventAt, fromSequence, false, send); err != nil {
			return err
		}
		st.lastSequence = max(st.lastSequence, seg.GetLastSequence())
	}
	return nil
}

// readSegment reads and verifies one event segment. reason is the short
// sentence a gap records when the segment is lost: it is archived forever, so
// it is run vocabulary only and never names the object.
func (r *TemporalRunReader) readSegment(
	ctx context.Context,
	runID string,
	seg *orkstackv1.EventSegmentRef,
) ([]*orkstackv1.Event, string, error) {
	span := fmt.Sprintf("events %d–%d of run %s", seg.GetFirstSequence(), seg.GetLastSequence(), runID)
	if r.snapshots == nil {
		return nil, "", fmt.Errorf("%w: %s: snapshot store is not configured", ErrEventSegmentUnavailable, span)
	}
	uri := seg.GetObject().GetUri()
	data, err := r.snapshots.ReadSnapshot(ctx, uri)
	if err != nil {
		err = withoutObjectName(err, uri, subjectEarlierEvents)
		if errors.Is(err, artifacts.ErrNotFound) {
			return nil, "segment object missing", fmt.Errorf("%w: %s: segment object missing: %v", ErrEventSegmentLost, span, err)
		}
		return nil, "", fmt.Errorf("%w: %s: %v", ErrEventSegmentUnavailable, span, err)
	}
	lost := func(what string) ([]*orkstackv1.Event, string, error) {
		reason := "segment failed verification (" + what + ")"
		return nil, reason, fmt.Errorf("%w: %s: %s", ErrEventSegmentLost, span, reason)
	}
	segment, err := DecodeEventSegment(data, seg.GetObject())
	if err != nil {
		var invalid *continuationInvalidError
		if errors.As(err, &invalid) {
			return lost(invalid.detail)
		}
		return lost(err.Error())
	}
	if segment.GetRunId() != runID || segment.GetGeneration() != seg.GetGeneration() ||
		segment.GetFirstSequence() != seg.GetFirstSequence() || segment.GetLastSequence() != seg.GetLastSequence() {
		return lost("it is not the range of this run its reference names")
	}
	if int64(len(segment.GetEvents())) != seg.GetEventCount() {
		return lost(fmt.Sprintf("it holds %d events, its reference records %d", len(segment.GetEvents()), seg.GetEventCount()))
	}
	previous := seg.GetFirstSequence() - 1
	for _, event := range segment.GetEvents() {
		sequence := event.GetSequence()
		if sequence <= previous || sequence > seg.GetLastSequence() || event.GetRunId() != runID {
			return lost(fmt.Sprintf("event %d is out of order or outside its range", sequence))
		}
		if isTerminalRunEvent(event) {
			return lost(fmt.Sprintf("event %d ends the run", sequence))
		}
		previous = sequence
	}
	return segment.GetEvents(), "", nil
}

// withoutObjectName rewrites a store error's text so it never spells the
// continuation object it failed on. Such an object's key names its
// generation and kind ("…/continuations/000001-checkpoint-….pb.gz"), which
// no user-facing error may (AGENTS.md §7), and a store error quotes the URI,
// the bucket path or the file path, all ending in that key's last segment.
// That segment becomes "<what>"; err stays in the chain, so errors.Is still
// matches artifacts.ErrNotFound and the rest.
func withoutObjectName(err error, uri, what string) error {
	name := uri[strings.LastIndex(uri, "/")+1:]
	if err == nil || name == "" || !strings.Contains(err.Error(), name) {
		return err
	}
	return &renamedError{text: strings.ReplaceAll(err.Error(), name, "<"+what+">"), err: err}
}

// WithoutDefinitionObjectName is withoutObjectName for the API's write of a
// run's definition object, whose key is key (artifacts.RunContinuationKey,
// kind "definition"): a failed write's store error never spells the object's
// name to the submitter, nor into the RUN_START_FAILED error the failed run
// records — as the reads never do.
func WithoutDefinitionObjectName(err error, key string) error {
	return withoutObjectName(err, key, subjectDefinition)
}

// renamedError is an error with its text rewritten and its chain kept.
type renamedError struct {
	text string
	err  error
}

func (e *renamedError) Error() string { return e.text }
func (e *renamedError) Unwrap() error { return e.err }

// lose states one more loss of the run's record: on its error (recordLoss)
// and on its own, for the archive's loss lines. A loss stated already is not
// stated twice.
func (st *scanState) lose(sentence string) {
	if sentence == "" || slices.Contains(st.losses, sentence) {
		return
	}
	st.losses = append(st.losses, sentence)
	st.sayLoss(sentence)
}

// loseFirst is lose for sentences a read must find among the leading losses
// (ArchiveLossesMax): they go before every loss stated so far, in order. With
// say unset they are the archive's loss lines alone, and the run's error is
// left as its ending wrote it.
func (st *scanState) loseFirst(say bool, sentences ...string) {
	var first []string
	for _, sentence := range sentences {
		if sentence == "" || slices.Contains(first, sentence) {
			continue
		}
		if say && !slices.Contains(st.losses, sentence) {
			st.sayLoss(sentence)
		}
		first = append(first, sentence)
	}
	if len(first) == 0 {
		return
	}
	st.losses = append(first, slices.DeleteFunc(st.losses, func(s string) bool { return slices.Contains(first, s) })...)
}

// sayLoss adds sentence to the run's error (recordLoss).
func (st *scanState) sayLoss(sentence string) {
	if st.recordLoss == "" {
		st.recordLoss = sentence
		return
	}
	st.recordLoss += "; " + sentence
}
