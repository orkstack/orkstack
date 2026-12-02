package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	commonpb "go.temporal.io/api/common/v1"

	"github.com/orkstack/orkstack/internal/payloadcrypt"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The archive's gap rule (payload-encryption.md section 7): a sealed run is
// never left unarchived for a payload that does not open. Each reason begins
// with the code a reader of the archive matches on.
const (
	// PayloadUnreadableGapReason: the events did not open with the run's
	// key in hand, and never will.
	PayloadUnreadableGapReason = "PAYLOAD_UNREADABLE: these events do not open under the run's key"
	// PayloadKeyUnavailableGapReason: no engine holds the key the run is
	// sealed under; written only at the run's final pass.
	PayloadKeyUnavailableGapReason = "PAYLOAD_KEY_UNAVAILABLE: no engine holds the key these events are sealed under"
	// RunStartUnreadableGapReason: the run is keyless (its start is not its
	// own), so nothing sealed of it is read.
	RunStartUnreadableGapReason = "RUN_START_UNREADABLE: the run's start does not open, so none of these events is read"
)

// highestSnapshotStore is a snapshot store that can say the newest snapshot a
// run has in the bucket, whose key is plaintext (artifacts.BlobRunSnapshotStore).
type highestSnapshotStore interface {
	HighestSnapshotURI(ctx context.Context, namespace, runID string) (int64, string, error)
}

// ArchiveWithoutKey archives a finished run at its final pass before the
// cluster deletes it, as ArchiveLastResort does, and also one whose key no
// engine holds: from what is plaintext, with a PAYLOAD_KEY_UNAVAILABLE gap
// line for what is sealed. Before that pass such a run is an error matching
// payloadcrypt.ErrEngineKeyMissing, so that an engine that lacks the file
// writes no archive another could have written whole.
func (h *HistoryArchiver) ArchiveWithoutKey(ctx context.Context, runID string) (unverified bool, err error) {
	return h.archiveFromHistory(ctx, runID, true, true)
}

// unreadableReason is the gap reason for a payload of the run the archive walk
// could not open, or "" where the failure is not one the gap rule covers: a
// key that may yet be had, or bytes that do not decode, which stay errors.
func (st *scanState) unreadableReason(dc *runPayloads, err error) string {
	switch {
	case !st.forArchive || err == nil:
		return ""
	case errors.Is(err, payloadcrypt.ErrEngineKeyMissing):
		if st.withoutKey {
			return PayloadKeyUnavailableGapReason
		}
		return ""
	case errors.Is(err, payloadcrypt.ErrKeyless):
		return RunStartUnreadableGapReason
	case errors.Is(err, payloadcrypt.ErrUnreadable):
		if dc.keyless != nil {
			return RunStartUnreadableGapReason
		}
		return PayloadUnreadableGapReason
	}
	return ""
}

// skipUnreadable sets aside a publish whose event does not open, on the
// archive's walk: its numbers become a gap, bounded by the next event that
// opens or, at the end, by what the run numbered (flushUnread). It reports
// whether the publish was set aside. A publish whose plaintext dedupe key
// names a number the walk already passed is a repeat and claims nothing; a
// key past every event set aside is not believed.
func (st *scanState) skipUnreadable(dc *runPayloads, runID string, payloads []*commonpb.Payload, err error) bool {
	reason := st.unreadableReason(dc, err)
	if reason == "" {
		return false
	}
	var n int64
	if len(payloads) > 2 {
		n = dedupeSequence(runID, payloads[2])
	}
	if n > 0 && n <= st.lastSequence {
		return true
	}
	if st.unread == "" {
		st.unread = reason
	}
	st.unreadCount++
	if n > 0 && n <= st.lastSequence+st.unreadCount {
		st.unreadThrough = max(st.unreadThrough, n)
	}
	return true
}

// dedupeSequence is the event number a publish's dedupe key names, which the
// interpreter writes in plaintext ("<run id>#<sequence>", payloadcrypt.PlainIn
// in every publish), or 0 for one that names none of this run's.
func dedupeSequence(runID string, p *commonpb.Payload) int64 {
	if payloadcrypt.IsSealed(p) {
		return 0
	}
	var key string
	if DataConverter().FromPayload(p, &key) != nil {
		return 0
	}
	digits, ok := strings.CutPrefix(key, runID+"#")
	if !ok {
		return 0
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n < 1 || strconv.FormatInt(n, 10) != digits {
		return 0
	}
	return n
}

// flushUnread closes the gap of what the archive's walk set aside, at the
// run's close: the events through the highest number their dedupe keys name
// (or, where none does, one number each), and, where a carry did not open,
// every number through the run's newest snapshot in the bucket. The newest
// snapshot past the events read is the record the archive takes. A store that
// does not answer is an error: the archive is immutable, and the next pass
// asks again.
func (r *TemporalRunReader) flushUnread(ctx context.Context, runID string, st *scanState) error {
	if st.unread == "" {
		return nil
	}
	projection := st.projection
	last := st.unreadThrough
	if last == 0 && st.unreadCount > 0 {
		last = st.lastSequence + st.unreadCount
	}
	store, ok := r.snapshots.(highestSnapshotStore)
	if !ok {
		slog.Warn("archive: the snapshot store cannot name a run's newest record; the gap is bounded by the run's history alone",
			"run_id", runID)
	} else {
		namespace := artifacts.ResolveNamespace(projection.run.GetNamespace())
		highest, uri, err := store.HighestSnapshotURI(ctx, namespace, runID)
		if err != nil {
			return fmt.Errorf("engine: archive run %s: find its newest record: %w", runID, err)
		}
		if st.unreadCarry {
			last = max(last, highest)
		}
		if highest > st.lastSequence && uri != "" && uri != projection.snapshotURI {
			projection.priorSnapshotURI, projection.snapshotURI = projection.snapshotURI, uri
		}
	}
	if last <= st.lastSequence {
		slog.Error("archive: events of a run that do not open hold no number of their own; no gap is recorded for them",
			"run_id", runID, "reason", st.unread, "set_aside", st.unreadCount, "carry_unread", st.unreadCarry)
		if st.unreadCarry {
			// Nothing numbers its earlier histories: the record says so.
			st.carryLoss = unreadCarrySentence
		}
		st.clearUnread()
		return nil
	}
	logPayloadGap(runID, st.lastSequence+1, last, st.unread)
	st.gaps = append(st.gaps, EventGap{First: st.lastSequence + 1, Last: last, Reason: st.unread})
	st.lastSequence = last
	st.clearUnread()
	return nil
}

// unreadCarrySentence is what a run's archived record says when its earlier
// histories do not open and nothing in the bucket numbers them.
const unreadCarrySentence = "its earlier histories do not open under its key, and nothing numbers them, so they are not in its archive"

// logPayloadGap says, once per gap, that a run is archived without events
// that do not open.
func logPayloadGap(runID string, first, last int64, reason string) {
	slog.Warn("archive: a run is archived with a gap for events that do not open",
		"run_id", runID, "first", first, "last", last, "reason", reason)
}
