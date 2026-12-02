package engine

import (
	"context"
	"errors"
	"fmt"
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
	// sealed under; written only at the run's last chance.
	PayloadKeyUnavailableGapReason = "PAYLOAD_KEY_UNAVAILABLE: no engine holds the key these events are sealed under"
	// RunStartUnreadableGapReason: the run is keyless (its start is not its
	// own), so nothing sealed of it is read.
	RunStartUnreadableGapReason = "RUN_START_UNREADABLE: the run's start does not open, so none of these events is read"
)

// highestSnapshotStore is a snapshot store that can say the newest snapshot a
// run has in the bucket, whose key is plaintext (artifacts.BlobRunSnapshotStore).
type highestSnapshotStore interface {
	HighestSnapshot(ctx context.Context, namespace, runID string) (int64, error)
	SnapshotURI(namespace, runID string, sequence int64) (string, error)
}

// unreadableReason is the gap reason for a payload of the run the archive walk
// could not open, or "" where the failure is not one the gap rule covers: a
// key that may yet be had, or bytes that are not sealed and do not decode.
func (st *scanState) unreadableReason(dc *runPayloads, err error) string {
	switch {
	case !st.forArchive || err == nil:
		return ""
	case st.keyNotHeld:
		return PayloadKeyUnavailableGapReason
	case dc.keyless != nil || errors.Is(err, payloadcrypt.ErrKeyless):
		return RunStartUnreadableGapReason
	case errors.Is(err, payloadcrypt.ErrUnreadable):
		return PayloadUnreadableGapReason
	}
	return ""
}

// skipUnreadable sets aside a publish whose event does not open, on the
// archive's walk: its numbers become a gap, bounded by the next event that
// opens or, at the end, by the run's newest snapshot (flushUnread). It reports
// whether the publish was set aside.
func (st *scanState) skipUnreadable(dc *runPayloads, runID string, payloads []*commonpb.Payload, err error) bool {
	reason := st.unreadableReason(dc, err)
	if reason == "" {
		return false
	}
	if st.unread == "" {
		st.unread = reason
	}
	if len(payloads) > 2 {
		st.unreadThrough = max(st.unreadThrough, dedupeSequence(runID, payloads[2]))
	}
	return true
}

// dedupeSequence is the event number a publish's dedupe key names, which the
// interpreter writes in plaintext ("<run id>#<sequence>"), or 0 for one that
// names none of this run's.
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

// flushUnread closes the gap of events set aside at the end of the archive's
// walk: through the highest number they name, and through the run's newest
// snapshot in the bucket, whose record the archive then takes. A store that
// does not answer is an error: the archive is immutable, and the next pass
// asks again.
func (r *TemporalRunReader) flushUnread(ctx context.Context, runID string, st *scanState) error {
	if st.unread == "" {
		return nil
	}
	projection := st.projection
	last := max(st.unreadThrough, st.lastSequence+1)
	if store, ok := r.snapshots.(highestSnapshotStore); ok {
		namespace := artifacts.ResolveNamespace(projection.run.GetNamespace())
		highest, err := store.HighestSnapshot(ctx, namespace, runID)
		if err != nil {
			return fmt.Errorf("engine: archive run %s: find its newest record: %w", runID, err)
		}
		if highest > st.lastSequence {
			last = max(last, highest)
			uri, err := store.SnapshotURI(namespace, runID, highest)
			if err != nil {
				return fmt.Errorf("engine: archive run %s: name its newest record: %w", runID, err)
			}
			if uri != projection.snapshotURI {
				projection.priorSnapshotURI, projection.snapshotURI = projection.snapshotURI, uri
			}
		}
	}
	st.gaps = append(st.gaps, EventGap{First: st.lastSequence + 1, Last: last, Reason: st.unread})
	st.lastSequence, st.unread, st.unreadThrough = last, "", 0
	return nil
}
