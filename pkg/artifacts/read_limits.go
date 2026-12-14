package artifacts

import (
	"errors"
	"fmt"
	"io"
)

// The read ceilings of the stored kinds that had none (E122b). Each is the
// size its kind is written under, or, where nothing bounded the writer, a
// bound chosen from what real runs wrote (docs/STORAGE.md, "Read ceilings"):
// a read asks for the ceiling plus one byte and fails with ErrObjectTooLarge
// above it, so a corrupt or planted object is never read whole, never cut
// short and never taken for a missing one.
const (
	// MaxPointerBytes bounds an Orkflow's current and head pointers and a
	// derived-version claim.
	MaxPointerBytes = 64 << 10
	// MaxNameManifestBytes bounds a binary's name manifest.
	MaxNameManifestBytes = 64 << 10
	// MaxCleanupStateBytes bounds a run's cleanup-state sidecar.
	MaxCleanupStateBytes = 64 << 10
	// MaxTriggerBytes and MaxWebhookBytes bound a trigger's and a webhook's
	// stored record.
	MaxTriggerBytes = 64 << 10
	MaxWebhookBytes = 64 << 10
	// MaxNamespaceBytes bounds a namespace's stored document.
	MaxNamespaceBytes = 1 << 20
	// MaxSidecarBytes bounds an artifact's local sidecar.
	MaxSidecarBytes = 64 << 10

	// MaxLogChunkBytes is the most a log chunk holds: the one writer cap
	// every log writer (an Orker's sink, PutLogChunk, PutInstanceLogChunk) is
	// held to. MaxLogChunkReadBytes, twice it, is what a read accepts.
	MaxLogChunkBytes     = 1 << 20
	MaxLogChunkReadBytes = 2 * MaxLogChunkBytes
)

// The three large ceilings are variables only so a test can lower them; no
// code assigns them.
var (
	// maxSnapshotBytes bounds a run's snapshot or continuation object.
	maxSnapshotBytes int64 = 512 << 20
	// maxArchiveBodyBytes bounds an archived run's ending body.
	maxArchiveBodyBytes int64 = MaxArchiveBodyBytes
	// maxDeliveryBodyBytes bounds a webhook delivery's stored body.
	maxDeliveryBodyBytes int64 = 512 << 20
	// maxObjectList bounds one run-objects list read: a fan-out at the item
	// ceiling lists a few hundred thousand ids, well under this. The list is
	// the union of every artifact id a run's rows name and PutRun writes it
	// with no bound of its own, so a ceiling below what a run can write
	// would leave a run that archives once and can never be read again.
	maxObjectList int64 = 256 << 20
)

// MaxArchiveBodyBytes is the largest archive body a run ending is read back
// at. The engine keeps a body within it by storing the events it cannot fit as
// one gap line, so a run is never left unarchived for its size.
const MaxArchiveBodyBytes int64 = 512 << 20

// ErrWriteTooLarge marks the refusal of an object being written (always with
// ErrObjectTooLarge as well), as against an object already stored that is too
// large to read: the first is the writer's request, the second the store's
// state.
var ErrWriteTooLarge = errors.New("the object being written is too large")

// refuseOversize is the writer's side of a read ceiling: an object bigger than
// the ceiling its kind is read under could never be read back, so it is
// refused before anything of it is stored.
func refuseOversize(what string, size int, ceiling int64) error {
	if int64(size) > ceiling {
		return fmt.Errorf("artifacts: %s is %d bytes, over the %d bytes it can be read back at: %w: %w",
			what, size, ceiling, ErrObjectTooLarge, ErrWriteTooLarge)
	}
	return nil
}

// readBoundedBody reads body, which a store streams, up to max bytes and
// fails with ErrObjectTooLarge when it holds more. what names the object.
func readBoundedBody(body io.Reader, max int64, what string) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(body, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, fmt.Errorf("%s is over %d bytes: %w", what, max, ErrObjectTooLarge)
	}
	return data, nil
}
