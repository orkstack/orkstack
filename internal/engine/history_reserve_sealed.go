package engine

import (
	"github.com/orkstack/orkstack/internal/payloadcrypt"
)

// sealedPayloads is how many payloads each byte figure of HistoryReserve
// covers, every one of which a sealed run's history holds sealed, at most
// payloadcrypt.MaxOverhead bytes larger (payload-encryption.md section 3).
var sealedPayloads = map[string]int64{
	"BytesPerEvent":    1,
	"PerInFlightBytes": 1 + sealedFailureLevels, // a result, or a failure sealed at each level of its causes
	"CommandBytes":     1,
	"PublishBytes":     2, // the event and its snapshot's reference; the dedupe key is plaintext
	"SessionBytes":     1,
	"ChildStartBytes":  4, // a run's four start arguments
	// An await failure handler's start is a child's.
	"AwaitHandlerStartBytes": 4,
}

// sealedFailureLevels is how many levels of a failure's causes the reserve
// counts sealed text for: an activity's error inside the SDK's own wrappers.
const sealedFailureLevels = 4

// Sealed is the reserve of a run whose payloads are sealed: each byte figure
// grows by MaxOverhead for each payload it covers, and no count changes. The
// submitting engine pins it in a sealed run's plan, so it moves only new runs
// and asks for no version gate.
func (r HistoryReserve) Sealed() HistoryReserve {
	grow := func(figure *int64, name string) { *figure += sealedPayloads[name] * payloadcrypt.MaxOverhead }
	grow(&r.BytesPerEvent, "BytesPerEvent")
	grow(&r.PerInFlightBytes, "PerInFlightBytes")
	grow(&r.CommandBytes, "CommandBytes")
	grow(&r.PublishBytes, "PublishBytes")
	grow(&r.SessionBytes, "SessionBytes")
	grow(&r.ChildStartBytes, "ChildStartBytes")
	grow(&r.AwaitHandlerStartBytes, "AwaitHandlerStartBytes")
	return r
}

// SealedDispatchBytes is the activity input the sealed bound charges a plain
// task's dispatch: the 16 KiB a flat stage's dispatch is measured at, and
// what sealing adds to it.
const SealedDispatchBytes int64 = 16<<10 + payloadcrypt.MaxOverhead

// ShapeMaxTasksSealed is ShapeMaxTasks for a run whose payloads are sealed:
// the least of the events form, whose counts sealing does not change, and
// the bytes form under the sealed reserve (HistoryReserve.Sealed) with a
// dispatch of SealedDispatchBytes. The boot quotes it with payload
// encryption on (docs/DEPLOY.md §5). Pure.
func ShapeMaxTasksSealed(limit HistoryLimit, budget ContinuationBudget, concurrency, publishReserve int64) int64 {
	limit.Reserve = limit.Reserve.Sealed()
	return min(ShapeMaxTasks(limit, budget, concurrency, publishReserve),
		shapeMaxTasksBytes(limit, budget, concurrency, publishReserve, SealedDispatchBytes))
}

// EncryptedMeasuredMaxTasks is the most tasks a deployment that encrypts
// runs may declare before the boot warns that it runs unmeasured: the reduced
// ceiling, which the merge gate's reduced-ceiling run is to measure sealed
// once a run can be sealed (payload-encryption.md section 3). No sealed run
// has been measured yet, at any size. A boot rule, not a command-stream number.
const EncryptedMeasuredMaxTasks int32 = 2500
