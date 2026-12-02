package servicehost

import (
	"fmt"

	"github.com/orkstack/orkstack/pkg/eventsources"
)

// ReasonStoppedByRuntime is the activity contract's reason for a container
// its runtime stopped from outside (AGENTS.md §3.2).
const ReasonStoppedByRuntime = "CONTAINER_STOPPED_BY_RUNTIME"

// Exit is what the runtime and the Orker saw of a service's container when
// it ended.
type Exit struct {
	// PerOperation: the container runs one exchange and exits (14 §1), so
	// exit 0 after its answer is its normal end.
	PerOperation bool
	// Answered: a per-operation container wrote its closing step.
	Answered bool
	// Code is the exit code.
	Code int
	// AskedToStop: the Orker had begun the stop sequence (§6.2).
	AskedToStop bool
	// OOMKilled: the runtime killed it for memory.
	OOMKilled bool
	// OOMUnknown is the runtime's words when it could not say whether it
	// killed the container for memory: the ending keeps the reason its exit
	// otherwise has, and says that this is unknown.
	OOMUnknown string
	// StoppedByRuntime: the runtime stopped it from outside (its daemon
	// shutting down, an operator's stop), told from what the runtime
	// observed, never from the number.
	StoppedByRuntime bool
	// BeforeFirstStatus: it ended before it wrote any status.json.
	BeforeFirstStatus bool
	// ImageUserRoot: the image's config declares the root user (or none),
	// which the Orker overrides with its own non-root uid.
	ImageUserRoot bool
}

// Ending is an attempt's end: its reason ("" for a stop asked for), whether
// its owner retries it, and a sentence.
type Ending struct {
	Reason  string
	Retried bool
	Detail  string
}

// Stopped reports an ending that is no failure of the image.
func (e Ending) Stopped() bool { return e.Reason == "" }

// Meaning is the table of 14 §6.4, the standing column or, for an Exit
// marked PerOperation, the per-operation one, with the non-root rule beside
// it: an image that declares root and ends before its first status (or its
// answer) is named for that, never left to look like any failure. A stop by
// its runtime and a kill for memory outrank everything but a stop the Orker
// asked for, an answer included: the container did not end on its own.
func Meaning(x Exit) Ending {
	e := meaning(x)
	if x.OOMUnknown != "" && !x.OOMKilled && x.Code != 0 && e.Reason != "" {
		// Not read as "not killed for memory": said, with the runtime's words.
		e.Detail += "; whether it was killed for memory is unknown (the runtime answered: " + x.OOMUnknown + ")"
	}
	return e
}

func meaning(x Exit) Ending {
	if x.PerOperation {
		return perOperation(x)
	}
	switch {
	case x.AskedToStop:
		return Ending{Detail: fmt.Sprintf("stopped; exited %d", x.Code)}
	case x.StoppedByRuntime:
		return Ending{Reason: ReasonStoppedByRuntime, Retried: true, Detail: "its runtime stopped the container from outside"}
	case x.OOMKilled:
		return Ending{Reason: eventsources.ReasonServiceOOMKilled, Retried: true, Detail: "killed for memory"}
	case x.ImageUserRoot && x.BeforeFirstStatus:
		return Ending{Reason: eventsources.ReasonServiceRunsAsRoot, Retried: true,
			Detail: fmt.Sprintf("the image declares the root user and exited %d before its first status; a service image runs as an arbitrary non-root uid", x.Code)}
	case x.Code == 0:
		return Ending{Reason: eventsources.ReasonServiceExited, Retried: true, Detail: "exited 0 when nobody asked it to stop"}
	}
	return Ending{Reason: eventsources.ReasonServiceFailed, Retried: true, Detail: fmt.Sprintf("exited %d", x.Code)}
}

// perOperation is 14 §6.4's per-operation column. Whether and when an
// operation is tried again is its owner's (provider-contract.md §6), so no
// ending is marked retried here.
func perOperation(x Exit) Ending {
	switch {
	case x.AskedToStop:
		return Ending{Detail: fmt.Sprintf("stopped; exited %d", x.Code)}
	case x.StoppedByRuntime:
		return Ending{Reason: ReasonStoppedByRuntime, Detail: "its runtime stopped the container from outside"}
	case x.OOMKilled:
		return Ending{Reason: eventsources.ReasonServiceOOMKilled, Detail: "killed for memory"}
	case x.Code == 0 && x.Answered:
		return Ending{Detail: "answered and exited 0"}
	case x.ImageUserRoot && !x.Answered:
		return Ending{Reason: eventsources.ReasonServiceRunsAsRoot,
			Detail: fmt.Sprintf("the image declares the root user and exited %d before it answered; a service image runs as an arbitrary non-root uid", x.Code)}
	case x.Code == 0:
		return Ending{Reason: eventsources.ReasonServiceExited, Detail: "exited 0 without an answer"}
	}
	return Ending{Reason: eventsources.ReasonServiceFailed, Detail: fmt.Sprintf("exited %d", x.Code)}
}
