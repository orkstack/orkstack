package engine

import (
	"errors"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// failureReading is what the engine reads off an error one of its Temporal
// calls returned: an activity's, a local activity's, a child run's, a timer's
// or the run's own. categoryOf is its one reader (E92 §4.7): no other file of
// the engine names an SDK error type (TestCategoryOf_NoOtherReader), so a new
// kind of failure is classified here, once, and every reader sees it alike.
//
// It is a pure read of the error the workflow already holds: it issues no
// command and reads no clock, so workflow code may call it anywhere.
type failureReading struct {
	// app is the first ApplicationError in the chain, nil when there is none.
	app *temporal.ApplicationError
	// timeout is the first TimeoutError in the chain, nil when there is none.
	timeout *temporal.TimeoutError
	// canceled is temporal.IsCanceledError: the call was cancelled.
	canceled bool
	// terminated: the chain holds a TerminatedError (a child run terminated
	// from outside).
	terminated bool
	// unknownRun: the run a signal was sent to does not exist, or has
	// already closed (UnknownExternalWorkflowExecutionError).
	unknownRun bool
	// alreadyStarted: the id a child was to start under is taken
	// (ChildWorkflowExecutionAlreadyStartedError, or the start's own error).
	alreadyStarted bool
	// viaActivity and viaChild: the chain holds an activity's, or a child
	// run's, failure wrapper, so the error is that task's and not the run's
	// own.
	viaActivity bool
	viaChild    bool
	// retryState is why Temporal stopped retrying an activity, UNSPECIFIED for
	// any other error.
	retryState orkstackv1.RetryState
	// childInner is the text below a child run's failure wrapper: "" with no
	// wrapper, and "the child run failed" when the wrapper holds no cause.
	childInner string
	// superseded is a cancel whose details are RUN_SUPERSEDED and its
	// sentence, which a superseded run closes with (fail); supersededSentence
	// is the sentence. An operator's cancel carries no such details.
	superseded         bool
	supersededSentence string
	// supersededBy is the run a RUN_SUPERSEDED ending names (its
	// ApplicationError's details, supersededError), "" for any other.
	supersededBy string
}

// categoryOf reads err once. A nil err reads as nothing at all.
func categoryOf(err error) failureReading {
	var r failureReading
	if err == nil {
		return r
	}
	var app *temporal.ApplicationError
	if errors.As(err, &app) {
		r.app = app
		if app.Type() == RunSupersededCode && app.HasDetails() {
			var by string
			if app.Details(&by) == nil {
				r.supersededBy = by
			}
		}
	}
	var timeout *temporal.TimeoutError
	if errors.As(err, &timeout) {
		r.timeout = timeout
	}
	r.canceled = temporal.IsCanceledError(err)
	var canceled *temporal.CanceledError
	if errors.As(err, &canceled) && canceled.HasDetails() {
		var code, sentence string
		if canceled.Details(&code, &sentence) == nil && code == RunSupersededCode {
			r.superseded, r.supersededSentence = true, sentence
		}
	}
	var terminated *temporal.TerminatedError
	r.terminated = errors.As(err, &terminated)
	var unknown *temporal.UnknownExternalWorkflowExecutionError
	r.unknownRun = errors.As(err, &unknown)
	r.alreadyStarted = temporal.IsWorkflowExecutionAlreadyStartedError(err)
	var activityErr *temporal.ActivityError
	if errors.As(err, &activityErr) {
		r.viaActivity = true
		r.retryState = retryStateEnumFor(activityErr.RetryState())
	}
	var childErr *temporal.ChildWorkflowExecutionError
	if errors.As(err, &childErr) {
		r.viaChild = true
		r.childInner = "the child run failed"
		if inner := errors.Unwrap(childErr); inner != nil {
			r.childInner = ownWords(inner)
		}
	}
	return r
}

// isApplication: the chain holds an ApplicationError.
func (r failureReading) isApplication() bool { return r.app != nil }

// appType is the ApplicationError's type, "" without one.
func (r failureReading) appType() string {
	if r.app == nil {
		return ""
	}
	return r.app.Type()
}

// appMessage is the ApplicationError's own message, "" without one.
func (r failureReading) appMessage() string {
	if r.app == nil {
		return ""
	}
	return r.app.Message()
}

// nonRetryable is the ApplicationError's NonRetryable, false without one.
func (r failureReading) nonRetryable() bool { return r.app != nil && r.app.NonRetryable() }

// appDetails decodes the ApplicationError's details into v: false without an
// ApplicationError, without details, or when they do not decode as v.
func (r failureReading) appDetails(v any) bool {
	return r.app != nil && r.app.HasDetails() && r.app.Details(v) == nil
}

// activityDetail decodes the ActivityFailureDetail the ApplicationError
// carries: ok says its details decoded at all, which may still leave detail
// nil. It decodes on each call and only when asked, never in categoryOf: an
// in-process ApplicationError whose details are some other Go value (the
// history guard's string) cannot be decoded as a detail, so only a reader that
// expects one asks for it.
func (r failureReading) activityDetail() (detail *orkstackv1.ActivityFailureDetail, ok bool) {
	if r.app == nil || r.app.Details(&detail) != nil {
		return nil, false
	}
	return detail, true
}

// reasonCode is the ActivityFailureDetail's reason code, "" without one.
func (r failureReading) reasonCode() string {
	detail, _ := r.activityDetail()
	return detail.GetReasonCode()
}

// timedOut: the chain holds a TimeoutError.
func (r failureReading) timedOut() bool { return r.timeout != nil }

// timeoutType is the TimeoutError's type, UNSPECIFIED without one.
func (r failureReading) timeoutType() enumspb.TimeoutType {
	if r.timeout == nil {
		return enumspb.TIMEOUT_TYPE_UNSPECIFIED
	}
	return r.timeout.TimeoutType()
}

// heartbeatDetails decodes the TimeoutError's last heartbeat details into v:
// false without a TimeoutError, without details, or when they do not decode.
func (r failureReading) heartbeatDetails(v any) bool {
	return r.timeout != nil && r.timeout.HasLastHeartbeatDetails() && r.timeout.LastHeartbeatDetails(v) == nil
}

// ownWords is err as OrkStack says it: each link's own message, joined by
// ": ", without what the cluster's SDK adds around them. The SDK's Error()
// puts its activity and child-run wrappers before a failure ("activity error
// (type: ExecuteTask, scheduledEventID: 55, …): ") and an application
// error's type and retryable flag after it ("(type: ActivityFailed,
// retryable: false)"); every one names a mechanism no user surface may name
// (AGENTS.md §7), and the category and reason they repeat are on the Error's
// own fields. A run's and a task's Error.message and every event a run
// publishes are written from this, never from err.Error().
//
// A wrapper of OrkStack's own (fmt.Errorf with %w, errors.Join) keeps its
// words, and what it wraps is read the same way. A link it does not know, it
// renders whole.
func ownWords(err error) string {
	var parts []string
	for err != nil {
		var (
			own  string
			next error
		)
		switch e := err.(type) {
		case *temporal.ActivityError:
			next = e.Unwrap()
		case *temporal.ChildWorkflowExecutionError:
			next = e.Unwrap()
		case *temporal.ApplicationError:
			own, next = e.Message(), e.Unwrap()
			// A message that already ends with its cause's text says it once.
			if next != nil && own != "" && strings.HasSuffix(own, next.Error()) {
				next = nil
			}
		case *temporal.TimeoutError:
			own, next = timeoutWords(e.TimeoutType()), e.Unwrap()
		case *temporal.CanceledError:
			own = e.Error()
		case *temporal.ServerError:
			own, next = e.Message(), e.Unwrap()
		default:
			own = err.Error()
			// A wrapper whose text holds what it wraps keeps its own words
			// around what it wraps, read again; errors.Join's text is its
			// errors' own, one a line.
			if inner := errors.Unwrap(err); inner != nil {
				if text := inner.Error(); text != "" && strings.Contains(own, text) {
					own = strings.Replace(own, text, ownWords(inner), 1)
				}
			} else if joined, ok := err.(interface{ Unwrap() []error }); ok {
				var texts, words []string
				for _, one := range joined.Unwrap() {
					if one != nil {
						texts, words = append(texts, one.Error()), append(words, ownWords(one))
					}
				}
				if own == strings.Join(texts, "\n") {
					own = strings.Join(words, "\n")
				}
			}
		}
		if own != "" {
			parts = append(parts, own)
		}
		err = next
	}
	return strings.Join(parts, ": ")
}

// timeoutWords is what a timeout the cluster reported means for a task, in
// OrkStack's words: the timeout's type is the cluster's name for it.
func timeoutWords(kind enumspb.TimeoutType) string {
	switch kind {
	case enumspb.TIMEOUT_TYPE_HEARTBEAT:
		return "its Orker stopped answering for longer than the heartbeat timeout"
	case enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START:
		return "no Orker started it in time"
	case enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE:
		return "it did not finish in time, counting its wait for an Orker"
	default:
		return "it did not finish in time"
	}
}
