package api

import (
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect"

	"github.com/orkstack/orkstack/internal/authz"
	"github.com/orkstack/orkstack/internal/engine"
)

// refusalSentence is the safe sentence for a refusal, derived from its kind
// and code and never from the error's raw text: no cluster, store or workflow
// address can reach a client through it. It names the kind (its code, or a
// wait's cause) and gives the fixed sentence for it.
func refusalSentence(err error) string {
	label, sentence := refusalWords(err)
	return label + ": " + sentence
}

// refusalSentenceBody is refusalSentence without the kind prefix, for a
// caller that puts its own code in front of the sentence.
func refusalSentenceBody(err error) string {
	_, sentence := refusalWords(err)
	return sentence
}

func refusalWords(err error) (label, sentence string) {
	if err == nil {
		return "UNCLASSIFIED", "the request was refused"
	}
	v := classifyRefusal(err)
	switch v.class {
	case refusalWait:
		// A typed AdmissionRefusedError's own text is used where a wait's
		// cause is given to the caller (admissionCauseWords); this sentence is
		// fixed so no operator-written hold reason can carry an address into
		// another refusal's appended sentence.
		var admission *engine.AdmissionRefusedError
		if errors.As(err, &admission) && admission.Reason != "" {
			return string(admission.Reason), waitSentenceFor(v.cause)
		}
		return waitLabel(v.cause), waitSentenceFor(v.cause)
	case refusalReject:
		code := v.code
		if code == "" {
			code = "REJECT"
		}
		return code, rejectSentenceFor(code)
	case refusalPause:
		code := v.code
		if code == "" {
			code = "PAUSE"
		}
		return code, pauseSentenceFor(code)
	default: // refusalUncertain
		switch v.code {
		case codeStoreRefused:
			return codeStoreRefused, "the object store refused the request"
		case codeClusterRefused:
			return codeClusterRefused, "the cluster refused the request"
		case codeUnclassified:
			return unclassifiedLabel(err), unclassifiedSentence(err)
		default:
			code := v.code
			if code == "" {
				code = codeUnclassified
			}
			return code, uncertainSentenceFor(code)
		}
	}
}

// admissionCauseWords is the wait's sentence for an unstarted claim: a typed
// AdmissionRefusedError keeps its own Error(), except BudgetUnmeasurable whose
// text would carry the raw measurement error.
func admissionCauseWords(err error, v verdict) (label, sentence string) {
	var admission *engine.AdmissionRefusedError
	if errors.As(err, &admission) {
		label = string(admission.Reason)
		if label == "" {
			label = waitLabel(v.cause)
		}
		if admission.Reason == engine.AdmissionBudgetUnmeasurable {
			return label, "the namespace enforces a budget and its usage could not be measured"
		}
		return label, admission.Error()
	}
	return waitLabel(v.cause), waitSentenceFor(v.cause)
}

// unstartedCauseSentence is the cause's safe sentence for a young claim: a
// typed AdmissionRefusedError keeps its own words, the same-key cause does
// not.
func unstartedCauseSentence(err error) string {
	v := classifyRefusal(err)
	if v.class == refusalWait {
		label, sentence := admissionCauseWords(err, v)
		return label + ": " + sentence
	}
	return refusalSentence(err)
}

func waitLabel(cause string) string {
	switch cause {
	case waitAdmission:
		return "ADMISSION"
	case waitPool:
		return "POOL"
	case waitRollout:
		return "ROLLOUT"
	case waitOutage:
		return "OUTAGE"
	case waitTimeout:
		return "TIMEOUT"
	default:
		return "WAIT"
	}
}

func waitSentenceFor(cause string) string {
	switch cause {
	case waitAdmission:
		return "the namespace's admission gate refused the submission"
	case waitPool:
		return "no live Orker of the pool can run the task"
	case waitRollout:
		return "the deployment's Orkers are being rolled to a new release"
	case waitTimeout:
		return "a read or check timed out"
	default:
		return "a store or cluster check failed"
	}
}

func rejectSentenceFor(code string) string {
	switch code {
	case "SOURCE_RUN_GONE":
		return "its source run is gone"
	case "SOURCE_INPUT_DROPPED":
		return "its source run no longer holds the input a run again starts from"
	case authz.ReasonSharedNotRoot:
		return "running a child run of another namespace's shared Orkflow again would start it as a root run, which nothing does"
	default:
		return "the request can never be accepted as it is"
	}
}

func pauseSentenceFor(code string) string {
	switch code {
	case "ORKFLOW_NOT_FOUND", "ORKFLOW_VERSION_GONE":
		return "the Orkflow or the version it pins no longer exists"
	case "ORKFLOW_INVALID":
		return "the Orkflow is not valid for this deployment"
	case "ORKFLOW_NOT_SHARED":
		return "the Orkflow is not shared with the caller"
	case "POOL_NOT_ALLOWED":
		return "the namespace does not allow the pool the run names"
	case "PIN_POOL_MISMATCH":
		return "the run's pin spans two pools"
	case "SECRET_NOT_ALLOWED":
		return "the namespace does not allow a secret source the run names"
	case "FOREIGN_SECRETS_UNBOUNDED":
		return "a foreign secret would be unbounded"
	case "COMPOSED_ORKFLOW_UNUSABLE":
		return "a composed Orkflow is unusable"
	}
	switch {
	case strings.HasPrefix(code, "IMAGE_"):
		return "the image policy in force does not allow the image"
	case strings.HasPrefix(code, "PAYLOAD_"):
		return "the payload key refuses the run"
	case strings.HasPrefix(code, "IDENTITY_"), strings.HasPrefix(code, "GRANT_"):
		return "the namespace's identity policy refuses the run"
	}
	return "the deployment refuses this run now"
}

func uncertainSentenceFor(code string) string {
	switch code {
	case "RESOURCES_UNSATISFIABLE":
		return "a task asks for more resources than every Orker of its pool can meet"
	case "DEVICES_NOT_A_PROFILE":
		return "a task names a device that is not a profile its pool defines"
	case "GPU_WITHOUT_PROFILE":
		return "a task asks for GPU units without naming a GPU profile"
	case "PROFILE_UNAVAILABLE":
		return "the profile a task names is not offered by every Orker of its pool"
	default:
		return "the deployment cannot run this request as it stands"
	}
}

func unclassifiedLabel(err error) string {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable:
		return "OUTAGE"
	case connect.CodeInternal:
		return "INTERNAL"
	case connect.CodeCanceled:
		return "CANCELED"
	case connect.CodeDeadlineExceeded:
		return "TIMEOUT"
	default:
		return codeUnclassified
	}
}

func unclassifiedSentence(err error) string {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable:
		return "the check could not be made right now"
	case connect.CodeInternal:
		return "the server could not answer"
	case connect.CodeCanceled:
		return "the request was canceled"
	case connect.CodeDeadlineExceeded:
		return "the request's deadline passed"
	default:
		return "the request was refused"
	}
}

// prepareRefusalCode is the Connect code prepare's own mapping gives a
// refusal, so the unstarted-claim answer and a keyless submission answer with
// the same code for the same refusal. It mirrors poolPlanError's mapping for
// the types that can reach that branch and keeps an already-coded error's
// code.
func prepareRefusalCode(err error) connect.Code {
	if err == nil {
		return connect.CodeFailedPrecondition
	}
	var ce *connect.Error
	if errors.As(err, &ce) && ce.Code() != connect.CodeUnknown {
		return ce.Code()
	}
	return connect.CodeOf(poolPlanError(err))
}

// refusalGuidance is the safe guidance for an unclassified refusal that keeps
// its own Connect code.
func refusalGuidance(code connect.Code) string {
	switch code {
	case connect.CodeInternal:
		return "the server's log says why"
	case connect.CodeUnavailable, connect.CodeResourceExhausted:
		return "submit again under the same key"
	case connect.CodeCanceled:
		return "submit again under the same key if the submission is still wanted"
	case connect.CodeDeadlineExceeded:
		return "submit again under the same key"
	default:
		return "fix the request and submit again"
	}
}

// fmtInstant renders an instant in the one form error texts carry.
func fmtInstant(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}
