package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/dsl"
	"github.com/orkstack/orkstack/internal/engine"
)

// The callback door is plain JSON over HTTP for the reason the trigger invoke
// route is: the caller is an arbitrary external system that must not need a
// Connect client. It resolves ONLY an await declaring `callback: true`, with
// that await's bearer token.
const (
	AwaitCompletePath = "/v1/runs/{run_id}/awaits/{task_id}"
	AwaitRejectPath   = "/v1/runs/{run_id}/awaits/{task_id}/reject"
)

// awaitRejectBodyLimit bounds a rejection envelope: one reason of at most
// awaitReasonMaxBytes, JSON-escaped.
const awaitRejectBodyLimit = 4096

// maxDoorRunIDBytes is longer than any run id the engine mints or kept from
// an earlier release.
const maxDoorRunIDBytes = 200

// namesNoRun reports an id no run has: empty, longer than any, or holding a
// byte that is not printable ASCII, which the cluster would refuse.
func namesNoRun(id string) bool {
	return id == "" || len(id) > maxDoorRunIDBytes ||
		strings.ContainsFunc(id, func(r rune) bool { return r <= ' ' || r > '~' })
}

// doorFault logs why a door anyone may call, or a call every Orker repeats,
// could not answer, for the operator: at most one line a second, so no
// caller fills the log, and none for a caller that left.
func (s *Service) doorFault(ctx context.Context, msg string, args ...any) {
	if ctx.Err() != nil {
		return
	}
	s.doorFaults.Do(msg, func(dropped int) { s.logger.Warn(msg, append(args, "more_not_logged", dropped)...) })
}

// reasonCodeAt is the reason code a message begins with (docs/REASONS.md).
var reasonCodeAt = regexp.MustCompile(`^[A-Z][A-Z0-9]*(_[A-Z0-9]+)+\b`)

// doorMessage is what a door tells the sender that holds its token. What a
// sender can mend, a 4xx, is said as the API says it. A fault, a 5xx, is
// words, with the reason code it has: its cause names this deployment's
// hosts, buckets and paths, and is the log's. A sender is a system outside
// the deployment, whose token grants one start or one resolution.
func (s *Service) doorMessage(ctx context.Context, status int, err error, said, words string, args ...any) string {
	if status < http.StatusInternalServerError {
		return said
	}
	s.doorFault(ctx, "a door could not serve its sender", append(args, "error", redactedCause(err))...)
	if code := reasonCodeAt.FindString(connectMessage(err)); code != "" {
		return code + ": " + words
	}
	return words
}

// NewAwaitHandler serves both routes against svc.
func NewAwaitHandler(svc *Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+AwaitCompletePath, func(w http.ResponseWriter, r *http.Request) {
		resolveAwaitCallback(w, r, svc, false)
	})
	mux.HandleFunc("POST "+AwaitRejectPath, func(w http.ResponseWriter, r *http.Request) {
		resolveAwaitCallback(w, r, svc, true)
	})
	return mux
}

// resolveAwaitCallback authenticates one caller and delivers one resolution.
//
// THE LOAD-BEARING INVARIANT, the trigger door's: the token is the
// capability. It resolves exactly the await it was minted for — the run and
// task in the path are checked against it — and the namespace it acts in is
// the run's own, never the request's. No query, header or body field selects
// anything.
//
// The door queues nothing, retries nothing and keeps no record of what it
// delivered: it answers with the outcome of one signal, and a refused or
// failed request leaves nothing to deliver later.
func resolveAwaitCallback(w http.ResponseWriter, r *http.Request, svc *Service, reject bool) {
	ctx := r.Context()
	// 1. The token is read before any lookup: an unauthorized caller must not
	//    be able to probe a run at all.
	token, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		writeAwaitError(w, http.StatusUnauthorized, "unauthenticated",
			"an Authorization: Bearer <token> header is required")
		return
	}
	runID, taskID := r.PathValue("run_id"), r.PathValue("task_id")
	notFound := fmt.Sprintf("run %q has no callback await %q", runID, taskID)

	// 2. A task id that is not a slug names nothing, nor does a run id no run
	//    has.
	if err := dsl.ValidSlug("task id", taskID); err != nil || namesNoRun(runID) {
		writeAwaitError(w, http.StatusNotFound, "not_found", notFound)
		return
	}

	// 3. What the run was started with, from its own start event: the pinned
	//    definition and the plan that holds the token's digest.
	binding, err := svc.locate(ctx, runID)
	if err != nil {
		writeAwaitError(w, http.StatusNotFound, "not_found", notFound)
		return
	}
	if binding.Reader == nil {
		writeAwaitError(w, http.StatusServiceUnavailable, "unavailable", "no run reader configured")
		return
	}
	start, err := binding.Reader.RunStart(ctx, runID)
	if err != nil {
		if errors.Is(err, engine.ErrRunNotFound) {
			writeAwaitError(w, http.StatusNotFound, "not_found", notFound)
			return
		}
		// The caller has shown no token yet: what the cluster, or a run's key,
		// answered is the log's.
		svc.doorFault(ctx, "the await door could not read a run's start", "run_id", runID, "error", err)
		writeAwaitError(w, http.StatusServiceUnavailable, "unavailable", "the run could not be read; try again")
		return
	}

	// 4. A credential on the plan: one is minted for a callback await only,
	//    so none means no callback await of that id (404).
	cred, minted := start.Plan.Awaits[taskID]
	if !minted {
		writeAwaitError(w, http.StatusNotFound, "not_found", notFound)
		return
	}

	// 5. A wrong token on a real await (401) and an unknown await (404) are
	//    distinguishable, on the trigger door's reasoning: run ids and task
	//    ids are not confidential, tokens are. Verified BEFORE the
	//    definition is read: for a definition passed by reference that read
	//    is an object GET and a decode, which a caller without the token
	//    must never cause.
	if !verifyAwaitToken(cred, token) {
		writeAwaitError(w, http.StatusUnauthorized, "unauthenticated",
			"the bearer token does not authenticate this await")
		return
	}

	// 6. The definition's own word that the task is a callback await: read
	//    from object storage for a definition passed by reference, only now.
	again := fmt.Sprintf("the resolution of run %q could not be recorded now; send it again", runID)
	start, err = resolvedStart(ctx, binding, runID, start)
	if err != nil {
		status := http.StatusServiceUnavailable
		writeAwaitError(w, status, "unavailable", svc.doorMessage(ctx, status, err, "", again, "run_id", runID, "task_id", taskID))
		return
	}
	callback := false
	for _, task := range start.Orkflow.GetTasks() {
		if task.GetId() == taskID && task.GetAwait().GetCallback() {
			callback = true
		}
	}
	if !callback {
		writeAwaitError(w, http.StatusNotFound, "not_found", notFound)
		return
	}

	// 7. The body, bounded. A completion's bytes are kept verbatim.
	var (
		values []byte
		reason string
	)
	if reject {
		reason, err = awaitRejectReason(w, r)
		if err != nil {
			writeAwaitError(w, http.StatusBadRequest, "invalid_argument", err.Error())
			return
		}
	} else {
		limit := start.Plan.Limits.Proto().GetValuesMaxBytes()
		values, err = io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeAwaitError(w, http.StatusRequestEntityTooLarge, "invalid_argument",
					fmt.Sprintf("values: the values are over the %d-byte limit", limit))
				return
			}
			writeAwaitError(w, http.StatusBadRequest, "invalid_argument",
				fmt.Sprintf("read request body: %v", err))
			return
		}
		if len(bytes.Trim(values, jsonWhitespace)) == 0 {
			values = []byte("{}")
		}
	}

	// 8. The run, from the read model, WITHOUT a namespace check: the
	//    namespace a callback acts in is the run's own.
	run, err := svc.LookupRun(ctx, runID)
	if err != nil {
		if connect.CodeOf(err) == connect.CodeNotFound {
			writeAwaitError(w, http.StatusNotFound, "not_found", notFound)
			return
		}
		status, code := awaitDoorStatus(err)
		writeAwaitError(w, status, code, svc.doorMessage(ctx, status, err, err.Error(), again, "run_id", runID, "task_id", taskID))
		return
	}

	// 9. One core, shared with ResolveAwait.
	response, err := svc.resolveAwait(ctx, awaitResolution{
		binding: binding,
		run:     run,
		start:   start,
		taskID:  taskID,
		reject:  reject,
		reason:  reason,
		values:  values,
		via:     orkstackv1.AwaitResolvedVia_AWAIT_RESOLVED_VIA_CALLBACK,
		// The callback door verifies nobody: outside asserted mode the
		// resolution says it came by callback, and no header is read.
		principal: boundOriginAssertion(authn.Recorded(r.Context(), r.Header).ID),
		who:       authn.Recorded(r.Context(), r.Header),
	})
	if err != nil {
		status, code := awaitDoorStatus(err)
		writeAwaitError(w, status, code, svc.doorMessage(ctx, status, err, connectMessage(err), again, "run_id", runID, "task_id", taskID))
		return
	}

	// 10. 202: durably recorded in the run's history, not yet applied. The
	//    body never carries the run — a token holder learns the coordinates
	//    it already had and the digest of what it sent.
	encoded, err := MarshalJSON(response)
	if err != nil {
		status := http.StatusInternalServerError
		writeAwaitError(w, status, "internal", svc.doorMessage(ctx, status, err, "",
			fmt.Sprintf("the resolution of run %q was recorded; the answer could not be encoded", runID), "run_id", runID, "task_id", taskID))
		return
	}
	if start.Plan.Identity != nil {
		setAwaitDelivery(w.Header(), response)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write(append(encoded, '\n'))
}

// writeAwaitError answers the callback door's errors: every 503 carries
// Retry-After: 10 (beside a pending 202's), and every 429 asks again in a
// minute.
func writeAwaitError(w http.ResponseWriter, status int, code, message string) {
	switch status {
	case http.StatusServiceUnavailable:
		w.Header().Set("Retry-After", "10")
	case http.StatusTooManyRequests:
		w.Header().Set("Retry-After", "60")
	}
	writeTriggerError(w, status, code, message)
}

// awaitRejectReason reads the rejection envelope: exactly {"reason": "..."}.
func awaitRejectReason(w http.ResponseWriter, r *http.Request) (string, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, awaitRejectBodyLimit))
	if err != nil {
		return "", fmt.Errorf("read request body: %w", err)
	}
	var envelope struct {
		Reason *string `json:"reason"`
	}
	if err := decodeJSONValue(raw, &envelope, true); err != nil {
		return "", fmt.Errorf(`the request body must be one JSON object, {"reason": "..."}: %v`, err)
	}
	if envelope.Reason == nil {
		return "", errors.New(`reason is required: {"reason": "..."}`)
	}
	return *envelope.Reason, nil
}

// awaitDoorStatus maps resolveAwait's Connect code onto the HTTP status and
// error code the callback door answers with — the sibling of
// triggerSubmitStatus, with FailedPrecondition as 409: the await is not in a
// state that accepts this resolution.
func awaitDoorStatus(err error) (int, string) {
	switch code := connect.CodeOf(err); code {
	case connect.CodeInvalidArgument:
		return http.StatusBadRequest, code.String()
	case connect.CodeNotFound:
		return http.StatusNotFound, code.String()
	case connect.CodeFailedPrecondition:
		return http.StatusConflict, code.String()
	case connect.CodeUnavailable:
		return http.StatusServiceUnavailable, code.String()
	case connect.CodeResourceExhausted:
		return http.StatusTooManyRequests, code.String()
	default:
		return http.StatusInternalServerError, "internal"
	}
}

// connectMessage is a Connect error's own message, without the code prefix
// connect.Error.Error() adds: the HTTP envelope carries the code separately.
func connectMessage(err error) string {
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		return connectErr.Message()
	}
	return err.Error()
}
