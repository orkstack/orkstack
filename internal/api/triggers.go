package api

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/internal/telemetry"
	"github.com/orkstack/orkstack/pkg/artifacts"
	"github.com/orkstack/orkstack/pkg/triggers"
)

// The inbound trigger invoke endpoint is served as plain JSON over HTTP rather
// than through Connect, because the caller is an arbitrary external system —
// a CI job, a cron host, a curl one-liner — that must not need a Connect
// client to start a run. The management RPCs are Connect (trigger_service.go);
// this is the one route the outside world posts to.
const (
	// TriggerInvokePath starts one run of the trigger's orkflow.
	TriggerInvokePath = "/v1/triggers/{id}"

	// IdempotencyKeyHeader carries an optional SubmitRun idempotency key. It
	// is passed straight through: a claim is scoped by its namespace, and in
	// enforce mode by the trigger too (claim_key.go), so a trigger needs no
	// dedup logic of its own.
	IdempotencyKeyHeader = "Idempotency-Key"

	// bearerPrefix is the only Authorization scheme this route accepts.
	bearerPrefix = "Bearer "
)

// NewTriggerHandler serves the invoke route against svc.
func NewTriggerHandler(svc *Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+TriggerInvokePath, func(w http.ResponseWriter, r *http.Request) {
		invokeTrigger(w, r, svc)
	})
	return mux
}

// invokeTrigger authenticates one caller and starts one run.
//
// THE LOAD-BEARING INVARIANT: the namespace, orkflow name and version come
// only from the stored record. No path, query, header or body field selects
// them, so a body key named "orkflow_name" is input data like any other key
// and a token can start exactly the orkflow its trigger was created for.
func invokeTrigger(w http.ResponseWriter, r *http.Request, svc *Service) {
	// Every answer is counted once, under the found trigger's namespace, or
	// under none while no trigger is found.
	outcome, namespace := telemetry.TriggerInternal, ""
	defer func() { svc.triggerMetrics.Invocation(r.Context(), namespace, outcome) }()

	// 1. The Authorization header is read before any lookup: an unauthorized
	//    caller must not be able to probe the store at all.
	token, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		outcome = telemetry.TriggerUnauthenticated
		writeTriggerError(w, http.StatusUnauthorized, "unauthenticated",
			"an Authorization: Bearer <token> header is required")
		return
	}

	// 2. The record is resolved from the bare id. It must be read before the
	//    token can be judged, because the salt and digest to compare against
	//    live on it. An id that is not even shaped like one names nothing.
	id := r.PathValue("id")
	if !triggers.ValidID(id) {
		outcome = telemetry.TriggerNotFound
		writeTriggerError(w, http.StatusNotFound, "not_found", fmt.Sprintf("trigger %q not found", id))
		return
	}
	record, found, err := svc.Triggers().Get(r.Context(), id)
	if err != nil {
		// The caller has shown no token yet: what the store answered is the
		// log's.
		svc.doorFault(r.Context(), "the trigger door could not read its trigger", "trigger", id, "error", err)
		writeTriggerError(w, http.StatusInternalServerError, "storage_error", "the trigger could not be read; try again")
		return
	}
	if !found {
		outcome = telemetry.TriggerNotFound
		writeTriggerError(w, http.StatusNotFound, "not_found", fmt.Sprintf("trigger %q not found", id))
		return
	}

	// 3. A wrong token on a real id (401) and an unknown id (404) are
	//    deliberately distinguishable: trigger ids are not confidential, only
	//    tokens are, the same way webhook ids are not treated as secrets.
	namespace = artifacts.ResolveNamespace(record.Namespace)
	if !triggers.VerifySecret(record, token) {
		outcome = telemetry.TriggerUnauthenticated
		writeTriggerError(w, http.StatusUnauthorized, "unauthenticated",
			"the bearer token does not authenticate this trigger")
		return
	}

	// 4. The body IS the run's input object, not an envelope around it.
	input, err := triggerInput(w, r)
	if err != nil {
		outcome = telemetry.TriggerInvalidArgument
		writeTriggerError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}

	// 5. The caller's correlation reference rides one optional header, read
	//    only after the token was verified, so an unauthenticated caller
	//    learns nothing from it. It is validated on the same terms as a
	//    malformed body: refused here, before anything is minted. It names
	//    the caller's own correlation and selects nothing.
	reference := r.Header.Get(OriginReferenceHeader)
	if err := ValidateOriginReference(reference); err != nil {
		outcome = telemetry.TriggerInvalidArgument
		writeTriggerError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		return
	}

	// 6-7. One invoke is one submission, started through the seam every
	//      door with a kind of its own uses: the origin is TRIGGER, stamped
	//      from the stored record, never from the request. allow_empty_pool
	//      is always false: a pool with no live Orker fails the invoke loudly
	//      rather than starting a run that would never leave PENDING.
	response, err := svc.submitFrom(r.Context(), &orkstackv1.SubmitRunRequest{
		OrkflowName:    record.OrkflowName,
		OrkflowVersion: record.OrkflowVersion,
		Namespace:      record.Namespace,
		Input:          input,
		IdempotencyKey: r.Header.Get(IdempotencyKeyHeader),
		AllowEmptyPool: false,
	}, &orkstackv1.RunOrigin{
		Kind:        orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_TRIGGER,
		Id:          record.ID,
		Reference:   reference,
		Description: boundOriginAssertion(record.Description),
		// In observe and enforce mode a trigger's door verifies nobody: the
		// origin names the trigger, and a caller-chosen header reaches nothing.
		Principal: boundOriginAssertion(authn.Recorded(r.Context(), r.Header).ID),
	})
	if err != nil {
		status, code := triggerSubmitStatus(err)
		outcome = triggerOutcome(status)
		if status == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", strconv.FormatInt(retryAfterSeconds(svc.concurrency.RetryAfter), 10))
		}
		// Whether the cluster took the start is not known: only a key makes
		// sending it again safe.
		words := "the engine could not say now whether the run was started; "
		if refusedBeforeStart[reasonCodeAt.FindString(connectMessage(err))] {
			words = "this request started no run; send it again"
		} else if r.Header.Get(IdempotencyKeyHeader) != "" {
			words += "send the request again with the same Idempotency-Key"
		} else {
			words += "the run may have been started all the same: look for it before you send the request again, since it has no Idempotency-Key"
		}
		message := svc.doorMessage(r.Context(), status, err, err.Error(), words, "trigger", record.ID)
		if status == http.StatusNotFound {
			// The API's own words list what is there, for an operator.
			message = "the trigger's Orkflow, its pinned version or its namespace no longer exists"
		}
		if reason, ok := starterRefusal(err); ok {
			// The bearer of a trigger's token is told the reason, never
			// who bound the trigger, by which binding, or what the
			// Orkflow asks for: that is the engine's log line.
			svc.logger.Warn("a trigger's run was refused an identity", "trigger", record.ID, "error", err.Error())
			message = reason + ": this trigger may not start a run that holds an identity; its owner can see why with orkctl trigger list"
		}
		writeTriggerError(w, status, code, message)
		return
	}
	// The run is started, whatever the answer's encoding does next.
	outcome = telemetry.TriggerStarted

	// 8. The same envelope `orkctl run submit --json` and the UI already read,
	//    in the short-enum dialect every other JSON surface uses (json.go).
	encoded, err := MarshalJSON(response.Msg)
	if err != nil {
		status := http.StatusInternalServerError
		writeTriggerError(w, status, "internal", svc.doorMessage(r.Context(), status, err, "",
			fmt.Sprintf("the run was started as %s; the answer could not be encoded", response.Msg.GetRun().GetId()), "trigger", record.ID))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(append(encoded, '\n'))
}

// refusedBeforeStart are the reason codes of a refusal that came before a run
// id was minted (or before any start was issued): nothing was started
// (docs/REASONS.md). The claim-head protocol's refusals all happen before any
// StartRun.
var refusedBeforeStart = map[string]bool{
	engine.ConcurrencyUnsupportedCode: true, engine.ConcurrencyCheckUnavailableCode: true,
	reasonClaimProtocolUnavailable: true, reasonIdempotencyKeyRetired: true,
	reasonIdempotencyKeyHeld: true, reasonIdempotencyStartPending: true,
	reasonIdempotencyHeadUnreadable: true, codeStoreRefused: true, codeClusterRefused: true,
	engine.ClaimResetCode: true, engine.ClaimLifeUnreadableCode: true,
}

// triggerInput reads the request body as the run's input.
//
// The read is bounded by the same limit the webhook adapter bounds its own
// bodies with (httpRequestBodyLimit): one number for every plain-HTTP surface
// on this port. An empty body means no input, and the orkflow's declared
// defaults then apply exactly as they do for any other submission.
func triggerInput(w http.ResponseWriter, r *http.Request) (*orkstackv1.Payload, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, httpRequestBodyLimit))
	if err != nil {
		return nil, fmt.Errorf("read request body: %w", err)
	}
	body := bytes.Trim(raw, jsonWhitespace)
	if len(body) == 0 {
		return nil, nil
	}
	// The whole body must be ONE JSON value. Checked before decoding because
	// the decoder reads the first value and would silently ignore whatever
	// followed it, accepting `{"a":1}{"b":2}` as `{"a":1}` — a caller sending
	// two objects has a bug and has to hear about it.
	// A key written twice is refused here too, naming it: protojson would
	// refuse it as well, but only as a "duplicate map key" at a byte offset.
	var probe jsontext.Value
	if err := json.Unmarshal(body, &probe); err != nil {
		return nil, fmt.Errorf("request body is not valid JSON: %s", stablejson.Explain(err))
	}
	// A JSON array, string or number is a well-formed document that is not an
	// input object. Saying so beats protojson's "unexpected token", which
	// describes the parse rather than the contract.
	if body[0] != '{' {
		return nil, fmt.Errorf("request body must be a JSON object holding the run's input")
	}
	data := &structpb.Struct{}
	if err := UnmarshalJSON(body, data); err != nil {
		return nil, fmt.Errorf("decode request body: %w", err)
	}
	return &orkstackv1.Payload{Data: data}, nil
}

// bearerToken reads "Authorization: Bearer <token>". A missing header, another
// scheme, or an empty token are all the same answer: this request presented
// no trigger token.
func bearerToken(header string) (string, bool) {
	if len(header) < len(bearerPrefix) || !strings.EqualFold(header[:len(bearerPrefix)], bearerPrefix) {
		return "", false
	}
	token := strings.TrimSpace(header[len(bearerPrefix):])
	return token, token != ""
}

// triggerSubmitStatus maps SubmitRun's Connect code onto the HTTP status and
// error code this route answers with. The adapter adds no classification of
// its own: every row below is SubmitRun's own refusal carried through.
//
// The 400, 404 and 412 rows are refused by SubmitRun's preparation before a
// run id is minted, so a refused invoke leaves nothing behind — no id burnt,
// no claim taken, no run recorded.
func triggerSubmitStatus(err error) (int, string) {
	if isBusy(err) {
		// A concurrency limit's line or keys full, or a max_running filled by
		// queued runs: worth sending again after Retry-After.
		return http.StatusTooManyRequests, connect.CodeResourceExhausted.String()
	}
	// A run that would hold an identity, refused for its trigger's binder
	// or consent, is the invoke's 403 with the reason (workload-identity
	// §3.2): the caller's token was good, the trigger may not start it.
	if _, ok := starterRefusal(err); ok {
		return http.StatusForbidden, "permission_denied"
	}
	switch code := connect.CodeOf(err); code {
	case connect.CodeInvalidArgument:
		return http.StatusBadRequest, code.String()
	case connect.CodeNotFound:
		return http.StatusNotFound, code.String()
	case connect.CodePermissionDenied:
		// The Idempotency-Key names a run this trigger did not start: no
		// retry under it can succeed.
		return http.StatusForbidden, code.String()
	case connect.CodeFailedPrecondition:
		return http.StatusPreconditionFailed, code.String()
	case connect.CodeUnavailable, connect.CodeResourceExhausted,
		connect.CodeCanceled, connect.CodeDeadlineExceeded:
		// An unreachable cluster, a rate-limiting one, and a submit the
		// caller left before it was answered are all worth sending again,
		// and this route names them as one.
		return http.StatusServiceUnavailable, connect.CodeUnavailable.String()
	case connect.CodeAlreadyExists:
		// The Idempotency-Key was used for another submission: a retry of
		// this request can never succeed, so it is a conflict, not a 500.
		return http.StatusConflict, code.String()
	default:
		return http.StatusInternalServerError, "internal"
	}
}

// triggerOutcome is the metric outcome of a submission this route refused,
// from the status triggerSubmitStatus chose for it.
func triggerOutcome(status int) string {
	switch status {
	case http.StatusBadRequest:
		return telemetry.TriggerInvalidArgument
	case http.StatusNotFound:
		return telemetry.TriggerNotFound
	case http.StatusPreconditionFailed, http.StatusForbidden:
		return telemetry.TriggerRefused
	case http.StatusServiceUnavailable, http.StatusTooManyRequests:
		return telemetry.TriggerUnavailable
	case http.StatusConflict:
		return telemetry.TriggerConflict
	default:
		return telemetry.TriggerInternal
	}
}

// writeTriggerError answers with the error envelope the webhook adapter
// already uses (webhookErrorEnvelope), so a client renders every plain-HTTP
// failure on this port the same way.
func writeTriggerError(w http.ResponseWriter, status int, code, message string) {
	writeWebhookError(w, status, code, message)
}

// retryAfterSeconds is Retry-After's whole seconds, at least 1.
func retryAfterSeconds(d time.Duration) int64 {
	return max(1, int64((d+time.Second-1)/time.Second))
}

// starterRefusal reports a submission refused by checkStarter, and its
// reason, read from the refusal's own leading reason.
func starterRefusal(err error) (string, bool) {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return "", false
	}
	reason, _, _ := strings.Cut(ce.Message(), ":")
	switch reason {
	case reasonStarterNotRecorded, reasonStarterNotPermitted, reasonStarterNotConsented:
		return reason, true
	}
	return "", false
}
