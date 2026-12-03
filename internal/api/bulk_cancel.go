package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/authn"
	"github.com/orkstack/orkstack/internal/engine"
	"github.com/orkstack/orkstack/internal/enumname"
	"github.com/orkstack/orkstack/internal/listfilter"
	"github.com/orkstack/orkstack/internal/runstatus"
	"github.com/orkstack/orkstack/internal/stablejson"
	"github.com/orkstack/orkstack/pkg/artifacts"
)

// The refusals of CancelRuns (docs/REASONS.md).
const (
	BulkCancelTooManyCode         = "BULK_CANCEL_TOO_MANY"
	BulkCancelFilterRequiredCode  = "BULK_CANCEL_FILTER_REQUIRED"
	BulkCancelPreviewRequiredCode = "BULK_CANCEL_PREVIEW_REQUIRED"
	BulkCancelPreviewMismatchCode = "BULK_CANCEL_PREVIEW_MISMATCH"
)

// bulkCancelReasonMax is the most a bulk cancel's reason may be, as a force
// cancel's.
const bulkCancelReasonMax = 512

// BulkCancelSettings are engine.runs.bulk_cancel_*. A zero field is its
// default.
type BulkCancelSettings struct {
	// DefaultMax is how many runs a preview that names no max_runs lists;
	// Max is the most one may name.
	DefaultMax, Max int
	// ScanFactor bounds how many open runs a preview reads: ScanFactor times
	// its max_runs, child runs included.
	ScanFactor int
	// Parallel is how many runs a confirm asks to cancel at once.
	Parallel int
	// ListTimeout bounds a listing; Timeout bounds a confirm's cancels. Each
	// has its own, so a slow list never starves the cancels.
	ListTimeout, Timeout time.Duration
}

// DefaultBulkCancelSettings are the defaults docs/DEPLOY.md states.
func DefaultBulkCancelSettings() BulkCancelSettings {
	return BulkCancelSettings{DefaultMax: 100, Max: 500, ScanFactor: 4, Parallel: 8, ListTimeout: 20 * time.Second, Timeout: 60 * time.Second}
}

// Check refuses settings with which no bulk cancel could act, naming the
// setting.
func (b BulkCancelSettings) Check() error {
	var errs []error
	positive := func(name string, v int) {
		if v < 1 {
			errs = append(errs, fmt.Errorf("engine.runs.%s must be at least 1, got %d", name, v))
		}
	}
	positive("bulk_cancel_default_max", b.DefaultMax)
	positive("bulk_cancel_max", b.Max)
	positive("bulk_cancel_scan_factor", b.ScanFactor)
	positive("bulk_cancel_parallel", b.Parallel)
	if b.DefaultMax > b.Max {
		errs = append(errs, fmt.Errorf("engine.runs.bulk_cancel_default_max %d is above engine.runs.bulk_cancel_max %d", b.DefaultMax, b.Max))
	}
	if b.ListTimeout <= 0 {
		errs = append(errs, fmt.Errorf("engine.runs.bulk_cancel_list_timeout must be above 0s, got %s", b.ListTimeout))
	}
	if b.Timeout <= 0 {
		errs = append(errs, fmt.Errorf("engine.runs.bulk_cancel_timeout must be above 0s, got %s", b.Timeout))
	}
	return errors.Join(errs...)
}

func (b BulkCancelSettings) withDefaults() BulkCancelSettings {
	d := DefaultBulkCancelSettings()
	if b.DefaultMax == 0 {
		b.DefaultMax = d.DefaultMax
	}
	if b.Max == 0 {
		b.Max = d.Max
	}
	if b.ScanFactor == 0 {
		b.ScanFactor = d.ScanFactor
	}
	if b.Parallel == 0 {
		b.Parallel = d.Parallel
	}
	if b.ListTimeout == 0 {
		b.ListTimeout = d.ListTimeout
	}
	if b.Timeout == 0 {
		b.Timeout = d.Timeout
	}
	return b
}

// BulkCancelCounter counts each run a confirm acted on, by its outcome
// (telemetry.BulkCancelInstruments).
type BulkCancelCounter interface {
	CountBulkCancel(ctx context.Context, outcome string)
}

func bulkCancelRefused(reason string, code connect.Code, err error) error {
	return connect.NewError(code, fmt.Errorf("%s: %w", reason, err))
}

// CancelRuns previews, or confirms a preview of, the cancel of the open runs
// of one namespace a filter matches (docs/OPERATIONS.md, "Ending runs").
func (s *Service) CancelRuns(
	ctx context.Context,
	req *connect.Request[orkstackv1.CancelRunsRequest],
) (*connect.Response[orkstackv1.CancelRunsResponse], error) {
	msg := req.Msg
	if msg.GetNamespace() == "" || len(msg.GetFilters()) == 0 {
		return nil, bulkCancelRefused(BulkCancelFilterRequiredCode, connect.CodeInvalidArgument,
			errors.New("a bulk cancel names its namespace and at least one filter"))
	}
	if err := checkBulkCancelReason(msg.GetReason()); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	set, err := listfilter.MustSpec(&orkstackv1.ListRunsRequest{}).Compile(msg.GetFilters())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	ns, err := s.namespace(ctx, msg.GetNamespace())
	if err != nil {
		return nil, err
	}
	if msg.GetConfirm() {
		return s.confirmBulkCancel(ctx, req, ns.GetName(), set)
	}
	limit := int(msg.GetMaxRuns())
	if limit == 0 {
		limit = s.bulkCancel.DefaultMax
	}
	if limit < 1 || limit > s.bulkCancel.Max {
		return nil, bulkCancelRefused(BulkCancelTooManyCode, connect.CodeInvalidArgument,
			fmt.Errorf("max_runs %d is not between 1 and engine.runs.bulk_cancel_max %d", msg.GetMaxRuns(), s.bulkCancel.Max))
	}
	resp, err := s.previewBulkCancel(ctx, ns.GetName(), msg.GetFilters(), set, limit)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(resp), nil
}

// checkBulkCancelReason holds the reason to a force cancel's rule: required,
// at most 512 bytes of valid UTF-8, and nothing that shows as something else.
func checkBulkCancelReason(reason string) error {
	switch {
	case reason == "":
		return errors.New("a reason is required")
	case len(reason) > bulkCancelReasonMax:
		return fmt.Errorf("the reason is %d bytes, over %d", len(reason), bulkCancelReasonMax)
	case !utf8.ValidString(reason) || strings.ContainsFunc(reason, func(r rune) bool {
		return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp)
	}):
		return errors.New("the reason holds a control or invisible character, or is not UTF-8")
	}
	return nil
}

// openStatusFilter is the filter every bulk listing is held to: the runs a
// cancel can still reach. PAUSED is named only where the cluster indexes
// paused runs; elsewhere a paused run reads RUNNING.
func (s *Service) openStatusFilter() *orkstackv1.FieldFilter {
	values := []string{"PENDING", "RUNNING"}
	if s.pausePlan.Indexed {
		values = append(values, "PAUSED")
	}
	return &orkstackv1.FieldFilter{Field: "status", Op: orkstackv1.FilterOperator_FILTER_OPERATOR_IN, Values: values}
}

// isChildRun says whether a composed task started run: a cancel of its root
// reaches it, so a bulk cancel never acts on it.
func isChildRun(run *orkstackv1.Run) bool {
	return run.GetOrigin().GetKind() == orkstackv1.RunOriginKind_RUN_ORIGIN_KIND_PARENT_RUN
}

// bulkListing is what one pass over the open runs a filter matches found.
type bulkListing struct {
	eligible, children []*orkstackv1.Run
	scanned            int
	truncated          bool
}

// errBulkListTimeout is the cause of a listing ended by
// engine.runs.bulk_cancel_list_timeout, told from a caller that went away.
var errBulkListTimeout = errors.New("engine.runs.bulk_cancel_list_timeout ended the listing")

// errBulkTimeout is the cause of a confirm ended by
// engine.runs.bulk_cancel_timeout.
var errBulkTimeout = errors.New("engine.runs.bulk_cancel_timeout ended")

// bulkStop says when a listing has read enough: done is asked after each
// eligible run.
type bulkStop struct {
	scanMax int
	done    func(eligible []*orkstackv1.Run) bool
}

// listBulk reads the open runs filters match, newest first, until stop.done
// holds, it has read stop.scanMax rows, or ListTimeout has passed. A listing
// its own bound cut short is truncated; one that read nothing in that time,
// or whose list failed for any other reason, is an error: a slow index never
// reads as "nothing matches".
func (s *Service) listBulk(ctx context.Context, namespace string, filters []*orkstackv1.FieldFilter, stop bulkStop) (bulkListing, error) {
	listCtx, cancel := context.WithTimeoutCause(ctx, s.bulkCancel.ListTimeout, errBulkListTimeout)
	defer cancel()
	query := append(slices.Clone(filters), s.openStatusFilter())
	var (
		out   bulkListing
		token string
	)
	for {
		size := min(MaxRunPageSize, stop.scanMax-out.scanned)
		// A source that does not watch its context is not asked past the bound.
		err := listCtx.Err()
		var resp *connect.Response[orkstackv1.ListRunsResponse]
		if err == nil {
			resp, err = s.ListRuns(listCtx, connect.NewRequest(&orkstackv1.ListRunsRequest{
				Namespace: namespace, Filters: query, PageSize: int32(size), PageToken: token,
			}))
		}
		if err != nil {
			if ctx.Err() == nil && errors.Is(context.Cause(listCtx), errBulkListTimeout) {
				if out.scanned == 0 {
					return bulkListing{}, connect.NewError(connect.CodeUnavailable,
						fmt.Errorf("list the open runs of namespace %q: %w before any run was read: %v", namespace, errBulkListTimeout, err))
				}
				out.truncated = true
				return out, nil
			}
			return bulkListing{}, err
		}
		runs := resp.Msg.GetRuns()
		token = resp.Msg.GetNextPageToken()
		for i, run := range runs {
			out.scanned++
			if isChildRun(run) {
				out.children = append(out.children, run)
				continue
			}
			out.eligible = append(out.eligible, run)
			if stop.done(out.eligible) {
				// What was listed is all only if nothing is left to read.
				out.truncated = i < len(runs)-1 || token != ""
				return out, nil
			}
		}
		switch {
		case token == "":
			return out, nil
		case out.scanned >= stop.scanMax, len(runs) == 0:
			out.truncated = true
			return out, nil
		}
	}
}

func (s *Service) previewBulkCancel(ctx context.Context, namespace string, filters []*orkstackv1.FieldFilter, set listfilter.Set, limit int) (*orkstackv1.CancelRunsResponse, error) {
	listed, err := s.listBulk(ctx, namespace, filters, bulkStop{
		scanMax: limit * s.bulkCancel.ScanFactor,
		done:    func(eligible []*orkstackv1.Run) bool { return len(eligible) == limit },
	})
	if err != nil {
		return nil, err
	}
	resp := &orkstackv1.CancelRunsResponse{
		Matched:   int32(len(listed.eligible)),
		Scanned:   int32(listed.scanned),
		Truncated: listed.truncated,
	}
	ids := make([]string, 0, len(listed.eligible))
	for _, run := range listed.eligible {
		ids = append(ids, run.GetId())
		resp.Results = append(resp.Results, bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_WOULD_CANCEL, ""))
	}
	for _, run := range listed.children {
		resp.Results = append(resp.Results, bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_EXCLUDED_CHILD,
			"a child run: cancelling its root reaches it"))
	}
	if resp.PreviewDigest, err = bulkDigest(namespace, set, ids); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return resp, nil
}

func bulkResult(run *orkstackv1.Run, outcome orkstackv1.CancelRunsOutcome, message string) *orkstackv1.CancelRunsResult {
	return &orkstackv1.CancelRunsResult{RunId: run.GetId(), Orkflow: run.GetOrkflowName(), Status: run.GetStatus(), Outcome: outcome, Message: message}
}

// bulkDigest names a preview: its namespace, its filters in canonical form
// and its ids, sorted. A confirm that changes any of them changes it. It
// binds a confirm to what it says it previewed, so drift between the two is
// refused; it is no proof the server listed those ids, which is why each run
// is checked again before it is acted on.
func bulkDigest(namespace string, set listfilter.Set, ids []string) (string, error) {
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	body, err := stablejson.Marshal(struct {
		Namespace string   `json:"namespace"`
		Filters   string   `json:"filters"`
		RunIDs    []string `json:"run_ids"`
	}{namespace, set.Key(), sorted})
	if err != nil {
		return "", fmt.Errorf("digest a bulk cancel preview: %w", err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

func newBulkRequestID() string {
	var b [12]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails (Go 1.24)
	return "bulk-" + hex.EncodeToString(b[:])
}

// checkConfirm refuses a confirm that is not of a preview, before anything is
// read or written, and answers its digest.
func (s *Service) checkConfirm(msg *orkstackv1.CancelRunsRequest, namespace string, set listfilter.Set) (string, error) {
	ids := msg.GetRunIds()
	if len(ids) == 0 || msg.GetPreviewDigest() == "" {
		return "", bulkCancelRefused(BulkCancelPreviewRequiredCode, connect.CodeInvalidArgument,
			errors.New("a confirm carries the run_ids and preview_digest of a preview"))
	}
	if len(ids) > s.bulkCancel.Max {
		return "", bulkCancelRefused(BulkCancelTooManyCode, connect.CodeInvalidArgument,
			fmt.Errorf("%d run ids is above engine.runs.bulk_cancel_max %d", len(ids), s.bulkCancel.Max))
	}
	digest, err := bulkDigest(namespace, set, ids)
	if err != nil {
		return "", connect.NewError(connect.CodeInternal, err)
	}
	if digest != msg.GetPreviewDigest() || hasDuplicate(ids) {
		return "", bulkCancelRefused(BulkCancelPreviewMismatchCode, connect.CodeFailedPrecondition,
			errors.New("the run ids, namespace or filters are not those of the preview the digest names; preview again"))
	}
	return digest, nil
}

// relistIndexed asks the index whether each id still matches the set's
// indexed filters, which are no field of a run's row, by listing again until
// every id is seen or the listing's bounds end it. It answers nil when the
// set has none. An id it did not reach is unknown, not changed.
func (s *Service) relistIndexed(ctx context.Context, namespace string, filters []*orkstackv1.FieldFilter, set listfilter.Set, ids []string) (map[string]bool, bool, error) {
	if len(set.Indexed()) == 0 {
		return nil, false, nil
	}
	want := make(map[string]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	seen := make(map[string]bool, len(ids))
	listed, err := s.listBulk(ctx, namespace, filters, bulkStop{
		scanMax: s.bulkCancel.Max * s.bulkCancel.ScanFactor,
		done: func(eligible []*orkstackv1.Run) bool {
			if id := eligible[len(eligible)-1].GetId(); want[id] {
				seen[id] = true
			}
			return len(seen) == len(want)
		},
	})
	if err != nil {
		return nil, false, err
	}
	return seen, listed.truncated, nil
}

// confirmBulkCancel acts on exactly the ids of the preview whose digest the
// request carries. Its run.cancel.bulk record is written before any run is
// asked; what became of each run is recorded after
// (run.cancel.bulk.completed), and each run asked has a run.cancel record.
func (s *Service) confirmBulkCancel(
	ctx context.Context,
	req *connect.Request[orkstackv1.CancelRunsRequest],
	namespace string,
	set listfilter.Set,
) (*connect.Response[orkstackv1.CancelRunsResponse], error) {
	msg := req.Msg
	digest, err := s.checkConfirm(msg, namespace, set)
	if err != nil {
		return nil, err
	}
	ids := msg.GetRunIds()
	stillListed, relistCut, err := s.relistIndexed(ctx, namespace, msg.GetFilters(), set, ids)
	if err != nil {
		return nil, err
	}
	asked := authn.Recorded(ctx, req.Header())
	one := bulkCancelOne{
		s: s, req: req, namespace: namespace, matcher: set.WithoutIndexed(), stillListed: stillListed, relistCut: relistCut,
		request:   engine.CancelRequest{Reason: msg.GetReason(), Principal: boundOriginAssertion(asked.ID), Verified: asked.Verified},
		requestID: newBulkRequestID(),
	}
	one.record(ctx, "run.cancel.bulk", auditNoTarget, fmt.Sprintf("request_id=%s digest=%s filter=%q runs=%d reason=%q",
		one.requestID, digest, filterTexts(msg.GetFilters()), len(ids), msg.GetReason()), nil)

	results := one.actAll(ctx, ids)
	s.summarizeBulk(ctx, one.requestID, digest, results)
	return connect.NewResponse(&orkstackv1.CancelRunsResponse{
		Matched: int32(len(ids)), PreviewDigest: digest, Results: results, RequestId: one.requestID,
	}), nil
}

// actAll acts on every id, at most Parallel at once, within Timeout.
func (b bulkCancelOne) actAll(ctx context.Context, ids []string) []*orkstackv1.CancelRunsResult {
	cancelCtx, cancel := context.WithTimeoutCause(ctx, b.s.bulkCancel.Timeout, errBulkTimeout)
	defer cancel()
	results := make([]*orkstackv1.CancelRunsResult, len(ids))
	work := make(chan int)
	var wg sync.WaitGroup
	for range min(b.s.bulkCancel.Parallel, len(ids)) {
		wg.Go(func() {
			for i := range work {
				results[i] = b.act(cancelCtx, ids[i])
			}
		})
	}
	for i := range ids {
		work <- i
	}
	close(work)
	wg.Wait()
	return results
}

// summarizeBulk counts each outcome and notes them for the request's
// run.cancel.bulk.completed record.
func (s *Service) summarizeBulk(ctx context.Context, requestID, digest string, results []*orkstackv1.CancelRunsResult) {
	counts := map[orkstackv1.CancelRunsOutcome]int{}
	for _, r := range results {
		counts[r.GetOutcome()]++
		if s.bulkCancelCounter != nil {
			s.bulkCancelCounter.CountBulkCancel(ctx, strings.ToLower(enumname.Of(r.GetOutcome())))
		}
	}
	noteAudit(ctx, fmt.Sprintf("request_id=%s digest=%s requested=%d already_ended=%d skipped_changed=%d failed=%d not_reached=%d%s",
		requestID, digest,
		counts[orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED],
		counts[orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_ALREADY_ENDED],
		counts[orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_SKIPPED_CHANGED],
		counts[orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED],
		counts[orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_NOT_REACHED],
		failedIDs(results)))
}

func filterTexts(filters []*orkstackv1.FieldFilter) string {
	texts := make([]string, 0, len(filters))
	for _, f := range filters {
		texts = append(texts, listfilter.Format(f))
	}
	return strings.Join(texts, " ")
}

func hasDuplicate(ids []string) bool {
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			return true
		}
		seen[id] = struct{}{}
	}
	return false
}

// bulkFailuresNamed is how many failed runs a summary names; the count says
// how many there were.
const bulkFailuresNamed = 20

// failedIDs names the runs whose cancel failed, for the summary record.
func failedIDs(results []*orkstackv1.CancelRunsResult) string {
	var ids []string
	for _, r := range results {
		if r.GetOutcome() == orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED {
			ids = append(ids, r.GetRunId())
		}
	}
	if len(ids) == 0 {
		return ""
	}
	if more := len(ids) - bulkFailuresNamed; more > 0 {
		return " failures=" + strings.Join(ids[:bulkFailuresNamed], ",") + fmt.Sprintf(",+%d more", more)
	}
	return " failures=" + strings.Join(ids, ",")
}

// bulkCancelOne is what a confirm does with each run it was given.
type bulkCancelOne struct {
	s           *Service
	req         *connect.Request[orkstackv1.CancelRunsRequest]
	namespace   string
	matcher     listfilter.Set
	stillListed map[string]bool
	relistCut   bool
	request     engine.CancelRequest
	requestID   string
}

// endedWhy says what ended ctx: the confirm's own bound, or the caller.
func endedWhy(ctx context.Context) string {
	if errors.Is(context.Cause(ctx), errBulkTimeout) {
		return errBulkTimeout.Error()
	}
	return "the request was cancelled"
}

// act checks one previewed run again and, if it still qualifies, asks it to
// cancel as CancelRun does, with a run.cancel record of its own that names
// the bulk request.
func (b bulkCancelOne) act(ctx context.Context, id string) *orkstackv1.CancelRunsResult {
	byID := func(outcome orkstackv1.CancelRunsOutcome, message string) *orkstackv1.CancelRunsResult {
		return &orkstackv1.CancelRunsResult{RunId: id, Outcome: outcome, Message: message}
	}
	notReached := func() *orkstackv1.CancelRunsResult {
		return byID(orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_NOT_REACHED, endedWhy(ctx)+" before this run was asked")
	}
	if ctx.Err() != nil {
		return notReached()
	}
	run, err := b.s.lookupRunInResolved(ctx, id, b.namespace)
	switch {
	case err != nil && ctx.Err() != nil:
		return notReached()
	case connect.CodeOf(err) == connect.CodeNotFound:
		return byID(orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_SKIPPED_CHANGED, "not found in namespace "+b.namespace)
	case err != nil:
		return byID(orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED, "could not be read: "+err.Error())
	case runstatus.IsTerminal(run.GetStatus()):
		return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_ALREADY_ENDED, "")
	case isChildRun(run):
		return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_SKIPPED_CHANGED, "a child run: cancelling its root reaches it")
	case !b.matcher.Match(run):
		return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_SKIPPED_CHANGED, "no longer matches the filter")
	case b.stillListed != nil && !b.stillListed[id] && b.relistCut:
		return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_NOT_REACHED,
			"could not be checked again against the filter's concurrency fields: the listing was cut short; preview again")
	case b.stillListed != nil && !b.stillListed[id]:
		return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_SKIPPED_CHANGED, "no longer matches the filter")
	}
	err = b.s.requestCancel(ctx, id, b.request)
	b.record(ctx, "run.cancel", id, fmt.Sprintf("bulk_request_id=%s reason=%q", b.requestID, b.req.Msg.GetReason()), err)
	switch {
	case err != nil && ctx.Err() != nil:
		return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED,
			endedWhy(ctx)+" while this run was being asked: it may have been asked to cancel; read the run")
	case err != nil:
		return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_FAILED, err.Error())
	}
	return bulkResult(run, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED, "")
}

// record writes one audit record of this confirm, as the interceptor's own
// would read: the request's run.cancel.bulk before any run is asked, and the
// run.cancel of each run asked.
func (b bulkCancelOne) record(ctx context.Context, action, target, detail string, err error) {
	if b.s.audit == nil {
		return
	}
	at := b.s.audit.now().UTC()
	rec := &orkstackv1.AuditRecord{
		SchemaVersion: artifacts.AuditSchemaVersion,
		Id:            artifacts.NewAuditID(at),
		At:            timestamppb.New(at),
		Principal:     authn.Recorded(ctx, b.req.Header()).ID,
		SourceAddress: b.req.Peer().Addr,
		Action:        action,
		Procedure:     orkstackv1connect.RunServiceCancelRunsProcedure,
		Namespace:     b.namespace,
		Target:        target,
		Detail:        detail,
		Succeeded:     err == nil,
	}
	if err != nil {
		rec.ErrorCode = connect.CodeOf(err).String()
	}
	stampDecision(ctx, rec, decisionFrom(ctx))
	b.s.audit.Record(ctx, rec)
}
