package main

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// receiptWords are the words a receipt's outcome is said in, the UI's too.
var receiptWords = map[orkstackv1.ReceiptOutcome]string{
	orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED:      "accepted",
	orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DUPLICATE:     "duplicate",
	orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_REJECTED:      "rejected",
	orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DEAD_LETTERED: "dead-lettered",
	orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DROPPED:       "dropped",
	orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_RELEASED:      "released",
	orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_FILTERED:      "filtered",
}

func newEventSourceReceiptsCommand(g *globalFlags) *cobra.Command {
	var filterTexts *[]string
	var since time.Duration
	var limit int
	cmd := &cobra.Command{
		Use:   "receipts <name>",
		Short: "List what was decided about an event source's messages, newest first",
		Long: "receipts lists a source's receipts, newest first: each message delivery and\n" +
			"what was decided about it, with the run it started, or the reason it was not\n" +
			"accepted. A dead letter is expected, and superseded when the same message was\n" +
			"accepted later.",
		Example: "  orkctl event-source receipts orders --filter outcome=DEAD_LETTERED --since 24h\n" +
			"  orkctl event-source receipts orders --filter message_id=sqs:0b5c",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			filters, err := parseFilterFlags(*filterTexts)
			if err != nil {
				return err
			}
			if since < 0 || limit < 1 {
				return fmt.Errorf("--since is not negative and --limit is at least 1")
			}
			if since > 0 {
				filters = append(filters, &orkstackv1.FieldFilter{Field: "received_at", Op: orkstackv1.FilterOperator_FILTER_OPERATOR_AT_OR_AFTER,
					Values: []string{time.Now().Add(-since).UTC().Format(time.RFC3339)}})
			}
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()
			var got []*orkstackv1.Receipt
			token := ""
			for len(got) < limit {
				resp, err := g.eventSourceClient().ListReceipts(ctx, connect.NewRequest(&orkstackv1.ListReceiptsRequest{Namespace: g.namespace, Name: args[0],
					Filters: filters, PageSize: int32(min(limit-len(got), 100)), PageToken: token}))
				if err != nil {
					return rpcError("list receipts", err)
				}
				got = append(got, resp.Msg.GetReceipts()...)
				if token = resp.Msg.GetNextPageToken(); token == "" {
					break
				}
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), &orkstackv1.ListReceiptsResponse{Receipts: got})
			}
			if len(got) == 0 {
				fmt.Fprintln(cmd.OutOrStdout(), "No receipts.")
				return nil
			}
			return renderReceipts(cmd.OutOrStdout(), got)
		},
	}
	filterTexts = addFilterFlag(cmd, &orkstackv1.ListReceiptsRequest{})
	cmd.Flags().DurationVarP(&since, "since", "s", 0, "only receipts of messages received in this long before now")
	cmd.Flags().IntVar(&limit, "limit", 50, "the most receipts to print")
	return cmd
}

func renderReceipts(out io.Writer, receipts []*orkstackv1.Receipt) error {
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "RECEIVED\tOUTCOME\tMESSAGE\tRUN / REASON")
	for _, r := range receipts {
		outcome := receiptWords[r.GetOutcome()]
		if outcome == "" {
			outcome = strings.ToLower(r.GetOutcome().String())
		}
		if r.GetOutcome() == orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DEAD_LETTERED {
			outcome += " (expected)"
		}
		if r.GetSuperseded() {
			outcome += ", superseded"
		}
		last := r.GetRunId()
		switch r.GetOutcome() {
		case orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_ACCEPTED, orkstackv1.ReceiptOutcome_RECEIPT_OUTCOME_DUPLICATE:
		default:
			last = r.GetReason()
			if c := r.GetCause(); c != "" {
				last += " (" + c + ")"
			}
		}
		received := dash
		if r.GetReceivedAt() != nil {
			received = r.GetReceivedAt().AsTime().UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", received, outcome, terminalSafe(r.GetMessageId()), terminalSafe(last))
	}
	return tw.Flush()
}

func newEventSourceLogsCommand(g *globalFlags) *cobra.Command {
	var instance, start int32
	var stderr, follow bool
	cmd := &cobra.Command{
		Use:   "logs <name>",
		Short: "Print one instance's stdout or stderr, of one start",
		Long: "logs prints what one instance of a source wrote, of its latest start unless\n" +
			"--start names another, from the stored log, with the Orker's own lines. -f\n" +
			"follows it until the instance starts again. Where the rolling window dropped\n" +
			"lines, stderr says how many bytes.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if instance < 0 || start < 0 {
				return fmt.Errorf("--instance and --start are not negative")
			}
			ctx, cancel := g.streamContext(cmd)
			defer cancel()
			stream, err := g.eventSourceClient().StreamEventSourceLogs(ctx, connect.NewRequest(&orkstackv1.StreamEventSourceLogsRequest{
				Namespace: g.namespace, Name: args[0], Instance: instance, Start: start, Stderr: stderr, Follow: follow}))
			if err != nil {
				return rpcError("read event source logs", err)
			}
			defer stream.Close()
			for stream.Receive() {
				msg := stream.Msg()
				if data := strings.TrimSuffix(string(msg.GetData()), "\n"); len(msg.GetData()) > 0 {
					for line := range strings.SplitSeq(data, "\n") {
						fmt.Fprintln(cmd.OutOrStdout(), terminalSafe(line))
					}
				}
				if n := msg.GetDroppedBytes(); n > 0 {
					fmt.Fprintf(cmd.ErrOrStderr(), "(%d bytes of this stream were dropped by the rolling window)\n", n)
				}
			}
			if err := stream.Err(); err != nil && ctx.Err() == nil {
				return rpcError("read event source logs", err)
			}
			return nil
		},
	}
	cmd.Flags().Int32Var(&instance, "instance", 0, "the instance's index")
	cmd.Flags().Int32Var(&start, "start", 0, "which start of the instance, from 1; 0 is the latest")
	cmd.Flags().BoolVar(&stderr, "stderr", false, "print stderr instead of stdout")
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "follow the log until the instance starts again")
	return cmd
}

// renderSourceStatus is what a source's workflow and instances say, under
// the document: the release and revisions, the warnings, the broker's
// figures as the image last reported them, each instance, and a hand-over's
// checks. Every text that came from an image or a broker is made safe.
func renderSourceStatus(out io.Writer, st *orkstackv1.EventSourceStatus) error {
	when := func(ts interface{ AsTime() time.Time }) string { return ts.AsTime().UTC().Format(time.RFC3339) }
	if r := st.GetRelease(); r != "" {
		fmt.Fprintf(out, "Release %s\n", terminalSafe(r))
	}
	if n := st.GetAppliedRevision(); n > 0 {
		fmt.Fprintf(out, "Service revision %d runs, %d instance(s) ready.\n", n, st.GetInstancesReady())
	}
	if f := st.GetFailedRevision(); f != nil {
		at := ""
		if f.GetAt() != nil {
			at = " at " + when(f.GetAt())
		}
		fmt.Fprintf(out, "Service revision %d could not be applied: %s%s; the one before it still runs.\n", f.GetRevision(), terminalSafe(f.GetReason()), at)
	}
	if w := st.GetWaitingRevision(); w != nil {
		line := fmt.Sprintf("Service revision %d waits: %s", w.GetRevision(), terminalSafe(w.GetReason()))
		if w.GetSince() != nil {
			line += " since " + when(w.GetSince())
		}
		if f := w.GetLastFailure(); f != "" {
			line += "; its new instance last failed " + terminalSafe(f)
		}
		if w.GetNextStartAt() != nil {
			line += "; next start " + when(w.GetNextStartAt())
		}
		fmt.Fprintln(out, line+". It is applied by itself; --in-place applies a wait for room now.")
	}
	for _, w := range st.GetWarnings() {
		fmt.Fprintf(out, "Warning: %s\n", terminalSafe(w))
	}
	if st.GetCheckedAt() != nil {
		figure := func(name string, n int64) string {
			if n < 0 {
				return name + " not reported"
			}
			return fmt.Sprintf("%s %d", name, n)
		}
		fmt.Fprintf(out, "Broker, as reported by the image at %s: %s, %s, %s, %s.\n", when(st.GetCheckedAt()),
			figure("pending", st.GetPending()), figure("unacknowledged", st.GetUnacknowledged()),
			figure("redelivered", st.GetRedelivered()), figure("dead letters", st.GetDeadLetterDepth()))
	}
	if len(st.GetInstances()) > 0 {
		tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "INDEX\tSTATE\tREASON\tORKER\tSTARTS\tSINCE\tLAST FAILURE\tNEXT START\tREVISION\tHELD")
		for _, i := range st.GetInstances() {
			since, next, held := dash, dash, dash
			if i.GetStartedAt() != nil {
				since = when(i.GetStartedAt())
			}
			if i.GetNextStartAt() != nil {
				next = when(i.GetNextStartAt())
			}
			if h := i.GetHeld(); h != "" {
				held = terminalSafe(h)
				if i.GetHeldSince() != nil {
					held += " since " + when(i.GetHeldSince())
				}
			}
			fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%d\t%s\t%s\t%s\t%d\t%s\n", i.GetIndex(), strings.TrimPrefix(i.GetState().String(), "INSTANCE_STATE_"),
				terminalSafe(orDash(i.GetReason())), terminalSafe(orDash(i.GetOrkerId())), i.GetAttempt(), since,
				terminalSafe(orDash(i.GetLastFailure())), next, i.GetRevision(), held)
		}
		if err := tw.Flush(); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}
	renderHandover(out, st.GetHandover())
	return nil
}

// handoverBlocks are a hand-over's causes, as a person reads them.
var handoverBlocks = map[orkstackv1.HandoverBlock]string{
	orkstackv1.HandoverBlock_HANDOVER_BLOCK_RAMP:         "a ramp stands",
	orkstackv1.HandoverBlock_HANDOVER_BLOCK_CANNOT_CARRY: "the current release cannot carry it",
	orkstackv1.HandoverBlock_HANDOVER_BLOCK_TASK_FAILING: "it keeps failing on its release",
	orkstackv1.HandoverBlock_HANDOVER_BLOCK_NO_ENGINE:    "no engine of its release is left",
}

// renderHandover prints what a source on a release no longer routed to, or
// one that is blocked, waits for, and the checks the operator's guide asks
// for. It names no command of the cluster's.
func renderHandover(out io.Writer, h *orkstackv1.EventSourceHandover) {
	if h == nil {
		return
	}
	switch h.GetState() {
	case orkstackv1.HandoverState_HANDOVER_STATE_WAITING:
		fmt.Fprintln(out, "Hand-over: waiting for its turn and room on the current release.")
	case orkstackv1.HandoverState_HANDOVER_STATE_HELD:
		fmt.Fprintf(out, "Hand-over: held: %s.\n", handoverBlocks[h.GetBlock()])
	case orkstackv1.HandoverState_HANDOVER_STATE_BLOCKED:
		fmt.Fprintf(out, "Hand-over: blocked: %s.\n", handoverBlocks[h.GetBlock()])
		routed := "no longer routed to"
		if h.GetOnRoutedRelease() {
			routed = "the deployment routes to it: roll it back or deploy one that fixes it, and do not end it by hand"
		}
		fmt.Fprintf(out, "  Its release: %s.\n", routed)
		switch {
		case !h.GetCarryJudged():
			fmt.Fprintln(out, "  Whether the current release can carry it: not judged by this engine.")
		case h.GetCannotCarry():
			fmt.Fprintln(out, "  The current release cannot carry it: do not end it by hand.")
		default:
			fmt.Fprintln(out, "  The current release can carry it.")
		}
		fmt.Fprintln(out, `  See the operator's guide, docs/DEPLOY.md, "A blocked event source".`)
	}
	if d := h.GetDetail(); d != "" {
		fmt.Fprintf(out, "  %s\n", terminalSafe(d))
	}
	free := "not known"
	if n := h.GetPoolSlotsFree(); n >= 0 {
		free = fmt.Sprint(n)
	}
	fmt.Fprintf(out, "  Slots needed %d, free on its pool %s.\n", h.GetSlotsNeeded(), free)
	if r := h.GetAdmissionRefusal(); r != "" {
		fmt.Fprintf(out, "  Its last roll was refused admission: %s.\n", terminalSafe(r))
	}
}

// sourceWaitEvery is how often create and update read whether their
// revision is applied, and sourceWaitBound how long they wait.
var (
	sourceWaitEvery = 2 * time.Second
	sourceWaitBound = 90 * time.Second
)

// waitApplied waits for src's service revision to be applied and says what
// happened: running; the new container's check; a revision that could not
// be applied, with what still runs; a wait that applies by itself. The wait
// is a convenience: a revision that does not work replaces nothing whether
// or not anybody waits.
func waitApplied(cmd *cobra.Command, g *globalFlags, src *orkstackv1.EventSource) error {
	out, rev := cmd.OutOrStdout(), src.GetServiceRevision()
	ctx := cmd.Context()
	deadline := time.Now().Add(sourceWaitBound)
	var st *orkstackv1.EventSourceStatus
	for {
		rctx, cancel := g.unaryContext(cmd)
		got, err := g.eventSourceClient().GetEventSource(rctx, connect.NewRequest(&orkstackv1.GetEventSourceRequest{Namespace: src.GetNamespace(), Name: src.GetName()}))
		cancel()
		if code := connect.CodeOf(err); err != nil && code != connect.CodeUnavailable && code != connect.CodeDeadlineExceeded {
			fmt.Fprintf(out, "revision %d: its status could not be read (%s); orkctl event-source get %s shows it.\n", rev,
				terminalSafe(rpcError("read event source", err).Error()), src.GetName())
			return nil
		}
		if err == nil {
			st = got.Msg.GetStatus()
			switch f, w := st.GetFailedRevision(), st.GetWaitingRevision(); {
			case f.GetRevision() == rev:
				return fmt.Errorf("revision %d could not be applied (%s); revision %d is still running", rev, terminalSafe(f.GetReason()), st.GetAppliedRevision())
			case w.GetRevision() == rev:
				switch w.GetReason() {
				case "SOURCE_RESTARTING":
					fmt.Fprintf(out, "revision %d waits: its new instance failed (%s) and is started again; the old one runs meanwhile.\n", rev, terminalSafe(w.GetLastFailure()))
				default:
					fmt.Fprintf(out, "revision %d waits: %s; it is applied by itself when a slot is free, and --in-place applies it now.\n", rev, terminalSafe(w.GetReason()))
				}
				return nil
			case st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_INVALID:
				return fmt.Errorf("INVALID: %s: %s", terminalSafe(st.GetReason()), terminalSafe(st.GetMessage()))
			case st.GetAppliedRevision() >= rev && st.GetInstancesReady() > 0:
				fmt.Fprintf(out, "revision %d runs: %s ready.\n", rev, orkerPlural(int(st.GetInstancesReady()), "instance", "instances"))
				return nil
			case st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_PAUSED, st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DISABLED,
				st.GetState() == orkstackv1.EventSourceState_EVENT_SOURCE_STATE_DELETING:
				fmt.Fprintf(out, "%s: %s\n", strings.TrimPrefix(st.GetState().String(), "EVENT_SOURCE_STATE_"), terminalSafe(st.GetMessage()))
				return nil
			}
		}
		if time.Now().After(deadline) {
			fmt.Fprintf(out, "revision %d is not applied yet after %s: %s %s %s; orkctl event-source get %s shows its status.\n", rev, sourceWaitBound,
				strings.TrimPrefix(st.GetState().String(), "EVENT_SOURCE_STATE_"), terminalSafe(st.GetReason()), terminalSafe(st.GetMessage()), src.GetName())
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(sourceWaitEvery):
		}
	}
}
