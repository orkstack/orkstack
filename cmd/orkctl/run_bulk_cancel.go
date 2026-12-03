package main

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/enumname"
)

// exitBulkCancelRefused is `run cancel --filter`'s exit code for a request the
// server refused, as --force's.
const exitBulkCancelRefused = exitForceCancelRefused

const bulkCancelHelp = "\n\n--filter cancels the open runs of the namespace that match, in two steps.\n" +
	"Without --yes it previews them: newest first, up to --max, child runs listed\n" +
	"but never acted on (cancelling their root reaches them), and a digest of\n" +
	"what it listed; nothing is cancelled. --yes previews and then confirms that\n" +
	"exact preview: only the runs it listed are asked to cancel, each checked\n" +
	"again first. A run asked stays open until it ends; preview again once the\n" +
	"cancelled runs have closed. --filter needs a namespace, --reason, and the\n" +
	"run.cancel.bulk and run.read permissions in the namespace.\n\n" +
	"Exit codes with --filter:\n" +
	"  0  previewed, or every listed run was acted on\n" +
	"  1  some run was skipped, failed or not reached\n" +
	"  5  the request was refused\n"

// bulkCancelFlags are `run cancel`'s flags that need --filter.
type bulkCancelFlags struct {
	max   int32
	yes   bool
	texts *[]string
}

func (f *bulkCancelFlags) register(cmd *cobra.Command) {
	cmd.Flags().Int32Var(&f.max, "max", 0, "with --filter: the most runs to list (0 = the deployment's default)")
	cmd.Flags().BoolVar(&f.yes, "yes", false, "with --filter: confirm the preview and cancel the runs it lists")
}

func (f *bulkCancelFlags) given() bool { return len(*f.texts) > 0 }

// check refuses flags that say nothing together, before any request.
func (f *bulkCancelFlags) check(cmd *cobra.Command, g *globalFlags, args []string, reason string, force bool) error {
	if !f.given() {
		for _, name := range []string{"max", "yes"} {
			if cmd.Flags().Changed(name) {
				return fmt.Errorf("cancel run: --%s needs --filter", name)
			}
		}
		if len(args) != 1 {
			return errors.New("cancel run: give a run id, or --filter to cancel the runs that match")
		}
		return nil
	}
	switch {
	case len(args) > 0:
		return errors.New("cancel run: give a run id or --filter, not both")
	case force:
		return errors.New("cancel run: --force ends one run; it does not take --filter")
	case reason == "":
		return errors.New("cancel run: --filter needs --reason")
	case g.namespace == "":
		return errors.New("cancel run: --filter needs a namespace: pass --namespace, set " + namespaceEnvVar + ", or `orkctl namespace use`")
	}
	return nil
}

// runBulkCancel is `run cancel --filter`.
func runBulkCancel(cmd *cobra.Command, g *globalFlags, reason string, f *bulkCancelFlags) error {
	filters, err := parseFilterFlags(*f.texts)
	if err != nil {
		return err
	}
	previewCtx, cancelPreview := g.unaryContext(cmd)
	preview, err := g.runClient().CancelRuns(previewCtx, connect.NewRequest(&orkstackv1.CancelRunsRequest{
		Namespace: g.namespace, Filters: filters, Reason: reason, MaxRuns: f.max,
	}))
	cancelPreview()
	if err != nil {
		return bulkCancelRPCError(err)
	}
	ids := bulkIDs(preview.Msg.GetResults(), orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_WOULD_CANCEL)
	if !f.yes || len(ids) == 0 {
		if g.json {
			return writeJSON(cmd.OutOrStdout(), preview.Msg)
		}
		return renderBulkPreview(cmd.OutOrStdout(), g, reason, f, preview.Msg)
	}
	// The confirm has a timeout of its own: a slow preview never leaves it
	// none.
	confirmCtx, cancelConfirm := g.unaryContext(cmd)
	defer cancelConfirm()
	confirm, err := g.runClient().CancelRuns(confirmCtx, connect.NewRequest(&orkstackv1.CancelRunsRequest{
		Namespace: g.namespace, Filters: filters, Reason: reason, Confirm: true, RunIds: ids, PreviewDigest: preview.Msg.GetPreviewDigest(),
	}))
	if err != nil {
		return bulkCancelRPCError(err)
	}
	if g.json {
		if err := writeJSON(cmd.OutOrStdout(), confirm.Msg); err != nil {
			return err
		}
	} else if err := renderBulkConfirm(cmd.OutOrStdout(), confirm.Msg); err != nil {
		return err
	}
	acted := 0
	for _, r := range confirm.Msg.GetResults() {
		switch r.GetOutcome() {
		case orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED, orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_ALREADY_ENDED:
			acted++
		}
	}
	if rest := len(confirm.Msg.GetResults()) - acted; rest > 0 {
		return &exitCodeError{code: exitError, err: fmt.Errorf("%d of %d runs were skipped, failed or not reached", rest, len(confirm.Msg.GetResults()))}
	}
	return nil
}

// bulkCancelRPCError is a refusal, which a script tells from a failure.
func bulkCancelRPCError(err error) error {
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument, connect.CodePermissionDenied, connect.CodeUnauthenticated, connect.CodeFailedPrecondition, connect.CodeNotFound:
		return &exitCodeError{code: exitBulkCancelRefused, err: rpcError("cancel runs", err)}
	}
	return rpcError("cancel runs", err)
}

func bulkIDs(results []*orkstackv1.CancelRunsResult, outcome orkstackv1.CancelRunsOutcome) []string {
	var ids []string
	for _, r := range results {
		if r.GetOutcome() == outcome {
			ids = append(ids, r.GetRunId())
		}
	}
	return ids
}

func bulkOutcome(o orkstackv1.CancelRunsOutcome) string { return strings.ToLower(enumname.Of(o)) }

func renderBulkRows(w io.Writer, results []*orkstackv1.CancelRunsResult) error {
	table := newTable(w)
	fmt.Fprintln(table, "RUN\tORKFLOW\tSTATUS\tOUTCOME\tNOTE")
	for _, r := range results {
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\n", r.GetRunId(), orDash(r.GetOrkflow()), statusLabel(r.GetStatus()), bulkOutcome(r.GetOutcome()), orDash(r.GetMessage()))
	}
	return table.Flush()
}

func renderBulkPreview(w io.Writer, g *globalFlags, reason string, f *bulkCancelFlags, out *orkstackv1.CancelRunsResponse) error {
	if len(out.GetResults()) == 0 {
		fmt.Fprintf(w, "No open run matches in namespace %s (read %d).\n", g.namespace, out.GetScanned())
		return nil
	}
	if out.GetMatched() == 0 && f.yes {
		fmt.Fprintln(w, "Nothing to cancel: only child runs match, and cancelling their roots reaches them.")
	}
	if err := renderBulkRows(w, out.GetResults()); err != nil {
		return err
	}
	fmt.Fprintf(w, "\n%d runs would be cancelled; nothing was done (read %d open runs).\n", out.GetMatched(), out.GetScanned())
	if out.GetTruncated() {
		fmt.Fprintln(w, "The listing was cut short: more open runs may match. Cancel these, wait for them to close, then preview again.")
	}
	fmt.Fprintf(w, "Preview digest: %s\n", out.GetPreviewDigest())
	if out.GetMatched() > 0 && !f.yes {
		args := []string{"run", "cancel"}
		for _, text := range *f.texts {
			args = append(args, "-F", text)
		}
		args = append(args, "--reason", reason)
		if f.max != 0 {
			args = append(args, "--max", fmt.Sprint(f.max))
		}
		fmt.Fprintf(w, "To cancel them: %s\n", orkctlCommand(g.namespace, append(args, "--yes")...))
	}
	return nil
}

func renderBulkConfirm(w io.Writer, out *orkstackv1.CancelRunsResponse) error {
	if err := renderBulkRows(w, out.GetResults()); err != nil {
		return err
	}
	asked := len(bulkIDs(out.GetResults(), orkstackv1.CancelRunsOutcome_CANCEL_RUNS_OUTCOME_CANCEL_REQUESTED))
	fmt.Fprintf(w, "\n%d of %d runs were asked to cancel (request %s). They stay open until they end.\n", asked, len(out.GetResults()), out.GetRequestId())
	return nil
}
