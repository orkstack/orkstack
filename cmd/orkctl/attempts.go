package main

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/enumname"
)

// newRunAttemptsCommand builds `orkctl run attempts`.
//
// Temporal owns retries, so a run snapshot only ever carries a task's FINAL
// outcome: the try that failed and was retried away leaves no trace in
// `run get`. This command reads the per-attempt records the Orker filed and
// prints the timeline they make, including the attempts nothing filed a record
// for (§2.7).
func newRunAttemptsCommand(g *globalFlags) *cobra.Command {
	var task string
	var item itemFlag
	cmd := &cobra.Command{
		Use:   "attempts <run-id>",
		Short: "List every attempt of a run's tasks, including retried-away ones",
		Long: "attempts prints one row per try of each task of a run, oldest first.\n\n" +
			"A retry is invisible in `run get`: Temporal keeps only the final outcome\n" +
			"of a task, so the try that failed and was retried away is not in the run\n" +
			"snapshot. This reads the record the Orker filed for each attempt instead,\n" +
			"which is where the failed try's error, phase, exit code and Orker live.\n\n" +
			"An attempt whose Orker died before it could file one is still listed, as\n" +
			"UNREPORTED with dashes: the timeline never has a silent hole, and an\n" +
			"unreported attempt is an absent record rather than a failure.\n\n" +
			"PROFILES, for a run whose tasks name device profiles, is each profile an\n" +
			"attempt ran with and the contract it ran under: sensor (contract 2,\n" +
			"accepting 1), or sensor (contract 2, needed by the image) when the task's image\n" +
			"chose it.\n\n" +
			"CREDENTIALS, for a run whose tasks hold credentials, is each credential an\n" +
			"attempt held, how many times it was issued and how its last refresh ended:\n" +
			"lease (issued 2, refreshed), or lease (issued 1, refresh retried). Never a value.\n\n" +
			"With --task the full error of every failed attempt is printed under the\n" +
			"table, each with the command that prints that attempt's output.\n\n" +
			"Records are read from the artifact store, never from the engine's memory,\n" +
			"so any replica answers — including one that never started the run.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			selected, err := item.resolve(cmd, task)
			if err != nil {
				return err
			}
			ctx, cancel := g.unaryContext(cmd)
			defer cancel()

			response, err := g.runClient().ListTaskAttempts(ctx, connect.NewRequest(
				&orkstackv1.ListTaskAttemptsRequest{
					RunId:     args[0],
					Namespace: g.namespace,
					TaskId:    task,
					Item:      selected,
				}))
			if err != nil {
				return attemptsError(err)
			}
			if g.json {
				return writeJSON(cmd.OutOrStdout(), response.Msg)
			}
			printReadLosses(cmd.OutOrStdout(), response.Msg.GetReadLosses())
			attempts := response.Msg.GetAttempts()
			if err := renderAttemptList(cmd.OutOrStdout(), attempts); err != nil {
				return err
			}
			if task == "" {
				return nil
			}
			return renderAttemptFailures(cmd.OutOrStdout(), g.namespace, args[0], attempts)
		},
	}
	cmd.Flags().StringVarP(&task, "task", "t", "",
		"only this task's attempts, with the full error of every failed one")
	item.register(cmd, "only this item of the fan-out --task names (0-based)")
	return cmd
}

// terminalSafeAttempts is attempts with every string a terminal could act on
// escaped (terminalSafe): a record is what anything holding an Orker's
// storage credential wrote. An error's message and details keep their lines,
// each line escaped, so a multi-line message still reads as one.
func terminalSafeAttempts(attempts []*orkstackv1.TaskAttempt) []*orkstackv1.TaskAttempt {
	out := make([]*orkstackv1.TaskAttempt, len(attempts))
	for i, a := range attempts {
		safe := proto.CloneOf(a)
		message, details := a.GetError().GetMessage(), a.GetError().GetDetails()
		terminalSafeStrings(safe.ProtoReflect())
		if safe.Error != nil {
			safe.Error.Message, safe.Error.Details = terminalSafeLines(message), terminalSafeLines(details)
		}
		out[i] = safe
	}
	return out
}

// terminalSafeLines is terminalSafe line by line, keeping the line breaks.
func terminalSafeLines(text string) string {
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lines[i] = terminalSafe(line)
	}
	return strings.Join(lines, "\n")
}

// attemptsError renders a failed ListTaskAttempts as a CLI error.
//
// FailedPrecondition is the one code that is not about this request: it says
// the engine was built without an attempt store, so no run has a retry history
// to show and no argument the caller could have typed would change that.
// Reported through rpcError it would read as "list task attempts:
// failed_precondition: …", which sends an operator looking for the run id they
// got wrong. Everything else — an unknown run or task (NotFound), an
// unreachable store (Unavailable) — is about this request and keeps the shared
// rendering.
func attemptsError(err error) error {
	var connectErr *connect.Error
	if errors.As(err, &connectErr) && connectErr.Code() == connect.CodeFailedPrecondition {
		return fmt.Errorf(
			"attempt history is not available: this engine has no task attempt store " +
				"configured, so no per-attempt records are kept")
	}
	return rpcError("list task attempts", err)
}

// unreportedCaption and reclaimedCaption are the sentences
// docs/UI_CLI_PARITY.md requires of both clients for an UNREPORTED row
// (ui/src/lib/attempts.ts holds the same two).
const (
	unreportedCaption = "no record from the orker — it crashed or lost its heartbeat"
	reclaimedCaption  = "record reclaimed with the run under its namespace's run retention"
)

// renderAttemptList prints the attempt timeline as a table.
//
// The order is the server's contract (tasks in run order, then attempt
// ascending, gapless from 1) and is rendered as given: re-sorting here would
// break the one property that makes the table readable as a history.
func renderAttemptList(out io.Writer, attempts []*orkstackv1.TaskAttempt) error {
	// Every caller (run attempts, run get --attempts) prints escaped records.
	attempts = terminalSafeAttempts(attempts)
	if len(attempts) == 0 {
		// Not an error: a task that was never dispatched has no attempts, and
		// so does a run whose records the cleanup worker has reclaimed.
		_, err := fmt.Fprintln(out, "No attempts.")
		return err
	}
	table := newTable(out)
	// The ITEM column appears whenever any record is an item's (fan-out); a
	// run with no fan-out keeps the table it always had.
	withItems := false
	// The CACHE column appears whenever any record carries a memo decision
	// (a cached task); with none the table is unchanged.
	withCache := false
	// The PROFILES column appears whenever any record ran with a device
	// profile; with none the table is unchanged.
	withProfiles := false
	// The CREDENTIALS column appears whenever any record held a credential;
	// with none the table is unchanged.
	withCredentials := false
	for _, attempt := range attempts {
		withItems = withItems || attempt.Item != nil
		withCache = withCache || attempt.GetCache() != nil
		withProfiles = withProfiles || len(attempt.GetProfiles()) > 0
		withCredentials = withCredentials || len(attempt.GetCredentials()) > 0
	}
	extraHeader := ""
	if withCache {
		extraHeader = "\tCACHE"
	}
	if withProfiles {
		extraHeader += "\tPROFILES"
	}
	if withCredentials {
		extraHeader += "\tCREDENTIALS"
	}
	if withItems {
		fmt.Fprintln(table, "TASK\tITEM\tATTEMPT\tOUTCOME\tPHASE\tEXIT\tSTARTED\tDURATION\tORKER"+extraHeader+"\tERROR")
	} else {
		fmt.Fprintln(table, "TASK\tATTEMPT\tOUTCOME\tPHASE\tEXIT\tSTARTED\tDURATION\tORKER"+extraHeader+"\tERROR")
	}
	unreported, reclaimed := false, false
	for _, attempt := range attempts {
		if attempt.GetOutcome() == orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_UNREPORTED {
			// RECLAIMED: the record existed and went with the run's retention,
			// which says nothing about its Orker.
			if attempt.GetTiming().GetPhasesReason() == orkstackv1.TimingReason_TIMING_REASON_RECLAIMED {
				reclaimed = true
			} else {
				unreported = true
			}
		}
		task := attempt.GetTaskId()
		if withItems {
			task += "\t" + itemCell(attempt.Item)
		}
		// The Orker id is the Orker's own word: shown, never obeyed.
		orker := terminalSafe(orDash(attempt.GetOrkerId()))
		if withCache {
			orker += "\t" + attemptCacheCell(attempt.GetCache())
		}
		if withProfiles {
			orker += "\t" + attemptProfilesCell(attempt.GetProfiles())
		}
		if withCredentials {
			orker += "\t" + attemptCredentialsCell(attempt.GetCredentials())
		}
		fmt.Fprintf(table, "%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			task,
			attempt.GetAttempt(),
			attemptOutcomeLabel(attempt.GetOutcome()),
			orDash(attempt.GetPhase()),
			attemptExitCell(attempt),
			formatTime(attempt.GetStartedAt()),
			attemptDuration(attempt),
			orker,
			attemptErrorLine(attempt.GetError()))
	}
	if err := table.Flush(); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	// The legend is printed once, under the table, rather than in the ERROR
	// cell of each unreported row: an UNREPORTED attempt is a MISSING record,
	// and text in the error column would read as the failure the attempt is
	// not known to have had.
	var legend []string
	if unreported {
		legend = append(legend, "UNREPORTED: "+unreportedCaption+".")
	}
	if reclaimed {
		legend = append(legend, "UNREPORTED: "+reclaimedCaption+".")
	}
	if len(legend) > 0 {
		if _, err := fmt.Fprintln(out, "\n"+strings.Join(legend, "\n")); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}
	return nil
}

// renderAttemptFailures prints the full error of every failed attempt, with the
// command that prints that attempt's output.
//
// The table's ERROR column is one line, and a failure's message and scan notes
// are routinely longer than that. This is the half a truncated cell cannot
// carry — and the reason the block only appears under --task: over a whole run
// it would bury the table it belongs to.
func renderAttemptFailures(
	out io.Writer,
	namespace, runID string,
	attempts []*orkstackv1.TaskAttempt,
) error {
	attempts = terminalSafeAttempts(attempts)
	for _, attempt := range attempts {
		if attempt.GetOutcome() != orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_FAILED {
			continue
		}
		attemptErr := attempt.GetError()
		heading := fmt.Sprintf("Attempt %d", attempt.GetAttempt())
		if attempt.Item != nil {
			heading = fmt.Sprintf("%s attempt %d", itemLabel(attempt.GetTaskId(), attempt.Item), attempt.GetAttempt())
		}
		fmt.Fprintf(out, "\n%s (%s)\n", heading, attemptOutcomeLabel(attempt.GetOutcome()))
		fmt.Fprintf(out, "%sCategory:  %s\n", attemptDetailIndent,
			failureCategoryLabel(attemptErr.GetCategory()))
		fmt.Fprintf(out, "%sCode:      %s\n", attemptDetailIndent, orDash(attemptErr.GetCode()))
		fmt.Fprintf(out, "%sRetryable: %t\n", attemptDetailIndent, attemptErr.GetRetryable())
		fmt.Fprintf(out, "%sMessage:   %s\n", attemptDetailIndent,
			indentJSONBlock(orDash(attemptErr.GetMessage()), attemptDetailContinuation))
		if details := attemptErr.GetDetails(); details != "" {
			fmt.Fprintf(out, "%sDetails:   %s\n", attemptDetailIndent,
				indentJSONBlock(details, attemptDetailContinuation))
		}
		logArgs := []string{"run", "logs", runID, "--task", attempt.GetTaskId()}
		if attempt.Item != nil {
			logArgs = append(logArgs, "--item", strconv.Itoa(int(attempt.GetItem())))
		}
		logArgs = append(logArgs, "--attempt", strconv.Itoa(int(attempt.GetAttempt())))
		fmt.Fprintf(out, "%sLogs:      %s\n", attemptDetailIndent, orkctlCommand(namespace, logArgs...))
	}
	return nil
}

const (
	// attemptDetailIndent sets a detail block's fields off from its heading.
	attemptDetailIndent = "  "
	// attemptDetailContinuation is where a wrapped field's second line starts:
	// the indent plus the width of the widest label ("Retryable: "), so a
	// multi-line message or details block stays under its own value.
	attemptDetailContinuation = attemptDetailIndent + "           "
)

// orkctlCommand renders a copy-pasteable orkctl invocation for this namespace.
//
// The namespace is only spelled when one was resolved: an empty namespace means
// "the deployment's own default", and an empty -n is not a command anybody can
// paste.
func orkctlCommand(namespace string, args ...string) string {
	parts := make([]string, 0, len(args)+3)
	parts = append(parts, "orkctl")
	if namespace != "" {
		parts = append(parts, "-n", namespace)
	}
	parts = append(parts, args...)
	return strings.Join(parts, " ")
}

// attemptOutcomeLabel renders an AttemptOutcome without its enum prefix.
func attemptOutcomeLabel(outcome orkstackv1.AttemptOutcome) string {
	return enumname.Of(outcome)
}

// failureCategoryLabel renders a FailureCategory without its enum prefix.
func failureCategoryLabel(category orkstackv1.FailureCategory) string {
	if category == orkstackv1.FailureCategory_FAILURE_CATEGORY_UNSPECIFIED {
		return dash
	}
	return enumname.Of(category)
}

// attemptErrorLine renders an attempt's error for one table cell, category
// first.
//
// The category is what decides whether the attempt could be retried at all, so
// it is the first thing to read: CONTRACT_VIOLATION/VALUES_MISSING is a bug in
// the task and INFRASTRUCTURE_ERROR/COMMIT_READ_FAILED is a bug in the
// deployment, and the code alone does not separate them.
func attemptErrorLine(attemptErr *orkstackv1.Error) string {
	line := errorLine(attemptErr)
	category := attemptErr.GetCategory()
	if line == dash || category == orkstackv1.FailureCategory_FAILURE_CATEGORY_UNSPECIFIED {
		return line
	}
	return failureCategoryLabel(category) + "/" + line
}

// attemptDuration is how long the attempt took, or a dash when it cannot be
// known. Both ends are needed: an attempt whose Orker vanished has a start and
// no end, and reporting "now minus started" would invent a duration that grows
// every time the command is run.
func attemptDuration(attempt *orkstackv1.TaskAttempt) string {
	started, finished := attempt.GetStartedAt(), attempt.GetFinishedAt()
	if started == nil || finished == nil || !started.IsValid() || !finished.IsValid() {
		return dash
	}
	elapsed := finished.AsTime().Sub(started.AsTime())
	if elapsed < 0 {
		// Two clocks, one record: a negative span is a skewed pair, not a
		// duration, and printing "-1.2s" would look like data.
		return dash
	}
	return elapsed.Round(time.Millisecond).String()
}

// attemptExitCell renders the container's exit status.
//
// Zero is only an exit CODE when the attempt succeeded. Every other outcome
// zeroes the field for an attempt whose container never ran or never reported
// — a pull that failed, an Orker that died mid-run — and printing that 0 would
// say the process exited cleanly, which is the opposite of what happened.
func attemptExitCell(attempt *orkstackv1.TaskAttempt) string {
	if code := attempt.GetExitCode(); code != 0 {
		return strconv.Itoa(int(code))
	}
	if attempt.GetOutcome() == orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCEEDED {
		return "0"
	}
	return dash
}

// attemptCredentialsCell names each credential an attempt held, how many
// times it was issued and how its last refresh ended, as the run page's
// attempt row says it: "lease (issued 2, refreshed)". Never a value.
func attemptCredentialsCell(creds []*orkstackv1.AttemptCredential) string {
	if len(creds) == 0 {
		return dash
	}
	parts := make([]string, 0, len(creds))
	for _, c := range creds {
		notes := []string{fmt.Sprintf("issued %d", c.GetIssued())}
		// The Orker's word, never printed as it came: only the four the
		// record holds.
		switch last := c.GetLastRefresh(); last {
		case "":
		case "refreshed":
			notes = append(notes, "refreshed")
		case "retried", "failed", "stopped":
			notes = append(notes, "refresh "+last)
		default:
			notes = append(notes, "refresh unknown")
		}
		parts = append(parts, terminalSafe(c.GetName())+" ("+strings.Join(notes, ", ")+")")
	}
	return strings.Join(parts, "; ")
}
