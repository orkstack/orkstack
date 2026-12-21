package main

import (
	"errors"
	"fmt"
	"io"
	"strings"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// rowsOrLoss is the one check of a run's read_losses before any output
// derived from its task rows: the joined sentences when the read could not
// show them, or "" when it could.
func rowsOrLoss(run *orkstackv1.Run) string {
	if run == nil || len(run.GetReadLosses()) == 0 {
		return ""
	}
	return strings.Join(run.GetReadLosses(), "; ")
}

// rowsOrLossError is rowsOrLoss as a command error, which Execute prints to
// stderr and exits non-zero for.
func rowsOrLossError(run *orkstackv1.Run) error {
	if loss := rowsOrLoss(run); loss != "" {
		return errors.New(loss)
	}
	return nil
}

// printReadLosses writes a read-loss sentence to w, one line.
func printReadLosses(w io.Writer, losses []string) {
	if len(losses) == 0 {
		return
	}
	fmt.Fprintf(w, "Read losses: %s\n", terminalSafe(strings.Join(losses, "; ")))
}
