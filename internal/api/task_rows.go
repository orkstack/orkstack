package api

import (
	"fmt"
	"strings"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// RunTasksUnreadableCode is the reason code every task-row door answers with
// when a live run's saved state could not be read back and no stale rows
// stand in for it. It has the one Connect code, Unavailable, at every door
// (docs/REASONS.md).
const RunTasksUnreadableCode = "RUN_TASKS_UNREADABLE"

// taskRowsOf is the one reader of a live run's task rows. A run whose read
// says what it could not show is usable only when an earlier saved state
// supplied rows: those rows are stale and serve the display doors and plain
// runs, while a door that needs the run's newest state (an await of a run
// whose results the engine records) treats them as no rows. With no rows,
// every door refuses RUN_TASKS_UNREADABLE, Unavailable, carrying the loss
// sentence.
func taskRowsOf(run *orkstackv1.Run) (rows []*orkstackv1.TaskRun, stale bool, err error) {
	rows = run.GetTaskRuns()
	if len(run.GetReadLosses()) == 0 {
		return rows, false, nil
	}
	if len(rows) > 0 {
		return rows, true, nil
	}
	return nil, false, taskRowsUnreadableError(run)
}

// taskRowsLossSentence is the sentence a read loss carries, or the fixed
// sentence when a run somehow says it has a loss and no sentence.
func taskRowsLossSentence(run *orkstackv1.Run) string {
	if sentences := run.GetReadLosses(); len(sentences) > 0 {
		return strings.Join(sentences, "; ")
	}
	return "this run's saved state could not be read back, so its tasks are not shown"
}

// taskRowsUnreadableError is the Unavailable every task-row door answers with
// when a live run's task rows cannot be read.
func taskRowsUnreadableError(run *orkstackv1.Run) error {
	return connect.NewError(connect.CodeUnavailable,
		fmt.Errorf("%s: %s", RunTasksUnreadableCode, taskRowsLossSentence(run)))
}

// errTaskRowsUnreadable is the door-facing name of the same refusal.
func errTaskRowsUnreadable(run *orkstackv1.Run) error { return taskRowsUnreadableError(run) }

// staleReadLosses is the read_losses a listing response carries: the run's
// loss sentence only when its rows were read from an earlier saved state.
func staleReadLosses(run *orkstackv1.Run, stale bool) []string {
	if !stale || len(run.GetReadLosses()) == 0 {
		return nil
	}
	return append([]string(nil), run.GetReadLosses()...)
}

// taskRowIn finds one task's row in rows.
func taskRowIn(rows []*orkstackv1.TaskRun, taskID string) (*orkstackv1.TaskRun, bool) {
	for _, tr := range rows {
		if tr.GetTaskId() == taskID {
			return tr, true
		}
	}
	return nil, false
}

// hasTaskIn reports whether rows name task id.
func hasTaskIn(rows []*orkstackv1.TaskRun, id string) bool {
	_, ok := taskRowIn(rows, id)
	return ok
}

// taskIDsIn names the tasks rows hold, for a mistyped task id's answer.
func taskIDsIn(rows []*orkstackv1.TaskRun) string {
	ids := make([]string, 0, len(rows))
	for _, taskRun := range rows {
		ids = append(ids, taskRun.GetTaskId())
	}
	if len(ids) == 0 {
		return "none yet"
	}
	return strings.Join(ids, ", ")
}
