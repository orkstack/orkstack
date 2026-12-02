package main

import (
	"strings"
	"testing"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
)

// TestRenderAttemptList_CredentialsColumn: the CREDENTIALS column is added
// only when an attempt held a credential, before ERROR; it names what each was
// issued and how its last refresh ended, and a table without one is
// unchanged.
func TestRenderAttemptList_CredentialsColumn(t *testing.T) {
	plain := &orkstackv1.TaskAttempt{TaskId: "deploy", Attempt: 1, OrkerId: "o1", Outcome: orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCEEDED}
	held := &orkstackv1.TaskAttempt{TaskId: "deploy", Attempt: 2, OrkerId: "o2", Outcome: orkstackv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCEEDED,
		Credentials: []*orkstackv1.AttemptCredential{{Name: "lease", Issued: 2, LastRefresh: "refreshed"}, {Name: "aws", Issued: 1, LastRefresh: "retried"}}}

	var without strings.Builder
	if err := renderAttemptList(&without, []*orkstackv1.TaskAttempt{plain}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(without.String(), "CREDENTIALS") {
		t.Fatalf("a run with no credential grew a CREDENTIALS column:\n%s", without.String())
	}
	var with strings.Builder
	if err := renderAttemptList(&with, []*orkstackv1.TaskAttempt{plain, held}); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(with.String(), "\n")
	if !strings.Contains(lines[0], "CREDENTIALS") || strings.Index(lines[0], "CREDENTIALS") > strings.Index(lines[0], "ERROR") {
		t.Fatalf("header = %q, want CREDENTIALS before ERROR", lines[0])
	}
	if !strings.Contains(lines[2], "lease (issued 2, refreshed); aws (issued 1, refresh retried)") || !strings.Contains(lines[1], " - ") {
		t.Fatalf("rows =\n%s\nwant attempt 2's credentials and a dash for attempt 1", with.String())
	}
}

// TestAttemptCredentialsCell_PrintsOnlyWhatItKnows: a word the record holds
// that is none of the four is printed as unknown, and a name is made safe for
// a terminal.
func TestAttemptCredentialsCell_PrintsOnlyWhatItKnows(t *testing.T) {
	got := attemptCredentialsCell([]*orkstackv1.AttemptCredential{{Name: "lease\x1b[2J", Issued: 1, LastRefresh: "\x1b]0;owned\x07"}})
	if strings.ContainsRune(got, 0x1b) || strings.ContainsRune(got, 0x07) || !strings.Contains(got, "refresh unknown") {
		t.Fatalf("cell = %q", got)
	}
}

// TestTerminalSafeAttempts: a record is a store writer's, so no string of it
// reaches the terminal able to move the cursor or retitle the window; an
// error's message keeps its lines, and the record handed in is unchanged.
func TestTerminalSafeAttempts(t *testing.T) {
	planted := &orkstackv1.TaskAttempt{TaskId: "deploy", Attempt: 1, OrkerId: "o\x1b[2J1", Phase: "run\u202e",
		Error: &orkstackv1.Error{Code: "X\x1b]0;owned\x07", Message: "first\x1b[31m\nsecond\r", Details: "d\x9b1m"}}
	safe := terminalSafeAttempts([]*orkstackv1.TaskAttempt{planted})[0]
	// The renderers escape what they are given themselves: run get
	// --attempts hands them the RPC's records as they came.
	var out strings.Builder
	if err := renderAttemptList(&out, []*orkstackv1.TaskAttempt{planted}); err != nil {
		t.Fatal(err)
	}
	if err := renderAttemptFailures(&out, "default", "ork-1", []*orkstackv1.TaskAttempt{planted}); err != nil {
		t.Fatal(err)
	}
	for _, r := range out.String() {
		if (r < 0x20 && r != '\n') || r == 0x7f || (r >= 0x80 && r < 0xa0) || r == '\u202e' {
			t.Fatalf("the output carries %U:\n%q", r, out.String())
		}
	}
	if !strings.Contains(safe.GetError().GetMessage(), "\n") || safe.GetError().GetMessage() != terminalSafe("first\x1b[31m")+"\n"+terminalSafe("second\r") {
		t.Fatalf("message = %q, want each line escaped and the break kept", safe.GetError().GetMessage())
	}
	if planted.GetOrkerId() != "o\x1b[2J1" {
		t.Fatal("the record handed in was changed")
	}
}
