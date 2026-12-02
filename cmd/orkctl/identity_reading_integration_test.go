//go:build integration

package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/gen/go/orkstack/v1/orkstackv1connect"
	"github.com/orkstack/orkstack/internal/api"
	"github.com/orkstack/orkstack/internal/testsupport/must"
)

// The wide run: widePlain container tasks and wideAwaits awaits, beside
// guarded's approval and apply, which holds an identity and so makes the
// engine record every task of the run. wideAwaits is derived from what a
// listing may read: an await's row costs the most reads, and the answered
// awaits cost half again a run's burst of reads, which leaves the refill the
// listing's own pace earns as margin (the test measures it); with the
// container tasks they fill more than one page.
const (
	widePlain  = 5
	wideAwaits = 3*api.RecordedRunReads/2/api.RecordedResolutionReads + 1
	// widePace is how long the listing waits between two of its calls: a
	// caller has one call a second.
	widePace = 1100 * time.Millisecond
)

// wideCost is what reading every row of the wide run costs.
const wideCost = widePlain*api.RecordedCommitReads + wideAwaits*api.RecordedResolutionReads

// refillIn is how many reads a run's budget earns back in d.
func refillIn(d time.Duration) float64 {
	return d.Minutes() * api.RecordedRunReads
}

// wideOrkflow is the wide run's Orkflow.
func wideOrkflow(name string) string {
	var b strings.Builder
	b.WriteString(orkflowHeader(name, ""))
	for i := range widePlain {
		fmt.Fprintf(&b, "  - id: t%03d\n    uses: shell\n    with:\n      op: script\n      interpreter: sh\n      script: |\n        true\n", i)
	}
	for i := range wideAwaits {
		fmt.Fprintf(&b, "  - id: a%03d\n    await:\n      timeout_seconds: 900\n", i)
	}
	b.WriteString("  - id: approval\n    await:\n      timeout_seconds: 900\n")
	b.WriteString(holdsToken("apply", "    needs:\n      - approval\n", `printf '%s' {{ sh .tasks.approval.output.approver }} > /orkstack/output/artifacts/approver.txt`))
	return b.String()
}

// viewer is a principal's own client of ListRecordedResults, which asks as
// fast as it is answered and paces itself on nothing.
type viewer struct {
	runs      orkstackv1connect.RunServiceClient
	token     string
	answered  atomic.Int64
	exhausted atomic.Int64
	other     atomic.Value
}

func newViewer(t *testing.T, s *identityStack) *viewer {
	t.Helper()
	raw, err := os.ReadFile(s.token)
	must.OK(t, err)
	return &viewer{runs: orkstackv1connect.NewRunServiceClient(http.DefaultClient, "http://"+s.addr), token: strings.TrimSpace(string(raw))}
}

func (v *viewer) list(ctx context.Context, run, token string) (*orkstackv1.ListRecordedResultsResponse, error) {
	req := connect.NewRequest(&orkstackv1.ListRecordedResultsRequest{Namespace: "default", RunId: run, PageSize: 50, PageToken: token})
	req.Header().Set("Authorization", "Bearer "+v.token)
	resp, err := v.runs.ListRecordedResults(ctx, req)
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// loop asks for run's first page until ctx ends.
func (v *viewer) loop(ctx context.Context, run string) {
	for ctx.Err() == nil {
		_, err := v.list(ctx, run, "")
		switch {
		case err == nil:
			v.answered.Add(1)
		case connect.CodeOf(err) == connect.CodeResourceExhausted:
			v.exhausted.Add(1)
		case ctx.Err() == nil:
			v.other.Store(err.Error())
		}
	}
}

// progressed polls count every second until it reaches want, and fails only
// when it has not grown for three minutes: a wide run's tasks finish at the
// host's pace, and a total bound would measure the host, not the run.
func (s *identityStack) progressed(what string, count func() int, want int) {
	s.t.Helper()
	last, at := -1, time.Now()
	for {
		n := count()
		if n >= want {
			return
		}
		if n > last {
			last, at = n, time.Now()
		}
		if time.Since(at) > 3*time.Minute || s.ctx.Err() != nil {
			s.t.Fatalf("waited for %s; %d of %d, and none more for three minutes", what, n, want)
		}
		time.Sleep(time.Second)
	}
}

// TestIntegration_IdentityRecordsReadingAWideRun is the proof plan's
// "Reading" over a wide recorded run (§3.6, security M4; architect
// MEDIUM-3), on real ork, orker and the store: a listing reads at most its
// budget and goes on from where it stopped, and a viewer that asks past its
// rate is answered resource_exhausted while the run's own record reads go on
// being answered, so the run adopts its approval meanwhile.
func TestIntegration_IdentityRecordsReadingAWideRun(t *testing.T) {
	// What makes the line prove its point, from the code's own numbers: the
	// rows cost more reads than a run has in a minute, and fill more than a
	// page.
	if wideCost <= api.RecordedRunReads {
		t.Fatalf("the wide run's rows cost %d reads, within the %d a run has at once", wideCost, api.RecordedRunReads)
	}
	if rows := widePlain + wideAwaits; rows <= api.RecordedPageMax {
		t.Fatalf("the wide run has %d rows, within one page of %d", rows, api.RecordedPageMax)
	}
	s := newIdentityStack(t)
	s.cli("namespace", "update", "default", "--audience", identityE2EAudience)
	s.create("default", "wide", wideOrkflow("wide"))
	id := s.awaiting("wide")
	ended := func(prefix string) int {
		done := 0
		for _, task := range s.get("default", id).GetTaskRuns() {
			if strings.HasPrefix(task.GetTaskId(), prefix) && task.GetStatus() == orkstackv1.Status_STATUS_SUCCEEDED {
				done++
			}
		}
		return done
	}
	s.progressed("the wide run's container tasks to succeed", func() int { return ended("t") }, widePlain)
	for i := range wideAwaits {
		task := fmt.Sprintf("a%03d", i)
		s.await(task+" to be awaited", func() (bool, string) {
			got := rowIn(s.get("default", id), task).GetStatus()
			return got == orkstackv1.Status_STATUS_AWAITING, got.String()
		})
		s.cli("-n", "default", "run", "resolve", id, "--task", task, "--values", `{"ok":true}`)
	}
	s.progressed("the wide run's awaits to take their answers", func() int { return ended("a") }, wideAwaits)
	v := newViewer(t, s)

	t.Run("a listing reads at most its budget and goes on from there", func(t *testing.T) {
		rows, budget := map[string]string{}, 0
		token, start, stoppedAfter := "", time.Now(), time.Duration(0)
		for pages := 0; ; pages++ {
			if pages > 60 {
				t.Fatalf("no end after %d pages; %d rows", pages, len(rows))
			}
			page, err := v.list(s.ctx, id, token)
			if connect.CodeOf(err) == connect.CodeResourceExhausted {
				time.Sleep(widePace)
				continue
			}
			must.OKf(t, err, "ListRecordedResults")
			if n := len(page.GetResults()); n > 50 {
				t.Fatalf("a page of %d rows", n)
			}
			for _, row := range page.GetResults() {
				rows[row.GetTaskId()] = row.GetState().String()
			}
			if page.GetIncompleteReason() == orkstackv1.RecordedReadStop_RECORDED_READ_STOP_READ_BUDGET {
				if budget == 0 {
					stoppedAfter = time.Since(start)
				}
				budget++
				// The run's reads of this minute come back as it passes.
				time.Sleep(10 * time.Second)
			}
			if token = page.GetNextPageToken(); token == "" {
				break
			}
			time.Sleep(widePace)
		}
		if budget == 0 {
			// The rows cost more than the burst, but not if the listing was
			// slow enough to earn the difference back: then the host, not
			// the engine, kept it from stopping.
			if spent := time.Since(start); float64(wideCost) <= api.RecordedRunReads+refillIn(spent) {
				t.Fatalf("the listing took %s and earned back %.0f reads: its %d reads no longer exceed the budget, so this host is too slow for what the test proves", spent, refillIn(spent), wideCost)
			}
			t.Fatal("a listing whose rows cost more than a run's reads of a minute never stopped at its read budget")
		}
		// The margin held: what the listing earned back before it stopped is
		// less than its rows cost past the burst.
		if margin := float64(wideCost - api.RecordedRunReads); refillIn(stoppedAfter) >= margin {
			t.Fatalf("the listing earned back %.0f reads before it stopped, past its %.0f-read margin", refillIn(stoppedAfter), margin)
		}
		onRecord := 0
		for _, state := range rows {
			if state == orkstackv1.RecordedResultState_RECORDED_RESULT_STATE_ON_RECORD.String() {
				onRecord++
			}
		}
		// A row is a task that succeeded: the approval still awaits, and
		// apply has not run.
		if want := widePlain + wideAwaits; len(rows) != want || onRecord != want {
			t.Fatalf("%d rows, %d of them on record; want every one of the %d tasks that succeeded", len(rows), onRecord, want)
		}
		t.Logf("the listing stopped at its budget %d times, first after %s (%.0f reads earned back of a %d-read margin), and listed %d rows",
			budget, stoppedAfter, refillIn(stoppedAfter), wideCost-api.RecordedRunReads, len(rows))
	})

	t.Run("a viewer past its rate does not starve the run's own reads", func(t *testing.T) {
		ctx, stop := context.WithCancel(s.ctx)
		var wg sync.WaitGroup
		wg.Go(func() { v.loop(ctx, id) })
		s.await("the viewer to be asking past its rate", func() (bool, string) {
			return v.exhausted.Load() > 10, fmt.Sprintf("%d answered, %d exhausted", v.answered.Load(), v.exhausted.Load())
		})
		before := v.exhausted.Load()
		s.approve(id, "dana")
		s.approvedBy(id, "dana")
		during := v.exhausted.Load() - before
		stop()
		wg.Wait()
		if other, _ := v.other.Load().(string); other != "" {
			t.Fatalf("the viewer was answered %s", other)
		}
		if during == 0 {
			t.Fatal("the viewer stopped asking before the run adopted its approval: the test proved nothing")
		}
		t.Logf("the run adopted its approval while the viewer was refused %d times (%d answered in all)", during, v.answered.Load())
	})
}
