package engine

import (
	"errors"
	"slices"
	"testing"
	"time"
)

// queueRuns is the line's runs, in order.
func queueRuns(g *gateState) []string {
	var out []string
	for _, q := range g.Queue {
		out = append(out, q.Run)
	}
	return out
}

// pendingSupersedes is the supersedes the gate has still to deliver, as
// victim<-by:strategy.
func pendingSupersedes(g *gateState) []string {
	var out []string
	for _, s := range g.Supersedes {
		out = append(out, s.Run+"<-"+s.SupersededBy+":"+s.Strategy)
	}
	return out
}

// cancel_oldest and replace are a run's: the gate decides them for a
// run-level acquire and refuses a task's by protocol.
func TestGateValidateAcquire_SupersedingStrategiesAreARunsOnly(t *testing.T) {
	for _, s := range []string{gateStrategyCancelOldest, gateStrategyReplace} {
		g := newTestGate()
		if err := g.validateAcquire(acq("r1", 1, s, gateT0), gateT0); err != nil {
			t.Fatalf("%s at run level rejected: %v", s, err)
		}
		task := acq("r1", 1, s, gateT0)
		task.TaskIx = 0
		var rej *gateRejection
		if err := g.validateAcquire(task, gateT0); !errors.As(err, &rej) || !rej.Protocol {
			t.Fatalf("%s at task level = %v, want a protocol rejection", s, err)
		}
	}
}

// A replace arrival at a full key removes every queued replace entry, in
// line order, fences each as removed by it, leaves holders and entries of
// other strategies alone, and queues at the tail. A removed run that asks
// again is answered superseded.
func TestGateDecideAcquire_ReplaceRemovesQueuedReplaceEntries(t *testing.T) {
	g := newTestGate()
	g.decideAcquire(acq("h1", 1, gateStrategyReplace, gateT0), gateT0, false)
	for _, a := range []gateAcquire{acq("r2", 1, gateStrategyReplace, gateT0), acq("r3", 1, gateStrategyQueue, gateT0), acq("r4", 1, gateStrategyReplace, gateT0)} {
		if d := g.decideAcquire(a, gateT0, true); d.Answer.Answer != gateAnswerQueued {
			t.Fatalf("%s = %+v, want queued", a.Run, d)
		}
	}
	// r4 removed r2; the line is r3, r4.
	if got := queueRuns(g); !slices.Equal(got, []string{"r3", "r4"}) {
		t.Fatalf("line %v, want [r3 r4]", got)
	}
	g.decideAcquire(acq("r6", 1, gateStrategyReplace, gateT0), gateT0, true)
	d := g.decideAcquire(acq("r5", 1, gateStrategyQueue, gateT0), gateT0, true)
	if d.Answer.Position != 3 {
		t.Fatalf("r5 = %+v, want queued third", d)
	}
	if got := queueRuns(g); !slices.Equal(got, []string{"r3", "r6", "r5"}) {
		t.Fatalf("line %v, want [r3 r6 r5]", got)
	}
	if got := pendingSupersedes(g); !slices.Equal(got, []string{"r2<-r4:replace", "r4<-r6:replace"}) {
		t.Fatalf("supersedes %v, want r2 replaced by r4 and r4 by r6", got)
	}
	if len(g.Holders) != 1 || g.Holders[0].Run != "h1" || g.Holders[0].Targeted {
		t.Fatalf("holders %+v, want h1 untouched", g.Holders)
	}
	re := acq("r2", 1, gateStrategyReplace, gateT0)
	re.ArrivedAt, re.Seq = gateT0, 2
	if d := g.decideAcquire(re, gateT0.Add(time.Second), false); d.Answer.Answer != gateAnswerSuperseded || d.Answer.By != "r4" || d.Answer.Strategy != gateStrategyReplace {
		t.Fatalf("r2 re-asserting = %+v, want superseded by r4 under replace", d)
	}
}

// A replace arrival at a key with room starts, and supersedes nothing.
func TestGateDecideAcquire_ReplaceWithRoomStarts(t *testing.T) {
	g := newTestGate()
	if d := g.decideAcquire(acq("r1", 2, gateStrategyReplace, gateT0), gateT0, false); !d.Granted {
		t.Fatalf("r1 = %+v, want granted", d)
	}
	if d := g.decideAcquire(acq("r2", 2, gateStrategyReplace, gateT0), gateT0, false); !d.Granted || len(g.Supersedes) != 0 {
		t.Fatalf("r2 = %+v, supersedes %v; want granted, nothing superseded", d, g.Supersedes)
	}
}

// A cancel_oldest arrival at a full key targets the oldest holder that
// arrived with cancel_oldest and is not yet targeted, and queues ahead of
// arrivals with no victim, behind earlier superseding ones. A holder of
// another strategy is never a victim; an arrival with no victim queues at
// the tail.
func TestGateDecideAcquire_CancelOldestTargetsTheOldestHolder(t *testing.T) {
	g := newTestGate()
	g.decideAcquire(acq("h1", 3, gateStrategyCancelOldest, gateT0), gateT0, false)
	g.decideAcquire(acq("h2", 3, gateStrategyCancelOldest, gateT0.Add(time.Second)), gateT0.Add(time.Second), false)
	g.decideAcquire(acq("hq", 3, gateStrategyQueue, gateT0.Add(2*time.Second)), gateT0.Add(2*time.Second), false)
	at := gateT0.Add(3 * time.Second)
	g.decideAcquire(acq("q5", 3, gateStrategyQueue, at), at, true)
	d := g.decideAcquire(acq("c3", 3, gateStrategyCancelOldest, at), at, true)
	if d.Answer.Answer != gateAnswerQueued || d.Answer.Position != 1 {
		t.Fatalf("c3 = %+v, want queued first", d)
	}
	g.decideAcquire(acq("c4", 3, gateStrategyCancelOldest, at), at, true)
	g.decideAcquire(acq("c6", 3, gateStrategyCancelOldest, at), at, true)
	if got := queueRuns(g); !slices.Equal(got, []string{"c3", "c4", "q5", "c6"}) {
		t.Fatalf("line %v, want [c3 c4 q5 c6]: superseding arrivals first, a victimless one at the tail", got)
	}
	if got := pendingSupersedes(g); !slices.Equal(got, []string{"h1<-c3:cancel_oldest", "h2<-c4:cancel_oldest"}) {
		t.Fatalf("supersedes %v, want h1 by c3 and h2 by c4", got)
	}
	for _, h := range g.Holders {
		if want := h.Run != "hq"; h.Targeted != want {
			t.Fatalf("holder %s targeted %v, want %v", h.Run, h.Targeted, want)
		}
	}
	if g.Queue[3].Superseding {
		t.Fatal("c6 supersedes, want none: every cancel_oldest holder is taken")
	}
}

// At each grant the oldest victimless cancel_oldest entry targets the oldest
// untargeted holder, and moves up into the superseding group (D15).
func TestGateGrant_RetargetsAVictimlessEntry(t *testing.T) {
	g := newTestGate()
	g.decideAcquire(acq("h1", 1, gateStrategyCancelOldest, gateT0), gateT0, false)
	at := gateT0.Add(time.Second)
	g.decideAcquire(acq("c2", 1, gateStrategyCancelOldest, at), at, true)
	g.decideAcquire(acq("q3", 1, gateStrategyQueue, at), at, true)
	g.decideAcquire(acq("c4", 1, gateStrategyCancelOldest, at), at, true)
	g.Supersedes = nil // delivered
	// h1 ends on its supersede; c2 takes the slot.
	g.release("h1", 1, gateRunLevel, 0, at)
	granted := g.admitHeads(at)
	if len(granted) != 1 || granted[0].Run != "c2" {
		t.Fatalf("granted %v, want c2", granted)
	}
	g.retarget()
	if got := queueRuns(g); !slices.Equal(got, []string{"c4", "q3"}) {
		t.Fatalf("line %v, want c4 moved ahead of q3", got)
	}
	if got := pendingSupersedes(g); !slices.Equal(got, []string{"c2<-c4:cancel_oldest"}) {
		t.Fatalf("supersedes %v, want c2 by c4", got)
	}
}

// A supersede still to be delivered counts against max_entries, so the
// gate's carry stays inside its bound.
func TestGateDecideAcquire_PendingSupersedesCountAgainstTheBound(t *testing.T) {
	g := newTestGate()
	g.Tunables.MaxEntries = 3
	g.decideAcquire(acq("h1", 1, gateStrategyReplace, gateT0), gateT0, false)
	g.decideAcquire(acq("r2", 1, gateStrategyReplace, gateT0), gateT0, true)
	g.decideAcquire(acq("r3", 1, gateStrategyReplace, gateT0), gateT0, true) // removes r2: h1, r3, r2 pending
	if d := g.decideAcquire(acq("q4", 1, gateStrategyQueue, gateT0), gateT0, true); d.Answer.Answer != gateAnswerFullBound {
		t.Fatalf("q4 = %+v, want full_bound with a supersede pending", d)
	}
}

// Two victimless cancel_oldest entries and two untargeted holders: one
// retarget gives each its own victim, none skipped.
func TestGateRetarget_GivesEveryVictimlessEntryItsVictim(t *testing.T) {
	g := newTestGate()
	g.decideAcquire(acq("q1", 2, gateStrategyQueue, gateT0), gateT0, false)
	g.decideAcquire(acq("q2", 2, gateStrategyQueue, gateT0), gateT0, false)
	at := gateT0.Add(time.Second)
	g.decideAcquire(acq("c3", 2, gateStrategyCancelOldest, at), at, true)
	g.decideAcquire(acq("c4", 2, gateStrategyCancelOldest, at), at, true)
	// The queue holders end; two cancel_oldest holders take their place.
	g.Holders = []gateEntry{
		{Run: "h1", TaskIx: gateRunLevel, SeqBase: 1, Limit: 2, Strategy: gateStrategyCancelOldest, GrantedAt: at, Seq: 10},
		{Run: "h2", TaskIx: gateRunLevel, SeqBase: 1, Limit: 2, Strategy: gateStrategyCancelOldest, GrantedAt: at, Seq: 11},
	}
	g.retarget()
	if got := pendingSupersedes(g); !slices.Equal(got, []string{"h1<-c3:cancel_oldest", "h2<-c4:cancel_oldest"}) {
		t.Fatalf("supersedes %v, want h1 by c3 and h2 by c4", got)
	}
}

// A victim that releases its slot before it is told takes its pending
// supersede with it: nothing is sent to a run that no longer holds an entry.
func TestGateRelease_PrunesThePendingSupersede(t *testing.T) {
	g := newTestGate()
	g.decideAcquire(acq("h1", 1, gateStrategyCancelOldest, gateT0), gateT0, false)
	g.decideAcquire(acq("c2", 1, gateStrategyCancelOldest, gateT0), gateT0, true)
	if len(g.Supersedes) != 1 {
		t.Fatalf("supersedes %v, want h1's", g.Supersedes)
	}
	g.release("h1", 1, gateRunLevel, 0, gateT0)
	if len(g.Supersedes) != 0 {
		t.Fatalf("supersedes %v after h1 released, want none", g.Supersedes)
	}
	g.decideAcquire(acq("h3", 1, gateStrategyReplace, gateT0), gateT0, true)
	g.decideAcquire(acq("h4", 1, gateStrategyReplace, gateT0), gateT0, true)
	g.releaseAll("h3", 2, gateT0)
	for _, s := range g.Supersedes {
		if s.Run == "h3" {
			t.Fatalf("supersedes %v keep h3's after its release_all", g.Supersedes)
		}
	}
}

// A replace arrival removes before it adds: however many replace runs arrive
// at a full key, the line holds one replace entry, the latest, so admitting
// a replace run at submit past max_queued never lets its own entries grow
// past one. Entries of another declaration on the key are not its to remove.
func TestGateDecideAcquire_ReplaceNeverGrowsItsLine(t *testing.T) {
	g := newTestGate()
	g.decideAcquire(acq("h", 1, gateStrategyReplace, gateT0), gateT0, false)
	for i := range 20 {
		run := "r" + string(rune('a'+i))
		if d := g.decideAcquire(acq(run, 1, gateStrategyReplace, gateT0), gateT0, true); d.Answer.Answer != gateAnswerQueued {
			t.Fatalf("%s = %+v, want queued", run, d)
		}
		if got := queueRuns(g); len(got) != 1 || got[0] != run {
			t.Fatalf("after %s the line is %v, want [%s] alone", run, got, run)
		}
	}
	g.decideAcquire(acq("q", 1, gateStrategyQueue, gateT0), gateT0, true)
	g.decideAcquire(acq("rz", 1, gateStrategyReplace, gateT0), gateT0, true)
	if got := queueRuns(g); !slices.Equal(got, []string{"q", "rz"}) {
		t.Fatalf("line %v, want the queue run kept and one replace entry", got)
	}
}

// The line the admission reads is the gate's own order, the superseding
// group first, and counts the replace entries a replace arrival would remove.
func TestGateLineOf_KeepsTheLinesOrderAndCountsReplaceEntries(t *testing.T) {
	g := newTestGate()
	g.decideAcquire(acq("h1", 1, gateStrategyCancelOldest, gateT0), gateT0, false)
	g.decideAcquire(acq("q2", 1, gateStrategyQueue, gateT0), gateT0, true)
	g.decideAcquire(acq("r3", 1, gateStrategyReplace, gateT0), gateT0, true)
	later := gateT0.Add(time.Second)
	g.decideAcquire(acq("c4", 1, gateStrategyCancelOldest, later), later, true)
	line := gateLineOf(*g)
	var runs []string
	for _, e := range line.Line {
		runs = append(runs, e.Run)
	}
	if !slices.Equal(runs, []string{"c4", "q2", "r3"}) || line.QueuedReplace != 1 {
		t.Fatalf("line %v with %d replace entries, want [c4 q2 r3] and 1", runs, line.QueuedReplace)
	}
}
