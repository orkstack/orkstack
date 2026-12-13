package main

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func writeTemp(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "costs.tsv")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// A costs file steers shard placement and job timeouts, so a hand-edited or
// generated row that is not a plain finite number of seconds is refused.
func TestReadCosts_RefusesRowsThatAreNotPlain(t *testing.T) {
	cases := map[string]string{
		"nan":             "p\tTestA\tNaN\n",
		"inf":             "p\tTestA\tInf\n",
		"negative":        "p\tTestA\t-1\n",
		"over the ceil":   "p\tTestA\t1e9\n",
		"extra field":     "p\tTestA\t1\textra\n",
		"too few fields":  "p\tTestA\n",
		"duplicate key":   "p\tTestA\t1\np\tTestA\t2\n",
		"control in name": "p\tTest\x01A\t1\n",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := readCosts(writeTemp(t, body)); err == nil {
				t.Errorf("accepted %q", body)
			}
		})
	}
	if _, err := readCosts(writeTemp(t, "# c\np\tTestA\t12.5\nq\tTestB\t0\n")); err != nil {
		t.Errorf("refused a plain file: %v", err)
	}
}

func TestParseUICosts_RefusesRowsThatAreNotPlain(t *testing.T) {
	for name, body := range map[string]string{
		"nan":       "a.spec.ts\tNaN\n",
		"negative":  "a.spec.ts\t-3\n",
		"duplicate": "a.spec.ts\t1\na.spec.ts\t2\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := parseUICosts(strings.NewReader(body), "f"); err == nil {
				t.Errorf("accepted %q", body)
			}
		})
	}
}

func TestCostsFromLedger_NeverTakesAFailedRow(t *testing.T) {
	l := ledger{Tests: []entry{
		{Package: "p", Test: "TestOK", Outcome: outcomePass, Seconds: 5},
		{Package: "p", Test: "TestHung", Outcome: outcomeFail, Seconds: 1800},
		{Package: "p", Test: "TestSkip", Outcome: outcomeSkip, Seconds: 0},
	}}
	got := costsFromLedger(l)
	want := []costLine{{"p", "TestOK", 5}, {"p", "TestSkip", 0}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	_, failed := costsFromLedgerFailed(l)
	if !reflect.DeepEqual(failed, []testKey{{"p", "TestHung"}}) {
		t.Fatalf("failed = %+v", failed)
	}
}

func TestCostsFromGoTestLog_NeverTakesAFailedRowAndChecksSeconds(t *testing.T) {
	log := "--- PASS: TestOK (2.50s)\n--- FAIL: TestHung (1800.00s)\nFAIL\texample.com/p\t1800s\n"
	got, err := costsFromGoTestLog(strings.NewReader(log))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Test != "TestOK" {
		t.Fatalf("got %+v", got)
	}
	if _, err := costsFromGoTestLog(strings.NewReader("--- PASS: TestX (1.2.3s)\n")); err == nil {
		t.Error("accepted unparsable seconds")
	}
}

func TestMergeCosts_NotesAFailedTest(t *testing.T) {
	src := costSource{name: "src", failed: []testKey{{"p", "TestHung"}, {"p", "TestNew"}},
		listed: map[testKey]bool{{"p", "TestHung"}: true, {"p", "TestNew"}: true}}
	lines, notes := mergeCosts(costs{{"p", "TestHung"}: 40}, []costSource{src})
	if len(notes) != 2 {
		t.Fatalf("notes = %v", notes)
	}
	if len(lines) != 1 || lines[0].Test != "TestHung" || lines[0].Seconds != 40 {
		t.Errorf("lines = %+v", lines)
	}
}

func TestPlan_AnUnmeasuredHeavyTestIsPlannedForTheLongestJob(t *testing.T) {
	jobs := plan(map[string][]string{"p": {"TestIntegration_SoakFanOut"}}, costs{}, nil)
	if len(jobs) != 1 || jobs[0].Cost != unknownTimeout.Seconds() || !jobs[0].Heavy {
		t.Fatalf("jobs = %+v", jobs)
	}
}

func TestValidUIFiles(t *testing.T) {
	if validUIFiles([]uiFileEntry{{File: "a.spec.ts", WallSeconds: 1}, {File: "a.spec.ts", WallSeconds: 2}}) == nil {
		t.Error("accepted a duplicate")
	}
	if validUIFiles([]uiFileEntry{{File: "a\tb", WallSeconds: 1}}) == nil || validUIFiles([]uiFileEntry{{File: "a", WallSeconds: math.NaN()}}) == nil {
		t.Error("accepted a bad row")
	}
	if err := validUIFiles([]uiFileEntry{{File: "a.spec.ts", WallSeconds: 1}}); err != nil {
		t.Error(err)
	}
}

func FuzzParseCosts(f *testing.F) {
	for _, s := range []string{"# c\np\tTestA\t12.5\n", "p\tT\tNaN\n", "p\tT\t1\np\tT\t2\n", "p\tT\n", "p\tT\t1e9\n", "\xff\tT\t1\n"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		got, err := parseCosts(strings.NewReader(in), "f")
		if err != nil {
			return
		}
		var lines []costLine
		for k, s := range got {
			c := costLine{k.Package, k.Test, s}
			if validCostLine(c) != nil {
				t.Fatalf("accepted an invalid row %+v", c)
			}
			lines = append(lines, c)
		}
		var b strings.Builder
		writeCosts(&b, lines, "fuzz")
		again, err := parseCosts(strings.NewReader(b.String()), "g")
		if err != nil || len(again) != len(got) {
			t.Fatalf("round trip: %v, %d != %d", err, len(again), len(got))
		}
	})
}

func FuzzParseUICosts(f *testing.F) {
	for _, s := range []string{"a.spec.ts\t12\n", "a\tNaN\n", "a\t1\na\t2\n", "a\n"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		got, _, err := parseUICosts(strings.NewReader(in), "f")
		if err != nil {
			return
		}
		for k, s := range got {
			if !plainName(k) || !validCostSeconds(s) {
				t.Fatalf("accepted %q %v", k, s)
			}
		}
	})
}

func TestValidCostLine(t *testing.T) {
	for _, c := range []costLine{
		{"p", "T\nx", 1}, {"p\tq", "T", 1}, {"p", "T", math.NaN()}, {"p", "T", math.Inf(1)}, {"p", "T", -1}, {"", "T", 1},
	} {
		if validCostLine(c) == nil {
			t.Errorf("accepted %+v", c)
		}
	}
	if err := validCostLine(costLine{"example.com/p", "TestX", 12.5}); err != nil {
		t.Error(err)
	}
}

// A heavy test measured under the slow threshold still gets its own job, so
// it stays on a heavy shard.
func TestPlan_AHeavyTestIsNeverBatched(t *testing.T) {
	const name = "TestIntegration_SoakFanOut"
	jobs := plan(map[string][]string{"p": {"TestA", name, "TestB"}},
		costs{{"p", "TestA"}: 1, {"p", name}: 0, {"p", "TestB"}: 1}, nil)
	found := false
	for _, j := range jobs {
		for _, tn := range j.Tests {
			if tn == name {
				found = true
				if !j.Heavy || len(j.Tests) != 1 {
					t.Errorf("heavy test not alone and heavy: %+v", j)
				}
			}
		}
	}
	if !found {
		t.Fatal("test missing from the plan")
	}
}
