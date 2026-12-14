package dsl

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"
)

// printedBytes never charges less than the text fmt prints for JSON-shaped
// data, under %v and under the %s of a comparison's error, and charges at
// least a floor for each node, which stands for fmt's time.
func TestPrintedBytes_IsAtLeastWhatFmtPrints(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	leaves := []any{nil, true, false, "", "abc", float64(0), math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64,
		math.Inf(1), math.NaN(), int64(math.MinInt64), uint64(math.MaxUint64), 1.5, "a longer string, with spaces"}
	var gen func(depth int) any
	gen = func(depth int) any {
		if depth == 0 || rng.Intn(3) == 0 {
			return leaves[rng.Intn(len(leaves))]
		}
		n := rng.Intn(5)
		if rng.Intn(2) == 0 {
			list := make([]any, n)
			for i := range list {
				list[i] = gen(depth - 1)
			}
			return list
		}
		m := map[string]any{}
		for i := 0; i < n; i++ {
			m[fmt.Sprint("k", rng.Intn(100))] = gen(depth - 1)
		}
		return m
	}
	for i := 0; i < 5000; i++ {
		v := gen(5)
		rv := reflect.ValueOf(v)
		if got, want := printedBytes(rv, math.MaxInt64/4, false), int64(len(fmt.Sprint(v))); got < want {
			t.Fatalf("%v: charged %d for %d printed with %%v", v, got, want)
		}
		if got, want := printedBytes(rv, math.MaxInt64/4, true), int64(len(fmt.Sprintf("%s", v))); got < want {
			t.Fatalf("%v: charged %d for %d printed with %%s", v, got, want)
		}
	}
	// The floors themselves, as numbers: a list of 100 costs at least 1,200 and
	// a map of 100 entries at least 10,000.
	list := make([]any, 100)
	if got := printedBytes(reflect.ValueOf(list), math.MaxInt64/4, false); got < 1200 {
		t.Errorf("a list of 100 nils: %d, want at least 1200", got)
	}
	if got := printedBytes(reflect.ValueOf(list), math.MaxInt64/4, false); got < 100*listElementBytes {
		t.Errorf("a list of 100: %d, want at least %d", got, 100*listElementBytes)
	}
	m := map[string]any{}
	for i := 0; i < 100; i++ {
		m[fmt.Sprint(i)] = ""
	}
	if got := printedBytes(reflect.ValueOf(m), math.MaxInt64/4, false); got < 10000 || got < 100*mapEntryBytes {
		t.Errorf("a map of 100: %d, want at least %d", got, 100*mapEntryBytes)
	}
}

// gt is "not le", which runs lt and eq, so it and le read their strings twice;
// ge is "not lt" and reads them once.
func TestComparison_ReadsAreChargedAsTheyHappen(t *testing.T) {
	big := string(make([]byte, 1000))
	cost := func(name string) int64 {
		b := NewRenderBudget()
		before := b.bytes
		if _, err := b.comparison(name)(big, big); err != nil {
			t.Fatal(err)
		}
		return before - b.bytes
	}
	lt := cost("lt")
	if lt != 2000 || cost("ge") != lt || cost("le") != 2*lt || cost("gt") != 2*lt {
		t.Errorf("lt %d ge %d le %d gt %d", lt, cost("ge"), cost("le"), cost("gt"))
	}
}
