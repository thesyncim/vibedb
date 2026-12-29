package query

import (
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// TestSpillGroupTypedExtremes spills MIN(text) and MAX(interval) states,
// merges the runs and reads them back: the states survive the spill
// encoding as owned strings and merge under their typed order (2 days is
// above 47:00:00, though bytewise it sorts below).
func TestSpillGroupTypedExtremes(t *testing.T) {
	cols := []planColumn{
		{agg: aggNone},
		{agg: aggMin, argType: sqlast.SQLTypeText},
		{agg: aggMax, argType: sqlast.SQLTypeInterval},
		{agg: aggMin, argType: sqlast.SQLTypeInterval},
	}
	var budget aggregateBudget
	budget.begin(defaultAggregateBytes)
	m := newSpillManager(t.TempDir(), nil, cols, 1, &budget, -1, nil)
	defer m.cleanup()
	var runs []spillRun
	for side := range 2 {
		var groups []fileGroup
		for i := range 200 {
			key := fmt.Sprintf("%05d", i)
			g := fileGroup{key: key, scalars: []scalar{{kind: kindString, sval: key}}, accs: make([]aggAcc, 4), first: uint64(i), bytes: 128}
			text := fmt.Sprintf("b%03d", i)
			interval := "2 days"
			if side == 1 {
				text = fmt.Sprintf("a%03d", i)
				interval = "47:00:00"
			}
			// Build each state from a transient buffer the spill must not alias.
			buf := []byte(text)
			if err := g.accs[1].foldExtreme(aggMin, ExtremeBytes, scalar{kind: kindString, sval: string(buf)}, 1, &budget); err != nil {
				t.Fatal(err)
			}
			if err := g.accs[2].foldExtreme(aggMax, ExtremeInterval, scalar{kind: kindString, sval: interval}, 1, &budget); err != nil {
				t.Fatal(err)
			}
			// Equal values: the later run's spelling wins the merge.
			tie := [2]string{"1 day", "24:00:00"}[side]
			if err := g.accs[3].foldExtreme(aggMin, ExtremeInterval, scalar{kind: kindString, sval: tie}, 1, &budget); err != nil {
				t.Fatal(err)
			}
			groups = append(groups, g)
		}
		run, err := m.writeGroups(groups)
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, run)
	}
	merged, err := m.mergeGroupRuns(runs)
	if err != nil {
		t.Fatal(err)
	}
	var result Result
	result.beginResultBudget(201, 1<<20)
	out, err := m.readMergedGroups(&plan{columns: cols}, &result, nil, []spillRun{merged}, 1<<20)
	if err != nil || len(out) != 200 {
		t.Fatal(len(out), err)
	}
	for _, g := range out {
		i := int(g.first)
		minimum, minCount := g.accs[1].extremeScalar()
		maximum, maxCount := g.accs[2].extremeScalar()
		if minimum.sval != fmt.Sprintf("a%03d", i) || minCount != 2 {
			t.Fatalf("group %d MIN = %q over %d inputs", i, minimum.sval, minCount)
		}
		if maximum.sval != "2 days" || maxCount != 2 {
			t.Fatalf("group %d MAX = %q over %d inputs", i, maximum.sval, maxCount)
		}
		if tie, _ := g.accs[3].extremeScalar(); tie.sval != "24:00:00" {
			t.Fatalf("group %d tied MIN = %q, want the later 24:00:00", i, tie.sval)
		}
	}
}
