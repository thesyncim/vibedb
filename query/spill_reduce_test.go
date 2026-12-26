package query

import (
	"fmt"
	"strings"
	"testing"
)

func TestSpillReductionCarriesSingleton(t *testing.T) {
	for _, kind := range []string{"rows", "groups"} {
		t.Run(kind, func(t *testing.T) {
			m := newSpillManager(t.TempDir(), nil, nil, 0, nil, -1, nil)
			defer m.cleanup()
			p := new(plan)
			var input [maxSpillFanIn + 1]spillRun
			for i := range input {
				var err error
				if kind == "rows" {
					input[i], err = m.writeRows(p, nil)
				} else {
					input[i], err = m.writeGroups(nil)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			last := input[maxSpillFanIn]
			var got []spillRun
			var err error
			if kind == "rows" {
				got, err = m.reduceRowRuns(p, input[:])
			} else {
				got, err = m.reduceGroupRuns(input[:])
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 2 || &got[0] != &input[0] || got[1] != last || m.files == nil || m.files.Len() != 2 || m.live != got[0].size+last.size {
				t.Fatal(got, m.files, m.live)
			}
			for _, r := range input[2:] {
				if r != (spillRun{}) {
					t.Fatal("retained consumed run")
				}
			}
			for _, r := range got {
				if err := m.remove(r); err != nil {
					t.Fatal(err)
				}
			}
			if (m.files != nil && m.files.Len() != 0) || m.live != 0 {
				t.Fatal("unreleased spill")
			}
		})
	}
}

// Measure only the reduction bookkeeping, excluding file I/O and codecs.
func BenchmarkSpillReductionMetadata(b *testing.B) {
	m := spillManager{removeFile: func(string) error { return nil }}
	const n = maxSpillFanIn*maxSpillFanIn + 1
	input := make([]spillRun, n)
	merge := func(batch []spillRun) (spillRun, error) {
		return spillRun{size: batch[0].size * int64(len(batch))}, nil
	}
	b.ReportAllocs()
	for b.Loop() {
		for i := range input {
			input[i].size = 1
		}
		got, err := m.reduceRuns(input, merge)
		if err != nil || len(got) != 2 || got[0].size != n-1 || got[1].size != 1 {
			b.Fatal(got, err)
		}
	}
}

func TestSpillMergedFrameOwnership(t *testing.T) {
	p := &plan{headers: []string{"v"}, columns: make([]planColumn, 1), order: []planOrder{{dir: Asc}}}
	m := newSpillManager(t.TempDir(), nil, p.columns, 0, nil, -1, nil)
	defer m.cleanup()
	var runs []spillRun
	value := func(i int) string {
		if i == 101 {
			return strings.Repeat("x", 70000)
		}
		return fmt.Sprintf("row-%06d", i)
	}
	for parity := range 2 {
		var rows []fileRow
		for i := parity; i < 600; i += 2 {
			rows = append(rows, fileRow{ordinal: uint64(i), values: []scalar{{kind: kindString, sval: value(i)}}, order: []scalar{{kind: kindString, sval: fmt.Sprintf("%06d", i)}}})
		}
		run, err := m.writeRows(p, rows)
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, run)
	}
	merged, err := m.mergeRowRuns(p, runs)
	if err != nil {
		t.Fatal(err)
	}
	var result Result
	result.beginResultBudget(601, 1<<20)
	if err = m.readMergedRows(p, &result, []spillRun{merged}, 600); err != nil || result.RowCount != 600 {
		t.Fatal(result.RowCount, err)
	}
	for i, cell := range result.Columns[0].Cells {
		if v, ok := cell.Text(); !ok || v != value(i) {
			t.Fatal("overwritten row", i)
		}
	}
	for _, n := range []int{599, 601} {
		result.beginResultBudget(601, 1<<20)
		if err := m.readMergedRows(p, &result, []spillRun{merged}, n); err != ErrSpillCorrupt {
			t.Fatal(n, err)
		}
	}
}

func TestSpillGroupFrameOwnership(t *testing.T) {
	cols := []planColumn{{agg: aggNone}, {agg: aggCount}}
	var budget aggregateBudget
	budget.begin(defaultAggregateBytes)
	m := newSpillManager(t.TempDir(), nil, cols, 1, &budget, -1, nil)
	defer m.cleanup()
	var runs []spillRun
	for side := range 2 {
		var groups []fileGroup
		for i := range 300 {
			if i%3 == side {
				continue
			}
			key := fmt.Sprintf("%05d", i)
			groups = append(groups, fileGroup{key: key, scalars: []scalar{{kind: kindString, sval: key}}, accs: []aggAcc{{}, {count: 1}}, first: uint64(i), bytes: 128})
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
	for _, input := range [][]spillRun{runs, {merged}} {
		var result Result
		result.beginResultBudget(301, 1<<20)
		out, err := m.readMergedGroups(&plan{columns: cols}, &result, nil, input, 1<<20)
		if err != nil || len(out) != 300 {
			t.Fatal(len(out), err)
		}
		// The result frontier is a heap. Check identity independently of order.
		var seen [300]bool
		for _, g := range out {
			i := int(g.first)
			if i < 0 || i >= len(seen) || seen[i] {
				t.Fatalf("invalid group ordinal %d", i)
			}
			seen[i] = true
			count := 1
			if i%3 == 2 {
				count++
			}
			if g.key != fmt.Sprintf("%05d", i) || g.scalars[0].sval != g.key || g.accs[1].count != count {
				t.Fatalf("group %d was overwritten: %q, count %d", i, g.key, g.accs[1].count)
			}
		}
	}
}

func TestSpillGroupMergeReleasesNumericBudget(t *testing.T) {
	cols := []planColumn{{agg: aggSum}}
	var budget aggregateBudget
	budget.begin(4 * aggregateAccBaseBytes)
	m := newSpillManager(t.TempDir(), nil, cols, 0, &budget, -1, nil)
	defer m.cleanup()
	var groups []fileGroup
	for i := range 64 {
		groups = append(groups, fileGroup{key: fmt.Sprintf("%02d", i), accs: []aggAcc{{flags: aggFlagInlineSum, numN: 1, smallCoeff: 1}}, bytes: 128})
	}
	run, err := m.writeGroups(groups)
	if err != nil {
		t.Fatal(err)
	}
	merged, err := m.mergeGroupRuns([]spillRun{run, run})
	if err != nil {
		t.Fatal(err)
	}
	if budget.used.Load() != 0 {
		t.Fatal("merge retained aggregate leases", budget.used.Load())
	}
	var result Result
	result.beginResultBudget(1, 1<<20)
	rows, err := m.readMergedGroups(&plan{columns: cols, hasLimit: true, limit: 1}, &result, nil, []spillRun{merged}, 1<<20)
	if err != nil || len(rows) != 1 || rows[0].accs[0].smallCoeff != 2 || budget.used.Load() != aggregateAccBaseBytes {
		t.Fatal(len(rows), budget.used.Load(), err)
	}
}
