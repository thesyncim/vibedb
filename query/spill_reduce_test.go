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
			if len(got) != 2 || &got[0] != &input[0] || got[1] != last || len(m.files) != 2 || m.live != got[0].size+last.size {
				t.Fatal(got, len(m.files), m.live)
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
			if len(m.files) != 0 || m.live != 0 {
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
	p := &plan{columns: make([]planColumn, 1), order: []planOrder{{dir: Asc}}}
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
	rows, err := m.readMergedRows(p, &result, []spillRun{merged}, -1, nil)
	if err != nil || len(rows) != 600 {
		t.Fatal(len(rows), err)
	}
	for i, row := range rows {
		if row.ordinal != uint64(i) || row.values[0].sval != value(i) || row.order[0].sval != fmt.Sprintf("%06d", i) {
			t.Fatal("overwritten row", i)
		}
	}
}
