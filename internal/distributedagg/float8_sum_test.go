package distributedagg

import (
	"testing"

	queryengine "github.com/thesyncim/vibedb/query"
)

// TestSumFloat8MergesAsDoubles pins the cluster merge of float8 SUM
// partials to PostgreSQL's float8pl combine: shard sums 0.1 and 0.2 merge to
// 0.30000000000000004, where an exact decimal merge would print 0.3.
func TestSumFloat8MergesAsDoubles(t *testing.T) {
	cells := []queryengine.Cell{testCell("0.1"), queryengine.NullCell(), testCell("0.2")}
	got, err := MergeCells(SumFloat8, cells, 1<<20)
	if err != nil || got.String() != "0.30000000000000004" {
		t.Fatalf("SumFloat8 = %q, %v", got, err)
	}
	if got, err := MergeCells(SumFloat8, []queryengine.Cell{queryengine.NullCell()}, 1<<20); err != nil || !got.IsNull() {
		t.Fatalf("all-null SumFloat8 = %+v, %v", got, err)
	}

	m, err := NewMerger([]Kind{None, SumFloat8}, []uint16{0}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"0.1", "0.2"} {
		if err := addRow(m, []queryengine.Cell{testCell(`"g"`), testCell(v)}); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := m.Finish()
	if err != nil || rows.Len() != 1 || cellText(rows, 0, 1) != "0.30000000000000004" {
		t.Fatalf("grouped SumFloat8 = %v, %v", rows, err)
	}
}
