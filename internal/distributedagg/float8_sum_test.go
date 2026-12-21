package distributedagg

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/exchange"
)

// TestSumFloat8MergesAsDoubles pins the cluster merge of float8 SUM
// partials to PostgreSQL's float8pl combine: shard sums 0.1 and 0.2 merge to
// 0.30000000000000004, where an exact decimal merge would print 0.3.
func TestSumFloat8MergesAsDoubles(t *testing.T) {
	cells := []exchange.Cell{{Bytes: []byte("0.1")}, {Null: true}, {Bytes: []byte("0.2")}}
	got, err := MergeCells(SumFloat8, cells, 1<<20)
	if err != nil || string(got.Bytes) != "0.30000000000000004" {
		t.Fatalf("SumFloat8 = %q, %v", got.Bytes, err)
	}
	if got, err := MergeCells(SumFloat8, []exchange.Cell{{Null: true}}, 1<<20); err != nil || !got.Null {
		t.Fatalf("all-null SumFloat8 = %+v, %v", got, err)
	}

	m, err := NewMerger([]Kind{None, SumFloat8}, []uint16{0}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"0.1", "0.2"} {
		if err := m.Add([]exchange.Cell{{Bytes: []byte(`"g"`)}, {Bytes: []byte(v)}}); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := m.Finish()
	if err != nil || len(rows) != 1 || string(rows[0][1].Bytes) != "0.30000000000000004" {
		t.Fatalf("grouped SumFloat8 = %v, %v", rows, err)
	}
}
