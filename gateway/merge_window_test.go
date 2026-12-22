package gateway

import (
	"math"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/shardservice/shardtest"
)

func BenchmarkSQLMergeWindow(b *testing.B) {
	var parts []*shardservice.ShardResponse
	for shard := range 8 {
		r := rowsOf()
		for i := range 1024 {
			r.Rows.AppendRow(query.Int64Cell(int64(i*8 + shard)))
		}
		parts = append(parts, r)
	}
	for _, tc := range []struct {
		name          string
		order         []OrderKey
		offset, limit int
	}{
		{"concat", nil, 7000, 10}, {"ordered", []OrderKey{{}}, 0, 10}, {"offset", []OrderKey{{}}, 7000, 10}, {"full", []OrderKey{{}}, 0, 8192},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, rows, err := mergeRowsWindow(parts, tc.order, tc.offset, tc.limit, true)
				if err != nil || rows.Len() != tc.limit {
					b.Fatal(rows.Len(), err)
				}
			}
		})
	}
}

func TestSQLMergeWindow(t *testing.T) {
	parts := []*shardservice.ShardResponse{rowsOf("1", "4", "7"), rowsOf(), rowsOf("2", "5", "8"), rowsOf("3", "6", "9")}
	for _, tc := range []struct {
		order []OrderKey
		want  []int64
	}{
		{nil, []int64{1, 4, 7, 2, 5, 8, 3, 6, 9}}, {[]OrderKey{{}}, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9}},
	} {
		for _, offset := range []int{0, 1, 3, 4, 8, 9, 10, math.MaxInt} {
			for _, limit := range []int{0, 1, 3, 10, math.MaxInt} {
				_, rows, err := mergeRowsWindow(parts, tc.order, offset, limit, true)
				want := tc.want[min(offset, len(tc.want)):]
				want = want[:min(len(want), limit)]
				if err != nil || !slices.Equal(decodeInts(t, cellsOf(rows)), want) {
					t.Fatalf("offset %d limit %d: %v %v", offset, limit, rows, err)
				}
			}
		}
	}
}

func TestSQLMergeReusesEscapedHeads(t *testing.T) {
	// Both shard heads have equal decoded keys. Keep shard order for ties,
	// and do not overwrite a different shard's live key when decoding escapes.
	left := rowsOf(`"\u0061"`, `"\u0061"`, `"\u0063"`)
	right := rowsOf(`"a"`, `"\u0062"`, `"d"`)
	for i, part := range []*shardservice.ShardResponse{left, right} {
		part.Columns = append(part.Columns, shardservice.Column{Name: "n"})
		ties := make([]query.Cell, part.Rows.Len())
		for j := range ties {
			ties[j] = query.Int64Cell(2)
			if i == 0 && j == 1 {
				ties[j] = query.Int64Cell(1)
			}
		}
		part.Rows.SetColumn(1, ties)
	}
	_, got, err := mergeRowsWindow([]*shardservice.ShardResponse{left, right}, []OrderKey{{Column: 0}, {Column: 1, Desc: true}}, 0, 0, false)
	want := [][]shardservice.Cell{shardtest.JSONRow(&left.Rows, 0), shardtest.JSONRow(&right.Rows, 0), shardtest.JSONRow(&left.Rows, 1), shardtest.JSONRow(&right.Rows, 1), shardtest.JSONRow(&left.Rows, 2), shardtest.JSONRow(&right.Rows, 2)}
	if err != nil || got.Len() != len(want) {
		t.Fatal(got, err)
	}
	for i, row := range shardtest.JSONRows(&got) {
		if string(row[0].Bytes) != string(want[i][0].Bytes) || string(row[1].Bytes) != string(want[i][1].Bytes) {
			t.Fatalf("row %d: got %+v want %+v", i, row, want[i])
		}
	}
}
