package gateway

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/shardservice"
)

func BenchmarkSQLMergeWindow(b *testing.B) {
	var parts []*shardservice.ShardResponse
	for shard := range 8 {
		r := rowsOf()
		for i := range 1024 {
			r.Rows = append(r.JSONRows(), []shardservice.Cell{cell(strconv.Itoa(i*8 + shard))})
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
				if err != nil || len(rows) != tc.limit {
					b.Fatal(len(rows), err)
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
				if err != nil || !slices.Equal(decodeInts(t, rows), want) {
					t.Fatalf("offset %d limit %d: %v %v", offset, limit, rows, err)
				}
				if cap(rows) > len(want) {
					t.Fatalf("retaining %d slots for %d output rows", cap(rows), len(want))
				}
			}
		}
	}
}

func TestSQLMergeInvalidTail(t *testing.T) {
	for _, bad := range []string{"1x", "\v1", "2\f", "\t\n"} {
		_, rows, err := mergeRowsWindow([]*shardservice.ShardResponse{rowsOf("1", "3"), rowsOf("2", bad)}, []OrderKey{{}}, 0, 1, true)
		if !errors.Is(err, ErrMergeValue) || rows != nil {
			t.Errorf("%q: rows=%v error=%v", bad, rows, err)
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
		for j := range part.JSONRows() {
			n := 2
			if i == 0 && j == 1 {
				n = 1
			}
			part.Rows[j] = append(part.JSONRows()[j], cell(strconv.Itoa(n)))
		}
	}
	_, got, err := mergeRowsWindow([]*shardservice.ShardResponse{left, right}, []OrderKey{{Column: 0}, {Column: 1, Desc: true}}, 0, 0, false)
	want := [][]shardservice.Cell{left.JSONRows()[0], right.JSONRows()[0], left.JSONRows()[1], right.JSONRows()[1], left.JSONRows()[2], right.JSONRows()[2]}
	if err != nil || len(got) != len(want) {
		t.Fatal(got, err)
	}
	for i := range got {
		if &got[i][0] != &want[i][0] {
			t.Fatalf("row %d: got %s want %s", i, got[i][0].Bytes, want[i][0].Bytes)
		}
	}
}
