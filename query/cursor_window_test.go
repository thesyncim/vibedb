package query

import (
	"math"
	"testing"
)

func TestCursorWindowExhaustion(t *testing.T) {
	r := Result{RowCount: 3, Columns: []ResultColumn{{Cells: []Cell{{kind: TypeNumber}, {kind: TypeNumber}, {kind: TypeNumber}}}}}
	for _, st := range []*Statement{nil, {outputs: 1}} {
		for _, skip := range []int{0, 1, 2, 3, math.MaxInt} {
			for _, limit := range []int{-1, 0, 1, 2, 3} {
				c := Cursor{res: &r, st: st, skip: skip, left: limit, cur: -1}
				n := max(0, r.RowCount-skip)
				if limit >= 0 {
					n = min(n, limit)
				}
				for i := range n {
					if !c.Next() || c.Row() != skip+i || c.Cell(0).IsNull() {
						t.Fatalf("offset %d limit %d row %d", skip, limit, i)
					}
				}
				for range 2 {
					if c.Next() || c.Row() != -1 || !c.Cell(0).IsNull() {
						t.Fatalf("offset %d limit %d still exposes row %d", skip, limit, c.Row())
					}
				}
			}
		}
	}
}

func BenchmarkCursorOffset(b *testing.B) {
	r := Result{RowCount: 1000001}
	s := Statement{outputs: 1}
	b.ReportAllocs()
	for b.Loop() {
		c := Cursor{res: &r, st: &s, skip: 1000000, left: 1, cur: -1}
		if !c.Next() || c.Row() != 1000000 {
			b.Fatal(c.Row())
		}
	}
}
