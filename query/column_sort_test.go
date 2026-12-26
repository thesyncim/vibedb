package query

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// However many keys the packed integers hold, the order is that of comparing
// the keys one by one.
func TestColumnSortMatchesComparisons(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	column := func(n int) colSortKey {
		k := colSortKey{typ: colType{kind: colInt, width: 8}, desc: rng.IntN(2) == 0, nullsFirst: rng.IntN(2) == 0}
		v := &k.vec
		v.ints = make([]int64, n)
		low, span := []int64{0, -7, 1000, math.MinInt64}[rng.IntN(4)], []int64{1, 3, 900, 1 << 40, math.MaxInt64}[rng.IntN(5)]
		if rng.IntN(3) == 0 {
			k.typ = colType{kind: colText}
			low, span = 0, []int64{2, 40, 4000}[rng.IntN(3)]
			for range span {
				s := fmt.Sprint("s", rng.IntN(int(span)))
				v.dict = append(v.dict, colString{text: []byte(s)})
			}
		}
		for i := range v.ints {
			v.ints[i] = low + rng.Int64N(span)
			if span == math.MaxInt64 && rng.IntN(2) == 0 {
				v.ints[i] = math.MaxInt64 - rng.Int64N(3)
			}
		}
		if rng.IntN(2) == 0 {
			v.nulls = make([]bool, n)
			for i := range v.nulls {
				if v.nulls[i] = rng.IntN(4) == 0; v.nulls[i] {
					v.ints[i] = 0
				}
			}
		}
		return k
	}
	var s colSort
	for round := range 400 {
		n := []int{0, 1, 13, 511, 3000}[round%5]
		keys := s.begin(rng.IntN(4))
		for i := range keys {
			keys[i] = column(n)
		}
		want := make([]int32, n)
		for i := range want {
			want[i] = int32(i)
		}
		slices.SortStableFunc(want, func(a, b int32) int { return s.compare(a, b, 0, len(keys)) })
		s.sort(n)
		for i := range want {
			if s.items[i].row != want[i] {
				t.Fatalf("round %d, %d rows, %d of %d keys packed: row %d is %d, want %d", round, n, s.packed, len(keys), i, s.items[i].row, want[i])
			}
			for k := range len(keys) + 1 {
				if i > 0 && s.same(i-1, i, k) != (s.compare(want[i-1], want[i], 0, k) == 0) {
					t.Fatalf("round %d: rows %d and %d in %d of %d keys, %d packed", round, i-1, i, k, len(keys), s.packed)
				}
			}
		}
	}
}
