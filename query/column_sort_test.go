package query

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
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
		for _, keep := range []int{0, 1, 20, n / 4, n} {
			s.first(n, min(keep, n))
			for i, row := range want[:min(keep, n)] {
				if s.items[i].row != row {
					t.Fatalf("round %d, first %d of %d rows: row %d is %d, want %d", round, keep, n, i, s.items[i].row, row)
				}
			}
		}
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

func TestColumnMaskSingleRowAggEligible(t *testing.T) {
	baseBlock := func() *colBlock {
		b := &colBlock{
			slots: []colSlot{
				{source: 0, path: "/tenant_id", typ: colType{kind: colInt, width: 8}},
				{source: 0, path: "/account_id", typ: colType{kind: colText}},
				{source: 0, path: "/unread_count", typ: colType{kind: colInt, width: 8}},
				{source: 0, path: "/deleted_at", typ: colType{kind: colInt, width: 8}},
			},
			sources: []*colSource{
				{
					table: "read_markers",
					filter: colFilter{
						preds: []*colExpr{
							{op: colOpCompare, cmp: sqlast.OpEq, kids: []*colExpr{
								{op: colOpSlot, slot: 0, typ: colType{kind: colInt, width: 8}},
								{op: colOpConst, typ: colType{kind: colInt, width: 8}},
							}},
							{op: colOpCompare, cmp: sqlast.OpEq, kids: []*colExpr{
								{op: colOpSlot, slot: 1, typ: colType{kind: colText}},
								{op: colOpConst, typ: colType{kind: colText}},
							}},
							{op: colOpCompare, cmp: sqlast.OpGt, kids: []*colExpr{
								{op: colOpSlot, slot: 2, typ: colType{kind: colInt, width: 8}},
								{op: colOpConst, typ: colType{kind: colInt, width: 8}},
							}},
						},
					},
				},
			},
			group: &colGrouping{
				aggs: []colAgg{
					{kind: sqlast.AggCount},
					{kind: sqlast.AggSum, arg: &colExpr{op: colOpSlot, slot: 2, typ: colType{kind: colInt, width: 8}}},
				},
			},
		}
		b.output.keep = -1
		return b
	}

	if !baseBlock().maskSingleRowAggEligible() {
		t.Fatal("expected base p13-shape block to be eligible")
	}

	withIsNull := baseBlock()
	withIsNull.sources[0].filter.preds = append(withIsNull.sources[0].filter.preds,
		&colExpr{op: colOpIsNull, negated: false, kids: []*colExpr{{op: colOpSlot, slot: 3}}},
		&colExpr{op: colOpIsNull, negated: true, kids: []*colExpr{{op: colOpSlot, slot: 3}}},
	)
	if !withIsNull.maskSingleRowAggEligible() {
		t.Fatal("expected block with IS NULL / IS NOT NULL to be eligible")
	}

	ineligible := []struct {
		name   string
		mutate func(*colBlock)
	}{
		{"grouped", func(b *colBlock) { b.group.keys.exprs = []*colExpr{{op: colOpSlot, slot: 0}} }},
		{"ungrouped_nil", func(b *colBlock) { b.group = nil }},
		{"having", func(b *colBlock) { b.having.preds = []*colExpr{{op: colOpConst}} }},
		{"order_by", func(b *colBlock) { b.output.order = []colOrder{{col: 0}} }},
		{"limit", func(b *colBlock) { b.limit.set = true }},
		{"offset", func(b *colBlock) { b.offset.n = 1 }},
		{"late_cols", func(b *colBlock) { b.late = []colLate{{}} }},
		{"multi_source", func(b *colBlock) { b.sources = append(b.sources, &colSource{table: "t2"}) }},
		{"semi_join", func(b *colBlock) { b.semis = []*colSemi{{}} }},
		{"distinct_agg", func(b *colBlock) { b.group.aggs[0].distinct = true }},
		{"filter_agg", func(b *colBlock) { b.group.aggs[0].filter = &colExpr{} }},
		{"non_int_sum", func(b *colBlock) { b.group.aggs[1].arg.typ.kind = colText }},
		{"avg_agg", func(b *colBlock) { b.group.aggs[0].kind = sqlast.AggAvg }},
		{"or_pred", func(b *colBlock) { b.sources[0].filter.preds[0].op = colOpOr }},
		{"negated_cmp", func(b *colBlock) { b.sources[0].filter.preds[0].negated = true }},
		{"null_const", func(b *colBlock) { b.sources[0].filter.preds[0].kids[1].konstN = true }},
	}
	for _, tc := range ineligible {
		b := baseBlock()
		tc.mutate(b)
		if b.maskSingleRowAggEligible() {
			t.Errorf("%s: expected maskSingleRowAggEligible=false", tc.name)
		}
	}
}
