package query

import (
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestPredicateSelectSpanAndEquivalence(t *testing.T) {
	// Build a heterogeneous dataset covering int64, decimal, string, bool, null, missing.
	colA := []scalar{
		{kind: kindNumber, isInt: true, ival: 10, num: []byte("10")},
		{kind: kindNumber, isInt: true, ival: 20, num: []byte("20")},
		{kind: kindNumber, isInt: false, num: []byte("10.0")},
		{kind: kindNumber, isInt: false, num: []byte("10.5")},
		{kind: kindNull},
		{kind: kindString, sval: "10"},
		{kind: kindBool, bval: true},
		{kind: kindNumber, isInt: true, ival: 30, num: []byte("30")},
		{kind: kindNumber, isInt: true, ival: 10, num: []byte("10")},
		{kind: kindNumber, isInt: true, ival: -5, num: []byte("-5")},
	}
	colB := []scalar{
		{kind: kindString, sval: "ok"},
		{kind: kindString, sval: "ok"},
		{kind: kindString, sval: "ok"},
		{kind: kindString, sval: "no"},
		{kind: kindString, sval: "ok"},
		{kind: kindNull},
		{kind: kindString, sval: "ok"},
		{kind: kindString, sval: "ok"},
		{kind: kindNull},
		{kind: kindString, sval: "ok"},
	}
	colC := []scalar{
		{kind: kindNumber, isInt: true, ival: 1, num: []byte("1")},
		{kind: kindNumber, isInt: true, ival: 2, num: []byte("2")},
		{kind: kindNumber, isInt: true, ival: 3, num: []byte("3")},
		{kind: kindNumber, isInt: true, ival: 1, num: []byte("1")},
		{kind: kindNumber, isInt: true, ival: 2, num: []byte("2")},
		{kind: kindNumber, isInt: true, ival: 3, num: []byte("3")},
		{kind: kindNull},
		{kind: kindNumber, isInt: true, ival: 3, num: []byte("3")},
		{kind: kindNumber, isInt: true, ival: 1, num: []byte("1")},
		{kind: kindNumber, isInt: true, ival: 2, num: []byte("2")},
	}
	cols := [][]scalar{colA, colB, colC}
	n := len(colA)

	inPred := &compiledPredicate{
		kind: predIn,
		col:  2,
		lits: []scalar{
			{kind: kindNumber, isInt: true, ival: 1, num: []byte("1")},
			{kind: kindNumber, isInt: true, ival: 3, num: []byte("3")},
		},
	}

	preds := []struct {
		name   string
		pred   *compiledPredicate
		wantOK bool
	}{
		{
			name: "three_clause_and_int_str_in",
			pred: &compiledPredicate{
				kind: predAnd,
				kids: []*compiledPredicate{
					{kind: predCmp, col: 0, op: Ge, lit: scalar{kind: kindNumber, isInt: true, ival: 10, num: []byte("10")}},
					{kind: predIsString, col: 1},
					inPred,
				},
			},
			wantOK: true,
		},
		{
			name: "nested_and_with_exists_and_isnull",
			pred: &compiledPredicate{
				kind: predAnd,
				kids: []*compiledPredicate{
					{
						kind: predAnd,
						kids: []*compiledPredicate{
							{kind: predCmp, col: 0, op: Eq, lit: scalar{kind: kindNumber, isInt: true, ival: 10, num: []byte("10")}},
							{kind: predExists, col: 2},
						},
					},
					{kind: predIsNull, col: 1},
				},
			},
			wantOK: true,
		},
		{
			name: "short_circuit_empty_first_clause",
			pred: &compiledPredicate{
				kind: predAnd,
				kids: []*compiledPredicate{
					{kind: predCmp, col: 0, op: Gt, lit: scalar{kind: kindNumber, isInt: true, ival: 999, num: []byte("999")}},
					{kind: predIsString, col: 1},
				},
			},
			wantOK: true,
		},
		{
			name:   "empty_and",
			pred:   &compiledPredicate{kind: predAnd},
			wantOK: true,
		},
		{
			name: "unsupported_child_declines_without_mutating_dst",
			pred: &compiledPredicate{
				kind: predAnd,
				kids: []*compiledPredicate{
					{kind: predCmp, col: 0, op: Ge, lit: scalar{kind: kindNumber, isInt: true, ival: 10, num: []byte("10")}},
					{kind: predOr, kids: []*compiledPredicate{{kind: predIsString, col: 1}}},
				},
			},
			wantOK: false,
		},
	}

	var scratch evalScratch
	for _, tc := range preds {
		t.Run(tc.name, func(t *testing.T) {
			for _, span := range [][2]int{{0, n}, {2, 8}, {0, 0}} {
				lo, hi := span[0], span[1]
				// Start with a non-empty prefix to verify selectSpanCancelable contract.
				prefix := []int{101, 202}
				got, ok := tc.pred.selectSpan(slices.Clone(prefix), cols, lo, hi)
				if ok != tc.wantOK {
					t.Fatalf("[%d,%d) ok = %t, want %t", lo, hi, ok, tc.wantOK)
				}
				if !ok {
					if !slices.Equal(got, prefix) {
						t.Fatalf("declined selectSpan mutated dst: got %v, want %v", got, prefix)
					}
					continue
				}
				want := slices.Clone(prefix)
				for row := lo; row < hi; row++ {
					if tc.pred.eval(cols, row, &scratch) {
						want = append(want, row)
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("[%d,%d) got %v, want %v", lo, hi, got, want)
				}
			}
		})
	}
}

func TestPredicateSelectSpanAndCancelableMultiSpan(t *testing.T) {
	const numRows = 10_000 // spans 3 chunks of cancellationCheckMask+1 (4096)
	colA := make([]scalar, numRows)
	colB := make([]scalar, numRows)
	for i := range numRows {
		colA[i] = scalar{kind: kindNumber, isInt: true, ival: int64(i)}
		colB[i] = scalar{kind: kindNumber, isInt: true, ival: int64(i % 10)}
	}
	cols := [][]scalar{colA, colB}
	pred := &compiledPredicate{
		kind: predAnd,
		kids: []*compiledPredicate{
			{kind: predCmp, col: 0, op: Ge, lit: scalar{kind: kindNumber, isInt: true, ival: 1000}},
			{kind: predCmp, col: 1, op: Eq, lit: scalar{kind: kindNumber, isInt: true, ival: 7}},
		},
	}

	var scratch evalScratch
	var cancel CancelFlag
	got, err := selectSpanCancelable(pred, nil, cols, 0, numRows, &scratch, &cancel)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var want []int
	for row := 0; row < numRows; row++ {
		if pred.eval(cols, row, &scratch) {
			want = append(want, row)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("multi-span selectSpanCancelable mismatch: len(got)=%d len(want)=%d", len(got), len(want))
	}

	// Armed CancelFlag must abort immediately.
	cancel.Cancel()
	if _, err := selectSpanCancelable(pred, nil, cols, 0, numRows, &scratch, &cancel); err == nil {
		t.Fatal("expected cancellation error")
	}
}

func BenchmarkPredicateAndSelectSpan10k(b *testing.B) {
	const numRows = 10_000
	seg := &store.Segment{}
	for i := range numRows {
		doc := fmt.Appendf(nil, `{"a":%d,"b":%d,"c":%d}`, i, i%100, i%10)
		if _, err := seg.Append(doc); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("QueryEndToEnd_10kRows", func(b *testing.B) {
		q := Select(Count()).Where(And(Cmp("a", Ge, 2500), Cmp("b", Lt, 50), In("c", 1, 3, 5)))
		var exec Exec
		if err := q.RunInto(&exec, FromSegment(seg)); err != nil {
			b.Fatal(err)
		}
		want, ok := exec.Result.Columns[0].Cells[0].Int64()
		if !ok || want == 0 {
			b.Fatalf("unexpected count = %d/%t", want, ok)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := q.RunInto(&exec, FromSegment(seg)); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("DirectSelectSpan_10kRows", func(b *testing.B) {
		colA := make([]scalar, numRows)
		colB := make([]scalar, numRows)
		colC := make([]scalar, numRows)
		for i := range numRows {
			colA[i] = scalar{kind: kindNumber, isInt: true, ival: int64(i)}
			colB[i] = scalar{kind: kindNumber, isInt: true, ival: int64(i % 100)}
			colC[i] = scalar{kind: kindNumber, isInt: true, ival: int64(i % 10)}
		}
		cols := [][]scalar{colA, colB, colC}
		pred := &compiledPredicate{
			kind: predAnd,
			kids: []*compiledPredicate{
				{kind: predCmp, col: 0, op: Ge, lit: scalar{kind: kindNumber, isInt: true, ival: 2500}},
				{kind: predCmp, col: 1, op: Lt, lit: scalar{kind: kindNumber, isInt: true, ival: 50}},
				{kind: predCmp, col: 2, op: Ge, lit: scalar{kind: kindNumber, isInt: true, ival: 3}},
			},
		}
		dst := make([]int, 0, numRows)
		var scratch evalScratch

		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst = dst[:0]
			if out, ok := pred.selectSpan(dst, cols, 0, numRows); ok {
				dst = out
			} else {
				for row := 0; row < numRows; row++ {
					if pred.eval(cols, row, &scratch) {
						dst = append(dst, row)
					}
				}
			}
			if len(dst) == 0 {
				b.Fatal("expected matches")
			}
		}
	})
}
