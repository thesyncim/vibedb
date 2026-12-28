package query

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func TestColumnarResidualSelectionZeroAlloc(t *testing.T) {
	b := columnbatch.Batch{Rows: 4, Cols: make([]columnbatch.Column, 1)}
	b.Cols[0].ViewInt64([]int64{10, 20, 30, 40}, nil, false)
	p := plan{columns: []planColumn{{agg: aggCount, value: -1}, {agg: aggSum, num: 0}}}
	sc := fileColumnarScratch{valToBatch: []int{0}, numToBatch: []int{0}}
	pred := &compiledPredicate{kind: predCmp, op: Gt, lit: scalar{kind: kindNumber, isInt: true, ival: 20}}
	aggs := p.resetColumnarAggs(nil)
	check := func(where *compiledPredicate, sel []uint16, count, sum int64) {
		aggs = p.resetColumnarAggs(aggs)
		if err := p.accumulateColumnarSingleRowBatch(&sc, &b, aggs, where, &sc.pred, sel); err != nil {
			t.Fatal(err)
		}
		if aggs[0].count != count || aggs[1].count != count || aggs[1].sumI64 != sum {
			t.Fatalf("got count %d and sum %d over %d rows, want %d and %d", aggs[0].count, aggs[1].sumI64, aggs[1].count, count, sum)
		}
	}
	partial, rejected := []uint16{0, 2}, []uint16{0, 1}
	run := func() {
		check(nil, nil, 4, 100)
		check(nil, partial, 2, 40)
		check(pred, nil, 2, 70)
		check(pred, partial, 1, 30)
		check(pred, rejected, 0, 0)
	}
	run()
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warmed residual filter allocated %.2f/run", allocs)
	}
}

func scalarFilterBoolColRef(col *columnbatch.Column, want bool, selIn []uint16) []uint16 {
	var out []uint16
	if selIn == nil {
		for i := 0; i < col.Rows; i++ {
			if !col.IsNull(i) && col.Bool(i) == want {
				out = append(out, uint16(i))
			}
		}
		return out
	}
	for _, r := range selIn {
		i := int(r)
		if !col.IsNull(i) && col.Bool(i) == want {
			out = append(out, r)
		}
	}
	return out
}

func scalarFilterBytesCmpRef(op Op, col *columnbatch.Column, target []byte, selIn []uint16) []uint16 {
	match := func(b []byte) bool {
		c := bytes.Compare(b, target)
		switch op {
		case Ne:
			return c != 0
		case Lt:
			return c < 0
		case Le:
			return c <= 0
		case Gt:
			return c > 0
		case Ge:
			return c >= 0
		default:
			return false
		}
	}
	var out []uint16
	if selIn == nil {
		for i := 0; i < col.Rows; i++ {
			if !col.IsNull(i) && match(col.Bytes(i)) {
				out = append(out, uint16(i))
			}
		}
		return out
	}
	for _, r := range selIn {
		i := int(r)
		if !col.IsNull(i) && match(col.Bytes(i)) {
			out = append(out, r)
		}
	}
	return out
}

func scalarFilterBytesInRef(col *columnbatch.Column, lits []scalar, selIn []uint16) []uint16 {
	match := func(b []byte) bool {
		for i := range lits {
			if bytes.Equal(b, []byte(lits[i].sval)) {
				return true
			}
		}
		return false
	}
	var out []uint16
	if selIn == nil {
		for i := 0; i < col.Rows; i++ {
			if !col.IsNull(i) && match(col.Bytes(i)) {
				out = append(out, uint16(i))
			}
		}
		return out
	}
	for _, r := range selIn {
		i := int(r)
		if !col.IsNull(i) && match(col.Bytes(i)) {
			out = append(out, r)
		}
	}
	return out
}

func TestColumnarBoolColWordFilterParityAndZeroAlloc(t *testing.T) {
	sizes := []int{0, 1, 2, 7, 8, 63, 64, 65, 127, 128, 129, 517, 4096}
	patterns := []string{"all_false", "all_true", "all_null", "word_blocks", "mixed_nulls"}
	selBuf := make([]uint16, 0, columnbatch.MaxBatchRows)

	for _, pat := range patterns {
		for _, n := range sizes {
			var col columnbatch.Column
			col.Init(columnbatch.ColSpec{Name: "b", Type: columnbatch.TypeBool})
			for i := 0; i < n; i++ {
				switch pat {
				case "all_false":
					col.AppendBool(false)
				case "all_true":
					col.AppendBool(true)
				case "all_null":
					col.AppendNull()
				case "word_blocks":
					// Exercise full all-true, all-false, and mixed 64-bit words.
					switch (i >> 6) % 4 {
					case 0:
						col.AppendBool(true)
					case 1:
						col.AppendBool(false)
					case 2:
						col.AppendNull()
					default:
						col.AppendBool(i%3 == 0)
					}
				case "mixed_nulls":
					if i%11 == 0 || i == n-1 {
						col.AppendNull()
					} else {
						col.AppendBool(i%5 == 0 || i%7 == 0)
					}
				}
			}

			sels := [][]uint16{nil, {}}
			if n > 0 {
				stride := make([]uint16, 0, n/2+1)
				for i := 0; i < n; i += 2 {
					stride = append(stride, uint16(i))
				}
				sels = append(sels, stride)
			}

			for _, wantBool := range []bool{false, true} {
				for _, sel := range sels {
					want := scalarFilterBoolColRef(&col, wantBool, sel)
					got := filterBoolCol(&col, wantBool, sel, selBuf)
					if !slices.Equal(got, want) {
						t.Fatalf("filterBoolCol pat=%s n=%d want=%v selLen=%d: got %v want %v",
							pat, n, wantBool, len(sel), got, want)
					}
					if sel != nil {
						inPlace := slices.Clone(sel)
						gotInPlace := filterBoolCol(&col, wantBool, inPlace, inPlace)
						if !slices.Equal(gotInPlace, want) {
							t.Fatalf("filterBoolCol in-place pat=%s n=%d want=%v: got %v want %v",
								pat, n, wantBool, gotInPlace, want)
						}
					}
				}
			}
		}
	}

	// Verify 0 allocs/op on warm 4096-row filterBoolCol.
	var col columnbatch.Column
	col.Init(columnbatch.ColSpec{Name: "b", Type: columnbatch.TypeBool})
	for i := 0; i < columnbatch.MaxBatchRows; i++ {
		if i%17 == 0 {
			col.AppendNull()
		} else {
			col.AppendBool(i%5 == 0)
		}
	}
	if allocs := alloctest.PerRun(100, func() {
		selBuf = filterBoolCol(&col, true, nil, selBuf)
	}); allocs != 0 {
		t.Fatalf("filterBoolCol(true) allocated %.2f allocs/op, want 0", allocs)
	}
	if allocs := alloctest.PerRun(100, func() {
		selBuf = filterBoolCol(&col, false, nil, selBuf)
	}); allocs != 0 {
		t.Fatalf("filterBoolCol(false) allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestColumnarDictBytesCmpAndInParityAndZeroAlloc(t *testing.T) {
	sizes := []int{0, 1, 2, 7, 8, 63, 64, 65, 129, 517}
	cards := []int{1, 8, 64, 140}
	ops := []Op{Ne, Lt, Le, Gt, Ge}
	var enc columnbatch.StripeEncoder
	selBuf := make([]uint16, 0, columnbatch.MaxBatchRows)

	for _, card := range cards {
		vals := make([]string, card)
		if card == 1 {
			vals[0] = "m-const"
		} else {
			vals[0] = "" // empty string mixed with NULLs
			for i := 1; i < card; i++ {
				vals[i] = fmt.Sprintf("k-%03d", i)
			}
		}
		for _, n := range sizes {
			for _, withNulls := range []bool{false, true} {
				src := columnbatch.GetBatch()
				src.ResetSchema(columnbatch.ColSpec{Name: "s", Type: columnbatch.TypeBytes})
				src.Rows = n
				for i := 0; i < n; i++ {
					if withNulls && (i%9 == 0 || i == n-1) {
						src.Cols[0].AppendNull()
					} else {
						src.Cols[0].AppendString(vals[i%len(vals)])
					}
				}
				encoded, err := enc.EncodeBatch(nil, src)
				if err != nil {
					columnbatch.PutBatch(src)
					t.Fatalf("encode card=%d n=%d: %v", card, n, err)
				}
				dst := columnbatch.GetBatch()
				if err := columnbatch.DecodeBatchInto(dst, encoded); err != nil {
					columnbatch.PutBatch(src)
					columnbatch.PutBatch(dst)
					t.Fatalf("decode card=%d n=%d: %v", card, n, err)
				}

				col := &dst.Cols[0]
				sels := [][]uint16{nil, {}}
				if n > 0 {
					small := []uint16{0, uint16(n / 2), uint16(n - 1)}
					slices.Sort(small)
					small = slices.Compact(small)
					sels = append(sels, small)
					stride := make([]uint16, 0, n/2+1)
					for i := 0; i < n; i += 2 {
						stride = append(stride, uint16(i))
					}
					sels = append(sels, stride)
				}

				targets := [][]byte{[]byte(""), []byte("a"), []byte("k-004"), []byte("m-const"), []byte("z")}
				for _, sel := range sels {
					for _, op := range ops {
						for _, tgt := range targets {
							want := scalarFilterBytesCmpRef(op, &src.Cols[0], tgt, sel)
							got := filterBytesCmp(op, col, tgt, sel, selBuf)
							if !slices.Equal(got, want) {
								t.Fatalf("filterBytesCmp card=%d n=%d nulls=%v op=%v tgt=%q selLen=%d: got %v want %v",
									card, n, withNulls, op, tgt, len(sel), got, want)
							}
							if sel != nil {
								inPlace := slices.Clone(sel)
								gotInPlace := filterBytesCmp(op, col, tgt, inPlace, inPlace)
								if !slices.Equal(gotInPlace, want) {
									t.Fatalf("filterBytesCmp in-place card=%d n=%d op=%v: got %v want %v",
										card, n, op, gotInPlace, want)
								}
							}
						}
					}

					litSets := [][]scalar{
						{},
						{{kind: kindString, sval: "missing-only"}},
						{{kind: kindString, sval: ""}},
						{{kind: kindString, sval: "m-const"}},
						{{kind: kindString, sval: "k-001"}, {kind: kindString, sval: "k-005"}, {kind: kindString, sval: "k-100"}},
					}
					for _, lits := range litSets {
						want := scalarFilterBytesInRef(&src.Cols[0], lits, sel)
						got, ok := filterColumnarIn(col, lits, sel, selBuf)
						if !ok {
							t.Fatalf("filterColumnarIn returned ok=false unexpectedly")
						}
						if !slices.Equal(got, want) {
							t.Fatalf("filterColumnarIn card=%d n=%d nulls=%v selLen=%d: got %v want %v",
								card, n, withNulls, len(sel), got, want)
						}
						if sel != nil {
							inPlace := slices.Clone(sel)
							gotInPlace, ok := filterColumnarIn(col, lits, inPlace, inPlace)
							if !ok || !slices.Equal(gotInPlace, want) {
								t.Fatalf("filterColumnarIn in-place card=%d n=%d: ok=%v got %v want %v",
									card, n, ok, gotInPlace, want)
							}
						}
					}

					// Non-string literal MUST return ok=false even on HasDict() or 0 rows.
					mixedLits := []scalar{{kind: kindString, sval: "k-001"}, {kind: kindNumber, isInt: true, ival: 7}}
					if _, ok := filterColumnarIn(col, mixedLits, sel, selBuf); ok {
						t.Fatalf("filterColumnarIn with mixed int literal unexpectedly returned ok=true")
					}
				}

				columnbatch.PutBatch(src)
				columnbatch.PutBatch(dst)
			}
		}
	}

	// Verify 0 allocs/op on warm filterBytesCmp & filterColumnarIn.
	dictCol := makeBenchQueryDictCol(t, true)
	tgt := []byte("eu-west-1")
	if allocs := alloctest.PerRun(100, func() {
		selBuf = filterBytesCmp(Gt, dictCol, tgt, nil, selBuf)
	}); allocs != 0 {
		t.Fatalf("filterBytesCmp(dict) allocated %.2f allocs/op, want 0", allocs)
	}
	lits := []scalar{
		{kind: kindString, sval: "us-east-1"},
		{kind: kindString, sval: "eu-central-1"},
	}
	if allocs := alloctest.PerRun(100, func() {
		var ok bool
		selBuf, ok = filterColumnarIn(dictCol, lits, nil, selBuf)
		if !ok {
			t.Fatal("filterColumnarIn failed")
		}
	}); allocs != 0 {
		t.Fatalf("filterColumnarIn(dict) allocated %.2f allocs/op, want 0", allocs)
	}
}

var benchQuerySelSink []uint16

func makeBenchQueryDictCol(b testing.TB, withNulls bool) *columnbatch.Column {
	b.Helper()
	vals := []string{
		"us-east-1", "us-west-2", "eu-central-1", "eu-west-1",
		"ap-southeast-1", "ap-northeast-1", "sa-east-1", "ca-central-1",
	}
	src := columnbatch.GetBatch()
	defer columnbatch.PutBatch(src)
	src.ResetSchema(columnbatch.ColSpec{Name: "region", Type: columnbatch.TypeBytes})
	src.Rows = columnbatch.MaxBatchRows
	for i := 0; i < columnbatch.MaxBatchRows; i++ {
		if withNulls && i%19 == 0 {
			src.Cols[0].AppendNull()
		} else {
			src.Cols[0].AppendString(vals[i%len(vals)])
		}
	}
	encoded, err := columnbatch.EncodeBatch(nil, src)
	if err != nil {
		b.Fatal(err)
	}
	dst := columnbatch.GetBatch()
	if err := columnbatch.DecodeBatchInto(dst, encoded); err != nil {
		columnbatch.PutBatch(dst)
		b.Fatal(err)
	}
	col := dst.Cols[0]
	if !col.HasDict() {
		b.Fatal("expected dict column")
	}
	return &col
}

func BenchmarkFilterBytesCmp_Dict_4096(b *testing.B) {
	col := makeBenchQueryDictCol(b, true)
	sel := make([]uint16, 0, columnbatch.MaxBatchRows)
	target := []byte("eu-west-1")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sel = filterBytesCmp(Gt, col, target, nil, sel)
	}
	benchQuerySelSink = sel
}

func BenchmarkFilterColumnarIn_Dict_4096(b *testing.B) {
	col := makeBenchQueryDictCol(b, true)
	sel := make([]uint16, 0, columnbatch.MaxBatchRows)
	lits := []scalar{
		{kind: kindString, sval: "us-east-1"},
		{kind: kindString, sval: "eu-central-1"},
		{kind: kindString, sval: "ap-northeast-1"},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var ok bool
		sel, ok = filterColumnarIn(col, lits, nil, sel)
		if !ok {
			b.Fatal("filterColumnarIn failed")
		}
	}
	benchQuerySelSink = sel
}

func BenchmarkFilterBoolCol_4096(b *testing.B) {
	for _, withNulls := range []bool{false, true} {
		name := "no_nulls"
		if withNulls {
			name = "with_nulls"
		}
		b.Run(name, func(b *testing.B) {
			var col columnbatch.Column
			col.Init(columnbatch.ColSpec{Name: "active", Type: columnbatch.TypeBool})
			for i := 0; i < columnbatch.MaxBatchRows; i++ {
				if withNulls && i%17 == 0 {
					col.AppendNull()
				} else {
					col.AppendBool(i%5 == 0)
				}
			}
			sel := make([]uint16, 0, columnbatch.MaxBatchRows)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				sel = filterBoolCol(&col, true, nil, sel)
			}
			benchQuerySelSink = sel
		})
	}
}
