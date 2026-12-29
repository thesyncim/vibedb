package query

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	exprjit "github.com/thesyncim/vibeexpr"
)

func buildTestBytesColumn(rows int, vals []string, nullEvery int, withDict bool) *columnbatch.Column {
	col := &columnbatch.Column{Name: "s", Type: columnbatch.TypeBytes}
	col.Init(columnbatch.ColSpec{Name: "s", Type: columnbatch.TypeBytes})
	col.Rows = rows
	col.Nulls = make([]uint64, columnbatch.NullWords(rows))
	if withDict {
		dict := make(map[string]uint32)
		for r := range rows {
			if nullEvery > 0 && r%nullEvery == 0 {
				col.SetNull(r)
				col.DictCodes = append(col.DictCodes, 0)
				continue
			}
			s := vals[r%len(vals)]
			code, ok := dict[s]
			if !ok {
				code = uint32(len(col.DictRefs))
				off := len(col.Arena)
				col.Arena = append(col.Arena, s...)
				col.DictRefs = append(col.DictRefs, columnbatch.PackRef(off, len(s)))
				dict[s] = code
			}
			col.DictCodes = append(col.DictCodes, code)
		}
		return col
	}
	for r := range rows {
		if nullEvery > 0 && r%nullEvery == 0 {
			col.SetNull(r)
			col.Refs = append(col.Refs, columnbatch.PackRef(0, 0))
			continue
		}
		s := vals[r%len(vals)]
		off := len(col.Arena)
		col.Arena = append(col.Arena, s...)
		col.Refs = append(col.Refs, columnbatch.PackRef(off, len(s)))
	}
	return col
}

func TestStrView16ColumnFilterParity(t *testing.T) {
	vals := []string{
		"", "a", "abc", "hello", "hello-world!", "hello-world!-extended-value",
		"zebra-inline", "zebra-out-of-line-long-string-payload", "café", "prefix_123456789",
	}
	col := buildTestBytesColumn(513, vals, 7, false)
	targets := []string{"", "abc", "hello-world!", "hello-world!-extended-value", "prefix_", "zzz"}
	ops := []exprjit.StrView16Op{
		exprjit.StrOpEq, exprjit.StrOpNe, exprjit.StrOpLt,
		exprjit.StrOpLe, exprjit.StrOpGt, exprjit.StrOpGe, exprjit.StrOpPrefix,
	}

	var out []uint32
	for _, op := range ops {
		for _, target := range targets {
			got, ok, err := FilterStrView16Column(col, op, []byte(target), out)
			if err != nil || !ok {
				t.Fatalf("op=%v target=%q: ok=%v err=%v", op, target, ok, err)
			}
			out = got
			var want []uint32
			tb := []byte(target)
			for r := range col.Rows {
				if col.IsNull(r) {
					continue
				}
				rb := col.Bytes(r)
				var match bool
				switch op {
				case exprjit.StrOpEq:
					match = bytes.Equal(rb, tb)
				case exprjit.StrOpNe:
					match = !bytes.Equal(rb, tb)
				case exprjit.StrOpLt:
					match = bytes.Compare(rb, tb) < 0
				case exprjit.StrOpLe:
					match = bytes.Compare(rb, tb) <= 0
				case exprjit.StrOpGt:
					match = bytes.Compare(rb, tb) > 0
				case exprjit.StrOpGe:
					match = bytes.Compare(rb, tb) >= 0
				case exprjit.StrOpPrefix:
					match = bytes.HasPrefix(rb, tb)
				}
				if match {
					want = append(want, uint32(r))
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("op=%v target=%q: got %d matches, want %d", op, target, len(got), len(want))
			}
		}
	}

	// Verify evalResidualBatch routes through StrView16 with exact parity.
	b := &columnbatch.Batch{Rows: col.Rows, Cols: []columnbatch.Column{*col}}
	preds := []CompressedPredicate{{Kind: PredBytesLike, Col: 0, Pattern: "prefix_%"}}
	gotRes := evalResidualBatch(nil, b, 0, col.Rows, nil, []int{0}, preds)
	var wantRes []uint32
	for r := range col.Rows {
		if evalResidualRow(b, r, []int{0}, preds) {
			wantRes = append(wantRes, uint32(r))
		}
	}
	if !slices.Equal(gotRes, wantRes) {
		t.Fatalf("evalResidualBatch mismatch: got %v want %v", gotRes, wantRes)
	}
}

func TestInt128ColumnFilterAndAggParity(t *testing.T) {
	const n = 512
	vals := make([]exprjit.Int128, n)
	nulls := make([]uint64, columnbatch.NullWords(n))
	for r := range n {
		if r%11 == 0 {
			nulls[r>>6] |= uint64(1) << (uint(r) & 63)
			continue
		}
		vals[r] = exprjit.Int128FromU128(uint64(int64(r%17-8)), uint64(r*1000))
	}
	lo := exprjit.Int128FromU128(uint64(^uint64(2)), 0)
	hi := exprjit.Int128FromU128(3, 50000)

	out := make([]uint32, n)
	var res exprjit.Int128Result
	if err := EvalInt128Column(exprjit.Int128Query{Op: exprjit.Int128OpBetween, Sink: exprjit.SinkFilterIndices}, vals, nulls, lo, hi, out, nil, &res); err != nil {
		t.Fatalf("EvalInt128Column filter: %v", err)
	}
	var want []uint32
	var wantSum exprjit.Int128
	for r := range n {
		if (nulls[r>>6]>>(uint(r)&63))&1 != 0 {
			continue
		}
		if vals[r].CmpSigned(lo) >= 0 && vals[r].CmpSigned(hi) <= 0 {
			want = append(want, uint32(r))
			wantSum = wantSum.Add(vals[r])
		}
	}
	if !slices.Equal(out[:res.Count], want) {
		t.Fatalf("Int128 filter mismatch: got %d want %d", res.Count, len(want))
	}

	var aggRes exprjit.Int128Result
	if err := EvalInt128Column(exprjit.Int128Query{Op: exprjit.Int128OpBetween, Sink: exprjit.SinkSumI64}, vals, nulls, lo, hi, nil, nil, &aggRes); err != nil {
		t.Fatalf("EvalInt128Column sum: %v", err)
	}
	if aggRes.Count != uint64(len(want)) || aggRes.Sum != wantSum {
		t.Fatalf("Int128 sum mismatch: got (%d, %+v) want (%d, %+v)", aggRes.Count, aggRes.Sum, len(want), wantSum)
	}
}

func TestStarJoinFusionParity(t *testing.T) {
	const factRows = 2048
	dims := make([]StarJoinDimSpec, 4)
	dimSets := make([]map[int64]int64, 4)
	for s := range 4 {
		dimSets[s] = make(map[int64]int64)
		keys := make([]int64, 0, 128)
		vals := make([]int64, 0, 128)
		for k := range 128 {
			key := int64(k*(s+2) + 1)
			val := int64((s + 1) * (k + 10))
			keys = append(keys, key)
			vals = append(vals, val)
			dimSets[s][key] = val
		}
		dims[s] = StarJoinDimSpec{Keys: keys, Vals: vals}
	}

	fkCols := make([][]int64, 4)
	fkNulls := make([][]uint64, 4)
	for s := range 4 {
		fkCols[s] = make([]int64, factRows)
		fkNulls[s] = make([]uint64, columnbatch.NullWords(factRows))
		for r := range factRows {
			if r%37 == s {
				fkNulls[s][r>>6] |= uint64(1) << (uint(r) & 63)
				continue
			}
			fkCols[s][r] = int64((r*7 + s*13) % 400)
		}
	}

	plan, ok := BuildStarJoinPlan(dims, 2)
	if !ok {
		t.Fatal("BuildStarJoinPlan failed")
	}

	var wantIdx []uint32
	var wantSum int64
	for r := range factRows {
		match := true
		for s := range 4 {
			if (fkNulls[s][r>>6]>>(uint(r)&63))&1 != 0 {
				match = false
				break
			}
			if _, ok := dimSets[s][fkCols[s][r]]; !ok {
				match = false
				break
			}
		}
		if match {
			wantIdx = append(wantIdx, uint32(r))
			wantSum += dimSets[2][fkCols[2][r]]
		}
	}

	gotIdx, err := plan.Filter(fkCols, fkNulls, nil)
	if err != nil {
		t.Fatalf("Filter: %v", err)
	}
	if !slices.Equal(gotIdx, wantIdx) {
		t.Fatalf("Filter mismatch: got %d want %d", len(gotIdx), len(wantIdx))
	}
	gotCnt, err := plan.Count(fkCols, fkNulls)
	if err != nil || gotCnt != uint64(len(wantIdx)) {
		t.Fatalf("Count mismatch: got %d want %d err=%v", gotCnt, len(wantIdx), err)
	}
	sumCnt, gotSum, err := plan.SumPayload(fkCols, fkNulls)
	if err != nil || sumCnt != uint64(len(wantIdx)) || gotSum != wantSum {
		t.Fatalf("SumPayload mismatch: got (%d,%d) want (%d,%d) err=%v", sumCnt, gotSum, len(wantIdx), wantSum, err)
	}
}

func TestALPZeroDecompFilterParity(t *testing.T) {
	const rows = 1024
	var wb columnbatch.WideBatch
	wb.ResetSchema(columnbatch.ColSpec{Name: "v", Type: columnbatch.TypeFloat64})
	col := &wb.Cols[0]
	for r := range rows {
		if r%19 == 0 {
			col.AppendWideNull()
			continue
		}
		if r%101 == 0 {
			// Inject exact raw exception values (including non-quantizable/NaN).
			col.AppendWideFloat64(math.Pi * float64(r))
			continue
		}
		// Exact integer multiples of 10^0 => fac >= exp (10^0 or 10^1) so OpColRefALP engages!
		col.AppendWideFloat64(float64((r%200)-100) * 10.0)
	}
	wb.Rows = rows

	stripe, err := columnbatch.EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	var vs columnbatch.VerifiedStripe
	if err := columnbatch.OpenVerifiedStripe(stripe, &vs); err != nil {
		t.Fatalf("OpenVerifiedStripe: %v", err)
	}
	if vs.ColEncoding(0) != columnbatch.EncALP {
		t.Fatalf("expected EncALP, got %v", vs.ColEncoding(0))
	}

	var sc columnbatch.CompressedOpScratch
	var dst []uint32
	for _, tc := range []struct {
		lo, hi             float64
		hasLo, hasHi       bool
		strictLo, strictHi bool
	}{
		{-500, 500, true, true, false, false},
		{-500, 500, true, true, true, true},
		{200, 0, true, false, false, false},
		{0, -300, false, true, true, true},
	} {
		got, handled := tryFilterStripeALPZeroDecomp(stripe, rows, 0, tc.lo, tc.hi, tc.hasLo, tc.hasHi, tc.strictLo, tc.strictHi, dst)
		if !handled {
			t.Fatalf("expected OpColRefALP handled=true for %+v", tc)
		}
		dst = got
		var want []uint32
		for r := range rows {
			if col.IsNull(r) {
				continue
			}
			v := col.F64[r]
			if math.IsNaN(v) {
				continue
			}
			if tc.hasLo && (v < tc.lo || (tc.strictLo && v == tc.lo)) {
				continue
			}
			if tc.hasHi && (v > tc.hi || (tc.strictHi && v == tc.hi)) {
				continue
			}
			want = append(want, uint32(r))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("ALP mismatch for %+v: got %d want %d", tc, len(got), len(want))
		}
		// Cross-check inclusive bounds against vibecodec FilterFloat64Range.
		if !tc.strictLo && !tc.strictHi {
			ref, ok, err := vs.FilterFloat64Range(0, tc.lo, tc.hi, tc.hasLo, tc.hasHi, nil, &sc)
			if err != nil || !ok || !slices.Equal(got, ref) {
				t.Fatalf("ALP vs FilterFloat64Range mismatch: ok=%v err=%v", ok, err)
			}
		}
	}
}

func TestRewriteDictPredicateParity(t *testing.T) {
	// Test both <= 64 (OpInBitset64) and > 64 (OpBitsetLookup bitmap) dictionaries.
	for _, dictSize := range []int{12, 96} {
		t.Run(fmt.Sprintf("dict=%d", dictSize), func(t *testing.T) {
			dict := make([]string, dictSize)
			for i := range dictSize {
				dict[i] = fmt.Sprintf("grp-%03d-val", i)
			}
			col := buildTestBytesColumn(640, dict, 13, true)
			inSet := []string{dict[1], dict[5], dict[dictSize-1]}
			cases := []struct {
				kind   exprjit.DictPredKind
				target string
				set    []string
			}{
				{exprjit.DictPredEq, dict[3], nil},
				{exprjit.DictPredNotEq, dict[3], nil},
				{exprjit.DictPredPrefix, "grp-00", nil},
				{exprjit.DictPredIn, "", inSet},
			}
			var out []uint32
			for _, tc := range cases {
				got, ok, err := EvalDictPredicateJIT(col, tc.kind, tc.target, tc.set, out)
				if err != nil || !ok {
					t.Fatalf("kind=%v: ok=%v err=%v", tc.kind, ok, err)
				}
				out = got
				var want []uint32
				for r := range col.Rows {
					if col.IsNull(r) {
						continue
					}
					s := string(col.DictBytes(col.DictCodes[r]))
					var m bool
					switch tc.kind {
					case exprjit.DictPredEq:
						m = s == tc.target
					case exprjit.DictPredNotEq:
						m = s != tc.target
					case exprjit.DictPredPrefix:
						m = strings.HasPrefix(s, tc.target)
					case exprjit.DictPredIn:
						m = slices.Contains(tc.set, s)
					}
					if m {
						want = append(want, uint32(r))
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("dict=%d kind=%v mismatch: got %d want %d", dictSize, tc.kind, len(got), len(want))
				}
			}
		})
	}
}

func TestEddiesMultiConjunctAggParity(t *testing.T) {
	const n = 4096
	c0 := make([]int64, n)
	c1 := make([]int64, n)
	c2 := make([]float64, n)
	var want uint64
	for r := range n {
		c0[r] = int64(r % 10)
		c1[r] = int64(r % 100)
		c2[r] = float64(r % 50)
		if c0[r] >= 2 && c1[r] == 7 && c2[r] < 25 {
			want++
		}
	}
	conjuncts := []exprjit.EddiesConjunct{
		{Nodes: []exprjit.Node{exprjit.ColRef(0), exprjit.ConstI64(2), exprjit.Binary(exprjit.OpGe, 0, 1)}, Root: 2},
		{Nodes: []exprjit.Node{exprjit.ColRef(1), exprjit.ConstI64(7), exprjit.Binary(exprjit.OpEq, 0, 1)}, Root: 2},
		{Nodes: []exprjit.Node{exprjit.F64ColRef(2), exprjit.F64Const(25), exprjit.Binary(exprjit.OpF64Lt, 0, 1)}, Root: 2},
	}
	aggProg := &exprjit.Program{
		NumCols:    3,
		FilterNode: -1,
		ValueNode:  -1,
		GroupCol:   -1,
		GroupCol2:  -1,
		Sink:       exprjit.SinkCount,
	}
	var in exprjit.EvalInput
	in.RowCount = n
	in.Cols[0] = c0
	in.Cols[1] = c1
	in.F64Cols[2] = c2

	var res exprjit.EvalResult
	for range 8 {
		if err := EvalEddiesMultiConjunctAgg(conjuncts, aggProg, &in, &res); err != nil {
			t.Fatalf("EvalEddiesMultiConjunctAgg: %v", err)
		}
		if res.Count != want {
			t.Fatalf("Eddies count=%d want=%d", res.Count, want)
		}
	}
}

func BenchmarkStarJoinFusion(b *testing.B) {
	const factRows = 16384
	dims := make([]StarJoinDimSpec, 3)
	for s := range 3 {
		keys := make([]int64, 256)
		vals := make([]int64, 256)
		for k := range 256 {
			keys[k] = int64(k*4 + 1)
			vals[k] = int64(k + 1)
		}
		dims[s] = StarJoinDimSpec{Keys: keys, Vals: vals}
	}
	fkCols := make([][]int64, 3)
	for s := range 3 {
		fkCols[s] = make([]int64, factRows)
		for r := range factRows {
			fkCols[s][r] = int64((r*7 + s*11) % 2048)
		}
	}
	plan, ok := BuildStarJoinPlan(dims, 1)
	if !ok {
		b.Fatal("BuildStarJoinPlan failed")
	}
	b.Run("3dim_bloom_hash_sum", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, _, err := plan.SumPayload(fkCols, nil); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(factRows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}

func BenchmarkStrView16Filter(b *testing.B) {
	vals := []string{"alpha", "beta-inline!", "gamma-out-of-line-long-text", "prefix_match_123456"}
	col := buildTestBytesColumn(4096, vals, 0, false)
	target := []byte("prefix_")
	out := make([]uint32, col.Rows)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, ok, err := FilterStrView16Column(col, exprjit.StrOpPrefix, target, out); err != nil || !ok {
			b.Fatalf("ok=%v err=%v", ok, err)
		}
	}
	b.ReportMetric(float64(col.Rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkALPZeroDecompFilter(b *testing.B) {
	const rows = 4096
	var wb columnbatch.WideBatch
	wb.ResetSchema(columnbatch.ColSpec{Name: "v", Type: columnbatch.TypeFloat64})
	for r := range rows {
		wb.Cols[0].AppendWideFloat64(float64((r%200)-100) * 10.0)
	}
	wb.Rows = rows
	stripe, err := columnbatch.EncodeWideStripe(nil, &wb)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]uint32, rows)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, ok := tryFilterStripeALPZeroDecomp(stripe, rows, 0, -200, 200, true, true, false, false, dst); !ok {
			b.Fatal("ALP zero-decomp declined")
		}
	}
	b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}
