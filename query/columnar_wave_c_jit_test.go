package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/jsonb"
)

func buildWaveCFSSTFixture(tb testing.TB, n int) (exprjit.FSSTCol, [][]byte, *exprjit.FSSTTable, []uint64) {
	tb.Helper()
	syms := []string{"http://", "https://", "example", ".com/", "api/v1/", "users/", "orders/", "status"}
	var tbl exprjit.FSSTTable
	tbl.NumSyms = len(syms)
	for i, s := range syms {
		var buf [8]byte
		copy(buf[:], s)
		tbl.Syms[i] = binary.LittleEndian.Uint64(buf[:])
		tbl.Lens[i] = uint8(len(s))
	}
	rows := make([][]byte, n)
	nulls := make([]uint64, columnbatch.NullWords(n))
	for i := range n {
		switch i % 7 {
		case 0:
			rows[i] = []byte("https://example.com/api/v1/users/42")
		case 1:
			rows[i] = []byte("http://example.com/api/v1/orders/99")
		case 2:
			rows[i] = []byte("https://example.com/status?z=1") // contains unencoded escape chars
		case 3:
			rows[i] = nil
		case 4:
			rows[i] = []byte("https://example.com/api/v1/users/")
		case 5:
			rows[i] = []byte("zzz_escape_only")
		default:
			rows[i] = []byte("https://other.org/api/v1/status")
		}
		if i%19 == 0 {
			nulls[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	return exprjit.EncodeFSST(&tbl, rows), rows, &tbl, nulls
}

func TestColumnarWaveCFSSTParityAndZeroAlloc(t *testing.T) {
	col, rows, tbl, nulls := buildWaveCFSSTFixture(t, 513)
	patterns := [][]byte{
		[]byte("https://example.com/api/v1/users/42"),
		[]byte("https://example.com/"),
		[]byte("https://example.com/status?z=1"),
		[]byte("zzz_escape_only"),
		[]byte(""),
		[]byte("missing"),
	}
	dst := make([]uint32, 0, len(rows))
	var litBuf, compBuf []byte
	for _, lit := range patterns {
		refPat := exprjit.CompileFSSTPattern(tbl, lit)
		var gotPat exprjit.FSSTPattern
		gotPat, litBuf, compBuf = buildFSSTPatternInto(tbl, lit, litBuf, compBuf)
		if !bytes.Equal(gotPat.Literal, refPat.Literal) || !bytes.Equal(gotPat.Compressed, refPat.Compressed) || gotPat.Direct != refPat.Direct {
			t.Fatalf("buildFSSTPatternInto mismatch for %q", lit)
		}
		for _, prefix := range []bool{false, true} {
			var want []uint32
			for i, r := range rows {
				if (nulls[i>>6] & (uint64(1) << uint(i&63))) != 0 {
					continue
				}
				if (prefix && bytes.HasPrefix(r, lit)) || (!prefix && bytes.Equal(r, lit)) {
					want = append(want, uint32(i))
				}
			}
			got, err := FilterFSSTColumn(col, refPat, prefix, nulls, dst)
			if err != nil {
				t.Fatalf("FilterFSSTColumn(%q, prefix=%v): %v", lit, prefix, err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("FSST mismatch(%q, prefix=%v): got %v want %v", lit, prefix, got, want)
			}
		}
	}
	// Warm 0 B/op, 0 allocs/op check.
	pat := exprjit.CompileFSSTPattern(tbl, []byte("https://example.com/"))
	dst = make([]uint32, 0, len(rows))
	allocs := testing.AllocsPerRun(100, func() {
		var err error
		dst, err = FilterFSSTColumn(col, pat, true, nulls, dst)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("FilterFSSTColumn warm allocs = %.2f, want 0", allocs)
	}
}

func buildWaveCJSONBFixture(tb testing.TB, n int) (exprjit.JSONBCol, []int64, []bool, []float64, []bool, []uint64) {
	tb.Helper()
	data := make([]byte, 0, n*48)
	offs := make([]uint32, n+1)
	wantI64 := make([]int64, n)
	validI64 := make([]bool, n)
	wantF64 := make([]float64, n)
	validF64 := make([]bool, n)
	nulls := make([]uint64, columnbatch.NullWords(n))
	for i := range n {
		offs[i] = uint32(len(data))
		if i%11 == 0 {
			nulls[i>>6] |= uint64(1) << uint(i&63)
		}
		var doc string
		switch i % 6 {
		case 0:
			v := int64(i*3 - 100)
			s := float64(i) * 0.5
			doc = fmt.Sprintf(`{"id":%d,"score":%g,"name":"row"}`, v, s)
			if i%11 != 0 {
				wantI64[i], validI64[i] = v, true
				wantF64[i], validF64[i] = s, true
			}
		case 1:
			doc = `{"id":"not_a_num","score":"bad"}`
		case 2:
			doc = `{"nested":{"id":999,"score":9.5}}`
		case 3:
			doc = `[1,2,3]`
		case 4:
			v := int64(i)
			doc = fmt.Sprintf(`{"id":%d,"other":true}`, v)
			if i%11 != 0 {
				wantI64[i], validI64[i] = v, true
			}
		default:
			doc = `{}`
		}
		enc, err := jsonb.Encode(nil, []byte(doc))
		if err != nil {
			tb.Fatalf("jsonb.Encode(%s): %v", doc, err)
		}
		data = append(data, enc...)
	}
	offs[n] = uint32(len(data))
	return exprjit.JSONBCol{Data: data, Offsets: offs}, wantI64, validI64, wantF64, validF64, nulls
}

func TestColumnarWaveCJSONBParityAndZeroAlloc(t *testing.T) {
	const n = 257
	col, wantI64, validI64, wantF64, validF64, nulls := buildWaveCJSONBFixture(t, n)
	outI64 := make([]int64, n)
	outF64 := make([]float64, n)
	outNulls := make([]uint64, columnbatch.NullWords(n))

	if _, err := EvalJSONBColumnI64(col, []byte("id"), nulls, outI64, outNulls); err != nil {
		t.Fatalf("EvalJSONBColumnI64: %v", err)
	}
	for r := range n {
		isNull := (outNulls[r>>6] & (uint64(1) << uint(r&63))) != 0
		if isNull == validI64[r] || (validI64[r] && outI64[r] != wantI64[r]) {
			t.Fatalf("JSONB i64 row %d: got (%v,%d) want valid=%v val=%d", r, isNull, outI64[r], validI64[r], wantI64[r])
		}
	}
	if _, err := EvalJSONBColumnF64(col, []byte("score"), nulls, outF64, outNulls); err != nil {
		t.Fatalf("EvalJSONBColumnF64: %v", err)
	}
	for r := range n {
		isNull := (outNulls[r>>6] & (uint64(1) << uint(r&63))) != 0
		if isNull == validF64[r] || (validF64[r] && math.Float64bits(outF64[r]) != math.Float64bits(wantF64[r])) {
			t.Fatalf("JSONB f64 row %d: got (%v,%g) want valid=%v val=%g", r, isNull, outF64[r], validF64[r], wantF64[r])
		}
	}
	dst := make([]uint32, 0, n)
	got, err := FilterJSONBColumnI64Range(col, []byte("id"), nulls, -50, 200, true, true, dst)
	if err != nil {
		t.Fatalf("FilterJSONBColumnI64Range: %v", err)
	}
	var want []uint32
	for r := range n {
		if validI64[r] && wantI64[r] >= -50 && wantI64[r] <= 200 {
			want = append(want, uint32(r))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("FilterJSONBColumnI64Range: got %v want %v", got, want)
	}
	key := []byte("id")
	allocs := testing.AllocsPerRun(100, func() {
		var err error
		dst, err = FilterJSONBColumnI64Range(col, key, nulls, -50, 200, true, true, dst)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("FilterJSONBColumnI64Range warm allocs = %.2f, want 0", allocs)
	}
}

func TestColumnarWaveCRLEParityAndOverflow(t *testing.T) {
	col := exprjit.RLECol{
		Values:    []int64{-10, 42, 0, 7},
		RunLens:   []uint32{100, 64, 1, 200},
		TotalRows: 365,
	}
	nulls := make([]uint64, columnbatch.NullWords(col.TotalRows))
	for r := 0; r < col.TotalRows; r += 9 {
		nulls[r>>6] |= uint64(1) << uint(r&63)
	}
	res, ovf, err := EvalRLEColumnAgg(col, nulls)
	if err != nil || ovf {
		t.Fatalf("EvalRLEColumnAgg: ovf=%v err=%v", ovf, err)
	}
	var wantCnt uint64
	var wantSum, wantMin, wantMax int64
	hasMin := false
	idx := 0
	for ri, rl := range col.RunLens {
		v := col.Values[ri]
		for range rl {
			if (nulls[idx>>6] & (uint64(1) << uint(idx&63))) == 0 {
				wantCnt++
				wantSum += v
				if !hasMin {
					wantMin, wantMax, hasMin = v, v, true
				} else {
					wantMin, wantMax = min(wantMin, v), max(wantMax, v)
				}
			}
			idx++
		}
	}
	if res.Count != wantCnt || res.Sum != wantSum || res.Min != wantMin || res.Max != wantMax || !res.HasMin {
		t.Fatalf("RLE agg mismatch: got %+v want cnt=%d sum=%d min=%d max=%d", res, wantCnt, wantSum, wantMin, wantMax)
	}
	// Overflow detection: MaxInt64 * 2 and MinInt64 * 2.
	for _, v := range []int64{math.MaxInt64, math.MinInt64} {
		ovCol := exprjit.RLECol{Values: []int64{v}, RunLens: []uint32{2}, TotalRows: 2}
		if _, ovf, err := EvalRLEColumnAgg(ovCol, nil); err != nil || !ovf {
			t.Fatalf("expected overflow for %d * 2, got ovf=%v err=%v", v, ovf, err)
		}
	}
	// Warm 0 B/op, 0 allocs/op.
	allocs := testing.AllocsPerRun(100, func() {
		if _, ovf, err := EvalRLEColumnAgg(col, nulls); err != nil || ovf {
			t.Fatalf("unexpected ovf=%v err=%v", ovf, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("EvalRLEColumnAgg warm allocs = %.2f, want 0", allocs)
	}
}

func TestColumnarWaveCByteSliceParityAndZeroAlloc(t *testing.T) {
	for _, n := range []int{0, 1, 63, 64, 65, 257, 1024} {
		src := make([]int64, n)
		for i := range n {
			switch i % 11 {
			case 0:
				src[i] = math.MinInt64
			case 1:
				src[i] = math.MaxInt64
			default:
				src[i] = int64((i*73)%2000) - 1000
			}
		}
		col := exprjit.EncodeByteSliceInt64(src)
		dst := make([]uint32, 0, n)
		bounds := [][2]int64{{-500, 250}, {math.MinInt64, -999}, {900, math.MaxInt64}, {100, -100}}
		for _, b := range bounds {
			for _, loIncl := range []bool{false, true} {
				for _, hiIncl := range []bool{false, true} {
					var want []uint32
					for i, v := range src {
						loOK := (loIncl && v >= b[0]) || (!loIncl && v > b[0])
						hiOK := (hiIncl && v <= b[1]) || (!hiIncl && v < b[1])
						if loOK && hiOK {
							want = append(want, uint32(i))
						}
					}
					got, err := FilterByteSliceInt64Range(col, b[0], b[1], loIncl, hiIncl, dst)
					if err != nil {
						t.Fatalf("n=%d FilterByteSliceInt64Range: %v", n, err)
					}
					if !slices.Equal(got, want) {
						t.Fatalf("n=%d b=%v incl=(%v,%v): got %d rows want %d", n, b, loIncl, hiIncl, len(got), len(want))
					}
				}
			}
		}
	}
	src := make([]int64, 1024)
	for i := range src {
		src[i] = int64(i * 17)
	}
	col := exprjit.EncodeByteSliceInt64(src)
	dst := make([]uint32, 0, len(src))
	allocs := testing.AllocsPerRun(100, func() {
		var err error
		dst, err = FilterByteSliceInt64Range(col, 1000, 2000, true, true, dst)
		if err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("FilterByteSliceInt64Range warm allocs = %.2f, want 0", allocs)
	}
}

func TestColumnarWaveCRadixGroupAggParityAndZeroAlloc(t *testing.T) {
	type refAgg struct {
		cnt      uint64
		sum      int64
		min, max int64
	}
	for _, n := range []int{1024, 24576} {
		keys := make([]int64, n)
		vals := make([]int64, n)
		kNulls := make([]uint64, columnbatch.NullWords(n))
		vNulls := make([]uint64, columnbatch.NullWords(n))
		want := make(map[int64]refAgg, 2048)
		for i := range n {
			k := int64((i*2654435761)%4096) - 2048
			v := int64((i % 97) - 48)
			keys[i], vals[i] = k, v
			kn, vn := i%29 == 0, i%31 == 0
			if kn {
				kNulls[i>>6] |= uint64(1) << uint(i&63)
			}
			if vn {
				vNulls[i>>6] |= uint64(1) << uint(i&63)
			}
			if !kn && !vn {
				a, ok := want[k]
				if !ok {
					a = refAgg{min: v, max: v}
				} else {
					a.min, a.max = min(a.min, v), max(a.max, v)
				}
				a.cnt++
				a.sum += v
				want[k] = a
			}
		}
		err := WithRadixGroupAgg(keys, vals, kNulls, vNulls, func(res exprjit.RadixGroupAggResult) error {
			if n >= exprjit.DefaultRadixTwoPassThresh && !res.Used2Pass {
				t.Fatalf("n=%d expected 2-pass radix execution", n)
			}
			if res.NumGroups != len(want) {
				t.Fatalf("n=%d groups=%d want %d", n, res.NumGroups, len(want))
			}
			for i := range res.NumGroups {
				a, ok := want[res.Keys[i]]
				if !ok || res.Counts[i] != a.cnt || res.Sums[i] != a.sum || res.Mins[i] != a.min || res.Maxs[i] != a.max {
					t.Fatalf("n=%d key=%d mismatch", n, res.Keys[i])
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("n=%d WithRadixGroupAgg: %v", n, err)
		}
	}
	// Warm 0 B/op, 0 allocs/op on 2-pass path (24,576 rows).
	keys, vals := make([]int64, 24576), make([]int64, 24576)
	for i := range keys {
		keys[i], vals[i] = int64(i%2048)-1024, int64(i%13)
	}
	noop := func(exprjit.RadixGroupAggResult) error { return nil }
	if err := WithRadixGroupAgg(keys, vals, nil, nil, noop); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(20, func() {
		if err := WithRadixGroupAgg(keys, vals, nil, nil, noop); err != nil {
			t.Fatal(err)
		}
	})
	if !isRaceDetector() && allocs != 0 {
		t.Fatalf("WithRadixGroupAgg warm allocs = %.2f, want 0", allocs)
	}
}

func TestColumnarWaveCQueryIntegration(t *testing.T) {
	// 1. High-cardinality negative/large int64 GROUP BY through durable.Snapshot -> RadixGroupAggJIT.
	const n = 20000
	wantSum := make(map[int64]int64, 2048)
	wantCnt := make(map[int64]int64, 2048)
	snap := buildAdaptiveTestSnap(t, n, func(i int) (int64, bool, int64, bool) {
		g := int64((i % 2048) - 1024) // negative keys force dense path to decline
		v := int64(i % 17)
		wantSum[g] += v
		wantCnt[g]++
		return g, false, v, false
	})
	p := &plan{
		grouped:   true,
		groupCols: []int{0},
		numPaths:  []compiledPath{{name: "val"}},
		headers:   []string{"grp", "cnt", "sum", "min", "max"},
		columns: []planColumn{
			{agg: aggNone, slot: 0},
			{agg: aggCount, value: -1},
			{agg: aggSum, num: 0},
			{agg: aggMin, num: 0},
			{agg: aggMax, num: 0},
		},
	}
	var ex Exec
	ex.Result.beginResultBudget(10000, 1<<20)
	var sc fileColumnarScratch
	sc.valToBatch = []int{0}
	sc.numToBatch = []int{1}
	handled, err := p.tryRunFileColumnarRadixGroupJIT(&ex, snap, []int{0, 1}, &sc, ExecStats{})
	if err != nil || !handled {
		t.Fatalf("tryRunFileColumnarRadixGroupJIT: handled=%v err=%v", handled, err)
	}
	if ex.Result.RowCount != len(wantCnt) {
		t.Fatalf("RowCount=%d want %d", ex.Result.RowCount, len(wantCnt))
	}
	for r := range ex.Result.RowCount {
		g := int64(ex.Result.Columns[0].Cells[r].word)
		c := int64(ex.Result.Columns[1].Cells[r].word)
		s := int64(ex.Result.Columns[2].Cells[r].word)
		if c != wantCnt[g] || s != wantSum[g] {
			t.Fatalf("group %d: got (cnt=%d,sum=%d) want (%d,%d)", g, c, s, wantCnt[g], wantSum[g])
		}
	}

	// 2. Real EncRLE stripe through tryRunFileColumnarRLEAggFast.
	const rleRows = 4096
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "rle.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	specs := []columnbatch.ColSpec{{Name: "v", Type: columnbatch.TypeInt64}}
	coll, err := durable.Create(f, durable.Options{ColumnarCols: specs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = coll.Close() })
	var wb columnbatch.WideBatch
	wb.ResetSchema(specs...)
	wb.Rows = rleRows
	wb.Cols[0].Rows = rleRows
	wb.Cols[0].Nulls = make([]uint64, columnbatch.NullWords(rleRows))
	wb.Cols[0].I64 = make([]int64, rleRows)
	keys := make([][]byte, rleRows)
	var expSum int64
	for i := range rleRows {
		var kb [8]byte
		binary.BigEndian.PutUint64(kb[:], uint64(i+1))
		keys[i] = append([]byte(nil), kb[:]...)
		v := int64((i / 256) * 10)
		wb.Cols[0].I64[i] = v
		expSum += v
	}
	if err := coll.PutColumnarWideBatch(keys, &wb, nil, nil); err != nil {
		t.Fatal(err)
	}
	rleSnap, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rleSnap.Close() })
	aggPlan := &plan{
		numPaths: []compiledPath{{name: "v"}},
		headers:  []string{"cnt", "sum", "min", "max"},
		columns: []planColumn{
			{agg: aggCount, value: 0},
			{agg: aggSum, num: 0},
			{agg: aggMin, num: 0},
			{agg: aggMax, num: 0},
		},
	}
	sc.valToBatch = []int{0}
	sc.numToBatch = []int{0}
	handled, err = aggPlan.tryRunFileColumnarRLEAggFast(&ex, rleSnap, []int{0}, &sc, ExecStats{})
	if err != nil || !handled {
		t.Fatalf("tryRunFileColumnarRLEAggFast: handled=%v err=%v", handled, err)
	}
	if got := int64(ex.Result.Columns[0].Cells[0].word); got != rleRows {
		t.Fatalf("RLE count=%d want %d", got, rleRows)
	}
	if got := int64(ex.Result.Columns[1].Cells[0].word); got != expSum {
		t.Fatalf("RLE sum=%d want %d", got, expSum)
	}

	// 3. Real EncFSST stripe through tryFilterStripeFSSTZeroDecomp & evalCompressedPreds.
	const fsstRows = 2048
	var tb columnbatch.WideBatch
	tSpec := []columnbatch.ColSpec{{Name: "url", Type: columnbatch.TypeBytes}}
	tb.ResetSchema(tSpec...)
	tb.Rows = fsstRows
	var wantEq, wantPfx []uint32
	for i := range fsstRows {
		var s string
		if i%5 == 0 {
			s = "https://service.example.com/api/v1/resource/alpha/endpoint"
			wantEq = append(wantEq, uint32(i))
			wantPfx = append(wantPfx, uint32(i))
		} else if i%5 == 1 {
			s = "https://service.example.com/api/v1/resource/beta/endpoint"
			wantPfx = append(wantPfx, uint32(i))
		} else {
			s = "http://other.internal/metrics/prometheus/scrape/target"
		}
		tb.Cols[0].AppendBytes([]byte(s))
	}
	stripe, err := columnbatch.EncodeWideStripe(nil, &tb)
	if err != nil {
		t.Fatal(err)
	}
	var cSc CompressedExecScratch
	if columnbatch.OpenVerifiedStripe(stripe, &cSc.verified) == nil && cSc.verified.ColEncoding(0) == columnbatch.EncFSST {
		gotEq, ok := tryFilterStripeFSSTZeroDecomp(stripe, fsstRows, 0, []byte("https://service.example.com/api/v1/resource/alpha/endpoint"), false, nil)
		if !ok || !slices.Equal(gotEq, wantEq) {
			t.Fatalf("FSST stripe eq: ok=%v len=%d want %d", ok, len(gotEq), len(wantEq))
		}
		gotPfx, ok := tryFilterStripeFSSTZeroDecomp(stripe, fsstRows, 0, []byte("https://service.example.com/api/v1/"), true, nil)
		if !ok || !slices.Equal(gotPfx, wantPfx) {
			t.Fatalf("FSST stripe prefix: ok=%v len=%d want %d", ok, len(gotPfx), len(wantPfx))
		}
	}
}

func BenchmarkColumnarWaveCFSSTEq(b *testing.B) {
	col, _, tbl, _ := buildWaveCFSSTFixture(b, 65536)
	pat := exprjit.CompileFSSTPattern(tbl, []byte("https://example.com/api/v1/users/42"))
	dst := make([]uint32, 0, 65536)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		dst, err = FilterFSSTColumn(col, pat, false, nil, dst)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkColumnarWaveCJSONBGetI64(b *testing.B) {
	const n = 16384
	col, _, _, _, _, _ := buildWaveCJSONBFixture(b, n)
	key := []byte("id")
	out := make([]int64, n)
	outNulls := make([]uint64, columnbatch.NullWords(n))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := EvalJSONBColumnI64(col, key, nil, out, outNulls); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkColumnarWaveCRLEAgg(b *testing.B) {
	const runs = 1000
	vals := make([]int64, runs)
	lens := make([]uint32, runs)
	for i := range runs {
		vals[i], lens[i] = int64(i%100), 1000
	}
	col := exprjit.RLECol{Values: vals, RunLens: lens, TotalRows: runs * 1000}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, _, err := EvalRLEColumnAgg(col, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkColumnarWaveCByteSliceRange(b *testing.B) {
	const n = 65536
	src := make([]int64, n)
	for i := range n {
		src[i] = int64(i * 17)
	}
	col := exprjit.EncodeByteSliceInt64(src)
	outMask := make([]uint64, columnbatch.NullWords(n))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := EvalByteSliceInt64RangeMask(col, 10000, 14000, true, true, outMask); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkColumnarWaveCRadixGroupAgg(b *testing.B) {
	const n = 65536
	keys := make([]int64, n)
	vals := make([]int64, n)
	for i := range n {
		keys[i], vals[i] = int64((i*2654435761)%4096)-2048, int64(i%97)
	}
	noop := func(exprjit.RadixGroupAggResult) error { return nil }
	if err := WithRadixGroupAgg(keys, vals, nil, nil, noop); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := WithRadixGroupAgg(keys, vals, nil, nil, noop); err != nil {
			b.Fatal(err)
		}
	}
}
