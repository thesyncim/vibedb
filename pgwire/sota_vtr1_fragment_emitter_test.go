package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

func refAppendFieldText(dst []byte, val []byte, isNull bool) []byte {
	if isNull {
		return append(dst, 0xff, 0xff, 0xff, 0xff)
	}
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(val)))
	dst = append(dst, l[:]...)
	return append(dst, val...)
}

func refBuildDataRow(dst []byte, fields [][]byte, nulls []bool) []byte {
	start := len(dst)
	w := len(fields)
	dst = append(dst, 'D', 0, 0, 0, 0, byte(w>>8), byte(w))
	for i := range fields {
		dst = refAppendFieldText(dst, fields[i], nulls[i])
	}
	binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	return dst
}

func packTextDict(entries []string) (data []byte, offs []uint32) {
	offs = append(offs, 0)
	for _, e := range entries {
		data = append(data, e...)
		offs = append(offs, uint32(len(data)))
	}
	return data, offs
}

func TestVTR1ParityAllTypesAndFormats(t *testing.T) {
	strDict := []string{"", "alpha", "https://vibedb.io/docs", "utf8-café-東京"}
	dictData, dictOffs := packTextDict(strDict)
	intDict := []int64{0, 5, 42, -7, math.MinInt64, math.MaxInt64}
	fltDict := []float64{
		0, math.Copysign(0, -1), 3.14159, 1e-5, 1e-4, 1e14, 1e15,
		math.NaN(), math.Inf(1), math.Inf(-1),
	}
	boolDict := []bool{false, true}

	var fText, fInt, fFlt, fBool VTR1DictFragments
	if err := fText.BuildTextDict(dictData, dictOffs); err != nil {
		t.Fatal(err)
	}
	if err := fInt.BuildInt64Dict(intDict, false); err != nil {
		t.Fatal(err)
	}
	if err := fFlt.BuildFloat64Dict(fltDict, false); err != nil {
		t.Fatal(err)
	}
	if err := fBool.BuildBoolDict(boolDict, false); err != nil {
		t.Fatal(err)
	}

	const n = 40
	sCodes := make([]uint32, n)
	iCodes := make([]uint32, n)
	fCodes := make([]uint32, n)
	bCodes := make([]uint32, n)
	ints := make([]int64, n)
	flts := make([]float64, n)
	bools := make([]bool, n)
	nulls := make([]uint8, n)
	rng := rand.New(rand.NewPCG(19, 83))
	for i := range n {
		if i%9 == 0 {
			sCodes[i] = VTR1NullCode
			iCodes[i] = VTR1NullCode
			fCodes[i] = VTR1NullCode
			bCodes[i] = VTR1NullCode
			nulls[i] = 1
		} else {
			sCodes[i] = uint32(rng.IntN(len(strDict)))
			iCodes[i] = uint32(rng.IntN(len(intDict)))
			fCodes[i] = uint32(rng.IntN(len(fltDict)))
			bCodes[i] = uint32(rng.IntN(len(boolDict)))
			ints[i] = intDict[iCodes[i]]
			flts[i] = fltDict[fCodes[i]]
			bools[i] = boolDict[bCodes[i]]
		}
	}

	// Text format parity (all cached dicts + direct typed columns).
	colsText := []VTR1Column{
		{Kind: VTR1ColDictText, Codes: sCodes, Frags: &fText, DictData: dictData, DictOffsets: dictOffs},
		{Kind: VTR1ColDictInt64, Codes: iCodes, Frags: &fInt, Int64Dict: intDict},
		{Kind: VTR1ColDictFloat64, Codes: fCodes, Frags: &fFlt, Float64Dict: fltDict},
		{Kind: VTR1ColDictBool, Codes: bCodes, Frags: &fBool, BoolDict: boolDict},
		{Kind: VTR1ColInt64, Int64s: ints, Nulls: nulls},
		{Kind: VTR1ColFloat64, Float64: flts, Nulls: nulls},
		{Kind: VTR1ColBool, Bools: bools, Nulls: nulls},
	}
	gotText, err := VTR1EmitRowsInto(nil, colsText, n)
	if err != nil {
		t.Fatalf("VTR1EmitRowsInto text: %v", err)
	}
	var wantText []byte
	for i := range n {
		fields := make([][]byte, 7)
		fn := make([]bool, 7)
		if sCodes[i] == VTR1NullCode {
			fn[0], fn[1], fn[2], fn[3] = true, true, true, true
		} else {
			fields[0] = []byte(strDict[sCodes[i]])
			fields[1] = strconv.AppendInt(nil, intDict[iCodes[i]], 10)
			fields[2] = appendFloat8Text(nil, fltDict[fCodes[i]])
			if boolDict[bCodes[i]] {
				fields[3] = []byte("t")
			} else {
				fields[3] = []byte("f")
			}
		}
		if nulls[i] != 0 {
			fn[4], fn[5], fn[6] = true, true, true
		} else {
			fields[4] = strconv.AppendInt(nil, ints[i], 10)
			fields[5] = appendFloat8Text(nil, flts[i])
			if bools[i] {
				fields[6] = []byte("t")
			} else {
				fields[6] = []byte("f")
			}
		}
		wantText = refBuildDataRow(wantText, fields, fn)
	}
	if !bytes.Equal(gotText, wantText) {
		t.Fatalf("text DataRow mismatch:\n got len=%d\nwant len=%d", len(gotText), len(wantText))
	}

	// Binary format parity.
	var fbInt, fbFlt, fbBool VTR1DictFragments
	if err := fbInt.BuildInt64Dict(intDict, true); err != nil {
		t.Fatal(err)
	}
	if err := fbFlt.BuildFloat64Dict(fltDict, true); err != nil {
		t.Fatal(err)
	}
	if err := fbBool.BuildBoolDict(boolDict, true); err != nil {
		t.Fatal(err)
	}
	colsBin := []VTR1Column{
		{Kind: VTR1ColDictInt64, BinaryFmt: true, Codes: iCodes, Frags: &fbInt, Int64Dict: intDict},
		{Kind: VTR1ColDictFloat64, BinaryFmt: true, Codes: fCodes, Frags: &fbFlt, Float64Dict: fltDict},
		{Kind: VTR1ColDictBool, BinaryFmt: true, Codes: bCodes, Frags: &fbBool, BoolDict: boolDict},
		{Kind: VTR1ColInt64, BinaryFmt: true, Int64s: ints, Nulls: nulls},
		{Kind: VTR1ColFloat64, BinaryFmt: true, Float64: flts, Nulls: nulls},
		{Kind: VTR1ColBool, BinaryFmt: true, Bools: bools, Nulls: nulls},
	}
	gotBin, err := VTR1EmitRowsInto(nil, colsBin, n)
	if err != nil {
		t.Fatalf("VTR1EmitRowsInto bin: %v", err)
	}
	var wantBin []byte
	for i := range n {
		fields := make([][]byte, 6)
		fn := make([]bool, 6)
		if iCodes[i] == VTR1NullCode {
			fn[0], fn[1], fn[2] = true, true, true
		} else {
			var b8 [8]byte
			binary.BigEndian.PutUint64(b8[:], uint64(intDict[iCodes[i]]))
			fields[0] = append([]byte(nil), b8[:]...)
			binary.BigEndian.PutUint64(b8[:], math.Float64bits(fltDict[fCodes[i]]))
			fields[1] = append([]byte(nil), b8[:]...)
			if boolDict[bCodes[i]] {
				fields[2] = []byte{1}
			} else {
				fields[2] = []byte{0}
			}
		}
		if nulls[i] != 0 {
			fn[3], fn[4], fn[5] = true, true, true
		} else {
			var b8 [8]byte
			binary.BigEndian.PutUint64(b8[:], uint64(ints[i]))
			fields[3] = append([]byte(nil), b8[:]...)
			binary.BigEndian.PutUint64(b8[:], math.Float64bits(flts[i]))
			fields[4] = append([]byte(nil), b8[:]...)
			if bools[i] {
				fields[5] = []byte{1}
			} else {
				fields[5] = []byte{0}
			}
		}
		wantBin = refBuildDataRow(wantBin, fields, fn)
	}
	if !bytes.Equal(gotBin, wantBin) {
		t.Fatalf("binary DataRow mismatch: got len=%d want len=%d", len(gotBin), len(wantBin))
	}

	// Single-column fast path parity (including empty string and NULL).
	singleCol := []VTR1Column{{Kind: VTR1ColDictText, Codes: sCodes, Frags: &fText}}
	gotSingle, err := VTR1EmitRowsInto(nil, singleCol, n)
	if err != nil {
		t.Fatal(err)
	}
	var wantSingle []byte
	for i := range n {
		if sCodes[i] == VTR1NullCode {
			wantSingle = refBuildDataRow(wantSingle, [][]byte{nil}, []bool{true})
		} else {
			wantSingle = refBuildDataRow(wantSingle, [][]byte{[]byte(strDict[sCodes[i]])}, []bool{false})
		}
	}
	if !bytes.Equal(gotSingle, wantSingle) {
		t.Fatal("single-column dict fast path mismatch")
	}

	// Multi-column all-cached dict fast path parity (no Nulls slice, using VTR1NullCode).
	allCachedCols := []VTR1Column{
		{Kind: VTR1ColDictText, Codes: sCodes, Frags: &fText},
		{Kind: VTR1ColDictInt64, Codes: iCodes, Frags: &fInt},
		{Kind: VTR1ColDictBool, Codes: bCodes, Frags: &fBool},
	}
	gotAllCached, err := VTR1EmitRowsInto(nil, allCachedCols, n)
	if err != nil {
		t.Fatal(err)
	}
	var wantAllCached []byte
	for i := range n {
		if sCodes[i] == VTR1NullCode {
			wantAllCached = refBuildDataRow(wantAllCached, [][]byte{nil, nil, nil}, []bool{true, true, true})
		} else {
			bt := []byte("f")
			if boolDict[bCodes[i]] {
				bt = []byte("t")
			}
			wantAllCached = refBuildDataRow(wantAllCached,
				[][]byte{[]byte(strDict[sCodes[i]]), strconv.AppendInt(nil, intDict[iCodes[i]], 10), bt},
				[]bool{false, false, false})
		}
	}
	if !bytes.Equal(gotAllCached, wantAllCached) {
		t.Fatal("all-cached dict fast path mismatch")
	}
}

func TestVTR1MaxMemBytesCapAndFallback(t *testing.T) {
	entries := []string{"first-entry-bytes", "second-entry-bytes", "third-entry-bytes", "fourth-entry-bytes"}
	dictData, dictOffs := packTextDict(entries)
	codes := []uint32{0, 1, 2, 3, VTR1NullCode, 2, 0}

	// Strict cap too small to hold fragments -> must evict and keep MemBytes <= cap.
	var frags VTR1DictFragments
	const tinyCap = 32
	frags.Reset(tinyCap)
	if err := frags.BuildTextDict(dictData, dictOffs); err != nil {
		t.Fatal(err)
	}
	if !frags.Evicted() || frags.Cached() {
		t.Fatal("expected eviction when dictionary exceeds MaxMemBytes")
	}
	if frags.MemBytes() > tinyCap {
		t.Fatalf("MemBytes = %d exceeds cap %d", frags.MemBytes(), tinyCap)
	}

	// Fallback emission must produce byte-exact PG v3 DataRow frames.
	gotFallback, err := VTR1EmitRowsInto(nil, []VTR1Column{
		{Kind: VTR1ColDictText, Codes: codes, Frags: &frags, DictData: dictData, DictOffsets: dictOffs},
	}, len(codes))
	if err != nil {
		t.Fatalf("fallback emit failed: %v", err)
	}

	// Compare with fully cached output.
	var big VTR1DictFragments
	big.Reset(VTR1DefaultMaxMemBytes)
	if err := big.BuildTextDict(dictData, dictOffs); err != nil {
		t.Fatal(err)
	}
	if !big.Cached() {
		t.Fatal("expected cached under default 1 MiB cap")
	}
	gotCached, err := VTR1EmitRowsInto(nil, []VTR1Column{
		{Kind: VTR1ColDictText, Codes: codes, Frags: &big, DictData: dictData, DictOffsets: dictOffs},
	}, len(codes))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotFallback, gotCached) {
		t.Fatal("fallback output differs from cached output")
	}

	// Also verify BuildInt64Dict / BuildFloat64Dict / BuildBoolDict eviction caps.
	ints := make([]int64, 64)
	for i := range ints {
		ints[i] = int64(i * 1_000_000)
	}
	frags.Reset(64)
	if err := frags.BuildInt64Dict(ints, false); err != nil {
		t.Fatal(err)
	}
	if !frags.Evicted() || frags.MemBytes() > 64 {
		t.Fatalf("int64 dict cap violated: evicted=%v mem=%d", frags.Evicted(), frags.MemBytes())
	}

	// Fail-closed validation checks.
	if _, err := VTR1EmitRowRepeatInto(nil, []byte("BAD"), 3); err != ErrVTR1InvalidInput {
		t.Fatalf("bad rowFrame err = %v", err)
	}
	if _, err := VTR1EmitRowsInto(nil, []VTR1Column{{Kind: VTR1ColDictText, Codes: []uint32{99}, Frags: &big}}, 1); err != ErrVTR1InvalidInput {
		t.Fatalf("out-of-range dict code err = %v", err)
	}
}

func TestVTR1RLERunsAndExponentialDoubling(t *testing.T) {
	strDict := []string{"PT", "US", "DE"}
	dictData, dictOffs := packTextDict(strDict)
	var fText VTR1DictFragments
	if err := fText.BuildTextDict(dictData, dictOffs); err != nil {
		t.Fatal(err)
	}
	codes := []uint32{0, 1, 2, 0, 1, 2, 0, 1}
	runLens := []uint32{0, 1, 2, 3, 7, 16, 17, 1000}
	ints := []int64{10, 20, 30, 40, 50, 60, 70, 80}

	cols := []VTR1Column{
		{Kind: VTR1ColDictText, Codes: codes, Frags: &fText},
		{Kind: VTR1ColInt64, Int64s: ints},
	}
	got, err := VTR1EmitRLERunsInto(nil, cols, runLens)
	if err != nil {
		t.Fatal(err)
	}
	var want []byte
	for run, rl := range runLens {
		row := refBuildDataRow(nil,
			[][]byte{[]byte(strDict[codes[run]]), strconv.AppendInt(nil, ints[run], 10)},
			[]bool{false, false})
		for range rl {
			want = append(want, row...)
		}
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("RLE emit mismatch: got %d bytes, want %d bytes", len(got), len(want))
	}

	// Standalone exponential doubling helper.
	sampleRow := refBuildDataRow(nil, [][]byte{[]byte("hello")}, []bool{false})
	for _, cnt := range []int{0, 1, 2, 3, 5, 16, 17, 1000} {
		g, err := VTR1EmitRowRepeatInto(nil, sampleRow, cnt)
		if err != nil {
			t.Fatal(err)
		}
		var w []byte
		for range cnt {
			w = append(w, sampleRow...)
		}
		if !bytes.Equal(g, w) {
			t.Fatalf("VTR1EmitRowRepeatInto(%d) mismatch", cnt)
		}
	}
}

func TestVTR1ZeroAllocsWarm(t *testing.T) {
	const n = 2048
	strDict := []string{"https://vibedb.io/a", "https://vibedb.io/b", "https://example.com/c", "eu-west-1"}
	dictData, dictOffs := packTextDict(strDict)
	intDict := []int64{10, 20, 30, 40, -100, math.MaxInt64}
	fltDict := []float64{1.5, 2.5, 3.14159, 0}
	boolDict := []bool{false, true}

	var fText, fInt, fFlt, fBool VTR1DictFragments
	if err := fText.BuildTextDict(dictData, dictOffs); err != nil {
		t.Fatal(err)
	}
	if err := fInt.BuildInt64Dict(intDict, false); err != nil {
		t.Fatal(err)
	}
	if err := fFlt.BuildFloat64Dict(fltDict, false); err != nil {
		t.Fatal(err)
	}
	if err := fBool.BuildBoolDict(boolDict, false); err != nil {
		t.Fatal(err)
	}

	codes := make([]uint32, n)
	iCodes := make([]uint32, n)
	fCodes := make([]uint32, n)
	bCodes := make([]uint32, n)
	ints := make([]int64, n)
	for i := range n {
		codes[i] = uint32(i % len(strDict))
		iCodes[i] = uint32(i % len(intDict))
		fCodes[i] = uint32(i % len(fltDict))
		bCodes[i] = uint32(i & 1)
		ints[i] = int64(i*7 - 500)
	}
	dst := make([]byte, 0, 256<<10)
	single := []VTR1Column{{Kind: VTR1ColDictText, Codes: codes, Frags: &fText}}
	allDict := []VTR1Column{
		{Kind: VTR1ColDictText, Codes: codes, Frags: &fText},
		{Kind: VTR1ColDictInt64, Codes: iCodes, Frags: &fInt},
		{Kind: VTR1ColDictFloat64, Codes: fCodes, Frags: &fFlt},
		{Kind: VTR1ColDictBool, Codes: bCodes, Frags: &fBool},
	}
	mixed := []VTR1Column{
		{Kind: VTR1ColDictText, Codes: codes, Frags: &fText},
		{Kind: VTR1ColInt64, Int64s: ints},
		{Kind: VTR1ColDictBool, Codes: bCodes, Frags: &fBool},
	}
	rleCols := []VTR1Column{{Kind: VTR1ColDictText, Codes: codes[:16], Frags: &fText}}
	rleLens := make([]uint32, 16)
	for i := range rleLens {
		rleLens[i] = 128
	}
	sampleRow := refBuildDataRow(nil, [][]byte{[]byte("https://vibedb.io/a"), []byte("42")}, []bool{false, false})

	checks := []struct {
		name string
		fn   func()
	}{
		{"build_text_dict", func() {
			if err := fText.BuildTextDict(dictData, dictOffs); err != nil {
				t.Fatal(err)
			}
		}},
		{"single_dict_cached", func() {
			if _, err := VTR1EmitRowsInto(dst[:0], single, n); err != nil {
				t.Fatal(err)
			}
		}},
		{"all_dict_cached_4col", func() {
			if _, err := VTR1EmitRowsInto(dst[:0], allDict, n); err != nil {
				t.Fatal(err)
			}
		}},
		{"mixed_dict_and_typed", func() {
			if _, err := VTR1EmitRowsInto(dst[:0], mixed, n); err != nil {
				t.Fatal(err)
			}
		}},
		{"rle_runs_doubling", func() {
			if _, err := VTR1EmitRLERunsInto(dst[:0], rleCols, rleLens); err != nil {
				t.Fatal(err)
			}
		}},
		{"row_repeat_doubling", func() {
			if _, err := VTR1EmitRowRepeatInto(dst[:0], sampleRow, 1024); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range checks {
		if a := testing.AllocsPerRun(50, tc.fn); a != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", tc.name, a)
		}
	}
}

var vtr1BenchSink int

// BenchmarkVTR1100k compares VTR1 pre-rendered PGWire fragment emission and RLE
// doubling against row-by-row DataRow formatting on 100,000 rows.
func BenchmarkVTR1100k(b *testing.B) {
	const n = 100_000
	strDict := []string{
		"https://vibedb.io/docs/sql",
		"https://vibedb.io/blog/release",
		"https://api.example.com/v1/query",
		"https://api.example.com/v1/ingest",
		"eu-west-1",
		"us-east-1",
		"ap-southeast-1",
		"sa-east-1",
	}
	intDict := []int64{100, 200, 302, 400, 404, 500, 503, 204}
	fltDict := []float64{1.25, 2.5, 12.75, 42.125, 99.5, 123.456, 0.5, 10.0}
	boolDict := []bool{false, true}
	dictData, dictOffs := packTextDict(strDict)

	var fText, fInt, fFlt, fBool VTR1DictFragments
	if err := fText.BuildTextDict(dictData, dictOffs); err != nil {
		b.Fatal(err)
	}
	if err := fInt.BuildInt64Dict(intDict, false); err != nil {
		b.Fatal(err)
	}
	if err := fFlt.BuildFloat64Dict(fltDict, false); err != nil {
		b.Fatal(err)
	}
	if err := fBool.BuildBoolDict(boolDict, false); err != nil {
		b.Fatal(err)
	}

	sCodes := make([]uint32, n)
	iCodes := make([]uint32, n)
	fCodes := make([]uint32, n)
	bCodes := make([]uint32, n)
	rawStrs := make([][]byte, n)
	rawInts := make([]int64, n)
	rawFlts := make([]float64, n)
	rawBools := make([]bool, n)
	rng := rand.New(rand.NewPCG(7, 13))
	for i := range n {
		sCodes[i] = uint32(rng.IntN(len(strDict)))
		iCodes[i] = uint32(rng.IntN(len(intDict)))
		fCodes[i] = uint32(rng.IntN(len(fltDict)))
		bCodes[i] = uint32(rng.IntN(len(boolDict)))
		rawStrs[i] = []byte(strDict[sCodes[i]])
		rawInts[i] = intDict[iCodes[i]]
		rawFlts[i] = fltDict[fCodes[i]]
		rawBools[i] = boolDict[bCodes[i]]
	}
	dst := make([]byte, 0, 16<<20)

	allDictCols := []VTR1Column{
		{Kind: VTR1ColDictText, Codes: sCodes, Frags: &fText},
		{Kind: VTR1ColDictInt64, Codes: iCodes, Frags: &fInt},
		{Kind: VTR1ColDictFloat64, Codes: fCodes, Frags: &fFlt},
		{Kind: VTR1ColDictBool, Codes: bCodes, Frags: &fBool},
	}

	b.Run("Dict4Col_VTR1_100k", func(b *testing.B) {
		out, err := VTR1EmitRowsInto(dst[:0], allDictCols, n)
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(out)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err = VTR1EmitRowsInto(dst[:0], allDictCols, n)
			if err != nil {
				b.Fatal(err)
			}
			vtr1BenchSink = len(out)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/row")
	})

	b.Run("Dict4Col_RowByRow_100k", func(b *testing.B) {
		var tmpNum [32]byte
		emit := func() []byte {
			out := dst[:0]
			for i := range n {
				start := len(out)
				out = append(out, msgDataRow, 0, 0, 0, 0, 0, 4)
				s := rawStrs[i]
				var l4 [4]byte
				binary.BigEndian.PutUint32(l4[:], uint32(len(s)))
				out = append(out, l4[:]...)
				out = append(out, s...)
				ib := strconv.AppendInt(tmpNum[:0], rawInts[i], 10)
				binary.BigEndian.PutUint32(l4[:], uint32(len(ib)))
				out = append(out, l4[:]...)
				out = append(out, ib...)
				fb := appendFloat8Text(tmpNum[:0], rawFlts[i])
				binary.BigEndian.PutUint32(l4[:], uint32(len(fb)))
				out = append(out, l4[:]...)
				out = append(out, fb...)
				if rawBools[i] {
					out = append(out, 0, 0, 0, 1, 't')
				} else {
					out = append(out, 0, 0, 0, 1, 'f')
				}
				binary.BigEndian.PutUint32(out[start+1:start+5], uint32(len(out)-start-1))
			}
			return out
		}
		out := emit()
		b.SetBytes(int64(len(out)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out = emit()
			vtr1BenchSink = len(out)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/row")
	})

	// 100 runs x 1,000 identical rows = 100,000 rows via exponential doubling copy().
	const numRuns = 100
	runLens := make([]uint32, numRuns)
	for i := range runLens {
		runLens[i] = 1000
	}
	rleCols := []VTR1Column{
		{Kind: VTR1ColDictText, Codes: sCodes[:numRuns], Frags: &fText},
		{Kind: VTR1ColDictInt64, Codes: iCodes[:numRuns], Frags: &fInt},
		{Kind: VTR1ColDictFloat64, Codes: fCodes[:numRuns], Frags: &fFlt},
		{Kind: VTR1ColDictBool, Codes: bCodes[:numRuns], Frags: &fBool},
	}
	b.Run("RLE_100x1000_VTR1_100k", func(b *testing.B) {
		out, err := VTR1EmitRLERunsInto(dst[:0], rleCols, runLens)
		if err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(out)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, err = VTR1EmitRLERunsInto(dst[:0], rleCols, runLens)
			if err != nil {
				b.Fatal(err)
			}
			vtr1BenchSink = len(out)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/row")
	})
}
