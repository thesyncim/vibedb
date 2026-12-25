package query

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func refSumI64(vals []int64, nulls []uint8) CDEAggI64 {
	var agg CDEAggI64
	for i, v := range vals {
		if len(nulls) != 0 && nulls[i] != 0 {
			agg.NullCount++
			continue
		}
		agg.Sum = agg.Sum.AddInt64(v)
		agg.Count++
		if !agg.HasValue {
			agg.Min = v
			agg.Max = v
			agg.HasValue = true
		} else {
			if v < agg.Min {
				agg.Min = v
			}
			if v > agg.Max {
				agg.Max = v
			}
		}
	}
	return agg
}

func TestCDERLEParityAndEdgeCases(t *testing.T) {
	cases := []struct {
		name  string
		vals  []int64
		nulls []uint8
	}{
		{name: "empty"},
		{name: "single", vals: []int64{42}},
		{name: "single_null", vals: []int64{99}, nulls: []uint8{1}},
		{name: "all_nulls", vals: []int64{1, 2, 3, 4}, nulls: []uint8{1, 1, 1, 1}},
		{name: "constant", vals: []int64{7, 7, 7, 7, 7, 7, 7}},
		{name: "min_max_overflow", vals: []int64{
			math.MaxInt64, math.MaxInt64, math.MaxInt64,
			math.MinInt64, math.MinInt64,
			math.MaxInt64, 0, -1, 1,
		}},
		{name: "alternating_nulls", vals: []int64{10, 20, 10, 10, -5, -5, math.MinInt64}, nulls: []uint8{0, 1, 0, 1, 0, 0, 0}},
	}
	var rle CDERLEInt64
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := EncodeCDERLEInt64Into(&rle, tc.vals, tc.nulls); err != nil {
				t.Fatalf("encode: %v", err)
			}
			if err := rle.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
			got, err := rle.SumCountMinMax()
			if err != nil {
				t.Fatalf("SumCountMinMax: %v", err)
			}
			want := refSumI64(tc.vals, tc.nulls)
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
			sum, cnt, err := rle.Sum()
			if err != nil || !sum.Equal(want.Sum) || cnt != want.Count {
				t.Fatalf("Sum = (%+v, %d, %v), want (%+v, %d)", sum, cnt, err, want.Sum, want.Count)
			}
			gotCnt, err := rle.CountNonNull()
			if err != nil || gotCnt != want.Count {
				t.Fatalf("CountNonNull = (%d, %v), want %d", gotCnt, err, want.Count)
			}
		})
	}

	// Overflow-checked SumInt64 must return ErrCDEOverflow on MaxInt64+MaxInt64.
	if err := EncodeCDERLEInt64Into(&rle, []int64{math.MaxInt64, math.MaxInt64}, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := rle.SumInt64(); err != ErrCDEOverflow {
		t.Fatalf("SumInt64 overflow err = %v, want ErrCDEOverflow", err)
	}
	// Exact cancellation fits in int64.
	if err := EncodeCDERLEInt64Into(&rle, []int64{math.MaxInt64, math.MaxInt64, math.MinInt64, math.MinInt64}, nil); err != nil {
		t.Fatal(err)
	}
	s, cnt, hasVal, err := rle.SumInt64()
	if err != nil || !hasVal || cnt != 4 || s != -2 {
		t.Fatalf("SumInt64 cancellation = (%d, %d, %v, %v), want (-2, 4, true, nil)", s, cnt, hasVal, err)
	}

	// Randomized differential + RLExRLE GROUP BY parity.
	rng := rand.New(rand.NewPCG(11, 29))
	const n = 4096
	keys := make([]int64, n)
	kNulls := make([]uint8, n)
	vals := make([]int64, n)
	vNulls := make([]uint8, n)
	for i := 0; i < n; {
		rl := 1 + rng.IntN(40)
		if i+rl > n {
			rl = n - i
		}
		kv := int64(rng.IntN(17) - 8)
		kn := uint8(0)
		if rng.IntN(10) == 0 {
			kn = 1
		}
		for j := range rl {
			keys[i+j] = kv
			kNulls[i+j] = kn
		}
		i += rl
	}
	for i := 0; i < n; {
		rl := 1 + rng.IntN(25)
		if i+rl > n {
			rl = n - i
		}
		vv := rng.Int64N(1_000_000) - 500_000
		if rng.IntN(16) == 0 {
			vv = math.MinInt64 + int64(rng.IntN(5))
		}
		vn := uint8(0)
		if rng.IntN(9) == 0 {
			vn = 1
		}
		for j := range rl {
			vals[i+j] = vv
			vNulls[i+j] = vn
		}
		i += rl
	}
	var kr, vr CDERLEInt64
	if err := EncodeCDERLEInt64Into(&kr, keys, kNulls); err != nil {
		t.Fatal(err)
	}
	if err := EncodeCDERLEInt64Into(&vr, vals, vNulls); err != nil {
		t.Fatal(err)
	}
	var gScratch CDERLEGroupScratch
	entries, err := GroupByRLERLE(&kr, &vr, &gScratch)
	if err != nil {
		t.Fatalf("GroupByRLERLE: %v", err)
	}
	type gKey struct {
		v      int64
		isNull bool
	}
	wantGroups := map[gKey]CDERLEGroupEntry{}
	for i := range n {
		gk := gKey{v: keys[i], isNull: kNulls[i] != 0}
		if gk.isNull {
			gk.v = 0
		}
		e := wantGroups[gk]
		e.Key = gk.v
		e.IsNull = gk.isNull
		e.RowCount++
		if vNulls[i] == 0 {
			v := vals[i]
			e.Sum = e.Sum.AddInt64(v)
			e.Count++
			if !e.HasValue {
				e.Min = v
				e.Max = v
				e.HasValue = true
			} else {
				if v < e.Min {
					e.Min = v
				}
				if v > e.Max {
					e.Max = v
				}
			}
		}
		wantGroups[gk] = e
	}
	if len(entries) != len(wantGroups) {
		t.Fatalf("group count = %d, want %d", len(entries), len(wantGroups))
	}
	for _, got := range entries {
		gk := gKey{v: got.Key, isNull: got.IsNull}
		want, ok := wantGroups[gk]
		if !ok || got != want {
			t.Fatalf("group %+v: got %+v, want %+v", gk, got, want)
		}
	}

	// Self GROUP BY COUNT(*).
	cntEntries, err := kr.GroupByCount(&gScratch)
	if err != nil {
		t.Fatal(err)
	}
	if len(cntEntries) != len(wantGroups) {
		t.Fatalf("GroupByCount len = %d, want %d", len(cntEntries), len(wantGroups))
	}
	for _, got := range cntEntries {
		gk := gKey{v: got.Key, isNull: got.IsNull}
		want := wantGroups[gk]
		if got.RowCount != want.RowCount {
			t.Fatalf("GroupByCount %+v: got %d, want %d", gk, got.RowCount, want.RowCount)
		}
	}

	// Fail-closed validation.
	bad := CDERLEInt64{Values: []int64{1}, Lengths: []uint32{0}}
	if err := bad.Validate(); err != ErrCDEInvalidInput {
		t.Fatalf("zero-length run validate = %v", err)
	}
	if _, err := bad.SumCountMinMax(); err != ErrCDEInvalidInput {
		t.Fatalf("zero-length run SumCountMinMax = %v", err)
	}
}

func TestCDEDictParityFilterGroupByJoin(t *testing.T) {
	rng := rand.New(rand.NewPCG(31, 47))
	vocab := []string{
		"alpha", "beta", "gamma", "https://vibedb.io/docs", "https://vibedb.io/blog",
		"https://example.com/api/v1/query", "https://example.com/api/v2/ingest",
		"100%_match", "100x_match", "user_admin", "user-guest", "",
	}
	const n = 2000
	rows := make([][]byte, n)
	nulls := make([]uint8, n)
	vals := make([]int64, n)
	valNulls := make([]uint8, n)
	for i := range n {
		if rng.IntN(12) == 0 {
			nulls[i] = 1
		} else {
			rows[i] = []byte(vocab[rng.IntN(len(vocab))])
		}
		vals[i] = int64(rng.IntN(500) - 250)
		if rng.IntN(15) == 0 {
			valNulls[i] = 1
		}
	}
	var dc CDEDictColumn
	if err := EncodeCDEDictColumnInto(&dc, rows, nulls); err != nil {
		t.Fatal(err)
	}
	if err := dc.Validate(); err != nil {
		t.Fatal(err)
	}

	// Equality & LIKE parity across all shapes.
	var fScratch CDEDictFilterScratch
	for _, needle := range []string{"alpha", "https://vibedb.io/docs", "", "missing_value"} {
		if err := dc.PrepareEq([]byte(needle), &fScratch); err != nil {
			t.Fatal(err)
		}
		var wantCnt uint64
		var wantSum CDEInt128
		var wantIdx []uint32
		for i := range n {
			if nulls[i] == 0 && string(rows[i]) == needle {
				wantCnt++
				wantSum = wantSum.AddInt64(vals[i])
				wantIdx = append(wantIdx, uint32(i))
			}
		}
		if got := dc.CountMatching(&fScratch); got != wantCnt {
			t.Fatalf("eq %q count = %d, want %d", needle, got, wantCnt)
		}
		gotSum, gotCnt, err := dc.SumMatchingI64(vals, &fScratch)
		if err != nil || gotCnt != wantCnt || !gotSum.Equal(wantSum) {
			t.Fatalf("eq %q sum = (%+v,%d,%v), want (%+v,%d)", needle, gotSum, gotCnt, err, wantSum, wantCnt)
		}
		gotIdx := dc.FilterRowIndicesInto(nil, &fScratch)
		if len(gotIdx) != len(wantIdx) {
			t.Fatalf("eq %q idx len = %d, want %d", needle, len(gotIdx), len(wantIdx))
		}
		for j := range wantIdx {
			if gotIdx[j] != wantIdx[j] {
				t.Fatalf("eq %q idx[%d] = %d, want %d", needle, j, gotIdx[j], wantIdx[j])
			}
		}
	}

	likePatterns := []string{
		"%",
		"https://vibedb.io/%",
		"%/query",
		"%api/v%",
		"alpha",
		"user__dmin",
		`100\%\_match`,
		"",
		"zzz%",
		"https://%v2%",
	}
	for _, pat := range likePatterns {
		if err := dc.PrepareLike([]byte(pat), &fScratch); err != nil {
			t.Fatal(err)
		}
		var wantCnt uint64
		for i := range n {
			if nulls[i] == 0 && cdeMatchLikeGeneric(rows[i], []byte(pat)) {
				wantCnt++
			}
		}
		if got := dc.CountMatching(&fScratch); got != wantCnt {
			t.Fatalf("LIKE %q count = %d, want %d", pat, got, wantCnt)
		}
	}

	// GROUP BY parity.
	var gScratch CDEDictGroupScratch
	if err := dc.GroupBySumCount(vals, valNulls, &gScratch); err != nil {
		t.Fatal(err)
	}
	wantSumByStr := map[string]CDEInt128{}
	wantCntByStr := map[string]uint64{}
	var wantNullSum CDEInt128
	var wantNullCnt uint64
	wantHasNull := false
	for i := range n {
		if nulls[i] != 0 {
			wantHasNull = true
			if valNulls[i] == 0 {
				wantNullSum = wantNullSum.AddInt64(vals[i])
				wantNullCnt++
			}
			continue
		}
		if valNulls[i] == 0 {
			k := string(rows[i])
			wantSumByStr[k] = wantSumByStr[k].AddInt64(vals[i])
			wantCntByStr[k]++
		}
	}
	if gScratch.HasNull != wantHasNull || gScratch.NullCount != wantNullCnt || !gScratch.NullSum.Equal(wantNullSum) {
		t.Fatalf("null group mismatch: got (%v,%d,%+v) want (%v,%d,%+v)",
			gScratch.HasNull, gScratch.NullCount, gScratch.NullSum, wantHasNull, wantNullCnt, wantNullSum)
	}
	for code := range dc.DictLen() {
		entry, ok := dc.Entry(uint32(code))
		if !ok {
			t.Fatal("entry lookup failed")
		}
		k := string(entry)
		if gScratch.Counts[code] != wantCntByStr[k] || !gScratch.Sums[code].Equal(wantSumByStr[k]) {
			t.Fatalf("group %q mismatch: got (%d,%+v) want (%d,%+v)",
				k, gScratch.Counts[code], gScratch.Sums[code], wantCntByStr[k], wantSumByStr[k])
		}
	}

	// Dict-to-Dict equijoin parity (with disjoint + overlapping entries + NULLs).
	const m = 600
	rightVocab := []string{"alpha", "beta", "only_right_1", "https://vibedb.io/blog", "only_right_2", ""}
	rightRows := make([][]byte, m)
	rightNulls := make([]uint8, m)
	for i := range m {
		if rng.IntN(8) == 0 {
			rightNulls[i] = 1
		} else {
			rightRows[i] = []byte(rightVocab[rng.IntN(len(rightVocab))])
		}
	}
	var rc CDEDictColumn
	if err := EncodeCDEDictColumnInto(&rc, rightRows, rightNulls); err != nil {
		t.Fatal(err)
	}
	var jScratch CDEDictJoinScratch
	gotJoinCnt, err := CDEDictJoinCount(&dc, &rc, &jScratch)
	if err != nil {
		t.Fatal(err)
	}
	leftByKey := map[string][]uint32{}
	for i := range n {
		if nulls[i] == 0 {
			leftByKey[string(rows[i])] = append(leftByKey[string(rows[i])], uint32(i))
		}
	}
	var wantJoinCnt uint64
	var wantPairs []CDEJoinPair
	for ri := range m {
		if rightNulls[ri] != 0 {
			continue
		}
		for _, li := range leftByKey[string(rightRows[ri])] {
			wantJoinCnt++
			wantPairs = append(wantPairs, CDEJoinPair{LeftRow: li, RightRow: uint32(ri)})
		}
	}
	if gotJoinCnt != wantJoinCnt {
		t.Fatalf("join count = %d, want %d", gotJoinCnt, wantJoinCnt)
	}
	gotPairs, err := CDEDictJoinPairsInto(nil, &dc, &rc, &jScratch)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotPairs) != len(wantPairs) {
		t.Fatalf("join pairs len = %d, want %d", len(gotPairs), len(wantPairs))
	}
	for i := range wantPairs {
		if gotPairs[i] != wantPairs[i] {
			t.Fatalf("pair[%d] = %+v, want %+v", i, gotPairs[i], wantPairs[i])
		}
	}
}

func TestCDEFSSTParityAndSymbolSpaceFilter(t *testing.T) {
	rng := rand.New(rand.NewPCG(73, 91))
	hosts := []string{"https://vibedb.io", "https://api.example.com", "https://cdn.static.net", "http://localhost:8080"}
	paths := []string{"/v1/query", "/v1/ingest", "/v2/search", "/healthz", "/metrics/prom"}
	const n = 2000
	rows := make([][]byte, n)
	nulls := make([]uint8, n)
	for i := range n {
		if rng.IntN(17) == 0 {
			nulls[i] = 1
			continue
		}
		if i%23 == 0 {
			rows[i] = nil // empty string (non-null)
			continue
		}
		rows[i] = fmt.Appendf(nil, "%s%s?id=%d&region=eu-west-%d",
			hosts[rng.IntN(len(hosts))], paths[rng.IntN(len(paths))], i, i%4)
	}
	var fc CDEFSSTColumn
	if err := EncodeCDEFSSTColumnInto(&fc, rows, nulls); err != nil {
		t.Fatal(err)
	}
	if err := fc.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	// Verify lossless decode parity for every row.
	var dec []byte
	for i := range n {
		var isNull bool
		var err error
		dec, isNull, err = fc.DecodeRowInto(dec[:0], i)
		if err != nil {
			t.Fatalf("decode %d: %v", i, err)
		}
		if isNull != (nulls[i] != 0) {
			t.Fatalf("row %d null mismatch", i)
		}
		if !isNull && !bytes.Equal(dec, rows[i]) {
			t.Fatalf("row %d decode %q != %q", i, dec, rows[i])
		}
	}

	// Equality filter parity (including non-null empty string, exact hits, misses, prefix-only).
	var fScratch CDEFSSTFilterScratch
	eqNeedles := [][]byte{
		{},
		rows[1],
		rows[10],
		[]byte("https://vibedb.io/v1/query?id=999999&region=eu-west-0"),
		[]byte("zzzz-not-present"),
		[]byte("http://localhost:8080/healthz"),
	}
	for _, needle := range eqNeedles {
		var wantCnt uint64
		var wantIdx []uint32
		for i := range n {
			if nulls[i] == 0 && bytes.Equal(rows[i], needle) {
				wantCnt++
				wantIdx = append(wantIdx, uint32(i))
			}
		}
		gotCnt, err := fc.FilterEqCount(needle, &fScratch)
		if err != nil || gotCnt != wantCnt {
			t.Fatalf("FilterEqCount(%q) = (%d,%v), want %d", needle, gotCnt, err, wantCnt)
		}
		gotIdx, err := fc.FilterEqIndicesInto(nil, needle, &fScratch)
		if err != nil || len(gotIdx) != len(wantIdx) {
			t.Fatalf("FilterEqIndicesInto(%q) len = (%d,%v), want %d", needle, len(gotIdx), err, len(wantIdx))
		}
		for j := range wantIdx {
			if gotIdx[j] != wantIdx[j] {
				t.Fatalf("eq idx[%d] = %d, want %d", j, gotIdx[j], wantIdx[j])
			}
		}
	}

	// Verify non-canonical encoding (every byte escaped!) still produces exact results.
	var nonCanon CDEFSSTColumn
	nonCanon.SymCount = fc.SymCount
	nonCanon.SymLen = fc.SymLen
	nonCanon.SymBytes = fc.SymBytes
	nonCanon.Offsets = append(nonCanon.Offsets, 0)
	sampleStr := []byte("https://vibedb.io/v1/query")
	for _, b := range sampleStr {
		nonCanon.Data = append(nonCanon.Data, cdeFSSTEscapeCode, b)
	}
	nonCanon.Offsets = append(nonCanon.Offsets, uint32(len(nonCanon.Data)))
	if cnt, err := nonCanon.FilterEqCount(sampleStr, &fScratch); err != nil || cnt != 1 {
		t.Fatalf("non-canonical FSST eq = (%d,%v), want 1", cnt, err)
	}
	if cnt, err := nonCanon.FilterPrefixCount([]byte("https://vibedb.io/"), &fScratch); err != nil || cnt != 1 {
		t.Fatalf("non-canonical FSST prefix = (%d,%v), want 1", cnt, err)
	}

	// Prefix filter parity across short, multi-symbol, and miss prefixes.
	prefixes := [][]byte{
		{},
		[]byte("h"),
		[]byte("http://"),
		[]byte("https://vibedb.io"),
		[]byte("https://vibedb.io/v2/search"),
		[]byte("https://api.example.com/v1/"),
		[]byte("ftp://never"),
	}
	for _, pfx := range prefixes {
		var wantCnt uint64
		for i := range n {
			if nulls[i] == 0 && bytes.HasPrefix(rows[i], pfx) {
				wantCnt++
			}
		}
		gotCnt, err := fc.FilterPrefixCount(pfx, &fScratch)
		if err != nil || gotCnt != wantCnt {
			t.Fatalf("FilterPrefixCount(%q) = (%d,%v), want %d", pfx, gotCnt, err, wantCnt)
		}
	}

	// First-code screen must reject a large share of non-matching rows.
	if _, err := fc.FilterPrefixCount([]byte("http://localhost:8080"), &fScratch); err != nil {
		t.Fatal(err)
	}
	if fScratch.FirstCodeRejected == 0 {
		t.Fatal("expected first-code screen to reject non-matching rows")
	}

	// Fail-closed corruption: truncated escape byte must return ErrCDEInvalidInput.
	bad := CDEFSSTColumn{
		SymCount: 0,
		Data:     []byte{cdeFSSTEscapeCode},
		Offsets:  []uint32{0, 1},
	}
	if err := bad.Validate(); err != ErrCDEInvalidInput {
		t.Fatalf("truncated escape validate = %v", err)
	}
	if _, err := bad.FilterEqCount([]byte("a"), &fScratch); err != ErrCDEInvalidInput {
		t.Fatalf("truncated escape FilterEqCount = %v", err)
	}
}

func TestCDEFORAndFORDeltaParityAcrossAllBitWidths(t *testing.T) {
	rng := rand.New(rand.NewPCG(101, 202))
	var forCol CDEFORColumn
	var fdCol CDEFORDeltaColumn

	// Exercise every bit width 0..64 (including boundary lengths).
	for bw := 0; bw <= 64; bw++ {
		for _, n := range []int{0, 1, 2, 7, 8, 9, 63, 64, 65, 257} {
			vals := make([]int64, n)
			base := int64(-1000)
			if bw == 64 {
				base = math.MinInt64
			}
			var maxOff uint64
			if bw == 64 {
				maxOff = math.MaxUint64
			} else if bw > 0 {
				maxOff = (uint64(1) << bw) - 1
			}
			for i := range n {
				var off uint64
				if bw > 0 {
					off = rng.Uint64() & maxOff
				}
				if i == 0 {
					off = 0
				}
				if i == 1 && bw > 0 {
					off = maxOff
				}
				vals[i] = int64(uint64(base) + off)
			}
			// FOR (without nulls).
			if err := EncodeCDEFORColumnInto(&forCol, vals, nil); err != nil {
				t.Fatalf("FOR bw=%d n=%d encode: %v", bw, n, err)
			}
			want := refSumI64(vals, nil)
			got, cnt, err := forCol.Sum()
			if err != nil || cnt != want.Count || !got.Equal(want.Sum) {
				t.Fatalf("FOR bw=%d n=%d: got (%+v,%d,%v) want (%+v,%d)", bw, n, got, cnt, err, want.Sum, want.Count)
			}
			// FOR-Delta (without nulls).
			if err := EncodeCDEFORDeltaColumnInto(&fdCol, vals); err != nil {
				t.Fatalf("FORDelta bw=%d n=%d encode: %v", bw, n, err)
			}
			gotD, cntD, err := fdCol.Sum()
			if err != nil || cntD != want.Count || !gotD.Equal(want.Sum) {
				t.Fatalf("FORDelta bw=%d n=%d (wrap=%v bw=%d): got (%+v,%d,%v) want (%+v,%d)",
					bw, n, fdCol.HasWrap, fdCol.BitWidth, gotD, cntD, err, want.Sum, want.Count)
			}
		}
	}

	// FOR with NULLs across 64-bit word boundaries.
	nullVals := make([]int64, 193)
	nullFlags := make([]uint8, 193)
	for i := range nullVals {
		if i%3 == 0 {
			nullFlags[i] = 1
			nullVals[i] = math.MaxInt64 // must be ignored
		} else {
			nullVals[i] = int64(i*7 - 300)
		}
	}
	if err := EncodeCDEFORColumnInto(&forCol, nullVals, nullFlags); err != nil {
		t.Fatal(err)
	}
	want := refSumI64(nullVals, nullFlags)
	got, cnt, err := forCol.Sum()
	if err != nil || cnt != want.Count || !got.Equal(want.Sum) {
		t.Fatalf("FOR nulls: got (%+v,%d,%v) want (%+v,%d)", got, cnt, err, want.Sum, want.Count)
	}

	// Explicit wrap-around and arithmetic progression checks for FORDelta.
	edgeCases := [][]int64{
		{math.MaxInt64, math.MaxInt64, math.MaxInt64, math.MaxInt64},
		{math.MinInt64, math.MinInt64, math.MinInt64, math.MinInt64},
		{math.MinInt64, math.MaxInt64, math.MinInt64, math.MaxInt64},
		{math.MaxInt64 - 2, math.MaxInt64 - 1, math.MaxInt64, math.MinInt64, math.MinInt64 + 1},
		{1000, 1005, 1010, 1015, 1020, 1025}, // constant step arithmetic progression
		{5000, 4990, 4980, 4970, 4960},       // negative constant step
	}
	for ci, vals := range edgeCases {
		if err := EncodeCDEFORDeltaColumnInto(&fdCol, vals); err != nil {
			t.Fatal(err)
		}
		want := refSumI64(vals, nil)
		got, cnt, err := fdCol.Sum()
		if err != nil || cnt != want.Count || !got.Equal(want.Sum) {
			t.Fatalf("edge %d: got (%+v,%d,%v) want (%+v,%d)", ci, got, cnt, err, want.Sum, want.Count)
		}
	}
}

func TestCDEZeroAllocsWarm(t *testing.T) {
	const n = 4096
	rleVals := make([]int64, n)
	vals := make([]int64, n)
	strRows := make([][]byte, n)
	rightRows := make([][]byte, 512)
	vocab := [][]byte{[]byte("https://vibedb.io/a"), []byte("https://vibedb.io/b"), []byte("https://example.com/c"), []byte("http://localhost/d")}
	for i := range n {
		rleVals[i] = int64(i / 256)
		vals[i] = 1_000_000 + int64(i%128)
		strRows[i] = vocab[i%len(vocab)]
	}
	for i := range rightRows {
		rightRows[i] = vocab[i%2]
	}

	var rle, rleKey CDERLEInt64
	if err := EncodeCDERLEInt64Into(&rle, rleVals, nil); err != nil {
		t.Fatal(err)
	}
	if err := EncodeCDERLEInt64Into(&rleKey, rleVals, nil); err != nil {
		t.Fatal(err)
	}
	var rleGrp CDERLEGroupScratch
	if _, err := GroupByRLERLE(&rleKey, &rle, &rleGrp); err != nil {
		t.Fatal(err)
	}
	var dc, rc CDEDictColumn
	if err := EncodeCDEDictColumnInto(&dc, strRows, nil); err != nil {
		t.Fatal(err)
	}
	if err := EncodeCDEDictColumnInto(&rc, rightRows, nil); err != nil {
		t.Fatal(err)
	}
	var df CDEDictFilterScratch
	var dg CDEDictGroupScratch
	var dj CDEDictJoinScratch
	if err := dc.PrepareLike([]byte("https://vibedb.io/%"), &df); err != nil {
		t.Fatal(err)
	}
	if err := dc.GroupBySumCount(vals, nil, &dg); err != nil {
		t.Fatal(err)
	}
	if _, err := CDEDictJoinCount(&dc, &rc, &dj); err != nil {
		t.Fatal(err)
	}
	var fc CDEFSSTColumn
	if err := EncodeCDEFSSTColumnInto(&fc, strRows, nil); err != nil {
		t.Fatal(err)
	}
	var ff CDEFSSTFilterScratch
	if _, err := fc.FilterPrefixCount([]byte("https://vibedb.io/"), &ff); err != nil {
		t.Fatal(err)
	}
	var forCol CDEFORColumn
	var fdCol CDEFORDeltaColumn
	if err := EncodeCDEFORColumnInto(&forCol, vals, nil); err != nil {
		t.Fatal(err)
	}
	if err := EncodeCDEFORDeltaColumnInto(&fdCol, vals); err != nil {
		t.Fatal(err)
	}

	checks := []struct {
		name string
		fn   func()
	}{
		{"rle_sum_count_min_max", func() {
			if _, err := rle.SumCountMinMax(); err != nil {
				t.Fatal(err)
			}
		}},
		{"rle_group_by_rle", func() {
			if _, err := GroupByRLERLE(&rleKey, &rle, &rleGrp); err != nil {
				t.Fatal(err)
			}
		}},
		{"dict_like_filter", func() {
			if err := dc.PrepareLike([]byte("https://vibedb.io/%"), &df); err != nil {
				t.Fatal(err)
			}
			_ = dc.CountMatching(&df)
		}},
		{"dict_group_by", func() {
			if err := dc.GroupBySumCount(vals, nil, &dg); err != nil {
				t.Fatal(err)
			}
		}},
		{"dict_join_count", func() {
			if _, err := CDEDictJoinCount(&dc, &rc, &dj); err != nil {
				t.Fatal(err)
			}
		}},
		{"fsst_eq_filter", func() {
			if _, err := fc.FilterEqCount(vocab[1], &ff); err != nil {
				t.Fatal(err)
			}
		}},
		{"fsst_prefix_filter", func() {
			if _, err := fc.FilterPrefixCount([]byte("https://vibedb.io/"), &ff); err != nil {
				t.Fatal(err)
			}
		}},
		{"for_sum", func() {
			if _, _, err := forCol.Sum(); err != nil {
				t.Fatal(err)
			}
		}},
		{"for_delta_sum", func() {
			if _, _, err := fdCol.Sum(); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range checks {
		if a := alloctest.PerRun(50, tc.fn); a != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", tc.name, a)
		}
	}
}

var cdeBenchSink uint64
var cdeBenchSumSink CDEInt128

// BenchmarkCDE1M compares CDE direct compressed-domain execution against flat
// decompressed scanning on 1,000,000-row columns.
func BenchmarkCDE1M(b *testing.B) {
	const n = 1_000_000

	// 1. RLE-direct vs flat int64 SUM/COUNT/MIN/MAX (ClickBench-style sorted/low-card).
	flatInts := make([]int64, n)
	for i := range n {
		flatInts[i] = int64(i / 4096) // 245 runs over 1M rows
	}
	var rle CDERLEInt64
	if err := EncodeCDERLEInt64Into(&rle, flatInts, nil); err != nil {
		b.Fatal(err)
	}
	b.Run("RLE_SumCountMinMax_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			agg, err := rle.SumCountMinMax()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = agg.Sum
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_SumCountMinMax_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var sum CDEInt128
			mn, mx := flatInts[0], flatInts[0]
			for _, v := range flatInts {
				sum = sum.AddInt64(v)
				if v < mn {
					mn = v
				}
				if v > mx {
					mx = v
				}
			}
			cdeBenchSumSink = sum
			cdeBenchSink = uint64(mn ^ mx)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	// 2. Dict-code-direct LIKE filter + GROUP BY vs raw [][]byte scan.
	vocab := []string{
		"https://vibedb.io/docs/sql",
		"https://vibedb.io/blog/release",
		"https://api.example.com/v1/query",
		"https://api.example.com/v1/ingest",
		"https://cdn.static.net/assets/app.js",
		"https://cdn.static.net/assets/style.css",
		"http://localhost:8080/healthz",
		"http://localhost:8080/metrics",
	}
	rawStrs := make([][]byte, n)
	vals := make([]int64, n)
	rng := rand.New(rand.NewPCG(7, 13))
	for i := range n {
		rawStrs[i] = []byte(vocab[rng.IntN(len(vocab))])
		vals[i] = int64(i & 255)
	}
	var dc CDEDictColumn
	if err := EncodeCDEDictColumnInto(&dc, rawStrs, nil); err != nil {
		b.Fatal(err)
	}
	var df CDEDictFilterScratch
	likePat := []byte("https://vibedb.io/%")
	b.Run("Dict_LIKE_Count_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := dc.PrepareLike(likePat, &df); err != nil {
				b.Fatal(err)
			}
			cdeBenchSink = dc.CountMatching(&df)
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_LIKE_Count_1M", func(b *testing.B) {
		prefix := []byte("https://vibedb.io/")
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var cnt uint64
			for _, s := range rawStrs {
				if bytes.HasPrefix(s, prefix) {
					cnt++
				}
			}
			cdeBenchSink = cnt
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	var dg CDEDictGroupScratch
	b.Run("Dict_GroupBy_SumCount_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := dc.GroupBySumCount(vals, nil, &dg); err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = dg.Sums[0]
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_GroupBy_SumCount_1M", func(b *testing.B) {
		m := make(map[string]CDEInt128, len(vocab))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			clear(m)
			for i, s := range rawStrs {
				k := string(s)
				m[k] = m[k].AddInt64(vals[i])
			}
			cdeBenchSumSink = m[vocab[0]]
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	// 3. FSST symbol-space prefix filter vs full decode + HasPrefix.
	var fc CDEFSSTColumn
	if err := EncodeCDEFSSTColumnInto(&fc, rawStrs, nil); err != nil {
		b.Fatal(err)
	}
	var ff CDEFSSTFilterScratch
	prefix := []byte("http://localhost:8080")
	b.Run("FSST_Prefix_SymbolSpace_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			cnt, err := fc.FilterPrefixCount(prefix, &ff)
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSink = cnt
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("FSST_DecodeThenPrefix_1M", func(b *testing.B) {
		var buf []byte
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var cnt uint64
			for i := range n {
				var err error
				buf, _, err = fc.DecodeRowInto(buf[:0], i)
				if err != nil {
					b.Fatal(err)
				}
				if bytes.HasPrefix(buf, prefix) {
					cnt++
				}
			}
			cdeBenchSink = cnt
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})

	// 4. FOR-direct & FOR-delta-direct SUM vs flat []int64 SUM (bw=8 & arithmetic).
	forVals := make([]int64, n)
	arithVals := make([]int64, n)
	for i := range n {
		forVals[i] = 1_000_000 + int64(i&255)
		arithVals[i] = 1_700_000_000 + int64(i)*10
	}
	var forCol CDEFORColumn
	var fdCol, fdArith CDEFORDeltaColumn
	if err := EncodeCDEFORColumnInto(&forCol, forVals, nil); err != nil {
		b.Fatal(err)
	}
	if err := EncodeCDEFORDeltaColumnInto(&fdCol, forVals); err != nil {
		b.Fatal(err)
	}
	if err := EncodeCDEFORDeltaColumnInto(&fdArith, arithVals); err != nil {
		b.Fatal(err)
	}
	b.Run("FOR_Sum_bw8_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			s, _, err := forCol.Sum()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("FORDelta_Sum_nonarith_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			s, _, err := fdCol.Sum()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("FORDelta_Sum_arith_O1_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			s, _, err := fdArith.Sum()
			if err != nil {
				b.Fatal(err)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("Flat_Sum_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var s CDEInt128
			for _, v := range forVals {
				s = s.AddInt64(v)
			}
			cdeBenchSumSink = s
		}
		b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}
