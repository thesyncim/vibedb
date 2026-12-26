package columnbatch

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func buildBenchStripe(colType ColType, rows int, enc Encoding, payload []byte) []byte {
	var buf []byte
	buf = append(buf, StripeMagic[0], StripeMagic[1], StripeMagic[2], StripeMagic[3], StripeVersion, 0)
	buf = binary.LittleEndian.AppendUint16(buf, 1)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(rows))
	buf = binary.LittleEndian.AppendUint32(buf, 0)
	buf = binary.LittleEndian.AppendUint16(buf, 1)
	buf = append(buf, 'c', uint8(colType), uint8(enc), colFlagAllValid, 0)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = append(buf, payload...)
	binary.LittleEndian.PutUint32(buf[12:16], computeStripeCRC(buf))
	return buf
}

func TestCompressedOpsInt64RangeAndTimeBuckets(t *testing.T) {
	rng := rand.New(rand.NewSource(404))
	var wb WideBatch
	wb.ResetSchema(ColSpec{Name: "ts", Type: TypeInt64})
	const rows = 8192
	ts := int64(1_700_000_000)
	rawVals := make([]int64, rows)
	nulls := make([]bool, rows)
	for i := 0; i < rows; i++ {
		if i%37 == 0 || (i >= 128 && i < 192) {
			nulls[i] = true
			wb.Cols[0].AppendWideNull()
		} else {
			ts += 10 + int64(rng.Intn(5)-2)
			if i%512 == 0 {
				ts += 1_000_000 // periodic gap so EncDoD strictly beats fixed-width DeltaFOR
			}
			rawVals[i] = ts
			wb.Cols[0].AppendWideInt64(ts)
		}
	}
	wb.Rows = rows

	stripe, err := EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	ci, err := locateStripeCol(stripe, 0)
	if err != nil {
		t.Fatalf("locateStripeCol: %v", err)
	}
	if ci.enc != EncDoD {
		t.Fatalf("expected EncDoD on wide timestamp stripe, got %v", ci.enc)
	}

	var sc CompressedOpScratch
	var got []uint32
	ranges := []struct {
		lo, hi       int64
		hasLo, hasHi bool
	}{
		{0, 100, true, true},                        // completely disjoint low
		{ts + 1000, ts + 2000, true, true},          // completely disjoint high
		{rawVals[0], rawVals[rows-1], false, false}, // unbounded all non-null
		{1_700_010_000, 1_700_050_000, true, true},  // straddles boundaries + contained blocks
		{1_700_020_000, 0, true, false},             // lower-only
		{0, 1_700_020_000, false, true},             // upper-only
		{1_700_050_000, 1_700_010_000, true, true},  // empty lo > hi
		{1_700_000_000, 1_710_000_000, true, true},  // straddles gap spikes
	}
	for _, r := range ranges {
		var ok bool
		got, ok, err = FilterEncodedInt64Range(stripe, 0, r.lo, r.hi, r.hasLo, r.hasHi, got, &sc)
		if err != nil || !ok {
			t.Fatalf("FilterEncodedInt64Range(%+v): ok=%v err=%v", r, ok, err)
		}
		var want []uint32
		for i := 0; i < rows; i++ {
			if nulls[i] {
				continue
			}
			v := rawVals[i]
			if (!r.hasLo || v >= r.lo) && (!r.hasHi || v <= r.hi) {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("range %+v mismatch: got len=%d want len=%d", r, len(got), len(want))
		}
	}

	if allocs := testing.AllocsPerRun(50, func() {
		var ok bool
		got, ok, err = FilterEncodedInt64Range(stripe, 0, 1_700_010_000, 1_700_050_000, true, true, got, &sc)
		if err != nil || !ok {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FilterEncodedInt64Range warm allocs = %.2f, want 0", allocs)
	}

	// Time bucket aggregation (positive and negative timestamps).
	var buckets []TimeBucketCount
	buckets, ok, err := AggregateEncodedTimeBuckets(stripe, 0, 3600, buckets, &sc)
	if err != nil || !ok {
		t.Fatalf("AggregateEncodedTimeBuckets: ok=%v err=%v", ok, err)
	}
	wantMap := map[int64]uint64{}
	for i := 0; i < rows; i++ {
		if !nulls[i] {
			wantMap[floorDivInt64(rawVals[i], 3600)]++
		}
	}
	if len(buckets) != len(wantMap) {
		t.Fatalf("bucket count got %d want %d", len(buckets), len(wantMap))
	}
	for _, b := range buckets {
		if wantMap[b.Bucket] != b.Count {
			t.Fatalf("bucket %d: got %d want %d", b.Bucket, b.Count, wantMap[b.Bucket])
		}
	}
	if allocs := testing.AllocsPerRun(50, func() {
		var ok bool
		buckets, ok, err = AggregateEncodedTimeBuckets(stripe, 0, 3600, buckets, &sc)
		if err != nil || !ok {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("AggregateEncodedTimeBuckets warm allocs = %.2f, want 0", allocs)
	}
}

func TestCompressedOpsFloat64Range(t *testing.T) {
	rng := rand.New(rand.NewSource(505))
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "price", Type: TypeFloat64})
	const rows = 1024
	for i := 0; i < rows; i++ {
		switch {
		case i == 0:
			src.Cols[0].AppendFloat64(math.Copysign(0, -1))
		case i == 1:
			src.Cols[0].AppendFloat64(math.NaN())
		case i == 2:
			src.Cols[0].AppendFloat64(math.Inf(1))
		case i == 3:
			src.Cols[0].AppendFloat64(math.Inf(-1))
		case i%29 == 0:
			src.Cols[0].AppendNull()
		default:
			src.Cols[0].AppendFloat64(float64(rng.Intn(10000)-5000) / 100.0)
		}
	}
	src.Rows = rows

	stripe, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var sc CompressedOpScratch
	var got []uint32
	cases := []struct {
		lo, hi       float64
		hasLo, hasHi bool
	}{
		{0.0, 0.0, true, true},        // must match -0.0
		{-10.25, 25.50, true, true},   // straddling
		{500.0, 1000.0, true, true},   // disjoint normal, must still match +Inf if unbounded
		{500.0, 0, true, false},       // matches +Inf exception
		{math.NaN(), 10, true, true},  // NaN bound -> empty
		{-1000.0, 1000.0, true, true}, // full normal
	}
	for _, tc := range cases {
		var ok bool
		got, ok, err = FilterEncodedFloat64Range(stripe, 0, tc.lo, tc.hi, tc.hasLo, tc.hasHi, got, &sc)
		if err != nil || !ok {
			t.Fatalf("FilterEncodedFloat64Range(%+v): ok=%v err=%v", tc, ok, err)
		}
		var want []uint32
		for i := 0; i < rows; i++ {
			if src.Cols[0].IsNull(i) {
				continue
			}
			v := src.Cols[0].F64[i]
			if math.IsNaN(v) || (tc.hasLo && math.IsNaN(tc.lo)) || (tc.hasHi && math.IsNaN(tc.hi)) {
				continue
			}
			if (!tc.hasLo || v >= tc.lo) && (!tc.hasHi || v <= tc.hi) {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("float range %+v mismatch: got %v want %v", tc, got, want)
		}
	}

	if allocs := testing.AllocsPerRun(50, func() {
		var ok bool
		got, ok, err = FilterEncodedFloat64Range(stripe, 0, -10.25, 25.50, true, true, got, &sc)
		if err != nil || !ok {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FilterEncodedFloat64Range warm allocs = %.2f, want 0", allocs)
	}
}

func TestJoinEncodedDictStripes(t *testing.T) {
	buildBatch := GetBatch()
	defer PutBatch(buildBatch)
	probeBatch := GetBatch()
	defer PutBatch(probeBatch)
	buildBatch.ResetSchema(ColSpec{Name: "k", Type: TypeBytes})
	probeBatch.ResetSchema(ColSpec{Name: "k", Type: TypeBytes})

	buildKeys := []string{"alpha", "beta", "gamma", "delta"}
	probeKeys := []string{"beta", "gamma", "epsilon", "zeta"}
	const bRows, pRows = 64, 96
	for i := 0; i < bRows; i++ {
		if i%17 == 0 {
			buildBatch.Cols[0].AppendNull()
		} else {
			buildBatch.Cols[0].AppendString(buildKeys[i%len(buildKeys)])
		}
	}
	buildBatch.Rows = bRows
	for i := 0; i < pRows; i++ {
		if i%13 == 0 {
			probeBatch.Cols[0].AppendNull()
		} else {
			probeBatch.Cols[0].AppendString(probeKeys[i%len(probeKeys)])
		}
	}
	probeBatch.Rows = pRows

	bStripe, err := EncodeBatch(nil, buildBatch)
	if err != nil {
		t.Fatal(err)
	}
	pStripe, err := EncodeBatch(nil, probeBatch)
	if err != nil {
		t.Fatal(err)
	}

	var sc CompressedOpScratch
	var cm EncodedDictCodeMap
	ok, err := BuildEncodedDictCodeMap(bStripe, 0, pStripe, 0, &cm, &sc)
	if err != nil || !ok {
		t.Fatalf("BuildEncodedDictCodeMap: ok=%v err=%v", ok, err)
	}
	if cm.MatchedCount != 2 {
		t.Fatalf("MatchedCount = %d, want 2", cm.MatchedCount)
	}

	// Verify Inner, Semi, Anti parity against reference loops.
	var pairs []JoinPair
	for _, mode := range []JoinMode{JoinInner, JoinSemi, JoinAnti} {
		pairs, ok, err = JoinEncodedDictStripes(bStripe, 0, pStripe, 0, mode, &cm, pairs, &sc)
		if err != nil || !ok {
			t.Fatalf("JoinEncodedDictStripes(mode=%d): ok=%v err=%v", mode, ok, err)
		}
		var want []JoinPair
		for pr := 0; pr < pRows; pr++ {
			if probeBatch.Cols[0].IsNull(pr) {
				continue
			}
			pk := probeBatch.Cols[0].Bytes(pr)
			matched := false
			for br := 0; br < bRows; br++ {
				if !buildBatch.Cols[0].IsNull(br) && bytes.Equal(buildBatch.Cols[0].Bytes(br), pk) {
					matched = true
					if mode == JoinInner {
						want = append(want, JoinPair{BuildRow: uint32(br), ProbeRow: uint32(pr)})
					}
				}
			}
			if mode == JoinSemi && matched {
				want = append(want, JoinPair{ProbeRow: uint32(pr)})
			}
			if mode == JoinAnti && !matched {
				want = append(want, JoinPair{ProbeRow: uint32(pr)})
			}
		}
		if !slices.Equal(pairs, want) {
			t.Fatalf("mode %d mismatch: got len=%d want len=%d", mode, len(pairs), len(want))
		}
	}

	// Zero allocations warm on BuildEncodedDictCodeMap and JoinEncodedDictStripes.
	if allocs := testing.AllocsPerRun(50, func() {
		if _, err := BuildEncodedDictCodeMap(bStripe, 0, pStripe, 0, &cm, &sc); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("BuildEncodedDictCodeMap warm allocs = %.2f, want 0", allocs)
	}
	pairs = make([]JoinPair, 0, 2048)
	if allocs := testing.AllocsPerRun(50, func() {
		var ok bool
		pairs, ok, err = JoinEncodedDictStripes(bStripe, 0, pStripe, 0, JoinInner, &cm, pairs, &sc)
		if err != nil || !ok {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("JoinEncodedDictStripes warm allocs = %.2f, want 0", allocs)
	}
}

func TestCompressedOpsDictFilterAndGroupBy(t *testing.T) {
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(
		ColSpec{Name: "region", Type: TypeBytes},
		ColSpec{Name: "qty", Type: TypeInt64},
		ColSpec{Name: "amt", Type: TypeFloat64},
	)
	regions := []string{"ap-east-1", "ap-south-1", "ca-central-1", "eu-central-1", "eu-west-1", "us-east-1", "us-west-2"}
	const rows = 512
	for i := 0; i < rows; i++ {
		if i%23 == 0 {
			src.Cols[0].AppendNull()
		} else {
			src.Cols[0].AppendString(regions[i%len(regions)])
		}
		if i%31 == 0 {
			src.Cols[1].AppendNull()
			src.Cols[2].AppendNull()
		} else {
			src.Cols[1].AppendInt64(int64(i%10 + 1))
			src.Cols[2].AppendFloat64(float64((i%100)+1) / 4.0)
		}
	}
	src.Rows = rows

	stripe, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatal(err)
	}
	var sc CompressedOpScratch
	var got []uint32

	// Eq
	got, ok, err := FilterEncodedDictEq(stripe, 0, []byte("eu-west-1"), got, &sc)
	if err != nil || !ok {
		t.Fatalf("FilterEncodedDictEq: ok=%v err=%v", ok, err)
	}
	for _, r := range got {
		if string(src.Cols[0].Bytes(int(r))) != "eu-west-1" {
			t.Fatalf("row %d wrong region", r)
		}
	}

	// Range
	got, ok, err = FilterEncodedDictRange(stripe, 0, []byte("ca-central-1"), []byte("eu-west-1"), true, true, got, &sc)
	if err != nil || !ok {
		t.Fatalf("FilterEncodedDictRange: ok=%v err=%v", ok, err)
	}
	var wantRange []uint32
	for i := 0; i < rows; i++ {
		if !src.Cols[0].IsNull(i) {
			s := string(src.Cols[0].Bytes(i))
			if s >= "ca-central-1" && s <= "eu-west-1" {
				wantRange = append(wantRange, uint32(i))
			}
		}
	}
	if !slices.Equal(got, wantRange) {
		t.Fatalf("FilterEncodedDictRange mismatch: got %d want %d", len(got), len(wantRange))
	}

	// Like
	got, ok, err = FilterEncodedDictLike(stripe, 0, "EU-%", true, got, &sc)
	if err != nil || !ok {
		t.Fatalf("FilterEncodedDictLike: ok=%v err=%v", ok, err)
	}
	var wantLike []uint32
	for i := 0; i < rows; i++ {
		if !src.Cols[0].IsNull(i) && strings.HasPrefix(string(src.Cols[0].Bytes(i)), "eu-") {
			wantLike = append(wantLike, uint32(i))
		}
	}
	if !slices.Equal(got, wantLike) {
		t.Fatalf("FilterEncodedDictLike mismatch: got %d want %d", len(got), len(wantLike))
	}

	// Non-ASCII case-insensitive LIKE must fail safe (handled=false).
	_, ok, err = FilterEncodedDictLike(stripe, 0, "%é%", true, got, &sc)
	if err != nil || ok {
		t.Fatalf("expected non-ASCII case-insensitive LIKE to return ok=false, got ok=%v err=%v", ok, err)
	}

	// Zero-alloc checks.
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = FilterEncodedDictEq(stripe, 0, []byte("eu-west-1"), got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FilterEncodedDictEq warm allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = FilterEncodedDictRange(stripe, 0, []byte("ca-central-1"), []byte("eu-west-1"), true, true, got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FilterEncodedDictRange warm allocs = %.2f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = FilterEncodedDictLike(stripe, 0, "EU-%", true, got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FilterEncodedDictLike warm allocs = %.2f, want 0", allocs)
	}

	// GroupBy COUNT/SUM/MIN/MAX
	var aggs []DictGroupAgg
	aggs, ok, err = GroupByEncodedDict(stripe, 0, 1, DictAggSumInt64, aggs, &sc)
	if err != nil || !ok {
		t.Fatalf("GroupByEncodedDict(SumInt64): ok=%v err=%v", ok, err)
	}
	wantSum := map[string]int64{}
	for i := 0; i < rows; i++ {
		if !src.Cols[0].IsNull(i) && !src.Cols[1].IsNull(i) {
			wantSum[string(src.Cols[0].Bytes(i))] += src.Cols[1].I64[i]
		}
	}
	if len(aggs) != len(wantSum) {
		t.Fatalf("group count got %d want %d", len(aggs), len(wantSum))
	}
	for _, g := range aggs {
		key := regions[g.Code] // regions is already sorted lexicographically!
		if wantSum[key] != g.IntVal {
			t.Fatalf("group %s sum got %d want %d", key, g.IntVal, wantSum[key])
		}
	}
	if allocs := testing.AllocsPerRun(50, func() {
		aggs, _, err = GroupByEncodedDict(stripe, 0, 1, DictAggSumInt64, aggs, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("GroupByEncodedDict warm allocs = %.2f, want 0", allocs)
	}
}

func TestCompressedOpsTextMatch(t *testing.T) {
	// 1. EncFSST MatchEncodedTextEq & MatchEncodedTextLike
	const rows = 256
	fsstSrc := GetBatch()
	defer PutBatch(fsstSrc)
	fsstSrc.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	for i := 0; i < rows; i++ {
		fsstSrc.Cols[0].AppendString(fmt.Sprintf("svc=api env=prod req=%d path=/v1/items/%d code=%d", i, 1000+i, 200+(i%3)*100))
	}
	fsstSrc.Rows = rows
	var enc StripeEncoder
	fsstBytes, ok := enc.tryEncodeFSST(&fsstSrc.Cols[0], rows, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeFSST failed")
	}
	fsstStripe := craftSingleColStripe(t, TypeBytes, rows, EncFSST, fsstBytes)

	var sc CompressedOpScratch
	var got []uint32
	target := fsstSrc.Cols[0].Bytes(42)
	got, ok, err := MatchEncodedTextEq(fsstStripe, 0, target, got, &sc)
	if err != nil || !ok || !slices.Equal(got, []uint32{42}) {
		t.Fatalf("FSST Eq: got=%v ok=%v err=%v", got, ok, err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = MatchEncodedTextEq(fsstStripe, 0, target, got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FSST MatchEncodedTextEq warm allocs = %.2f, want 0", allocs)
	}

	got, ok, err = MatchEncodedTextLike(fsstStripe, 0, "%code=400%", false, got, &sc)
	if err != nil || !ok {
		t.Fatalf("FSST Like: ok=%v err=%v", ok, err)
	}
	var want []uint32
	for i := 0; i < rows; i++ {
		if strings.Contains(string(fsstSrc.Cols[0].Bytes(i)), "code=400") {
			want = append(want, uint32(i))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("FSST Like mismatch: got %d want %d", len(got), len(want))
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = MatchEncodedTextLike(fsstStripe, 0, "%code=400%", false, got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("FSST MatchEncodedTextLike warm allocs = %.2f, want 0", allocs)
	}

	// 2. EncTemplate MatchEncodedTextEq & MatchEncodedTextLike (static hit/skip + residual)
	tplSrc := GetBatch()
	defer PutBatch(tplSrc)
	tplSrc.ResetSchema(ColSpec{Name: "log", Type: TypeBytes})
	for i := 0; i < rows; i++ {
		tplSrc.Cols[0].AppendString(fmt.Sprintf("INFO service=payments user=%d amount=%d status=ok", 1000+i, i*5))
	}
	tplSrc.Rows = rows
	tplBytes, ok, err := enc.tryEncodeTemplate(&tplSrc.Cols[0], rows, math.MaxInt)
	if err != nil || !ok {
		t.Fatalf("tryEncodeTemplate: ok=%v err=%v", ok, err)
	}
	tplStripe := craftSingleColStripe(t, TypeBytes, rows, EncTemplate, tplBytes)

	// Static miss: skips entire template without touching any slot sub-stripes!
	missNeedle := []byte("ERROR never matches")
	got, ok, err = MatchEncodedTextEq(tplStripe, 0, missNeedle, got, &sc)
	if err != nil || !ok || len(got) != 0 {
		t.Fatalf("Template static miss Eq: got=%v ok=%v err=%v", got, ok, err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = MatchEncodedTextEq(tplStripe, 0, missNeedle, got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("Template static-miss Eq warm allocs = %.2f, want 0", allocs)
	}

	// Static substring guaranteed hit: emits all rows without touching slots!
	got, ok, err = MatchEncodedTextLike(tplStripe, 0, "%service=payments%", false, got, &sc)
	if err != nil || !ok || len(got) != rows {
		t.Fatalf("Template static hit Like: len=%d want=%d ok=%v err=%v", len(got), rows, ok, err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, err = MatchEncodedTextLike(tplStripe, 0, "%service=payments%", false, got, &sc)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("Template static-hit Like warm allocs = %.2f, want 0", allocs)
	}

	// Exact match hitting a specific row inside slots.
	tplTarget := tplSrc.Cols[0].Bytes(99)
	got, ok, err = MatchEncodedTextEq(tplStripe, 0, tplTarget, got, &sc)
	if err != nil || !ok || !slices.Equal(got, []uint32{99}) {
		t.Fatalf("Template Eq row 99: got=%v ok=%v err=%v", got, ok, err)
	}
}

func TestWideStripeRoundTripAndFailClosed(t *testing.T) {
	var wb WideBatch
	wb.ResetSchema(
		ColSpec{Name: "ts", Type: TypeInt64},
		ColSpec{Name: "val", Type: TypeFloat64},
		ColSpec{Name: "tag", Type: TypeBytes},
	)
	const rows = MaxWideStripeRows // 65536
	for i := 0; i < rows; i++ {
		wb.Cols[0].AppendWideInt64(1_700_000_000 + int64(i)*100)
		wb.Cols[1].AppendWideFloat64(float64(i%1000) / 100.0)
		wb.Cols[2].AppendWideString(fmt.Sprintf("region-%02d", i%12))
	}
	wb.Rows = rows

	stripe, err := EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe(65536): %v", err)
	}
	nCols, nRows, err := ValidateWideStripe(stripe)
	if err != nil || nCols != 3 || nRows != rows {
		t.Fatalf("ValidateWideStripe: cols=%d rows=%d err=%v", nCols, nRows, err)
	}
	// Standard MaxBatchRows decoder MUST reject wide stripe with ErrBoundsExceeded.
	stdDst := GetBatch()
	defer PutBatch(stdDst)
	if err := DecodeBatchInto(stdDst, stripe); err != ErrBoundsExceeded {
		t.Fatalf("DecodeBatchInto on wide stripe: got %v, want ErrBoundsExceeded", err)
	}

	// Chunked decode across first, middle, and last 4096-row windows.
	for _, start := range []int{0, 16384, rows - MaxBatchRows} {
		if err := DecodeWideStripeChunkInto(stdDst, stripe, start, MaxBatchRows, nil); err != nil {
			t.Fatalf("DecodeWideStripeChunkInto(start=%d): %v", start, err)
		}
		if stdDst.Rows != MaxBatchRows {
			t.Fatalf("chunk rows=%d want %d", stdDst.Rows, MaxBatchRows)
		}
		for k := 0; k < MaxBatchRows; k++ {
			if stdDst.Cols[0].I64[k] != wb.Cols[0].I64[start+k] {
				t.Fatalf("chunk %d row %d ts mismatch", start, k)
			}
			if math.Float64bits(stdDst.Cols[1].F64[k]) != math.Float64bits(wb.Cols[1].F64[start+k]) {
				t.Fatalf("chunk %d row %d val mismatch", start, k)
			}
			if !bytes.Equal(stdDst.Cols[2].Bytes(k), wb.Cols[2].Bytes(start+k)) {
				t.Fatalf("chunk %d row %d tag mismatch", start, k)
			}
		}
	}
}

func BenchmarkNewCodecsVsLZ4(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	const rows = 4096

	// 1. Timestamps: EncDoD vs LZ4+decompress
	tsBatch := &Batch{}
	tsBatch.ResetSchema(ColSpec{Name: "ts", Type: TypeInt64})
	ts := int64(1_735_000_000_000_000_000)
	rawTS := make([]byte, rows*8)
	for i := 0; i < rows; i++ {
		ts += 10_000_000 + int64(rng.Intn(9)-4)
		if i%512 == 0 {
			ts += 1_000_000_000
		}
		tsBatch.Cols[0].AppendInt64(ts)
		binary.LittleEndian.PutUint64(rawTS[i*8:i*8+8], uint64(ts))
	}
	tsBatch.Rows = rows
	tsStripe, _ := EncodeBatch(nil, tsBatch)
	var lz4Comp lz4.Compressor
	lz4TS := make([]byte, lz4.CompressBlockBound(len(rawTS)))
	lz4TSLen, _ := lz4Comp.CompressBlock(rawTS, lz4TS)
	b.Logf("timestamps(%d): EncDoD=%dB vs LZ4=%dB", rows, len(tsStripe), lz4TSLen)

	var sc CompressedOpScratch
	var dst []uint32
	b.Run("DoD_FilterRange_ZeroDecompress", func(b *testing.B) {
		b.SetBytes(int64(rows * 8))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = FilterEncodedInt64Range(tsStripe, 0, ts-5_000_000_000, ts, true, true, dst, &sc)
		}
	})

	// 2. Metrics float64: EncALP vs raw
	fBatch := &Batch{}
	fBatch.ResetSchema(ColSpec{Name: "latency", Type: TypeFloat64})
	for i := 0; i < rows; i++ {
		fBatch.Cols[0].AppendFloat64(float64(rng.Intn(10000)) / 100.0)
	}
	fBatch.Rows = rows
	fStripe, _ := EncodeBatch(nil, fBatch)
	b.Logf("metrics_f64(%d): EncALP=%dB vs raw=%dB", rows, len(fStripe), rows*8)
	b.Run("ALP_FilterRange_ZeroDecompress", func(b *testing.B) {
		b.SetBytes(int64(rows * 8))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = FilterEncodedFloat64Range(fStripe, 0, 10.0, 20.0, true, true, dst, &sc)
		}
	})

	// 3. Structured logs: EncTemplate vs EncFSST vs LZ4
	logBatch := &Batch{}
	logBatch.ResetSchema(ColSpec{Name: "log", Type: TypeBytes})
	rawLogLen := 0
	for i := 0; i < rows; i++ {
		line := fmt.Sprintf("INFO service=orders host=prod-%d.internal req=%d path=/api/v1/orders/%d status=%d latency=%dms",
			i%16, 100000+i, 50000+i, 200+(i%4)*100, 1+i%30)
		rawLogLen += len(line)
		logBatch.Cols[0].AppendString(line)
	}
	logBatch.Rows = rows
	var enc StripeEncoder
	tplBytes, _, _ := enc.tryEncodeTemplate(&logBatch.Cols[0], rows, math.MaxInt)
	fsstBytes, _ := enc.tryEncodeFSST(&logBatch.Cols[0], rows, math.MaxInt)
	lz4LogBuf := make([]byte, lz4.CompressBlockBound(len(logBatch.Cols[0].Arena)))
	lz4LogLen, _ := lz4Comp.CompressBlock(logBatch.Cols[0].Arena, lz4LogBuf)
	tplStripe := buildBenchStripe(TypeBytes, rows, EncTemplate, tplBytes)
	fsstStripe := buildBenchStripe(TypeBytes, rows, EncFSST, fsstBytes)
	b.Logf("logs(%d, raw=%dB): EncTemplate=%dB EncFSST=%dB LZ4=%dB", rows, rawLogLen, len(tplBytes), len(fsstBytes), lz4LogLen)

	b.Run("Template_LikeStaticHit", func(b *testing.B) {
		b.SetBytes(int64(rawLogLen))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = MatchEncodedTextLike(tplStripe, 0, "%service=orders%", false, dst, &sc)
		}
	})
	b.Run("FSST_LikeSubstring_ZeroDecompress", func(b *testing.B) {
		b.SetBytes(int64(rawLogLen))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			dst, _, _ = MatchEncodedTextLike(fsstStripe, 0, "%status=500%", false, dst, &sc)
		}
	})

	// 4. Equi-JOIN on EncDict
	bBatch := &Batch{}
	bBatch.ResetSchema(ColSpec{Name: "region", Type: TypeBytes})
	pBatch := &Batch{}
	pBatch.ResetSchema(ColSpec{Name: "region", Type: TypeBytes})
	for i := 0; i < rows; i++ {
		bBatch.Cols[0].AppendString(fmt.Sprintf("region-%03d", i%128))
		pBatch.Cols[0].AppendString(fmt.Sprintf("region-%03d", i%192))
	}
	bBatch.Rows = rows
	pBatch.Rows = rows
	bStripe, _ := EncodeBatch(nil, bBatch)
	pStripe, _ := EncodeBatch(nil, pBatch)
	var cm EncodedDictCodeMap
	_, _ = BuildEncodedDictCodeMap(bStripe, 0, pStripe, 0, &cm, &sc)
	pairs := make([]JoinPair, 0, 16384)
	b.Run("Dict_SemiJoin_ZeroDecompress", func(b *testing.B) {
		b.SetBytes(int64(rows))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			pairs, _, _ = JoinEncodedDictStripes(bStripe, 0, pStripe, 0, JoinSemi, &cm, pairs, &sc)
		}
	})
}
