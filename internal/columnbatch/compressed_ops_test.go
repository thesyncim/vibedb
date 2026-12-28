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

func TestGroupByFloatDictionaryZeroAlloc(t *testing.T) {
	// Two disjoint runs per key exercise both initialization and accumulation.
	var keys []byte
	for _, n := range []uint32{2, 2, 1, 1} {
		keys = binary.LittleEndian.AppendUint32(keys, n)
	}
	keys = append(keys, "ab"...)
	keys = binary.LittleEndian.AppendUint32(keys, 4)
	for _, code := range []uint16{0, 1, 0, 1} {
		keys = binary.LittleEndian.AppendUint16(keys, 2)
		keys = binary.LittleEndian.AppendUint16(keys, code)
	}
	negZero := math.Copysign(0, -1)
	values := []byte{4, 0, 2}
	for _, v := range []float64{negZero, 0, math.NaN(), -4.5} {
		values = binary.LittleEndian.AppendUint64(values, math.Float64bits(v))
	}
	values = packUint32(values, []uint32{0, 1, 2, 1, 3, 1, 3, 1}, 2)
	stripe := buildCraftedStripe(8,
		craftedCol{name: "key", colType: TypeBytes, enc: EncRLE, flags: colFlagAllValid, payload: keys},
		craftedCol{name: "val", colType: TypeFloat64, enc: EncDict, flags: colFlagAllValid, payload: values},
	)

	var sc CompressedOpScratch
	var got []DictGroupAgg
	for _, tc := range []struct {
		op   DictAggOp
		want float64
	}{{DictAggSumFloat64, -4.5}, {DictAggMinFloat64, -4.5}, {DictAggMaxFloat64, negZero}} {
		allocs := testing.AllocsPerRun(25, func() {
			var ok bool
			var err error
			got, ok, err = GroupByEncodedDict(stripe, 0, 1, tc.op, got, &sc)
			if err != nil || !ok || len(got) != 2 || got[0].Code != 0 || got[0].Count != 4 ||
				got[1].Code != 1 || got[1].Count != 4 || !math.IsNaN(got[1].FloatVal) ||
				math.Float64bits(got[0].FloatVal) != math.Float64bits(tc.want) {
				t.Fatalf("op %d got %+v, ok=%v err=%v", tc.op, got, ok, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("op %d warm allocs = %.2f, want 0", tc.op, allocs)
		}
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
	if allocs := testing.AllocsPerRun(50, func() {
		got, ok, err = MatchEncodedTextEq(tplStripe, 0, tplTarget, got, &sc)
		if err != nil || !ok || !slices.Equal(got, []uint32{99}) {
			t.Fatalf("template slot match got=%v ok=%v err=%v", got, ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("template slot match warm allocs = %.2f, want 0", allocs)
	}
}

func TestTemplateDictionarySlotAndResidualZeroAlloc(t *testing.T) {
	// Five distinct strings force three-bit codes. The dictionary filter
	// unpacks those codes into scratch also used for the outer template IDs.
	const n = 20
	var col Column
	col.Init(ColSpec{Name: "x", Type: TypeBytes})
	var ids [2 * n]uint32
	for i := range n {
		col.AppendString(fmt.Sprintf("word%d", i%5))
		ids[2*i+1] = 1
	}
	var enc StripeEncoder
	dict, ok, err := enc.tryEncodeDictBytes(&col, n, math.MaxInt)
	if err != nil || !ok {
		t.Fatalf("encode dictionary ok=%v err=%v", ok, err)
	}

	// Alternate "x=wordN" template rows with unprefixed residual rows.
	data := packUint32([]byte{1, n, 0, 0, 0, 1}, ids[:], 1)
	data = binary.LittleEndian.AppendUint32(data, n)
	data = append(data, 1, 2, 0, 0, 0, 'x', '=', tplSlotBytes)
	for range 2 {
		data = append(data, byte(EncDict))
		data = binary.LittleEndian.AppendUint32(data, uint32(len(dict)))
		data = append(data, dict...)
	}
	stripe := craftSingleColStripe(t, TypeBytes, 2*n, EncTemplate, data)
	slotNeedle, residualNeedle := []byte("x=word3"), []byte("word3")
	var sc CompressedOpScratch
	var got []uint32
	if allocs := testing.AllocsPerRun(25, func() {
		got, ok, err = MatchEncodedTextEq(stripe, 0, slotNeedle, got, &sc)
		if err != nil || !ok || !slices.Equal(got, []uint32{6, 16, 26, 36}) {
			t.Fatalf("slot equality got=%v ok=%v err=%v", got, ok, err)
		}
		got, ok, err = MatchEncodedTextEq(stripe, 0, residualNeedle, got, &sc)
		if err != nil || !ok || !slices.Equal(got, []uint32{7, 17, 27, 37}) {
			t.Fatalf("residual equality got=%v ok=%v err=%v", got, ok, err)
		}
		got, ok, err = MatchEncodedTextLikeRange(stripe, 0, "word3", false, 8, 39, got, &sc)
		if err != nil || !ok || !slices.Equal(got, []uint32{17, 27, 37}) {
			t.Fatalf("residual LIKE got=%v ok=%v err=%v", got, ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("template dictionary warm allocs = %.2f, want 0", allocs)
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

func TestMatchEncodedTextLikeRange(t *testing.T) {
	const rows = 512
	var b Batch
	b.ResetSchema(
		ColSpec{Name: "c_const", Type: TypeBytes},
		ColSpec{Name: "c_rle", Type: TypeBytes},
		ColSpec{Name: "c_dict", Type: TypeBytes},
		ColSpec{Name: "c_fsst", Type: TypeBytes},
		ColSpec{Name: "c_tpl", Type: TypeBytes},
	)
	for i := 0; i < rows; i++ {
		b.Cols[0].AppendString("constant-needle-val")
		b.Cols[1].AppendString(fmt.Sprintf("svc-%02d", i/64))
		b.Cols[2].AppendString(fmt.Sprintf("tag-%02d", i%12))
		if i == 135 || i == 199 || i == 300 {
			b.Cols[3].AppendString(fmt.Sprintf("request failed err=upstream_timeout id=%d path=/api/v1/items/%d", i, i*7))
		} else {
			b.Cols[3].AppendString(fmt.Sprintf("request completed status=200 id=%d path=/api/v1/orders/%d", i, i*13))
		}
		if i%5 == 0 {
			b.Cols[4].AppendNull()
		} else if i == 141 || i == 257 {
			b.Cols[4].AppendString(fmt.Sprintf("ERR code=504 msg=upstream_timeout req=%d", i))
		} else {
			b.Cols[4].AppendString(fmt.Sprintf("INFO code=200 msg=ok req=%d", i))
		}
	}
	b.Rows = rows
	stripe, err := EncodeBatch(nil, &b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var sc CompressedOpScratch
	var full, got, want []uint32
	cases := []struct {
		col int
		pat string
		ci  bool
		lo  int
		hi  int
	}{
		{0, "%needle%", false, 10, 90},
		{1, "svc-02%", false, 100, 220},
		{2, "%-03", false, 50, 180},
		{3, "%upstream_timeout%", false, 128, 256},
		{3, "request failed%", false, 128, 256},
		{3, "%UPSTREAM_TIMEOUT%", true, 128, 305},
		{3, "%upstream_time_ut%", false, 128, 256},
		{4, "%upstream_timeout%", false, 100, 260},
		{4, "ERR%", false, 100, 260},
		{4, "%INFO%", false, 0, 100},
		{3, "%upstream_timeout%", false, 200, 200}, // empty range
	}
	for _, tc := range cases {
		var okF, okR bool
		full, okF, err = MatchEncodedTextLike(stripe, tc.col, tc.pat, tc.ci, full, &sc)
		if err != nil || !okF {
			t.Fatalf("full MatchEncodedTextLike(col=%d, pat=%q): ok=%v err=%v", tc.col, tc.pat, okF, err)
		}
		want = want[:0]
		for _, r := range full {
			if int(r) >= tc.lo && int(r) < tc.hi {
				want = append(want, r)
			}
		}
		got, okR, err = MatchEncodedTextLikeRange(stripe, tc.col, tc.pat, tc.ci, tc.lo, tc.hi, got, &sc)
		if err != nil || !okR {
			t.Fatalf("MatchEncodedTextLikeRange(col=%d, pat=%q, [%d,%d)): ok=%v err=%v", tc.col, tc.pat, tc.lo, tc.hi, okR, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("col=%d pat=%q [%d,%d): got=%v want=%v", tc.col, tc.pat, tc.lo, tc.hi, got, want)
		}
	}
	// Warm EncFSST range scan must allocate 0 B/op.
	allocs := testing.AllocsPerRun(50, func() {
		got, _, _ = MatchEncodedTextLikeRange(stripe, 3, "%upstream_timeout%", false, 128, 256, got, &sc)
	})
	if allocs != 0 {
		t.Fatalf("MatchEncodedTextLikeRange warm allocs = %.2f, want 0", allocs)
	}
}

func TestDecodeSelectedRowsInto(t *testing.T) {
	const rows = 4096
	var b Batch
	b.ResetSchema(
		ColSpec{Name: "i_dod", Type: TypeInt64},
		ColSpec{Name: "i_dfor", Type: TypeInt64},
		ColSpec{Name: "i_rle", Type: TypeInt64},
		ColSpec{Name: "i_const", Type: TypeInt64},
		ColSpec{Name: "i_dict", Type: TypeInt64},
		ColSpec{Name: "f_alp", Type: TypeFloat64},
		ColSpec{Name: "f_const", Type: TypeFloat64},
		ColSpec{Name: "b_rle", Type: TypeBool},
		ColSpec{Name: "s_rle", Type: TypeBytes},
		ColSpec{Name: "s_fsst", Type: TypeBytes},
		ColSpec{Name: "s_tpl", Type: TypeBytes},
		ColSpec{Name: "s_null", Type: TypeBytes},
	)
	ts := int64(1_700_000_000_000)
	for i := 0; i < rows; i++ {
		ts += 1000 + int64(i%7)
		b.Cols[0].AppendInt64(ts)
		b.Cols[1].AppendInt64(1000 + int64((i*37)%5000))
		b.Cols[2].AppendInt64(int64(i / 256))
		b.Cols[3].AppendInt64(42)
		b.Cols[4].AppendInt64(int64((i%8)*100 + 1))
		if i == 17 || i == 2049 {
			b.Cols[5].AppendFloat64(math.Copysign(0, -1)) // -0.0 ALP exception
		} else if i%29 == 0 {
			b.Cols[5].AppendNull()
		} else {
			b.Cols[5].AppendFloat64(1.25 + float64(i%300)*0.25)
		}
		b.Cols[6].AppendFloat64(9.5)
		b.Cols[7].AppendBool((i/128)%2 == 1)
		b.Cols[8].AppendString(fmt.Sprintf("svc-%02d", i/256))
		b.Cols[9].AppendString(fmt.Sprintf("request completed status=200 id=%d path=/api/v1/items/%d", i, i%64))
		if i%17 == 0 {
			b.Cols[10].AppendNull()
		} else {
			b.Cols[10].AppendString(fmt.Sprintf("INFO service=svc-%02d req=%d status=%d", i%16, 10000+i, 200+(i%3)))
		}
		b.Cols[11].AppendNull()
	}
	b.Rows = rows
	stripe, err := EncodeBatch(nil, &b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	sel := []uint32{0, 1, 17, 29, 63, 64, 127, 255, 256, 513, 1024, 2049, 4095}
	proj := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	dst := GetBatch()
	defer PutBatch(dst)
	var sc CompressedOpScratch

	if err := DecodeSelectedRowsInto(dst, stripe, sel, proj, &sc); err != nil {
		t.Fatalf("DecodeSelectedRowsInto: %v", err)
	}
	if dst.Rows != len(sel) {
		t.Fatalf("dst.Rows=%d want %d", dst.Rows, len(sel))
	}
	for i, rU32 := range sel {
		r := int(rU32)
		for ci := range proj {
			gc := &dst.Cols[ci]
			wc := &b.Cols[ci]
			if gc.IsNull(i) != wc.IsNull(r) {
				t.Fatalf("col %d sel[%d]=%d null got=%v want=%v", ci, i, r, gc.IsNull(i), wc.IsNull(r))
			}
			if gc.IsNull(i) {
				continue
			}
			switch gc.Type {
			case TypeInt64, TypeDecimal:
				if gc.I64[i] != wc.I64[r] {
					t.Fatalf("col %d sel[%d]=%d got=%d want=%d", ci, i, r, gc.I64[i], wc.I64[r])
				}
			case TypeFloat64:
				if math.Float64bits(gc.F64[i]) != math.Float64bits(wc.F64[r]) {
					t.Fatalf("col %d sel[%d]=%d got=%v want=%v", ci, i, r, gc.F64[i], wc.F64[r])
				}
			case TypeBool:
				if gc.Bool(i) != wc.Bool(r) {
					t.Fatalf("col %d sel[%d]=%d got=%v want=%v", ci, i, r, gc.Bool(i), wc.Bool(r))
				}
			case TypeBytes:
				if !bytes.Equal(gc.Bytes(i), wc.Bytes(r)) {
					t.Fatalf("col %d sel[%d]=%d got=%q want=%q", ci, i, r, gc.Bytes(i), wc.Bytes(r))
				}
			}
		}
	}

	// Empty selection.
	if err := DecodeSelectedRowsInto(dst, stripe, nil, proj, &sc); err != nil || dst.Rows != 0 {
		t.Fatalf("empty sel: rows=%d err=%v", dst.Rows, err)
	}
	// Warm sparse decode of non-template columns must allocate 0 B/op.
	noTplProj := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11}
	allocs := testing.AllocsPerRun(50, func() {
		if err := DecodeSelectedRowsInto(dst, stripe, sel, noTplProj, &sc); err != nil {
			t.Fatalf("warm DecodeSelectedRowsInto: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("DecodeSelectedRowsInto warm allocs = %.2f, want 0", allocs)
	}
}

func TestProbeAndSmallDimJoinSelected(t *testing.T) {
	const factRows = 2048
	var dimDictB, dimUniqueB, factB Batch
	dimDictB.ResetSchema(ColSpec{Name: "name", Type: TypeBytes}, ColSpec{Name: "id", Type: TypeInt64})
	for i := 0; i < 64; i++ {
		s := i % 6
		dimDictB.Cols[0].AppendString(fmt.Sprintf("svc-%02d", s))
		dimDictB.Cols[1].AppendInt64(int64(s))
	}
	dimDictB.Rows = 64
	dimDictStripe, err := EncodeBatch(nil, &dimDictB)
	if err != nil {
		t.Fatalf("EncodeBatch dimDict: %v", err)
	}

	dimUniqueB.ResetSchema(ColSpec{Name: "name", Type: TypeBytes}, ColSpec{Name: "id", Type: TypeInt64})
	for i := 0; i < 6; i++ {
		dimUniqueB.Cols[0].AppendString(fmt.Sprintf("svc-%02d", i))
		dimUniqueB.Cols[1].AppendInt64(int64(((i*7)%16)*1_000_003 + 17))
	}
	dimUniqueB.Cols[0].AppendString("svc-02")
	dimUniqueB.Cols[1].AppendInt64(int64(((2*7)%16)*1_000_003 + 17))
	dimUniqueB.Rows = 7

	factB.ResetSchema(ColSpec{Name: "service", Type: TypeBytes}, ColSpec{Name: "svc_id", Type: TypeInt64})
	for i := 0; i < factRows; i++ {
		s := i / 128 // RLE runs of 128 rows on service
		factB.Cols[0].AppendString(fmt.Sprintf("svc-%02d", s))
		// Interleaved large integers so svc_id uses EncDict (not EncRLE/EncDeltaFOR).
		idS := (i*5 + s) % 16
		factB.Cols[1].AppendInt64(int64(((idS*7)%16)*1_000_003 + 17))
	}
	factB.Rows = factRows
	factStripe, err := EncodeBatch(nil, &factB)
	if err != nil {
		t.Fatalf("EncodeBatch fact: %v", err)
	}

	sel := []uint32{5, 130, 260, 300, 390, 900, 1024, 1900}
	var sc CompressedOpScratch
	var cm EncodedDictCodeMap
	var fullPairs, gotPairs, smallPairs []JoinPair
	ok, err := BuildEncodedDictCodeMap(dimDictStripe, 0, factStripe, 0, &cm, &sc)
	if err != nil || !ok {
		t.Fatalf("BuildEncodedDictCodeMap: ok=%v err=%v", ok, err)
	}
	fullPairs, ok, err = JoinEncodedDictStripes(dimDictStripe, 0, factStripe, 0, JoinInner, &cm, fullPairs, &sc)
	if err != nil || !ok {
		t.Fatalf("JoinEncodedDictStripes: ok=%v err=%v", ok, err)
	}
	var wantPairs []JoinPair
	for _, p := range fullPairs {
		if slices.Contains(sel, p.ProbeRow) {
			wantPairs = append(wantPairs, p)
		}
	}
	gotPairs, ok, err = ProbeEncodedDictSelected(dimDictStripe, 0, factStripe, 0, sel, &cm, gotPairs, &sc)
	if err != nil || !ok {
		t.Fatalf("ProbeEncodedDictSelected: ok=%v err=%v", ok, err)
	}
	if !slices.Equal(gotPairs, wantPairs) {
		t.Fatalf("ProbeEncodedDictSelected mismatch: got=%v want=%v", gotPairs, wantPairs)
	}
	// Build reference pairs for unique-key star-schema dim (including duplicate svc-02).
	var wantSmall []JoinPair
	for _, pr := range sel {
		sv := factB.Cols[0].Bytes(int(pr))
		for br := 0; br < dimUniqueB.Rows; br++ {
			if bytes.Equal(sv, dimUniqueB.Cols[0].Bytes(br)) {
				wantSmall = append(wantSmall, JoinPair{BuildRow: uint32(br), ProbeRow: pr})
			}
		}
	}
	dimKeys := make([][]byte, dimUniqueB.Rows)
	dimRows := make([]uint32, dimUniqueB.Rows)
	for i := 0; i < dimUniqueB.Rows; i++ {
		dimKeys[i] = dimUniqueB.Cols[0].Bytes(i)
		dimRows[i] = uint32(i)
	}
	smallPairs, ok, err = JoinSmallDimBytesToEncodedFact(factStripe, 0, dimKeys, dimRows, sel, true, smallPairs, &sc)
	if err != nil || !ok {
		t.Fatalf("JoinSmallDimBytesToEncodedFact: ok=%v err=%v", ok, err)
	}
	if !slices.Equal(smallPairs, wantSmall) {
		t.Fatalf("JoinSmallDimBytesToEncodedFact mismatch: got=%v want=%v", smallPairs, wantSmall)
	}
	// Verify JoinSmallDimInt64ToEncodedFact parity.
	var wantSmallI64 []JoinPair
	for _, pr := range sel {
		iv := factB.Cols[1].I64[int(pr)]
		for br := 0; br < dimUniqueB.Rows; br++ {
			if iv == dimUniqueB.Cols[1].I64[br] {
				wantSmallI64 = append(wantSmallI64, JoinPair{BuildRow: uint32(br), ProbeRow: pr})
			}
		}
	}
	dimI64 := make([]int64, dimUniqueB.Rows)
	for i := 0; i < dimUniqueB.Rows; i++ {
		dimI64[i] = dimUniqueB.Cols[1].I64[i]
	}
	smallPairs, ok, err = JoinSmallDimInt64ToEncodedFact(factStripe, 1, dimI64, dimRows, sel, true, smallPairs, &sc)
	if err != nil || !ok {
		t.Fatalf("JoinSmallDimInt64ToEncodedFact: ok=%v err=%v", ok, err)
	}
	if !slices.Equal(smallPairs, wantSmallI64) {
		t.Fatalf("JoinSmallDimInt64ToEncodedFact mismatch: got=%v want=%v", smallPairs, wantSmallI64)
	}
	// Warm small-dim probe must allocate 0 B/op.
	allocs := testing.AllocsPerRun(50, func() {
		smallPairs, _, _ = JoinSmallDimBytesToEncodedFact(factStripe, 0, dimKeys, dimRows, sel, true, smallPairs, &sc)
	})
	if allocs != 0 {
		t.Fatalf("JoinSmallDimBytesToEncodedFact warm allocs = %.2f, want 0", allocs)
	}
}

func TestAggregateEncodedTimeBucketDictALPFused(t *testing.T) {
	const rows = 4096
	var b Batch
	b.ResetSchema(
		ColSpec{Name: "ts", Type: TypeInt64},
		ColSpec{Name: "svc", Type: TypeBytes},
		ColSpec{Name: "lat", Type: TypeFloat64},
	)
	base := int64(1_700_000_000_000)
	for i := 0; i < rows; i++ {
		b.Cols[0].AppendInt64(base + int64(i)*1000)
		b.Cols[1].AppendString(fmt.Sprintf("svc-%02d", i/256))
		switch {
		case i == 10:
			b.Cols[2].AppendFloat64(math.Copysign(0, -1)) // ALP exception
		case i == 300:
			b.Cols[2].AppendFloat64(9999.123456789123) // ALP exception (high max)
		case i%41 == 0:
			b.Cols[2].AppendNull()
		default:
			b.Cols[2].AppendFloat64(float64(i%500) * 0.25)
		}
	}
	b.Rows = rows
	stripe, err := EncodeBatch(nil, &b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	// Confirm lat is EncALP.
	var encs [1]Encoding
	if err := StripeColEncodings(stripe, []int{2}, encs[:]); err != nil || encs[0] != EncALP {
		t.Fatalf("expected EncALP on lat, got %v err=%v", encs[0], err)
	}
	specs := []TimeBucketAggSpec{
		{Col: -1, Op: TimeBucketAggCountStar},
		{Col: 2, Op: TimeBucketAggMin},
		{Col: 2, Op: TimeBucketAggMax},
		{Col: 2, Op: TimeBucketAggSum},
	}
	type ref struct {
		cnt int64
		has bool
		min float64
		max float64
		sum float64
	}
	want := make(map[string]*ref)
	for i := 0; i < rows; i++ {
		bk := ((b.Cols[0].I64[i]) / 60000) * 60000
		svc := string(b.Cols[1].Bytes(i))
		key := fmt.Sprintf("%d|%s", bk, svc)
		r := want[key]
		if r == nil {
			r = &ref{}
			want[key] = r
		}
		r.cnt++
		if !b.Cols[2].IsNull(i) {
			f := b.Cols[2].F64[i]
			r.sum += f
			if !r.has {
				r.min, r.max = f, f
				r.has = true
			} else {
				if f < r.min {
					r.min = f
				}
				if f > r.max {
					r.max = f
				}
			}
		}
	}
	var res TimeBucketDictResult
	var sc CompressedOpScratch
	ok, err := AggregateEncodedTimeBucketDict(stripe, 0, 60000, true, 1, specs, nil, false, &res, &sc)
	if err != nil || !ok {
		t.Fatalf("AggregateEncodedTimeBucketDict: ok=%v err=%v", ok, err)
	}
	if len(res.Keys) != len(want) {
		t.Fatalf("group count got=%d want=%d", len(res.Keys), len(want))
	}
	for gi, k := range res.Keys {
		svc := string(res.GroupArena[res.GroupBytesOff[k.GroupCode] : res.GroupBytesOff[k.GroupCode]+res.GroupBytesLen[k.GroupCode]])
		w := want[fmt.Sprintf("%d|%s", k.Bucket, svc)]
		ag := res.Aggs[gi*len(specs):]
		if ag[0].Count != w.cnt {
			t.Fatalf("%d|%s count got=%d want=%d", k.Bucket, svc, ag[0].Count, w.cnt)
		}
		if ag[1].HasExtreme != w.has || (w.has && ag[1].MinF64 != w.min) {
			t.Fatalf("%d|%s min got=%v want=%v", k.Bucket, svc, ag[1].MinF64, w.min)
		}
		if ag[2].HasExtreme != w.has || (w.has && ag[2].MaxF64 != w.max) {
			t.Fatalf("%d|%s max got=%v want=%v", k.Bucket, svc, ag[2].MaxF64, w.max)
		}
		if w.has && math.Abs(ag[3].SumF64-w.sum) > 1e-6 {
			t.Fatalf("%d|%s sum got=%v want=%v", k.Bucket, svc, ag[3].SumF64, w.sum)
		}
	}
	allocs := testing.AllocsPerRun(50, func() {
		_, _ = AggregateEncodedTimeBucketDict(stripe, 0, 60000, true, 1, specs, nil, false, &res, &sc)
	})
	if allocs != 0 {
		t.Fatalf("fused ALP TimeBucketDict warm allocs = %.2f, want 0", allocs)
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

func BenchmarkMatchEncodedTextLikeLongPattern(b *testing.B) {
	const rows = 1024
	longCore := strings.Repeat("abcdefghij", 16) // 160 bytes > litBuf (128)
	pattern := "%" + longCore + "%"
	batch := &Batch{}
	batch.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	for i := 0; i < rows; i++ {
		if i%16 == 0 {
			batch.Cols[0].AppendString("hit-" + longCore + "-end")
		} else {
			batch.Cols[0].AppendString(fmt.Sprintf("miss-%04d-%s", i%32, strings.Repeat("z", 160)))
		}
	}
	batch.Rows = rows
	stripe, err := EncodeBatch(nil, batch)
	if err != nil {
		b.Fatal(err)
	}
	dst := make([]uint32, 0, rows)
	var sc CompressedOpScratch
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst, _, err = MatchEncodedTextLike(stripe, 0, pattern, false, dst[:0], &sc)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestCompressedOpsNewFastPaths(t *testing.T) {
	// 1. filterInt64SliceRange signed overflow boundaries & null words spanning 64-row boundaries.
	vals := make([]int64, 150)
	for i := range vals {
		switch i {
		case 0:
			vals[i] = math.MinInt64
		case 1:
			vals[i] = math.MaxInt64
		case 63, 64, 65:
			vals[i] = -5 + int64(i-63)*5 // -5, 0, 5
		default:
			vals[i] = int64(i-75) * 10
		}
	}
	var nullBuf [24]byte // 3 * 8 bytes for 150 rows
	nullBuf[0] = 0b0000_0001
	nullBuf[8] = 0b0000_0010 // row 65 null
	ci := stripeColInfo{rows: len(vals), hasNulls: true, nullData: nullBuf[:]}
	got := ci.filterInt64SliceRange(vals, 0, len(vals), math.MinInt64, math.MaxInt64, true, true, nil)
	if len(got) != len(vals)-2 {
		t.Fatalf("full signed range got %d rows, want %d", len(got), len(vals)-2)
	}
	got = ci.filterInt64SliceRange(vals, 0, len(vals), -10, 10, true, true, got[:0])
	var want []uint32
	for i, v := range vals {
		if !ci.isNull(i) && v >= -10 && v <= 10 {
			want = append(want, uint32(i))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("signed [-10,10] got=%v want=%v", got, want)
	}

	// 2. EncFSST compressed-domain DFA with escapes, case-insensitive ASCII, and >64B KMP fallback.
	const rows = 192
	var fsstBatch Batch
	fsstBatch.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	longPat := strings.Repeat("token-", 12) + "END" // 75 bytes > fsstDFAMaxPatLen (64)
	raw := make([]string, rows)
	for i := 0; i < rows; i++ {
		switch {
		case i == 17:
			raw[i] = "svc=api status=503 note=rare~`!@# byte"
		case i == 88:
			raw[i] = "svc=api " + longPat + " ok"
		case i%11 == 0:
			raw[i] = fmt.Sprintf("svc=api STATUS=500 req=%d path=/v1/orders/%d", i, i*3)
		default:
			raw[i] = fmt.Sprintf("svc=api status=200 req=%d path=/v1/items/%d", i, i*7)
		}
		fsstBatch.Cols[0].AppendString(raw[i])
	}
	fsstBatch.Rows = rows
	var enc StripeEncoder
	fsstBytes, ok := enc.tryEncodeFSST(&fsstBatch.Cols[0], rows, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeFSST failed")
	}
	fsstStripe := craftSingleColStripe(t, TypeBytes, rows, EncFSST, fsstBytes)
	var sc CompressedOpScratch
	for _, tc := range []struct {
		pat string
		ci  bool
	}{
		{"%status=500%", false},
		{"%status=500%", true},
		{"%rare~`!@#%", false},
		{"%" + longPat + "%", false},
	} {
		res, handled, err := MatchEncodedTextLike(fsstStripe, 0, tc.pat, tc.ci, got[:0], &sc)
		if err != nil || !handled {
			t.Fatalf("MatchEncodedTextLike(%q, ci=%v): handled=%v err=%v", tc.pat, tc.ci, handled, err)
		}
		want = want[:0]
		for i, s := range raw {
			if matchLikeBytes([]byte(s), tc.pat, tc.ci) {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(res, want) {
			t.Fatalf("MatchEncodedTextLike(%q, ci=%v): got=%v want=%v", tc.pat, tc.ci, res, want)
		}
		got = res
	}
	// Warm DFA scan must allocate 0 B/op.
	if allocs := testing.AllocsPerRun(50, func() {
		got, _, _ = MatchEncodedTextLike(fsstStripe, 0, "%status=500%", false, got, &sc)
	}); allocs != 0 {
		t.Fatalf("FSST DFA warm allocs = %.2f, want 0", allocs)
	}

	// 3. BW8 Dict Semi/Anti join with nulls (repeat keys so EncodeBatch selects EncDict with bw=8).
	var bB, pB Batch
	bB.ResetSchema(ColSpec{Name: "k", Type: TypeBytes})
	pB.ResetSchema(ColSpec{Name: "k", Type: TypeBytes})
	for i := 0; i < 512; i++ {
		idx := i % 160
		if idx%2 == 0 {
			bB.Cols[0].AppendString(fmt.Sprintf("k-%03d", idx))
		} else {
			bB.Cols[0].AppendString(fmt.Sprintf("b-%03d", idx))
		}
	}
	bB.Rows = 512
	const pRows = 1024
	for i := 0; i < pRows; i++ {
		if i%29 == 0 {
			pB.Cols[0].AppendNull()
		} else {
			pB.Cols[0].AppendString(fmt.Sprintf("k-%03d", i%192))
		}
	}
	pB.Rows = pRows
	bStripe, err := EncodeBatch(nil, &bB)
	if err != nil {
		t.Fatal(err)
	}
	pStripe, err := EncodeBatch(nil, &pB)
	if err != nil {
		t.Fatal(err)
	}
	var cm EncodedDictCodeMap
	if ok, err := BuildEncodedDictCodeMap(bStripe, 0, pStripe, 0, &cm, &sc); err != nil || !ok {
		t.Fatalf("BuildEncodedDictCodeMap: ok=%v err=%v", ok, err)
	}
	pairs := make([]JoinPair, 0, pRows)
	for _, mode := range []JoinMode{JoinSemi, JoinAnti} {
		pairs, ok, err = JoinEncodedDictStripes(bStripe, 0, pStripe, 0, mode, &cm, pairs, &sc)
		if err != nil || !ok {
			t.Fatalf("JoinEncodedDictStripes(mode=%d): ok=%v err=%v", mode, ok, err)
		}
		var wantPairs []JoinPair
		for pr := 0; pr < pRows; pr++ {
			if pB.Cols[0].IsNull(pr) {
				continue
			}
			pk := pB.Cols[0].Bytes(pr)
			matched := false
			for br := 0; br < bB.Rows; br++ {
				if bytes.Equal(bB.Cols[0].Bytes(br), pk) {
					matched = true
					break
				}
			}
			if (mode == JoinSemi && matched) || (mode == JoinAnti && !matched) {
				wantPairs = append(wantPairs, JoinPair{ProbeRow: uint32(pr)})
			}
		}
		if !slices.Equal(pairs, wantPairs) {
			t.Fatalf("BW8 mode %d mismatch: got %d want %d", mode, len(pairs), len(wantPairs))
		}
	}
	if allocs := testing.AllocsPerRun(50, func() {
		pairs, _, _ = JoinEncodedDictStripes(bStripe, 0, pStripe, 0, JoinSemi, &cm, pairs, &sc)
	}); allocs != 0 {
		t.Fatalf("BW8 Dict SemiJoin warm allocs = %.2f, want 0", allocs)
	}
}

func TestTimeBucketDoDNullBeforeALPException(t *testing.T) {
	// The first DoD block visits row 15 (NULL timestamp) before row 10.
	// Both floats are exceptions and belong to separate buckets.
	var b Batch
	b.ResetSchema(ColSpec{Type: TypeInt64}, ColSpec{Type: TypeFloat64})
	const early, late = 9999.123456789123, -8888.123456789123
	ts := int64(1_700_000_000)
	for i := range MaxBatchRows {
		if i%512 == 0 {
			ts += 1_000_000
		}
		ts += 10 + int64(i%5)
		if i == 15 {
			b.Cols[0].AppendNull()
		} else {
			b.Cols[0].AppendInt64(ts)
		}
		v := float64(i%500) * 0.25
		switch i {
		case 10:
			v = early
		case 15:
			v = late
		}
		b.Cols[1].AppendFloat64(v)
	}
	b.Rows = MaxBatchRows
	stripe, err := EncodeBatch(nil, &b)
	if err != nil {
		t.Fatal(err)
	}
	var encs [2]Encoding
	if err := StripeColEncodings(stripe, []int{0, 1}, encs[:]); err != nil || encs != [2]Encoding{EncDoD, EncALP} {
		t.Fatalf("unexpected encodings %v, err %v", encs, err)
	}
	specs := []TimeBucketAggSpec{{Col: 1, Op: TimeBucketAggSum}}
	var dst TimeBucketDictResult
	var sc CompressedOpScratch
	for _, sel := range [][]uint32{{10, 15}, {10}, {15}} {
		ok, err := AggregateEncodedTimeBucketDict(stripe, 0, 60_000, true, -1, specs, sel, true, &dst, &sc)
		if err != nil || !ok || len(dst.Keys) != len(sel) {
			t.Fatalf("selection %v got %d groups, ok %v, err %v", sel, len(dst.Keys), ok, err)
		}
		for i, k := range dst.Keys {
			want := early
			if k.BucketNull {
				want = late
			}
			if dst.Aggs[i].Count != 1 || dst.Aggs[i].SumF64 != want {
				t.Fatalf("bucket %+v got %+v, want %v", k, dst.Aggs[i], want)
			}
		}
		if dst.aggCols[0].data != nil || dst.aggALPMeta[0].excIdx != nil {
			t.Fatal("result retained borrowed stripe data")
		}
	}
}
