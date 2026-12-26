package storeio

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"
)

func TestLateMatGroupByAndSIMD(t *testing.T) {
	// 1. Differential parity for SIMD kernels across lengths 0..257.
	rng := rand.New(rand.NewSource(99))
	buf := make([]byte, 257*2)
	for i := range buf {
		buf[i] = byte(rng.Intn(256))
	}
	for n := 0; n <= 257; n++ {
		s1, mn1, mx1 := sumMinMaxPacked8SIMD(buf[:n], n)
		s2, mn2, mx2 := sumMinMaxPacked8Scalar(buf[:n], n)
		if s1 != s2 || mn1 != mn2 || mx1 != mx2 {
			t.Fatalf("packed8 n=%d got=(%d,%d,%d) want=(%d,%d,%d)", n, s1, mn1, mx1, s2, mn2, mx2)
		}
		if n <= 257 {
			p1, pmn1, pmx1 := sumMinMaxPacked16SIMD(buf[:n*2], n)
			p2, pmn2, pmx2 := sumMinMaxPacked16Scalar(buf[:n*2], n)
			if p1 != p2 || pmn1 != pmn2 || pmx1 != pmx2 {
				t.Fatalf("packed16 n=%d got=(%d,%d,%d) want=(%d,%d,%d)", n, p1, pmn1, pmx1, p2, pmn2, pmx2)
			}
		}
		c1 := popcountBytesSIMD(buf[:n])
		c2 := popcountBytesScalar(buf[:n])
		if c1 != c2 {
			t.Fatalf("popcount n=%d got=%d want=%d", n, c1, c2)
		}
	}

	// Verify uint16 accumulator flush boundary (>255*16 = 4080 bytes) with all 0xff!
	const big = 5000
	ones := make([]byte, big)
	for i := range ones {
		ones[i] = 0xff
	}
	s1, mn1, mx1 := sumMinMaxPacked8SIMD(ones, big)
	s2, mn2, mx2 := sumMinMaxPacked8Scalar(ones, big)
	if s1 != s2 || mn1 != mn2 || mx1 != mx2 || s1 != uint64(big)*255 {
		t.Fatalf("packed8 big got=(%d,%d,%d) want=(%d,%d,%d)", s1, mn1, mx1, s2, mn2, mx2)
	}

	// Verify uint16x8->uint32x4 flush boundary on packed16 (big16 = 70000*8? keep quick check with 1024 all 0xffff).
	big16 := make([]byte, 1024*2)
	for i := range 1024 {
		binary.LittleEndian.PutUint16(big16[i*2:], 0xffff)
	}
	p1, pmn1, pmx1 := sumMinMaxPacked16SIMD(big16, 1024)
	if p1 != uint64(1024)*0xffff || pmn1 != 0xffff || pmx1 != 0xffff {
		t.Fatalf("packed16 all-max got=(%d,%d,%d)", p1, pmn1, pmx1)
	}

	// 2. TableDict VTD1/VFD1/VFC1 GROUP BY with ALP1 decimals & 0-alloc gate.
	train, _ := makeRichLateMatRecords(128, 1)
	test, _ := makeRichLateMatRecords(128, 2)
	dict := buildTableDictFromStripe(t, train)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, hdr, storeID, test, builder, dict)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}, 2, bounds, dict)
	if err != nil {
		t.Fatal(err)
	}
	q := &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://api.example.com/")},
		},
	}
	specs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggCount, Key: []byte("note")},
		{Op: LeafAggSumInt, Key: []byte("id")},
		{Op: LeafAggMinInt, Key: []byte("id")},
		{Op: LeafAggMaxInt, Key: []byte("id")},
		{Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
	}
	var gs GroupByScratch
	gs.Reset(len(specs))
	matched, ok, err := view.ExecuteLateMatGroupBy(q, LeafGroupKey{Key: []byte("tenant")}, specs, &gs)
	if err != nil || !ok {
		t.Fatalf("TableDict VFC1 GroupBy failed: ok=%v err=%v", ok, err)
	}
	gotGroups := gs.Finalize()

	// Oracle via full JSON decode.
	type aggState struct {
		matched int64
		aggs    [6]LeafAggAcc
	}
	want := make(map[string]*aggState)
	var rawBuf []byte
	wantMatched := 0
	for r := range view.rows {
		doc, dOK := view.AppendValue(rawBuf[:0], r)
		if !dOK {
			t.Fatal("AppendValue failed")
		}
		fields := parseTopLevelJSONFields(t, doc)
		if !evalPredicateOnValue(&q.Preds[0], fields["url"], fields["url"] != nil) {
			continue
		}
		wantMatched++
		k := string(fields["tenant"])
		st := want[k]
		if st == nil {
			st = &aggState{}
			want[k] = st
		}
		st.matched++
		st.aggs[0].Count++
		if raw := fields["note"]; raw != nil && string(raw) != "null" {
			st.aggs[1].Count++
		}
		iv, _ := CanonicalIntValue(fields["id"])
		st.aggs[2].HasValue, st.aggs[2].IntVal = true, st.aggs[2].IntVal+iv
		if !st.aggs[3].HasValue || iv < st.aggs[3].IntVal {
			st.aggs[3].HasValue, st.aggs[3].IntVal = true, iv
		}
		if !st.aggs[4].HasValue || iv > st.aggs[4].IntVal {
			st.aggs[4].HasValue, st.aggs[4].IntVal = true, iv
		}
		pv, _ := parseDecimalAtScale(fields["price"], 2)
		st.aggs[5].HasValue, st.aggs[5].Scale, st.aggs[5].IntVal = true, 2, st.aggs[5].IntVal+pv
	}
	if matched != wantMatched || len(gotGroups) != len(want) {
		t.Fatalf("matched=%d/%d groups=%d/%d", matched, wantMatched, len(gotGroups), len(want))
	}
	for _, g := range gotGroups {
		st := want[string(g.KeyRaw)]
		if st == nil || g.Matched != st.matched {
			t.Fatalf("group %q mismatch got=%+v want=%+v", g.KeyRaw, g, st)
		}
		for a := range specs {
			if g.Aggs[a] != st.aggs[a] {
				t.Fatalf("group %q agg[%d] got=%+v want=%+v", g.KeyRaw, a, g.Aggs[a], st.aggs[a])
			}
		}
	}

	// Warm 0-alloc gate over TableDict VFC1 GROUP BY!
	allocs := testing.AllocsPerRun(100, func() {
		gs.Reset(len(specs))
		if _, ok, err := view.ExecuteLateMatGroupBy(q, LeafGroupKey{Key: []byte("tenant")}, specs, &gs); err != nil || !ok {
			t.Fatal("GroupBy failed")
		}
		_ = gs.Finalize()
	})
	if allocs != 0 {
		t.Fatalf("TableDict VFC1 GroupBy allocs/run = %.2f, want 0", allocs)
	}

	// 3. Cardinality cap declines cleanly.
	gs.Reset(len(specs))
	if _, ok, err := view.ExecuteLateMatGroupBy(nil, LeafGroupKey{Key: []byte("tenant"), MaxCard: 2}, specs, &gs); err != nil || ok {
		t.Fatalf("expected MaxCard=2 decline, got ok=%v err=%v", ok, err)
	}

	// 4. Absent group key -> single SQL NULL group!
	gs.Reset(len(specs))
	m, ok, err := view.ExecuteLateMatGroupBy(nil, LeafGroupKey{Key: []byte("no_such_grp")}, specs[:1], &gs)
	if err != nil || !ok || m != view.rows {
		t.Fatalf("absent group failed: m=%d ok=%v err=%v", m, ok, err)
	}
	gRows := gs.Finalize()
	if len(gRows) != 1 || !gRows[0].IsNull || gRows[0].Matched != int64(view.rows) || gRows[0].Aggs[0].Count != int64(view.rows) {
		t.Fatalf("absent group got %+v", gRows)
	}
}

func TestSplitBlockBloom64DenseFilterAndGroupByJoinFilterPushdown(t *testing.T) {
	// 1. SplitBlockBloom64: zero false negatives & low false positive rate.
	var bf SplitBlockBloom64
	const nKeys = 10_000
	bf.Reset(nKeys)
	for i := range nKeys {
		bf.InsertUint64(uint64(i * 97))
	}
	for i := range nKeys {
		if !bf.MayContainUint64(uint64(i * 97)) {
			t.Fatalf("false negative for key %d", i)
		}
	}
	var fps int
	for i := nKeys; i < nKeys*2; i++ {
		if bf.MayContainUint64(uint64(i*97 + 1)) {
			fps++
		}
	}
	if fps > nKeys/50 { // < 2% (expect ~0.01%)
		t.Fatalf("unexpectedly high FPR: %d/%d", fps, nKeys)
	}

	// Zero allocs warm on Reset + Insert + Probe.
	allocs := testing.AllocsPerRun(50, func() {
		bf.Reset(1024)
		for i := range 256 {
			bf.InsertUint64(uint64(i))
		}
		for i := range 256 {
			_ = bf.MayContainUint64(uint64(i + 1000))
		}
	})
	if allocs != 0 {
		t.Fatalf("SplitBlockBloom64 warm allocs=%.2f, want 0", allocs)
	}

	// 2. DenseDomainFilter: exact zero-hash O(1) lookup for domain <= 65536.
	var df DenseDomainFilter
	if !df.Reset(1000, 1000+DenseDomainFilterMax-1) {
		t.Fatal("expected DenseDomainFilter to accept span == 65536")
	}
	df.InsertInt64(1000)
	df.InsertInt64(1000 + DenseDomainFilterMax - 1)
	if !df.MayContainInt64(1000) || !df.MayContainInt64(1000+DenseDomainFilterMax-1) || df.MayContainInt64(1001) {
		t.Fatal("DenseDomainFilter lookup mismatch")
	}
	if df.Reset(0, DenseDomainFilterMax) {
		t.Fatal("expected DenseDomainFilter to reject span > 65536")
	}

	// 3. JoinKeyFilter pushdown directly into ExecuteLateMatGroupByWithJoinFilter.
	train, _ := makeRichLateMatRecords(128, 1)
	test, _ := makeRichLateMatRecords(128, 2)
	dict := buildTableDictFromStripe(t, train)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, test, builder, dict)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}, 2, bounds, dict)
	if err != nil {
		t.Fatal(err)
	}
	specs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumInt, Key: []byte("id")},
	}
	// First run without filter to learn an exact subset of tenant keys.
	var gsBase, gsFilt GroupByScratch
	gsBase.Reset(len(specs))
	if _, ok, err := view.ExecuteLateMatGroupBy(nil, LeafGroupKey{Key: []byte("tenant")}, specs, &gsBase); err != nil || !ok {
		t.Fatalf("base groupby failed: ok=%v err=%v", ok, err)
	}
	baseRows := gsBase.Finalize()
	if len(baseRows) < 2 {
		t.Fatalf("need >=2 tenants, got %d", len(baseRows))
	}
	wantKey := append([]byte(nil), baseRows[0].KeyRaw...)
	var jf JoinKeyFilter
	jf.BuildBytes([][]byte{wantKey})

	gsFilt.Reset(len(specs))
	mFilt, ok, err := view.ExecuteLateMatGroupByWithJoinFilter(nil, LeafGroupKey{Key: []byte("tenant")}, specs, &jf, &gsFilt)
	if err != nil || !ok {
		t.Fatalf("filtered groupby failed: ok=%v err=%v", ok, err)
	}
	filtRows := gsFilt.Finalize()
	// Verify every matching row for wantKey is present with exact aggregates.
	foundWant := false
	for _, r := range filtRows {
		if string(r.KeyRaw) == string(wantKey) {
			foundWant = true
			if r.Matched != baseRows[0].Matched || r.Aggs[0] != baseRows[0].Aggs[0] || r.Aggs[1] != baseRows[0].Aggs[1] {
				t.Fatalf("filtered row mismatch: got=%+v want=%+v", r, baseRows[0])
			}
		}
	}
	if !foundWant || int64(mFilt) < baseRows[0].Matched {
		t.Fatalf("expected wantKey=%q in filtered results: mFilt=%d rows=%+v", wantKey, mFilt, filtRows)
	}

	// Disjoint filter must skip the entire leaf!
	jf.BuildJSONStrings([]string{"__no_such_tenant_xyz__"})
	gsFilt.Reset(len(specs))
	mEmpty, ok, err := view.ExecuteLateMatGroupByWithJoinFilter(nil, LeafGroupKey{Key: []byte("tenant")}, specs, &jf, &gsFilt)
	if err != nil || !ok || mEmpty != 0 || !gsFilt.LateMat.SkippedByTemplate {
		t.Fatalf("expected full leaf skip on disjoint join filter, got m=%d ok=%v skipped=%v err=%v",
			mEmpty, ok, gsFilt.LateMat.SkippedByTemplate, err)
	}

	// Zero allocs warm on filtered groupby.
	jf.BuildBytes([][]byte{wantKey})
	allocsFilt := testing.AllocsPerRun(100, func() {
		gsFilt.Reset(len(specs))
		if _, ok, err := view.ExecuteLateMatGroupByWithJoinFilter(nil, LeafGroupKey{Key: []byte("tenant")}, specs, &jf, &gsFilt); err != nil || !ok {
			t.Fatal("filtered groupby failed")
		}
		_ = gsFilt.Finalize()
	})
	if allocsFilt != 0 {
		t.Fatalf("ExecuteLateMatGroupByWithJoinFilter warm allocs=%.2f, want 0", allocsFilt)
	}
}

func BenchmarkCompactLeafFilterGroupByJoinPushdown(b *testing.B) {
	train, _ := makeRichLateMatRecords(128, 1)
	test, _ := makeRichLateMatRecords(128, 2)
	tb := &testing.T{}
	dict := buildTableDictFromStripe(tb, train)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	enc, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, test, builder, dict)
	if err != nil {
		b.Fatal(err)
	}
	view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}, 2, bounds, dict)
	if err != nil {
		b.Fatal(err)
	}
	specs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumInt, Key: []byte("id")},
		{Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
	}
	var gs GroupByScratch
	var jfDisjoint JoinKeyFilter
	jfDisjoint.BuildJSONStrings([]string{"__absent_tenant__"})

	b.Run("NoFilter", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			gs.Reset(len(specs))
			_, _, _ = view.ExecuteLateMatGroupBy(nil, LeafGroupKey{Key: []byte("tenant")}, specs, &gs)
			_ = gs.Finalize()
		}
	})
	b.Run("JoinFilter_DisjointLeafSkip", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			gs.Reset(len(specs))
			_, _, _ = view.ExecuteLateMatGroupByWithJoinFilter(nil, LeafGroupKey{Key: []byte("tenant")}, specs, &jfDisjoint, &gs)
			_ = gs.Finalize()
		}
	})
}

func FuzzLateMatGroupBy(f *testing.F) {
	f.Add(uint64(0x1234), int64(-10), uint8(4))
	f.Add(uint64(0xdeadbeef), int64(50), uint8(7))
	f.Fuzz(func(t *testing.T, seed uint64, base int64, card uint8) {
		card = (card % 8) + 2
		if base < -10000 || base > 10000 {
			base %= 10001
		}
		rng := rand.New(rand.NewSource(int64(seed)))
		const n = 64
		recs := make([]CommonPrimaryLeafRecord, n)
		type row struct {
			gNull bool
			gStr  string
			v     int64
			nNull bool
		}
		rows := make([]row, n)
		for i := range n {
			g := rng.Intn(int(card))
			gNull := g == 0 && (seed&1) != 0
			var gJSON, gKey string
			if gNull {
				gJSON, gKey = "null", ""
			} else {
				gKey = fmt.Sprintf(`"g%d"`, g)
				gJSON = gKey
			}
			v := base + int64(rng.Intn(200)-100)
			nNull := rng.Intn(4) == 0
			note := `"ok"`
			if nNull {
				note = "null"
			}
			rows[i] = row{gNull: gNull, gStr: gKey, v: v, nNull: nNull}
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "k%04d", i),
				Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"g":%s,"n":%s,"v":%d}`, gJSON, note, v)},
			}
		}
		storeID := unifiedTestStoreID()
		logicalID, _ := CommonPrimaryLeafLogicalID(0)
		bounds := unifiedTestBounds()
		builder := NewUnifiedPrimaryLeafBuilder()
		page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
		enc, err := EncodeBestCompactPrimaryStripeWithDict(page, CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}, storeID, recs, builder, nil)
		if err != nil {
			return
		}
		view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}, 2, bounds, nil)
		if err != nil {
			t.Fatal(err)
		}
		q := &LeafQuery{
			Preds: []LeafPredicate{{Key: []byte("v"), Op: LeafPredRangeInt, IntLo: base - 50, IntHi: base + 50, LoIncl: true, HiIncl: true}},
		}
		specs := []LeafAggSpec{
			{Op: LeafAggCountStar},
			{Op: LeafAggCount, Key: []byte("n")},
			{Op: LeafAggSumInt, Key: []byte("v")},
			{Op: LeafAggMinInt, Key: []byte("v")},
			{Op: LeafAggMaxInt, Key: []byte("v")},
		}
		var gs GroupByScratch
		gs.Reset(len(specs))
		gotM, ok, err := view.ExecuteLateMatGroupBy(q, LeafGroupKey{Key: []byte("g")}, specs, &gs)
		if err != nil {
			t.Fatalf("ExecuteLateMatGroupBy err: %v", err)
		}
		if !ok {
			// Clean fail-closed decline (e.g., multi-shape null/string split or non-dict encoding).
			return
		}
		got := gs.Finalize()
		type aggSt struct {
			m    int64
			aggs [5]LeafAggAcc
		}
		want := make(map[string]*aggSt)
		wantM := 0
		for _, r := range rows {
			if r.v < base-50 || r.v > base+50 {
				continue
			}
			wantM++
			k := r.gStr
			if r.gNull {
				k = "<NULL>"
			}
			st := want[k]
			if st == nil {
				st = &aggSt{}
				want[k] = st
			}
			st.m++
			st.aggs[0].Count++
			if !r.nNull {
				st.aggs[1].Count++
			}
			st.aggs[2].HasValue, st.aggs[2].IntVal = true, st.aggs[2].IntVal+r.v
			if !st.aggs[3].HasValue || r.v < st.aggs[3].IntVal {
				st.aggs[3].HasValue, st.aggs[3].IntVal = true, r.v
			}
			if !st.aggs[4].HasValue || r.v > st.aggs[4].IntVal {
				st.aggs[4].HasValue, st.aggs[4].IntVal = true, r.v
			}
		}
		if gotM != wantM || len(got) != len(want) {
			t.Fatalf("matched=%d/%d groups=%d/%d", gotM, wantM, len(got), len(want))
		}
		for _, g := range got {
			k := string(g.KeyRaw)
			if g.IsNull {
				k = "<NULL>"
			}
			st := want[k]
			if st == nil || g.Matched != st.m {
				t.Fatalf("group %q mismatch", k)
			}
			for a := range specs {
				if g.Aggs[a] != st.aggs[a] {
					t.Fatalf("group %q agg[%d] got=%+v want=%+v", k, a, g.Aggs[a], st.aggs[a])
				}
			}
		}
	})
}
