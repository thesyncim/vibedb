package storeio

import (
	"fmt"
	"math"
	"testing"
)

func TestLateMatAggTableDictVFC1(t *testing.T) {
	// Real TableDict VTD1/VFD1/VFC1 stripe with rich codecs + ALP1 decimals.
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
	ref := PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
	view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, ref, 2, bounds, dict)
	if err != nil {
		t.Fatal(err)
	}
	if !view.hasTableDict {
		t.Fatal("expected hasTableDict=true")
	}

	// Verify WithTableDict round-trip when opened with nil dict? (Header rejects nil dict by design.)
	// Re-bind identical dict explicitly to exercise WithTableDict.
	view = view.WithTableDict(dict)

	q := &LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("url"), Op: LeafPredPrefixString, Str: []byte("https://api.example.com/")},
			{Key: []byte("tenant"), Op: LeafPredEqString, Str: []byte("acme")},
		},
	}
	specs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggCount, Key: []byte("note")},
		{Op: LeafAggSumInt, Key: []byte("id")},
		{Op: LeafAggMinInt, Key: []byte("id")},
		{Op: LeafAggMaxInt, Key: []byte("id")},
		{Op: LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
		{Op: LeafAggMinDecimal, Key: []byte("price"), Scale: 2},
		{Op: LeafAggMaxDecimal, Key: []byte("price"), Scale: 2},
	}
	acc := make([]LeafAggAcc, len(specs))
	var sc LateMatScratch
	matched, ok, err := view.ExecuteLateMatAgg(q, specs, acc, &sc)
	if err != nil || !ok {
		t.Fatalf("ExecuteLateMatAgg failed: ok=%v err=%v", ok, err)
	}

	// Differential oracle via full JSON decode.
	want := make([]LeafAggAcc, len(specs))
	var buf []byte
	wantRows := 0
	for r := range view.rows {
		doc, dOK := view.AppendValue(buf[:0], r)
		if !dOK {
			t.Fatal("AppendValue failed")
		}
		fields := parseTopLevelJSONFields(t, doc)
		if !evalPredicateOnValue(&q.Preds[0], fields["url"], fields["url"] != nil) {
			continue
		}
		if !evalPredicateOnValue(&q.Preds[1], fields["tenant"], fields["tenant"] != nil) {
			continue
		}
		wantRows++
		want[0].Count++
		if raw := fields["note"]; raw != nil && string(raw) != "null" {
			want[1].Count++
		}
		idVal, _ := CanonicalIntValue(fields["id"])
		want[2].HasValue = true
		want[2].IntVal += idVal
		if !want[3].HasValue || idVal < want[3].IntVal {
			want[3].HasValue, want[3].IntVal = true, idVal
		}
		if !want[4].HasValue || idVal > want[4].IntVal {
			want[4].HasValue, want[4].IntVal = true, idVal
		}
		pVal, pOK := parseDecimalAtScale(fields["price"], 2)
		if !pOK {
			t.Fatalf("bad price %s", fields["price"])
		}
		want[5].HasValue, want[5].Scale = true, 2
		want[5].IntVal += pVal
		if !want[6].HasValue || pVal < want[6].IntVal {
			want[6].HasValue, want[6].Scale, want[6].IntVal = true, 2, pVal
		}
		if !want[7].HasValue || pVal > want[7].IntVal {
			want[7].HasValue, want[7].Scale, want[7].IntVal = true, 2, pVal
		}
	}
	if matched != wantRows {
		t.Fatalf("matched=%d want=%d", matched, wantRows)
	}
	for i := range specs {
		if acc[i] != want[i] {
			t.Fatalf("agg[%d] got=%+v want=%+v", i, acc[i], want[i])
		}
	}

	// Warm 0-alloc gate over TableDict VFC1 stripe.
	allocs := testing.AllocsPerRun(100, func() {
		clear(acc)
		if _, ok, err := view.ExecuteLateMatAgg(q, specs, acc, &sc); err != nil || !ok {
			t.Fatal("ExecuteLateMatAgg failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("TableDict VFC1 ExecuteLateMatAgg allocs/run = %.2f, want 0", allocs)
	}

	// Signed int64 SUM overflow must decline cleanly without mutating acc.
	ovRecs := []CommonPrimaryLeafRecord{
		{Key: []byte("k0"), Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"x":%d}`, int64(math.MaxInt64))}},
		{Key: []byte("k1"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"x":10}`)}},
	}
	ovEnc, err := EncodeBestCompactPrimaryStripeWithDict(page, hdr, storeID, ovRecs, builder, nil)
	if err != nil {
		t.Fatal(err)
	}
	ovView, err := OpenCompactPrimaryStripeWithDict(ovEnc, storeID, 0, PageRef{Offset: 4096, Length: uint32(len(ovEnc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}, 2, bounds, nil)
	if err != nil {
		t.Fatal(err)
	}
	ovAcc := []LeafAggAcc{{Count: 7, HasValue: true, IntVal: 99}}
	_, ovOK, ovErr := ovView.ExecuteLateMatAgg(&LeafQuery{}, []LeafAggSpec{{Op: LeafAggSumInt, Key: []byte("x")}}, ovAcc, &sc)
	if ovErr != nil || ovOK || ovAcc[0].IntVal != 99 {
		t.Fatalf("expected overflow decline with restored acc, got ok=%v err=%v acc=%+v", ovOK, ovErr, ovAcc[0])
	}
}

func FuzzLateMatAgg(f *testing.F) {
	f.Add(int64(-50), int64(1), uint64(0x5555), int64(200), int64(250))
	f.Add(int64(1000), int64(3), uint64(0xffff), int64(1000), int64(1040))
	f.Fuzz(func(t *testing.T, base, step int64, loMask uint64, lo, hi int64) {
		if step < -100 || step > 100 {
			step %= 101
		}
		if base < -1_000_000 || base > 1_000_000 {
			base %= 1_000_000
		}
		if lo > hi {
			lo, hi = hi, lo
		}
		const n = 32
		recs := make([]CommonPrimaryLeafRecord, n)
		vals := make([]int64, n)
		for i := range n {
			v := base + int64(i)*step
			vals[i] = v
			note := `"ok"`
			if (loMask>>uint(i&31))&1 == 1 {
				note = "null"
			}
			recs[i] = CommonPrimaryLeafRecord{
				Key:   fmt.Appendf(nil, "k%04d", i),
				Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"n":%d,"note":%s}`, v, note)},
			}
		}
		storeID := unifiedTestStoreID()
		logicalID, _ := CommonPrimaryLeafLogicalID(0)
		bounds := unifiedTestBounds()
		builder := NewUnifiedPrimaryLeafBuilder()
		page := make([]byte, CommonPrimaryLeafMaxExtentBytes)
		hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
		enc, err := EncodeBestCompactPrimaryStripeWithDict(page, hdr, storeID, recs, builder, nil)
		if err != nil {
			return
		}
		view, err := OpenCompactPrimaryStripeWithDict(enc, storeID, 0, PageRef{Offset: 4096, Length: uint32(len(enc)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}, 2, bounds, nil)
		if err != nil {
			t.Fatal(err)
		}
		q := &LeafQuery{
			Preds: []LeafPredicate{{Key: []byte("n"), Op: LeafPredRangeInt, IntLo: lo, IntHi: hi, LoIncl: true, HiIncl: true}},
		}
		specs := []LeafAggSpec{
			{Op: LeafAggCountStar},
			{Op: LeafAggCount, Key: []byte("note")},
			{Op: LeafAggSumInt, Key: []byte("n")},
			{Op: LeafAggMinInt, Key: []byte("n")},
			{Op: LeafAggMaxInt, Key: []byte("n")},
		}
		acc := make([]LeafAggAcc, len(specs))
		var sc LateMatScratch
		gotM, ok, err := view.ExecuteLateMatAgg(q, specs, acc, &sc)
		if err != nil || !ok {
			t.Fatalf("ExecuteLateMatAgg failed: ok=%v err=%v", ok, err)
		}
		want := make([]LeafAggAcc, len(specs))
		wantM := 0
		for i, v := range vals {
			if v < lo || v > hi {
				continue
			}
			wantM++
			want[0].Count++
			if (loMask>>uint(i&31))&1 == 0 {
				want[1].Count++
			}
			want[2].HasValue = true
			want[2].IntVal += v
			if !want[3].HasValue || v < want[3].IntVal {
				want[3].HasValue, want[3].IntVal = true, v
			}
			if !want[4].HasValue || v > want[4].IntVal {
				want[4].HasValue, want[4].IntVal = true, v
			}
		}
		if gotM != wantM {
			t.Fatalf("matched got=%d want=%d", gotM, wantM)
		}
		for i := range specs {
			if acc[i] != want[i] {
				t.Fatalf("agg[%d] got=%+v want=%+v (base=%d step=%d lo=%d hi=%d)", i, acc[i], want[i], base, step, lo, hi)
			}
		}
	})
}
