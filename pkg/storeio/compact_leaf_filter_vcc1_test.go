package storeio

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/thesyncim/vibecodec/compactprimary"
)

func buildTestVCC1Leaf(t testing.TB, n int, withExc, withNulls bool) (records []CommonPrimaryLeafRecord, view *CompactPrimaryStripeView) {
	t.Helper()
	countries := []string{"DE", "FR", "IT", "ES", "NL", "BE", "AT", "JP", "UK", "US", "CA", "BR"}
	currencies := []string{"EUR", "EUR", "EUR", "EUR", "EUR", "EUR", "EUR", "JPY", "GBP", "USD", "CAD", "BRL"}
	records = make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		created := int64(1700000000 + ((uint64(i) * 2654435761) & 0x3fffff))
		updated := created + int64((i%7)*10)
		if withExc && i%29 == 0 {
			updated = created + 999999
		}
		ci := i % len(countries)
		country := countries[ci]
		currency := currencies[ci]
		if withExc && i%61 == 0 {
			currency = "CHF"
		}
		var doc []byte
		if withNulls && i%67 == 0 {
			doc = fmt.Appendf(nil,
				`{"created_at":%d,"updated_at":%d,"country":%q,"currency":null,"amount":%d}`,
				created, updated, country, 100+i%50,
			)
		} else {
			doc = fmt.Appendf(nil,
				`{"created_at":%d,"updated_at":%d,"country":%q,"currency":%q,"amount":%d}`,
				created, updated, country, currency, 100+i%50,
			)
		}
		records[i] = CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%06d", i),
			Value: CommonPrimaryLeafValue{Inline: doc},
		}
	}
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayloadWithVCC1(records, builder, nil)
	if err != nil {
		t.Fatalf("BuildCompactPrimaryStripePayloadWithVCC1: %v", err)
	}
	if len(payload) < 12 || payload[11]&compactPrimaryHasVCC1 == 0 {
		t.Fatalf("expected compactPrimaryHasVCC1 flag set on VCC1 leaf (n=%d)", n)
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeCompactPrimaryStripeWithVCC1(
		make([]byte, extent),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
		records, builder,
	)
	if err != nil {
		t.Fatalf("EncodeCompactPrimaryStripeWithVCC1: %v", err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	v, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatalf("OpenCompactPrimaryStripe: %v", err)
	}
	return records, &v
}

func TestVCC1LateMatFilterAggGroupByParityAndZeroAllocs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		n         int
		withExc   bool
		withNulls bool
	}{
		{"pure_vcc1", 256, false, false},
		{"with_exceptions", 256, true, false},
		{"with_exceptions_and_nulls", 256, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			records, view := buildTestVCC1Leaf(t, tc.n, tc.withExc, tc.withNulls)
			var sc LateMatScratch

			// Expected values computed straight from ground-truth rows.
			expectedRows := func(pred func(created, updated int64, currency string, isNull bool) bool) (rows []int, sumUpd, minUpd, maxUpd int64, curNonNull int64) {
				minUpd, maxUpd = 1<<62, -(1 << 62)
				for i, r := range records {
					created, updated, cur, isNull := parseTestVCC1Row(t, r.Value.Inline)
					if !pred(created, updated, cur, isNull) {
						continue
					}
					rows = append(rows, i)
					sumUpd += updated
					if updated < minUpd {
						minUpd = updated
					}
					if updated > maxUpd {
						maxUpd = updated
					}
					if !isNull {
						curNonNull++
					}
				}
				return
			}

			// 1. CrossFD equality filter + late-materialized CrossDelta & CrossFD projection.
			qEUR := LeafQuery{
				Preds:   []LeafPredicate{{Key: []byte("currency"), Op: LeafPredEqString, Str: []byte("EUR")}},
				Project: [][]byte{[]byte("updated_at"), []byte("currency")},
			}
			var gotRows []int
			matched, sup, err := view.ExecuteLateMat(&qEUR, &sc, func(row int, vals [][]byte, missing uint64) error {
				if missing != 0 {
					t.Fatalf("unexpected missing mask %x at row %d", missing, row)
				}
				gotRows = append(gotRows, row)
				_, wantUpd, wantCur, _ := parseTestVCC1Row(t, records[row].Value.Inline)
				if !bytes.Equal(vals[0], AppendCanonicalInt(nil, wantUpd)) {
					t.Fatalf("row %d updated_at got %q want %d", row, vals[0], wantUpd)
				}
				if !bytes.Equal(vals[1], fmt.Appendf(nil, "%q", wantCur)) {
					t.Fatalf("row %d currency got %q want %q", row, vals[1], wantCur)
				}
				return nil
			})
			if err != nil || !sup {
				t.Fatalf("ExecuteLateMat CrossFD eq: sup=%v err=%v", sup, err)
			}
			wantRows, wantSum, wantMin, wantMax, wantNonNull := expectedRows(func(_, _ int64, cur string, isNull bool) bool {
				return !isNull && cur == "EUR"
			})
			if matched != len(wantRows) || len(gotRows) != len(wantRows) {
				t.Fatalf("CrossFD eq matched=%d got=%d want=%d", matched, len(gotRows), len(wantRows))
			}

			// 2. CrossFD negated + CrossDelta range filter.
			cut := int64(1700000000 + 0x180000)
			qRange := LeafQuery{
				Preds: []LeafPredicate{
					{Key: []byte("currency"), Op: LeafPredEqString, Str: []byte("EUR"), Negate: true},
					{Key: []byte("updated_at"), Op: LeafPredRangeInt, IntLo: cut, IntHi: 1 << 60, LoIncl: true, HiIncl: true},
				},
			}
			m2, sup2, err2 := view.ExecuteLateMat(&qRange, &sc, nil)
			want2, _, _, _, _ := expectedRows(func(_, upd int64, cur string, isNull bool) bool {
				return (isNull || cur != "EUR") && upd >= cut
			})
			if err2 != nil || !sup2 || m2 != len(want2) {
				t.Fatalf("CrossDelta+NegCrossFD: m=%d want=%d sup=%v err=%v", m2, len(want2), sup2, err2)
			}

			// 3. CrossFD IS NULL / IS NOT NULL.
			qNull := LeafQuery{Preds: []LeafPredicate{{Key: []byte("currency"), Op: LeafPredIsNull}}}
			mNull, supNull, errNull := view.ExecuteLateMat(&qNull, &sc, nil)
			wantNull, _, _, _, _ := expectedRows(func(_, _ int64, _ string, isNull bool) bool { return isNull })
			if errNull != nil || !supNull || mNull != len(wantNull) {
				t.Fatalf("CrossFD IS NULL: m=%d want=%d sup=%v err=%v", mNull, len(wantNull), supNull, errNull)
			}

			// 4. ExecuteLateMatAgg over CrossDelta + CrossFD.
			aggSpecs := []LeafAggSpec{
				{Op: LeafAggCountStar},
				{Op: LeafAggCount, Key: []byte("currency")},
				{Op: LeafAggSumInt, Key: []byte("updated_at")},
				{Op: LeafAggMinInt, Key: []byte("updated_at")},
				{Op: LeafAggMaxInt, Key: []byte("updated_at")},
			}
			var acc [5]LeafAggAcc
			am, asup, aerr := view.ExecuteLateMatAgg(&qEUR, aggSpecs, acc[:], &sc)
			if aerr != nil || !asup || am != len(wantRows) {
				t.Fatalf("ExecuteLateMatAgg: m=%d want=%d sup=%v err=%v", am, len(wantRows), asup, aerr)
			}
			if acc[0].Count != int64(len(wantRows)) || acc[1].Count != wantNonNull ||
				acc[2].IntVal != wantSum || acc[3].IntVal != wantMin || acc[4].IntVal != wantMax {
				t.Fatalf("agg mismatch: got=%+v want=(cnt=%d nn=%d sum=%d min=%d max=%d)",
					acc, len(wantRows), wantNonNull, wantSum, wantMin, wantMax)
			}

			// 5. ExecuteLateMatGroupBy on CrossFD (hash-free flat-array!).
			var gs GroupByScratch
			gSpecs := []LeafAggSpec{
				{Op: LeafAggCountStar},
				{Op: LeafAggSumInt, Key: []byte("updated_at")},
			}
			gs.Reset(len(gSpecs))
			gm, gsup, gerr := view.ExecuteLateMatGroupBy(nil, LeafGroupKey{Key: []byte("currency")}, gSpecs, &gs)
			if gerr != nil || !gsup || gm != tc.n {
				t.Fatalf("ExecuteLateMatGroupBy: m=%d want=%d sup=%v err=%v", gm, tc.n, gsup, gerr)
			}
			wantGrpSum := make(map[string]int64)
			wantGrpCnt := make(map[string]int64)
			for _, r := range records {
				_, upd, cur, isNull := parseTestVCC1Row(t, r.Value.Inline)
				k := fmt.Sprintf("%q", cur)
				if isNull {
					k = "null"
				}
				wantGrpSum[k] += upd
				wantGrpCnt[k]++
			}
			gotGroups := gs.Finalize()
			if len(gotGroups) != len(wantGrpCnt) {
				t.Fatalf("GroupBy groups=%d want=%d", len(gotGroups), len(wantGrpCnt))
			}
			for _, g := range gotGroups {
				k := "null"
				if !g.IsNull {
					k = string(g.KeyRaw)
				}
				if g.Aggs[0].Count != wantGrpCnt[k] || g.Aggs[1].IntVal != wantGrpSum[k] {
					t.Fatalf("group %s got=(cnt=%d sum=%d) want=(cnt=%d sum=%d)",
						k, g.Aggs[0].Count, g.Aggs[1].IntVal, wantGrpCnt[k], wantGrpSum[k])
				}
			}

			// 6. Warm zero-alloc gates across LateMat, Agg, and GroupBy.
			if allocs := testing.AllocsPerRun(50, func() {
				_, _, _ = view.ExecuteLateMat(&qEUR, &sc, nil)
			}); allocs != 0 {
				t.Fatalf("ExecuteLateMat warm allocs=%v, want 0", allocs)
			}
			if allocs := testing.AllocsPerRun(50, func() {
				var a [5]LeafAggAcc
				_, _, _ = view.ExecuteLateMatAgg(&qEUR, aggSpecs, a[:], &sc)
			}); allocs != 0 {
				t.Fatalf("ExecuteLateMatAgg warm allocs=%v, want 0", allocs)
			}
			if allocs := testing.AllocsPerRun(50, func() {
				gs.Reset(len(gSpecs))
				_, _, _ = view.ExecuteLateMatGroupBy(nil, LeafGroupKey{Key: []byte("currency")}, gSpecs, &gs)
			}); allocs != 0 {
				t.Fatalf("ExecuteLateMatGroupBy warm allocs=%v, want 0", allocs)
			}

			// 7. ExtractRawColumnStreams positive (with refs) and fail-closed negative (without ref).
			var rw RawStreamWorkspace
			fWithRef, err := NewUnifiedProjectionFilter([][]byte{[]byte("/created_at"), []byte("/updated_at"), []byte("/country"), []byte("/currency")})
			if err != nil {
				t.Fatal(err)
			}
			rows, streams, ok := rw.ExtractRawColumnStreams(view, fWithRef)
			if !ok || rows != tc.n || len(streams) != 4 {
				t.Fatalf("ExtractRawColumnStreams(with refs): ok=%v rows=%d len=%d", ok, rows, len(streams))
			}
			if streams[1].Kind != RawStreamCrossDelta || streams[1].SubKind != 0 {
				t.Fatalf("updated_at stream got (%v, sub=%d) want (CrossDelta, 0)", streams[1].Kind, streams[1].SubKind)
			}
			if streams[3].Kind != RawStreamCrossFD || streams[3].SubKind != 2 {
				t.Fatalf("currency stream got (%v, sub=%d) want (CrossFD, 2)", streams[3].Kind, streams[3].SubKind)
			}
			fNoRef, err := NewUnifiedProjectionFilter([][]byte{[]byte("/currency")})
			if err != nil {
				t.Fatal(err)
			}
			if _, _, ok := rw.ExtractRawColumnStreams(view, fNoRef); ok {
				t.Fatalf("expected ExtractRawColumnStreams without ref column to decline")
			}
		})
	}
}

func parseTestVCC1Row(t testing.TB, doc []byte) (created, updated int64, currency string, isNull bool) {
	t.Helper()
	// Minimal deterministic parser for buildTestVCC1Leaf docs.
	if _, err := fmt.Sscanf(string(doc), `{"created_at":%d,"updated_at":%d,`, &created, &updated); err != nil {
		t.Fatalf("parse ints %q: %v", doc, err)
	}
	idx := bytes.Index(doc, []byte(`"currency":`))
	if idx < 0 {
		t.Fatalf("missing currency in %q", doc)
	}
	rest := doc[idx+len(`"currency":`):]
	if bytes.HasPrefix(rest, []byte("null")) {
		return created, updated, "", true
	}
	end := bytes.IndexByte(rest[1:], '"')
	return created, updated, string(rest[1 : 1+end]), false
}

func BenchmarkVCC1LateMatFilter(b *testing.B) {
	_, view := buildTestVCC1Leaf(b, 512, true, false)
	var sc LateMatScratch
	q := LeafQuery{
		Preds: []LeafPredicate{
			{Key: []byte("currency"), Op: LeafPredEqString, Str: []byte("EUR")},
			{Key: []byte("updated_at"), Op: LeafPredRangeInt, IntLo: 1700000000 + 200*60, IntHi: 1 << 60, LoIncl: true, HiIncl: true},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		m, ok, err := view.ExecuteLateMat(&q, &sc, nil)
		if err != nil || !ok || m == 0 {
			b.Fatalf("unexpected: m=%d ok=%v err=%v", m, ok, err)
		}
	}
}

func BenchmarkVCC1LateMatGroupBy(b *testing.B) {
	_, view := buildTestVCC1Leaf(b, 512, true, false)
	var gs GroupByScratch
	specs := []LeafAggSpec{
		{Op: LeafAggCountStar},
		{Op: LeafAggSumInt, Key: []byte("updated_at")},
	}
	key := LeafGroupKey{Key: []byte("currency")}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		gs.Reset(len(specs))
		m, ok, err := view.ExecuteLateMatGroupBy(nil, key, specs, &gs)
		if err != nil || !ok || m != 512 {
			b.Fatalf("unexpected: m=%d ok=%v err=%v", m, ok, err)
		}
	}
}

func TestFromCPPointValueMapsAllKinds(t *testing.T) {
	cases := []struct {
		in   compactprimary.PointValue
		want CompactPointKind
	}{
		{compactprimary.PointValue{Kind: compactprimary.PointNull, Raw: []byte("null")}, CompactPointNull},
		{compactprimary.PointValue{Kind: compactprimary.PointBool, BoolVal: true, Raw: []byte("true")}, CompactPointBool},
		{compactprimary.PointValue{Kind: compactprimary.PointInt64, IntVal: 42, Raw: []byte("42")}, CompactPointInt64},
		{compactprimary.PointValue{Kind: compactprimary.PointString, Text: []byte("existing"), Raw: []byte(`"existing"`)}, CompactPointString},
		{compactprimary.PointValue{Kind: compactprimary.PointRaw, Raw: []byte(`{"a":1}`)}, CompactPointRaw},
		{compactprimary.PointValue{Kind: compactprimary.PointRaw + 1}, CompactPointMissing},
	}
	for _, tc := range cases {
		got := fromCPPointValue(tc.in)
		if got.Kind != tc.want || got.BoolVal != tc.in.BoolVal || got.IntVal != tc.in.IntVal ||
			!bytes.Equal(got.Text, tc.in.Text) || !bytes.Equal(got.Raw, tc.in.Raw) {
			t.Fatalf("fromCPPointValue(%+v) = %+v, want kind %v", tc.in, got, tc.want)
		}
	}
}
