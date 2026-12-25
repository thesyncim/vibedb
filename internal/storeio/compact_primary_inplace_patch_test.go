package storeio

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"runtime/debug"
	"strings"
	"testing"
)

func compactInPlaceRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func buildInplacePatchFixture(t testing.TB, rows int, multiShape bool) (*CompactPrimaryStripeView, []byte, [][]byte, [16]byte, *UnifiedPrimaryLeafBuilder) {
	t.Helper()
	keys := make([][]byte, rows)
	records := make([]CommonPrimaryLeafRecord, rows)
	tiers := []string{"free", "pro", "team", "ent"}
	dates := []string{
		"2024-01-01", "2024-02-15", "2024-03-20", "2024-04-11",
		"2024-05-05", "2024-06-30", "2024-07-19", "2024-08-22",
		"2024-09-09", "2024-10-14", "2024-11-28", "2024-12-31",
	}
	for i := range rows {
		keys[i] = fmt.Appendf(nil, "doc:%06d", i)
		score := ((uint32(i)*2654435761 + 12345) >> 22) % 1000
		var doc []byte
		if multiShape && i%5 == 0 {
			doc = fmt.Appendf(nil, `{"date":"%s","extra":true,"id":%d,"score":%d,"tier":"%s"}`,
				dates[(i*7)%len(dates)], i, score, tiers[(i*3)%len(tiers)])
		} else {
			doc = fmt.Appendf(nil, `{"date":"%s","id":%d,"score":%d,"tier":"%s"}`,
				dates[(i*7)%len(dates)], i, score, tiers[(i*3)%len(tiers)])
		}
		records[i] = CommonPrimaryLeafRecord{
			Key:   keys[i],
			Value: CommonPrimaryLeafValue{Inline: doc},
			Slot:  uint8(i % CommonPrimaryLeafWideSlots),
		}
	}
	storeID := [16]byte{1, 3, 5, 7, 9, 11, 13, 15, 2, 4, 6, 8, 10, 12, 14, 16}
	builder := NewUnifiedPrimaryLeafBuilder()
	const extent = 65536
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent), CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: 1, Bucket: 0, PageSize: extent,
		},
		records, builder,
	)
	if err != nil {
		t.Fatalf("EncodeCompactPrimaryStripe: %v", err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: extent, LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatalf("OpenCompactPrimaryStripe: %v", err)
	}
	return &view, page, keys, storeID, builder
}

func verifyStripeDecodedParity(t testing.TB, gotPage, wantPage []byte, storeID [16]byte, gen uint64) {
	t.Helper()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	gotRef := PageRef{Offset: 4096, Length: uint32(len(gotPage)), LogicalID: logicalID, Generation: gen, Kind: PagePrimaryLeaf}
	wantRef := PageRef{Offset: 4096, Length: uint32(len(wantPage)), LogicalID: logicalID, Generation: gen, Kind: PagePrimaryLeaf}
	got, err := OpenCompactPrimaryStripe(gotPage, storeID, 0, gotRef, gen, unifiedTestBounds())
	if err != nil {
		t.Fatalf("OpenCompactPrimaryStripe(got): %v", err)
	}
	want, err := OpenCompactPrimaryStripe(wantPage, storeID, 0, wantRef, gen, unifiedTestBounds())
	if err != nil {
		t.Fatalf("OpenCompactPrimaryStripe(want): %v", err)
	}
	if got.Len() != want.Len() {
		t.Fatalf("row count mismatch: got=%d want=%d", got.Len(), want.Len())
	}
	var gb, wb, gk, wk []byte
	for row := 0; row < want.Len(); row++ {
		gk, _ = got.AppendKey(gk[:0], row)
		wk, _ = want.AppendKey(wk[:0], row)
		if !bytes.Equal(gk, wk) {
			t.Fatalf("row %d key mismatch: got=%q want=%q", row, gk, wk)
		}
		gb, _ = got.AppendValue(gb[:0], row)
		wb, _ = want.AppendValue(wb[:0], row)
		if !bytes.Equal(gb, wb) {
			t.Fatalf("row %d value mismatch: got=%q want=%q", row, gb, wb)
		}
	}
}

func TestTryPatchCompactLeafInPlaceParityAndZeroAllocs(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rows       int
		multiShape bool
	}{
		{name: "single_shape_128", rows: 128, multiShape: false},
		{name: "multi_shape_128", rows: 128, multiShape: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view, _, keys, storeID, builder := buildInplacePatchFixture(t, tc.rows, tc.multiShape)
			changes := make([]CompactPrimaryChange, 0, 16)
			for _, idx := range []int{0, 5, 17, 63, 64, 100, 127} {
				var doc []byte
				if tc.multiShape && idx%5 == 0 {
					doc = fmt.Appendf(nil, `{"date":"2024-06-30","extra":true,"id":%d,"score":500,"tier":"team"}`, idx)
				} else {
					doc = fmt.Appendf(nil, `{"date":"2024-06-30","id":%d,"score":500,"tier":"team"}`, idx)
				}
				changes = append(changes, CompactPrimaryChange{
					Key:   keys[idx],
					Value: CommonPrimaryLeafValue{Inline: doc},
				})
			}
			hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
			gotBuf := make([]byte, 65536)
			gotPage, gotRows, ok, err := TryPatchCompactLeafInPlace(gotBuf, hdr, view, changes, builder)
			if err != nil || !ok || gotRows != tc.rows {
				t.Fatalf("TryPatchCompactLeafInPlace = (rows=%d, ok=%v, err=%v), want (%d, true, nil)", gotRows, ok, err, tc.rows)
			}
			// Must reopen with verified CRC32C and match MergeCompactPrimaryStripe row-for-row.
			wantBuf := make([]byte, 65536)
			wantPage, _, err := MergeCompactPrimaryStripe(wantBuf, hdr, view, changes, CompactPrimaryStripeMaxRows, builder)
			if err != nil {
				t.Fatalf("MergeCompactPrimaryStripe: %v", err)
			}
			verifyStripeDecodedParity(t, gotPage, wantPage, storeID, 2)

			// Strict warm zero-alloc gate.
			allocs := testing.AllocsPerRun(500, func() {
				_, _, ok, err := TryPatchCompactLeafInPlace(gotBuf, hdr, view, changes, builder)
				if err != nil || !ok {
					t.Fatalf("warm patch failed: ok=%v err=%v", ok, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("TryPatchCompactLeafInPlace allocs = %.2f, want 0", allocs)
			}
		})
	}
}

func TestTryPatchCompactLeafInPlaceFailClosed(t *testing.T) {
	view, origPage, keys, storeID, builder := buildInplacePatchFixture(t, 128, false)
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
	dst := make([]byte, 65536)

	cases := []struct {
		name    string
		changes []CompactPrimaryChange
	}{
		{name: "empty", changes: nil},
		{name: "insert", changes: []CompactPrimaryChange{{Key: []byte("doc:999999"), Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":1,"score":1,"tier":"pro"}`)}}}},
		{name: "delete", changes: []CompactPrimaryChange{{Key: keys[1], Remove: true}}},
		{name: "shape_change", changes: []CompactPrimaryChange{{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","extra":1,"id":1,"score":1,"tier":"pro"}`)}}}},
		{name: "for_overflow", changes: []CompactPrimaryChange{{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":1,"score":99999999,"tier":"pro"}`)}}}},
		{name: "for_underflow", changes: []CompactPrimaryChange{{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":1,"score":-1,"tier":"pro"}`)}}}},
		{name: "date_overflow", changes: []CompactPrimaryChange{{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2099-01-01","id":1,"score":1,"tier":"pro"}`)}}}},
		{name: "missing_dict_entry", changes: []CompactPrimaryChange{{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":1,"score":1,"tier":"enterprise-unknown"}`)}}}},
		{name: "duplicate_key", changes: []CompactPrimaryChange{
			{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":1,"score":1,"tier":"pro"}`)}},
			{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":1,"score":2,"tier":"pro"}`)}},
		}},
		{name: "unsorted_keys", changes: []CompactPrimaryChange{
			{Key: keys[5], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":5,"score":1,"tier":"pro"}`)}},
			{Key: keys[2], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":2,"score":2,"tier":"pro"}`)}},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clear(dst[:len(origPage)])
			page, _, ok, err := TryPatchCompactLeafInPlace(dst, hdr, view, tc.changes, builder)
			if err != nil || ok || page != nil {
				t.Fatalf("expected fail-closed (nil, false, nil), got (len=%d, ok=%v, err=%v)", len(page), ok, err)
			}
			for _, b := range dst[:len(origPage)] {
				if b != 0 {
					t.Fatal("fail-closed path mutated dst")
				}
			}
		})
	}
	// Overlapping dst/src must fail closed.
	if _, _, ok, err := TryPatchCompactLeafInPlace(origPage, hdr, view, []CompactPrimaryChange{
		{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: []byte(`{"date":"2024-01-01","id":1,"score":5,"tier":"pro"}`)}},
	}, builder); err != nil || ok {
		t.Fatalf("overlapping dst accepted: ok=%v err=%v", ok, err)
	}
	// Unsorted replacements sibling must succeed and match sorted path.
	reps := []CommonPrimaryUnifiedReplacement{
		{Key: keys[17], Value: []byte(`{"date":"2024-06-30","id":17,"score":501,"tier":"team"}`)},
		{Key: keys[5], Value: []byte(`{"date":"2024-06-30","id":5,"score":502,"tier":"pro"}`)},
	}
	gotRep, repRows, repOK, repErr := TryPatchCompactLeafInPlaceReplacements(dst, hdr, view, reps, builder)
	if repErr != nil || !repOK || repRows != 128 {
		t.Fatalf("TryPatchCompactLeafInPlaceReplacements = (%d,%v,%v)", repRows, repOK, repErr)
	}
	sortedChanges := []CompactPrimaryChange{
		{Key: keys[5], Value: CommonPrimaryLeafValue{Inline: reps[1].Value}},
		{Key: keys[17], Value: CommonPrimaryLeafValue{Inline: reps[0].Value}},
	}
	wantBuf := make([]byte, 65536)
	wantPage, _, wantErr := MergeCompactPrimaryStripe(wantBuf, hdr, view, sortedChanges, CompactPrimaryStripeMaxRows, builder)
	if wantErr != nil {
		t.Fatalf("MergeCompactPrimaryStripe: %v", wantErr)
	}
	verifyStripeDecodedParity(t, gotRep, wantPage, storeID, 2)
}

func FuzzTryPatchCompactLeafInPlace(f *testing.F) {
	f.Add(uint8(0), uint16(0), uint8(0), uint8(0))
	f.Add(uint8(42), uint16(500), uint8(2), uint8(1))
	f.Add(uint8(127), uint16(999), uint8(3), uint8(3))
	f.Fuzz(func(t *testing.T, rowIdx uint8, score uint16, tierIdx uint8, dateIdx uint8) {
		view, _, keys, storeID, builder := buildInplacePatchFixture(t, 128, false)
		tiers := []string{"free", "pro", "team", "ent", "unknown"}
		dates := []string{"2024-01-01", "2024-02-15", "2024-06-30", "2024-12-31", "2030-01-01"}
		idx := int(rowIdx) % 128
		doc := fmt.Appendf(nil, `{"date":"%s","id":%d,"score":%d,"tier":"%s"}`,
			dates[int(dateIdx)%len(dates)], idx, score, tiers[int(tierIdx)%len(tiers)])
		changes := []CompactPrimaryChange{{Key: keys[idx], Value: CommonPrimaryLeafValue{Inline: doc}}}
		hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
		gotBuf := make([]byte, 65536)
		gotPage, _, ok, err := TryPatchCompactLeafInPlace(gotBuf, hdr, view, changes, builder)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !ok {
			return
		}
		wantBuf := make([]byte, 65536)
		wantPage, _, err := MergeCompactPrimaryStripe(wantBuf, hdr, view, changes, CompactPrimaryStripeMaxRows, builder)
		if err != nil {
			t.Fatalf("MergeCompactPrimaryStripe: %v", err)
		}
		verifyStripeDecodedParity(t, gotPage, wantPage, storeID, 2)
	})
}

func BenchmarkTryPatchCompactLeafInPlaceVsMerge(b *testing.B) {
	view, _, keys, storeID, builder := buildInplacePatchFixture(b, 128, false)
	changes := make([]CompactPrimaryChange, 0, 16)
	for _, idx := range []int{0, 8, 16, 24, 32, 48, 64, 80, 96, 112, 120, 127} {
		changes = append(changes, CompactPrimaryChange{
			Key:   keys[idx],
			Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"date":"2024-06-30","id":%d,"score":500,"tier":"team"}`, idx)},
		})
	}
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
	dst := make([]byte, 65536)

	b.Run("merge_full", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := MergeCompactPrimaryStripe(dst, hdr, view, changes, CompactPrimaryStripeMaxRows, builder); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("inplace_patch", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, ok, err := TryPatchCompactLeafInPlace(dst, hdr, view, changes, builder); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
}

func TestTryPatchCompactLeafInPlaceVCC1(t *testing.T) {
	const rows = 256
	records := make([]CommonPrimaryLeafRecord, rows)
	keys := make([][]byte, rows)
	geos := [][2]string{{"US", "USD"}, {"DE", "EUR"}, {"JP", "JPY"}, {"GB", "GBP"}}
	baseTS := int64(1704067200)
	createdVals := make([]int64, rows)
	updatedVals := make([]int64, rows)
	scoreVals := make([]int, rows)
	for i := range rows {
		keys[i] = fmt.Appendf(nil, "ord:%06d", i)
		g := geos[i%len(geos)]
		// Non-linear hashed sequences so created_at is FOR, updated_at is CrossDelta,
		// country is Dictionary, currency is CrossFD, and score is independent FOR.
		h1 := (uint32(i)*2654435761 + 12345) >> 16
		h2 := (uint32(i)*2246822519 + 54321) >> 22
		h3 := (uint32(i)*3266489917 + 77777) >> 22
		createdVals[i] = baseTS + int64(h1%50000)
		updatedVals[i] = createdVals[i] + int64(h2%60)
		scoreVals[i] = int(h3 % 1000)
		doc := fmt.Appendf(nil,
			`{"country":"%s","created_at":%d,"currency":"%s","score":%d,"updated_at":%d}`,
			g[0], createdVals[i], g[1], scoreVals[i], updatedVals[i],
		)
		records[i] = CommonPrimaryLeafRecord{
			Key:   keys[i],
			Value: CommonPrimaryLeafValue{Inline: doc},
			Slot:  uint8(i % CommonPrimaryLeafWideSlots),
		}
	}
	storeID := [16]byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 2, 3, 4, 5, 6, 7, 8}
	builder := NewUnifiedPrimaryLeafBuilder()
	const extent = 65536
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: extent},
		records, builder,
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: extent, LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	if view.payload[11]&compactPrimaryHasVCC1 == 0 {
		t.Fatal("expected VCC1-encoded leaf fixture")
	}

	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
	dst := make([]byte, extent)

	// 1. Patching independent FOR column (score) must succeed in-place at 0 allocs warm.
	indepDoc := func(i, score int) []byte {
		g := geos[i%len(geos)]
		return fmt.Appendf(nil,
			`{"country":"%s","created_at":%d,"currency":"%s","score":%d,"updated_at":%d}`,
			g[0], createdVals[i], g[1], score, updatedVals[i],
		)
	}
	changes := []CompactPrimaryChange{
		{Key: keys[10], Value: CommonPrimaryLeafValue{Inline: indepDoc(10, 777)}},
		{Key: keys[200], Value: CommonPrimaryLeafValue{Inline: indepDoc(200, 123)}},
	}
	gotPage, gotRows, ok, err := TryPatchCompactLeafInPlace(dst, hdr, &view, changes, builder)
	if err != nil || !ok || gotRows != rows {
		t.Fatalf("TryPatchCompactLeafInPlace(VCC1 independent) = (%d,%v,%v), want (%d,true,nil)", gotRows, ok, err, rows)
	}
	wantPage, _, err := MergeCompactPrimaryStripe(make([]byte, extent), hdr, &view, changes, CompactPrimaryStripeMaxRows, builder)
	if err != nil {
		t.Fatal(err)
	}
	verifyStripeDecodedParity(t, gotPage, wantPage, storeID, 2)
	if allocs := testing.AllocsPerRun(200, func() {
		_, _, ok, err := TryPatchCompactLeafInPlace(dst, hdr, &view, changes, builder)
		if err != nil || !ok {
			t.Fatalf("warm VCC1 inplace patch failed: ok=%v err=%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("warm VCC1 inplace patch allocs = %.2f, want 0", allocs)
	}

	// 2. Patching a refHole (created_at or country) or dependent hole (updated_at or currency)
	// must fail closed cleanly without mutating dst.
	failCases := []struct {
		name string
		doc  []byte
	}{
		{"ref_int_created_at", fmt.Appendf(nil, `{"country":"DE","created_at":%d,"currency":"EUR","score":%d,"updated_at":%d}`, createdVals[1]+99, scoreVals[1], updatedVals[1])},
		{"ref_dict_country", fmt.Appendf(nil, `{"country":"JP","created_at":%d,"currency":"EUR","score":%d,"updated_at":%d}`, createdVals[1], scoreVals[1], updatedVals[1])},
		{"dep_cross_delta_updated_at", fmt.Appendf(nil, `{"country":"DE","created_at":%d,"currency":"EUR","score":%d,"updated_at":%d}`, createdVals[1], scoreVals[1], updatedVals[1]+50)},
		{"dep_cross_fd_currency", fmt.Appendf(nil, `{"country":"DE","created_at":%d,"currency":"JPY","score":%d,"updated_at":%d}`, createdVals[1], scoreVals[1], updatedVals[1])},
	}
	for _, tc := range failCases {
		t.Run("fail_closed_"+tc.name, func(t *testing.T) {
			clear(dst[:len(page)])
			p, _, ok, err := TryPatchCompactLeafInPlace(dst, hdr, &view, []CompactPrimaryChange{
				{Key: keys[1], Value: CommonPrimaryLeafValue{Inline: tc.doc}},
			}, builder)
			if err != nil || ok || p != nil {
				t.Fatalf("expected fail-closed on %s, got len=%d ok=%v err=%v", tc.name, len(p), ok, err)
			}
			for _, b := range dst[:len(page)] {
				if b != 0 {
					t.Fatalf("fail-closed %s mutated dst", tc.name)
				}
			}
		})
	}

	// 3. PatchCompactPrimaryStripeReplacements on a widened independent FOR hole
	// must replan only that hole, preserve compactPrimaryHasVCC1, and match row-for-row.
	widenDoc := indepDoc(10, 99999999)
	reps := []CommonPrimaryUnifiedReplacement{{Key: keys[10], Value: widenDoc, Slot: uint8(10 % CommonPrimaryLeafWideSlots)}}
	patched, ok, err := view.PatchCompactPrimaryStripeReplacements(dst, 2, reps, builder)
	if err != nil || !ok {
		t.Fatalf("PatchCompactPrimaryStripeReplacements(VCC1 widened) = (%v,%v)", ok, err)
	}
	if patched[PageHeaderSize+11]&compactPrimaryHasVCC1 == 0 {
		t.Fatal("expected PatchCompactPrimaryStripeReplacements to preserve compactPrimaryHasVCC1")
	}
	wantWidened, _, err := MergeCompactPrimaryStripe(
		make([]byte, extent), hdr, &view,
		[]CompactPrimaryChange{{Key: keys[10], Value: CommonPrimaryLeafValue{Inline: widenDoc}}},
		CompactPrimaryStripeMaxRows, builder,
	)
	if err != nil {
		t.Fatal(err)
	}
	verifyStripeDecodedParity(t, patched, wantWidened, storeID, 2)
}

func TestTryPatchCompactLeafInPlaceScalarPatchFastPath(t *testing.T) {
	const rows = 256
	records := make([]CommonPrimaryLeafRecord, rows)
	keys := make([][]byte, rows)
	geos := [][2]string{{"US", "USD"}, {"DE", "EUR"}, {"JP", "JPY"}, {"GB", "GBP"}}
	baseTS := int64(1704067200)
	createdVals := make([]int64, rows)
	updatedVals := make([]int64, rows)
	scoreVals := make([]int, rows)
	for i := range rows {
		keys[i] = fmt.Appendf(nil, "ord:%06d", i)
		g := geos[i%len(geos)]
		h1 := (uint32(i)*2654435761 + 12345) >> 16
		h2 := (uint32(i)*2246822519 + 54321) >> 22
		h3 := (uint32(i)*3266489917 + 77777) >> 22
		createdVals[i] = baseTS + int64(h1%50000)
		updatedVals[i] = createdVals[i] + int64(h2%60)
		scoreVals[i] = int(h3 % 1000)
		doc := fmt.Appendf(nil,
			`{"country":"%s","created_at":%d,"currency":"%s","score":%d,"updated_at":%d}`,
			g[0], createdVals[i], g[1], scoreVals[i], updatedVals[i],
		)
		records[i] = CommonPrimaryLeafRecord{
			Key:   keys[i],
			Value: CommonPrimaryLeafValue{Inline: doc},
			Slot:  uint8(i % CommonPrimaryLeafWideSlots),
		}
	}
	storeID := [16]byte{5, 4, 3, 2, 1, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1}
	builder := NewUnifiedPrimaryLeafBuilder()
	const extent = 65536
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: extent},
		records, builder,
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: extent, LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
	dstFast := make([]byte, extent)
	dstSlow := make([]byte, extent)

	repsFast := make([]CommonPrimaryUnifiedReplacement, 0, rows)
	repsSlow := make([]CommonPrimaryUnifiedReplacement, 0, rows)
	var canonBuf [512]byte
	var spanBuf [64]UnifiedTokenSpan
	var scratch []byte
	for i := 0; i < rows; i += 2 {
		g := geos[i%len(geos)]
		newScore := scoreVals[i]
		if i%4 == 0 {
			newScore = (scoreVals[i] + 7) % 1000
		}
		doc := fmt.Appendf(nil,
			`{"country":"%s","created_at":%d,"currency":"%s","score":%d,"updated_at":%d}`,
			g[0], createdVals[i], g[1], newScore, updatedVals[i],
		)
		canon, idx, ok := AppendFastCanonicalASCIISpans(canonBuf[:0], doc, spanBuf[:0], 0)
		if !ok {
			t.Fatalf("row %d canonicalize failed", i)
		}
		owned := append([]byte(nil), canon...)
		patch, nextScratch, resolved, err := view.PatchStableCanonicalReplacementScalarPatch(
			keys[i], uint8(i), idx, scratch,
		)
		scratch = nextScratch
		if err != nil || !resolved || !patch.valid() {
			t.Fatalf("row %d scalar patch: resolved=%v valid=%v err=%v", i, resolved, patch.valid(), err)
		}
		repsFast = append(repsFast, CommonPrimaryUnifiedReplacement{Key: keys[i], Value: owned, ScalarPatch: patch, Slot: uint8(i)})
		repsSlow = append(repsSlow, CommonPrimaryUnifiedReplacement{Key: keys[i], Value: owned, Slot: uint8(i)})
	}

	gotPage, gotRows, okF, errF := TryPatchCompactLeafInPlaceReplacements(dstFast, hdr, &view, repsFast, builder)
	wantPage, wantRows, okS, errS := TryPatchCompactLeafInPlaceReplacements(dstSlow, hdr, &view, repsSlow, builder)
	if errF != nil || errS != nil || !okF || !okS || gotRows != wantRows {
		t.Fatalf("fast=(%d,%v,%v) slow=(%d,%v,%v)", gotRows, okF, errF, wantRows, okS, errS)
	}
	if !bytes.Equal(gotPage, wantPage) {
		t.Fatal("ScalarPatch fast path produced different sealed page bytes than slow path")
	}

	// Ref-hole mutation certified by ScalarPatch must still fail closed.
	badDoc := fmt.Appendf(nil,
		`{"country":"%s","created_at":%d,"currency":"%s","score":%d,"updated_at":%d}`,
		geos[0][0], createdVals[0]+1, geos[0][1], scoreVals[0], updatedVals[0],
	)
	canon, idx, _ := AppendFastCanonicalASCIISpans(canonBuf[:0], badDoc, spanBuf[:0], 0)
	badPatch, _, _, _ := view.PatchStableCanonicalReplacementScalarPatch(keys[0], 0, idx, scratch)
	if badPatch.valid() {
		badRep := []CommonPrimaryUnifiedReplacement{{Key: keys[0], Value: canon, ScalarPatch: badPatch, Slot: 0}}
		if _, _, ok, err := TryPatchCompactLeafInPlaceReplacements(dstFast, hdr, &view, badRep, builder); err != nil || ok {
			t.Fatalf("expected ref-hole ScalarPatch mutation to fail closed, got ok=%v err=%v", ok, err)
		}
	}

	// Warm 0 B/op, 0 allocs/op gate on ScalarPatch fast path (non-race: -race instruments sync.Pool).
	if !compactInPlaceRaceEnabled() {
		if allocs := testing.AllocsPerRun(50, func() {
			_, _, ok, err := TryPatchCompactLeafInPlaceReplacements(dstFast, hdr, &view, repsFast, builder)
			if err != nil || !ok {
				t.Fatalf("warm fast patch failed: ok=%v err=%v", ok, err)
			}
		}); allocs != 0 {
			t.Fatalf("ScalarPatch inplace patch warm allocs=%.2f, want 0", allocs)
		}
	}
}

func BenchmarkTryPatchCompactLeafInPlaceScalarPatch(b *testing.B) {
	const rows = 2048
	records := make([]CommonPrimaryLeafRecord, rows)
	keys := make([][]byte, rows)
	for i := range rows {
		keys[i] = fmt.Appendf(nil, "doc-%06d", i)
		score := int(((uint32(i)*3266489917 + 77777) >> 22) % 1000)
		doc := fmt.Appendf(nil, `{"active":true,"country":"PT","id":%d,"note":"benchmark payload","score":%d}`, i, score)
		records[i] = CommonPrimaryLeafRecord{Key: keys[i], Value: CommonPrimaryLeafValue{Inline: doc}}
	}
	storeID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	builder := NewUnifiedPrimaryLeafBuilder()
	const extent = 65536
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: extent},
		records, builder,
	)
	if err != nil {
		b.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{Offset: 4096, Length: extent, LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf},
		1, unifiedTestBounds(),
	)
	if err != nil {
		b.Fatal(err)
	}
	repsFast := make([]CommonPrimaryUnifiedReplacement, 0, rows)
	repsSlow := make([]CommonPrimaryUnifiedReplacement, 0, rows)
	var canonBuf [512]byte
	var spanBuf [64]UnifiedTokenSpan
	var scratch []byte
	for i := range rows {
		score := int((((uint32(i)*3266489917 + 77777) >> 22) + 7) % 1000)
		doc := fmt.Appendf(nil, `{"active":true,"country":"PT","id":%d,"note":"benchmark payload","score":%d}`, i, score)
		canon, idx, ok := AppendFastCanonicalASCIISpans(canonBuf[:0], doc, spanBuf[:0], 0)
		if !ok {
			b.Fatal("canonicalize failed")
		}
		owned := append([]byte(nil), canon...)
		patch, nextScratch, resolved, err := view.PatchStableCanonicalReplacementScalarPatch(keys[i], 0, idx, scratch)
		scratch = nextScratch
		if err != nil || !resolved || !patch.valid() {
			b.Fatalf("scalar patch failed at %d", i)
		}
		repsFast = append(repsFast, CommonPrimaryUnifiedReplacement{Key: keys[i], Value: owned, ScalarPatch: patch})
		repsSlow = append(repsSlow, CommonPrimaryUnifiedReplacement{Key: keys[i], Value: owned})
	}
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 2, Bucket: 0}
	dst := make([]byte, extent)

	b.Run("no_patch_reparse", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, _, ok, err := TryPatchCompactLeafInPlaceReplacements(dst, hdr, &view, repsSlow, builder); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
	b.Run("scalar_patch_cached_shape", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, _, ok, err := TryPatchCompactLeafInPlaceReplacements(dst, hdr, &view, repsFast, builder); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	})
}

// Clearing long text must free it, also when the new value is already in the
// column's dictionary and every row could be patched in place.
func TestTryPatchCompactLeafInPlaceFreesLongDictionaryText(t *testing.T) {
	builder := NewUnifiedPrimaryLeafBuilder()
	var storeID [16]byte
	storeID[0] = 1
	const rows = 60
	value := func(row, short int) []byte {
		text := strings.Repeat("x", 40)
		if row >= short {
			sum := sha256.Sum256([]byte{byte(row)})
			text = hex.EncodeToString(sum[:])
			text += text + text + text
		}
		return fmt.Appendf(nil, `{"n":%d,"p":%q}`, row%3, text)
	}
	encode := func(short int) []byte {
		records := make([]CommonPrimaryLeafRecord, rows)
		for row := range records {
			records[row] = CommonPrimaryLeafRecord{
				Key: fmt.Appendf(nil, "key-%04d", row), Slot: uint8(row),
				Value: CommonPrimaryLeafValue{Inline: value(row, short)},
			}
		}
		page, err := EncodeBestCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes),
			CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1}, storeID, records, builder)
		if err != nil {
			t.Fatal(err)
		}
		return bytes.Clone(page)
	}
	page, want := encode(rows/2), len(encode(rows))
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	lastGeneration := uint64(1)
	for generation := uint64(2); generation < 2+rows/2; generation += 10 {
		stripe, err := OpenCompactPrimaryStripe(page, storeID, 0, PageRef{
			Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
			Generation: lastGeneration, Kind: PagePrimaryLeaf,
		}, generation, unifiedTestBounds())
		if err != nil {
			t.Fatal(err)
		}
		changes := make([]CompactPrimaryChange, 0, 10)
		first := rows/2 + int(generation) - 2
		for row := first; row < first+10; row++ {
			changes = append(changes, CompactPrimaryChange{
				Key:   fmt.Appendf(nil, "key-%04d", row),
				Value: CommonPrimaryLeafValue{Inline: value(row, rows)},
			})
		}
		header := CommonPrimaryLeafHeader{StoreID: storeID, Generation: generation}
		dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
		patched, _, ok, err := TryPatchCompactLeafInPlace(dst, header, &stripe, changes, builder)
		if err == nil && !ok {
			patched, _, err = MergeCompactPrimaryStripe(dst, header, &stripe, changes, CompactPrimaryStripeMaxRows, builder)
		}
		if err != nil {
			t.Fatal(err)
		}
		page, lastGeneration = bytes.Clone(patched), generation
	}
	if len(page) != want {
		t.Fatalf("the leaf takes %d bytes after its text is cleared, want %d", len(page), want)
	}
}
