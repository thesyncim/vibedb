package storeio

import (
	"bytes"
	"fmt"
	"testing"
)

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
