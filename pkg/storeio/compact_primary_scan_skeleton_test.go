package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"
)

func buildCompactPrimaryTestStripeView(t testing.TB, records []CommonPrimaryLeafRecord, generation uint64) ([]byte, CompactPrimaryStripeView) {
	t.Helper()
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := int(physicalPageQuantum)
	for extent < PageHeaderSize+len(payload)+PageTrailerSize {
		extent <<= 1
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeCompactPrimaryStripe(
		make([]byte, extent),
		CommonPrimaryLeafHeader{
			StoreID: storeID, Generation: generation, Bucket: 0, PageSize: uint32(extent),
		},
		records, builder,
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(extent), LogicalID: logicalID,
			Generation: generation, Kind: PagePrimaryLeaf,
		},
		generation, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return page, view
}

func TestCompactPrimaryScanSkeletonHelpersParity(t *testing.T) {
	t.Run("compact_date12_exact_slice", func(t *testing.T) {
		var exact [12]byte
		var want []byte
		days := []int32{
			0, 1, 58, 59, 60, 61, 365, 366, 1460, 1461,
			719528, 730485, 737060, 738945, 739000,
			int32(compactDaysBeforeYear(10_000)) - 1,
		}
		for _, day := range days {
			want = appendCompactDate(want[:0], day)
			clear(exact[:])
			writeCompactDate12Fast(exact[:], day)
			if !bytes.Equal(exact[:], want) {
				t.Fatalf("writeCompactDate12Fast(%d): got %q want %q", day, exact[:], want)
			}
		}
		for day := int32(694018); day <= 767070; day++ {
			want = appendCompactDate(want[:0], day)
			writeCompactDate12Fast(exact[:], day)
			if !bytes.Equal(exact[:], want) {
				t.Fatalf("writeCompactDate12Fast(%d): got %q want %q", day, exact[:], want)
			}
		}
	})

	t.Run("fixed_uint9_and_shape_block_invalidation", func(t *testing.T) {
		var fast [16]byte
		var want []byte
		for _, v := range []uint32{0, 1, 42, 99999, 99999999, 100000000, 123456789, 999999999} {
			want = []byte(fmt.Sprintf("%09d", v))
			writeFixedUint9Fast(fast[:9], v)
			if !bytes.Equal(fast[:9], want) {
				t.Fatalf("writeFixedUint9Fast(%d): got %q want %q", v, fast[:9], want)
			}
		}
	})

	t.Run("canonical_uint6_and_int_and_fixed_uint8", func(t *testing.T) {
		var fast [32]byte
		var want []byte
		for _, v := range []uint32{0, 1, 9, 10, 99, 100, 999, 1000, 9999, 10000, 99999, 100000, 999999, 12345678, 99999999} {
			want = appendFixedUint8(want[:0], v)
			writeFixedUint8Fast(fast[:8], v)
			if !bytes.Equal(fast[:8], want) {
				t.Fatalf("writeFixedUint8Fast(%d): got %q want %q", v, fast[:8], want)
			}
		}
		for _, v := range []uint64{0, 1, 9, 10, 42, 99, 100, 512, 999, 1000, 4321, 9999, 10000, 54321, 99999, 100000, 999999} {
			want = appendCanonicalUint6(want[:0], v)
			n := writeCanonicalUint6Fast(fast[:], v)
			if !bytes.Equal(fast[:n], want) {
				t.Fatalf("writeCanonicalUint6Fast(%d): got %q want %q", v, fast[:n], want)
			}
		}
		for _, v := range []int64{-98765432, -999999, -1000, -999, -42, -1, 0, 1, 42, 999, 1000, 999999, 98765432} {
			want = AppendCanonicalInt(want[:0], v)
			n := writeCanonicalIntFast(fast[:], v)
			if !bytes.Equal(fast[:n], want) {
				t.Fatalf("writeCanonicalIntFast(%d): got %q want %q", v, fast[:n], want)
			}
		}
	})

	t.Run("helpers_zero_allocs", func(t *testing.T) {
		var dst [32]byte
		if allocs := testing.AllocsPerRun(100, func() {
			writeCompactDate12Fast(dst[:12], 738945)
			writeCanonicalUint6Fast(dst[:], 654321)
			writeCanonicalIntFast(dst[:], -123456)
			writeFixedUint8Fast(dst[:8], 87654321)
		}); allocs != 0 {
			t.Fatalf("skeleton helpers allocs = %v, want 0", allocs)
		}
	})
}

func TestCompactPrimaryScanSkeletonFixedBlitParityAndZeroAllocs(t *testing.T) {
	regions := []string{"AAA", "BBB", "CCC", "DDD"}
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	const count = 256
	records := make([]CommonPrimaryLeafRecord, count)
	for i := range count {
		day := base.AddDate(0, 0, i*3).Format("2006-01-02")
		var doc string
		if i%5 != 2 && i%5 != 3 {
			// Shape 0 has only fixed-width holes (uniform-length dict + date + 8-digit rankAffine).
			// Irregular gaps in leaf row indices ensure seq encodes as compactStreamRankAffine.
			doc = fmt.Sprintf(`{"code":"%s","day":"%s","seq":"%08d"}`, regions[i%len(regions)], day, i+1)
		} else {
			doc = fmt.Sprintf(`{"code":"%s","day":"%s","pad":"x","seq":"%08d"}`, regions[i%len(regions)], day, i+1)
		}
		records[i] = CommonPrimaryLeafRecord{
			Key:   []byte(fmt.Sprintf("doc:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
		}
	}
	_, view := buildCompactPrimaryTestStripeView(t, records, 1)

	var dec CompactPrimaryScanDecoder
	var fast CompactPrimaryScanFast
	dst := make([]byte, 0, 2048)

	seen := 0
	var handled bool
	var err error
	dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(k, v []byte) error {
		if !bytes.Equal(k, records[seen].Key) {
			return fmt.Errorf("row %d key got %q want %q", seen, k, records[seen].Key)
		}
		if !bytes.Equal(v, records[seen].Value.Inline) {
			return fmt.Errorf("row %d val got %q want %q", seen, v, records[seen].Value.Inline)
		}
		seen++
		return nil
	})
	if err != nil {
		t.Fatalf("drainLeaf err = %v", err)
	}
	if !handled || seen != count {
		for h := range int(dec.shapes[0].holes) {
			sv := dec.streamView[int(dec.shapes[0].first)+h]
			sf := dec.streamFast[int(dec.shapes[0].first)+h]
			t.Logf("hole %d: sv.kind=%d dictCount=%d width=%d dataLen=%d sf.kind=%d", h, sv.kind, sv.dictCount, sv.width, len(sv.data), sf.kind)
		}
		t.Fatalf("drainLeaf handled=%v seen=%d want true,%d (supported=%v keyKind=%d keyArith=%v keyPad=%v keyWidth=%d maxRow=%d shapeCount=%d shapeMax0=%d fixedMask=%#x)",
			handled, seen, count, dec.supported, dec.key.kind, dec.keyArith, dec.keyPad, dec.keyWidth, fast.maxRowBytes, view.shapeCount, dec.shapeMaxRow[0], fast.fixedMask)
	}
	if fast.fixedMask == 0 {
		t.Fatalf("expected fixedMask != 0 for fixed-width skeleton shape")
	}

	// Verify early callback error stops cleanly at the failing row.
	sentinel := errors.New("stop")
	dec.ClearBorrowed()
	fast.ClearBorrowed()
	stoppedAt := 0
	dst, nextRow, handled, err := fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(_, _ []byte) error {
		stoppedAt++
		if stoppedAt == 17 {
			return sentinel
		}
		return nil
	})
	if !errors.Is(err, sentinel) || !handled || nextRow != 17 {
		t.Fatalf("early stop got handled=%v nextRow=%d err=%v, want true,17,stop", handled, nextRow, err)
	}

	// Verify ClearBorrowed + reuse across a distinct generation.
	records2 := make([]CommonPrimaryLeafRecord, count)
	for i := range count {
		day := base.AddDate(0, 0, i+100).Format("2006-01-02")
		var doc string
		if i%5 != 2 && i%5 != 3 {
			doc = fmt.Sprintf(`{"code":"%s","day":"%s","seq":"%08d"}`, regions[(i+2)%len(regions)], day, i+1000)
		} else {
			doc = fmt.Sprintf(`{"code":"%s","day":"%s","pad":"y","seq":"%08d"}`, regions[(i+2)%len(regions)], day, i+1000)
		}
		records2[i] = CommonPrimaryLeafRecord{
			Key:   []byte(fmt.Sprintf("doc:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
		}
	}
	_, view2 := buildCompactPrimaryTestStripeView(t, records2, 2)
	dec.ClearBorrowed()
	fast.ClearBorrowed()
	seen = 0
	dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view2, 0, 0, count, func(k, v []byte) error {
		if !bytes.Equal(k, records2[seen].Key) || !bytes.Equal(v, records2[seen].Value.Inline) {
			return fmt.Errorf("reuse row %d mismatch", seen)
		}
		seen++
		return nil
	})
	if err != nil || !handled || seen != count {
		t.Fatalf("reuse drainLeaf got handled=%v seen=%d err=%v", handled, seen, err)
	}

	// Warm zero-alloc gate on fixed-offset skeleton blit path.
	if allocs := testing.AllocsPerRun(20, func() {
		var n int
		var ok bool
		var e error
		dst, n, ok, e = fast.drainLeaf(&dec, dst, &view2, 0, 0, count, func(_, _ []byte) error { return nil })
		if e != nil || !ok || n != count {
			t.Fatalf("warm fixed drainLeaf failed: ok=%v n=%d err=%v", ok, n, e)
		}
	}); allocs != 0 {
		t.Fatalf("warm fixed skeleton drainLeaf allocs = %v, want 0", allocs)
	}
}

func TestCompactPrimaryScanSkeletonBenchCorpusParityAndZeroAllocs(t *testing.T) {
	t.Run("low_4096", func(t *testing.T) {
		_, view, records := compactPrimaryTestPage(t, 4096, false)
		var refDec CompactPrimaryScanDecoder
		var refBuf []byte
		var dec CompactPrimaryScanDecoder
		var fast CompactPrimaryScanFast
		dst := make([]byte, 0, 4096)

		seen := 0
		var handled bool
		var err error
		dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view, 0, 0, len(records), func(k, v []byte) error {
			shape := view.rowShape(seen)
			ordinal := view.shapeOrdinal(seen, shape)
			var keyEnd int
			var ok bool
			refBuf, keyEnd, ok = refDec.appendKeyAndValue(refBuf[:0], &view, 0, seen, shape, ordinal)
			if !ok {
				return fmt.Errorf("row %d ref appendKeyAndValue failed", seen)
			}
			if !bytes.Equal(k, refBuf[:keyEnd]) {
				return fmt.Errorf("row %d key got %q want %q", seen, k, refBuf[:keyEnd])
			}
			if !bytes.Equal(v, refBuf[keyEnd:]) {
				return fmt.Errorf("row %d val got %q want %q", seen, v, refBuf[keyEnd:])
			}
			seen++
			return nil
		})
		if err != nil {
			t.Fatalf("drainLeaf err = %v", err)
		}
		if !handled || seen != len(records) {
			for s := range view.shapeCount {
				t.Logf("shape %d: holes=%d shapeMaxRow=%d", s, dec.shapes[s].holes, dec.shapeMaxRow[s])
				for h := range int(dec.shapes[s].holes) {
					sv := dec.streamView[int(dec.shapes[s].first)+h]
					sf := dec.streamFast[int(dec.shapes[s].first)+h]
					t.Logf("  hole %d: sv.kind=%d dictCount=%d width=%d dataLen=%d sf.kind=%d", h, sv.kind, sv.dictCount, sv.width, len(sv.data), sf.kind)
				}
			}
			t.Fatalf("drainLeaf handled=%v seen=%d want true,%d (supported=%v keyKind=%d keyArith=%v keyPad=%v keyWidth=%d maxRow=%d shapeCount=%d)",
				handled, seen, len(records), dec.supported, dec.key.kind, dec.keyArith, dec.keyPad, dec.keyWidth, fast.maxRowBytes, view.shapeCount)
		}

		if allocs := testing.AllocsPerRun(20, func() {
			var n int
			var ok bool
			var e error
			dst, n, ok, e = fast.drainLeaf(&dec, dst, &view, 0, 0, len(records), func(_, _ []byte) error { return nil })
			if e != nil || !ok || n != len(records) {
				t.Fatalf("warm drainLeaf failed: ok=%v n=%d err=%v", ok, n, e)
			}
		}); allocs != 0 {
			t.Fatalf("warm multi-shape drainLeaf allocs = %v, want 0", allocs)
		}
	})

	for _, high := range []bool{false, true} {
		t.Run(fmt.Sprintf("ext_256_high=%t", high), func(t *testing.T) {
			_, view, records := compactPrimaryTestPage(t, 256, high)
			var refDec CompactPrimaryScanDecoder
			var refBuf []byte
			var dec CompactPrimaryScanDecoder
			var fast CompactPrimaryScanFast
			dst := make([]byte, 0, 4096)

			seen := 0
			var handled bool
			var err error
			dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view, 0, 0, len(records), func(k, v []byte) error {
				shape := view.rowShape(seen)
				ordinal := view.shapeOrdinal(seen, shape)
				var keyEnd int
				var ok bool
				refBuf, keyEnd, ok = refDec.appendKeyAndValue(refBuf[:0], &view, 0, seen, shape, ordinal)
				if !ok {
					return fmt.Errorf("row %d ref appendKeyAndValue failed", seen)
				}
				if !bytes.Equal(k, refBuf[:keyEnd]) {
					return fmt.Errorf("row %d key got %q want %q", seen, k, refBuf[:keyEnd])
				}
				if !bytes.Equal(v, refBuf[keyEnd:]) {
					return fmt.Errorf("row %d val got %q want %q", seen, v, refBuf[keyEnd:])
				}
				seen++
				return nil
			})
			if err != nil {
				t.Fatalf("drainLeaf err = %v", err)
			}
			if !handled || seen != len(records) {
				t.Fatalf("drainLeaf handled=%v seen=%d want true,%d", handled, seen, len(records))
			}
			if !high && fast.extMask == 0 {
				t.Fatalf("expected extMask != 0 for 256-row benchcorpus with alphabet stream")
			}
			if high {
				// high=true has high-cardinality columns; only verify parity if handled.
				return
			}
			if allocs := testing.AllocsPerRun(20, func() {
				var n int
				var ok bool
				var e error
				dst, n, ok, e = fast.drainLeaf(&dec, dst, &view, 0, 0, len(records), func(_, _ []byte) error { return nil })
				if e != nil || !ok || n != len(records) {
					t.Fatalf("warm ext drainLeaf failed: ok=%v n=%d err=%v", ok, n, e)
				}
			}); allocs != 0 {
				t.Fatalf("warm ext drainLeaf allocs = %v, want 0", allocs)
			}
		})
	}
}

func TestCompactPrimaryScanSkeletonPrefixIntPaths(t *testing.T) {
	regions := []string{"AAA", "BBB", "CCC", "DDD"}
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("linear_fixed_skeleton", func(t *testing.T) {
		const count = 128
		records := make([]CommonPrimaryLeafRecord, count)
		for i := range count {
			day := base.AddDate(0, 0, i*2).Format("2006-01-02")
			doc := fmt.Sprintf(`{"code":"%s","day":"%s","seq":"%08d"}`, regions[i%len(regions)], day, i+1)
			records[i] = CommonPrimaryLeafRecord{
				Key:   []byte(fmt.Sprintf("doc:%08d", i)),
				Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
			}
		}
		_, view := buildCompactPrimaryTestStripeView(t, records, 1)
		var dec CompactPrimaryScanDecoder
		var fast CompactPrimaryScanFast
		dst := make([]byte, 0, 2048)

		seen := 0
		var handled bool
		var err error
		dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(k, v []byte) error {
			if !bytes.Equal(k, records[seen].Key) || !bytes.Equal(v, records[seen].Value.Inline) {
				return fmt.Errorf("row %d got (%q,%q) want (%q,%q)", seen, k, v, records[seen].Key, records[seen].Value.Inline)
			}
			seen++
			return nil
		})
		if err != nil || !handled || seen != count {
			t.Fatalf("drainLeaf handled=%v seen=%d err=%v", handled, seen, err)
		}
		if fast.fixedMask == 0 || fast.extMask == 0 {
			t.Fatalf("expected fixedMask!=0 && extMask!=0 for single-shape prefixInt, got fixed=%#x ext=%#x", fast.fixedMask, fast.extMask)
		}
		if allocs := testing.AllocsPerRun(20, func() {
			var n int
			var ok bool
			var e error
			dst, n, ok, e = fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(_, _ []byte) error { return nil })
			if e != nil || !ok || n != count {
				t.Fatalf("warm prefixInt fixed drainLeaf failed: ok=%v n=%d err=%v", ok, n, e)
			}
		}); allocs != 0 {
			t.Fatalf("warm prefixInt fixed drainLeaf allocs = %v, want 0", allocs)
		}
	})

	t.Run("nonlinear_delta_prefixint", func(t *testing.T) {
		const count = 160
		records := make([]CommonPrimaryLeafRecord, count)
		seq := 10
		for i := range count {
			seq += 1 + (i*7)%13
			doc := fmt.Sprintf(`{"code":"%s","seq":"id-%06d"}`, regions[i%len(regions)], seq)
			records[i] = CommonPrimaryLeafRecord{
				Key:   []byte(fmt.Sprintf("doc:%08d", i)),
				Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
			}
		}
		_, view := buildCompactPrimaryTestStripeView(t, records, 1)
		var dec CompactPrimaryScanDecoder
		var fast CompactPrimaryScanFast
		dst := make([]byte, 0, 2048)

		seen := 0
		var handled bool
		var err error
		dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(k, v []byte) error {
			if !bytes.Equal(k, records[seen].Key) || !bytes.Equal(v, records[seen].Value.Inline) {
				return fmt.Errorf("row %d got (%q,%q) want (%q,%q)", seen, k, v, records[seen].Key, records[seen].Value.Inline)
			}
			seen++
			return nil
		})
		if err != nil || !handled || seen != count {
			t.Fatalf("drainLeaf handled=%v seen=%d err=%v", handled, seen, err)
		}
		if fast.extMask == 0 {
			t.Fatalf("expected extMask!=0 for delta prefixInt")
		}
		if allocs := testing.AllocsPerRun(20, func() {
			var n int
			var ok bool
			var e error
			dst, n, ok, e = fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(_, _ []byte) error { return nil })
			if e != nil || !ok || n != count {
				t.Fatalf("warm delta prefixInt drainLeaf failed: ok=%v n=%d err=%v", ok, n, e)
			}
		}); allocs != 0 {
			t.Fatalf("warm delta prefixInt drainLeaf allocs = %v, want 0", allocs)
		}
	})

	t.Run("key_width9_and_delta_pack_ext", func(t *testing.T) {
		const count = 256
		records := make([]CommonPrimaryLeafRecord, count)
		for at := range count {
			records[at] = CommonPrimaryLeafRecord{
				Key:   []byte(fmt.Sprintf("primary-key-%09d", at)),
				Value: CommonPrimaryLeafValue{Inline: []byte(fmt.Sprintf(`{"group":%d,"id":%d,"name":"primary row %d"}`, at%997, at, at))},
			}
		}
		_, view := buildCompactPrimaryTestStripeView(t, records, 1)
		var dec CompactPrimaryScanDecoder
		var fast CompactPrimaryScanFast
		dst := make([]byte, 0, 2048)

		seen := 0
		var handled bool
		var err error
		dst, seen, handled, err = fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(k, v []byte) error {
			if !bytes.Equal(k, records[seen].Key) || !bytes.Equal(v, records[seen].Value.Inline) {
				return fmt.Errorf("row %d got (%q,%q) want (%q,%q)", seen, k, v, records[seen].Key, records[seen].Value.Inline)
			}
			seen++
			return nil
		})
		if err != nil || !handled || seen != count {
			t.Fatalf("drainLeaf keyWidth=9 handled=%v seen=%d err=%v", handled, seen, err)
		}
		if allocs := testing.AllocsPerRun(20, func() {
			var n int
			var ok bool
			var e error
			dst, n, ok, e = fast.drainLeaf(&dec, dst, &view, 0, 0, count, func(_, _ []byte) error { return nil })
			if e != nil || !ok || n != count {
				t.Fatalf("warm keyWidth=9 drainLeaf failed: ok=%v n=%d err=%v", ok, n, e)
			}
		}); allocs != 0 {
			t.Fatalf("warm keyWidth=9 drainLeaf allocs = %v, want 0", allocs)
		}
	})
}

func TestCompactPrimaryScanFastInvalidatesCursorShapeBlock(t *testing.T) {
	// Multi-shape leaf reproducing the sequence where row 0 seeds cursor.shapeBlock = 0
	// via the fallback path, rows 1..6 advance via fast.drainLeafWithBlock, and row 7
	// returns to the cursor's sequentialShapeOrdinal. Keeping c.shapeBlock and
	// c.shapeSeen synchronized across drainLeafWithBlock ensures row 7 emits row 7's
	// exact ordinal instead of a stale shapeSeen count from row 0.
	const count = 128
	records := make([]CommonPrimaryLeafRecord, count)
	for i := range count {
		tags := `["a","b"]`
		switch {
		case i == 2 || i == 7 || i%5 == 2:
			tags = `["a","b","c","d"]`
		case i == 0 || i == 10:
			tags = `["a","b","c"]`
		}
		doc := fmt.Sprintf(`{"country":"%c%c","id":%d,"score":%d,"tags":%s}`,
			'A'+byte(i%10), 'A'+byte((i*3)%10), i, (i*37)%1000, tags)
		records[i] = CommonPrimaryLeafRecord{
			Key:   []byte(fmt.Sprintf("doc:%08d", i)),
			Value: CommonPrimaryLeafValue{Inline: []byte(doc)},
		}
	}
	_, view := buildCompactPrimaryTestStripeView(t, records, 1)
	cursor := PrimaryGraphCursor{
		leaf:       view,
		leafBucket: 0,
		shapeBlock: -1,
	}
	var dec CompactPrimaryScanDecoder
	var fast CompactPrimaryScanFast

	checkRow := func(idx int, k, v []byte) error {
		if !bytes.Equal(k, records[idx].Key) || !bytes.Equal(v, records[idx].Value.Inline) {
			return fmt.Errorf("row %d got (%q,%q) want (%q,%q)", idx, k, v, records[idx].Key, records[idx].Value.Inline)
		}
		return nil
	}
	// Step 1: prime cursor.shapeBlock = 0 at row 0 via fallback (fast == nil).
	seen := 0
	if _, _, err := cursor.VisitCurrentLeafInlineUntilFast(&dec, nil, 1, func(k, v []byte) error {
		err := checkRow(seen, k, v)
		seen++
		return err
	}); err != nil {
		t.Fatalf("step 1 err = %v", err)
	}
	if cursor.shapeBlock != 0 || cursor.row != 1 {
		t.Fatalf("step 1 state: shapeBlock=%d row=%d, want 0, 1", cursor.shapeBlock, cursor.row)
	}
	// Step 2: advance rows 1..6 (crossing row 2 of the 4-tag shape) via fast.drainLeaf.
	if _, _, err := cursor.VisitCurrentLeafInlineUntilFast(&dec, &fast, 7, func(k, v []byte) error {
		err := checkRow(seen, k, v)
		seen++
		return err
	}); err != nil {
		t.Fatalf("step 2 err = %v", err)
	}
	if cursor.shapeBlock != 0 || cursor.row != 7 {
		t.Fatalf("step 2 state: shapeBlock=%d row=%d (supported=%v keyArith=%v maxRow=%d extMask=%#x fixedMask=%#x keyNext=%d lastRow=%d shapeCount=%d shapeMax=%v), want 0, 7",
			cursor.shapeBlock, cursor.row, dec.supported, fast.keyArith, fast.maxRowBytes, fast.extMask, fast.fixedMask, dec.keyState.inner.Next(), dec.lastRow, view.shapeCount, dec.shapeMaxRow[:view.shapeCount])
	}
	// Step 3: read row 7 (4-tag shape) via fallback; must emit row 7, NOT row 2.
	if _, _, err := cursor.VisitCurrentLeafInlineUntilFast(&dec, nil, 8, func(k, v []byte) error {
		err := checkRow(seen, k, v)
		seen++
		return err
	}); err != nil {
		t.Fatalf("step 3 err = %v", err)
	}
	if seen != 8 {
		t.Fatalf("seen = %d, want 8", seen)
	}
}

func TestCompactPrimaryScanFastNonContiguousAlphabetRejected(t *testing.T) {
	if got := contiguousAlphabetBase([]byte{'a', 'x', 'c'}); got != 0 {
		t.Fatalf("non-contiguous alphabet got alphaBase=%d, want 0", got)
	}
	if got := contiguousAlphabetBase([]byte{'a', 'b', 'c'}); got != uint16('a')+1 {
		t.Fatalf("contiguous alphabet got alphaBase=%d, want %d", got, uint16('a')+1)
	}
	if got := contiguousAlphabetBase([]byte{'z'}); got != uint16('z')+1 {
		t.Fatalf("singleton alphabet got alphaBase=%d, want %d", got, uint16('z')+1)
	}
	if got := contiguousAlphabetBase(nil); got != 0 {
		t.Fatalf("empty alphabet got alphaBase=%d, want 0", got)
	}
}

// BenchmarkCompactPrimaryScanDrain covers both compiled shapes and the
// extended stream decoder with the same corpus as the row parity tests.
func BenchmarkCompactPrimaryScanDrain(b *testing.B) {
	for _, tc := range []struct {
		name string
		rows int
		high bool
	}{
		{"low4096", 4096, false},
		{"low256", 256, false},
		{"high256", 256, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			_, view, _ := compactPrimaryTestPage(b, tc.rows, tc.high)
			var dec CompactPrimaryScanDecoder
			var fast CompactPrimaryScanFast
			buf := make([]byte, 0, 4096)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var next int
				var ok bool
				var err error
				buf, next, ok, err = fast.drainLeaf(&dec, buf, &view, 0, 0, tc.rows, func(k, v []byte) error {
					return nil
				})
				if !ok || err != nil || next != tc.rows {
					b.Fatalf("drain stopped at %d, handled=%v err=%v", next, ok, err)
				}
			}
		})
	}
}

func TestCompactPrimaryScanDrainResume(t *testing.T) {
	_, view, _ := compactPrimaryTestPage(t, 4096, false)
	var dec CompactPrimaryScanDecoder
	var fast CompactPrimaryScanFast
	dec.prepare(&view, 0)
	fast.prepare(&dec, &view, 0)
	if !fast.canDrainShape10(&view, dec.keyWidth) || dec.keyStep != 1 {
		t.Fatal("expected a compiled multi-shape leaf with sequential keys")
	}
	// Offset the key range to put decimal carries inside four-row groups.
	dec.keyBase = 3
	stop := errors.New("stop")
	buf := make([]byte, 0, 4096)
	var wantValue []byte
	row := 0
	for _, cut := range []int{5, 6, 7, 8, 63, 64, 65, 98, 101, 1002, 4095, 4096} {
		var next int
		var handled bool
		var err error
		buf, next, handled, err = fast.drainLeaf(&dec, buf, &view, 0, row, view.rows, func(k, v []byte) error {
			want := fmt.Sprintf("%s%08d%s", dec.keyPrefix, row+3, dec.keySuffix)
			var ok bool
			wantValue, ok = view.AppendValue(wantValue[:0], row)
			if !ok || string(k) != want || !bytes.Equal(v, wantValue) || cap(k) != len(k) || cap(v) != len(v) {
				t.Fatalf("row %d got key %q, want %q, value match=%v, caps=%d/%d", row, k, want, bytes.Equal(v, wantValue), cap(k), cap(v))
			}
			row++
			if row == cut && row < view.rows {
				return stop
			}
			return nil
		})
		if !handled || next != cut || dec.keyState.inner.Next() != cut || int(dec.lastRow) != cut-1 || dec.keyState.inner.Value() != int64(cut+2) ||
			(cut < view.rows && err != stop) || (cut == view.rows && err != nil) {
			t.Fatalf("cut %d next=%d handled=%v last=%d key state=%+v err=%v", cut, next, handled, dec.lastRow, dec.keyState, err)
		}
	}
}
