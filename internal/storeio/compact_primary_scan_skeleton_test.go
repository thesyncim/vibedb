package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"
	"unsafe"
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
	if got := unsafe.Sizeof(CompactPrimaryScanDecoder{}); got != 55_848 {
		t.Fatalf("sizeof(CompactPrimaryScanDecoder) = %d, want 55848", got)
	}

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
}
