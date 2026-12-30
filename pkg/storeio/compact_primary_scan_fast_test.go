package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestCompactPrimaryScanFastHelpersParity(t *testing.T) {
	t.Run("copy_lengths_0_to_160", func(t *testing.T) {
		src := make([]byte, 260)
		for i := range src {
			src[i] = byte(i*37 + 11)
		}
		dst := make([]byte, 260)
		for n := range 261 {
			clear(dst)
			if got := scanCopyFast(dst, src[:n]); got != n {
				t.Fatalf("scanCopyFast(%d) = %d", n, got)
			}
			if !bytes.Equal(dst[:n], src[:n]) {
				t.Fatalf("scanCopyFast(%d) mismatch", n)
			}
			if n < len(dst) && dst[n] != 0 {
				t.Fatalf("scanCopyFast(%d) overwrote byte %d", n, n)
			}
			clear(dst)
			if got := scanBlitSmall(dst, src[:n]); got != n {
				t.Fatalf("scanBlitSmall(%d) = %d", n, got)
			}
			if !bytes.Equal(dst[:n], src[:n]) {
				t.Fatalf("scanBlitSmall(%d) mismatch", n)
			}
			clear(dst)
			if got := scanBlitLarge(dst, src[:n]); got != n {
				t.Fatalf("scanBlitLarge(%d) = %d", n, got)
			}
			if !bytes.Equal(dst[:n], src[:n]) {
				t.Fatalf("scanBlitLarge(%d) mismatch", n)
			}
		}
	})

	t.Run("fixed_uint8_and_canonical_uint6", func(t *testing.T) {
		var fast [32]byte
		var want []byte
		for _, v := range []uint32{0, 1, 9, 10, 42, 99, 100, 999, 1000, 9999, 10000, 99999, 100000, 999999, 12345678, 99999999} {
			want = appendFixedUint8(want[:0], v)
			scanWriteFixedUint8(fast[:], v)
			if !bytes.Equal(fast[:8], want) {
				t.Fatalf("fixedUint8(%d): got %q want %q", v, fast[:8], want)
			}
		}
		for _, v := range []uint64{0, 1, 9, 10, 99, 100, 512, 999, 1000, 4321, 9999, 10000, 54321, 99999, 100000, 999999} {
			want = appendCanonicalUint6(want[:0], v)
			n := scanWriteCanonicalUint6(fast[:], v)
			if !bytes.Equal(fast[:n], want) {
				t.Fatalf("canonicalUint6(%d): got %q want %q", v, fast[:n], want)
			}
		}
		for _, v := range []int64{-12345678, -999999, -42, -1, 0, 1, 42, 999999, 12345678} {
			want = AppendCanonicalInt(want[:0], v)
			n := scanWriteCanonicalInt(fast[:], v)
			if !bytes.Equal(fast[:n], want) {
				t.Fatalf("canonicalInt(%d): got %q want %q", v, fast[:n], want)
			}
		}
	})

	t.Run("compact_date12", func(t *testing.T) {
		var fast [16]byte
		var want []byte
		for _, day := range []int32{0, 1, 59, 60, 365, 366, 719528, 737060, 739000, int32(compactDaysBeforeYear(10_000)) - 1} {
			want = appendCompactDate(want[:0], day)
			scanWriteCompactDate12(fast[:], day)
			if !bytes.Equal(fast[:12], want) {
				t.Fatalf("date(%d): got %q want %q", day, fast[:12], want)
			}
		}
	})

	t.Run("read_bits_tail_parity", func(t *testing.T) {
		data := []byte{0b10110100, 0b11001010, 0b01110001, 0b11110000, 0b00001111, 0b10101010}
		for _, width := range []int{0, 1, 3, 5, 7, 10, 13, 16} {
			for bit := 0; bit+width <= len(data)*8; bit += 3 {
				got, ok := scanReadBitsAt(data, bit, width)
				if !ok {
					t.Fatalf("scanReadBitsAt(bit=%d, width=%d) failed", bit, width)
				}
				want := compactReadBits(data, bit, width)
				if got != want {
					t.Fatalf("scanReadBitsAt(bit=%d, width=%d) = %x, want %x", bit, width, got, want)
				}
			}
		}
	})
}

func TestCompactPrimaryScanFastHelpersZeroAllocs(t *testing.T) {
	src := bytes.Repeat([]byte("abcdefgh"), 16)
	dst := make([]byte, 160)
	if allocs := testing.AllocsPerRun(50, func() {
		scanCopyFast(dst, src[:23])
		scanWriteFixedUint8(dst, 123456)
		scanWriteCanonicalUint6(dst, 98765)
		scanWriteCompactDate12(dst, 737500)
	}); allocs != 0 {
		t.Fatalf("scan fast helpers allocs = %v, want 0", allocs)
	}
}

func TestCompactPrimaryScanFastSingleEntryDictNoPanic(t *testing.T) {
	// A 1-entry dictionary stream has width == 0 and len(data) == 0, while
	// safeBitOrdinalLimit(0, 0) returns math.MaxInt32. When exact (pad&4) is
	// also set, compiling it to cmpOpDict*Exact would read op.data[0:8] and
	// panic; the compiler must select the non-exact width-0-guarded op instead.
	var d CompactPrimaryScanDecoder
	frag := []byte(`{"only":"value"`)
	copy(d.fragments[:], frag)
	d.shapeRows[0] = 4
	d.leafRows = 4

	var f CompactPrimaryScanFast
	f.dictOL[0] = uint32(len(frag)) << 16
	eOps := []scanExtHole{{
		kind:   scanExtDictFrag,
		pad:    4,
		width:  0,
		dFirst: 0,
		dCount: 1,
		mask:   0,
		data:   nil,
	}}

	f.compileExtShape(&d, 0, eOps, []byte("}"), 0, 0)
	plan := &f.extCompiled[0]
	if plan.opCount != 1 {
		t.Fatalf("compiled opCount = %d, want 1", plan.opCount)
	}
	switch plan.ops[0].kind {
	case cmpOpDict16Exact, cmpOpDict32Exact, cmpOpDict64Exact, cmpOpDict128Exact,
		cmpOpFusedDict16Exact, cmpOpFusedDict32Exact, cmpOpFusedDict64Exact, cmpOpFusedDict128Exact:
		t.Fatalf("width-0 dictionary compiled to exact op %d", plan.ops[0].kind)
	}
	var out [128]byte
	pos, ok := f.emitCompiledRowFast(out[:], 0, plan, 0, 0, f.dictOL[:], d.fragments[:], f.skelBuf[:])
	if !ok {
		t.Fatal("emitCompiledRowFast returned false")
	}
	if got, want := string(out[:pos]), string(frag)+"}"; got != want {
		t.Fatalf("emitted %q, want %q", got, want)
	}
}

func TestCompactPrimaryScanFastClearBorrowedAcrossShapes(t *testing.T) {
	// Two streams per shape use the entire dense stream table. A sparse
	// shape*16 slot index would overflow an eight-bit high-water mark.
	var d CompactPrimaryScanDecoder
	var f CompactPrimaryScanFast
	v := CompactPrimaryStripeView{shapeCount: compactPrimaryScanShapes}
	d.supported = true
	d.dictionary[1], d.dictionary[2] = 1, 2
	copy(d.fragments[:], "ab")
	for i := range d.shapes {
		d.shapes[i] = compactPrimaryScanShape{first: uint16(2 * i), holes: 2}
	}
	var data [compactPrimaryScanStreams]byte
	for j := range d.streamView {
		data[j] = byte(j)
		d.streamView[j] = compactStreamView{kind: compactStreamDictionary, width: 1, data: data[j : j+1 : j+1]}
		d.streamPlan[j].dictionaryCount = 2
	}
	f.prepare(&d, &v, 0)
	if f.opsUsed != compactPrimaryScanStreams || f.extOpsUsed != compactPrimaryScanStreams {
		t.Fatalf("fixed and extended high-water marks = %d, %d", f.opsUsed, f.extOpsUsed)
	}
	for i := range d.streamView {
		if !bytes.Equal(f.fixedOps[i].data, data[i:i+1]) || !bytes.Equal(f.extOps[i].data, data[i:i+1]) {
			t.Fatalf("stream %d resolved to the wrong descriptor", i)
		}
	}
	f.ClearBorrowed()
	for i := range f.fixedOps {
		if f.fixedOps[i].data != nil || f.extOps[i].data != nil {
			t.Fatalf("stream %d retained borrowed data", i)
		}
	}
}

func TestCompactPrimaryScanFastSkipBaseRowAndCachedOrdinals(t *testing.T) {
	// Include enough rows to cross a compactStreamRestart (64-row) boundary,
	// with multiple shapes interleaved so ordinal caching must stay exact.
	const n = 96
	records := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		tags := `["a"]`
		switch i % 3 {
		case 1:
			tags = `["a","b"]`
		case 2:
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

	skip := map[int]bool{0: true, 3: true, 12: true, 63: true, 64: true, 65: true, 80: true}
	var got [n]bool
	visit := func(k, v []byte) error {
		for i := range n {
			if bytes.Equal(k, records[i].Key) {
				if !bytes.Equal(v, records[i].Value.Inline) {
					return fmt.Errorf("row %d value mismatch: got %q want %q", i, v, records[i].Value.Inline)
				}
				if got[i] {
					return fmt.Errorf("row %d visited twice", i)
				}
				got[i] = true
				return nil
			}
		}
		return fmt.Errorf("unexpected key %q", k)
	}

	// Verify stale key fails closed without advancing cursor or decoder.
	if err := cursor.ConsumeCurrentLeafBaseFast(&dec, &fast, []byte("doc:99999999")); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
		t.Fatalf("stale key err = %v, want ErrCommonPrimaryLeafCorrupt", err)
	}
	if cursor.row != 0 {
		t.Fatalf("cursor advanced after stale key: row=%d", cursor.row)
	}

	for i := range n {
		if !skip[i] {
			continue
		}
		if _, _, err := cursor.VisitCurrentLeafInlineUntilFast(&dec, &fast, i, visit); err != nil {
			t.Fatalf("drain until %d: %v", i, err)
		}
		if err := cursor.ConsumeCurrentLeafBaseFast(&dec, &fast, records[i].Key); err != nil {
			t.Fatalf("skip row %d: %v", i, err)
		}
		if i == 12 || i == 64 {
			wantBlock := i / compactStreamRestart
			if cursor.shapeBlock != wantBlock || cursor.row != i+1 {
				t.Fatalf("after skip %d: shapeBlock=%d row=%d (supported=%v keyArith=%v extSeq=%d maxRow=%d extMask=%#x keyNext=%d lastRow=%d shapes=%d), want %d, %d",
					i, cursor.shapeBlock, cursor.row, dec.supported, fast.keyArith, fast.extSeqUsed, fast.maxRowBytes, fast.extMask, dec.keyState.inner.Next(), dec.lastRow, view.shapeCount, wantBlock, i+1)
			}
		}
	}
	if _, _, err := cursor.VisitCurrentLeafInlineUntilFast(&dec, &fast, n, visit); err != nil {
		t.Fatalf("drain tail: %v", err)
	}
	for i := range n {
		if got[i] == skip[i] {
			t.Fatalf("row %d visited=%v skipped=%v", i, got[i], skip[i])
		}
	}
}
