package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func makeTestColumnarBatch(rows int) ([][]byte, *columnbatch.Batch) {
	keys := make([][]byte, rows)
	b := columnbatch.GetBatch()
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "score", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "flag", Type: columnbatch.TypeBool},
		columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeDecimal, Scale: 2},
		columnbatch.ColSpec{Name: "label", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "payload", Type: columnbatch.TypeDynamic},
	)
	for i := range rows {
		keys[i] = []byte(fmt.Sprintf("user:%08d", i))
		b.Cols[0].AppendInt64(int64(i + 1))
		if i%11 == 0 {
			b.Cols[1].AppendNull()
		} else {
			b.Cols[1].AppendFloat64(float64(i) * 0.25)
		}
		b.Cols[2].AppendBool(i%3 == 0)
		b.Cols[3].AppendDecimal(int64(i * 199))
		b.Cols[4].AppendString(fmt.Sprintf("region-%02d", i%16))
		if i%2 == 0 {
			b.Cols[5].AppendDynamicJSON([]byte(fmt.Sprintf(`{"v":%d}`, i)))
		} else {
			b.Cols[5].AppendDynamicInt64(int64(i))
		}
	}
	b.Rows = rows
	return keys, b
}

func TestColumnarPrimaryLeafRoundTripAndZeroAlloc(t *testing.T) {
	storeID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	bucket := BucketID(7)
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		t.Fatal("logicalID")
	}

	for _, rows := range []int{0, 1, 15, 16, 17, 64, 512} {
		keys, batch := makeTestColumnarBatch(rows)
		var builder ColumnarPrimaryLeafBuilder
		dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
		header := CommonPrimaryLeafHeader{
			StoreID:    storeID,
			Generation: 3,
			Bucket:     bucket,
		}
		page, err := EncodeBestColumnarPrimaryLeaf(dst, header, keys, batch, &builder)
		if err != nil {
			columnbatch.PutBatch(batch)
			t.Fatalf("rows=%d EncodeBestColumnarPrimaryLeaf: %v", rows, err)
		}
		if PrimaryLeafClass(page) != CommonPrimaryLeafColumnar {
			columnbatch.PutBatch(batch)
			t.Fatalf("rows=%d PrimaryLeafClass=%d want %d", rows, PrimaryLeafClass(page), CommonPrimaryLeafColumnar)
		}

		ref := PageRef{
			Offset:     4096,
			LogicalID:  logicalID,
			Generation: 3,
			Length:     uint32(len(page)),
			Kind:       PagePrimaryLeaf,
		}
		bounds := CommonPrimaryLeafBounds{
			FileEnd:           1 << 20,
			NextLogicalID:     CommonPrimaryLeafFirstDynamicLogicalID + 100,
			AllocationQuantum: 4096,
		}
		view, err := OpenColumnarPrimaryLeaf(page, storeID, bucket, ref, 3, bounds)
		if err != nil {
			columnbatch.PutBatch(batch)
			t.Fatalf("rows=%d OpenColumnarPrimaryLeaf: %v", rows, err)
		}
		if view.Len() != rows || view.NumCols() != 6 {
			columnbatch.PutBatch(batch)
			t.Fatalf("rows=%d view.Len=%d cols=%d", rows, view.Len(), view.NumCols())
		}

		// Verify FindKey & AppendKey for every row and misses.
		var kbuf []byte
		for i := range rows {
			gotRow, found := view.FindKey(keys[i])
			if !found || gotRow != i {
				t.Fatalf("rows=%d FindKey(%q) = (%d,%v), want (%d,true)", rows, keys[i], gotRow, found, i)
			}
			kbuf, ok = view.AppendKey(kbuf[:0], i)
			if !ok || !bytes.Equal(kbuf, keys[i]) {
				t.Fatalf("rows=%d AppendKey(%d) = (%q,%v), want %q", rows, i, kbuf, ok, keys[i])
			}
		}
		if _, found := view.FindKey([]byte("user:00000000!")); found {
			t.Fatalf("rows=%d unexpected hit on missing key", rows)
		}
		if _, found := view.FindKey([]byte("0000")); found {
			t.Fatalf("rows=%d unexpected hit before first key", rows)
		}
		if _, found := view.FindKey([]byte("zzzz")); found {
			t.Fatalf("rows=%d unexpected hit after last key", rows)
		}

		// Verify full decode and projected decode.
		out := columnbatch.GetBatch()
		if err := view.DecodeInto(out); err != nil {
			t.Fatalf("rows=%d DecodeInto: %v", rows, err)
		}
		if out.Rows != rows || len(out.Cols) != 6 {
			t.Fatalf("rows=%d decoded shape mismatch", rows)
		}
		for i := range rows {
			if out.Cols[0].Int64(i) != int64(i+1) {
				t.Fatalf("rows=%d row %d id mismatch", rows, i)
			}
			if out.Cols[3].Int64(i) != int64(i*199) {
				t.Fatalf("rows=%d row %d amount mismatch", rows, i)
			}
		}

		// Warm 0-alloc FindKey, DecodeProjectedInto, BuildColumnarPrimaryLeafPayload,
		// and EncodeBestColumnarPrimaryLeaf on rows==512.
		if rows == 512 {
			targetKey := keys[333]
			findAllocs := testing.AllocsPerRun(100, func() {
				r, f := view.FindKey(targetKey)
				if !f || r != 333 {
					t.Fatal("FindKey failed")
				}
			})
			if findAllocs != 0 {
				t.Fatalf("expected 0 allocs/op for FindKey, got %.2f", findAllocs)
			}

			buildAllocs := testing.AllocsPerRun(50, func() {
				if _, err := BuildColumnarPrimaryLeafPayload(keys, batch, &builder); err != nil {
					t.Fatalf("BuildColumnarPrimaryLeafPayload: %v", err)
				}
			})
			if buildAllocs != 0 {
				t.Fatalf("expected 0 allocs/op for warm BuildColumnarPrimaryLeafPayload, got %.2f", buildAllocs)
			}

			encodeAllocs := testing.AllocsPerRun(50, func() {
				if _, err := EncodeBestColumnarPrimaryLeaf(dst, header, keys, batch, &builder); err != nil {
					t.Fatalf("EncodeBestColumnarPrimaryLeaf: %v", err)
				}
			})
			if encodeAllocs != 0 {
				t.Fatalf("expected 0 allocs/op for warm EncodeBestColumnarPrimaryLeaf, got %.2f", encodeAllocs)
			}

			proj := columnbatch.GetBatch()
			cols := []int{0, 3}
			if err := view.DecodeProjectedInto(proj, cols); err != nil {
				t.Fatalf("warm-up DecodeProjectedInto: %v", err)
			}
			projAllocs := testing.AllocsPerRun(100, func() {
				if err := view.DecodeProjectedInto(proj, cols); err != nil {
					t.Fatalf("DecodeProjectedInto: %v", err)
				}
			})
			if projAllocs != 0 {
				t.Fatalf("expected 0 allocs/op for warm DecodeProjectedInto, got %.2f", projAllocs)
			}
			columnbatch.PutBatch(proj)
		}

		columnbatch.PutBatch(out)
		columnbatch.PutBatch(batch)
	}
}

func TestColumnarPrimaryLeafFailClosedCorruption(t *testing.T) {
	storeID := [16]byte{9, 8, 7, 6, 5, 4, 3, 2, 1}
	bucket := BucketID(3)
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	keys, batch := makeTestColumnarBatch(64)
	defer columnbatch.PutBatch(batch)

	var builder ColumnarPrimaryLeafBuilder
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	page, err := EncodeBestColumnarPrimaryLeaf(dst, CommonPrimaryLeafHeader{
		StoreID: storeID, Generation: 2, Bucket: bucket,
	}, keys, batch, &builder)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	ref := PageRef{
		Offset: 4096, LogicalID: logicalID, Generation: 2,
		Length: uint32(len(page)), Kind: PagePrimaryLeaf,
	}
	bounds := CommonPrimaryLeafBounds{
		FileEnd: 1 << 20, NextLogicalID: CommonPrimaryLeafFirstDynamicLogicalID + 10, AllocationQuantum: 4096,
	}
	if _, err := OpenColumnarPrimaryLeaf(page, storeID, bucket, ref, 2, bounds); err != nil {
		t.Fatalf("valid page failed to open: %v", err)
	}

	// 1. Bit-flip across page (header, payload, trailer) fails CRC/validation.
	for _, off := range []int{0, 12, PageHeaderSize, PageHeaderSize + 4, PageHeaderSize + 24, len(page) - 4, len(page) - 1} {
		corrupt := append([]byte(nil), page...)
		corrupt[off] ^= 0x01
		if _, err := OpenColumnarPrimaryLeaf(corrupt, storeID, bucket, ref, 2, bounds); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("bit-flip at %d: expected ErrCommonPrimaryLeafCorrupt, got %v", off, err)
		}
	}

	// 2. Resealed bad magic, flags, lengths and counts fail closed.
	mutateAndReseal := func(mutate func(payload []byte)) []byte {
		corrupt := append([]byte(nil), page...)
		hdr, payload, err := OpenPage(corrupt)
		if err != nil {
			t.Fatalf("OpenPage: %v", err)
		}
		pCopy := append([]byte(nil), payload...)
		mutate(pCopy)
		pOut, err := InitPage(corrupt, hdr)
		if err != nil {
			t.Fatalf("InitPage: %v", err)
		}
		copy(pOut, pCopy)
		if _, err := SealPage(corrupt); err != nil {
			t.Fatalf("SealPage: %v", err)
		}
		return corrupt
	}

	cases := []struct {
		name   string
		mutate func([]byte)
	}{
		{"stripe_as_leaf", func(p []byte) { copy(p, columnbatch.StripeMagic) }},
		{"leaf_as_stripe", func(p []byte) {
			at := columnbatch.LeafHeaderBytes + int(binary.LittleEndian.Uint32(p[12:16]))
			copy(p[at:], columnbatch.LeafMagic)
		}},
		{"bad_low_flags", func(p []byte) { p[4] = 0x80 }},
		{"bad_high_flags", func(p []byte) { p[5] = 1 }},
		{"unexpected_skip_bytes", func(p []byte) { binary.LittleEndian.PutUint32(p[20:24], 1) }},
		{"bad_col_count", func(p []byte) { binary.LittleEndian.PutUint16(p[6:8], 99) }},
		{"bad_row_count", func(p []byte) { binary.LittleEndian.PutUint32(p[8:12], 63) }},
		{"bad_section_len", func(p []byte) { binary.LittleEndian.PutUint32(p[12:16], 999999) }},
		{"corrupt_stripe_byte", func(p []byte) { p[len(p)-1] ^= 0x55 }},
	}
	for _, tc := range cases {
		corrupt := mutateAndReseal(tc.mutate)
		if _, err := OpenColumnarPrimaryLeaf(corrupt, storeID, bucket, ref, 2, bounds); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("case %s: expected ErrCommonPrimaryLeafCorrupt, got %v", tc.name, err)
		}
	}
}

func FuzzColumnarLeafCodec(f *testing.F) {
	storeID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	bucket := BucketID(1)
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	keys, batch := makeTestColumnarBatch(32)
	var builder ColumnarPrimaryLeafBuilder
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	seedPage, err := EncodeBestColumnarPrimaryLeaf(dst, CommonPrimaryLeafHeader{
		StoreID: storeID, Generation: 1, Bucket: bucket,
	}, keys, batch, &builder)
	columnbatch.PutBatch(batch)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seedPage, []byte("user:00000010"), uint8(0), uint8(3))
	f.Add([]byte("VCLF"), []byte("k"), uint8(1), uint8(2))

	f.Fuzz(func(t *testing.T, raw []byte, lookupKey []byte, colA, colB uint8) {
		bounds := CommonPrimaryLeafBounds{
			FileEnd:           1 << 24,
			NextLogicalID:     CommonPrimaryLeafFirstDynamicLogicalID + 100,
			AllocationQuantum: 4096,
		}
		ref := PageRef{
			Offset:     4096,
			LogicalID:  logicalID,
			Generation: 1,
			Length:     uint32(len(raw)),
			Kind:       PagePrimaryLeaf,
		}
		view, err := OpenColumnarPrimaryLeaf(raw, storeID, bucket, ref, 1, bounds)
		if err != nil {
			return
		}
		// Valid page: exercise FindKey, AppendKey, DecodeInto, DecodeProjectedInto.
		_, _ = view.FindKey(lookupKey)
		var kbuf []byte
		if view.Len() > 0 {
			if k, ok := view.AppendKey(kbuf[:0], 0); ok {
				r, found := view.FindKey(k)
				if !found || r != 0 {
					t.Fatalf("FindKey(firstKey) failed: (%d,%v)", r, found)
				}
			}
			if k, ok := view.AppendKey(kbuf[:0], view.Len()-1); ok {
				r, found := view.FindKey(k)
				if !found || r != view.Len()-1 {
					t.Fatalf("FindKey(lastKey) failed: (%d,%v)", r, found)
				}
			}
		}
		out := columnbatch.GetBatch()
		defer columnbatch.PutBatch(out)
		if err := view.DecodeInto(out); err != nil {
			t.Fatalf("DecodeInto on validated leaf failed: %v", err)
		}
		if view.NumCols() > 0 {
			cols := []int{int(colA) % view.NumCols(), int(colB) % view.NumCols()}
			if err := view.DecodeProjectedInto(out, cols); err != nil {
				t.Fatalf("DecodeProjectedInto on validated leaf failed: %v", err)
			}
		}
	})
}

func BenchmarkBuildColumnarPrimaryLeafPayload_512(b *testing.B) {
	keys, batch := makeTestColumnarBatch(512)
	defer columnbatch.PutBatch(batch)
	var builder ColumnarPrimaryLeafBuilder
	payload, err := BuildColumnarPrimaryLeafPayload(keys, batch, &builder)
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := BuildColumnarPrimaryLeafPayload(keys, batch, &builder); err != nil {
			b.Fatal(err)
		}
	}
}

func TestColumnarAppendCanonical(t *testing.T) {
	h := CommonPrimaryLeafHeader{StoreID: [16]byte{1}, Generation: 3, Bucket: 7}
	var b ColumnarPrimaryLeafBuilder
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	bounds := CommonPrimaryLeafBounds{
		FileEnd:           16 << 20,
		NextLogicalID:     PrimaryFirstDynamicLogicalID + 1024,
		AllocationQuantum: physicalPageQuantum,
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(7)
	for _, n := range []int{1, 2, 14, 15, 16, 17, 31, 32, 33, 255, 256, 511} {
		keys, batch := makeTestColumnarBatch(n + 1)
		for _, prefix := range []string{"", "a-long-shared-prefix-for-extended-tags-"} {
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("%s%08d", prefix, i))
			}
			_, base := makeTestColumnarBatch(n)
			basePage, err := EncodeBestColumnarPrimaryLeaf(make([]byte, len(dst)), h, keys[:n], base, &b)
			columnbatch.PutBatch(base)
			if err != nil {
				t.Fatal(err)
			}
			ref := PageRef{Offset: 1 << 20, LogicalID: logicalID, Generation: 3, Length: uint32(len(basePage)), Kind: PagePrimaryLeaf}
			v, err := OpenColumnarPrimaryLeaf(basePage, h.StoreID, 7, ref, 3, bounds)
			if err != nil {
				t.Fatal(err)
			}
			for _, suffix := range []string{"", "-extra-long-suffix-for-extended-tags"} {
				keys[n] = []byte(fmt.Sprintf("%s%08d%s", prefix, n, suffix))
				want, err := EncodeBestColumnarPrimaryLeaf(make([]byte, len(dst)), h, keys, batch, &b)
				if err != nil {
					t.Fatal(err)
				}
				encode := func() {
					page, err := v.EncodeAppended(dst, h, keys[n], batch, &b)
					if err != nil || !bytes.Equal(page, want) {
						t.Fatalf("prefix %q rows %d error %v", prefix, n, err)
					}
				}
				encode()
				if a := testing.AllocsPerRun(10, encode); a != 0 {
					t.Fatalf("append allocated %g", a)
				}
			}
			for _, bad := range [][]byte{nil, keys[0], keys[n-1]} {
				if _, err := v.EncodeAppended(dst, h, bad, batch, &b); !errors.Is(err, ErrInvalidWrite) {
					t.Fatal(n, err)
				}
			}
		}
		columnbatch.PutBatch(batch)
	}
}

func BenchmarkColumnarLeafAppend(b *testing.B) {
	h := CommonPrimaryLeafHeader{StoreID: [16]byte{1}, Generation: 3, Bucket: 7}
	keys, batch := makeTestColumnarBatch(1025)
	defer columnbatch.PutBatch(batch)
	_, base := makeTestColumnarBatch(1024)
	defer columnbatch.PutBatch(base)
	var initBuilder ColumnarPrimaryLeafBuilder
	basePage, err := EncodeBestColumnarPrimaryLeaf(make([]byte, CommonPrimaryLeafMaxExtentBytes), h, keys[:1024], base, &initBuilder)
	if err != nil {
		b.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(7)
	bounds := CommonPrimaryLeafBounds{FileEnd: 16 << 20, NextLogicalID: PrimaryFirstDynamicLogicalID + 1024, AllocationQuantum: physicalPageQuantum}
	ref := PageRef{Offset: 1 << 20, LogicalID: logicalID, Generation: 3, Length: uint32(len(basePage)), Kind: PagePrimaryLeaf}
	v, err := OpenColumnarPrimaryLeaf(basePage, h.StoreID, 7, ref, 3, bounds)
	if err != nil {
		b.Fatal(err)
	}
	for _, name := range []string{"decode_rebuild", "append"} {
		b.Run(name, func(b *testing.B) {
			var builder ColumnarPrimaryLeafBuilder
			dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
			heads := make([][]byte, 0, len(keys))
			var arena []byte
			encode := func() {
				var err error
				if name == "append" {
					_, err = v.EncodeAppended(dst, h, keys[1024], batch, &builder)
				} else {
					var ok bool
					heads, arena, ok = v.DecodeKeysInto(heads, arena)
					if !ok {
						b.Fatal("decode keys")
					}
					_, err = EncodeBestColumnarPrimaryLeaf(dst, h, append(heads, keys[1024]), batch, &builder)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			encode()
			b.ReportAllocs()
			for b.Loop() {
				encode()
			}
		})
	}
}
