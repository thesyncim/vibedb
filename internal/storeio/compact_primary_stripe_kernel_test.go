package storeio

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"
)

func buildUniformKernelTestStripe(t testing.TB, rows int) CompactPrimaryStripeView {
	t.Helper()
	keys := make([]string, rows)
	docs := make([]string, rows)
	for i := range rows {
		keys[i] = fmt.Sprintf("k-%06d", i)
		docs[i] = fmt.Sprintf(
			`{"id":%d,"qty":%d,"day":"%04d-%02d-%02d","cat":"c%d","const_val":42}`,
			1000+i,
			10+(i*7)%31,
			2024,
			1+(i%12),
			1+(i%28),
			i%5,
		)
	}
	return buildTestCompactStripe(t, keys, docs)
}

func mustSetResolverPath(t testing.TB, path string) UnifiedHoleResolver {
	t.Helper()
	var r UnifiedHoleResolver
	if err := r.SetPath([]byte(path)); err != nil {
		t.Fatalf("SetPath(%q): %v", path, err)
	}
	return r
}

func TestCompactStripeColumnKernelParityAndZeroAllocs(t *testing.T) {
	const rows = 256
	view := buildUniformKernelTestStripe(t, rows)
	var refs CompactColumnRefs

	rQty := mustSetResolverPath(t, "/qty")
	rID := mustSetResolverPath(t, "/id")
	rDay := mustSetResolverPath(t, "/day")
	rCat := mustSetResolverPath(t, "/cat")
	rConst := mustSetResolverPath(t, "/const_val")
	rAbsent := mustSetResolverPath(t, "/missing")

	// Absent hole
	kAbs, ok := view.OpenCompactColumnKernel(&rAbsent, &refs)
	if !ok || kAbs.Kind() != CompactStripeBatchAbsent || kAbs.Rows() != rows {
		t.Fatalf("absent kernel: ok=%v kind=%v rows=%d", ok, kAbs.Kind(), kAbs.Rows())
	}

	// Int64 FOR column (qty)
	kQty, ok := view.OpenCompactColumnKernel(&rQty, &refs)
	if !ok || (kQty.Kind() != CompactStripeBatchFOR && kQty.Kind() != CompactStripeBatchRankAffine) {
		t.Fatalf("qty kernel: ok=%v kind=%v", ok, kQty.Kind())
	}
	colQty, ok := view.OpenScalarColumn(&rQty, &refs)
	if !ok {
		t.Fatal("OpenScalarColumn(/qty)")
	}
	qtyBuf := make([]int64, rows)
	n, ok := kQty.DecodeInt64Range(qtyBuf, 0, rows)
	if !ok || n != rows {
		t.Fatalf("DecodeInt64Range(/qty): n=%d ok=%v", n, ok)
	}
	var raw []byte
	for i := range rows {
		raw, ok = colQty.AppendValue(raw[:0], i)
		if !ok {
			t.Fatalf("colQty row %d", i)
		}
		want, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil || qtyBuf[i] != want {
			t.Fatalf("qty row %d got=%d want=%d err=%v", i, qtyBuf[i], want, err)
		}
	}

	// Subrange + mask parity on qty
	subQty := make([]int64, 37)
	n, ok = kQty.DecodeInt64Range(subQty, 17, 54)
	if !ok || n != 37 {
		t.Fatalf("subrange qty: n=%d ok=%v", n, ok)
	}
	for i := range 37 {
		if subQty[i] != qtyBuf[17+i] {
			t.Fatalf("subrange qty[%d]=%d want=%d", i, subQty[i], qtyBuf[17+i])
		}
	}
	var mask [4]uint64
	for i := range rows {
		if i%3 == 0 || i%11 == 0 {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	maskQty := make([]int64, rows)
	nMask, ok := kQty.DecodeInt64Mask(maskQty, mask)
	if !ok {
		t.Fatal("DecodeInt64Mask(/qty)")
	}
	idx := 0
	for i := range rows {
		if mask[i>>6]&(uint64(1)<<uint(i&63)) != 0 {
			if maskQty[idx] != qtyBuf[i] {
				t.Fatalf("mask qty[%d]=%d want=%d", idx, maskQty[idx], qtyBuf[i])
			}
			idx++
		}
	}
	if nMask != idx {
		t.Fatalf("mask qty count=%d want=%d", nMask, idx)
	}

	// RankAffine / FOR id column
	kID, ok := view.OpenCompactColumnKernel(&rID, &refs)
	if !ok {
		t.Fatal("OpenCompactColumnKernel(/id)")
	}
	idBuf := make([]int64, rows)
	if n, ok := kID.DecodeInt64Range(idBuf, 0, rows); !ok || n != rows {
		t.Fatalf("DecodeInt64Range(/id): n=%d ok=%v", n, ok)
	}
	for i := range rows {
		if idBuf[i] != int64(1000+i) {
			t.Fatalf("id[%d]=%d want=%d", i, idBuf[i], 1000+i)
		}
	}

	// Constant column (encoded as 1-entry dict or width==0 FOR)
	kConst, ok := view.OpenCompactColumnKernel(&rConst, &refs)
	if !ok {
		t.Fatal("OpenCompactColumnKernel(/const_val)")
	}
	if kConst.Kind() == CompactStripeBatchDict {
		constIDs := make([]uint32, rows)
		if n, ok := kConst.DecodeDictIDsRange(constIDs, 0, rows); !ok || n != rows {
			t.Fatalf("DecodeDictIDsRange(/const_val): n=%d ok=%v", n, ok)
		}
		entry, ok := kConst.stream.dictionaryEntry(0)
		if !ok || string(entry) != "42" {
			t.Fatalf("const_val dict entry = %q ok=%v, want 42", entry, ok)
		}
		for i := range rows {
			if constIDs[i] != 0 {
				t.Fatalf("const_val dictID[%d]=%d want=0", i, constIDs[i])
			}
		}
	} else {
		constBuf := make([]int64, rows)
		if n, ok := kConst.DecodeInt64Range(constBuf, 0, rows); !ok || n != rows {
			t.Fatalf("DecodeInt64Range(/const_val): n=%d ok=%v", n, ok)
		}
		for i := range rows {
			if constBuf[i] != 42 {
				t.Fatalf("const_val[%d]=%d want=42", i, constBuf[i])
			}
		}
	}
	// Explicit width==0 FOR kernel parity check.
	constFOR := CompactStripeColumnKernel{kind: CompactStripeBatchFOR, width: 0, base: 42, rows: rows}
	constBuf := make([]int64, rows)
	if n, ok := constFOR.DecodeInt64Range(constBuf, 0, rows); !ok || n != rows {
		t.Fatalf("width==0 FOR DecodeInt64Range: n=%d ok=%v", n, ok)
	}
	for i := range rows {
		if constBuf[i] != 42 {
			t.Fatalf("width==0 FOR[%d]=%d want=42", i, constBuf[i])
		}
	}

	// Date column: ordinal + JSON formatting parity
	kDay, ok := view.OpenCompactColumnKernel(&rDay, &refs)
	if !ok || (kDay.Kind() != CompactStripeBatchDate && kDay.Kind() != CompactStripeBatchDict) {
		t.Fatalf("day kernel: ok=%v kind=%v", ok, kDay.Kind())
	}
	if kDay.Kind() == CompactStripeBatchDate {
		colDay, ok := view.OpenScalarColumn(&rDay, &refs)
		if !ok {
			t.Fatal("OpenScalarColumn(/day)")
		}
		dayOrd := make([]int32, rows)
		if n, ok := kDay.DecodeDateOrdinalRange(dayOrd, 0, rows); !ok || n != rows {
			t.Fatalf("DecodeDateOrdinalRange: n=%d ok=%v", n, ok)
		}
		dayJSON := make([]byte, 0, rows*12)
		dayJSON, ok = kDay.DecodeDateJSONRange(dayJSON, 0, rows)
		if !ok || len(dayJSON) != rows*12 {
			t.Fatalf("DecodeDateJSONRange: len=%d ok=%v", len(dayJSON), ok)
		}
		for i := range rows {
			raw, ok = colDay.AppendValue(raw[:0], i)
			if !ok {
				t.Fatalf("colDay row %d", i)
			}
			got := dayJSON[i*12 : i*12+12]
			if !bytes.Equal(got, raw) {
				t.Fatalf("day row %d got=%q want=%q", i, got, raw)
			}
		}
		maskOrd := make([]int32, rows)
		nOrd, ok := kDay.DecodeDateOrdinalMask(maskOrd, mask)
		if !ok || nOrd != nMask {
			t.Fatalf("DecodeDateOrdinalMask: n=%d want=%d ok=%v", nOrd, nMask, ok)
		}
		idx = 0
		for i := range rows {
			if mask[i>>6]&(uint64(1)<<uint(i&63)) != 0 {
				if maskOrd[idx] != dayOrd[i] {
					t.Fatalf("mask day[%d]=%d want=%d", idx, maskOrd[idx], dayOrd[i])
				}
				idx++
			}
		}
	}

	// Dict column: IDs range + mask parity
	kCat, ok := view.OpenCompactColumnKernel(&rCat, &refs)
	if !ok || kCat.Kind() != CompactStripeBatchDict {
		t.Fatalf("cat kernel: ok=%v kind=%v", ok, kCat.Kind())
	}
	colCat, ok := view.OpenScalarColumn(&rCat, &refs)
	if !ok {
		t.Fatal("OpenScalarColumn(/cat)")
	}
	dictIDs := make([]uint32, rows)
	if n, ok := kCat.DecodeDictIDsRange(dictIDs, 0, rows); !ok || n != rows {
		t.Fatalf("DecodeDictIDsRange: n=%d ok=%v", n, ok)
	}
	for i := range rows {
		entry, ok := kCat.stream.dictionaryEntry(int(dictIDs[i]))
		if !ok {
			t.Fatalf("dict entry %d missing", dictIDs[i])
		}
		raw, ok = colCat.AppendValue(raw[:0], i)
		if !ok || !bytes.Equal(entry, raw) {
			t.Fatalf("cat row %d got=%q want=%q", i, entry, raw)
		}
	}
	maskDict := make([]uint32, rows)
	nDict, ok := kCat.DecodeDictIDsMask(maskDict, mask)
	if !ok || nDict != nMask {
		t.Fatalf("DecodeDictIDsMask: n=%d want=%d ok=%v", nDict, nMask, ok)
	}
	idx = 0
	for i := range rows {
		if mask[i>>6]&(uint64(1)<<uint(i&63)) != 0 {
			if maskDict[idx] != dictIDs[i] {
				t.Fatalf("mask cat[%d]=%d want=%d", idx, maskDict[idx], dictIDs[i])
			}
			idx++
		}
	}

	// Zero-allocation checks
	dateJSON := make([]byte, 0, rows*12)
	if allocs := testing.AllocsPerRun(200, func() {
		if _, ok := kQty.DecodeInt64Range(qtyBuf, 0, rows); !ok {
			t.Fatal("DecodeInt64Range failed")
		}
		if _, ok := kQty.DecodeInt64Mask(maskQty, mask); !ok {
			t.Fatal("DecodeInt64Mask failed")
		}
		if _, ok := kID.DecodeInt64Range(idBuf, 0, rows); !ok {
			t.Fatal("DecodeInt64Range(id) failed")
		}
		if _, ok := kCat.DecodeDictIDsRange(dictIDs, 0, rows); !ok {
			t.Fatal("DecodeDictIDsRange failed")
		}
		if _, ok := kCat.DecodeDictIDsMask(maskDict, mask); !ok {
			t.Fatal("DecodeDictIDsMask failed")
		}
		if kDay.Kind() == CompactStripeBatchDate {
			var ok bool
			dateJSON, ok = kDay.DecodeDateJSONRange(dateJSON[:0], 0, rows)
			if !ok {
				t.Fatal("DecodeDateJSONRange failed")
			}
		}
	}); allocs != 0 {
		t.Fatalf("CompactStripeColumnKernel allocs/run = %.2f, want 0", allocs)
	}
}

func TestCompactStripeColumnKernelDeclinesMultiShapeAndCorrupt(t *testing.T) {
	keys := []string{"a", "b", "c", "d"}
	docs := []string{`{"x":1}`, `{"x":2}`, `{"x":1,"y":2}`, `{"x":2,"y":3}`}
	view := buildTestCompactStripe(t, keys, docs)
	var refs CompactColumnRefs
	rX := mustSetResolverPath(t, "/x")
	if view.ShapeCount() < 2 {
		t.Fatalf("expected multi-shape stripe, got ShapeCount=%d", view.ShapeCount())
	}
	if _, ok := view.OpenCompactColumnKernel(&rX, &refs); ok {
		t.Fatal("expected multi-shape stripe to decline OpenCompactColumnKernel")
	}

	// Truncated FOR payload must fail closed.
	bad := CompactStripeColumnKernel{
		kind:  CompactStripeBatchFOR,
		width: 8,
		mask:  0xff,
		rows:  16,
		data:  []byte{1, 2},
	}
	var out [16]int64
	if _, ok := bad.DecodeInt64Range(out[:], 0, 16); ok {
		t.Fatal("expected truncated FOR kernel to fail closed")
	}

	// Out-of-range dict ID must fail closed via deferred branchless check.
	badDict := CompactStripeColumnKernel{
		kind:      CompactStripeBatchDict,
		width:     2,
		mask:      0x3,
		dictCount: 3, // ID 3 is invalid
		rows:      4,
		data:      []byte{0b11_10_01_00, 0, 0, 0, 0, 0, 0, 0},
	}
	var outID [4]uint32
	if _, ok := badDict.DecodeDictIDsRange(outID[:], 0, 4); ok {
		t.Fatal("expected out-of-range dict ID to fail closed")
	}
}

func BenchmarkCompactStripeColumnKernel(b *testing.B) {
	const rows = 256
	view := buildUniformKernelTestStripe(b, rows)
	var refs CompactColumnRefs
	rQty := mustSetResolverPath(b, "/qty")
	rCat := mustSetResolverPath(b, "/cat")

	kQty, ok := view.OpenCompactColumnKernel(&rQty, &refs)
	if !ok {
		b.Fatal("OpenCompactColumnKernel(/qty)")
	}
	cQty, ok := view.OpenScalarColumn(&rQty, &refs)
	if !ok {
		b.Fatal("OpenScalarColumn(/qty)")
	}
	kCat, ok := view.OpenCompactColumnKernel(&rCat, &refs)
	if !ok {
		b.Fatal("OpenCompactColumnKernel(/cat)")
	}
	qtyBuf := make([]int64, rows)
	catBuf := make([]uint32, rows)
	var mask [4]uint64
	for i := range rows {
		if i%4 == 0 {
			mask[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	raw := make([]byte, 0, 32)

	b.Run("FOR_OpenScalarColumn_RowByRow", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for b.Loop() {
			for i := range rows {
				var ok bool
				raw, ok = cQty.AppendValue(raw[:0], i)
				if !ok {
					b.Fatal("AppendValue")
				}
				sink += int64(len(raw))
			}
		}
		_ = sink
	})
	b.Run("FOR_Kernel_DecodeInt64Range", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for b.Loop() {
			n, ok := kQty.DecodeInt64Range(qtyBuf, 0, rows)
			if !ok || n != rows {
				b.Fatal("DecodeInt64Range")
			}
			sink += qtyBuf[rows-1]
		}
		_ = sink
	})
	b.Run("FOR_Kernel_DecodeInt64Mask64of256", func(b *testing.B) {
		b.ReportAllocs()
		var sink int64
		for b.Loop() {
			n, ok := kQty.DecodeInt64Mask(qtyBuf, mask)
			if !ok || n != 64 {
				b.Fatal("DecodeInt64Mask")
			}
			sink += qtyBuf[n-1]
		}
		_ = sink
	})
	b.Run("Dict_Kernel_DecodeDictIDsRange", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint32
		for b.Loop() {
			n, ok := kCat.DecodeDictIDsRange(catBuf, 0, rows)
			if !ok || n != rows {
				b.Fatal("DecodeDictIDsRange")
			}
			sink += catBuf[rows-1]
		}
		_ = sink
	})
}
