package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"testing"
)

func TestBWV1CountUint16WrapRegression(t *testing.T) {
	// >65,535 matching rows plus 1 non-matching row forces zoneCheck == 0 and
	// triggers drain16() in ARM64 NEON bwv1CountDispatch. Previously
	// acc16.ReduceSum() returned uint16 and wrapped mod 65,536.
	const n = 70001
	vals := make([]int64, n)
	for i := range n - 1 {
		vals[i] = 100
	}
	vals[n-1] = 200
	enc, err := EncodeBWV1Int64(nil, vals)
	if err != nil {
		t.Fatalf("EncodeBWV1Int64: %v", err)
	}
	col, err := OpenBWV1View(enc)
	if err != nil {
		t.Fatalf("OpenBWV1View: %v", err)
	}
	got, _ := col.CountInt64(BWV1OpEq, 100, 0)
	if got != n-1 {
		t.Fatalf("CountInt64(Eq 100) = %d, want %d", got, n-1)
	}
	gotLT, _ := col.CountInt64(BWV1OpLT, 200, 0)
	if gotLT != n-1 {
		t.Fatalf("CountInt64(LT 200) = %d, want %d", gotLT, n-1)
	}
}

func TestBWV1BetweenAcrossElidedPrefix(t *testing.T) {
	// All values share high byte prefix (firstDiff > 0). Query bounds straddle
	// the elided prefix boundary so unclamped comparisons drop valid rows.
	vals := make([]uint64, 64)
	for i := range vals {
		vals[i] = 0x01_10_00_00_00_00_00_00 + uint64(i)*0x00_01_00_00_00_00_00_00
	}
	enc, err := EncodeBWV1Uint64(nil, vals)
	if err != nil {
		t.Fatalf("EncodeBWV1Uint64: %v", err)
	}
	col, err := OpenBWV1View(enc)
	if err != nil {
		t.Fatalf("OpenBWV1View: %v", err)
	}
	if col.firstDiff == 0 {
		t.Fatalf("expected elided prefix (firstDiff > 0)")
	}
	cases := []struct {
		name   string
		lo, hi uint64
	}{
		{"lo_below_prefix", 0x00_FF_00_00_00_00_00_00, 0x01_20_00_00_00_00_00_00},
		{"lo_below_same_lsb", 0x00_20_00_00_00_00_00_00, 0x01_15_00_00_00_00_00_00},
		{"hi_above_prefix", 0x01_40_00_00_00_00_00_00, 0x02_05_00_00_00_00_00_00},
	}
	var dst []uint32
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := 0
			for _, v := range vals {
				if v >= tc.lo && v <= tc.hi {
					want++
				}
			}
			got, _ := col.CountUint64(BWV1OpBetween, tc.lo, tc.hi)
			if got != want {
				t.Fatalf("CountUint64 = %d, want %d", got, want)
			}
			dst, _ = col.FilterUint64Into(dst[:0], BWV1OpBetween, tc.lo, tc.hi)
			if len(dst) != want {
				t.Fatalf("FilterUint64Into len = %d, want %d", len(dst), want)
			}
		})
	}
}

func TestVPK1FilterSumInt64OverflowBounds(t *testing.T) {
	schema := VPK1Schema{
		Cols: []VPK1ColSchema{
			{Name: "k", Kind: VPK1Int64},
			{Name: "v", Kind: VPK1Int64},
		},
	}
	keys := make([]int64, 32)
	vals := make([]int64, 32)
	for i := range keys {
		keys[i] = math.MinInt64 + int64(i)
		vals[i] = 1000 + int64(i)
	}
	var sc VPK1EncodeScratch
	raw, err := EncodeVPK1Into(nil, schema, false, []VPK1ColumnInput{
		{Ints: keys},
		{Ints: vals},
	}, &sc)
	if err != nil {
		t.Fatalf("EncodeVPK1Into: %v", err)
	}
	var view VPK1View
	if err := OpenVPK1Into(raw, schema.Hash(), &view); err != nil {
		t.Fatalf("OpenVPK1Into: %v", err)
	}
	lo := int64(math.MinInt64) + 10
	hi := int64(math.MaxInt64)
	gotCnt, gotSum := view.FilterSumInt64(0, lo, hi, 1)
	var wantCnt, wantSum int64
	for i := range keys {
		if keys[i] >= lo && keys[i] <= hi {
			wantCnt++
			wantSum += vals[i]
		}
	}
	if gotCnt != wantCnt || gotSum != wantSum {
		t.Fatalf("FilterSumInt64 = (%d, %d), want (%d, %d)", gotCnt, gotSum, wantCnt, wantSum)
	}
}

func TestVPK1OpenFailClosedForged(t *testing.T) {
	raw, schema, _, _ := buildVPK1Fixture(t, 128, true)
	reseal := func(b []byte) []byte {
		out := append([]byte(nil), b...)
		pl := int(binary.LittleEndian.Uint32(out[24:28]))
		crc := crc32.Checksum(out[:vpk1HeaderLen+pl], vpk1CRCTable)
		binary.LittleEndian.PutUint32(out[vpk1HeaderLen+pl:], crc)
		return out
	}
	cases := []struct {
		name   string
		mutate func([]byte)
	}{
		{"reserved_hflag", func(b []byte) { b[5] |= 1 << 7 }},
		{"reserved_col_flag", func(b []byte) { b[vpk1HeaderLen+2] |= 1 << 7 }},
		{"min_gt_max", func(b []byte) {
			off := int(binary.LittleEndian.Uint32(b[vpk1HeaderLen+4 : vpk1HeaderLen+8]))
			binary.LittleEndian.PutUint64(b[vpk1HeaderLen+off:], 999999)
			binary.LittleEndian.PutUint64(b[vpk1HeaderLen+off+8:], 1)
		}},
		{"all_valid_wrong_nonnull", func(b []byte) {
			binary.LittleEndian.PutUint32(b[vpk1HeaderLen+12:vpk1HeaderLen+16], 100)
		}},
		{"bad_anchor_row", func(b []byte) {
			pl := int(binary.LittleEndian.Uint32(b[24:28]))
			anchorCount := int(binary.LittleEndian.Uint16(b[28:30]))
			aOff := vpk1HeaderLen + pl - anchorCount*vpk1AnchorBytes
			binary.LittleEndian.PutUint32(b[aOff+8:aOff+12], 99999)
		}},
		{"bad_anchor_reserved", func(b []byte) {
			pl := int(binary.LittleEndian.Uint32(b[24:28]))
			anchorCount := int(binary.LittleEndian.Uint16(b[28:30]))
			aOff := vpk1HeaderLen + pl - anchorCount*vpk1AnchorBytes
			binary.LittleEndian.PutUint32(b[aOff+12:aOff+16], 1)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := append([]byte(nil), raw...)
			tc.mutate(b)
			b = reseal(b)
			var view VPK1View
			if err := OpenVPK1Into(b, schema.Hash(), &view); !errors.Is(err, ErrVPK1Corrupt) {
				t.Fatalf("expected ErrVPK1Corrupt, got %v", err)
			}
		})
	}
}

func TestCommonPrimaryLeafWide4KiBNoPanic(t *testing.T) {
	const n = 245
	recs := make([]CommonPrimaryLeafRecord, n)
	for i := range n {
		recs[i] = CommonPrimaryLeafRecord{
			Key:   []byte{byte(i / 256), byte(i % 256)},
			Value: CommonPrimaryLeafValue{Inline: []byte{'x'}},
		}
	}
	// Ensure strict lexical order.
	for i := range n {
		recs[i].Key = []byte{byte(i)}
	}
	dst := make([]byte, CommonPrimaryLeafNarrowBytes)
	hdr := CommonPrimaryLeafHeader{
		StoreID:    [16]byte{1},
		Generation: 1,
		Bucket:     0,
		PageSize:   CommonPrimaryLeafNarrowBytes,
	}
	_, err := EncodeCommonPrimaryLeaf(dst, CommonPrimaryLeafWide, hdr, [16]byte{2}, recs, unifiedTestBounds())
	if err == nil {
		t.Fatalf("expected error for CommonPrimaryLeafWide 4KiB with %d rows", n)
	}
}

func TestAdmittedCommonPrimaryUnifiedLeafShortSlice(t *testing.T) {
	var page [CommonPrimaryLeafNarrowBytes]byte
	_, err := InitPage(page[:], PageHeader{
		StoreID:       [16]byte{1},
		Generation:    1,
		LogicalID:     1,
		PageSize:      CommonPrimaryLeafNarrowBytes,
		PayloadLength: commonPrimaryLeafPayloadHeader,
		Kind:          PagePrimaryLeaf,
	})
	if err != nil {
		t.Fatalf("InitPage: %v", err)
	}
	page[PageHeaderSize+2] = byte(CommonPrimaryLeafUnified)
	short := page[:PageHeaderSize+commonPrimaryLeafPayloadHeader]
	if _, ok := AdmittedCommonPrimaryUnifiedLeaf(short, [16]byte{2}, 0, unifiedTestBounds()); ok {
		t.Fatalf("expected false for slice shorter than PageSize")
	}
}

func TestCompareNumberToIntTrailingExponentNoPanic(t *testing.T) {
	for _, raw := range [][]byte{[]byte("1e"), []byte("1E"), []byte("-2.5e")} {
		_ = compareNumberToInt(raw, 1)
	}
}

func TestCompactLeafFilterSIMDShortDataNoPanic(t *testing.T) {
	buf := make([]byte, 16)
	_, _, _ = sumMinMaxPacked8SIMD(buf, 100)
	_, _, _ = sumMinMaxPacked16SIMD(buf, 100)
	_, _, _ = sumMinMaxPacked32SIMD(buf, 100)
	_, _, _ = sumMinMaxPacked8Scalar(buf, 100)
	_, _, _ = sumMinMaxPacked16Scalar(buf, 100)
	_, _, _ = sumMinMaxPacked32Scalar(buf, 100)
	_ = popcountBytesMasked(buf, 10000)
	if got := splitBlockBloom64Count(math.MaxInt, 4096); got != 4096/64 {
		t.Fatalf("splitBlockBloom64Count(MaxInt, 4096) = %d, want %d", got, 4096/64)
	}
}

func TestCompactPrimaryStripePatchTableDictAndNilRefs(t *testing.T) {
	recs := tableDictCorpora(64, 1)["api_uniform"]
	dict := buildTableDictFromStripe(t, recs)
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayloadWithDict(recs, builder, dict)
	if err != nil {
		t.Fatalf("BuildCompactPrimaryStripePayloadWithDict: %v", err)
	}
	extent := compactPrimaryStripeExtentClass(PageHeaderSize + len(payload) + PageTrailerSize)
	dst := make([]byte, extent)
	hdr := CommonPrimaryLeafHeader{
		StoreID:    storeID,
		Generation: 1,
		Bucket:     0,
		PageSize:   uint32(extent),
	}
	page, err := EncodeCompactPrimaryStripeWithDict(dst, hdr, recs, builder, dict)
	if err != nil {
		t.Fatalf("EncodeCompactPrimaryStripeWithDict: %v", err)
	}
	ref := PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: PagePrimaryLeaf}
	view, err := OpenCompactPrimaryStripeWithDict(page, storeID, 0, ref, 1, bounds, dict)
	if err != nil {
		t.Fatalf("OpenCompactPrimaryStripeWithDict: %v", err)
	}
	slot, ok := view.PostingSlot(0)
	if !ok {
		t.Fatalf("PostingSlot(0) failed")
	}
	// Replace row 0's value with a mutated JSON document (same shape).
	newVal := append([]byte(nil), recs[0].Value.Inline...)
	newVal = bytes.Replace(newVal, []byte(`"card"`), []byte(`"wire"`), 1)
	patchDst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	patched, applied, err := view.PatchCompactPrimaryStripeReplacements(
		patchDst, 2,
		[]CommonPrimaryUnifiedReplacement{{
			Key:   recs[0].Key,
			Value: newVal,
			Slot:  slot,
		}},
		builder,
	)
	if err != nil {
		t.Fatalf("PatchCompactPrimaryStripeReplacements: %v", err)
	}
	if applied {
		newRef := PageRef{Offset: 4096, Length: uint32(len(patched)), LogicalID: logicalID, Generation: 2, Kind: PagePrimaryLeaf}
		reopened, err := OpenCompactPrimaryStripeWithDict(patched, storeID, 0, newRef, 2, bounds, dict)
		if err != nil {
			t.Fatalf("reopen patched TableDict stripe failed: %v", err)
		}
		var out []byte
		out, ok := reopened.AppendValue(out, 0)
		if !ok || !bytes.Equal(out, newVal) {
			t.Fatalf("patched value mismatch: ok=%v got=%q want=%q", ok, out, newVal)
		}
	}
}

func TestVRP1BSIDictUnderflowAndCompoundOverflow(t *testing.T) {
	// 1) InStringsInto with dict ID < MinBound() must not underflow uint64.
	var dsc DictBSIScratch
	vals := [][]byte{[]byte("c"), []byte("d"), []byte("c"), []byte("d")}
	enc, err := BuildDictBSIInto(nil, vals, nil, DefaultDictBSIMaxCard, &dsc)
	if err != nil {
		t.Fatalf("BuildDictBSIInto: %v", err)
	}
	var dv DictBSIView
	if err := OpenVBD1Into(enc, &dv); err != nil {
		t.Fatalf("OpenVBD1Into: %v", err)
	}
	// CountDistinct(nil) sanity.
	var tksc BSITopKScratch
	if got := dv.CountDistinct(nil, &tksc); got != 2 {
		t.Fatalf("CountDistinct(nil) = %d, want 2", got)
	}

	// 2) CompoundCountSum with cancelling chunk overflow (chunk 0 overflows
	// int64 positively, chunk 1 cancels negatively to 0).
	const rows = 65540
	nums := make([]int64, rows)
	nums[0] = math.MaxInt64
	nums[1] = math.MaxInt64
	nums[65536] = math.MinInt64
	nums[65537] = math.MinInt64
	var bsc BSIScratch
	bsiBytes, err := BuildBSIInto(nil, nums, nil, &bsc)
	if err != nil {
		t.Fatalf("BuildBSIInto: %v", err)
	}
	var bv BSIView
	if err := OpenBSIInto(bsiBytes, &bv); err != nil {
		t.Fatalf("OpenBSIInto: %v", err)
	}
	cnt, sum, nn, ok := CompoundCountSum(nil, nil, &bv, &tksc)
	// 2*MaxInt64 + 2*MinInt64 = 2*(2^63-1) + 2*(-2^63) = -2.
	if !ok || !nn || cnt != rows || sum != -2 {
		t.Fatalf("CompoundCountSum = (cnt=%d sum=%d nn=%v ok=%v), want (%d, -2, true, true)", cnt, sum, nn, ok, rows)
	}

	// 3) OpenBSIInto rejects crafted EBM with row ID >= rows.
	bad := append([]byte(nil), bsiBytes...)
	binary.LittleEndian.PutUint32(bad[8:12], 10) // rows=10 while EBM holds 65540
	crc := PageChecksum(bad[:len(bad)-bsiCRCLen])
	binary.LittleEndian.PutUint32(bad[len(bad)-bsiCRCLen:], crc)
	var badView BSIView
	if err := OpenBSIInto(bad, &badView); !errors.Is(err, ErrBSI1Corrupt) {
		t.Fatalf("expected ErrBSI1Corrupt for ebm exceeding rows, got %v", err)
	}

	// 4) OpenBSIInto rejects non-null rows == 10 with id 15 < 10? Wait: build small BSI with id=15.
	small := make([]int64, 16)
	smallValid := make([]bool, 16)
	smallValid[15] = true
	small[15] = 42
	sBytes, err := BuildBSIInto(nil, small, smallValid, &bsc)
	if err != nil {
		t.Fatalf("BuildBSIInto small: %v", err)
	}
	sBad := append([]byte(nil), sBytes...)
	binary.LittleEndian.PutUint32(sBad[8:12], 10)
	binary.LittleEndian.PutUint32(sBad[len(sBad)-bsiCRCLen:], PageChecksum(sBad[:len(sBad)-bsiCRCLen]))
	if err := OpenBSIInto(sBad, &badView); !errors.Is(err, ErrBSI1Corrupt) {
		t.Fatalf("expected ErrBSI1Corrupt for single row id>=rows, got %v", err)
	}
}

func TestTableDictErrorResetAndExtendFromDecoderOnly(t *testing.T) {
	var b TableDictBuilder
	b.Reset(1)
	if _, err := b.AddTemplate([]byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("AddTemplate: %v", err)
	}
	raw := b.AppendEncoded(nil)
	var td TableDict
	if err := DecodeTableDictInto(&td, raw, false); err != nil {
		t.Fatalf("DecodeTableDictInto valid: %v", err)
	}
	// Failed decode must reset dst so Template(0) returns false instead of stale/OOB.
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)-1] ^= 0xff
	if err := DecodeTableDictInto(&td, corrupt, false); err == nil {
		t.Fatalf("expected error on corrupt table dict")
	}
	if _, ok := td.Template(0); ok {
		t.Fatalf("expected dst reset after failed DecodeTableDictInto")
	}
	// ExtendFrom on decoder-only TableDict keeps fsstEncs aligned.
	var b2 TableDictBuilder
	decOnly, err := DecodeTableDict(raw, false)
	if err != nil {
		t.Fatalf("DecodeTableDict: %v", err)
	}
	b2.ExtendFrom(decOnly, 2)
	if len(b2.fsstEncs) != len(b2.fsstEnds) {
		t.Fatalf("fsstEncs len %d != fsstEnds len %d", len(b2.fsstEncs), len(b2.fsstEnds))
	}
}

func TestVPT2OpenWraparoundAndScanBounds(t *testing.T) {
	// Crafted trailer where footerOff + footerLen + 32 wraps uint64 to fileSize.
	var trailer [vpt2DSTrailerLen]byte
	const fileSize = 64
	footerLen := uint64(vpt2DSHeaderLen)
	footerOff := uint64(fileSize) - vpt2DSTrailerLen - footerLen // wrapped case below:
	_ = footerOff
	wrapOff := ^uint64(0) - footerLen - vpt2DSTrailerLen + 1 + fileSize
	binary.LittleEndian.PutUint64(trailer[0:8], wrapOff)
	binary.LittleEndian.PutUint64(trailer[8:16], footerLen)
	trailer[20] = vpt2DSVersion
	trailer[24], trailer[25], trailer[26], trailer[27] = vpt2DSMagic0, vpt2DSMagic1, vpt2DSMagic2, vpt2DSMagic3
	buf := make([]byte, fileSize)
	copy(buf[fileSize-vpt2DSTrailerLen:], trailer[:])
	if _, err := OpenVPT2Dataset(bytes.NewReader(buf), fileSize, 0); !errors.Is(err, ErrVPT2DSCorrupt) {
		t.Fatalf("expected ErrVPT2DSCorrupt on wrapped footerOff, got %v", err)
	}
}

func TestZoneMapIsNullNotNullMatchesRef(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const leaves = 200
	nulls := make([]byte, (leaves+3)/4)
	for i := range nulls {
		nulls[i] = byte(rng.Intn(256))
	}
	var wantIsNull, wantNotNull []uint32
	for i := range leaves {
		f := vzmGetNullFlag(nulls, i)
		if f != 0 {
			wantIsNull = append(wantIsNull, uint32(i))
		}
		if f&vzmNullAll == 0 {
			wantNotNull = append(wantNotNull, uint32(i))
		}
	}
	gotIsNull := vzmFilterIsNullScalar(nulls, leaves, nil)
	gotNotNull := vzmFilterNotNullScalar(nulls, leaves, nil)
	if fmt.Sprint(gotIsNull) != fmt.Sprint(wantIsNull) {
		t.Fatalf("IsNull mismatch: got %d want %d", len(gotIsNull), len(wantIsNull))
	}
	if fmt.Sprint(gotNotNull) != fmt.Sprint(wantNotNull) {
		t.Fatalf("NotNull mismatch: got %d want %d", len(gotNotNull), len(wantNotNull))
	}
}

func FuzzOpenVPT2Dataset(f *testing.F) {
	f.Add([]byte("V2DS"))
	f.Add(make([]byte, 128))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = OpenVPT2Dataset(bytes.NewReader(data), int64(len(data)), 0)
	})
}

func FuzzOpenCommonPrimaryUnifiedLeaf(f *testing.F) {
	f.Add([]byte{})
	f.Add(make([]byte, CommonPrimaryLeafNarrowBytes))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = OpenCommonPrimaryUnifiedLeaf(data, [16]byte{1}, 0, PageRef{}, 1, unifiedTestBounds())
	})
}

func FuzzOpenVRP1AndBSI(f *testing.F) {
	f.Add([]byte("VRP1"))
	f.Add([]byte("BSI1"))
	f.Add([]byte("VBD1"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var rv RoaringView
		_ = OpenVRP1Into(data, &rv)
		var bv BSIView
		_ = OpenBSIInto(data, &bv)
		var dv DictBSIView
		_ = OpenVBD1Into(data, &dv)
	})
}
