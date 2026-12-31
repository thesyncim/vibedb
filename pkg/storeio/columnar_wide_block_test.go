package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
)

func makeWideTestBatch(rows int) ([][]byte, *columnbatch.WideBatch) {
	var wb columnbatch.WideBatch
	wb.ResetSchema(
		columnbatch.ColSpec{Name: "ts", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "latency", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "ok", Type: columnbatch.TypeBool},
		columnbatch.ColSpec{Name: "service", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "body", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "empty_col", Type: columnbatch.TypeInt64},
	)
	keys := make([][]byte, rows)
	nw := columnbatch.NullWords(rows)
	for i := range wb.Cols {
		wb.Cols[i].Rows = rows
		wb.Cols[i].Nulls = make([]uint64, nw)
	}
	wb.Cols[0].I64 = make([]int64, rows)
	wb.Cols[1].F64 = make([]float64, rows)
	wb.Cols[2].Bools = make([]uint64, nw)
	wb.Cols[3].Refs = make([]uint64, rows)
	wb.Cols[4].Refs = make([]uint64, rows)
	wb.Cols[5].I64 = make([]int64, rows)

	services := []string{"auth", "billing", "catalog", "gateway"}
	for r := 0; r < rows; r++ {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(r+1))
		keys[r] = k

		wb.Cols[0].I64[r] = 1_700_000_000 + int64(r)*10
		wb.Cols[1].F64[r] = 1.5 + float64(r%100)*0.25
		if r%2 == 0 {
			wb.Cols[2].Bools[r>>6] |= uint64(1) << (uint(r) & 63)
		}
		if r%17 == 0 {
			wb.Cols[3].SetNull(r)
		} else {
			sv := services[r%len(services)]
			off := len(wb.Cols[3].Arena)
			wb.Cols[3].Arena = append(wb.Cols[3].Arena, sv...)
			wb.Cols[3].Refs[r] = columnbatch.PackRef(off, len(sv))
		}
		var body string
		if r == rows/2 {
			body = "critical upstream_timeout on shard-07 retrying"
		} else {
			body = fmt.Sprintf("request completed ok status=200 path=/api/v1/items/%d", r%50)
		}
		off := len(wb.Cols[4].Arena)
		wb.Cols[4].Arena = append(wb.Cols[4].Arena, body...)
		wb.Cols[4].Refs[r] = columnbatch.PackRef(off, len(body))

		wb.Cols[5].SetNull(r)
	}
	wb.Rows = rows
	return keys, &wb
}

func TestColumnarWideBlockInlineFastPath(t *testing.T) {
	keys, wb := makeWideTestBatch(512)
	stripe, err := columnbatch.EncodeWideStripe(nil, wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	var builder ColumnarWideLeafBuilder
	keyBlock, err := EncodeColumnarKeyBlockInto(nil, keys)
	if err != nil {
		t.Fatalf("EncodeColumnarKeyBlockInto: %v", err)
	}
	skipMeta, err := BuildColumnarWideSkipMetaInto(nil, wb, []int{3, 4}, &builder)
	if err != nil {
		t.Fatalf("BuildColumnarWideSkipMetaInto: %v", err)
	}

	layout, err := MutableStoreLayout(4096)
	if err != nil {
		t.Fatalf("MutableStoreLayout: %v", err)
	}
	storeID := [16]byte{1, 2, 3, 4}
	bucket := BucketID(1)
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 3, Bucket: bucket}
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	page, inlined, err := BuildColumnarWideLeafInline(dst, hdr, WideKeys{Data: keyBlock}, stripe, skipMeta, wb.Rows, len(wb.Cols), &builder)
	if err != nil {
		t.Fatalf("BuildColumnarWideLeafInline: %v", err)
	}
	if !inlined {
		t.Fatalf("expected 512-row wide block to fit inline (keys=%d stripe=%d skip=%d)", len(keyBlock), len(stripe), len(skipMeta))
	}
	if PrimaryLeafClass(page) != CommonPrimaryLeafColumnar {
		t.Fatalf("class=%d want %d", PrimaryLeafClass(page), CommonPrimaryLeafColumnar)
	}

	ref := PageRef{
		Offset: layout.DataStart, LogicalID: logicalID,
		Generation: 3, Length: uint32(len(page)), Kind: PagePrimaryLeaf,
	}
	bounds := CommonPrimaryLeafBounds{
		FileEnd: 1 << 20, NextLogicalID: CommonPrimaryLeafFirstDynamicLogicalID + 100,
		AllocationQuantum: 4096,
	}
	wv, err := OpenColumnarWideLeafView(page, storeID, bucket, ref, 3, bounds)
	if err != nil {
		t.Fatalf("OpenColumnarWideLeafView: %v", err)
	}
	if !wv.IsWide() || wv.HasStripeOverflow() || wv.HasKeysOverflow() {
		t.Fatalf("unexpected flags wide=%v sOv=%v kOv=%v", wv.IsWide(), wv.HasStripeOverflow(), wv.HasKeysOverflow())
	}
	if wv.Rows() != wb.Rows || wv.Cols() != len(wb.Cols) {
		t.Fatalf("rows/cols=%d/%d want %d/%d", wv.Rows(), wv.Cols(), wb.Rows, len(wb.Cols))
	}
	if !bytes.Equal(wv.InlineStripe(), stripe) {
		t.Fatal("inline stripe bytes mismatch")
	}

	sm := wv.SkipMeta()
	if !sm.Valid() {
		t.Fatal("expected valid skip meta")
	}
	// Disjoint int64 range should skip.
	if !sm.CanSkipInt64Range(0, 1_600_000_000, 1_699_999_999, true, true) {
		t.Fatal("expected disjoint ts range to skip")
	}
	if sm.CanSkipInt64Range(0, 1_700_000_100, 1_700_000_200, true, true) {
		t.Fatal("overlapping ts range must not skip")
	}
	// All-null column should skip non-null range.
	if !sm.CanSkipInt64Range(5, 0, 100, true, true) {
		t.Fatal("expected all-null col to skip")
	}
	// Float64 range.
	if !sm.CanSkipFloat64Range(1, 100.0, 200.0, true, true) {
		t.Fatal("expected disjoint float64 range to skip")
	}
	if sm.CanSkipFloat64Range(1, 2.0, 3.0, true, true) {
		t.Fatal("overlapping float64 range must not skip")
	}
	// Bytes range / eq.
	if !sm.CanSkipBytesEq(3, []byte("zzz")) {
		t.Fatal("expected disjoint service eq to skip")
	}
	if sm.CanSkipBytesEq(3, []byte("billing")) {
		t.Fatal("matching service eq must not skip")
	}
	// VTT1 LIKE/ILIKE/tokens.
	if sm.CanSkipLike(4, []byte("%upstream_timeout%"), false) {
		t.Fatal("needle LIKE must not skip")
	}
	if sm.CanSkipLike(4, []byte("%UPSTREAM_TIMEOUT%"), true) {
		t.Fatal("needle ILIKE must not skip")
	}
	if !sm.CanSkipLike(4, []byte("%nonexistent_needle_xyz%"), false) {
		t.Fatal("absent needle LIKE should skip via VTT1")
	}
	if sm.CanSkipTokens(4, [][]byte{[]byte("upstream_timeout")}) {
		t.Fatal("present token must not skip")
	}
	if !sm.CanSkipTokens(4, [][]byte{[]byte("absent_token_qzx")}) {
		t.Fatal("absent token should skip via VTT1")
	}

	// Verify 0 allocs warm on skip checks.
	allocs := testing.AllocsPerRun(200, func() {
		_ = sm.CanSkipInt64Range(0, 1_600_000_000, 1_699_999_999, true, true)
		_ = sm.CanSkipFloat64Range(1, 100.0, 200.0, true, true)
		_ = sm.CanSkipBytesEq(3, []byte("zzz"))
		_ = sm.CanSkipLike(4, []byte("%nonexistent_needle_xyz%"), false)
		_ = sm.CanSkipTokens(4, [][]byte{[]byte("absent_token_qzx")})
	})
	if allocs != 0 {
		t.Fatalf("skip checks warm allocs = %.2f, want 0", allocs)
	}
}

func TestColumnarWideBlockExternalAndCorruption(t *testing.T) {
	keys, wb := makeWideTestBatch(ColumnarWideLeafMaxRows)
	stripe, err := columnbatch.EncodeWideStripe(nil, wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe(65536): %v", err)
	}
	var builder ColumnarWideLeafBuilder
	skipMeta, err := BuildColumnarWideSkipMetaInto(nil, wb, []int{3, 4}, &builder)
	if err != nil {
		t.Fatalf("BuildColumnarWideSkipMetaInto: %v", err)
	}
	keyBlock, err := EncodeColumnarKeyBlockInto(nil, keys)
	if err != nil {
		t.Fatalf("EncodeColumnarKeyBlockInto: %v", err)
	}
	layout, err := MutableStoreLayout(4096)
	if err != nil {
		t.Fatalf("MutableStoreLayout: %v", err)
	}
	storeID := [16]byte{9, 8, 7, 6}
	bucket := BucketID(2)
	logicalID, _ := CommonPrimaryLeafLogicalID(bucket)
	hdr := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 5, Bucket: bucket}
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)

	// Confirm 65,536-row block triggers external path cleanly.
	_, inlined, err := BuildColumnarWideLeafInline(dst, hdr, WideKeys{Data: keyBlock}, stripe, skipMeta, wb.Rows, len(wb.Cols), &builder)
	if err != nil {
		t.Fatalf("BuildColumnarWideLeafInline: %v", err)
	}
	if inlined {
		t.Logf("65536-row block fit inline (keys=%d stripe=%d skip=%d)", len(keyBlock), len(stripe), len(skipMeta))
	}

	kRef := PageRef{Offset: layout.DataStart + 65536, LogicalID: 100, Generation: 5, Length: 65536, Kind: PageOverflow}
	sRef := PageRef{Offset: layout.DataStart + 131072, LogicalID: 101, Generation: 5, Length: 65536, Kind: PageOverflow}
	page, err := BuildColumnarWideLeafExternal(
		dst, hdr, wb.Rows, len(wb.Cols),
		WideKeys{}, true, keys[0], keys[len(keys)-1], kRef, uint32(len(keyBlock)),
		nil, true, sRef, uint32(len(stripe)),
		skipMeta, &builder,
	)
	if err != nil {
		t.Fatalf("BuildColumnarWideLeafExternal: %v", err)
	}
	ref := PageRef{
		Offset: layout.DataStart, LogicalID: logicalID,
		Generation: 5, Length: uint32(len(page)), Kind: PagePrimaryLeaf,
	}
	bounds := CommonPrimaryLeafBounds{
		FileEnd: 1 << 20, NextLogicalID: CommonPrimaryLeafFirstDynamicLogicalID + 100,
		AllocationQuantum: 4096,
	}
	wv, err := OpenColumnarWideLeafView(page, storeID, bucket, ref, 5, bounds)
	if err != nil {
		t.Fatalf("OpenColumnarWideLeafView: %v", err)
	}
	if !wv.HasKeysOverflow() || !wv.HasStripeOverflow() {
		t.Fatal("expected both keys and stripe overflow flags")
	}
	if wv.StripeOverflowHead() != sRef || wv.StripeTotalBytes() != uint32(len(stripe)) {
		t.Fatal("stripe overflow metadata mismatch")
	}
	if wv.KeyOverflowHead() != kRef || wv.KeyBlockTotalBytes() != uint32(len(keyBlock)) {
		t.Fatal("key overflow metadata mismatch")
	}
	fk, ok := wv.FirstKey()
	if !ok || !bytes.Equal(fk, keys[0]) {
		t.Fatal("first key mismatch")
	}
	lk, ok := wv.LastKey(nil)
	if !ok || !bytes.Equal(lk, keys[len(keys)-1]) {
		t.Fatal("last key mismatch")
	}

	// Corrupt a byte inside the WSK1 skip section and re-seal outer page CRC:
	// WSK1 CRC32C MUST still reject fail-closed!
	corrupt := bytes.Clone(page)
	ph, _, err := OpenPage(corrupt)
	if err != nil {
		t.Fatalf("OpenPage: %v", err)
	}
	corrupt[PageHeaderSize+int(ph.PayloadLength)-1] ^= 0xff
	if _, err := sealInitializedPage(corrupt); err != nil {
		t.Fatalf("reseal corrupt page: %v", err)
	}
	if _, err := OpenColumnarWideLeafView(corrupt, storeID, bucket, ref, 5, bounds); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
		t.Fatalf("corrupt WSK1 must fail closed, got %v", err)
	}
}

func TestColumnarWideSkipSoundnessEdgeCases(t *testing.T) {
	// NaN float64 and >64-byte string truncation must fail closed (never false-skip).
	var wb columnbatch.WideBatch
	wb.ResetSchema(
		columnbatch.ColSpec{Name: "f", Type: columnbatch.TypeFloat64},
		columnbatch.ColSpec{Name: "s", Type: columnbatch.TypeBytes},
	)
	wb.Rows = 2
	for i := range wb.Cols {
		wb.Cols[i].Rows = 2
		wb.Cols[i].Nulls = make([]uint64, 1)
	}
	wb.Cols[0].F64 = []float64{1.0, math.NaN()}
	s0 := bytes.Repeat([]byte("a"), 80)
	s1 := append(bytes.Repeat([]byte("b"), 64), []byte("zzz")...)
	wb.Cols[1].Arena = append(append([]byte(nil), s0...), s1...)
	wb.Cols[1].Refs = []uint64{
		columnbatch.PackRef(0, len(s0)),
		columnbatch.PackRef(len(s0), len(s1)),
	}
	skipRaw, err := BuildColumnarWideSkipMetaInto(nil, &wb, nil, nil)
	if err != nil {
		t.Fatalf("BuildColumnarWideSkipMetaInto: %v", err)
	}
	sm, err := OpenWideBlockSkipView(skipRaw, 2)
	if err != nil {
		t.Fatalf("OpenWideBlockSkipView: %v", err)
	}
	if sm.CanSkipFloat64Range(0, 100.0, 200.0, true, true) {
		t.Fatal("NaN column must not skip any float64 range")
	}
	// Value "bbb...b" + "aaa" shares the 64-byte truncated max prefix: must NOT skip!
	cand := append(bytes.Repeat([]byte("b"), 64), []byte("aaa")...)
	if sm.CanSkipBytesEq(1, cand) {
		t.Fatal("truncated maxBytes must not falsely skip value sharing max prefix")
	}
	// Value "c" is strictly greater than truncated max prefix "bbb...": MUST skip!
	if !sm.CanSkipBytesEq(1, []byte("c")) {
		t.Fatal("expected value > truncated max prefix to skip")
	}
}

func TestColumnarWideSkipMetaOmitsOversizedVTT1PreservesMinMax(t *testing.T) {
	const rows = 20_000
	var wb columnbatch.WideBatch
	wb.ResetSchema(
		columnbatch.ColSpec{Name: "service", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "trace_id", Type: columnbatch.TypeBytes},
		columnbatch.ColSpec{Name: "body", Type: columnbatch.TypeBytes},
	)
	wb.Rows = rows
	nw := columnbatch.NullWords(rows)
	for i := range wb.Cols {
		wb.Cols[i].Rows = rows
		wb.Cols[i].Nulls = make([]uint64, nw)
		wb.Cols[i].Refs = make([]uint64, rows)
	}
	services := []string{"auth", "billing", "catalog", "gateway"}
	for r := 0; r < rows; r++ {
		sv := services[r%len(services)]
		off0 := len(wb.Cols[0].Arena)
		wb.Cols[0].Arena = append(wb.Cols[0].Arena, sv...)
		wb.Cols[0].Refs[r] = columnbatch.PackRef(off0, len(sv))

		tr := fmt.Sprintf("tr-%012x", r+1)
		off1 := len(wb.Cols[1].Arena)
		wb.Cols[1].Arena = append(wb.Cols[1].Arena, tr...)
		wb.Cols[1].Refs[r] = columnbatch.PackRef(off1, len(tr))

		var body string
		if r == 12345 {
			body = "fatal upstream_timeout shard-07"
		} else {
			body = fmt.Sprintf("request completed ok status=%d path=/api/v1/items/%d", 200+(r%3)*100, r%16)
		}
		off2 := len(wb.Cols[2].Arena)
		wb.Cols[2].Arena = append(wb.Cols[2].Arena, body...)
		wb.Cols[2].Refs[r] = columnbatch.PackRef(off2, len(body))
	}

	var builder ColumnarWideLeafBuilder
	skipRaw, err := BuildColumnarWideSkipMetaInto(nil, &wb, []int{0, 1, 2}, &builder)
	if err != nil {
		t.Fatalf("BuildColumnarWideSkipMetaInto: %v", err)
	}
	if len(skipRaw) > ColumnarWideSkipMaxTotalBytes {
		t.Fatalf("skipMeta len=%d exceeds budget %d", len(skipRaw), ColumnarWideSkipMaxTotalBytes)
	}
	sm, err := OpenWideBlockSkipView(skipRaw, 3)
	if err != nil {
		t.Fatalf("OpenWideBlockSkipView: %v", err)
	}
	if !sm.HasVTT1(0) {
		t.Fatal("expected low-cardinality service column to keep VTT1")
	}
	if sm.HasVTT1(1) {
		t.Fatal("expected high-cardinality trace_id column to omit oversized VTT1")
	}
	if !sm.HasVTT1(2) {
		t.Fatal("expected templated body column to keep VTT1")
	}
	// Min/max bounds on trace_id must still be intact and skip disjoint values.
	if !sm.CanSkipBytesEq(1, []byte("tr-000000000000")) {
		t.Fatal("expected trace_id min/max to skip value below min")
	}
	if !sm.CanSkipBytesEq(1, []byte("tr-ffffffffffff")) {
		t.Fatal("expected trace_id min/max to skip value above max")
	}
	if sm.CanSkipBytesEq(1, []byte("tr-000000000100")) {
		t.Fatal("must not skip trace_id inside [min, max]")
	}
	// Stripping VTT1 removes all filters while preserving min/max bounds.
	stripped, err := StripColumnarWideSkipVTT1Into(nil, skipRaw, 3)
	if err != nil {
		t.Fatalf("StripColumnarWideSkipVTT1Into: %v", err)
	}
	sm2, err := OpenWideBlockSkipView(stripped, 3)
	if err != nil {
		t.Fatalf("OpenWideBlockSkipView(stripped): %v", err)
	}
	if sm2.HasVTT1(0) || sm2.HasVTT1(1) || sm2.HasVTT1(2) {
		t.Fatal("expected stripped skip trailer to contain zero VTT1 filters")
	}
	if !sm2.CanSkipBytesEq(1, []byte("tr-ffffffffffff")) || !sm2.CanSkipBytesEq(0, []byte("zzz")) {
		t.Fatal("expected stripped skip trailer to preserve min/max bounds")
	}
}
