package codec

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func assertUnifiedEqual(t *testing.T, want []UnifiedColumn, got *UnifiedDecoded) {
	t.Helper()
	if got.Cols != len(want) {
		t.Fatalf("cols mismatch: got %d want %d", got.Cols, len(want))
	}
	for ci, w := range want {
		if got.Kinds[ci] != w.Kind {
			t.Fatalf("col %d kind mismatch: got %d want %d", ci, got.Kinds[ci], w.Kind)
		}
		if len(w.Nulls) > 0 {
			if !got.HasNulls[ci] || !bytes.Equal(got.NullsData[ci], w.Nulls) {
				t.Fatalf("col %d nulls mismatch", ci)
			}
		} else if got.HasNulls[ci] {
			t.Fatalf("col %d unexpected nulls", ci)
		}
		switch w.Kind {
		case UnifiedInt64:
			for r := range w.Ints {
				if len(w.Nulls) > 0 && (w.Nulls[r>>3]&(1<<uint(r&7))) != 0 {
					continue
				}
				if got.IntsData[ci][r] != w.Ints[r] {
					t.Fatalf("col %d row %d int got %d want %d", ci, r, got.IntsData[ci][r], w.Ints[r])
				}
			}
		case UnifiedFloat64:
			for r := range w.Floats {
				if math.Float64bits(got.FltData[ci][r]) != math.Float64bits(w.Floats[r]) {
					t.Fatalf("col %d row %d float got %x want %x", ci, r, math.Float64bits(got.FltData[ci][r]), math.Float64bits(w.Floats[r]))
				}
			}
		case UnifiedBytes:
			for r := range w.Bytes {
				if len(w.Nulls) > 0 && (w.Nulls[r>>3]&(1<<uint(r&7))) != 0 {
					continue
				}
				if !bytes.Equal(got.BytesData[ci][r], w.Bytes[r]) {
					t.Fatalf("col %d row %d bytes got %q want %q", ci, r, got.BytesData[ci][r], w.Bytes[r])
				}
			}
		}
	}
}

func TestUnifiedTableCodecRacesCTR1AndXCR1(t *testing.T) {
	const rows = 4096
	// Case 1: FD-heavy int+bytes table (eligible for both CTR1 and XCR1).
	city := make([][]byte, rows)
	country := make([][]byte, rows)
	tz := make([][]byte, rows)
	code := make([]int64, rows)
	derived := make([]int64, rows)
	type g struct {
		c, co, tz []byte
		id        int64
	}
	gs := []g{
		{[]byte("San Francisco"), []byte("US"), []byte("America/Los_Angeles"), 1},
		{[]byte("New York"), []byte("US"), []byte("America/New_York"), 2},
		{[]byte("Paris"), []byte("FR"), []byte("Europe/Paris"), 3},
		{[]byte("Berlin"), []byte("DE"), []byte("Europe/Berlin"), 4},
		{[]byte("Tokyo"), []byte("JP"), []byte("Asia/Tokyo"), 5},
	}
	for i := range rows {
		x := gs[i%len(gs)]
		city[i], country[i], tz[i] = x.c, x.co, x.tz
		code[i] = x.id
		derived[i] = x.id * 100
		if i%137 == 0 {
			tz[i] = []byte("UTC")
		}
	}
	cols := []UnifiedColumn{
		{Kind: UnifiedBytes, Bytes: city},
		{Kind: UnifiedBytes, Bytes: country},
		{Kind: UnifiedBytes, Bytes: tz},
		{Kind: UnifiedInt64, Ints: code},
		{Kind: UnifiedInt64, Ints: derived},
	}
	var sc UnifiedTableScratch
	frame, st, err := EncodeUnifiedTableInto(nil, cols, &sc)
	if err != nil {
		t.Fatalf("EncodeUnifiedTableInto: %v", err)
	}
	if st.CTR1Bytes == 0 || st.XCR1Bytes == 0 {
		t.Fatalf("expected both backends eligible: %+v", st)
	}
	wantMin := min(st.CTR1Bytes, st.XCR1Bytes, st.RawBytes)
	if st.EncBytes != wantMin+uctHeaderLen+frameCRCLen {
		t.Fatalf("did not select smallest backend: got %+v", st)
	}
	var dec UnifiedDecoded
	if err := DecodeUnifiedTableInto(&dec, frame, &sc); err != nil {
		t.Fatalf("DecodeUnifiedTableInto: %v", err)
	}
	assertUnifiedEqual(t, cols, &dec)

	// Warm zero-alloc decode gate.
	if a := testing.AllocsPerRun(50, func() {
		if e := DecodeUnifiedTableInto(&dec, frame, &sc); e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("warm DecodeUnifiedTableInto (backend=%d) allocated %.2f allocs/run, want 0", st.Backend, a)
	}

	// Case 2: Float64 table with special bit patterns (-0.0, NaN payload, ±Inf, subnormal) -> CTR1.
	flts := make([]float64, rows)
	for i := range rows {
		switch i {
		case 0:
			flts[i] = math.Copysign(0, -1)
		case 7:
			flts[i] = math.Float64frombits(0x7ff8000000004321)
		case 13:
			flts[i] = math.Inf(1)
		case 29:
			flts[i] = math.Inf(-1)
		case 53:
			flts[i] = math.SmallestNonzeroFloat64
		default:
			flts[i] = math.Round(float64(i%500)*1.25*100) / 100
		}
	}
	fltCols := []UnifiedColumn{
		{Kind: UnifiedInt64, Ints: code},
		{Kind: UnifiedFloat64, Floats: flts},
		{Kind: UnifiedBytes, Bytes: city},
	}
	fltFrame, fltSt, err := EncodeUnifiedTableInto(nil, fltCols, &sc)
	if err != nil {
		t.Fatalf("float encode: %v", err)
	}
	if fltSt.XCR1Bytes != 0 || fltSt.Backend != UnifiedBackendCTR1 {
		t.Fatalf("expected CTR1 for float table, got %+v", fltSt)
	}
	if err := DecodeUnifiedTableInto(&dec, fltFrame, &sc); err != nil {
		t.Fatalf("float decode: %v", err)
	}
	assertUnifiedEqual(t, fltCols, &dec)
	if a := testing.AllocsPerRun(50, func() {
		if e := DecodeUnifiedTableInto(&dec, fltFrame, &sc); e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("warm DecodeUnifiedTableInto (CTR1 float) allocated %.2f allocs/run, want 0", a)
	}

	// Case 3: Nullable columns -> XCR1.
	nulls := make([]byte, (rows+7)>>3)
	for i := 0; i < rows; i += 19 {
		nulls[i>>3] |= 1 << uint(i&7)
	}
	nullCols := []UnifiedColumn{
		{Kind: UnifiedBytes, Bytes: city, Nulls: nulls},
		{Kind: UnifiedInt64, Ints: code, Nulls: nulls},
	}
	nullFrame, nullSt, err := EncodeUnifiedTableInto(nil, nullCols, &sc)
	if err != nil {
		t.Fatalf("null encode: %v", err)
	}
	if nullSt.CTR1Bytes != 0 || nullSt.Backend != UnifiedBackendXCR1 {
		t.Fatalf("expected XCR1 for nullable table, got %+v", nullSt)
	}
	if err := DecodeUnifiedTableInto(&dec, nullFrame, &sc); err != nil {
		t.Fatalf("null decode: %v", err)
	}
	assertUnifiedEqual(t, nullCols, &dec)
	if a := testing.AllocsPerRun(50, func() {
		if e := DecodeUnifiedTableInto(&dec, nullFrame, &sc); e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("warm DecodeUnifiedTableInto (XCR1 nulls) allocated %.2f allocs/run, want 0", a)
	}

	// Fail-closed corruption checks.
	checkBad := func(name string, mut []byte) {
		t.Helper()
		var d UnifiedDecoded
		if err := DecodeUnifiedTableInto(&d, mut, &sc); err == nil {
			t.Fatalf("%s: expected error, got nil", name)
		}
	}
	badMagic := bytes.Clone(frame)
	badMagic[0] = 'Z'
	checkBad("bad magic", badMagic)

	badVer := bytes.Clone(frame)
	badVer[4] = 99
	checkBad("bad version", badVer)

	badFlags := bytes.Clone(frame)
	badFlags[6] = 1
	binary.LittleEndian.PutUint32(badFlags[16:20], crc32c.Checksum(badFlags[0:16]))
	checkBad("bad flags", badFlags)

	badBackend := bytes.Clone(frame)
	badBackend[5] = 7
	binary.LittleEndian.PutUint32(badBackend[16:20], crc32c.Checksum(badBackend[0:16]))
	checkBad("bad backend", badBackend)

	checkBad("truncated", frame[:len(frame)-1])
	checkBad("trailing byte", append(bytes.Clone(frame), 0))

	flipped := bytes.Clone(frame)
	flipped[len(flipped)/2] ^= 0x40
	checkBad("body CRC flip", flipped)

	t.Logf("UCT1 case1 (backend=%d): raw=%d ctr1=%d xcr1=%d enc=%d", st.Backend, st.RawBytes, st.CTR1Bytes, st.XCR1Bytes, st.EncBytes)
	t.Logf("UCT1 case2 (float CTR1): raw=%d enc=%d (%.2fx)", fltSt.RawBytes, fltSt.EncBytes, float64(fltSt.RawBytes)/float64(fltSt.EncBytes))
	t.Logf("UCT1 case3 (nulls XCR1): raw=%d enc=%d (%.2fx)", nullSt.RawBytes, nullSt.EncBytes, float64(nullSt.RawBytes)/float64(nullSt.EncBytes))
}

func TestUnifiedTableEncodeZeroAllocAndByteParity(t *testing.T) {
	const n = 512
	k := make([]int64, n)
	v := make([]int64, n)
	txt := make([][]byte, n)
	samples := [][]byte{
		[]byte("POST /v1/orders/10042/item/3?region=us-east"),
		[]byte("GET /v1/orders/20099/item/7?region=eu-west"),
		[]byte("POST /v1/orders/30155/item/12?region=ap-south"),
	}
	for i := range n {
		k[i] = int64(i * 3)
		v[i] = int64((i % 16) * 100)
		txt[i] = samples[i%len(samples)]
	}

	// Byte-for-byte parity between fresh and scratch-reusing CTR1 & GSH1 encoders.
	treeCols := []TreeColumn{
		{Kind: TreeInt64, Ints: k},
		{Kind: TreeInt64, Ints: v},
		{Kind: TreeBytes, Bytes: txt},
	}
	refTree, _, err := EncodeTreeInto(nil, treeCols)
	if err != nil {
		t.Fatal(err)
	}
	var treeSc TreeEncodeScratch
	gotTree, _, err := EncodeTreeWithScratchInto(nil, treeCols, &treeSc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(refTree, gotTree) {
		t.Fatalf("CTR1 byte mismatch: ref=%d B got=%d B", len(refTree), len(gotTree))
	}

	refShred := MarshalShredInto(nil, txt)
	var shredSc ShredEncodeScratch
	gotShred := MarshalShredWithScratchInto(nil, txt, &shredSc)
	if !bytes.Equal(refShred, gotShred) {
		t.Fatalf("GSH1 byte mismatch: ref=%d B got=%d B", len(refShred), len(gotShred))
	}

	// Strict warm 0.00 allocs/run on EncodeUnifiedTableInto (CTR1 int64 + bytes).
	cols := []UnifiedColumn{
		{Kind: UnifiedInt64, Ints: k},
		{Kind: UnifiedInt64, Ints: v},
		{Kind: UnifiedBytes, Bytes: txt},
	}
	var sc UnifiedTableScratch
	var dst []byte
	dst, _, err = EncodeUnifiedTableInto(dst[:0], cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	// Warm once more for all scratch slices.
	dst, _, err = EncodeUnifiedTableInto(dst[:0], cols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(50, func() {
		var e error
		dst, _, e = EncodeUnifiedTableInto(dst[:0], cols, &sc)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("warm EncodeUnifiedTableInto (CTR1 int64+bytes) allocated %.2f allocs/run, want 0", a)
	}

	// Strict warm 0.00 allocs/run on EncodeUnifiedTableInto (XCR1 nullable int64).
	nulls := make([]byte, (n+7)/8)
	nulls[0] = 0x15
	nullCols := []UnifiedColumn{
		{Kind: UnifiedInt64, Ints: k, Nulls: nulls},
		{Kind: UnifiedInt64, Ints: v},
	}
	dst, _, err = EncodeUnifiedTableInto(dst[:0], nullCols, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(50, func() {
		var e error
		dst, _, e = EncodeUnifiedTableInto(dst[:0], nullCols, &sc)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("warm EncodeUnifiedTableInto (XCR1 nulls) allocated %.2f allocs/run, want 0", a)
	}
}
