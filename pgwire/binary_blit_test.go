package pgwire

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/thesyncim/vibeexpr/pginput"
)

// appendTextDataRowsRef encodes cols as PostgreSQL text DataRow messages
// (formatCode=0) using strconv/hex for direct benchmark comparison against
// BlitBinaryDataRowsInto.
func appendTextDataRowsRef(dst []byte, cols []BlitColumn, nRows int) ([]byte, error) {
	width := len(cols)
	var uuidHex [36]byte
	uuidHex[8], uuidHex[13], uuidHex[18], uuidHex[23] = '-', '-', '-', '-'
	for r := range nRows {
		start := len(dst)
		dst = append(dst, msgDataRow, 0, 0, 0, 0, byte(width>>8), byte(width))
		for c := range cols {
			col := &cols[c]
			if isNullAt(col.Nulls, r) {
				dst = append(dst, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			switch col.Kind {
			case BlitInt32:
				var v int32
				if col.Raw != nil {
					v = int32(binary.LittleEndian.Uint32(col.Raw[r*4:]))
				} else {
					v = col.Int32[r]
				}
				dst = strconv.AppendInt(dst, int64(v), 10)
			case BlitInt64:
				var v int64
				if col.Raw != nil {
					v = int64(binary.LittleEndian.Uint64(col.Raw[r*8:]))
				} else {
					v = col.Int64[r]
				}
				dst = strconv.AppendInt(dst, v, 10)
			case BlitFloat64:
				var v float64
				if col.Raw != nil {
					v = math.Float64frombits(binary.LittleEndian.Uint64(col.Raw[r*8:]))
				} else {
					v = col.Float64[r]
				}
				dst = pginput.AppendFloat8(dst, v)
			case BlitUUID:
				u := col.UUIDData[r*16 : r*16+16]
				hex.Encode(uuidHex[0:8], u[0:4])
				hex.Encode(uuidHex[9:13], u[4:6])
				hex.Encode(uuidHex[14:18], u[6:8])
				hex.Encode(uuidHex[19:23], u[8:10])
				hex.Encode(uuidHex[24:36], u[10:16])
				dst = append(dst, uuidHex[:]...)
			case BlitText:
				lo, hi := col.TextOffsets[r], col.TextOffsets[r+1]
				dst = append(dst, col.TextData[lo:hi]...)
			}
			binary.BigEndian.PutUint32(dst[at:at+4], uint32(len(dst)-at-4))
		}
		binary.BigEndian.PutUint32(dst[start+1:start+5], uint32(len(dst)-start-1))
	}
	return dst, nil
}

func buildBlitTestDataset(n int, withNulls bool) ([]BlitColumn, []BlitColumn) {
	i32 := make([]int32, n)
	i32Raw := make([]byte, n*4)
	i64 := make([]int64, n)
	i64Raw := make([]byte, n*8)
	f64 := make([]float64, n)
	f64Raw := make([]byte, n*8)
	uuids := make([]byte, n*16)
	var textData []byte
	textOffsets := make([]uint32, n+1)
	var nulls []byte
	if withNulls {
		nulls = make([]byte, (n+7)>>3)
	}

	specialFloats := []float64{
		0,
		math.Copysign(0, -1),
		math.NaN(),
		math.Inf(1),
		math.Inf(-1),
		math.SmallestNonzeroFloat64,
		-12345.6789012345,
		3.141592653589793,
	}

	for r := range n {
		switch r {
		case 0:
			i32[r] = math.MinInt32
			i64[r] = math.MinInt64
		case 1:
			i32[r] = math.MaxInt32
			i64[r] = math.MaxInt64
		case 2:
			i32[r] = -42
			i64[r] = -9876543210123
		default:
			i32[r] = int32(r*37 - 500)
			i64[r] = int64(r)*1_000_003 - 500_000
		}
		binary.LittleEndian.PutUint32(i32Raw[r*4:], uint32(i32[r]))
		binary.LittleEndian.PutUint64(i64Raw[r*8:], uint64(i64[r]))
		fv := specialFloats[r%len(specialFloats)]
		f64[r] = fv
		binary.LittleEndian.PutUint64(f64Raw[r*8:], math.Float64bits(fv))
		for k := range 16 {
			uuids[r*16+k] = byte(r*17 + k)
		}
		textOffsets[r] = uint32(len(textData))
		switch r % 5 {
		case 0:
			// empty text
		case 1:
			textData = append(textData, "café-naïve"...)
		default:
			textData = append(textData, fmt.Sprintf("row-%04d-payload", r)...)
		}
		if withNulls && (r == 0 || r == 5 || r == n-1 || r%7 == 0) {
			nulls[r>>3] |= 1 << (uint(r) & 7)
		}
	}
	textOffsets[n] = uint32(len(textData))

	typedCols := []BlitColumn{
		{Kind: BlitInt32, Int32: i32, Nulls: nulls},
		{Kind: BlitInt64, Int64: i64, Nulls: nulls},
		{Kind: BlitFloat64, Float64: f64, Nulls: nulls},
		{Kind: BlitUUID, UUIDData: uuids, Nulls: nulls},
		{Kind: BlitText, TextData: textData, TextOffsets: textOffsets, Nulls: nulls},
	}
	rawCols := []BlitColumn{
		{Kind: BlitInt32, Raw: i32Raw, Nulls: nulls},
		{Kind: BlitInt64, Raw: i64Raw, Nulls: nulls},
		{Kind: BlitFloat64, Raw: f64Raw, Nulls: nulls},
		{Kind: BlitUUID, UUIDData: uuids, Nulls: nulls},
		{Kind: BlitText, TextData: textData, TextOffsets: textOffsets, Nulls: nulls},
	}
	return typedCols, rawCols
}

func refEncodeBinaryDataRows(t *testing.T, cols []BlitColumn, nRows int) []byte {
	t.Helper()
	var want []byte
	for r := range nRows {
		start := len(want)
		want = append(want, msgDataRow, 0, 0, 0, 0, byte(len(cols)>>8), byte(len(cols)))
		for c := range cols {
			col := &cols[c]
			if isNullAt(col.Nulls, r) {
				want = append(want, 0xff, 0xff, 0xff, 0xff)
				continue
			}
			switch col.Kind {
			case BlitInt32:
				want = binary.BigEndian.AppendUint32(want, 4)
				want = binary.BigEndian.AppendUint32(want, uint32(col.Int32[r]))
			case BlitInt64:
				want = binary.BigEndian.AppendUint32(want, 8)
				want = binary.BigEndian.AppendUint64(want, uint64(col.Int64[r]))
			case BlitFloat64:
				want = binary.BigEndian.AppendUint32(want, 8)
				want = binary.BigEndian.AppendUint64(want, math.Float64bits(col.Float64[r]))
			case BlitUUID:
				want = binary.BigEndian.AppendUint32(want, 16)
				want = append(want, col.UUIDData[r*16:r*16+16]...)
			case BlitText:
				lo, hi := col.TextOffsets[r], col.TextOffsets[r+1]
				want = binary.BigEndian.AppendUint32(want, hi-lo)
				want = append(want, col.TextData[lo:hi]...)
			}
		}
		binary.BigEndian.PutUint32(want[start+1:start+5], uint32(len(want)-start-1))
	}
	return want
}

func TestSOTABinaryBlitParity(t *testing.T) {
	for _, n := range []int{0, 1, 2, 3, 4, 7, 8, 15, 16, 17, 65} {
		for _, withNulls := range []bool{false, true} {
			typedCols, rawCols := buildBlitTestDataset(n, withNulls)
			want := refEncodeBinaryDataRows(t, typedCols, n)

			gotTyped, err := BlitBinaryDataRowsInto(nil, typedCols, n)
			if err != nil {
				t.Fatalf("n=%d nulls=%v typed: %v", n, withNulls, err)
			}
			if !bytes.Equal(gotTyped, want) {
				t.Fatalf("n=%d nulls=%v typed mismatch", n, withNulls)
			}

			gotRaw, err := BlitBinaryDataRowsInto(nil, rawCols, n)
			if err != nil {
				t.Fatalf("n=%d nulls=%v raw: %v", n, withNulls, err)
			}
			if !bytes.Equal(gotRaw, want) {
				t.Fatalf("n=%d nulls=%v raw mismatch", n, withNulls)
			}

			// Fixed-only zero-NULL fast path (multi-column and single-column).
			if !withNulls {
				fixedTyped := typedCols[:4]
				fixedRaw := rawCols[:4]
				wantFixed := refEncodeBinaryDataRows(t, fixedTyped, n)
				gotFT, err := BlitBinaryDataRowsInto(nil, fixedTyped, n)
				if err != nil || !bytes.Equal(gotFT, wantFixed) {
					t.Fatalf("n=%d fixed typed mismatch err=%v", n, err)
				}
				gotFR, err := BlitBinaryDataRowsInto(nil, fixedRaw, n)
				if err != nil || !bytes.Equal(gotFR, wantFixed) {
					t.Fatalf("n=%d fixed raw mismatch err=%v", n, err)
				}
				for _, idx := range []int{0, 1, 2} {
					wantOne := refEncodeBinaryDataRows(t, typedCols[idx:idx+1], n)
					gotOne, err := BlitBinaryDataRowsInto(nil, rawCols[idx:idx+1], n)
					if err != nil || !bytes.Equal(gotOne, wantOne) {
						t.Fatalf("n=%d single col %d mismatch err=%v", n, idx, err)
					}
				}
			}

			// Direct SIMD byte-swap & field-frame helpers.
			if n > 0 {
				got32, err := BlitSwapInt32LEToBEInto(nil, rawCols[0].Raw, n)
				if err != nil {
					t.Fatalf("swap32 n=%d: %v", n, err)
				}
				got64, err := BlitSwapInt64LEToBEInto(nil, rawCols[1].Raw, n)
				if err != nil {
					t.Fatalf("swap64 n=%d: %v", n, err)
				}
				gotF32, err := BlitFrameInt32LEInto(nil, rawCols[0].Raw, n)
				if err != nil {
					t.Fatalf("frame32 n=%d: %v", n, err)
				}
				gotF64, err := BlitFrameInt64LEInto(nil, rawCols[1].Raw, n)
				if err != nil {
					t.Fatalf("frame64 n=%d: %v", n, err)
				}
				for r := range n {
					if binary.BigEndian.Uint32(got32[r*4:]) != uint32(typedCols[0].Int32[r]) {
						t.Fatalf("swap32 mismatch n=%d r=%d", n, r)
					}
					if binary.BigEndian.Uint64(got64[r*8:]) != uint64(typedCols[1].Int64[r]) {
						t.Fatalf("swap64 mismatch n=%d r=%d", n, r)
					}
					if binary.BigEndian.Uint32(gotF32[r*8:]) != 4 || binary.BigEndian.Uint32(gotF32[r*8+4:]) != uint32(typedCols[0].Int32[r]) {
						t.Fatalf("frame32 mismatch n=%d r=%d", n, r)
					}
					if binary.BigEndian.Uint32(gotF64[r*12:]) != 8 || binary.BigEndian.Uint64(gotF64[r*12+4:]) != uint64(typedCols[1].Int64[r]) {
						t.Fatalf("frame64 mismatch n=%d r=%d", n, r)
					}
				}
			}
		}
	}
}

func TestSOTABinaryBlitFailClosed(t *testing.T) {
	if _, err := BlitBinaryDataRowsInto(nil, []BlitColumn{{Kind: 99}}, 1); err != errBlitInvalidKind {
		t.Fatalf("want errBlitInvalidKind, got %v", err)
	}
	if _, err := BlitBinaryDataRowsInto(nil, []BlitColumn{{Kind: BlitInt32, Int32: make([]int32, 2)}}, 3); err != errBlitShortColumn {
		t.Fatalf("want errBlitShortColumn, got %v", err)
	}
	if _, err := BlitBinaryDataRowsInto(nil, []BlitColumn{{Kind: BlitInt32, Int32: make([]int32, 9), Nulls: make([]byte, 1)}}, 9); err != errBlitShortNulls {
		t.Fatalf("want errBlitShortNulls, got %v", err)
	}
	if _, err := BlitBinaryDataRowsInto(nil, []BlitColumn{{Kind: BlitText, TextData: []byte("abc"), TextOffsets: []uint32{0, 2, 1}}}, 2); err != errBlitInvalidOffsets {
		t.Fatalf("want errBlitInvalidOffsets (non-monotonic), got %v", err)
	}
	if _, err := BlitBinaryDataRowsInto(nil, []BlitColumn{{Kind: BlitText, TextData: []byte("abc"), TextOffsets: []uint32{0, 4}}}, 1); err != errBlitInvalidOffsets {
		t.Fatalf("want errBlitInvalidOffsets (oob), got %v", err)
	}
	if _, err := BlitBinaryDataRowsInto(nil, make([]BlitColumn, maxResultColumns+1), 1); err == nil {
		t.Fatal("expected error for too many columns")
	}
	if _, err := BlitSwapInt32LEToBEInto(nil, []byte{1, 2, 3}, 1); err != errBlitShortColumn {
		t.Fatalf("want errBlitShortColumn for swap32, got %v", err)
	}
	if _, err := BlitFrameInt64LEInto(nil, []byte{1, 2, 3, 4}, 1); err != errBlitShortColumn {
		t.Fatalf("want errBlitShortColumn for frame64, got %v", err)
	}
}

func TestSOTABinaryBlitZeroAllocs(t *testing.T) {
	const n = 256
	typedCols, rawCols := buildBlitTestDataset(n, true)
	fixedTyped, fixedRaw := buildBlitTestDataset(n, false)
	dst := make([]byte, 0, 64<<10)

	check := func(name string, fn func()) {
		t.Helper()
		for range 3 {
			fn()
		}
		if a := testing.AllocsPerRun(50, fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", name, a)
		}
	}
	check("mixed_typed_nulls", func() {
		var err error
		if dst, err = BlitBinaryDataRowsInto(dst[:0], typedCols, n); err != nil {
			t.Fatal(err)
		}
	})
	check("mixed_raw_nulls", func() {
		var err error
		if dst, err = BlitBinaryDataRowsInto(dst[:0], rawCols, n); err != nil {
			t.Fatal(err)
		}
	})
	check("fixed_nonull", func() {
		var err error
		if dst, err = BlitBinaryDataRowsInto(dst[:0], fixedTyped[:4], n); err != nil {
			t.Fatal(err)
		}
	})
	check("single_int32_raw", func() {
		var err error
		if dst, err = BlitBinaryDataRowsInto(dst[:0], fixedRaw[0:1], n); err != nil {
			t.Fatal(err)
		}
	})
	check("swap_int32_simd", func() {
		var err error
		if dst, err = BlitSwapInt32LEToBEInto(dst[:0], fixedRaw[0].Raw, n); err != nil {
			t.Fatal(err)
		}
	})
	check("swap_int64_simd", func() {
		var err error
		if dst, err = BlitSwapInt64LEToBEInto(dst[:0], fixedRaw[1].Raw, n); err != nil {
			t.Fatal(err)
		}
	})
	check("frame_int32_simd", func() {
		var err error
		if dst, err = BlitFrameInt32LEInto(dst[:0], fixedRaw[0].Raw, n); err != nil {
			t.Fatal(err)
		}
	})
	check("frame_int64_simd", func() {
		var err error
		if dst, err = BlitFrameInt64LEInto(dst[:0], fixedRaw[1].Raw, n); err != nil {
			t.Fatal(err)
		}
	})
}

func BenchmarkSOTABinaryBlit(b *testing.B) {
	const n = 1000
	fixedCols, rawCols := buildBlitTestDataset(n, false)
	mixedCols, _ := buildBlitTestDataset(n, true)
	dst := make([]byte, 0, 256<<10)

	b.Run("fixed_4col/binary_blit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = BlitBinaryDataRowsInto(dst[:0], fixedCols[:4], n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("fixed_4col/text_strconv", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = appendTextDataRowsRef(dst[:0], fixedCols[:4], n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("mixed_5col_nulls/binary_blit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = BlitBinaryDataRowsInto(dst[:0], mixedCols, n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("mixed_5col_nulls/text_strconv", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = appendTextDataRowsRef(dst[:0], mixedCols, n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("swap_int32_1000", func(b *testing.B) {
		b.SetBytes(int64(n * 4))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = BlitSwapInt32LEToBEInto(dst[:0], rawCols[0].Raw, n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("swap_int64_1000", func(b *testing.B) {
		b.SetBytes(int64(n * 8))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = BlitSwapInt64LEToBEInto(dst[:0], rawCols[1].Raw, n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("frame_int32_1000", func(b *testing.B) {
		b.SetBytes(int64(n * 8))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = BlitFrameInt32LEInto(dst[:0], rawCols[0].Raw, n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("frame_int64_1000", func(b *testing.B) {
		b.SetBytes(int64(n * 12))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, err = BlitFrameInt64LEInto(dst[:0], rawCols[1].Raw, n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
