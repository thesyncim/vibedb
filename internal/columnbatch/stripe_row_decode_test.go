package columnbatch

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func inspectStripeColEncodings(t *testing.T, src []byte) []Encoding {
	t.Helper()
	numCols := int(binary.LittleEndian.Uint16(src[6:8]))
	pos := stripeHeaderSize
	encs := make([]Encoding, numCols)
	for i := range numCols {
		nameLen := int(binary.LittleEndian.Uint16(src[pos : pos+2]))
		pos += 2 + nameLen
		encs[i] = Encoding(src[pos+1])
		payloadLen := int(binary.LittleEndian.Uint32(src[pos+4 : pos+8]))
		pos += 8 + payloadLen
	}
	return encs
}

func assertSingleRowBatchEqual(t *testing.T, got, want *Batch, row int) {
	t.Helper()
	if got.Rows != 1 || want.Rows != 1 {
		t.Fatalf("row %d: Rows got=%d want=%d", row, got.Rows, want.Rows)
	}
	if got.HasSel != want.HasSel || len(got.Sel) != len(want.Sel) {
		t.Fatalf("row %d: sel mismatch got=(%v,%d) want=(%v,%d)", row, got.HasSel, len(got.Sel), want.HasSel, len(want.Sel))
	}
	if len(got.Cols) != len(want.Cols) {
		t.Fatalf("row %d: Cols len got=%d want=%d", row, len(got.Cols), len(want.Cols))
	}
	for i := range want.Cols {
		gc := &got.Cols[i]
		wc := &want.Cols[i]
		if gc.Name != wc.Name || gc.Type != wc.Type || gc.Scale != wc.Scale || gc.Rows != 1 || wc.Rows != 1 {
			t.Fatalf("row %d col %d meta mismatch: got=(%q,%v,%d,%d) want=(%q,%v,%d,%d)",
				row, i, gc.Name, gc.Type, gc.Scale, gc.Rows, wc.Name, wc.Type, wc.Scale, wc.Rows)
		}
		if gc.HasNulls() != wc.HasNulls() || gc.IsNull(0) != wc.IsNull(0) {
			t.Fatalf("row %d col %d (%s) null mismatch: got=(%v,%v) want=(%v,%v)",
				row, i, wc.Name, gc.HasNulls(), gc.IsNull(0), wc.HasNulls(), wc.IsNull(0))
		}
		if wc.IsNull(0) {
			continue
		}
		switch wc.Type {
		case TypeInt64, TypeDecimal:
			if gc.Int64(0) != wc.Int64(0) {
				t.Fatalf("row %d col %d (%s) int64 got=%d want=%d", row, i, wc.Name, gc.Int64(0), wc.Int64(0))
			}
		case TypeFloat64:
			if math.Float64bits(gc.Float64(0)) != math.Float64bits(wc.Float64(0)) {
				t.Fatalf("row %d col %d (%s) float64 bits got=%x want=%x",
					row, i, wc.Name, math.Float64bits(gc.Float64(0)), math.Float64bits(wc.Float64(0)))
			}
		case TypeBool:
			if gc.Bool(0) != wc.Bool(0) {
				t.Fatalf("row %d col %d (%s) bool got=%v want=%v", row, i, wc.Name, gc.Bool(0), wc.Bool(0))
			}
		case TypeBytes:
			if !bytes.Equal(gc.Bytes(0), wc.Bytes(0)) {
				t.Fatalf("row %d col %d (%s) bytes got=%q want=%q", row, i, wc.Name, gc.Bytes(0), wc.Bytes(0))
			}
		case TypeDynamic:
			if gc.DynamicKindAt(0) != wc.DynamicKindAt(0) {
				t.Fatalf("row %d col %d (%s) dyn kind got=%v want=%v", row, i, wc.Name, gc.DynamicKindAt(0), wc.DynamicKindAt(0))
			}
			switch wc.DynamicKindAt(0) {
			case DynBool:
				if gc.DynamicBool(0) != wc.DynamicBool(0) {
					t.Fatalf("row %d col %d dyn bool mismatch", row, i)
				}
			case DynInt64:
				if gc.DynamicInt64(0) != wc.DynamicInt64(0) {
					t.Fatalf("row %d col %d dyn int64 mismatch", row, i)
				}
			case DynFloat64:
				if math.Float64bits(gc.DynamicFloat64(0)) != math.Float64bits(wc.DynamicFloat64(0)) {
					t.Fatalf("row %d col %d dyn float64 mismatch", row, i)
				}
			case DynBytes, DynJSON:
				if !bytes.Equal(gc.DynamicBytes(0), wc.DynamicBytes(0)) {
					t.Fatalf("row %d col %d dyn bytes mismatch", row, i)
				}
			}
		}
	}
}

func buildAllEncodingsTestBatch(rows int) *Batch {
	rng := rand.New(rand.NewSource(42))
	b := &Batch{}
	b.ResetSchema(
		ColSpec{Name: "i_const", Type: TypeInt64},
		ColSpec{Name: "i_rle", Type: TypeInt64},
		ColSpec{Name: "i_for3", Type: TypeInt64},
		ColSpec{Name: "i_for13", Type: TypeInt64},
		ColSpec{Name: "i_for37", Type: TypeInt64},
		ColSpec{Name: "i_delta_mono", Type: TypeInt64},
		ColSpec{Name: "i_delta_var", Type: TypeInt64},
		ColSpec{Name: "i_delta_bw1", Type: TypeInt64},
		ColSpec{Name: "i_raw_or_lz4", Type: TypeInt64},
		ColSpec{Name: "i_nulls", Type: TypeInt64},
		ColSpec{Name: "i_all_null", Type: TypeInt64},
		ColSpec{Name: "dec_for", Type: TypeDecimal, Scale: 4},
		ColSpec{Name: "f_const", Type: TypeFloat64},
		ColSpec{Name: "f_rle", Type: TypeFloat64},
		ColSpec{Name: "f_raw_lz4", Type: TypeFloat64},
		ColSpec{Name: "f_nulls", Type: TypeFloat64},
		ColSpec{Name: "b_const_t", Type: TypeBool},
		ColSpec{Name: "b_const_f", Type: TypeBool},
		ColSpec{Name: "b_raw", Type: TypeBool},
		ColSpec{Name: "b_nulls", Type: TypeBool},
		ColSpec{Name: "s_const", Type: TypeBytes},
		ColSpec{Name: "s_dict_small", Type: TypeBytes},
		ColSpec{Name: "s_dict_med", Type: TypeBytes},
		ColSpec{Name: "s_lz4_wide", Type: TypeBytes},
		ColSpec{Name: "s_raw_rand", Type: TypeBytes},
		ColSpec{Name: "s_nulls", Type: TypeBytes},
		ColSpec{Name: "dyn_mixed", Type: TypeDynamic},
		ColSpec{Name: "dyn_nulls", Type: TypeDynamic},
	)
	var deltaVal int64 = -1_000_000
	var bw1Val int64 = 500
	var randBuf [24]byte
	widePrefix := bytes.Repeat([]byte("wide-compressible-segment-"), 20)
	for i := range rows {
		b.Cols[0].AppendInt64(-777)
		b.Cols[1].AppendInt64(int64(i / 64))
		// FOR bw=3 (range 0..7)
		b.Cols[2].AppendInt64(1000 + int64((i*5+3)%7))
		// FOR bw=13 (non-power-of-2, spans byte boundaries)
		b.Cols[3].AppendInt64(-5000 + int64((i*7919)%8000))
		// FOR bw=37 (wide non-power-of-2, spans 64-bit word boundaries)
		b.Cols[4].AppendInt64(int64(rng.Int63n(1 << 37)))
		// DeltaFOR bw=0 (constant step)
		b.Cols[5].AppendInt64(10_000 + int64(i)*17)
		// DeltaFOR variable (bw ~5..7)
		deltaVal += int64((i*13)%31) - 10
		b.Cols[6].AppendInt64(deltaVal)
		// DeltaFOR bw=1 (step 10 or 11)
		bw1Val += 10 + int64(i&1)
		b.Cols[7].AppendInt64(bw1Val)
		// Raw / LZ4 full 64-bit random
		b.Cols[8].AppendInt64(int64(rng.Uint64()))
		// Partial nulls int64
		if i%5 == 0 {
			b.Cols[9].AppendNull()
		} else {
			b.Cols[9].AppendInt64(int64(i*3 - 100))
		}
		// All null
		b.Cols[10].AppendNull()
		// Decimal with scale 4 & nulls
		if i%11 == 0 {
			b.Cols[11].AppendNull()
		} else {
			b.Cols[11].AppendDecimal(int64(i*12345 - 99999))
		}
		// Float64 const (negative zero bit exactness)
		b.Cols[12].AppendFloat64(math.Copysign(0, -1))
		// Float64 RLE
		b.Cols[13].AppendFloat64(float64(i/40) * 1.25)
		// Float64 raw/LZ4 including NaN & Inf
		switch i % 17 {
		case 0:
			b.Cols[14].AppendFloat64(math.NaN())
		case 1:
			b.Cols[14].AppendFloat64(math.Inf(-1))
		default:
			b.Cols[14].AppendFloat64(rng.Float64() * 1e6)
		}
		// Float64 nulls
		if i%7 == 0 {
			b.Cols[15].AppendNull()
		} else {
			b.Cols[15].AppendFloat64(float64(i) * 0.125)
		}
		// Bool const true/false
		b.Cols[16].AppendBool(true)
		b.Cols[17].AppendBool(false)
		// Bool raw
		b.Cols[18].AppendBool((i*7+1)%3 == 0)
		// Bool nulls
		if i%6 == 0 {
			b.Cols[19].AppendNull()
		} else {
			b.Cols[19].AppendBool(i%2 == 0)
		}
		// Bytes const
		b.Cols[20].AppendString("constant-tag")
		// Bytes dict small (bw=3, 5 entries including empty string)
		switch i % 5 {
		case 0:
			b.Cols[21].AppendString("")
		default:
			b.Cols[21].AppendString(fmt.Sprintf("region-%d", i%5))
		}
		// Bytes dict medium (bw=6..7, 45 entries)
		b.Cols[22].AppendString(fmt.Sprintf("category-%03d-name", i%45))
		// Bytes LZ4 compressible wide strings
		b.Cols[23].AppendBytes(append(append([]byte(nil), widePrefix...), fmt.Sprintf("-%06d", i)...))
		// Bytes Raw incompressible random
		for k := range randBuf {
			randBuf[k] = byte(rng.Intn(256))
		}
		b.Cols[24].AppendBytes(randBuf[:])
		// Bytes with nulls
		if i%4 == 0 {
			b.Cols[25].AppendNull()
		} else {
			b.Cols[25].AppendString(fmt.Sprintf("nullable-val-%d", i%19))
		}
		// Dynamic mixed (all kinds, LZ4 or raw)
		switch i % 5 {
		case 0:
			b.Cols[26].AppendDynamicBool(i%10 == 0)
		case 1:
			b.Cols[26].AppendDynamicInt64(int64(i * -17))
		case 2:
			b.Cols[26].AppendDynamicFloat64(float64(i) * 3.14159)
		case 3:
			b.Cols[26].AppendDynamicBytes([]byte(fmt.Sprintf("dyn-bytes-%d", i)))
		case 4:
			b.Cols[26].AppendDynamicJSON([]byte(fmt.Sprintf(`{"k":%d,"s":"v%d"}`, i, i%7)))
		}
		// Dynamic with nulls
		if i%3 == 0 {
			b.Cols[27].AppendNull()
		} else {
			b.Cols[27].AppendDynamicJSON([]byte(fmt.Sprintf(`{"id":%d}`, i)))
		}
	}
	b.Rows = rows
	return b
}

func TestDecodeRowProjectedParityAllEncodings(t *testing.T) {
	for _, rows := range []int{1, 17, 63, 64, 65, 257, 512} {
		t.Run(fmt.Sprintf("rows=%d", rows), func(t *testing.T) {
			srcBatch := buildAllEncodingsTestBatch(rows)
			stripe, err := EncodeBatch(nil, srcBatch)
			if err != nil {
				t.Fatalf("EncodeBatch: %v", err)
			}
			if rows == 512 {
				encs := inspectStripeColEncodings(t, stripe)
				seen := map[Encoding]bool{}
				for _, e := range encs {
					seen[e] = true
				}
				for _, want := range []Encoding{EncConst, EncRLE, EncDeltaFOR, EncDoD, EncDictHash, EncRaw, EncLZ4, EncAllNull} {
					if !seen[want] {
						t.Fatalf("expected encoding %v in 512-row corpus, saw %v", want, encs)
					}
				}
			}

			projections := [][]int{
				nil,
				{},
				{0},
				{2, 6, 21, 23, 26},
				{27, 24, 18, 14, 11, 9, 4, 1},
				{3, 3, 22, 10},
			}

			full := &Batch{}
			want := &Batch{}
			got := &Batch{}
			gotTrusted := &Batch{}

			for _, cols := range projections {
				if err := DecodeBatchProjectedInto(full, stripe, cols); err != nil {
					t.Fatalf("DecodeBatchProjectedInto(%v): %v", cols, err)
				}
				for r := range rows {
					if rows > 65 && r > 70 && r < rows-10 && r%7 != 0 {
						continue
					}
					if err := full.ExtractRowInto(want, r); err != nil {
						t.Fatalf("ExtractRowInto(%d): %v", r, err)
					}
					if err := DecodeRowProjectedInto(got, stripe, r, cols); err != nil {
						t.Fatalf("DecodeRowProjectedInto(row=%d, cols=%v): %v", r, cols, err)
					}
					assertSingleRowBatchEqual(t, got, want, r)

					if err := DecodeRowProjectedTrustedCRCInto(gotTrusted, stripe, r, cols); err != nil {
						t.Fatalf("DecodeRowProjectedTrustedCRCInto(row=%d, cols=%v): %v", r, cols, err)
					}
					assertSingleRowBatchEqual(t, gotTrusted, want, r)
				}
			}
		})
	}
}

func TestDecodeRowProjectedBitWidths64BoundaryAndZeroAlloc(t *testing.T) {
	// Exercise every FOR and DeltaFOR bit width from 1..63 including 9-byte
	// boundary straddles (bitShift=7, bw=63).
	const rows = 137
	for bw := 1; bw <= 63; bw++ {
		mask := (uint64(1) << uint(bw)) - 1
		packed := make([]byte, packedByteLen(rows, bw))
		vals := make([]int64, rows)
		var acc uint64
		var accBits uint
		pos := 0
		for i := range rows {
			u := (uint64(i)*0x9e3779b97f4a7c15 ^ uint64(bw)*0x517cc1b727220a95) & mask
			vals[i] = int64(u)
			if accBits+uint(bw) <= 64 {
				acc |= u << accBits
				accBits += uint(bw)
			} else {
				acc |= u << accBits
				for range 8 {
					packed[pos] = byte(acc)
					pos++
					acc >>= 8
				}
				shift := 64 - accBits
				acc = u >> shift
				accBits = uint(bw) - shift
			}
			for accBits >= 8 {
				packed[pos] = byte(acc)
				pos++
				acc >>= 8
				accBits -= 8
			}
		}
		if accBits > 0 {
			packed[pos] = byte(acc)
		}
		for i := range rows {
			if got := unpackBitWidthAt(packed, i, bw); got != uint64(vals[i]) {
				t.Fatalf("bw=%d idx=%d: got=%#x want=%#x", bw, i, got, uint64(vals[i]))
			}
		}
		// Verify DeltaFOR sum parity against unpackDeltaInt64General.
		deltaDst := make([]int64, rows)
		unpackDeltaInt64(deltaDst, packed[:packedByteLen(rows-1, bw)], -1234567, -33, bw)
		for i := range rows {
			if got := unpackDeltaInt64At(packed[:packedByteLen(rows-1, bw)], -1234567, -33, bw, i); got != deltaDst[i] {
				t.Fatalf("delta bw=%d idx=%d: got=%d want=%d", bw, i, got, deltaDst[i])
			}
		}
	}

	// Verify 0 allocs/op on warm DecodeRowProjectedTrustedCRCInto.
	srcBatch := buildAllEncodingsTestBatch(512)
	stripe, err := EncodeBatch(nil, srcBatch)
	if err != nil {
		t.Fatal(err)
	}
	dst := &Batch{}
	cols := []int{2, 6, 12, 18, 21, 26}
	if err := DecodeRowProjectedTrustedCRCInto(dst, stripe, 250, cols); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := DecodeRowProjectedTrustedCRCInto(dst, stripe, 250, cols); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 0 {
		t.Fatalf("warm DecodeRowProjectedTrustedCRCInto allocs/op = %.2f, want 0", allocs)
	}
}

func TestDecodeRowProjectedFailClosed(t *testing.T) {
	srcBatch := buildAllEncodingsTestBatch(65)
	stripe, err := EncodeBatch(nil, srcBatch)
	if err != nil {
		t.Fatal(err)
	}
	dst := &Batch{}

	if err := DecodeRowProjectedInto(nil, stripe, 0, nil); !errors.Is(err, ErrInvalidBatch) {
		t.Fatalf("nil dst: got %v want ErrInvalidBatch", err)
	}
	if err := DecodeRowProjectedInto(dst, stripe, -1, nil); !errors.Is(err, ErrInvalidBatch) {
		t.Fatalf("negative row: got %v want ErrInvalidBatch", err)
	}
	if err := DecodeRowProjectedInto(dst, stripe, 65, nil); !errors.Is(err, ErrInvalidBatch) {
		t.Fatalf("oob row: got %v want ErrInvalidBatch", err)
	}
	if err := DecodeRowProjectedInto(dst, stripe, 0, []int{999}); !errors.Is(err, ErrBoundsExceeded) {
		t.Fatalf("oob col: got %v want ErrBoundsExceeded", err)
	}
	// Flip byte inside stripe payload: non-trusted must fail with ErrBadCRC.
	corrupt := append([]byte(nil), stripe...)
	corrupt[len(corrupt)-1] ^= 0x01
	if err := DecodeRowProjectedInto(dst, corrupt, 0, nil); !errors.Is(err, ErrBadCRC) {
		t.Fatalf("corrupt CRC: got %v want ErrBadCRC", err)
	}
	// Truncated stripe fails closed even with trusted CRC.
	if err := DecodeRowProjectedTrustedCRCInto(dst, stripe[:len(stripe)-1], 0, nil); !errors.Is(err, ErrCorruptStream) {
		t.Fatalf("truncated stripe: got %v want ErrCorruptStream", err)
	}
}

func TestDecodeRowProjectedAdaptiveCodecsParityAndZeroAlloc(t *testing.T) {
	src := makeAdaptiveCodecsBatch()
	defer PutBatch(src)

	stripe, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}

	full := &Batch{}
	want := &Batch{}
	got := &Batch{}
	gotTrusted := &Batch{}
	projections := [][]int{
		nil,
		{},
		{0, 1, 2},
		{3, 4, 5, 6},
		{6, 5, 3, 2, 0},
	}
	sampleRows := []int{0, 1, 36, 37, 255, 256, 511, 512, 1023, 2048, MaxBatchRows - 1}
	for _, cols := range projections {
		if err := DecodeBatchProjectedInto(full, stripe, cols); err != nil {
			t.Fatalf("DecodeBatchProjectedInto(%v): %v", cols, err)
		}
		for _, r := range sampleRows {
			if err := full.ExtractRowInto(want, r); err != nil {
				t.Fatalf("ExtractRowInto(%d): %v", r, err)
			}
			if err := DecodeRowProjectedInto(got, stripe, r, cols); err != nil {
				t.Fatalf("DecodeRowProjectedInto(row=%d, cols=%v): %v", r, cols, err)
			}
			assertSingleRowBatchEqual(t, got, want, r)
			if err := DecodeRowProjectedTrustedCRCInto(gotTrusted, stripe, r, cols); err != nil {
				t.Fatalf("DecodeRowProjectedTrustedCRCInto(row=%d, cols=%v): %v", r, cols, err)
			}
			assertSingleRowBatchEqual(t, gotTrusted, want, r)
		}
	}

	// Verify 0 allocs/op on warm DecodeRowProjectedTrustedCRCInto across all 7 adaptive codecs.
	allCols := []int{0, 1, 2, 3, 4, 5, 6}
	if err := DecodeRowProjectedTrustedCRCInto(gotTrusted, stripe, 1023, allCols); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := DecodeRowProjectedTrustedCRCInto(gotTrusted, stripe, 1023, allCols); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 0 {
		t.Fatalf("warm adaptive DecodeRowProjectedTrustedCRCInto allocs/op = %.2f, want 0", allocs)
	}
}

func BenchmarkDecodeRowProjectedVsFull4096(b *testing.B) {
	src := buildAllEncodingsTestBatch(MaxBatchRows)
	stripe, err := EncodeBatch(nil, src)
	if err != nil {
		b.Fatal(err)
	}
	cols := []int{2, 6, 12, 18, 21, 26}
	colsNoLZ4 := []int{2, 6, 12, 18, 21}
	rowIdx := MaxBatchRows / 2

	b.Run("DecodeRowProjected_5cols_NoLZ4", func(b *testing.B) {
		dst := &Batch{}
		if err := DecodeRowProjectedTrustedCRCInto(dst, stripe, rowIdx, colsNoLZ4); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := DecodeRowProjectedTrustedCRCInto(dst, stripe, rowIdx, colsNoLZ4); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("DecodeFullPlusExtract_5cols_NoLZ4", func(b *testing.B) {
		tmp := &Batch{}
		dst := &Batch{}
		if err := DecodeBatchProjectedTrustedCRCInto(tmp, stripe, colsNoLZ4); err != nil {
			b.Fatal(err)
		}
		if err := tmp.ExtractRowInto(dst, rowIdx); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := DecodeBatchProjectedTrustedCRCInto(tmp, stripe, colsNoLZ4); err != nil {
				b.Fatal(err)
			}
			if err := tmp.ExtractRowInto(dst, rowIdx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("DecodeRowProjected_6cols_WithLZ4", func(b *testing.B) {
		dst := &Batch{}
		if err := DecodeRowProjectedTrustedCRCInto(dst, stripe, rowIdx, cols); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := DecodeRowProjectedTrustedCRCInto(dst, stripe, rowIdx, cols); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("DecodeFullPlusExtract_6cols", func(b *testing.B) {
		tmp := &Batch{}
		dst := &Batch{}
		if err := DecodeBatchProjectedTrustedCRCInto(tmp, stripe, cols); err != nil {
			b.Fatal(err)
		}
		if err := tmp.ExtractRowInto(dst, rowIdx); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := DecodeBatchProjectedTrustedCRCInto(tmp, stripe, cols); err != nil {
				b.Fatal(err)
			}
			if err := tmp.ExtractRowInto(dst, rowIdx); err != nil {
				b.Fatal(err)
			}
		}
	})
}
