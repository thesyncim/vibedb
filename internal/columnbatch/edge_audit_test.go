package columnbatch

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

func TestWideStripeBoundaryRowsAllNullAndExtremes(t *testing.T) {
	specs := []ColSpec{
		{Name: "i", Type: TypeInt64},
		{Name: "f", Type: TypeFloat64},
		{Name: "b", Type: TypeBool},
		{Name: "s", Type: TypeBytes},
		{Name: "d", Type: TypeDecimal, Scale: 2},
	}

	// 0, 1, and 65536 rows (all-NULL and populated extremes).
	for _, tc := range []struct {
		name    string
		rows    int
		allNull bool
	}{
		{"zero", 0, false},
		{"one_null", 1, true},
		{"one_val", 1, false},
		{"wide_65536_all_null", MaxWideStripeRows, true},
		{"wide_65536_extremes", MaxWideStripeRows, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var wb WideBatch
			wb.ResetSchema(specs...)
			nw := NullWords(tc.rows)
			for ci := range wb.Cols {
				wb.Cols[ci].Rows = tc.rows
				wb.Cols[ci].Nulls = make([]uint64, nw)
			}
			wb.Cols[0].I64 = make([]int64, tc.rows)
			wb.Cols[1].F64 = make([]float64, tc.rows)
			wb.Cols[2].Bools = make([]uint64, nw)
			wb.Cols[3].Refs = make([]uint64, tc.rows)
			wb.Cols[4].I64 = make([]int64, tc.rows)
			wb.Rows = tc.rows

			floatEdges := []float64{math.Copysign(0, -1), 0, math.Inf(-1), math.Inf(1), math.NaN(), -1.5, 1.5}
			intEdges := []int64{math.MinInt64, math.MaxInt64, 0, -1, 1}
			for r := range tc.rows {
				if tc.allNull {
					for ci := range wb.Cols {
						wb.Cols[ci].SetNull(r)
					}
					continue
				}
				wb.Cols[0].I64[r] = intEdges[r%len(intEdges)]
				wb.Cols[1].F64[r] = floatEdges[r%len(floatEdges)]
				if r%2 == 1 {
					wb.Cols[2].Bools[r>>6] |= uint64(1) << (uint(r) & 63)
				}
				var sv string
				switch r % 4 {
				case 0:
					sv = ""
				case 1:
					sv = "temp=100\u212a" // Kelvin sign U+212A
				case 2:
					sv = "mode=\u017fafe" // long s U+017F
				default:
					sv = `esc \% \_ \\ end\`
				}
				off := len(wb.Cols[3].Arena)
				wb.Cols[3].Arena = append(wb.Cols[3].Arena, sv...)
				wb.Cols[3].Refs[r] = PackRef(off, len(sv))
				wb.Cols[4].I64[r] = intEdges[r%len(intEdges)]
			}

			stripe, err := EncodeWideStripe(nil, &wb)
			if err != nil {
				t.Fatalf("EncodeWideStripe: %v", err)
			}
			nc, nr, err := ValidateWideStripe(stripe)
			if err != nil || nc != len(specs) || nr != tc.rows {
				t.Fatalf("ValidateWideStripe: nc=%d nr=%d err=%v", nc, nr, err)
			}
			if tc.rows == 0 {
				return
			}
			dst := GetBatch()
			defer PutBatch(dst)
			var sc CompressedOpScratch
			for start := 0; start < tc.rows; start += MaxBatchRows {
				cr := min(MaxBatchRows, tc.rows-start)
				if err := DecodeWideStripeChunkWithScratchInto(dst, stripe, start, cr, nil, &sc); err != nil {
					t.Fatalf("DecodeWideStripeChunkWithScratchInto(%d,%d): %v", start, cr, err)
				}
				if dst.Rows != cr {
					t.Fatalf("chunk rows=%d want %d", dst.Rows, cr)
				}
				for i := range cr {
					r := start + i
					if tc.allNull {
						for ci := range specs {
							if !dst.Cols[ci].IsNull(i) {
								t.Fatalf("row %d col %d expected NULL", r, ci)
							}
						}
						continue
					}
					if dst.Cols[0].I64[i] != intEdges[r%len(intEdges)] {
						t.Fatalf("row %d int64 mismatch", r)
					}
					wantF := floatEdges[r%len(floatEdges)]
					gotF := dst.Cols[1].F64[i]
					if math.IsNaN(wantF) {
						if !math.IsNaN(gotF) {
							t.Fatalf("row %d expected NaN, got %v", r, gotF)
						}
					} else if math.Float64bits(gotF) != math.Float64bits(wantF) {
						t.Fatalf("row %d float64 bits mismatch: got=%x want=%x", r, math.Float64bits(gotF), math.Float64bits(wantF))
					}
				}
			}
		})
	}
}

func TestUnicodeFoldAndLikeEscapeNeverFalseNegative(t *testing.T) {
	values := []string{
		"100\u212a kelvin",
		"\u017fafe mode",
		`literal % and _ and \`,
		`trailing\`,
		"café",
		"NORMAL_ROW",
	}
	var wb WideBatch
	wb.ResetSchema(ColSpec{Name: "s", Type: TypeBytes})
	for _, s := range values {
		wb.Cols[0].AppendWideBytes([]byte(s))
	}
	wb.Rows = len(values)

	stripe, err := EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	var sc CompressedOpScratch
	// Any case-insensitive query touching U+212A/U+017F must either match accurately or return handled=false.
	for _, pat := range []string{"%100k%", "%SAFE%", "%K%", "%\u212a%", "%\u017f%", "%\\%%", "%\\_%", "%\\\\%", `%trailing\`} {
		ci := pat == "%100k%" || pat == "%SAFE%" || pat == "%K%" || pat == "%\u212a%" || pat == "%\u017f%"
		rows, handled, err := MatchEncodedTextLike(stripe, 0, pat, ci, nil, &sc)
		if err != nil {
			t.Fatalf("pat=%q ci=%v err=%v", pat, ci, err)
		}
		if handled && ci {
			t.Fatalf("expected handled=false for case-insensitive LIKE %q over U+212A/U+017F rows, got rows=%v", pat, rows)
		}
		if handled && !ci {
			if len(rows) != 1 {
				t.Fatalf("pat=%q expected 1 exact match, got rows=%v", pat, rows)
			}
		}
	}
}

func TestDecodeSelectedRowsRawBytesRejectsOverflowAndOOB(t *testing.T) {
	buildRawBytesStripe := func(len0, len1 uint32, arena []byte) []byte {
		payloadLen := 4 + 2*4 + len(arena)
		buf := make([]byte, stripeHeaderSize+2+1+8+payloadLen)
		copy(buf[0:4], StripeMagic[:])
		buf[4] = StripeVersion
		buf[5] = 0
		binary.LittleEndian.PutUint16(buf[6:8], 1)
		binary.LittleEndian.PutUint32(buf[8:12], 2)
		pos := stripeHeaderSize
		binary.LittleEndian.PutUint16(buf[pos:pos+2], 1)
		pos += 2
		buf[pos] = 's'
		pos++
		buf[pos] = byte(TypeBytes)
		buf[pos+1] = byte(EncRaw)
		buf[pos+2] = colFlagAllValid
		buf[pos+3] = 0
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], uint32(payloadLen))
		pos += 8
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(arena)))
		binary.LittleEndian.PutUint32(buf[pos+4:pos+8], len0)
		binary.LittleEndian.PutUint32(buf[pos+8:pos+12], len1)
		copy(buf[pos+12:], arena)
		binary.LittleEndian.PutUint32(buf[12:16], computeStripeCRC(buf))
		return buf
	}

	var dst Batch
	var sc CompressedOpScratch
	// Row 0 length wraps uint32 if added to row 1 and exceeds arenaLen (4).
	sOverflow := buildRawBytesStripe(0xFFFFFFFF, 1, []byte("aabb"))
	if err := DecodeSelectedRowsInto(&dst, sOverflow, []uint32{0, 1}, nil, &sc); !errors.Is(err, ErrCorruptStream) {
		t.Fatalf("expected ErrCorruptStream for overflowing raw bytes length, got %v", err)
	}
	// Row 0 length is <= MaxCellLen but > arenaLen (4).
	sOOB := buildRawBytesStripe(5, 0, []byte("aabb"))
	if err := DecodeSelectedRowsInto(&dst, sOOB, []uint32{0}, nil, &sc); !errors.Is(err, ErrCorruptStream) {
		t.Fatalf("expected ErrCorruptStream for OOB raw bytes length, got %v", err)
	}
}

func TestDecodeWideStripeChunkRowStartOverflow(t *testing.T) {
	var b Batch
	b.ResetSchema(ColSpec{Name: "i", Type: TypeInt64})
	b.Cols[0].AppendInt64(42)
	b.Rows = 1
	stripe, err := EncodeBatch(nil, &b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var dst Batch
	var sc CompressedOpScratch
	if err := DecodeWideStripeChunkInto(&dst, stripe, math.MaxInt, 1, nil); !errors.Is(err, ErrBoundsExceeded) {
		t.Fatalf("without scratch, expected ErrBoundsExceeded for math.MaxInt rowStart, got %v", err)
	}
	if err := DecodeWideStripeChunkWithScratchInto(&dst, stripe, math.MaxInt, 1, nil, &sc); !errors.Is(err, ErrBoundsExceeded) {
		t.Fatalf("expected ErrBoundsExceeded for math.MaxInt rowStart, got %v", err)
	}
}

func TestAggregateEncodedTimeBucketDictRejectsInvalidSel(t *testing.T) {
	var b Batch
	b.ResetSchema(ColSpec{Name: "ts", Type: TypeInt64}, ColSpec{Name: "g", Type: TypeBytes})
	for i := 0; i < 8; i++ {
		b.Cols[0].AppendInt64(int64(i * 100))
		b.Cols[1].AppendBytes([]byte("a"))
	}
	b.Rows = 8
	stripe, err := EncodeBatch(nil, &b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	var res TimeBucketDictResult
	var sc CompressedOpScratch
	specs := []TimeBucketAggSpec{{Col: -1, Op: TimeBucketAggCountStar}}
	for _, tc := range []struct {
		name string
		sel  []uint32
	}{
		{"oob", []uint32{0, 8}},
		{"overflows-int32", []uint32{^uint32(0)}},
		{"unsorted", []uint32{3, 1}},
	} {
		if _, err := AggregateEncodedTimeBucketDict(stripe, 0, 100, false, 1, specs, tc.sel, true, &res, &sc); !errors.Is(err, ErrBoundsExceeded) {
			t.Fatalf("%s: expected ErrBoundsExceeded, got %v", tc.name, err)
		}
	}
}

func TestSWARFilterPackedBW1OversizedTail(t *testing.T) {
	var noNulls *stripeColInfo
	// 70 rows -> 9 bytes required; pass 16 extra trailing bytes filled with 0xFF.
	packed := make([]byte, 25)
	packed[0] = 0b00000101 // rows 0, 2 are 1
	packed[8] = 0b00100001 // rows 64, 69 are 1
	for i := 9; i < len(packed); i++ {
		packed[i] = 0xFF
	}
	got, handled, err := noNulls.swarFilterPacked(packed, 70, 1, 1, 1, 1, nil)
	if err != nil || !handled {
		t.Fatalf("swarFilterPacked: handled=%v err=%v", handled, err)
	}
	want := []uint32{0, 2, 64, 69}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	// Bitset OOB check (maxValid=0) must ignore trailing bytes beyond row 69.
	zeros := make([]byte, 25)
	for i := 9; i < len(zeros); i++ {
		zeros[i] = 0xFF
	}
	got0, handled, err := noNulls.swarFilterPackedBitset(zeros, 70, 1, []uint64{1}, 0, nil)
	if err != nil || !handled || len(got0) != 70 {
		t.Fatalf("swarFilterPackedBitset OOB: len=%d handled=%v err=%v", len(got0), handled, err)
	}
}
