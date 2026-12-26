package columnbatch

import (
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
