package columnbatch

import (
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
)

func TestEncALPRoundTripBitExact(t *testing.T) {
	rng := rand.New(rand.NewSource(202))
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "price", Type: TypeFloat64})

	const rows = 1024
	for i := 0; i < rows; i++ {
		switch {
		case i == 0:
			src.Cols[0].AppendNull() // leading null
		case i == 1:
			src.Cols[0].AppendFloat64(math.Copysign(0, -1)) // -0.0 exact bit preservation
		case i == 2:
			src.Cols[0].AppendFloat64(math.NaN())
		case i == 3:
			// Custom signaling/payload NaN
			src.Cols[0].AppendFloat64(math.Float64frombits(0x7FF8000000001234))
		case i == 4:
			src.Cols[0].AppendFloat64(math.Inf(1))
		case i == 5:
			src.Cols[0].AppendFloat64(math.Inf(-1))
		case i == 6:
			src.Cols[0].AppendFloat64(math.SmallestNonzeroFloat64)
		case i == 7:
			src.Cols[0].AppendFloat64(1.2345678901234567e10) // >15 significant digits -> exception
		case i%31 == 0:
			src.Cols[0].AppendNull()
		default:
			cents := int64(rng.Intn(50000) - 25000)
			src.Cols[0].AppendFloat64(float64(cents) / 100.0)
		}
	}
	src.Rows = rows

	var enc StripeEncoder
	alpBytes, ok := enc.tryEncodeALP(&src.Cols[0], rows, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeALP failed on decimal prices")
	}

	var dst Column
	dst.Init(ColSpec{Name: "price", Type: TypeFloat64})
	dst.resizeNulls(rows)
	copy(dst.Nulls, src.Cols[0].Nulls)
	dst.hasNulls = src.Cols[0].hasNulls
	dst.Rows = rows

	var batch Batch
	if err := decodeALPColumn(&batch, &dst, rows, alpBytes); err != nil {
		t.Fatalf("decodeALPColumn: %v", err)
	}
	for i := 0; i < rows; i++ {
		if src.Cols[0].IsNull(i) {
			continue
		}
		gotBits := math.Float64bits(dst.F64[i])
		wantBits := math.Float64bits(src.Cols[0].F64[i])
		if gotBits != wantBits {
			t.Fatalf("row %d: got bits %#016x (%v), want %#016x (%v)", i, gotBits, dst.F64[i], wantBits, src.Cols[0].F64[i])
		}
	}

	// Verify single-row decoder bit-exact parity including exception slots.
	var rowCol Column
	rowCol.Init(ColSpec{Name: "price", Type: TypeFloat64})
	for _, idx := range []int{1, 2, 3, 4, 5, 6, 7, 8, 500, rows - 1} {
		if src.Cols[0].IsNull(idx) {
			continue
		}
		if err := decodeALPRow(&batch, &rowCol, rows, idx, alpBytes); err != nil {
			t.Fatalf("decodeALPRow(%d): %v", idx, err)
		}
		gotBits := math.Float64bits(rowCol.F64[0])
		wantBits := math.Float64bits(src.Cols[0].F64[idx])
		if gotBits != wantBits {
			t.Fatalf("decodeALPRow(%d): got %#016x, want %#016x", idx, gotBits, wantBits)
		}
	}
}

func TestEncALPAutoSelectedAndZeroAlloc(t *testing.T) {
	rng := rand.New(rand.NewSource(303))
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "cpu_pct", Type: TypeFloat64})
	for i := 0; i < MaxBatchRows; i++ {
		v := float64(rng.Intn(10000)) / 100.0
		src.Cols[0].AppendFloat64(v)
	}
	src.Rows = MaxBatchRows

	stripe, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	encs := inspectStripeColEncodings(t, stripe)
	if encs[0] != EncALP {
		t.Fatalf("expected EncALP to be auto-selected, got %v", encs[0])
	}

	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, stripe); err != nil {
		t.Fatalf("DecodeBatchInto: %v", err)
	}
	assertBatchesEqual(t, src, dst)

	if allocs := testing.AllocsPerRun(50, func() {
		if err := DecodeBatchInto(dst, stripe); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm DecodeBatchInto(EncALP) allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestEncALPFailClosed(t *testing.T) {
	var enc StripeEncoder
	var src Column
	src.Init(ColSpec{Name: "v", Type: TypeFloat64})
	for i := 0; i < 64; i++ {
		if i == 10 || i == 20 {
			src.AppendFloat64(math.NaN())
		} else {
			src.AppendFloat64(float64(i) * 0.25)
		}
	}
	valid, ok := enc.tryEncodeALP(&src, 64, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeALP failed")
	}

	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"bad_exp", func() []byte {
			b := append([]byte(nil), valid...)
			b[0] = alpMaxExp + 1
			return b
		}()},
		{"bad_fac", func() []byte {
			b := append([]byte(nil), valid...)
			b[1] = alpMaxExp + 1
			return b
		}()},
		{"bad_mode", func() []byte {
			b := append([]byte(nil), valid...)
			b[2] = 9
			return b
		}()},
		{"bad_bw", func() []byte {
			b := append([]byte(nil), valid...)
			b[3] = 65
			return b
		}()},
		{"min_gt_max", func() []byte {
			b := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint64(b[4:12], 500)
			binary.LittleEndian.PutUint64(b[12:20], 10)
			return b
		}()},
		{"truncated", valid[:len(valid)-4]},
		{"unsorted_exc_idx", func() []byte {
			b := append([]byte(nil), valid...)
			// Last 2*12 bytes are excIdx[2] + excBits[2]; swap excIdx[0] and excIdx[1].
			base := len(b) - 24
			i0 := binary.LittleEndian.Uint32(b[base : base+4])
			i1 := binary.LittleEndian.Uint32(b[base+4 : base+8])
			binary.LittleEndian.PutUint32(b[base:base+4], i1)
			binary.LittleEndian.PutUint32(b[base+4:base+8], i0)
			return b
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var dst Column
			dst.Init(ColSpec{Name: "v", Type: TypeFloat64})
			dst.resizeNulls(64)
			var batch Batch
			if err := decodeALPColumn(&batch, &dst, 64, tc.data); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
