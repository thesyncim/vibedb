package columnbatch

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"testing"
)

func TestEncDoDRoundTripAndEdgeCases(t *testing.T) {
	rng := rand.New(rand.NewSource(101))

	cases := []struct {
		name  string
		rows  int
		build func(col *Column, rows int)
	}{
		{
			name: "constant_step_64",
			rows: 64,
			build: func(col *Column, rows int) {
				for i := 0; i < rows; i++ {
					col.AppendInt64(1_700_000_000_000 + int64(i)*1000)
				}
			},
		},
		{
			name: "jitter_timestamps_all_prefix_tiers",
			rows: 1024,
			build: func(col *Column, rows int) {
				ts := int64(1_700_000_000_000_000)
				for i := 0; i < rows; i++ {
					var jitter int64
					switch i % 10 {
					case 0, 1, 2:
						jitter = 0 // 1-bit code
					case 3, 4:
						jitter = int64((i % 127) - 63) // [-63, 64]
					case 5:
						jitter = 64 // upper boundary of 7-bit zigzag
					case 6:
						jitter = -63 // lower boundary of 7-bit zigzag
					case 7:
						jitter = 400 // 10-bit tier
					case 8:
						jitter = -5000 // 14-bit tier
					case 9:
						jitter = 5_000_000_000 // 64-bit tier
					}
					ts += 1_000_000 + jitter
					col.AppendInt64(ts)
				}
			},
		},
		{
			name: "min_max_int64_overflow",
			rows: 200,
			build: func(col *Column, rows int) {
				for i := 0; i < rows; i++ {
					switch i % 4 {
					case 0:
						col.AppendInt64(math.MinInt64)
					case 1:
						col.AppendInt64(math.MaxInt64)
					case 2:
						col.AppendInt64(math.MinInt64 + 1)
					case 3:
						col.AppendInt64(math.MaxInt64 - 1)
					}
				}
			},
		},
		{
			name: "nulls_leading_middle_all_null_block",
			rows: 260,
			build: func(col *Column, rows int) {
				for i := 0; i < rows; i++ {
					// Block 1 (rows 64..127) is entirely NULL.
					if i < 5 || (i >= 64 && i < 128) || i%13 == 0 || i == rows-1 {
						col.AppendNull()
					} else {
						col.AppendInt64(10_000 + int64(i)*100 + int64(rng.Intn(7)-3))
					}
				}
			},
		},
		{
			name: "boundary_lengths",
			rows: 65,
			build: func(col *Column, rows int) {
				for i := 0; i < rows; i++ {
					col.AppendInt64(-50000 + int64(i)*33 + int64((i%5)-2))
				}
			},
		},
		{
			name: "single_row_in_block_tail",
			rows: 4,
			build: func(col *Column, rows int) {
				col.AppendInt64(10)
				col.AppendInt64(25)
				col.AppendInt64(42)
				col.AppendInt64(60)
			},
		},
	}

	var enc StripeEncoder
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var src Column
			src.Init(ColSpec{Name: "ts", Type: TypeInt64})
			tc.build(&src, tc.rows)

			encoded, ok := enc.tryEncodeDoD(&src, tc.rows, math.MaxInt)
			if !ok {
				t.Fatalf("tryEncodeDoD returned ok=false for %s", tc.name)
			}

			var dst Column
			dst.Init(ColSpec{Name: "ts", Type: TypeInt64})
			dst.resizeNulls(tc.rows)
			copy(dst.Nulls, src.Nulls)
			dst.hasNulls = src.hasNulls
			dst.Rows = tc.rows

			if err := decodeDoDColumn(&dst, tc.rows, encoded); err != nil {
				t.Fatalf("decodeDoDColumn: %v", err)
			}
			for i := 0; i < tc.rows; i++ {
				if src.IsNull(i) {
					continue
				}
				if dst.I64[i] != src.I64[i] {
					t.Fatalf("row %d: got %d, want %d", i, dst.I64[i], src.I64[i])
				}
			}

			// Verify single-row decoder matches every non-null row.
			var rowCol Column
			rowCol.Init(ColSpec{Name: "ts", Type: TypeInt64})
			rowCol.Nulls = src.Nulls
			rowCol.hasNulls = src.hasNulls
			for _, idx := range []int{0, 1, tc.rows / 2, tc.rows - 1} {
				if src.IsNull(idx) {
					continue
				}
				if err := decodeDoDRow(&rowCol, tc.rows, idx, encoded); err != nil {
					t.Fatalf("decodeDoDRow(%d): %v", idx, err)
				}
				if rowCol.I64[0] != src.I64[idx] {
					t.Fatalf("decodeDoDRow(%d): got %d, want %d", idx, rowCol.I64[0], src.I64[idx])
				}
			}
		})
	}
}

func TestEncDoDAutoSelectedAndZeroAlloc(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "ts", Type: TypeInt64})
	ts := int64(1_735_000_000_000_000_000)
	for i := 0; i < MaxBatchRows; i++ {
		ts += 10_000_000 + int64(rng.Intn(9)-4)
		// Occasional big spike to defeat fixed-width DeltaFOR while DoD stays tiny.
		if i == 500 || i == 2500 {
			ts += 1_000_000_000_000
		}
		src.Cols[0].AppendInt64(ts)
	}
	src.Rows = MaxBatchRows

	stripe, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	encs := inspectStripeColEncodings(t, stripe)
	if encs[0] != EncDoD {
		t.Fatalf("expected EncDoD to be auto-selected, got %v", encs[0])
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
		t.Fatalf("warm DecodeBatchInto(EncDoD) allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestEncDoDFailClosed(t *testing.T) {
	var enc StripeEncoder
	var src Column
	src.Init(ColSpec{Name: "ts", Type: TypeInt64})
	for i := 0; i < 128; i++ {
		src.AppendInt64(1000 + int64(i)*10 + int64(i%3))
	}
	valid, ok := enc.tryEncodeDoD(&src, 128, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeDoD failed")
	}

	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"short_header", []byte{1, 0, 0}},
		{"wrong_block_count", func() []byte {
			b := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(b[0:4], 99)
			return b
		}()},
		{"oob_offset", func() []byte {
			b := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(b[4:8], 0xFFFF)
			return b
		}()},
		{"decreasing_offsets", func() []byte {
			b := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(b[4:8], 10)
			binary.LittleEndian.PutUint32(b[8:12], 5)
			return b
		}()},
		{"min_gt_max", func() []byte {
			b := append([]byte(nil), valid...)
			blocksStart := 4 + 2*4
			off := int(binary.LittleEndian.Uint32(b[4:8]))
			binary.LittleEndian.PutUint64(b[blocksStart+off+16:blocksStart+off+24], 999)
			binary.LittleEndian.PutUint64(b[blocksStart+off+24:blocksStart+off+32], 1)
			return b
		}()},
		{"bad_bit_len", func() []byte {
			b := append([]byte(nil), valid...)
			blocksStart := 4 + 2*4
			off := int(binary.LittleEndian.Uint32(b[4:8]))
			binary.LittleEndian.PutUint16(b[blocksStart+off+32:blocksStart+off+34], 0xFFF)
			return b
		}()},
		{"truncated", valid[:len(valid)-1]},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var dst Column
			dst.Init(ColSpec{Name: "ts", Type: TypeInt64})
			dst.resizeNulls(128)
			if err := decodeDoDColumn(&dst, 128, tc.data); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	// Ensure crafted EncDoD inside full stripe passes CRC check then fails closed.
	bad := append([]byte(nil), valid...)
	bad = bad[:len(bad)-2]
	stripe := craftSingleColStripe(t, TypeInt64, 128, EncDoD, bad)
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, stripe); err == nil {
		t.Fatal("expected error for corrupted EncDoD stripe")
	}

	// Ensure bit flip fails CRC check.
	goodStripe := craftSingleColStripe(t, TypeInt64, 128, EncDoD, valid)
	goodStripe[len(goodStripe)-1] ^= 0x01
	if err := DecodeBatchInto(dst, goodStripe); err != ErrBadCRC {
		t.Fatalf("expected ErrBadCRC, got %v", err)
	}
	_ = fmt.Sprintf("")
}
